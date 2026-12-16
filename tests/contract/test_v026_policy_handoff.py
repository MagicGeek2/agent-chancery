"""Check the public admission inputs consumed by the native adapters."""

from contextlib import closing
import json

from chancery.state.generation import open_state
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.contract.mcp_cases import accepted, db_read, eventually, refused
from tests.peers.control import BINARIES
from tests.unit.codex_service_cases import child_probe, serve_codex


def _saved_settings(lab, operation_id):
    [(selection,)] = db_read(lab, "SELECT selection FROM operation WHERE operation_id=?", (operation_id,))
    return json.loads(selection)["settings"]


def test_codex_admission_passes_the_resolved_tier_to_the_controller(lab):
    with closing(open_state(lab.root)):
        revision = publish_fixture_policy(lab.root, b"""schema=1
[delegation]
allow = [{provider="codex", service_tier="standard"}]
""")

    # Stop at the D-owned boundary and record the actual call made by A.
    delivered = lab.directory / "settings-plan.json"
    env = child_probe(lab, f"""
        import json
        from pathlib import Path
        from chancery.tasks.modeb import _RouteController

        def begin(self, ref, prompt, context, selection, audit):
            path = Path({str(delivered)!r})
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps([ref.operation_id, selection["settings"]]), encoding="utf-8")
            temporary.replace(path)

        _RouteController.begin = begin
    """)
    mcp = serve_codex(lab, env=env, client_name="claude-code")
    receipt = accepted(mcp.dispatch("codex", key="codex-plan"), "codex")
    assert receipt["policy_revision"] == revision
    settings = _saved_settings(lab, receipt["operation_id"])
    assert settings["resolved"]["service_tier"] == "standard"
    assert settings["sources"]["service_tier"] == "policy_default"
    assert eventually(lambda: json.loads(delivered.read_text()) if delivered.exists() else None, bool) == [
        receipt["operation_id"], settings,
    ]
    assert mcp.close() == 0


def test_public_dispatch_accepts_agy_and_pins_its_admitted_settings(lab, enable_agy):
    with closing(open_state(lab.root)):
        revision = publish_fixture_policy(lab.root, b"""schema=1
[permissions.agy]
allowed = ["native", "auto-approve"]
""")
    env = child_probe(lab, """
        from chancery.tasks.modeb import _RouteController

        def begin(self, ref, prompt, context, selection, audit):
            pass

        _RouteController.begin = begin
    """)
    mcp = lab.serve("--agy-binary", BINARIES["agy"], env=env, client_name="claude-code")
    info = mcp.call("info", section="installation", provider="agy")
    assert info["providers"]["agy"]["availability"] == "not_live_verified"
    forbidden = mcp.dispatch("agy", key="bad-agy", permissions={"mode": "yolo"})
    refused(forbidden, "invalid_params")
    receipt = accepted(mcp.dispatch("agy", key="agy-plan", model="gemini-4-neon",
                                     reasoning_effort="high", permissions={"mode": "auto-approve"}), "agy")
    assert receipt["policy_revision"] == revision
    settings = _saved_settings(lab, receipt["operation_id"])
    assert settings["resolved"] == {
        "model": "gemini-4-neon", "reasoning_effort": "high", "permissions.mode": "auto-approve",
    }
    assert db_read(lab, "SELECT count(*) FROM operation") == [(1,)]
    assert mcp.close() == 0
