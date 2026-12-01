"""Check the public admission inputs consumed by the native adapters."""

from contextlib import closing
import json

from chancery.state import State
from chancery.state.policy_file import write_policy
from tests.contract.mcp_cases import accepted, db_read, eventually, refused
from tests.unit.codex_service_cases import child_probe, serve_codex


def _saved_settings(lab, operation_id):
    [(selection,)] = db_read(lab, "SELECT selection_json FROM v026_operation WHERE operation_id=?", (operation_id,))
    return json.loads(selection)["settings"]


def test_codex_admission_passes_the_resolved_tier_to_the_controller(lab):
    with closing(State(lab.root)):
        revision = write_policy(lab.root, b"""schema=1
[delegation]
allow = [{provider="codex", service_tier="standard"}]
""")

    # Stop at the D-owned boundary and record the actual call made by A.
    delivered = lab.directory / "settings-plan.json"
    env = child_probe(lab, f"""
        import json
        from pathlib import Path
        from chancery.tasks.codex_controller import CodexController

        original = CodexController.__init__

        def init(self, *args, evidence_store=None, **kwargs):
            original(self, *args, **kwargs)
            self.evidence_store = evidence_store

        def begin(self, operation_id, audit, *, settings_plan):
            path = Path({str(delivered)!r})
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps([operation_id, settings_plan]), encoding="utf-8")
            temporary.replace(path)

        CodexController.__init__ = init
        CodexController.begin = begin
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
    with closing(State(lab.root)):
        revision = write_policy(lab.root, b"""schema=1
[permissions.agy]
allowed = ["native", "auto-approve"]
""")
    binary = lab.directory / "offline-agy"
    binary.write_text("#!/bin/sh\nprintf 'fixture-agy 1\\n'\n")
    binary.chmod(0o700)
    env = child_probe(lab, """
        from chancery.tasks.controller import Controller

        def begin(self, operation_id, audit):
            pass

        Controller.begin = begin
    """)
    mcp = lab.serve("--agy-binary", binary, env=env, client_name="claude-code")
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
