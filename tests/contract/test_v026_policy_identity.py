"""MCP caller protection is in front of admission and old-key replay."""

from hashlib import sha256
from pathlib import Path

from chancery.state.generation import open_state
from mcp_cases import refused
from tests.unit.test_modeb_cli_inspectors import _reserve


def test_agy_mcp_rejects_own_dispatch_and_followup(lab, enable_agy):
    mcp = lab.serve(client_name="antigravity-client", client_version="v1.0.0",
                    protocol_version="2025-11-25")
    source = mcp.call("info", section="source")
    modules = {row["module"]: row for row in source["modules"]}
    for name in ("chancery.api.identity", "chancery.api.schema", "chancery.policy.config"):
        row = modules[name]
        path = Path(row["path"]).resolve()
        assert path.is_relative_to(Path(__file__).resolve().parents[2] / "src")
        assert row["sha256"] == sha256(path.read_bytes()).hexdigest()
    # Seed one admissible AGY reference without starting a native controller.
    with open_state(lab.root) as state:
        _reserve(state, "agy-original", lab.workspace, provider="agy")

    reply = mcp.dispatch("agy")
    refused(reply, "same_provider_delegation")
    assert reply["provider"] == reply["caller_family"] == "agy"
    reply = mcp.call("followup", task_id="agy-original", instruction="unused", request_key="second")
    refused(reply, "same_provider_delegation")
    assert reply["task_id"] == "agy-original"
    assert reply["provider"] == reply["caller_family"] == "agy"
    assert mcp.close() == 0
    with open_state(lab.root) as state, state.read() as db:
        assert [row[0] for row in db.execute("SELECT request_key FROM operation")] == ["agy-original"]
