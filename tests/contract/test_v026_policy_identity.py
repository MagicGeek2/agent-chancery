"""MCP caller protection is in front of admission and old-key replay."""

from contextlib import closing
from hashlib import sha256
from pathlib import Path
import sqlite3

from mcp_cases import refused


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
    # Insert only the sealed agy reference required by the guard, with no
    # writer or business operation.
    with closing(sqlite3.connect(lab.root / "store" / "state.sqlite3")) as db, db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 4
        db.execute("""INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
                      VALUES ('agy-original','agy','fixture','fixture','{}','fixture','{}')""")

    reply = mcp.dispatch("agy")
    refused(reply, "same_provider_delegation")
    assert reply["provider"] == reply["caller_family"] == "agy"
    reply = mcp.call("followup", task_id="agy-original", instruction="unused", request_key="second")
    refused(reply, "same_provider_delegation")
    assert reply["task_id"] == "agy-original"
    assert reply["provider"] == reply["caller_family"] == "agy"
    assert mcp.close() == 0
    with closing(sqlite3.connect(lab.root / "store" / "state.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM operation").fetchone()[0] == 0
