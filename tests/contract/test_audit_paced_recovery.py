"""A delayed publisher must still account for every individual MCP refusal."""

import json
import time

from mcp_cases import db_read, eventually
from tools.bench.audit_backpressure import poll_status


def test_paced_read_recovers_with_all_rejections_audited(lab):
    # Pause the publication worker before it takes any SQLite write lock.
    # The normal Lab wrapper still installs its writer-duration meter first.
    release = lab.directory / "release-publication"
    hook = lab.directory / "delay"
    hook.mkdir()
    (hook / "sitecustomize.py").write_text(f"""
from pathlib import Path
from time import monotonic, sleep
from chancery.state.modeb_audit import ModeBAuditLog

original = ModeBAuditLog._publish_ready

def hold(self, first):
    deadline = monotonic() + 10
    while not Path({str(release)!r}).exists() and monotonic() < deadline:
        sleep(0.002)
    return original(self, first)

ModeBAuditLog._publish_ready = hold
""")
    mcp = lab.serve(env={"PYTHONPATH": str(hook)})
    task = "offline-missing-task"
    attempts = []
    pauses = []

    def read(tool, *, task_id, timeout):
        assert (tool, task_id) == ("status", task)
        rpc = mcp.begin_call(tool, task_id=task_id)
        body = mcp.receive_call(rpc, timeout=timeout)
        attempts.append((rpc, body["code"]))
        return body

    def wait(seconds):
        pauses.append(seconds)
        if len(pauses) == 3:
            release.touch()
        time.sleep(seconds)

    try:
        for _ in range(64):
            assert read("status", task_id=task, timeout=3)["code"] == "task_not_found"
        reply = poll_status(read, task, deadline_ns=time.monotonic_ns() + 3_000_000_000, pause=wait)
        assert reply["code"] == "task_not_found"
    finally:
        release.touch()
    assert pauses[:3] == [0.008, 0.016, 0.032]
    assert [code for _, code in attempts[64:-1]] == ["server_busy"] * len(pauses)
    rows = eventually(lambda: db_read(lab, """
        SELECT rpc, json_extract(output_json, '$.code'), published_seq,
               json_extract(output_json, '$.flushed')
          FROM call_audit WHERE tool='status' AND published_seq IS NOT NULL ORDER BY published_seq
    """), lambda rows: len(rows) >= len(attempts))
    assert [(json.loads(rpc), code) for rpc, code, _, _ in rows] == attempts
    assert len({seq for _, _, seq, _ in rows}) == len(attempts)
    assert all(flushed == 1 for _, _, _, flushed in rows)
