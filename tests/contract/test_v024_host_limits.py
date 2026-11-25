"""Host boundaries measured on the actual hook and MCP wire."""

import json

import pytest

from conftest import encode
from fixtures.hosts.interaction_wire import callback, original_options, permission, prefix, selected, terminal_steps, waiting
from mcp_cases import db_read, ref
from test_hosts import (
    CODEX_THREAD, _Queue, _child_patch, _claude_call, _claude_claims, _dispatch, _known_event,
    _read_audit, _terminal, _wait_for_read_audit,
)


pytestmark = pytest.mark.v024("b")


def _claude_permission(lab, mcp, connection, padding):
    startup, session = prefix(lab, "kimi", connection=connection)
    options = original_options()
    options[0]["name"] += " 蓝🙂 " + padding
    scope = {"command": "printf 'offline'", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", [*startup, *permission(session, scope, options=options), {"gate": "permission"}],
                   connection=connection)
    initial, payload = _claude_call(
        mcp, "dispatch",
        {"provider": "kimi", "workspace": str(lab.workspace), "instruction": "offline frame fixture",
         "request_key": f"frame-{connection}"}, f"toolu_frame_{connection}",
    )
    head, pending = waiting(mcp, initial["task_id"], "permission")
    assert pending["permission_review"]["status"] == "ready" and pending["permission_review"]["options"] == options
    return initial, head, pending, payload


def _claude_raw_line(lab, payload):
    process = lab.start(lab.command, "hook", "watch", "--state-dir", lab.root,
                        env={"PYTHONIOENCODING": "ascii"})
    stdout, stderr = process.communicate(encode(payload), timeout=5)
    assert process.returncode == 2 and stdout == b""
    assert stderr.endswith(b"\n") and stderr.count(b"\n") == 1
    return stderr, json.loads(stderr)


@pytest.mark.parametrize("over", [0, 1], ids=["exactly-65536-with-lf", "65537-with-lf"])
def test_claude_permission_stderr_limit_includes_lf(lab, over):
    limit = 65_536
    mcp = lab.serve("--claude-hook-wake", "--kimi-permission-mode", "default", client_name="claude-code")
    _, probe, probe_request, probe_payload = _claude_permission(lab, mcp, 1, "")
    probe_line, probe_event = _claude_raw_line(lab, probe_payload)
    _known_event(probe_event, probe, kind="needs_interaction", request=probe_request)
    assert probe_event["permission"] == probe_request and encode(probe_event) == probe_line

    # Keep the native request shape fixed and add real UTF-8 option text.
    remaining = limit + over - len(probe_line)
    padding = "🙂" * (remaining // 4) + "x" * (remaining % 4)
    initial, head, request, payload = _claude_permission(lab, mcp, 2, padding)
    unbounded = {**probe_event, "ref": {**ref(head), "request_id": request["request_id"]}, "permission": request}
    assert len(encode(unbounded)) == limit + over
    raw, event = _claude_raw_line(lab, payload)
    _known_event(event, head, kind="needs_interaction", request=request)
    assert len(raw) <= limit
    [claim] = _claude_claims(lab, initial).values()
    if over:
        assert "permission" not in event and "status" in event["hint"]
        assert claim["fallback_reason"] == "frame_too_large"
        assert mcp.call("status", task_id=head["task_id"])["pending_requests"] == [request]
    else:
        assert len(raw) == limit and event["permission"] == request
        assert "fallback_reason" not in claim


@pytest.mark.parametrize("over", [0, 1], ids=["exactly-32768-with-lf", "32769-with-lf"])
def test_codex_mcp_result_limit_includes_lf_and_controls_consumption(lab, over):
    limit = 32_768
    queue = _Queue(lab, "direct")
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "finish"}, *terminal_steps(session, "完整的原轮🙂")])
    mcp = queue.serve()
    initial = _dispatch(mcp, lab, key="exact-frame-size")
    task = initial["task_id"]
    lab.peers.wait_gate("kimi", "finish")
    lab.peers.release("kimi", "finish")
    queue.enqueued()
    # A read without the bound host thread calibrates the real serializer without consuming the reminder.
    baseline_id = "probe"
    probe = mcp.begin_call("result", task_id=task, section="turns", rpc_id=baseline_id)
    body = mcp.receive_call(probe)
    [turn] = json.loads(body["text"])["turns"]
    assert body["offset"] == 0 and body["eof"] is True and turn["stop_reason"] == "end_turn"
    assert ref(body) == ref(turn) and body["operation_id"] == initial["operation_id"] and turn["prompt_terminal"]
    args = {"task_id": task, "section": "turns", "turn_id": turn["turn_id"]}
    baseline = mcp.begin_call("result", **args, rpc_id="probe-fixed")
    fixed = mcp.receive_call(baseline)
    id_bytes = limit + over - (mcp.wire_size(baseline) - len(baseline.encode()))
    padded_id = "🙂" * (id_bytes // 4) + "x" * (id_bytes % 4)
    request = mcp.begin_call("result", **args, rpc_id=padded_id, meta={"threadId": CODEX_THREAD})
    assert mcp.receive_call(request) == fixed
    assert mcp.wire_size(request) == limit + over
    invocation, seq, audit = _read_audit(lab, mcp, request)
    assert audit["frame_bytes"] == audit["bytes_written"] == limit + over
    [observation] = audit["host_observations"]
    assert observation[1] == "completed"
    _wait_for_read_audit(lab, seq)
    [(consumed,)] = db_read(lab, """
        SELECT he.consumption_json FROM host_event he JOIN host_subscription hs USING(ticket)
        WHERE hs.host='codex' AND hs.host_session=? AND hs.operation_id=? AND he.event_key='completed'
    """, (CODEX_THREAD, turn["operation_id"]))
    if over:
        assert consumed is None
    else:
        proof = json.loads(consumed)
        assert proof["source"] == "codex_stdout" and proof["invocation_id"] == invocation
        assert proof["frame_bytes"] == limit
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1


def test_claude_dsh_automatic_permission_never_wakes_and_terminal_uses_original_fields(lab):
    startup, session = prefix(lab, "dsh")
    request = callback("policy", "session/request_permission", session,
                       toolCall={"toolCallId": "inspect", "title": "Inspect test data"},
                       options=original_options())
    decision = selected("policy", "approve_once")
    lab.peers.plan("dsh", [*startup, request, decision, {"gate": "hold-native-terminal"},
                          *terminal_steps(session, "原轮正常结束")])
    mcp = lab.serve("--claude-hook-wake", client_name="claude-code")
    initial, payload = _claude_call(
        mcp, "dispatch", {"provider": "dsh", "workspace": str(lab.workspace),
                          "instruction": "offline frame fixture", "request_key": "claude-dsh"}, "toolu_dsh",
    )
    lab.peers.wait_gate("dsh", "hold-native-terminal")
    env = _child_patch(lab, "from chancery.hosts import claude\nclaude.WATCH_SECONDS = 0.3\n")
    silent = lab.cli("hook", "watch", "--state-dir", lab.root, input=payload, timeout=3, env=env)
    assert (silent.returncode, silent.stdout, silent.stderr) == (0, "", "")
    assert _claude_claims(lab, initial) == {}
    lab.peers.release("dsh", "hold-native-terminal")
    _, event = _claude_raw_line(lab, payload)
    head = _terminal(mcp, initial["task_id"])
    _known_event(event, head, kind="completed")
    assert ref(head) == ref(event["ref"])
    assert head["state"] == "prompt_ended" and "pending_requests" not in head
    assert [frame for frame in lab.peers.received("dsh") if "result" in frame] == [decision["recv"]]
    for field in ("prompt_terminal", "terminal_kind", "stop_reason", "final"):
        assert event[field] == head[field], field
