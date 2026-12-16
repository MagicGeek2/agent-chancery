"""Host boundaries measured on the actual hook and MCP wire."""

from hashlib import sha256
import json

import pytest

from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from conftest import encode
from fixtures.hosts.interaction_wire import (
    assert_original_read, callback, original_options, permission, prefix, selected, terminal_steps, waiting,
)
from tests.contract.mcp_cases import db_read, ref
from tests.contract.test_hosts import (
    CLAUDE_SESSION, CODEX_THREAD, _Queue, _child_patch, _claude_claims, _codex_deliveries, _dispatch, _known_event,
    _read_audit, _terminal, _wait_for_read_audit,
)
from tests.contract.test_v025_hosts import ClaudeHooks


pytestmark = pytest.mark.v024("b")


def _claude_permission(lab, mcp, connection, padding):
    startup, session = prefix(lab, "kimi", connection=connection)
    options = original_options()
    options[0]["name"] += " 蓝🙂 " + padding
    scope = {"command": "printf 'offline'", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", [*startup, *permission(session, scope, options=options), {"gate": "permission"}],
                   connection=connection)
    initial, payload = ClaudeHooks(lab).call(
        mcp, "dispatch",
        {"provider": "kimi", "workspace": str(lab.workspace), "instruction": "offline frame fixture",
         "request_key": f"frame-{connection}"}, CLAUDE_SESSION, f"toolu_frame_{connection}",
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


@pytest.mark.parametrize("padding", ["", "🙂" * 16385], ids=["small-review", "oversize-review"])
def test_claude_permission_stderr_only_has_the_read_reference(lab, padding):
    limit = 65_536
    with open_state(lab.root) as state:
        policy = b'schema=1\n[permissions.kimi]\nallowed=["default"]\ndefault="default"\n'
        publish_policy(state, policy, expected_revision=read_file(state.root).revision, source="policy_edit")
    mcp = lab.serve("--claude-hook-wake", client_name="claude-code")
    initial, head, request, payload = _claude_permission(lab, mcp, 1, padding)
    assert (len(encode(request)) > limit) is bool(padding)
    raw, event = _claude_raw_line(lab, payload)
    _known_event(event, head, kind="needs_interaction", request=request)
    assert len(raw) <= limit
    assert not {"permission", "permission_review", "respond_args", "options", "scope"} & event.keys()
    assert_original_read(event, head)
    assert event["request_read"] == request["request_read"]
    assert "🙂".encode() not in raw
    [(state, claim, receipt, consumed)] = db_read(lab, """
        SELECT d.state,d.claim,d.receipt,d.consumption FROM delivery d JOIN subscription s ON s.id=d.sub
        WHERE s.ticket=? AND d.event_key='needs_interaction'
    """, (initial["claude_wakeup"]["ticket"],))
    assert state == "host_received" and consumed is None
    assert json.loads(claim)["recipient"]["session"] == CLAUDE_SESSION
    assert json.loads(receipt) == {"v": 1, "frame_bytes": len(raw), "bytes_written": len(raw),
                                   "flushed": True, "zero_effect": False}
    assert mcp.call("status", task_id=head["task_id"])["pending_requests"] == [request]
    assert not [frame for frame in lab.peers.received("kimi") if "result" in frame]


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
    [turn] = json.loads(body["text"])
    assert body["offset"] == 0 and body["eof"] is True and body["stop_reason"] == "end_turn"
    assert ref(body) == ref(turn) and body["operation_id"] == initial["operation_id"] and body["prompt_terminal"]
    assert body["terminal_kind"] == turn["terminal_kind"] == "completed"
    args = {"task_id": task, "section": "turns", "turn_id": turn["turn_id"]}
    baseline = mcp.begin_call("result", **args, rpc_id="probe-fixed")
    fixed = mcp.receive_call(baseline)
    id_bytes = limit + over - (mcp.wire_size(baseline) - len(baseline.encode()))
    padded_id = "🙂" * (id_bytes // 4) + "x" * (id_bytes % 4)
    mcp.capture_wire(padded_id)
    request = mcp.begin_call("result", **args, rpc_id=padded_id, meta={"threadId": CODEX_THREAD})
    assert mcp.receive_call(request) == fixed
    raw = mcp.raw_frame(request)
    assert raw.endswith(b"\n") and raw.count(b"\n") == 1 and len(raw) == limit + over
    assert "🙂".encode() in raw
    invocation, seq, audit = _read_audit(lab, mcp, request)
    assert audit["frame_bytes"] == audit["bytes_written"] == limit + over
    assert audit["wire_sha256"] == sha256(raw).hexdigest()
    [observation] = audit["host_observations"]
    assert observation[1] == "completed"
    _wait_for_read_audit(lab, seq)
    [(_, consumed)] = _codex_deliveries(lab, turn, "completed")
    if over:
        assert consumed is None
    else:
        assert json.loads(consumed) == {"v": 1, "invocation_id": invocation, "frame_bytes": limit}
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
    initial, payload = ClaudeHooks(lab).call(
        mcp, "dispatch", {"provider": "dsh", "workspace": str(lab.workspace),
                          "instruction": "offline frame fixture", "request_key": "claude-dsh"}, CLAUDE_SESSION, "toolu_dsh",
    )
    lab.peers.wait_gate("dsh", "hold-native-terminal")
    env = _child_patch(lab, "from chancery.hosts import claude\nclaude.WATCH_SECONDS = 0.3\n")
    silent = lab.cli("hook", "watch", "--state-dir", lab.root, input=payload, timeout=3, env=env)
    assert (silent.returncode, silent.stdout, silent.stderr) == (0, "", "")
    assert _claude_claims(lab, initial) == {}
    assert mcp.call("status", task_id=initial["task_id"])["pending_requests"] == []
    lab.peers.release("dsh", "hold-native-terminal")
    raw, event = _claude_raw_line(lab, payload)
    head = _terminal(mcp, initial["task_id"])
    _known_event(event, head, kind="completed")
    assert ref(head) == ref(event["ref"])
    assert head["state"] == "completed" and head["pending_requests"] == []
    assert len(raw) <= 65_536
    assert [frame for frame in lab.peers.received("dsh") if "result" in frame] == [decision["recv"]]
    for field in ("prompt_terminal", "terminal_kind", "stop_reason", "final"):
        assert event[field] == head[field], field
