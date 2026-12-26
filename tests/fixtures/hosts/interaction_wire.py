"""Scripted native callbacks derived from the sanitized ACP recordings."""

import hashlib
import json
import time
from copy import deepcopy

from peers.control import EVENT_TIMEOUT, startup_steps


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def prefix(lab, provider, *, connection=1):
    """Keep the recorded handshake; each test specifies the subsequent native exchange."""
    session = f"offline-{provider}-{connection}"
    steps = startup_steps(provider, lab.workspace, session_id=session)
    steps.append({"recv": {"method": "session/prompt", "params": {"sessionId": session}},
                  "capture_id": "first-prompt"})
    return steps, session


def send(**message):
    return {"send": {"jsonrpc": "2.0", **message}}


def update(session, update_type, **fields):
    return send(method="session/update", params={"sessionId": session, "update": {"sessionUpdate": update_type, **fields}})


def answer(session, text):
    return update(session, "agent_message_chunk", content={"type": "text", "text": text})


def callback(identity, method, session, **fields):
    return send(id=identity, method=method, params={"sessionId": session, **fields})


def reply(identity, **fields):
    return {"recv": {"jsonrpc": "2.0", "id": identity, "result": fields}, "exact": True}


def selected(identity, option):
    return reply(identity, outcome={"outcome": "selected", "optionId": option})


def original_options():
    return [
        {"optionId": "approve_once", "kind": "allow_once", "name": "Approve once"},
        {"optionId": "approve_always", "kind": "allow_always", "name": "Approve for this session"},
        {"optionId": "reject", "kind": "reject_once", "name": "Reject"},
    ]


def text_block(text):
    return [{"type": "content", "content": {"type": "text", "text": text}}]


def bash_input(session, args, *, tool="offline-bash"):
    return update(session, "tool_call_update", toolCallId=tool, status="in_progress",
                  content=text_block(json.dumps(args, ensure_ascii=False, separators=(",", ":"))))


def permission(session, args, *, identity=0, tool="offline-bash", options=None, preview=None):
    """Kimi's recorded Bash display uses a shortened preview of cumulative input."""
    command = args["command"]
    if preview is None:
        preview = command if len(command) <= 50 else command[:50] + "…"
    started = update(session, "tool_call", toolCallId=tool, title="Bash", kind="execute", status="pending",
                     content=text_block(""))
    request = callback(identity, "session/request_permission", session,
                       toolCall={"toolCallId": tool, "title": "Bash",
                                 "content": text_block("Requesting approval to Running: " + preview)},
                       options=deepcopy(original_options() if options is None else options))
    return [started, bash_input(session, args, tool=tool), request]


def terminal_steps(session, text, *, binding="first-prompt"):
    terminal = {**send(result={"stopReason": "end_turn"}), "reply_to": binding}
    return [answer(session, text), terminal]


def read_completed_result(mcp, event, original, *, meta=None):
    """Follow the completion hint using the reminder's original reference."""
    assert event["event"] == "completed"
    hint = event["hint"]
    assert hint.startswith("用 result 按原 turn_id 读取正文和归属。")
    assert all(term in hint for term in ('仅在排查异常或审计实际模型与强度时', 'section="configuration"',
                                        "turn_configuration.effective.fields.<字段>", "unknown", "原因"))
    ref = event.get("ref", event)
    assert ref["turn_id"]
    fields = ("task_id", "operation_id", "turn_id")
    assert all(ref[field] == original[field] for field in fields)
    if configuration := event.get("configuration_read"):
        assert configuration == {"tool": "result", "arguments": {
            "task_id": ref["task_id"], "turn_id": ref["turn_id"], "section": "configuration",
        }}
        assert all(term in hint for term in ("turn_configuration.effective.steps[]", "step_ref", "level、value、source"))
    page = mcp.call("result", task_id=ref["task_id"], turn_id=ref["turn_id"], meta=meta)
    assert page["source"] == "answer" and "answer_attribution" in page
    assert all(page[field] == original[field] for field in fields)
    return page


def assert_interaction_hint(item):
    hint = item["hint"]
    kind = item["kind"] if "kind" in item else item["pending_requests"][0]["kind"]
    verify = {
        "question": "原问题和允许的答复",
        "permission": "原权限请求、审阅原件和允许的答复",
    }[kind]
    clauses = (verify, "用户授权", "respond", "处理后再继续等")
    offsets = [hint.index(clause) for clause in clauses]
    assert offsets == sorted(offsets), hint


def assert_original_read(item, original):
    reference = {key: original[key] for key in ("task_id", "operation_id", "turn_id")}
    assert item["read"] == {"tool": "wait", "arguments": {"tasks": [reference], "seconds": 0}}, item
    assert "respond" not in item.get("hint", ""), item


def until(read, matches, *, description, timeout=EVENT_TIMEOUT):
    deadline = time.monotonic() + timeout
    while True:
        value = read()
        if matches(value):
            return value
        assert time.monotonic() < deadline, f"{description}: {value!r}"
        time.sleep(.01)


def waiting(mcp, task_id, kind):
    state = "waiting_for_approval" if kind == "permission" else "waiting_for_user"
    head = mcp.call("wait", task_id=task_id, seconds=25)
    assert head["state"] == state and head["wait_timed_out"] is False, head
    requests = [item for item in head["pending_requests"] if item["kind"] == kind]
    assert len(requests) == 1, head
    return head, requests[0]


def no_send(reply, *codes):
    assert reply["code"] in codes, reply
    assert reply["this_call_may_have_sent"] is False, reply


def assert_receipt(receipt, head, pending):
    for key in ("task_id", "operation_id", "turn_id"):
        assert receipt[key] == head[key], receipt
    assert receipt["request_id"] == pending["request_id"], receipt
    assert receipt["delivery"]["state"] in {"sent", "confirmed"}, receipt
    assert receipt["write_status"] == "written", receipt
    assert receipt["action_id"]


def wire_digest(frame):
    raw = json.dumps({"jsonrpc": "2.0", **frame}, ensure_ascii=False, separators=(",", ":")) + "\n"
    return hashlib.sha256(raw.encode()).hexdigest()
