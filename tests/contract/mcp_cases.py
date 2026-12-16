"""Native steps and assertions shared by the stdio contract cases."""

import hashlib
import json
import sqlite3
import time
import uuid
from contextlib import closing

from peers.control import EVENT_TIMEOUT, recorded_steps, recording, startup_steps


def eventually(read, check, *, timeout=EVENT_TIMEOUT):
    deadline = time.monotonic() + timeout
    while True:
        value = read()
        if check(value):
            return value
        assert time.monotonic() < deadline, repr(value)[:1800]
        time.sleep(0.01)


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def db_read(lab, sql, args=()):
    database = lab.root / "store" / "state.sqlite3"
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(sql, args).fetchall()


def interaction_requests(lab, task_id):
    fields = ("task_id", "operation_id", "turn_id", "connection_id", "owner_epoch", "native_turn_id", "request_id",
              "state", "generation", "sequence", "method", "rpc", "body", "sha256", "binding")
    rows = db_read(lab, """
        SELECT t.task_id,o.operation_id,b.turn_id,i.conn,b.owner_epoch,b.native_turn,i.request_id,i.state,
               i.generation,i.seq,i.method,i.rpc,i.body,lower(hex(i.sha)),i.binding
        FROM interaction i JOIN turn b ON b.op=i.op JOIN operation o ON o.id=i.op JOIN task t ON t.id=o.task
        WHERE t.task_id=? AND i.part='request' ORDER BY i.id
    """, (task_id,))
    return [dict(zip(fields, row, strict=True)) for row in rows]


def action_attempts(lab, action_id):
    from chancery.state.modeb_store import action_attempts as decode

    [(receipt,)] = db_read(lab, "SELECT receipt FROM action WHERE action_id=?", (action_id,))
    return decode(receipt)


def ref(reply):
    return {name: reply[name] for name in ("task_id", "operation_id", "turn_id") if reply.get(name) is not None}


def accepted(reply, provider):
    assert "code" not in reply, reply
    assert reply["provider"] == provider and reply["replayed"] is False, reply
    assert uuid.UUID(reply["task_id"]) and uuid.UUID(reply["operation_id"]), reply
    assert reply["request_key"] and reply["acceptance"], reply
    return reply


def codex_followup_check(lab, receipt, *, connection, after=0):
    def check(head):
        if head.get("operation_id") != receipt["operation_id"] or head.get("write_status") != "not_written":
            return
        methods = [message.get("method") for message in lab.peers.received("codex", connection=connection)[after:]
                   if message.get("method") not in {"initialize", "initialized"}]
        for index, expected in enumerate(("thread/resume", "turn/start")):
            actual = methods[index] if index < len(methods) else "<no next RPC>"
            if actual != expected:
                break
        else:
            expected, actual = "a written turn/start", "turn/start reported not_written"
        raise AssertionError(f"Codex operation {receipt['operation_id']} was not written on connection {connection}. "
                             f"First RPC divergence: expected {expected}, observed {actual}. "
                             f"Diagnostic: {head.get('diagnostic')}")

    return check


def settled(mcp, task, *, stop="end_turn"):
    head = eventually(
        lambda: mcp.call("wait", task_id=task, seconds=0.1),
        lambda body: body.get("prompt_terminal") is True,
    )
    kind = {"end_turn": "completed", "cancelled": "cancelled", "canceled": "cancelled",
            "interrupted": "cancelled" if head["provider"] == "codex" else "interrupted",
            "max_tokens": "stopped", "max_turn_requests": "stopped", "refusal": "failed"}.get(stop, stop)
    assert head["terminal_kind"] == kind and head["stop_reason"] == stop, head
    assert uuid.UUID(head["turn_id"]), head
    return head


def released_owner(lab, task, epoch):
    from chancery.state.generation import open_state
    from chancery.state.modeb_locks import LeaseIdentity

    with open_state(lab.root) as store, store.read() as db:
        row = db.execute("SELECT owner_epoch,owner_id,head FROM task WHERE task_id=?", (task,)).fetchone()
        if row is None or row["owner_epoch"] < epoch:
            return False
        if row["owner_epoch"] > epoch:
            return True
        head = json.loads(row["head"])
        return not store.active_lease_matches("task", task, LeaseIdentity(**head["lease"]),
                                              owner_id=row["owner_id"], claim_id=head.get("claim_id"))


def retired(lab, mcp, task, *, epoch=1):
    eventually(lambda: released_owner(lab, task, epoch), bool)
    resource = details(mcp, task, "resource", limit=16000)
    assert not resource["attached"]
    assert resource["attachment"]["owner_epoch"] == epoch
    return resource


def refused(reply, code):
    assert reply["code"] == code and reply["this_call_may_have_sent"] is False, reply


def pages(mcp, tool, *, limit=4096, **arguments):
    first = mcp.call(tool, offset=0, limit=limit, **arguments)
    assert "code" not in first, first
    chunks = []
    page = first
    while True:
        offset = sum(map(len, chunks))
        text = page["text"]
        assert page["offset"] == offset
        assert len(text) <= limit
        assert page["next_offset"] == offset + len(text)
        for field in ("task_id", "turn_id", "operation_id", "snapshot_sha256", "total_characters"):
            assert page.get(field) == first.get(field), (field, page, first)
        chunks.append(text)
        assert page["eof"] is (page["next_offset"] == first["total_characters"])
        if page["eof"]:
            break
        assert text, "non-EOF page made no progress"
        more = dict(arguments)
        if (tool == "result" and "request_id" not in arguments
                and arguments.get("section", "answer") == "answer" and first["turn_id"]):
            more["turn_id"] = first["turn_id"]
        page = mcp.call(tool, offset=page["next_offset"], limit=limit,
                        snapshot_sha256=first["snapshot_sha256"], **more)
    text = "".join(chunks)
    assert digest(text) == first["snapshot_sha256"]
    return first, text


def details(mcp, task, section, **arguments):
    page, text = pages(mcp, "result", task_id=task, section=section, **arguments)
    assert page["source"] == section, page
    return json.loads(text)


def objects(value):
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from objects(item)
    elif isinstance(value, list):
        for item in value:
            yield from objects(item)


def field_values(value, key):
    return [item[key] for item in objects(value) if key in item]


def native_session(provider, label="primary"):
    return str(uuid.uuid5(uuid.NAMESPACE_OID, f"chancery-contract/{provider}/{label}"))


def native_recv(method, params, *, capture_id=None):
    step = {"recv": {"jsonrpc": "2.0", "method": method, "params": params}}
    if capture_id is not None:
        step["capture_id"] = capture_id
    return step


def prompt(session, label, text=None):
    params = {"sessionId": session}
    if text is not None:
        params["prompt"] = [{"type": "text", "text": text}]
    return native_recv("session/prompt", params, capture_id=label)


def plan_acp_resume(lab, provider, session, steps, *, connection=2):
    handshake = startup_steps(provider, lab.workspace, session_id=session, resume=True)
    lab.peers.plan(provider, [*handshake, *steps], connection=connection)


def native_result(label, **result):
    return {"send": {"jsonrpc": "2.0", "result": result}, "reply_to": label}


def chunk(provider, session, text, *, message="message-1"):
    update = {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}}
    if provider == "dsh":
        update["messageId"] = message
    return {
        "send": {"jsonrpc": "2.0", "method": "session/update",
                 "params": {"sessionId": session, "update": update}},
    }


def recorded_turn(name, workspace, session):
    """Return the original instruction, native prompt/response steps, and projected answer."""
    provider = name.split("-", 1)[0]
    data = recording(name)
    original_prompt = next(
        f["message"] for f in data["frames"] if f["message"].get("method") == "session/prompt"
    )
    old_session = original_prompt["params"]["sessionId"]
    steps = recorded_steps(name, workspace=workspace, substitutions={old_session: session})
    start = next(i for i, s in enumerate(steps) if s.get("recv", {}).get("method") == "session/prompt")
    answer = "".join(
        update["content"]["text"]
        for s in steps[start + 1:]
        if (update := s.get("send", {}).get("params", {}).get("update", {})).get("sessionUpdate")
        == "agent_message_chunk"
    )
    assert provider == data["provider"]
    return original_prompt["params"]["prompt"][0]["text"], steps[start:], answer


def peer_done(lab, provider, *, connection=1):
    return lab.peers.wait_for(provider, lambda event: event["event"] == "done", connection=connection)


def no_new_native_sessions(lab):
    for provider in ("kimi", "dsh"):
        assert not lab.peers.events(provider), f"unexpected {provider} ACP connection"
