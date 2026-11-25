"""Check the Codex fixture and its process controls independently of Chancery."""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys

import pytest

from tests.contract.test_peers import WireClient
from tests.peers.codex_frames import (
    FINAL_TEXT,
    THREAD_ID,
    TURN_ID,
    callback_step,
    completed_steps,
    frame,
    history_steps,
    initialize_steps,
    resolved_step,
    respond_to,
    resume_steps,
    terminal_turn,
    thread_steps,
    turn_steps,
    user_item,
)
from tests.peers.control import BINARIES, PeerControl


APP_SERVER = ("app-server", "--listen", "stdio://")
TEXT = "isolated fixture input"
CLIENT_ID = "fixture-client-request"


def start(lab):
    return WireClient(lab.start(BINARIES["codex"], *APP_SERVER))


@pytest.fixture
def reconnecting_wire(lab):
    next_input, client_output = os.pipe()
    client_input, next_output = os.pipe()
    with os.fdopen(client_output, "wb", buffering=0) as sender, os.fdopen(client_input, "rb", buffering=0) as reader:
        try:
            script = Path(__file__).resolve().parents[1] / "peers" / "codex_reconnect.py"
            process = lab.start(sys.executable, "-B", script, *APP_SERVER,
                                pass_fds=(next_input, next_output), env={
                                    "CHANCERY_PEER_RECONNECT_READ_FD": str(next_input),
                                    "CHANCERY_PEER_RECONNECT_WRITE_FD": str(next_output),
                                })
        finally:
            os.close(next_input)
            os.close(next_output)
        original = WireClient(process)

        def reconnect():
            process.stdin.close()
            assert original.read() == b""
            original.reader.join(timeout=5)
            assert not original.reader.is_alive() and process.poll() is None
            process.stdout.close()
            process.stdin, process.stdout = sender, reader
            return WireClient(process)

        yield original, reconnect


def read(wire):
    message = json.loads(wire.read())
    assert "jsonrpc" not in message
    return message


def request(wire, method, params, rpc_id):
    wire.send({"id": rpc_id, "method": method, "params": params})


def reply(wire, rpc_id):
    message = read(wire)
    assert type(message["id"]) is type(rpc_id)
    assert message["id"] == rpc_id
    return message


def initialize(wire):
    request(wire, "initialize", {
        "clientInfo": {"name": "codex-fixture-check", "version": "1"},
        "capabilities": {"experimentalApi": True},
    }, 0)
    assert "0.171.0" in reply(wire, 0)["result"]["userAgent"]
    wire.send({"method": "initialized"})


def create_thread(wire, workspace):
    request(wire, "thread/start", {"cwd": str(workspace), "historyMode": "paginated"}, "0")
    result = reply(wire, "0")["result"]
    assert result["thread"]["id"] == THREAD_ID
    assert result["thread"]["historyMode"] == "paginated"
    assert result["cwd"] == str(workspace)
    assert result["approvalPolicy"] == "on-request"
    assert result["approvalsReviewer"] == "auto_review"
    assert result["sandbox"]["type"] == "workspaceWrite"
    event = read(wire)
    assert event["method"] == "thread/started"
    assert event["params"]["thread"]["id"] == THREAD_ID


def begin_turn(wire, *, rpc_id=1):
    request(wire, "turn/start", {
        "threadId": THREAD_ID,
        "input": [{"type": "text", "text": TEXT, "text_elements": []}],
        "clientUserMessageId": CLIENT_ID,
    }, rpc_id)


def start_turn_events(wire, rpc_id=1):
    assert reply(wire, rpc_id)["result"]["turn"]["id"] == TURN_ID
    assert read(wire)["method"] == "thread/status/changed"
    started = read(wire)
    assert started["method"] == "turn/started"
    assert started["params"]["threadId"] == THREAD_ID
    assert started["params"]["turn"]["startedAt"] is not None


def read_turns(wire, *, rpc_id="turns", **extra):
    request(wire, "thread/turns/list", {
        "threadId": THREAD_ID, "itemsView": "notLoaded", **extra,
    }, rpc_id)
    return reply(wire, rpc_id)["result"]


def read_items(wire, turn_id, *, rpc_id="items", **extra):
    request(wire, "thread/items/list", {"threadId": THREAD_ID, "turnId": turn_id, **extra}, rpc_id)
    return reply(wire, rpc_id)["result"]


def sent(lab, method, *, connection=1):
    return [event["message"] for event in lab.peers.events("codex", connection=connection)
            if event["event"] == "send" and event["message"].get("method") == method]


def callback_replies(lab, *, connection=1):
    return [message for message in lab.peers.received("codex", connection=connection)
            if "method" not in message and "result" in message]


def test_codex_probe_does_not_claim_a_connection(lab):
    process = lab.start(BINARIES["codex"], "--version")
    output, error = process.communicate(timeout=5)
    assert (process.returncode, output, error) == (0, b"codex-cli 0.171.0\n", b"")
    assert lab.peers.events("codex") == []


def test_codex_three_gates_and_optional_history(lab):
    terminal = completed_steps(before_completed="terminal")
    final_item = next(step["send"]["params"]["item"] for step in terminal
                      if step.get("send", {}).get("method") == "item/completed")
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace),
        *history_steps(lab.workspace, turns=[[terminal_turn()]],
                       items={TURN_ID: [[user_item(CLIENT_ID, text=TEXT)], [final_item]]}),
        *turn_steps(before_reply="written", before_started="started"), *terminal,
    ])
    wire = start(lab)
    initialize(wire)
    create_thread(wire, lab.workspace)
    begin_turn(wire)
    lab.peers.wait_gate("codex", "written")
    writes = lab.peers.received("codex", method="turn/start")
    assert [write["params"]["clientUserMessageId"] for write in writes] == [CLIENT_ID]
    assert not any(event.get("message", {}).get("id") == 1 and event["event"] == "send"
                   for event in lab.peers.events("codex"))
    lab.peers.release("codex", "written")
    assert reply(wire, 1)["result"]["turn"]["id"] == TURN_ID
    lab.peers.wait_gate("codex", "started")
    assert not sent(lab, "turn/started")
    request(wire, "thread/read", {"threadId": THREAD_ID, "includeTurns": False}, "observe")
    assert reply(wire, "observe")["result"]["thread"]["id"] == THREAD_ID
    lab.peers.release("codex", "started")
    assert read(wire)["method"] == "thread/status/changed"
    assert read(wire)["method"] == "turn/started"
    assert read(wire)["method"] == "item/started"
    assert "".join(read(wire)["params"]["delta"] for _ in range(2)) == FINAL_TEXT
    assert read(wire)["params"]["item"] == final_item
    lab.peers.wait_gate("codex", "terminal")
    assert not sent(lab, "turn/completed")
    lab.peers.release("codex", "terminal")
    assert read(wire)["method"] == "thread/status/changed"
    completion = read(wire)
    assert completion["method"] == "turn/completed"
    assert completion["params"]["turn"]["itemsView"] == "summary"
    # The client can ask for the known turn's items before listing turns.
    first = read_items(wire, TURN_ID, cursor=None, limit=1)
    assert first["data"][0]["item"]["clientId"] == CLIENT_ID
    last = read_items(wire, TURN_ID, rpc_id=5, cursor=first["nextCursor"], limit=1)
    assert last["nextCursor"] is None
    assert last["data"][0]["turnId"] == TURN_ID
    assert last["data"][0]["item"] == final_item
    assert read_turns(wire)["data"][0]["completedAt"] is not None
    wire.finish()
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def test_codex_optional_query_does_not_consume_an_unscripted_write(lab):
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace), {"gate": "before-shutdown"},
    ])
    wire = start(lab)
    initialize(wire)
    lab.peers.wait_gate("codex", "before-shutdown")
    begin_turn(wire)
    request(wire, "thread/read", {"threadId": THREAD_ID, "includeTurns": False}, "observe")
    assert reply(wire, "observe")["result"]["thread"]["id"] == THREAD_ID
    lab.peers.release("codex", "before-shutdown")
    rejected = lab.peers.wait_for("codex", lambda event: event["event"] == "unexpected")
    assert rejected["message"]["method"] == "turn/start"
    assert lab.peers.received("codex", method="turn/start") == [rejected["message"]]
    wire.finish(code=1)


def test_codex_items_page_error_is_served_for_the_cursor_from_the_first_reply(lab):
    error = {"code": -32602, "message": "missing history page"}
    first_item = user_item(CLIENT_ID)
    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, items={TURN_ID: [[first_item], []]},
                       item_page_errors={TURN_ID: {2: error}}),
    ])
    wire = start(lab)
    initialize(wire)
    first = read_items(wire, TURN_ID)
    assert first["data"][0]["item"] == first_item and first["nextCursor"]
    request(wire, "thread/items/list", {
        "threadId": THREAD_ID, "turnId": TURN_ID, "cursor": first["nextCursor"],
    }, "broken-page")
    assert reply(wire, "broken-page") == {"id": "broken-page", "error": error}
    wire.finish()


def test_a_fault_rule_with_the_wrong_cursor_is_reported_as_unreached(lab):
    control = PeerControl(lab.directory / "unmatched")
    control.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, items={TURN_ID: [[user_item(CLIENT_ID)], []]}),
        respond_to("thread/items/list", {"threadId": THREAD_ID, "turnId": TURN_ID, "cursor": "wrong-cursor"},
                   {"error": {"code": -32602, "message": "unreachable"}}, fault="bad-history-cursor"),
    ])
    wire = WireClient(lab.start(BINARIES["codex"], *APP_SERVER, env=control.env))
    initialize(wire)
    first = read_items(wire, TURN_ID)
    assert read_items(wire, TURN_ID, cursor=first["nextCursor"])["data"] == []
    wire.finish()
    with pytest.raises(AssertionError, match="bad-history-cursor"):
        control.check_faults()


@pytest.mark.parametrize("scripted", [False, True], ids=["responder", "scripted-send"])
def test_unlabeled_unconfirmed_terminal_is_required_until_its_reply_is_sent(lab, scripted):
    turn = terminal_turn(status="interrupted", completed_at=False)
    history = history_steps(lab.workspace, turns=[[turn]], other_process=True)
    [responder] = [step["respond_to"] for step in history
                   if step["respond_to"]["recv"]["method"] == "thread/turns/list"
                   and "cursor" not in step["respond_to"]["recv"]["params"]]
    if scripted:
        history = [
            {"recv": responder["recv"], "capture_id": "history"},
            {"send": responder["send"], "reply_to": "history"},
        ]
    lab.peers.plan("codex", [*initialize_steps(), *history])
    with pytest.raises(AssertionError, match="unconfirmed-history-terminal"):
        lab.peers.check_faults()
    wire = start(lab)
    initialize(wire)
    view = read_turns(wire, rpc_id="history-reply")
    assert view["data"] == [turn] and view["nextCursor"] is None
    wire.finish()
    [hit] = [event for event in lab.peers.events("codex") if event["event"] == "fault_hit"]
    assert hit["fault"].endswith("unconfirmed-history-terminal") and hit["rpc_id"] == "history-reply"
    lab.peers.check_faults()


def test_unlabeled_numeric_history_cursor_has_a_required_hit(lab):
    query = {"threadId": THREAD_ID, "itemsView": "notLoaded"}
    result = {"data": [], "nextCursor": 42}
    lab.peers.plan("codex", [*initialize_steps(), respond_to("thread/turns/list", query, {"result": result})])
    with pytest.raises(AssertionError, match="malformed-history-cursor"):
        lab.peers.check_faults()
    wire = start(lab)
    initialize(wire)
    assert read_turns(wire, rpc_id="numeric-cursor") == result
    wire.finish()
    [hit] = [row for row in lab.peers.events("codex") if row["event"] == "fault_hit"]
    assert hit["fault"].endswith("malformed-history-cursor") and hit["rpc_id"] == "numeric-cursor"
    lab.peers.check_faults()


def test_peer_records_script_failure_exit_after_host_stderr_is_closed(lab):
    lab.peers.plan("codex", [{"recv": {"method": "turn/start"}}])
    process = lab.start(BINARIES["codex"], *APP_SERVER)
    process.stderr.close()
    process.stdin.write(b'{"id":')
    process.stdin.close()
    assert process.wait(timeout=5) == 1
    assert [row["event"] for row in lab.peers.events("codex")][-3:] == ["recv_raw", "error", "exit"]
    assert lab.peers.events("codex")[-1]["code"] == 1


@pytest.mark.parametrize("matches", [0, 1, 2])
def test_codex_disconnect_after_write_leaves_paginated_evidence(lab, matches):
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), turn_steps()[0],
        {"gate": "accepted-write"}, {"exit": 17},
    ])
    first = start(lab)
    initialize(first)
    create_thread(first, lab.workspace)
    begin_turn(first)
    lab.peers.wait_gate("codex", "accepted-write")
    (original,) = lab.peers.received("codex", method="turn/start")
    saved_id = original["params"]["clientUserMessageId"]
    other_turn = "00000000-0000-7000-8000-fffffffffffe"
    first_turn_items = [
        [user_item("unrelated", item_id="prior-message")],
        [user_item(saved_id if matches else "other-user-entry")],
    ]
    other_turn_items = [[user_item(saved_id if matches == 2 else "another", item_id="other-message")]]
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, optional=True),
        *history_steps(lab.workspace, turns=[[terminal_turn(other_turn)], [terminal_turn()]],
                       items={TURN_ID: first_turn_items, other_turn: other_turn_items}),
    ], connection=2)
    lab.peers.release("codex", "accepted-write")
    assert first.read() == b""
    assert first.child.wait(timeout=5) == 17
    assert not sent(lab, "turn/started")

    second = start(lab)
    initialize(second)
    first_page = read_turns(second)
    assert first_page["data"][0]["id"] == other_turn
    request(second, "thread/resume", {"threadId": THREAD_ID, "cwd": str(lab.workspace),
                                      "excludeTurns": True}, "reattach")
    assert reply(second, "reattach")["result"]["thread"]["id"] == THREAD_ID
    second_page = read_turns(second, cursor=first_page["nextCursor"])
    assert second_page["nextCursor"] is None
    found = []
    for turn in first_page["data"] + second_page["data"]:
        params = {}
        while True:
            page = read_items(second, turn["id"], **params)
            for row in page["data"]:
                if row["turnId"] == turn["id"] and row["item"]["type"] == "userMessage":
                    if row["item"]["clientId"] == saved_id:
                        found.append(turn["id"])
            if page["nextCursor"] is None:
                break
            params["cursor"] = page["nextCursor"]
    assert found == [[], [TURN_ID], [other_turn, TURN_ID]][matches]
    second.finish()
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert lab.peers.received("codex", connection=2, method="turn/start") == []


def test_codex_observer_does_not_own_the_running_thread(lab):
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(),
        {"gate": "owner-running"}, *completed_steps(),
    ])
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, conflict=True, optional=True),
        *history_steps(lab.workspace, turns=[[terminal_turn(status="interrupted", completed_at=False)]],
                       items={TURN_ID: [[user_item(CLIENT_ID)]]}, other_process=True),
        respond_to("turn/start", {"threadId": THREAD_ID},
                   {"error": frame("second-writer-turn-not-found", thread_id=THREAD_ID)["error"]}),
        {"gate": "owner-completed"},
        *history_steps(lab.workspace, turns=[[terminal_turn()]], other_process=True),
        {"mark": "terminal-history"},
    ], connection=2)
    owner = start(lab)
    initialize(owner)
    create_thread(owner, lab.workspace)
    begin_turn(owner)
    start_turn_events(owner)
    lab.peers.wait_gate("codex", "owner-running")

    observer = start(lab)
    initialize(observer)
    lab.peers.wait_gate("codex", "owner-completed", connection=2)
    (view,) = read_turns(observer)["data"]
    assert (view["id"], view["status"], view["completedAt"]) == (TURN_ID, "interrupted", None)
    assert read_items(observer, TURN_ID)["data"][0]["item"]["clientId"] == CLIENT_ID
    request(observer, "thread/resume", {"threadId": THREAD_ID, "cwd": str(lab.workspace),
                                        "excludeTurns": True}, 1)
    conflict = reply(observer, 1)["error"]
    assert conflict == {"code": -32600, "message": f"thread {THREAD_ID} already has an active writer"}
    assert owner.child.poll() is None
    assert lab.peers.received("codex", connection=2, method="turn/start") == []
    # Deliberately reproduce the native rejected request after proving the read-only prefix.
    begin_turn(observer, rpc_id="not-owner")
    assert reply(observer, "not-owner")["error"]["message"] == f"thread not found: {THREAD_ID}"

    lab.peers.release("codex", "owner-running")
    while (completion := read(owner))["method"] != "turn/completed":
        pass
    assert completion["params"]["turn"]["status"] == "completed"
    lab.peers.release("codex", "owner-completed", connection=2)
    lab.peers.wait_for("codex", lambda event: event.get("name") == "terminal-history", connection=2)
    (view,) = read_turns(observer)["data"]
    assert (view["id"], view["status"]) == (TURN_ID, "completed")
    assert view["completedAt"] is not None
    owner.finish()
    observer.finish()


def test_codex_repeated_native_item_keeps_typed_callback_ids(lab):
    first_result = {"decision": "accept"}
    second_result = {"decision": "cancel"}
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(),
        callback_step("command-stdin-first", workspace=lab.workspace, rpc_id=1, label="integer"),
        {"recv": {"result": first_result}, "reply_to": "integer", "exact": True},
        resolved_step(1),
        callback_step("command-stdin-second", workspace=lab.workspace, rpc_id="1", label="string"),
        {"recv": {"result": second_result}, "reply_to": "string", "exact": True},
        resolved_step("1"),
    ])
    wire = start(lab)
    initialize(wire)
    create_thread(wire, lab.workspace)
    begin_turn(wire, rpc_id="1")
    start_turn_events(wire, "1")
    first = read(wire)
    assert type(first["id"]) is int and first["id"] == 1
    wire.send({"id": first["id"], "result": first_result})
    assert read(wire)["params"]["requestId"] == 1
    second = read(wire)
    assert type(second["id"]) is str and second["id"] == "1"
    assert second["params"]["itemId"] == first["params"]["itemId"]
    assert second["params"]["approvalId"] != first["params"]["approvalId"]
    wire.send({"id": second["id"], "result": second_result})
    assert read(wire)["params"]["requestId"] == "1"
    wire.finish()
    assert callback_replies(lab) == [{"id": 1, "result": first_result}, {"id": "1", "result": second_result}]


LIFECYCLES = [
    ("command", "command-original", "command-resent"),
    ("file", "file-original", "file-resent"),
    ("permissions", "permissions-original", "permissions-resent"),
    ("question", "question-original", "question-resent"),
    ("mcp", "mcp-original", "mcp-resent"),
]


@pytest.mark.parametrize(("kind", "request_name", "resent_name"), LIFECYCLES)
def test_codex_callback_resent_after_new_connection_to_same_process(
    lab, reconnecting_wire, kind, request_name, resent_name,
):
    answer = frame(f"{kind}-reconnect-answer")["result"]
    scope = [callback_step("file-original-item", workspace=lab.workspace)] if kind == "file" else []
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(),
        *scope,
        callback_step(request_name, workspace=lab.workspace),
    ])
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, active=True),
        {"gate": "before-resend"},
        callback_step(resent_name, workspace=lab.workspace, label="pending"),
        {"recv": {"result": answer}, "reply_to": "pending", "exact": True},
        resolved_step(frame(resent_name)["id"]),
    ], connection=2)

    original, reconnect = reconnecting_wire
    initialize(original)
    create_thread(original, lab.workspace)
    begin_turn(original)
    start_turn_events(original)
    file_event = read(original) if scope else None
    callback = read(original)
    if file_event:
        assert file_event["method"] == "item/started"
        item = file_event["params"]["item"]
        assert item["type"] == "fileChange" and item["changes"]
        assert item["id"] == callback["params"]["itemId"]
        for field in ("threadId", "turnId"):
            assert file_event["params"][field] == callback["params"][field]
    assert callback_replies(lab) == []

    fresh = reconnect()
    initialize(fresh)
    request(fresh, "thread/resume", {"threadId": THREAD_ID, "cwd": str(lab.workspace),
                                     "excludeTurns": True}, "new-connection")
    assert reply(fresh, "new-connection")["result"]["thread"]["id"] == THREAD_ID
    lab.peers.wait_gate("codex", "before-resend", connection=2)
    for connection in (1, 2):
        [started] = [row for row in lab.peers.events("codex", connection=connection) if row["event"] == "start"]
        assert started["pid"] == fresh.child.pid
    assert not sent(lab, callback["method"], connection=2)
    assert callback_replies(lab, connection=2) == []
    lab.peers.release("codex", "before-resend", connection=2)
    resent = read(fresh)
    assert resent == callback
    fresh.send({"id": resent["id"], "result": answer})
    assert read(fresh)["params"]["requestId"] == callback["id"]
    fresh.finish()
    assert callback_replies(lab, connection=2) == [{"id": callback["id"], "result": answer}]


@pytest.mark.parametrize("kind", ["command", "file", "permissions", "question", "mcp"])
def test_codex_late_native_callback_reply_does_not_change_terminated_turn(lab, kind):
    request_name = f"{kind}-late-request"
    callback = frame(request_name, workspace=lab.workspace, thread_id=THREAD_ID, turn_id=TURN_ID)
    late = frame(f"{kind}-late-answer", workspace=lab.workspace)["result"]
    resolved = frame(f"{kind}-late-resolved", thread_id=THREAD_ID)
    terminal = frame("turn-interrupted", thread_id=THREAD_ID, turn_id=TURN_ID)
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(),
        callback_step(request_name, workspace=lab.workspace, label="pending"),
        {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
         "capture_id": "interrupt"},
        {"send": {"result": frame("interrupt-result")["result"]}, "reply_to": "interrupt"},
        {"send": terminal}, {"send": resolved},
        {"gate": "first-late-answer"},
        {"recv": {"result": late}, "reply_to": "pending", "exact": True},
        *history_steps(lab.workspace, turns=[[terminal["params"]["turn"]]]),
        {"mark": "late-answer-observed"},
    ])
    wire = start(lab)
    initialize(wire)
    create_thread(wire, lab.workspace)
    begin_turn(wire)
    start_turn_events(wire)
    assert read(wire) == callback
    if kind == "permissions":
        assert late["permissions"] == callback["params"]["permissions"]
    request(wire, "turn/interrupt", {"threadId": THREAD_ID, "turnId": TURN_ID}, "interrupt")
    assert reply(wire, "interrupt")["result"] == {}
    assert read(wire) == terminal
    assert read(wire)["params"]["requestId"] == callback["id"]
    lab.peers.wait_gate("codex", "first-late-answer")
    assert callback_replies(lab) == []
    wire.send({"id": callback["id"], "result": late})
    lab.peers.release("codex", "first-late-answer")
    lab.peers.wait_for("codex", lambda event: event.get("name") == "late-answer-observed")
    assert read_turns(wire)["data"] == [terminal["params"]["turn"]]
    wire.finish()
    assert callback_replies(lab) == [{"id": callback["id"], "result": late}]
