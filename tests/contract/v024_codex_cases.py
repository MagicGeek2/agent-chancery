"""Plan Codex turns with independent MCP and native identities."""

from copy import deepcopy
from contextlib import contextmanager
from hashlib import sha256
import json
from uuid import uuid5, NAMESPACE_URL

from tests.contract.mcp_cases import accepted, codex_evidence_rows, db_read, details, eventually, pages, ref
from peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, agent_message_steps, completed_steps, frame,
    history_steps, initialize_steps, terminal_turn, thread_steps, turn_steps,
)
from tests.contract.v024_cases import CLIENTS, business_frames, connect, dispatch_args, finish_initialize, wait_original


SECOND_TURN = str(uuid5(NAMESPACE_URL, "chancery-contract/v024/codex/second-turn"))
WRONG_TURN = str(uuid5(NAMESPACE_URL, "chancery-contract/v024/codex/wrong-turn"))
WRONG_THREAD = str(uuid5(NAMESPACE_URL, "chancery-contract/v024/codex/wrong-thread"))
CODEX_VERSION = "0.171.0"


def begin_codex(mcp, lab, *, key="codex-first", instruction="Codex offline test", **extra):
    args = dispatch_args(lab, "codex", key, instruction, **extra)
    receipt = accepted(mcp.call("dispatch", **args), "codex")
    assert receipt["acceptance"] == "recorded_before_native_start"
    assert receipt["turn_id"] is None
    return receipt, args


def opening(lab, *, thread_id=THREAD_ID, workspace=None):
    return [*initialize_steps(), *thread_steps(workspace or lab.workspace, thread_id=thread_id)]


@contextmanager
def observe_codex_history(lab, original, *, connection, gate):
    mcp = connect(lab, codex=True, ready=False)
    handshake = mcp.begin("initialize", CLIENTS["claude"])
    read = None

    def reached_history():
        nonlocal read
        query = None
        for event in lab.peers.events("codex", connection=connection):
            assert event["event"] not in {"error", "unexpected"}, event
            if event["event"] == "recv":
                message = event["message"]
                if message.get("method") == "thread/turns/list" and message["params"]["threadId"] == THREAD_ID:
                    query = message
            elif event["event"] == "gate_waiting" and event["gate"] == gate:
                assert query is not None, event
                return query
        if mcp.greeting is None:
            try:
                response = mcp.receive(handshake, timeout=0)
            except TimeoutError:
                return None
            finish_initialize(mcp, response)
            read = mcp.begin_call("wait", tasks=[ref(original)], seconds=1)
        return None

    # The caller releases the native gate before we collect a reply that may
    # itself be waiting for recovery. A fast greeting permits a scoped read first.
    eventually(reached_history, bool, timeout=8)
    yield mcp
    if mcp.greeting is None:
        finish_initialize(mcp, mcp.receive(handshake))
    if read is not None:
        mcp.receive_call(read)


def final_item(text=FINAL_TEXT, *, turn_id=TURN_ID, thread_id=THREAD_ID):
    return agent_message_steps(text=text, turn_id=turn_id, thread_id=thread_id)[-1]["send"]["params"]["item"]


def final_turn(lab, *, turn_id=TURN_ID, thread_id=THREAD_ID, text=FINAL_TEXT,
               history=None, prior_turns=(), hints=(), usage=(), history_page_errors=None):
    history = history if history is not None else [[final_item(text, turn_id=turn_id, thread_id=thread_id)]]
    finished = completed_steps(thread_id=thread_id, turn_id=turn_id, text=text)
    terminal = finished[-1]["send"]["params"]["turn"]
    return [
        *hints,
        *history_steps(lab.workspace, thread_id=thread_id,
                       turns=[[terminal_turn(turn_id)], *prior_turns], items={turn_id: history},
                       item_page_errors={turn_id: history_page_errors} if history_page_errors else None),
        *finished[:-1],
        *({"send": frame(name, thread_id=thread_id, turn_id=turn_id)} for name in usage),
        {"send": {"method": "turn/completed", "params": {"threadId": thread_id, "turn": terminal}}},
    ]


def successful_plan(lab, *, thread_id=THREAD_ID, turn_id=TURN_ID, text=FINAL_TEXT,
                    before_start=None, usage=()):
    return [
        *opening(lab, thread_id=thread_id),
        *turn_steps(thread_id=thread_id, turn_id=turn_id, before_started=before_start),
        *final_turn(lab, thread_id=thread_id, turn_id=turn_id, text=text, usage=usage),
    ]


def codex_head(mcp, receipt, predicate, *, wait=False, timeout=6):
    task = receipt["task_id"]
    read = (lambda: mcp.call("wait", task_id=task, seconds=0.1)) if wait else (
        lambda: mcp.call("status", task_id=task)
    )
    head = eventually(read, predicate, timeout=timeout)
    assert head["provider"] == "codex" and head["operation_id"] == receipt["operation_id"], head
    return head


def codex_answer(mcp, receipt, text=FINAL_TEXT, *, thread_id=THREAD_ID, turn_id=TURN_ID, limit=97, on_status=None):
    def final(state):
        if on_status is not None:
            on_status(state)
        return state.get("final") and state.get("prompt_terminal")

    head = codex_head(mcp, receipt, final, wait=True)
    assert head["prompt_terminal"] and head["terminal_kind"] == "native_stop"
    assert head["state"] == "completed" and head["stop_reason"] == "completed"
    assert head["answer_characters"] == len(text)
    assert head["turn_id"] != turn_id
    row = wait_original(mcp, head)
    assert row["native_start_evidence"] == head["native_start_evidence"]
    turns = details(mcp, receipt["task_id"], "turns", turn_id=head["turn_id"])
    [selected] = turns["turns"]
    assert ref(selected) == ref(head)
    assert (selected["thread_id"], selected["native_turn_id"]) == (thread_id, turn_id), selected
    page, answer = pages(mcp, "result", task_id=receipt["task_id"], turn_id=head["turn_id"], limit=limit)
    assert page["final"] and page["provider"] == "codex"
    assert page["operation_id"] == receipt["operation_id"] and answer == text
    return head


def codex_record(lab, original, reference):
    assert reference["source"] == "codex_app_server"
    [row] = codex_evidence_rows(lab, "event_id=?", (reference["event_id"],))
    task, op, turn, connection, epoch, kind, payload = (row[key] for key in (
        "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch", "kind", "payload",
    ))
    [(owner_epoch,)] = db_read(lab, "SELECT owner_epoch FROM codex_connection WHERE (task_id,connection_id)=(?,?)",
                             (task, connection))
    assert (task, op, turn) == (original["task_id"], original["operation_id"], original["turn_id"])
    assert epoch == owner_epoch and kind == "native_record"
    assert len(payload) == reference["byte_length"] and sha256(payload).hexdigest() == reference["sha256"]
    body = json.loads(payload)
    assert (body["connection_id"], body["owner_epoch"]) == (connection, epoch)
    return body


def prompt_action(mcp, receipt):
    [action] = [row for row in details(mcp, receipt["task_id"], "actions")["actions"]
                if row["kind"] == "prompt" and row["operation_id"] == receipt["operation_id"]]
    return action


def assert_turn_originals(lab, mcp, head, *, thread_id=THREAD_ID, turn_id=TURN_ID):
    [row] = details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])["turns"]
    assert ref(row) == ref(head)
    assert (row["thread_id"], row["native_turn_id"]) == (thread_id, turn_id)
    start = codex_record(lab, head, head["native_start_evidence"]["native_record_ref"])
    stop = codex_record(lab, head, row["terminal_ref"])
    assert start["connection_id"] == stop["connection_id"] == row["connection_id"]
    assert start["owner_epoch"] == stop["owner_epoch"] == row["native_binding"]["owner_epoch"]
    assert start["direction"] == stop["direction"] == "in"
    assert start["method"] == "turn/started" and stop["method"] == "turn/completed"
    for entry in (start, stop):
        assert entry["frame"]["params"]["threadId"] == thread_id
        assert entry["frame"]["params"]["turn"]["id"] == turn_id
    return start["frame"], stop["frame"]


def active_turn(mcp, receipt):
    head = codex_head(mcp, receipt, lambda body: bool(body.get("native_start_evidence")))
    assert head["prompt_terminal"] is False, head
    assert head["write_status"] == "written", head
    assert head["native_start_evidence"]["kind"] == "turn/started", head
    assert head["native_start_evidence"]["native_record_ref"], head
    return head


def native_calls(lab, method, *, connection=1):
    return lab.peers.received("codex", method=method, connection=connection)


def native_responses(lab, *, connection=1):
    return [frame for frame in lab.peers.received("codex", connection=connection)
            if "id" in frame and "method" not in frame]


def clean_codex_ledgers(lab, *, connections):
    for connection in connections:
        events = lab.peers.events("codex", connection=connection)
        assert events, (connection, events)
        assert not [row for row in events if row["event"] in {"unexpected", "error"}], events[-8:]
    assert not [value for value in business_frames(lab) if value[0] in {"kimi", "dsh"}]


def final_steps_without_live_text(lab, turn_id, *, thread_id=THREAD_ID, text=FINAL_TEXT):
    terminal = terminal_turn(turn_id)
    return [
        *history_steps(lab.workspace, thread_id=thread_id, turns=[[terminal]],
                       items={turn_id: [[final_item(text, turn_id=turn_id, thread_id=thread_id)]]}),
        {"send": {"method": "turn/completed", "params": {"threadId": thread_id, "turn": deepcopy(terminal)}}},
    ]
