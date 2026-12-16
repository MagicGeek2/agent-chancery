"""Plan Codex turns with independent MCP and native identities."""

from copy import deepcopy
from contextlib import contextmanager
from hashlib import sha256
import json
from uuid import uuid5, NAMESPACE_URL

from chancery.permissions.source import source_text
from chancery.tasks.codex import _inbound_evidence
from tests.contract.mcp_cases import accepted, db_read, details, eventually, pages, ref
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
    assert receipt["acceptance"] == "accepted"
    assert receipt["turn_id"] is None
    return receipt, args


def opening(lab, *, thread_id=THREAD_ID, workspace=None):
    return [*initialize_steps(), *thread_steps(workspace or lab.workspace, thread_id=thread_id)]


@contextmanager
def observe_codex_history(lab, original, *, connection, gate):
    mcp = connect(lab, codex=True, ready=False)
    # Service startup probes run before the MCP reader can accept initialize.
    # Check readiness separately. Only notifications/initialized may start recovery.
    assert mcp.request("ping", timeout=8)["result"] == {}
    assert not lab.peers.events("codex", connection=connection)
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
    assert head["prompt_terminal"] and head["terminal_kind"] == "completed"
    assert head["state"] == "completed" and head["stop_reason"] == "completed"
    assert head["answer_characters"] == len(text)
    assert head["turn_id"] != turn_id
    row = wait_original(mcp, head)
    assert row["write_status"] == head["write_status"] == "written"
    turns = details(mcp, receipt["task_id"], "turns", turn_id=head["turn_id"])
    [selected] = [turn for turn in turns if turn["turn_id"] == head["turn_id"]]
    assert ref(selected) == ref(head)
    assert (selected["thread_id"], selected["native_turn_id"]) == (thread_id, turn_id), selected
    page, answer = pages(mcp, "result", task_id=receipt["task_id"], turn_id=head["turn_id"], limit=limit)
    assert page["final"] and page["provider"] == "codex"
    assert page["operation_id"] == receipt["operation_id"] and answer == text
    return head


def codex_record(lab, original, reference, *, peer_connection=1, history=False):
    assert reference["source"] == "codex_app_server"
    [bound] = db_read(lab, """
        SELECT b.connection_id,b.owner_epoch,json_extract(b.native_scope,'$[2]'),b.native_turn
        FROM turn b JOIN operation o ON o.id=b.op JOIN task t ON t.id=o.task
        WHERE (t.task_id,o.operation_id,b.turn_id)=(?,?,?)
    """, (original["task_id"], original["operation_id"], original["turn_id"]))
    connection, epoch, thread, native_turn = bound
    native_turn = json.loads(native_turn)
    assert reference["native_turn_id"] == native_turn
    if history:
        assert reference["connection_id"] != connection and reference["owner_epoch"] > epoch
        connection, epoch = reference["connection_id"], reference["owner_epoch"]
    else:
        assert (reference["connection_id"], reference["owner_epoch"]) == (connection, epoch)
    matches = []
    for row in lab.peers.events("codex", connection=peer_connection):
        if row["event"] != "send":
            continue
        message = row["message"]
        retained = _inbound_evidence(message.get("method", reference.get("method")), message)
        if sha256(source_text(retained).encode("utf-8")).hexdigest() == reference["sha256"]:
            matches.append(message)
    assert matches and all(item == matches[0] for item in matches)
    packet = matches[0]
    return {**ref(original), "connection_id": connection, "owner_epoch": epoch, "direction": "in", "frame": packet,
            "method": packet.get("method", reference.get("method")), "thread_id": thread, "native_turn_id": native_turn}


def prompt_action(mcp, receipt):
    selected = {"turn_id": receipt["turn_id"]} if receipt.get("turn_id") else {}
    [action] = [row for row in details(mcp, receipt["task_id"], "actions", **selected) if row["kind"] == "prompt"]
    return action


def assert_turn_originals(lab, mcp, head, *, thread_id=THREAD_ID, turn_id=TURN_ID):
    [row] = [entry for entry in details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])
             if entry["turn_id"] == head["turn_id"]]
    assert ref(row) == ref(head)
    assert (row["thread_id"], row["native_turn_id"]) == (thread_id, turn_id)
    start = codex_record(lab, head, head["native_start_evidence"]["native_record_ref"])
    stop = codex_record(lab, head, {**start_reference(head), "sha256": head["terminal_basis"]["sha256"],
                                   "method": head["terminal_basis"]["event"]})
    assert start["connection_id"] == stop["connection_id"] == row["connection_id"]
    assert start["owner_epoch"] == stop["owner_epoch"]
    assert start["direction"] == stop["direction"] == "in"
    assert start["method"] == "turn/started" and stop["method"] == "turn/completed"
    for entry in (start, stop):
        assert entry["frame"]["params"]["threadId"] == thread_id
        assert entry["frame"]["params"]["turn"]["id"] == turn_id
    return start["frame"], stop["frame"]


def start_reference(head):
    evidence = head["native_start_evidence"]
    return {**evidence["native_record_ref"], "method": evidence["kind"]}


def active_turn(mcp, receipt):
    head = codex_head(mcp, receipt, lambda body: body.get("write_status") == "written" and body.get("turn_id"))
    assert head["prompt_terminal"] is False, head
    assert head["state"] == "running", head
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
