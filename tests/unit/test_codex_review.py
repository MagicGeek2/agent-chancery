"""Fault boundaries from the v0.2.4 Codex driver review."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from copy import deepcopy
from threading import Event
from time import monotonic

import pytest

from chancery.common import fingerprint
from chancery.hosts.render import diagnostic_summary
from chancery.native.codex import CodexError
from chancery.native.codex import connection as codex_connection
from chancery.native.codex.callbacks import PERMISSIONS, build_reply, decode_callback
from chancery.tasks import codex as codex_driver
from chancery.tasks.codex import CodexBinding, CodexDriver
from peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, agent_message_steps, callback_step, completed_steps, frame,
    history_steps, initialize_steps, respond_to, resume_steps, terminal_turn, thread_steps, turn_steps, user_item,
)
from peers.control import BINARIES, EVENT_TIMEOUT


CLIENT_ID = "original-client-input"
OTHER_TURN = "00000000-0000-7000-8000-000000000050"
AFTER_TURN = "00000000-0000-7000-8000-000000000051"


def action(operation=1, name="prompt"):
    return CodexBinding("task", f"op-{operation}", f"local-{operation}", f"{name}-{operation}", 1)


def gate(name):
    return {"gate": name}


def final_item(text=FINAL_TEXT, *, item_id=None):
    return agent_message_steps(text=text, item_id=item_id)[-1]["send"]["params"]["item"]


def plain_final_item():
    item = final_item()
    return {key: item[key] for key in ("id", "type", "text", "phase")}


def finished(workspace):
    return [*history_steps(workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item()]]}),
            *completed_steps()]


class ReviewSession:
    def __init__(self, lab, *, connection=1):
        self.lab = lab
        self.records = []
        self.events = []
        self.driver = CodexDriver(
            workspace=str(lab.workspace), binary=str(BINARIES["codex"]), home=lab.env["CODEX_HOME"],
            connection_id=f"review-{connection}", owner_epoch=connection, record=self.record, emit=self.events.append,
            owner_guard=lambda _: nullcontext(), prepare_prompt=lambda *args: None,
            prepare_callback_error=self.prepare_error, reply_attempted=lambda _: False,
        )
        self.connection = connection

    def record(self, evidence):
        if (pending := evidence.pop("pending_record_ref", None)) is not None:
            evidence.pop("receive_seq")
            evidence["capture_native_record_ref"] = pending
        self.records.append(evidence)
        return {"seq": len(self.records)}

    def prepare_error(self, event):
        return CodexBinding(event["task_id"], event["operation_id"], event["turn_id"], "automatic-error", 1)

    def plan(self, *steps, thread=True, opening=None):
        opening = initialize_steps() if opening is None else opening
        self.lab.peers.plan("codex", [*opening, *(thread_steps(self.lab.workspace) if thread else []), *steps])

    def open(self, **kwargs):
        self.driver.open(CodexBinding("task"), **kwargs)

    def start(self, *, operation=1, client=CLIENT_ID):
        return self.driver.start_turn(action(operation), client, "offline sample")

    def recover_with_held_reply(self, release_enqueue):
        # The automatic path now drains a complete timely frame before it
        # decides whether to query history. Start an explicit recovery to
        # exercise how an already running scan reconciles the two sources.
        with ThreadPoolExecutor(max_workers=1) as executor:
            recovery = executor.submit(self.driver.recover_turn, action(), CLIENT_ID)
            try:
                self.lab.peers.wait_for(
                    "codex",
                    lambda event: event["event"] == "recv" and event["message"].get("method") == "thread/turns/list",
                    connection=self.connection,
                )
            finally:
                release_enqueue.set()
            recovery.result(timeout=EVENT_TIMEOUT)
        self.driver.poll()

    def wait_gate(self, name):
        self.lab.peers.wait_gate("codex", name)

    def release(self, name):
        self.lab.peers.release("codex", name)

    def frames(self, method=None):
        return self.lab.peers.received("codex", method=method, connection=self.connection)

    def replies(self):
        return [value for value in self.frames() if "id" in value and "method" not in value]

    def emitted(self, kind):
        return [event for event in self.events if event["kind"] == kind]

    def wait_frame(self, expected):
        server = self.driver._server
        with server._condition:
            assert server._condition.wait_for(
                lambda: any(packet.message == expected for packet in server._queue), timeout=EVENT_TIMEOUT
            ), f"Frame never entered the receiver queue: {expected}"

    def wait_event(self, kind, when=lambda _: True):
        deadline = monotonic() + EVENT_TIMEOUT
        while True:
            for event in self.emitted(kind):
                if when(event):
                    return event
            if monotonic() >= deadline:
                pytest.fail(f"Missing {kind} event. Observed kinds: {[e['kind'] for e in self.events]}")
            self.driver.poll(0.02)

    def expire_first_item_request(self, monkeypatch, method, *, cursor=None):
        request = self.driver._request_item_rpc
        expired = False

        def request_with_expiry(read, name, params):
            nonlocal expired
            first_send = read.rpc_id is None
            request(read, name, params)
            if first_send and not expired and name == method and params.get("cursor") == cursor:
                self.lab.peers.wait_for("codex", lambda event: event["event"] == "recv"
                                        and event["message"].get("id") == read.rpc_id,
                                        connection=self.connection)
                read.deadline = monotonic()
                expired = True

        monkeypatch.setattr(self.driver, "_request_item_rpc", request_with_expiry)


@pytest.fixture
def review(lab, monkeypatch):
    for key, value in lab.peers.env.items():
        monkeypatch.setenv(key, value)
    session = ReviewSession(lab)
    yield session
    assert session.driver.shutdown()["resources_released"]


class ReceiptClock:
    def __init__(self):
        self.offset = 0

    def now(self):
        return monotonic() + self.offset

    def advance_past(self, deadline):
        self.offset += max(0, deadline - self.now() + 0.01)


@pytest.fixture
def receipt_clock(monkeypatch):
    # Keep the writer's deadline and the reader's frame timestamps on the
    # same clock. Gate waits still use real time.
    clock = ReceiptClock()
    monkeypatch.setattr(codex_driver, "monotonic", clock.now)
    monkeypatch.setattr(codex_connection, "monotonic", clock.now)
    return clock


def test_review_01_late_completed_item_conflicts_with_history(review):
    item_id = "late-final-item"
    late = agent_message_steps(text="live variant", item_id=item_id)[-1]
    native = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    review.plan(
        *turn_steps(), {"send": native},
        {"recv": {"method": "thread/items/list", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
         "capture_id": "answer-page"},
        late,
        {"send": {"result": {"data": [{"turnId": TURN_ID,
                                      "item": final_item("saved variant", item_id=item_id)}], "nextCursor": None}},
         "reply_to": "answer-page"},
    )
    review.open()
    assert review.start() == TURN_ID

    answer = review.wait_event("answer")
    assert answer["final"] is False and answer["reason"] == "native_answer_source_conflict"
    assert review.emitted("terminal")[0]["stop_reason"] == "completed"
    [stored] = [row for row in review.records if row["method"] == "item/completed"]
    assert stored["direction"] == "in" and stored["turn_id"] is None
    assert stored["frame"]["params"]["turnId"] == TURN_ID
    item = late["send"]["params"]["item"]
    retained = ("id", "type", "text", "phase", "startedAtMs", "completedAtMs")
    assert stored["frame"]["params"]["item"] == {key: item[key] for key in retained} | {"payloadOmitted": True}


def test_review_02_malformed_repeat_disables_the_reviewed_request(review):
    command = callback_step("command-request", workspace=review.lab.workspace, rpc_id=0)
    changed = callback_step("command-request", workspace=review.lab.workspace, rpc_id=0)
    # An invalid menu only tests the client's selection state. The peer never runs the command.
    changed["send"]["params"]["availableDecisions"] = {"invalid": True}
    review.plan(*turn_steps(), command, gate("changed-menu"), changed)
    review.open()
    review.start()
    original = review.wait_event("callback")
    assert original["respondable"]
    review.release("changed-menu")
    diagnostic = review.wait_event("diagnostic")
    assert diagnostic["code"] == "native_callback_unbound"

    with pytest.raises(CodexError) as caught:
        review.driver.respond(action(name="reply"), original["request"], option_id="accept",
                              scope_sha256=original["scope_sha256"])
    assert caught.value.code in {"permission_changed", "binding_mismatch"}
    assert not [reply for reply in review.replies() if "result" in reply]
    latest = review.emitted("callback")[-1]
    assert latest["request"] == original["request"] and latest["respondable"] is False


def test_review_03_filesystem_subset_retains_the_requested_exclusion():
    # Synthetic path descriptors. Nothing opens or writes either path.
    allowed = {"path": {"type": "path", "path": "/fixture/work"}, "access": "write"}
    excluded = {"path": {"type": "path", "path": "/fixture/work/reserved"}, "access": "deny"}
    params = {"itemId": "permission-item", "cwd": "/fixture",
              "permissions": {"fileSystem": {"entries": [allowed, excluded]}}}
    callback = decode_callback(PERMISSIONS, params, None)
    with pytest.raises(CodexError) as caught:
        build_reply(callback, option_id=None, action="accept",
                    content={"permissions": {"fileSystem": {"entries": [allowed]}}})
    assert caught.value.code == "invalid_params"

    retained = {"fileSystem": {"entries": [allowed, excluded]}}
    reply = build_reply(callback, option_id=None, action="accept", content={"permissions": retained})
    assert reply == {"permissions": retained, "scope": "turn"}


def test_review_04_terminal_is_visible_while_a_page_waits_and_poll_retries(review, monkeypatch):
    to_page = {"threadId": THREAD_ID, "turnId": TURN_ID}
    entry = {"turnId": TURN_ID, "item": final_item()}
    history = history_steps(review.lab.workspace, items={TURN_ID: [[user_item(CLIENT_ID)], [final_item()]]})
    cursor = next(step["respond_to"]["send"]["result"]["nextCursor"] for step in history
                  if step["respond_to"]["recv"]["method"] == "thread/items/list")
    review.plan(
        *turn_steps(), *history[:-1], *completed_steps(),
        {"recv": {"method": "thread/items/list", "params": {**to_page, "cursor": cursor}},
         "capture_id": "withheld-page"},
        gate("withheld-page"),
        {"send": {"result": {"data": [entry], "nextCursor": None}}, "reply_to": "withheld-page"},
        history[-1],
    )
    review.open()
    review.expire_first_item_request(monkeypatch, "thread/items/list", cursor=cursor)
    review.start()
    with ThreadPoolExecutor(max_workers=1) as executor:
        timeout_event = executor.submit(review.wait_event, "answer", lambda e: not e["final"])
        review.wait_gate("withheld-page")
        terminal_at_gate = review.emitted("terminal")
        failed_page = timeout_event.result(timeout=EVENT_TIMEOUT)
        review.release("withheld-page")

    assert failed_page["reason"] == "native_rpc_timeout"
    assert terminal_at_gate and terminal_at_gate[0]["prompt_terminal"] and not terminal_at_gate[0]["final"]
    answer = review.wait_event("answer", lambda e: e["final"])
    assert answer["text"] == FINAL_TEXT and answer["turn_id"] == terminal_at_gate[0]["turn_id"]
    assert len(review.emitted("terminal")) == 1
    reads = review.frames("thread/items/list")
    assert [read["params"].get("cursor") for read in reads] == [None, cursor, None, cursor]
    assert len(review.frames("turn/start")) == 1


@pytest.mark.parametrize("deferred", (False, True), ids=("live-scope", "historical-scope"))
def test_review_05_late_file_replay_can_read_its_original_scope(review, deferred):
    workspace = review.lab.workspace
    request = callback_step("file-request", workspace=workspace, rpc_id=0)
    item = frame("file-item-started", workspace=workspace, thread_id=THREAD_ID, turn_id=TURN_ID)["params"]["item"]
    assert request["send"]["params"]["itemId"] == item["id"]
    read_history = history_steps(workspace, turns=[[terminal_turn(status="inProgress", completed_at=False)]],
                                 items={TURN_ID: [[user_item(CLIENT_ID)], [item]]})
    review.plan(*read_history, *resume_steps(workspace, active=True, optional=True), gate("late-file"),
                *([] if deferred else [{"send": {"method": "item/started", "params": {
                    "threadId": THREAD_ID, "turnId": TURN_ID, "item": item,
                }}}]),
                request, {"recv": {"id": 0, "result": {"decision": "decline"}}}, thread=False)
    review.open(thread_id=THREAD_ID, resume=True)
    review.wait_gate("late-file")
    assert review.driver.recover_turn(action(), CLIENT_ID, TURN_ID) == TURN_ID
    assert not review.emitted("callback")
    review.release("late-file")

    callback = review.wait_event("callback")
    assert callback["file_changes"] == item["changes"] and callback["respondable"]
    native = request["send"]
    assert [entry["message"] for entry in review.lab.peers.events("codex", connection=review.connection)
            if entry["event"] == "send" and entry["message"].get("method") == native["method"]] == [native]
    rows = [({"seq": seq}, record) for seq, record in enumerate(review.records, 1)
            if record["direction"] == "in" and record["method"] == native["method"]]
    [(receipt, raw)] = [row for row in rows if "capture_native_record_ref" not in row[1]]
    assert type(raw["receive_seq"]) is int
    scope_ref = callback["scope_native_record_ref"]
    if deferred:
        [(copy_ref, proof)] = [row for row in rows if "capture_native_record_ref" in row[1]]
        assert rows == [(receipt, raw), (copy_ref, proof)]
        assert callback["native_record_ref"] == copy_ref and proof["capture_native_record_ref"] == receipt
        assert receipt["seq"] < scope_ref["seq"] < copy_ref["seq"] and "receive_seq" not in proof
        assert raw["frame"]["params"]["payloadOmitted"] is True
        assert raw["pending_frame_sha256"] == fingerprint(proof["frame"])
        assert all(proof[key] == raw[key] for key in ("task_id", "connection_id", "owner_epoch", "thread_id", "native_turn_id"))
    else:
        assert rows == [(receipt, raw)]
        assert callback["native_record_ref"] == receipt and scope_ref["seq"] < receipt["seq"]
        proof = raw
    assert proof["frame"] == native
    assert type(raw["frame"]["id"]) is type(proof["frame"]["id"]) is type(native["id"])
    assert raw["frame"]["id"] == proof["frame"]["id"] == native["id"]
    assert all(raw["frame"]["params"][key] == native["params"][key] for key in ("threadId", "turnId"))
    scope = review.records[callback["scope_native_record_ref"]["seq"] - 1]
    assert scope["method"] == ("thread/items/list" if deferred else "item/started")
    assert scope["native_turn_id"] == TURN_ID
    review.driver.respond(action(name="reply"), callback["request"], action="decline",
                          scope_sha256=callback["scope_sha256"])
    review.lab.peers.wait_for("codex", lambda event: event.get("message") == {"id": 0, "result": {"decision": "decline"}})
    assert review.replies() == [{"id": 0, "result": {"decision": "decline"}}]


def test_review_06_intent_storage_failure_proves_zero_bytes_and_releases_turn(review, monkeypatch):
    review.plan(*history_steps(review.lab.workspace, turns=[[]]), *turn_steps(), *finished(review.lab.workspace))
    review.open()
    failed = False

    def store(evidence):
        nonlocal failed
        if evidence["direction"] == "out" and evidence["method"] == "turn/start" and not failed:
            failed = True
            raise OSError("fixture could not store outbound intent")
        return review.record(evidence)

    monkeypatch.setattr(review.driver, "_record", store)
    with pytest.raises(CodexError) as caught:
        review.start()
    assert caught.value.write_status == "not_written"
    receipt, = review.emitted("write_receipt")
    assert receipt["action_id"] == "prompt-1" and receipt["write_status"] == "not_written"
    assert receipt["native_record_ref"] and not review.frames("turn/start")
    proof = review.records[receipt["write_ref"]["seq"] - 1]
    assert proof["direction"] == "local" and proof["frame"]["code"] == "native_write_intent_unavailable"
    assert review.driver.recover_turn(action(), CLIENT_ID) is None
    assert not any(event.get("native_prompt_send_unknown") for event in review.events)

    assert review.start(operation=2, client="next-client") == TURN_ID
    answer = review.wait_event("answer", lambda e: e["final"])
    assert answer["operation_id"] == "op-2" and answer["text"] == FINAL_TEXT
    sent, = review.frames("turn/start")
    assert sent["params"]["clientUserMessageId"] == "next-client"


def test_review_07_stuck_receipt_does_not_hold_native_evidence(review, monkeypatch):
    review.plan(*turn_steps(), *finished(review.lab.workspace))
    review.open()
    allow_receipt = False

    def store(evidence):
        if evidence["direction"] == "local" and evidence["method"] == "turn/start" and not allow_receipt:
            raise OSError("fixture receipt storage unavailable")
        return review.record(evidence)

    monkeypatch.setattr(review.driver, "_record", store)
    with pytest.raises(CodexError) as caught:
        review.start()
    assert caught.value.code == "native_receipt_unavailable" and caught.value.write_status == "written"
    written = review.wait_event("native_start")
    assert written["method"] == "turn/started"
    assert review.wait_event("terminal")["stop_reason"] == "completed"
    assert review.wait_event("answer", lambda e: e["final"])["text"] == FINAL_TEXT
    assert len(review.frames("turn/start")) == 1 and not review.emitted("write_receipt")

    allow_receipt = True
    review.driver.poll()
    receipt, = review.emitted("write_receipt")
    assert receipt["action_id"] == "prompt-1" and receipt["write_status"] == "written"
    assert len(review.frames("turn/start")) == 1


def test_review_08_start_error_after_activity_recovers_the_original_message(review):
    steps = turn_steps()
    review.plan(
        steps[0], *steps[2:],
        {"send": {"error": {"code": -32603, "message": "injected internal error"}}, "reply_to": "turn"},
        *history_steps(review.lab.workspace, turns=[[terminal_turn()]],
                       items={TURN_ID: [[user_item(CLIENT_ID)], [final_item()]]}),
        *completed_steps(),
    )
    review.open()
    assert review.start() == TURN_ID
    assert review.wait_event("answer", lambda e: e["final"])["text"] == FINAL_TEXT
    assert review.emitted("diagnostic")[0]["raw_error"]["code"] == -32603
    assert review.emitted("turn_bound")[0]["method"] == "thread/items/list"
    assert review.frames("thread/turns/list") and len(review.frames("turn/start")) == 1


def test_review_09_usage_before_and_after_other_round_binding_is_retained(review):
    history = history_steps(
        review.lab.workspace, turns=[[terminal_turn(), terminal_turn(OTHER_TURN, status="interrupted"),
                                     terminal_turn(AFTER_TURN)]],
        items={TURN_ID: [[]], OTHER_TURN: [[]], AFTER_TURN: [[]]},
    )
    replay = {"send": frame("usage-replayed", thread_id=THREAD_ID, turn_id=OTHER_TURN)}
    newer = {"send": frame("usage-after-resume", thread_id=THREAD_ID, turn_id=AFTER_TURN)}
    review.plan(*history, *resume_steps(review.lab.workspace, optional=True), replay, gate("first-replay"),
                replay, newer, gate("later-replay"), thread=False)
    review.open(thread_id=THREAD_ID, resume=True)
    review.wait_gate("first-replay")
    assert review.driver.recover_turn(action(), CLIENT_ID, TURN_ID) == TURN_ID
    assert not review.emitted("usage")
    first, = [row for row in review.records if row["method"] == "thread/tokenUsage/updated"]
    assert first["native_turn_id"] == OTHER_TURN and first["turn_id"] is None
    review.release("first-replay")
    review.wait_gate("later-replay")
    review.driver.poll(0.05)

    assert review.driver.recover_turn(action(2), "interrupted-client", OTHER_TURN) == OTHER_TURN
    assert review.driver.recover_turn(action(3), "later-client", AFTER_TURN) == AFTER_TURN
    replayed, resumed = review.emitted("usage")
    assert (replayed["turn_id"], replayed["total"]["totalTokens"]) == ("local-2", 96244)
    assert (resumed["turn_id"], resumed["total"]["totalTokens"]) == ("local-3", 123872)
    assert replayed["native_record_ref"] == {"seq": review.records.index(first) + 1}
    review.release("later-replay")


def test_review_10_terminal_drops_a_queued_unsupported_reply(review):
    unsupported = {"id": "offline-unsupported", "method": "mcpServer/elicitation/request",
                   "params": {"threadId": THREAD_ID, "turnId": TURN_ID, "mode": "url", "serverName": "fixture"}}
    terminal = terminal_turn(status="interrupted")
    review.plan(
        *turn_steps(), *history_steps(review.lab.workspace, items={TURN_ID: [[]]}),
        gate("terminal-prefix"), {"send": unsupported},
        {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal}}},
    )
    review.open()
    review.start()
    review.release("terminal-prefix")
    server = review.driver._server
    with server._condition:
        assert server._condition.wait_for(lambda: any(
            (packet.message or {}).get("method") == "turn/completed" for packet in server._queue
        ), timeout=EVENT_TIMEOUT)
    review.driver.poll()
    reported = review.wait_event("terminal")
    assert reported["state"] == "cancelled" and review.emitted("diagnostic")[0]["code"] == "unsupported_native_callback"
    assert not [event for event in review.emitted("write_receipt") if event["action_id"] == "automatic-error"]
    assert review.replies() == []


def test_review_11_blank_user_agent_reports_a_protocol_error(review):
    opening = initialize_steps()
    opening[1]["send"]["result"]["userAgent"] = " \t "
    review.plan(thread=False, opening=opening[:2])
    with pytest.raises(CodexError) as caught:
        review.open()
    assert caught.value.code == "native_protocol_unsupported"
    assert caught.value.native_record_ref
    diagnostic, = review.emitted("diagnostic")
    assert diagnostic["method"] == "initialize" and diagnostic["native_record_ref"] == caught.value.native_record_ref
    assert not review.frames("initialized") and not review.frames("turn/start")


@pytest.mark.parametrize("eof", [False, True], ids=["stalled", "truncated"])
def test_v2_02_incomplete_frame_after_last_page_has_a_deadline(review, eof):
    page = {"threadId": THREAD_ID, "turnId": TURN_ID}
    entry = {"turnId": TURN_ID, "item": final_item()}
    remaining = json.dumps(frame("thread-idle", thread_id=THREAD_ID)) + "\n"
    prefix, suffix = remaining[:20], remaining[20:]
    after_prefix = ([{"close_stdout": True}, gate("stdout-ended")] if eof else [
        {"raw": suffix}, *history_steps(review.lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[entry]]}),
    ])
    review.plan(
        *turn_steps(), *completed_steps(),
        {"recv": {"method": "thread/items/list", "params": page}, "capture_id": "last-page"},
        {"send": {"result": {"data": [entry], "nextCursor": None}}, "reply_to": "last-page"},
        {"raw": prefix}, gate("incomplete-frame"), *after_prefix,
    )
    review.open()
    review.start()
    assert review.wait_event("terminal")["stop_reason"] == "completed"
    review.wait_gate("incomplete-frame")
    server = review.driver._server
    with server._condition:
        assert server._condition.wait_for(lambda: server._unframed >= len(prefix), timeout=EVENT_TIMEOUT)

    if eof:
        review.release("incomplete-frame")
        review.wait_gate("stdout-ended")
        with server._condition:
            assert server._condition.wait_for(lambda: any(packet.eof for packet in server._queue), timeout=EVENT_TIMEOUT)
    else:
        read = review.driver._reading_answer
        deadline = monotonic() + EVENT_TIMEOUT
        while read.ready is None and monotonic() < deadline:
            review.driver.poll(0.02)
        assert read.ready is not None
        read.deadline = monotonic()

    failure = review.wait_event("answer")
    reason = "native_protocol_unsupported" if eof else "native_received_prefix_pending"
    assert not failure["final"] and failure["reason"] == reason
    assert failure["native_turn_id"] == TURN_ID and failure["native_record_ref"]
    assert len(review.frames("thread/items/list")) == 1
    if eof:
        assert review.emitted("observation_ended")
        return

    review.release("incomplete-frame")
    assert review.driver.recover_turn(action(), CLIENT_ID, TURN_ID) == TURN_ID
    assert review.wait_event("answer", lambda e: e["final"])["text"] == FINAL_TEXT
    assert len(review.emitted("terminal")) == len(review.frames("turn/start")) == 1


def test_v2_03_missing_start_reply_after_receipt_failure_uses_original_client_id(review, monkeypatch):
    steps = turn_steps()
    review.plan(
        steps[0], *steps[2:], *completed_steps(),
        *history_steps(review.lab.workspace, turns=[[terminal_turn()]],
                       items={TURN_ID: [[user_item(CLIENT_ID)], [final_item()]]}),
        gate("no-start-reply"),
    )
    review.open()
    receipt_available = False

    def store(evidence):
        if evidence["direction"] == "local" and evidence["method"] == "turn/start" and not receipt_available:
            raise OSError("fixture receipt storage unavailable")
        return review.record(evidence)

    monkeypatch.setattr(review.driver, "_record", store)
    with pytest.raises(CodexError) as caught:
        review.start()
    assert (caught.value.code, caught.value.write_status) == ("native_receipt_unavailable", "written")
    review.wait_gate("no-start-reply")
    review.driver._prompt.receipt_deadline = monotonic()
    receipt_available = True

    bound = review.wait_event("turn_bound")
    assert bound["method"] == "thread/items/list" and bound["client_user_message_id"] == CLIENT_ID
    assert bound["operation_id"] == "op-1" and bound["native_turn_id"] == TURN_ID
    assert review.wait_event("terminal")["stop_reason"] == "completed"
    assert review.wait_event("answer", lambda e: e["final"])["text"] == FINAL_TEXT
    receipt, = review.emitted("write_receipt")
    assert (receipt["action_id"], receipt["attempt_no"], receipt["write_status"]) == ("prompt-1", 1, "written")
    sent, = review.frames("turn/start")
    assert sent["params"]["clientUserMessageId"] == CLIENT_ID


def test_v2_04_pending_file_scope_page_does_not_block_interrupt(review):
    workspace = review.lab.workspace
    request = callback_step("file-request", workspace=workspace, rpc_id=0)
    item = frame("file-item-started", workspace=workspace, thread_id=THREAD_ID, turn_id=TURN_ID)["params"]["item"]
    page = {"threadId": THREAD_ID, "turnId": TURN_ID}
    review.plan(
        *history_steps(workspace, turns=[[terminal_turn(status="inProgress", completed_at=False)]]),
        *resume_steps(workspace, active=True, optional=True),
        gate("file-request"), request,
        {"recv": {"method": "thread/items/list", "params": page}, "capture_id": "scope-page"},
        {"recv": {"method": "turn/interrupt", "params": page}, "capture_id": "interrupt"},
        {"send": {"result": {}}, "reply_to": "interrupt"},
        {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID,
                                                       "turn": terminal_turn(status="interrupted")}}},
        gate("scope-still-pending"),
        {"send": {"result": {"data": [{"turnId": TURN_ID, "item": item}], "nextCursor": "discarded-scope"}},
         "reply_to": "scope-page"},
        *history_steps(workspace, items={TURN_ID: [[]]}),
        thread=False,
    )
    review.open(thread_id=THREAD_ID, resume=True)
    assert review.driver.recover_turn(action(), CLIENT_ID, TURN_ID) == TURN_ID
    review.release("file-request")
    review.lab.peers.wait_for("codex", lambda e: e.get("message") == request["send"])
    server = review.driver._server
    with server._condition:
        assert server._condition.wait_for(lambda: any(
            (packet.message or {}).get("method") == request["send"]["method"] for packet in server._queue
        ), timeout=EVENT_TIMEOUT)

    started = monotonic()
    review.driver.poll(0.02)
    assert monotonic() - started < 0.5, "poll waited for the withheld file scope page"
    review.lab.peers.wait_for("codex", lambda e: e.get("message", {}).get("method") == "thread/items/list")
    assert review.driver.interrupt(action(name="cancel"), TURN_ID) == {}
    review.wait_gate("scope-still-pending")
    assert review.wait_event("terminal")["stop_reason"] == "interrupted"
    review.release("scope-still-pending")
    assert not review.wait_event("answer")["final"]
    assert not review.emitted("callback") and review.replies() == []
    assert len(review.frames("turn/interrupt")) == 1
    assert [r["params"].get("cursor") for r in review.frames("thread/items/list")] == [None, None]


@pytest.mark.parametrize("bind_later", [False, True], ids=["live", "recovered"])
def test_v2_05_usage_projection_failure_keeps_original_snapshot(review, monkeypatch, bind_later):
    workspace = review.lab.workspace
    usage = {"send": frame("usage-replayed", thread_id=THREAD_ID, turn_id=TURN_ID)}
    opening = ([
        *history_steps(workspace, turns=[[terminal_turn(status="inProgress", completed_at=False)]]),
        *resume_steps(workspace, active=True, optional=True),
    ] if bind_later else turn_steps())
    review.plan(*opening, gate("first-usage"), usage, gate("usage-replay"), usage, gate("after-usage"),
                thread=not bind_later)
    if bind_later:
        review.open(thread_id=THREAD_ID, resume=True)
    else:
        review.open()
        review.start()

    fault = OSError("fixture usage projection failed")
    failed = False

    def emit(event):
        nonlocal failed
        if event["kind"] == "usage" and not failed:
            failed = True
            raise fault
        review.events.append(event)

    monkeypatch.setattr(review.driver, "_emit", emit)
    waiting_to_enqueue = Event()
    enqueue_allowed = Event()
    transport = review.driver._server.transport
    receive = transport.on_frame

    def delay_first_usage(raw, message, *context):
        if message == usage["send"] and not waiting_to_enqueue.is_set():
            waiting_to_enqueue.set()
            assert enqueue_allowed.wait(EVENT_TIMEOUT)
        receive(raw, message, *context)

    monkeypatch.setattr(transport, "on_frame", delay_first_usage)
    try:
        review.release("first-usage")
        review.wait_gate("usage-replay")
        assert waiting_to_enqueue.wait(EVENT_TIMEOUT)
        enqueue_allowed.set()
        review.wait_frame(usage["send"])
        review.driver.poll()
        if bind_later:
            assert not review.emitted("usage")
            assert review.driver.recover_turn(action(), CLIENT_ID, TURN_ID) == TURN_ID
    except OSError as caught:
        assert caught is fault
    finally:
        enqueue_allowed.set()
    assert failed and not review.emitted("usage")
    index, = [i for i, row in enumerate(review.records, 1) if row["method"] == "thread/tokenUsage/updated"]
    assert (review.records[index - 1]["turn_id"] is None) == bind_later

    if bind_later:
        review.wait_event("usage")
    review.release("usage-replay")
    review.wait_gate("after-usage")
    review.wait_frame(usage["send"])
    review.driver.poll()
    event, = review.emitted("usage")
    assert event["native_record_ref"] == {"seq": index} and event["turn_id"] == "local-1"
    assert event["native_turn_id"] == TURN_ID and event["total"]["totalTokens"] == 96244
    assert len([r for r in review.records if r["method"] == "thread/tokenUsage/updated"]) == 2


@pytest.mark.parametrize("late", [False, True], ids=["received-in-window", "received-after-cutoff"])
def test_v3_start_reply_binding_uses_receipt_deadline(review, monkeypatch, receipt_clock, late):
    workspace = review.lab.workspace
    start = turn_steps(params={"clientUserMessageId": CLIENT_ID})
    ack = start[1]["send"]
    ack["result"]["turn"]["id"] = OTHER_TURN if late else TURN_ID
    repeats = ack | {"offlineEnvelope": {"lateCopy": True}}
    review.plan(
        *history_steps(workspace, turns=[[terminal_turn(OTHER_TURN), terminal_turn()]], items={
            OTHER_TURN: [[user_item("older-operation")]],
            TURN_ID: [[user_item(CLIENT_ID)], [final_item()]],
        }),
        *resume_steps(workspace, optional=True),
        start[0], *start[2:], *completed_steps(),
        gate("held-start-reply"), start[1],
        gate("after-history"), {"send": repeats, "reply_to": "turn"},
        thread=False,
    )
    review.open(thread_id=THREAD_ID, resume=True)
    failed_receipt = False

    def store(evidence):
        nonlocal failed_receipt
        if evidence["direction"] == "local" and evidence["method"] == "turn/start" and not failed_receipt:
            failed_receipt = True
            raise OSError("fixture receipt storage unavailable")
        return review.record(evidence)

    monkeypatch.setattr(review.driver, "_record", store)
    with pytest.raises(CodexError) as caught:
        review.start()
    assert (caught.value.code, caught.value.write_status) == ("native_receipt_unavailable", "written")
    review.wait_gate("held-start-reply")
    cutoff = review.driver._prompt.receipt_deadline
    [sent] = review.frames("turn/start")
    if late:
        receipt_clock.advance_past(cutoff)
    review.release("held-start-reply")
    received = ack | {"id": sent["id"]}
    review.wait_frame(received)
    if not late:
        assert receipt_clock.now() < cutoff
        receipt_clock.advance_past(cutoff)
    assert receipt_clock.now() > cutoff

    bound = review.wait_event("turn_bound")
    assert (bound["native_turn_id"], bound["method"]) == (
        TURN_ID, "thread/items/list" if late else "turn/start",
    )
    assert bool(review.frames("thread/turns/list")) == late
    assert bound["client_user_message_id"] == CLIENT_ID and bound["operation_id"] == "op-1"
    assert review.wait_event("answer", lambda e: e["final"])["text"] == FINAL_TEXT
    receipt, = review.emitted("write_receipt")
    assert (receipt["action_id"], receipt["attempt_no"], receipt["write_status"]) == ("prompt-1", 1, "written")

    if late:
        review.release("after-history")
        later = repeats | {"id": sent["id"]}
        review.wait_frame(later)
        review.driver.poll()
        proofs = [r for r in review.records if r["method"] == "turn/start" and r["direction"] == "in"]
        assert [proof["frame"] for proof in proofs] == [received, later]
        assert all(proof["operation_id"] == "op-1" and proof["native_turn_id"] is None for proof in proofs)
        assert review.emitted("turn_bound") == [bound]
    assert review.frames("turn/start") == [sent]


def test_v3_inbound_evidence_matches_native_frames_including_extensions(review):
    usage = frame("usage-replayed", thread_id=THREAD_ID, turn_id=TURN_ID)
    assert "emittedAtMs" in usage
    usage["offlineEnvelope"] = {"extension": ["opaque", True]}
    usage["params"]["offlineExtension"] = {"next": 1}
    start = turn_steps()
    start[1]["send"]["offlineEnvelope"] = "start-result"
    question = callback_step("question-request", workspace=review.lab.workspace, rpc_id="offline-frame")
    question["send"]["offlineEnvelope"] = "callback"
    history = history_steps(review.lab.workspace, items={TURN_ID: [[plain_final_item()]]})
    for entry in history:
        responder = entry["respond_to"]
        if responder["recv"]["method"] == "thread/items/list":
            responder["send"]["offlineEnvelope"] = "answer-page"
    completed = completed_steps()
    completed[-1]["send"]["params"]["turn"]["items"] = [plain_final_item()]
    review.plan(*start, question, {"send": usage}, *history, *completed)
    review.open()
    assert review.start() == TURN_ID
    assert review.wait_event("answer", lambda e: e["final"])["text"] == FINAL_TEXT
    sent, = review.frames("turn/start")
    review.lab.peers.wait_for("codex", lambda e: e.get("message", {}).get("offlineEnvelope") == "answer-page")
    inbound = [e["message"] for e in review.lab.peers.events("codex") if e["event"] == "send"]

    expected = {
        "turn_bound": next(f for f in inbound if f.get("id") == sent["id"] and "result" in f),
        "native_start": next(f for f in inbound if f.get("method") == "turn/started"),
        "callback": question["send"],
        "usage": usage,
        "terminal": next(f for f in inbound if f.get("method") == "turn/completed"),
        "answer": next(f for f in inbound if f.get("offlineEnvelope") == "answer-page"),
    }
    originals = {}
    for kind in expected:
        event = review.wait_event(kind)
        record = review.records[event["native_record_ref"]["seq"] - 1]
        assert record["direction"] == "in" and record["method"] == event["method"]
        assert record["operation_id"] == "op-1"
        originals[kind] = record["frame"]
    assert originals == expected


def test_v4_inbound_omits_protected_payloads_and_keeps_envelopes(review):
    markers = {name: f"OFFLINE_OMIT_{name}" for name in ("rpc", "user", "command", "tool", "url")}
    native = {"threadId": THREAD_ID, "turnId": TURN_ID}
    dynamic = frame("dynamic-tool-request", thread_id=THREAD_ID, turn_id=TURN_ID)
    dynamic.update(id="offline-tool", emittedAtMs=10, futureEnvelope={"kind": "tool"})
    dynamic["params"]["arguments"] = {"fixture": [markers["tool"]]}
    url = {
        "id": "offline-url", "method": "mcpServer/elicitation/request", "emittedAtMs": 20,
        "futureEnvelope": {"kind": "url"},
        "params": {**native, "serverName": "offline", "mode": "url",
                   "url": "https://example.invalid/fixture", "_meta": {"fixture": markers["url"]}},
    }
    error = {"code": -32603, "message": "Offline history unavailable", "data": {"fixture": [markers["rpc"]]}}
    error_reply = {"error": error, "emittedAtMs": 30, "futureEnvelope": {"kind": "error"}}
    user = user_item(CLIENT_ID, text=markers["user"])
    command = frame("command-completed", workspace=review.lab.workspace)["params"]["item"]
    command["aggregatedOutput"] = markers["command"]
    item_page = {
        "result": {
            "data": [{"turnId": TURN_ID, "item": item, "startedAtMs": i, "completedAtMs": i + 1,
                      "outputDeferred": False} for i, item in enumerate((user, command, plain_final_item()))],
            "nextCursor": None, "backwardsCursor": "offline-backwards",
        },
        "emittedAtMs": 40, "futureEnvelope": {"kind": "page"},
    }
    review.plan(
        *turn_steps(), {"send": dynamic}, {"recv": {"id": dynamic["id"], "error": {"code": -32601}}},
        {"send": url}, {"recv": {"id": url["id"], "error": {"code": -32601}}},
        *completed_steps(),
        {"recv": {"method": "thread/items/list", "params": native}, "capture_id": "first-items"},
        {"send": error_reply, "reply_to": "first-items"},
        respond_to("thread/items/list", native, item_page),
    )
    review.open()
    assert review.start() == TURN_ID
    failed = review.wait_event("answer", lambda event: event.get("reason") == "native_rpc_error")
    completed = review.wait_event("answer", lambda event: event["final"])
    assert completed["text"] == FINAL_TEXT
    diagnostics = {event["request"]["rpc_id"]: event for event in review.emitted("diagnostic")}
    assert set(diagnostics) == {dynamic["id"], url["id"]}
    assert all(event["code"] == "unsupported_native_callback" for event in diagnostics.values())
    assert not review.emitted("callback")

    retained = json.dumps((review.records, review.events))
    assert [name for name, marker in markers.items() if marker in retained] == []

    def saved_frame(event):
        original = review.records[event["native_record_ref"]["seq"] - 1]
        assert original["direction"] == "in" and original["method"] == event["method"]
        assert original["operation_id"] == "op-1"
        return original["frame"]

    first_read, second_read = review.frames("thread/items/list")
    assert saved_frame(failed) == error_reply | {
        "id": first_read["id"],
        "error": {"code": error["code"], "message": error["message"], "payloadOmitted": True},
    }
    expected_page = deepcopy(item_page) | {"id": second_read["id"]}
    entries = expected_page["result"]["data"]
    entries[0]["item"].pop("content")
    entries[0]["item"]["payloadOmitted"] = True
    entries[1]["item"] = {
        key: command[key] for key in ("id", "type", "startedAtMs", "completedAtMs") if key in command
    } | {"payloadOmitted": True}
    assert saved_frame(completed) == expected_page
    assert saved_frame(diagnostics[dynamic["id"]]) == dynamic | {"params": native | {"payloadOmitted": True}}
    assert saved_frame(diagnostics[url["id"]]) == url | {
        "params": native | {"serverName": "offline", "mode": "url", "payloadOmitted": True},
    }


@pytest.mark.parametrize("save_fails", [True, False], ids=["receipt-failure", "slow-receipt"])
@pytest.mark.parametrize("hold_through_drain", [False, True], ids=["within-drain", "pending-after-cutoff"])
def test_v4_start_reply_read_before_cutoff_remains_eligible(
    review, monkeypatch, receipt_clock, save_fails, hold_through_drain,
):
    start = turn_steps(params={"clientUserMessageId": CLIENT_ID})
    start[1]["send"]["offlineEnvelope"] = "timely-start-reply"
    review.plan(*history_steps(review.lab.workspace, turns=[[]]), *start[:2], gate("keep-connection"))
    review.open()
    frame_read = Event()
    allow_enqueue = Event()
    enqueued = Event()
    continue_operation = Event()
    draining = Event()
    pending_after_cutoff = Event()
    read_times = []
    server = review.driver._server
    transport = server.transport
    on_frame = transport.on_frame

    def withhold_read_frame(raw, message, context=None):
        is_receipt = message is not None and message.get("offlineEnvelope") == "timely-start-reply"
        if is_receipt:
            assert raw.endswith(b"\n")
            read_times.append(context[0])
            frame_read.set()
            assert allow_enqueue.wait(EVENT_TIMEOUT)
        on_frame(raw, message, context)
        if is_receipt:
            enqueued.set()

    failed = False

    def store(evidence):
        nonlocal failed
        if evidence["direction"] == "local" and evidence["method"] == "turn/start" and not failed:
            if save_fails:
                failed = True
                raise OSError("offline receipt store unavailable")
            assert continue_operation.wait(EVENT_TIMEOUT)
        return review.record(evidence)

    monkeypatch.setattr(transport, "on_frame", withhold_read_frame)
    monkeypatch.setattr(review.driver, "_record", store)
    receive = server.receive

    def observe_receive(timeout, **kwargs):
        # The write guard may drain earlier thread notifications before
        # turn/start is sent. The gate is only for the held reply.
        if frame_read.is_set() and kwargs.get("received_by") is not None:
            draining.set()
            if not hold_through_drain:
                assert enqueued.wait(EVENT_TIMEOUT)
        return receive(timeout, **kwargs)

    monkeypatch.setattr(server, "receive", observe_receive)
    completed_receive_pending = server.completed_receive_pending

    def observe_pending(deadline):
        pending = completed_receive_pending(deadline)
        if pending and receipt_clock.now() >= deadline:
            pending_after_cutoff.set()
        return pending

    monkeypatch.setattr(server, "completed_receive_pending", observe_pending)

    def start_or_poll():
        if not save_fails:
            return review.start()
        with pytest.raises(CodexError) as caught:
            review.start()
        assert (caught.value.code, caught.value.write_status) == ("native_receipt_unavailable", "written")
        assert continue_operation.wait(EVENT_TIMEOUT)
        review.driver.poll()
        return None

    with ThreadPoolExecutor(max_workers=1) as executor:
        operation = executor.submit(start_or_poll)
        try:
            assert frame_read.wait(EVENT_TIMEOUT)
            cutoff = review.driver._prompt.receipt_deadline
            assert 0 < read_times[0] < cutoff
            receipt_clock.advance_past(cutoff)
            continue_operation.set()
            if hold_through_drain:
                assert pending_after_cutoff.wait(EVENT_TIMEOUT), "the complete reply must remain pending after cutoff"
            else:
                assert draining.wait(EVENT_TIMEOUT), "the driver must drain complete lines before checking history"
            allow_enqueue.set()
            returned = operation.result(timeout=EVENT_TIMEOUT)
        finally:
            continue_operation.set()
            allow_enqueue.set()

    bindings = review.emitted("turn_bound")
    assert bindings, "the original, timely reply must still bind with empty history"
    bound, = bindings
    assert (bound["method"], bound["native_turn_id"], bound["client_user_message_id"]) == (
        "turn/start", TURN_ID, CLIENT_ID,
    )
    if not save_fails:
        assert returned == TURN_ID
    assert not any(event.get("native_prompt_send_unknown") for event in review.events)
    assert len(review.frames("turn/start")) == 1
    assert not review.frames("thread/turns/list")
    receipt, = review.emitted("write_receipt")
    assert (receipt["action_id"], receipt["attempt_no"], receipt["write_status"]) == ("prompt-1", 1, "written")
    original = review.records[bound["native_record_ref"]["seq"] - 1]["frame"]
    assert original == start[1]["send"] | {"id": receipt["rpc_id"]}


@pytest.mark.parametrize(("reply", "claim", "source"), [
    ("absent", "unchecked", None),
    ("absent", "unique", "thread/items/list"),
    ("absent", "zero", None),
    ("absent", "multiple", None),
    ("timely", "unchecked", "turn/start"),
    ("timely", "unique", "turn/start"),
    ("timely", "zero", None),
    ("timely", "multiple", None),
    ("late", "unchecked", None),
    ("late", "unique", "thread/items/list"),
    ("late", "zero", None),
    ("late", "multiple", None),
    ("conflict", "unchecked", None),
    ("conflict", "unique", "thread/items/list"),
    ("conflict", "zero", None),
    ("conflict", "multiple", None),
], ids=[
    f"{reply}-{claim}"
    for reply in ("absent", "timely", "late", "conflict")
    for claim in ("unchecked", "unique", "zero", "multiple")
])
@pytest.mark.parametrize("terminal", ["live", "history", "none"])
def test_v5_start_evidence_matrix(review, monkeypatch, receipt_clock, reply, claim, source, terminal):
    workspace = review.lab.workspace
    roster_params = {"threadId": THREAD_ID, "itemsView": "notLoaded"}
    seed_old_turn = reply == "conflict" and claim == "unchecked"
    opening = []
    if seed_old_turn:
        opening = [
            {"recv": {"method": "thread/turns/list", "params": roster_params}, "capture_id": "older-recovery"},
            {"send": {"result": {"data": [terminal_turn(OTHER_TURN)], "nextCursor": None}},
             "reply_to": "older-recovery"},
        ]
    target = terminal_turn() if terminal == "history" else terminal_turn(status="inProgress", completed_at=False)
    if claim == "unchecked":
        # A known binding may read just its directory row. An unresolved
        # binding sees an empty roster and cannot check a client message ID.
        roster = [[target]] if reply == "timely" and terminal == "history" else [[]]
    else:
        roster = [[terminal_turn(OTHER_TURN)], [target]]
    items = {
        OTHER_TURN: [[user_item(CLIENT_ID if claim == "multiple" else "older-input"),
                      final_item("Older turn's answer", item_id="old-answer")]],
        TURN_ID: [[user_item("different-first-input", item_id="initial-item")],
                  [user_item(CLIENT_ID if claim in ("unique", "multiple") else "other-input"), plain_final_item()]],
    }
    start = turn_steps(turn_id=OTHER_TURN if reply in ("conflict", "late") else TURN_ID)
    ack = start[1]["send"]
    ack["matrixReply"] = reply
    live = completed_steps() if terminal == "live" else []
    review.plan(
        *opening, *history_steps(workspace, turns=roster, items=items), start[0], *live,
        *([gate("release-late-reply")] if reply == "late" else []),
        *([start[1]] if reply != "absent" else []), gate("matrix-ready"),
    )
    review.open()
    if seed_old_turn:
        assert review.driver.recover_turn(action(2), "older-input", OTHER_TURN) == OTHER_TURN
        review.wait_event("answer", lambda event: event["operation_id"] == "op-2")
    hold_reply = reply in ("timely", "conflict") and claim != "unchecked"
    received_at = []
    frame_read, release_enqueue = Event(), Event()
    receive = review.driver._server.transport.on_frame

    def optionally_hold(raw, frame, context=None):
        if hold_reply and frame is not None and frame.get("matrixReply") == reply:
            assert raw.endswith(b"\n")
            received_at.append(context[0])
            frame_read.set()
            assert release_enqueue.wait(EVENT_TIMEOUT)
        receive(raw, frame, context)

    failed_once = False

    def record(evidence):
        nonlocal failed_once
        if evidence["direction"] == "local" and evidence["method"] == "turn/start" and not failed_once:
            failed_once = True
            raise OSError("offline receipt persistence failed once")
        return review.record(evidence)

    monkeypatch.setattr(review.driver._server.transport, "on_frame", optionally_hold)
    monkeypatch.setattr(review.driver, "_record", record)
    try:
        with pytest.raises(CodexError) as caught:
            review.start()
        assert (caught.value.code, caught.value.write_status) == ("native_receipt_unavailable", "written")
        cutoff = review.driver._prompt.receipt_deadline
        if reply == "late":
            review.wait_gate("release-late-reply")
            receipt_clock.advance_past(cutoff)
            review.release("release-late-reply")
        review.wait_gate("matrix-ready")
        sent, = review.frames("turn/start")
        assert sent["params"]["clientUserMessageId"] == CLIENT_ID
        if hold_reply:
            assert frame_read.wait(EVENT_TIMEOUT) and received_at[0] < cutoff
        elif reply != "absent":
            review.wait_frame(ack | {"id": sent["id"]})
        if source != "turn/start" or hold_reply:
            receipt_clock.advance_past(cutoff)
        if hold_reply:
            review.recover_with_held_reply(release_enqueue)
        else:
            review.driver.poll()
    finally:
        release_enqueue.set()

    def original_events(kind):
        return [event for event in review.emitted(kind) if event["operation_id"] == "op-1"]

    if source is None:
        assert not original_events("turn_bound")
        assert not original_events("terminal") and not original_events("answer")
        unknown, = [event for event in original_events("diagnostic") if event.get("native_prompt_send_unknown")]
        assert unknown["write_status"] == "written"
        if claim in ("zero", "multiple"):
            assert unknown["code"] == ("native_turn_association_missing" if claim == "zero"
                                       else "native_turn_association_ambiguous")
    else:
        bound, = original_events("turn_bound")
        assert (bound["native_turn_id"], bound["method"], bound["client_user_message_id"]) == (TURN_ID, source, CLIENT_ID)
        assert not any(event.get("native_prompt_send_unknown") for event in original_events("diagnostic"))
        if claim == "unchecked" and terminal == "history":
            assert not original_events("terminal")
            assert review.driver.recover_turn(action(), CLIENT_ID, TURN_ID) == TURN_ID
        if terminal == "none":
            assert not original_events("terminal") and not original_events("answer")
        else:
            stopped, = original_events("terminal")
            assert stopped["native_turn_id"] == TURN_ID and stopped["state"] == "completed"
            assert stopped["method"] == ("turn/completed" if terminal == "live" else "thread/turns/list")
            answer = review.wait_event("answer", lambda event: event["operation_id"] == "op-1")
            assert answer["native_turn_id"] == TURN_ID and answer["final"] and answer["text"] == FINAL_TEXT
            assert len(original_events("answer")) == 1

    reads = [f for f in review.frames("thread/items/list") if f["params"]["turnId"] == TURN_ID]
    if claim == "unique" and source is not None:
        # Both pages already verified the original client ID and, when the
        # terminal was available, carry the same turn's reusable answer.
        assert len(reads) == 2
    if claim == "unchecked" and terminal == "none":
        assert not reads
    with pytest.raises(CodexError, match="already entered"):
        review.start()
    assert review.frames("turn/start") == [sent]
    receipt, = original_events("write_receipt")
    assert (receipt["action_id"], receipt["attempt_no"], receipt["write_status"]) == ("prompt-1", 1, "written")


@pytest.mark.parametrize(("method", "field", "shape"), [
    *[(method, "result", shape) for method in ("thread/turns/list", "thread/items/list")
      for shape in ("array", "scalar", "missing-data", "nested-page", "nested-entry")],
    ("thread/items/list", "error", "array"),
    ("thread/items/list", "error", "nested-error"),
    ("initialize", "result", "array"),
    ("initialize", "result", "nested-initialize"),
    ("thread/start", "result", "scalar"),
    ("thread/read", "result", "nested-thread"),
    ("thread/resume", "result", "array"),
    ("turn/start", "result", "nested-turn"),
    ("thread/started", "params", "array"),
    ("thread/settings/updated", "params", "nested-settings"),
    ("turn/started", "params", "nested-turn"),
    ("turn/completed", "params", "scalar"),
    ("item/started", "params", "nested-item"),
    ("item/completed", "params", "nested-item"),
    ("item/tool/call", "params", "array"),
    ("item/tool/requestUserInput", "params", "nested-questions"),
    ("account/chatgptAuthTokens/refresh", "params", "scalar"),
    ("attestation/generate", "params", "array"),
    ("mcpServer/oauth/fixture", "params", "scalar"),
    ("remoteControl/fixture", "params", "array"),
])
def test_v5_malformed_protected_frame_retains_only_envelope(review, method, field, shape):
    marker = "OFFLINE_UNTRUSTED_PAYLOAD"
    native = {"threadId": THREAD_ID, "turnId": TURN_ID}
    payloads = {
        "array": [{"opaque": marker}],
        "scalar": marker,
        "missing-data": {"nextCursor": None, "unexpectedResult": {"opaque": marker}},
        "nested-page": {"data": {"rows": [{"opaque": marker}]}, "nextCursor": None, "unexpectedResult": marker},
        "nested-entry": {"data": [{"wrapper": {"opaque": marker}}], "nextCursor": None, "unexpectedResult": marker},
        "nested-error": {"code": -32603, "message": {"opaque": marker}},
        "nested-initialize": {"userAgent": {"opaque": marker}},
        "nested-thread": {"thread": {"wrapper": {"opaque": marker}}, "model": marker},
        "nested-turn": {**native, "turn": {"wrapper": {"opaque": marker}}, "unexpected": marker},
        "nested-settings": {**native, "threadSettings": {"model": {"opaque": marker}}},
        "nested-item": {**native, "item": {"wrapper": {"opaque": marker}}, "unexpected": marker},
        "nested-questions": {**native, "itemId": "offline-question", "isBlocking": True,
                             "questions": {"opaque": marker}},
    }
    envelope = {"emittedAtMs": 56, "futureEnvelope": {"number": 3}}
    bad = {**envelope, field: payloads[shape]}
    code = ("native_history_invalid" if shape in ("missing-data", "nested-page", "nested-entry")
            else "native_protocol_unsupported")
    if shape == "nested-settings":
        code = "native_payload_unrecognized"
    if field == "params":
        callback = method.startswith(("item/tool/", "account/", "attestation/", "mcpServer/oauth", "remoteControl/"))
        bad = {**bad, "method": method}
        if callback:
            bad["id"] = "offline-malformed"
            code = ("native_callback_unbound" if method == "item/tool/requestUserInput"
                    else "unsupported_native_callback")
        review.plan(*turn_steps(), {"send": bad}, gate("malformed-queued"))
        review.open()
        assert review.start() == TURN_ID
        review.wait_gate("malformed-queued")
        review.wait_frame(bad)
        review.driver.poll()
    else:
        script = [
            {"recv": {"method": method}, "capture_id": "malformed"},
            {"send": bad, "reply_to": "malformed"},
        ]
        if method in ("initialize", "thread/start", "thread/read", "thread/resume"):
            review.plan(*script, thread=False, opening=[] if method == "initialize" else None)
            with pytest.raises(CodexError) as caught:
                if method in ("thread/read", "thread/resume"):
                    review.open(thread_id=THREAD_ID, resume=method == "thread/resume")
                else:
                    review.open()
            assert caught.value.code == code
        elif method == "turn/start":
            review.plan(*history_steps(review.lab.workspace, turns=[[]]), *script)
            review.open()
            assert review.start() is None
        elif method == "thread/turns/list":
            review.plan(*script)
            review.open()
            assert review.driver.recover_turn(action(), CLIENT_ID) is None
        else:
            review.plan(*turn_steps(), *completed_steps(), *script)
            review.open()
            assert review.start() == TURN_ID
            rejected = review.wait_event("answer")
            assert not rejected["final"] and rejected["reason"] == code
        request, = review.frames(method)
        bad["id"] = request["id"]

    assert marker not in json.dumps((review.records, review.events))
    [record] = [r for r in review.records if r["direction"] == "in" and r["method"] == method
                and (r["frame"].get("futureEnvelope") == envelope["futureEnvelope"]
                     or (field == "params" and r["frame"].get("id") == bad.get("id") and "id" in bad))]
    if method.startswith(("account/", "attestation/", "mcpServer/oauth", "remoteControl/")):
        expected = {"method": method, "id": bad["id"], "payloadOmitted": True}
    elif shape == "nested-settings":
        expected = {**bad, field: {"threadId": THREAD_ID, "threadSettings": {"payloadOmitted": True},
                                  "payloadOmitted": True}}
        assert review.emitted("configuration")[0]["config"] == {}
    else:
        expected = {**bad, field: {"payloadOmitted": True}}
    assert record["frame"] == expected
    reference = {"seq": review.records.index(record) + 1}
    assert any(e["method"] == method and e["native_record_ref"] == reference
               and (e.get("code") or e.get("reason")) == code for e in review.events)


@pytest.mark.parametrize(("reply", "claim", "source"), [
    ("timely", "stale", "turn/start"),
    ("timely", "items-hidden", "turn/start"),
    ("timely", "null-client", "turn/start"),
    ("timely", "other-client", None),
    ("timely", "same-turn-multiple", None),
    ("timely", "first-page-error", "turn/start"),
    ("timely", "next-page-error", "turn/start"),
    ("timely", "next-page-target", "turn/start"),
    ("timely", "next-page-contradiction", None),
    ("timely", "next-page-other-claim", None),
    ("timely", "items-page-error", "turn/start"),
    ("timely", "items-page-original", "turn/start"),
    ("timely", "items-page-contradiction", None),
    ("wrong-thread", "unique", "thread/items/list"),
    ("wrong-thread", "stale", None),
    ("wrong-thread", "first-page-error", None),
    ("wrong-thread", "next-page-error", None),
    ("absent", "first-page-error", None),
    ("absent", "next-page-error", None),
    ("absent", "items-page-original", None),
    ("late", "first-page-error", None),
    ("late", "next-page-error", None),
    ("rejection", "stale", None),
    ("rejection", "unique", "thread/items/list"),
])
@pytest.mark.parametrize("terminal", ("none", "live", "history"))
def test_v6_start_evidence_matrix(review, monkeypatch, receipt_clock, reply, claim, source, terminal):
    native_error = {"code": -32602, "message": "offline invalid params"}
    history_error = {"code": -32000, "message": "offline history unavailable"}
    target = terminal_turn() if terminal == "history" else terminal_turn(status="inProgress", completed_at=False)
    older = terminal_turn(OTHER_TURN)
    roster = [[older]] if claim == "stale" else [[older], [target]]
    rows = {
        "items-hidden": [[]],
        "null-client": [[user_item(None), plain_final_item()]],
        "other-client": [[user_item("other-message"), plain_final_item()]],
        "same-turn-multiple": [[user_item(CLIENT_ID)],
                               [user_item(CLIENT_ID, item_id="other-item"), plain_final_item()]],
        "next-page-contradiction": [[user_item("other-message"), plain_final_item()]],
        "next-page-target": [[user_item(None), plain_final_item()]],
        "items-page-error": [[user_item(None)], [plain_final_item()]],
        "items-page-original": [[user_item(CLIENT_ID)], [plain_final_item()]],
        "items-page-contradiction": [[user_item("other-message")], [plain_final_item()]],
        "unique": [[user_item(CLIENT_ID)], [plain_final_item()]],
    }.get(claim, [[plain_final_item()]])
    older_client = CLIENT_ID if claim == "next-page-other-claim" else "older-message"
    items = {OTHER_TURN: [[user_item(older_client)]], TURN_ID: rows}
    page_errors = {TURN_ID: {2: history_error}} if claim.startswith("items-page-") else {}
    directory_error = claim.startswith(("first-page-", "next-page-"))
    history = history_steps(
        review.lab.workspace, turns=None if directory_error else roster, items=items, item_page_errors=page_errors,
    )
    if directory_error:
        params = {"threadId": THREAD_ID, "itemsView": "notLoaded"}
        if claim == "first-page-error":
            history.append(respond_to("thread/turns/list", params, {"error": history_error}))
        else:
            cursor = "offline-incomplete-directory"
            prefix = [older] if claim in ("next-page-error", "next-page-other-claim") else [target]
            history.extend([
                respond_to("thread/turns/list", params, {"result": {"data": prefix, "nextCursor": cursor}},
                           params_absent=("cursor",)),
                respond_to("thread/turns/list", {**params, "cursor": cursor}, {"error": history_error}),
            ])
    request, answer, active, started = turn_steps()
    if reply == "wrong-thread":
        answer["send"]["result"]["threadId"] = "offline-foreign-thread"
    if reply == "rejection":
        answer["send"] = {"error": native_error}
    ack = answer["send"]
    ack["matrixCase"] = reply
    live = [active, started, *completed_steps()] if terminal == "live" else []
    review.plan(
        *history, request, *live,
        *([gate("late-only")] if reply == "late" else []),
        *([answer] if reply != "absent" else []), gate("matrix-ready"),
    )
    review.open()
    hold_reply = reply in ("timely", "wrong-thread", "rejection")
    received_at = []
    frame_read, release_enqueue = Event(), Event()
    receive = review.driver._server.transport.on_frame

    def optionally_hold(raw, frame, context=None):
        if hold_reply and frame is not None and frame.get("matrixCase") == reply:
            received_at.append(context[0])
            frame_read.set()
            assert release_enqueue.wait(EVENT_TIMEOUT)
        receive(raw, frame, context)

    failed_once = False

    def record(evidence):
        nonlocal failed_once
        if evidence["direction"] == "local" and evidence["method"] == "turn/start" and not failed_once:
            failed_once = True
            raise OSError("offline receipt persistence failed once")
        return review.record(evidence)

    monkeypatch.setattr(review.driver._server.transport, "on_frame", optionally_hold)
    monkeypatch.setattr(review.driver, "_record", record)
    try:
        with pytest.raises(CodexError) as caught:
            review.start()
        assert (caught.value.code, caught.value.write_status) == ("native_receipt_unavailable", "written")
        cutoff = review.driver._prompt.receipt_deadline
        if reply == "late":
            review.wait_gate("late-only")
            receipt_clock.advance_past(cutoff)
            review.release("late-only")
        review.wait_gate("matrix-ready")
        sent, = review.frames("turn/start")
        assert sent["params"]["clientUserMessageId"] == CLIENT_ID
        if hold_reply:
            assert frame_read.wait(EVENT_TIMEOUT) and received_at[0] < cutoff
        elif reply == "late":
            review.wait_frame(ack | {"id": sent["id"]})
        receipt_clock.advance_past(cutoff)
        if hold_reply:
            review.recover_with_held_reply(release_enqueue)
        else:
            review.driver.poll()
    finally:
        release_enqueue.set()

    diagnostics = review.emitted("diagnostic")
    rejected = reply == "rejection" and claim == "stale" and terminal != "live"
    assert [e["native_turn_id"] for e in review.emitted("turn_bound")] == ([TURN_ID] if source else [])
    unknown = [e for e in diagnostics if e.get("native_prompt_send_unknown")]
    assert bool(unknown) == (source is None and not rejected)
    if unknown:
        assert unknown[0]["write_status"] == "written"
    if rejected:
        assert review.driver._prompt is None
        assert any(e.get("raw_error") == native_error for e in diagnostics)
    if source:
        assert review.emitted("turn_bound")[0]["method"] == source
    target_in_directory = claim not in ("stale", "first-page-error", "next-page-error")
    expected_stop = bool(source and (terminal == "live" or (terminal == "history" and target_in_directory)))
    assert len(review.emitted("terminal")) == int(expected_stop)
    if expected_stop:
        stop, = review.emitted("terminal")
        assert stop["native_turn_id"] == TURN_ID and stop["state"] == "completed"
        assert stop["method"] == ("turn/completed" if terminal == "live" else "thread/turns/list")
        if claim in ("items-hidden", "items-page-error", "items-page-original"):
            unconfirmed = review.wait_event("answer")
            if claim == "items-hidden":
                reason = "native_answer_source_conflict" if terminal == "live" else "native_final_answer_missing"
            else:
                reason = "native_rpc_error"
            assert not unconfirmed["final"] and unconfirmed["reason"] == reason
        else:
            final = review.wait_event("answer", lambda event: event["final"])
            assert final["native_turn_id"] == TURN_ID and final["text"] == FINAL_TEXT
    else:
        assert not review.emitted("answer")

    with pytest.raises(CodexError, match="already entered"):
        review.start()
    assert review.frames("turn/start") == [sent]
    receipt, = review.emitted("write_receipt")
    assert (receipt["action_id"], receipt["attempt_no"], receipt["write_status"]) == ("prompt-1", 1, "written")


@pytest.mark.parametrize(("observation", "read_count"), (("agree", 2), ("disagree", 4), ("during-items", 4)))
def test_v6_terminal_source_matrix(review, observation, read_count, short_codex_start_receipt):
    status = {"agree": "completed", "disagree": "failed", "during-items": "inProgress"}[observation]
    roster_turn = terminal_turn(status=status, completed_at=status != "inProgress")
    directory = history_steps(review.lab.workspace, turns=[[roster_turn]])
    pages = [step for step in history_steps(
        review.lab.workspace, items={TURN_ID: [[user_item(CLIENT_ID)], [plain_final_item()]]},
    ) if step["respond_to"]["recv"]["method"] == "thread/items/list"]
    open_turn = turn_steps()[0]
    live = completed_steps()
    if observation == "during-items":
        first = next(step["respond_to"] for step in pages if step["respond_to"].get("params_absent"))
        read = {"recv": first["recv"], "capture_id": "items-started"}
        finish = {"send": first["send"], "reply_to": "items-started"}
        review.plan(*directory, open_turn, read, *live, finish, *pages)
    else:
        review.plan(*directory, *pages, open_turn, *live)
    review.open()
    short_codex_start_receipt(review.driver)
    assert review.start() == TURN_ID
    stopped, = review.emitted("terminal")
    assert (stopped["native_turn_id"], stopped["method"], stopped["stop_reason"]) == (TURN_ID, "turn/completed", "completed")
    assert sum(event["code"] == "native_terminal_conflict" for event in review.emitted("diagnostic")) == (
        1 if observation == "disagree" else 0
    )
    final = review.wait_event("answer", lambda event: event["final"])
    assert (final["native_turn_id"], final["text"]) == (TURN_ID, FINAL_TEXT)
    assert len(review.frames("thread/items/list")) == read_count
    receipt, = review.emitted("write_receipt")
    assert receipt["write_status"] == "written"
    assert len(review.frames("turn/start")) == 1


def test_v6_terminal_cross_process_interrupted_without_timestamp(review):
    review.plan(*turn_steps())
    review.open()
    assert review.start() == TURN_ID
    assert review.driver.shutdown()["resources_released"]
    receipt, = review.emitted("write_receipt")
    assert receipt["write_status"] == "written"
    review.lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(review.lab.workspace, turns=[[terminal_turn(status="interrupted", completed_at=False)]],
                       items={TURN_ID: [[user_item(CLIENT_ID), final_item()]]}, other_process=True),
    ], connection=2)
    observer = ReviewSession(review.lab, connection=2)
    try:
        observer.open(thread_id=THREAD_ID)
        assert observer.driver.recover_turn(action(), CLIENT_ID) == TURN_ID
        assert observer.emitted("turn_bound")[0]["native_turn_id"] == TURN_ID
        assert any(event["code"] == "native_history_terminal_unconfirmed" for event in observer.emitted("diagnostic"))
        assert not observer.emitted("terminal") and not observer.emitted("answer")
        assert not observer.emitted("write_receipt") and not observer.frames("turn/start")
        assert len(review.frames("turn/start")) == 1
    finally:
        assert observer.driver.shutdown()["resources_released"]


def test_v6_native_start_rejection_is_preserved_without_entering_history(review):
    error = {"code": -32602, "message": "offline invalid params"}
    review.plan(turn_steps()[0], {"send": {"error": error}, "reply_to": "turn"})
    review.open()
    with pytest.raises(CodexError) as caught:
        review.start()
    assert (caught.value.origin, caught.value.raw_error, caught.value.write_status) == ("native_rpc_error", error, "written")
    assert not review.emitted("turn_bound") and not review.emitted("terminal") and not review.emitted("answer")
    assert not review.frames("thread/turns/list")
    receipt, = review.emitted("write_receipt")
    assert receipt["write_status"] == "written"
    with pytest.raises(CodexError, match="already entered"):
        review.start()
    assert len(review.frames("turn/start")) == 1


@pytest.mark.parametrize("explicit_other_input", (False, True), ids=("no-conflict", "other-input"))
@pytest.mark.parametrize("reply_stage", ("during-scan", "after-scan", "before-retry"))
def test_v6_start_reply_uses_evidence_from_recovery_started_before_cutoff(
    review, monkeypatch, explicit_other_input, reply_stage,
):
    client = "other-message" if explicit_other_input else None
    roster = history_steps(review.lab.workspace, turns=[[terminal_turn()]])
    start, ack = turn_steps()[:2]
    item_page = {
        "result": {"data": [{"turnId": TURN_ID, "item": user_item(client)},
                            {"turnId": TURN_ID, "item": plain_final_item()}]},
    }
    query = {"recv": {"method": "thread/items/list", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
             "capture_id": "items"}
    page = {"send": item_page, "reply_to": "items"}
    delayed = [ack, page]
    if reply_stage != "during-scan":
        delayed = [page, gate("after-scan"), ack]
    if reply_stage == "before-retry":
        delayed.insert(2, respond_to("thread/turns/list", {"threadId": THREAD_ID, "itemsView": "notLoaded"},
                                     {"result": {"data": []}}))
    review.plan(*roster, start, query, *delayed, gate("recovery-ready"))
    review.open()

    saved = False

    def record(evidence):
        nonlocal saved
        if evidence["direction"] == "local" and evidence["method"] == "turn/start" and not saved:
            saved = True
            raise OSError("offline receipt persistence failed once")
        return review.record(evidence)

    monkeypatch.setattr(review.driver, "_record", record)
    with pytest.raises(CodexError) as caught:
        review.start()
    assert (caught.value.code, caught.value.write_status) == ("native_receipt_unavailable", "written")
    cutoff = review.driver._prompt.receipt_deadline

    selected = review.driver.recover_turn(action(), CLIENT_ID)
    sent, = review.frames("turn/start")
    if reply_stage != "during-scan":
        assert selected is None
        review.wait_gate("after-scan")
        review.release("after-scan")
        review.wait_frame(ack["send"] | {"id": sent["id"]})
        if reply_stage == "before-retry":
            selected = review.driver.recover_turn(action(), CLIENT_ID)
            assert selected == (None if explicit_other_input else TURN_ID)
    else:
        assert selected == (None if explicit_other_input else TURN_ID)
    assert monotonic() < cutoff
    review.driver.poll()

    if explicit_other_input:
        assert not review.emitted("turn_bound") and not review.emitted("terminal") and not review.emitted("answer")
        assert any(event.get("native_prompt_send_unknown") for event in review.emitted("diagnostic"))
    else:
        bound, = review.emitted("turn_bound")
        assert (bound["native_turn_id"], bound["method"]) == (TURN_ID, "turn/start")
        terminal, = review.emitted("terminal")
        assert (terminal["native_turn_id"], terminal["method"]) == (TURN_ID, "thread/turns/list")
        final = review.wait_event("answer", lambda event: event["final"])
        assert (final["native_turn_id"], final["text"]) == (TURN_ID, FINAL_TEXT)
    assert len(review.frames("thread/turns/list")) == (2 if reply_stage == "before-retry" else 1)
    assert len(review.frames("thread/items/list")) == 1
    with pytest.raises(CodexError, match="already entered"):
        review.start()
    assert review.frames("turn/start") == [sent]
    receipt, = review.emitted("write_receipt")
    assert receipt["write_status"] == "written"


def test_v6_notice_error_omits_opaque_data_without_dropping_terminal(review):
    marker = "OFFLINE_PRIVATE_MIXED_ERROR"
    terminal = completed_steps()
    notice = terminal[-1]["send"]
    error = {"code": -32000, "message": "offline example"}
    extension = {"emittedAtMs": 66, "futureEnvelope": {"flag": True}}
    notice.update(extension, error={**error, "data": {"private": marker}})
    review.plan(*turn_steps(), *terminal, *history_steps(review.lab.workspace, items={TURN_ID: [[final_item()]]}))
    review.open()
    assert review.start() == TURN_ID
    stop = review.wait_event("terminal")
    original = review.records[stop["native_record_ref"]["seq"] - 1]["frame"]
    assert original["error"] == {**error, "payloadOmitted": True}
    assert {k: original[k] for k in extension} == extension
    assert original["params"]["turn"]["id"] == TURN_ID
    assert marker not in json.dumps((review.records, review.events))


def test_v6_interrupt_malformed_result_omits_payload(review):
    marker = "OFFLINE_PRIVATE_INTERRUPT"
    envelope = {"emittedAtMs": 66, "futureEnvelope": {"flag": True}}
    review.plan(
        *turn_steps(), {"recv": {"method": "turn/interrupt"}, "capture_id": "interrupt"},
        {"send": {**envelope, "result": [{"private": marker}]}, "reply_to": "interrupt"},
    )
    review.open()
    assert review.start() == TURN_ID
    with pytest.raises(CodexError) as caught:
        review.driver.interrupt(action(name="cancel"), TURN_ID)
    assert caught.value.code == "native_protocol_unsupported"
    request, = review.frames("turn/interrupt")
    original = review.records[caught.value.native_record_ref["seq"] - 1]["frame"]
    assert original == {**envelope, "id": request["id"], "result": {"payloadOmitted": True}}
    assert marker not in json.dumps((review.records, review.events))


@pytest.mark.parametrize("variant", ("omit-history-mode", "active-flags-object", "unknown-active-flag"))
def test_v6_thread_started_uses_schema_status_and_optional_mode(review, variant):
    marker = "OFFLINE_PRIVATE_ACTIVE_FLAGS"
    opening = thread_steps(review.lab.workspace)
    notice = opening[-1]["send"]
    envelope = {"emittedAtMs": 66, "futureEnvelope": {"flag": True}}
    notice.update(envelope)
    payload = notice["params"]["thread"]
    if variant == "omit-history-mode":
        del payload["historyMode"]
    else:
        payload["status"] = {
            "type": "active", "activeFlags": {"private": marker} if variant == "active-flags-object" else [marker],
        }
    review.plan(*opening, gate("thread-notice"), thread=False)
    review.open()
    review.wait_gate("thread-notice")
    event = review.wait_event("thread_started")
    bound, = review.emitted("thread_bound")
    reply = review.records[bound["native_record_ref"]["seq"] - 1]["frame"]
    assert reply["result"]["thread"]["historyMode"] == "paginated"
    original = review.records[event["native_record_ref"]["seq"] - 1]["frame"]
    assert {k: original[k] for k in envelope} == envelope
    if variant == "omit-history-mode":
        assert original["params"]["thread"]["id"] == THREAD_ID
        assert "historyMode" not in original["params"]["thread"]
    else:
        diagnostic, = review.emitted("diagnostic")
        assert diagnostic["code"] == "native_payload_unrecognized"
        assert diagnostic["native_record_ref"] == event["native_record_ref"]
        assert original["params"]["thread"]["status"] == {"type": "active", "payloadOmitted": True}
    assert marker not in json.dumps((review.records, review.events))


def test_v6_empty_backwards_cursor_retains_last_answer_page(review):
    envelope = {"emittedAtMs": 66, "futureEnvelope": {"flag": True}}
    reply = {**envelope, "result": {"data": [{"turnId": TURN_ID, "item": plain_final_item()}],
                                   "nextCursor": None, "backwardsCursor": ""}}
    review.plan(
        *turn_steps(), *completed_steps(),
        respond_to("thread/items/list", {"threadId": THREAD_ID, "turnId": TURN_ID}, reply),
    )
    review.open()
    assert review.start() == TURN_ID
    answer = review.wait_event("answer")
    assert answer["final"] and answer["text"] == FINAL_TEXT
    original = review.records[answer["native_record_ref"]["seq"] - 1]["frame"]
    assert original == {**reply, "id": review.frames("thread/items/list")[0]["id"]}


@pytest.mark.parametrize("repeat", (False, True), ids=("page", "loop"))
def test_v6_empty_forward_cursor_is_opaque_and_repeat_is_invalid(review, repeat):
    params = {"threadId": THREAD_ID, "turnId": TURN_ID}
    final = {"turnId": TURN_ID, "item": plain_final_item()}
    first = {"result": {"data": [], "nextCursor": ""}}
    second = {"result": {"data": [final], "nextCursor": "" if repeat else None}}
    review.plan(
        *turn_steps(), *completed_steps(),
        respond_to("thread/items/list", params, first, params_absent=("cursor",)),
        respond_to("thread/items/list", {**params, "cursor": ""}, second),
    )
    review.open()
    assert review.start() == TURN_ID
    answer = review.wait_event("answer")
    assert [call["params"].get("cursor") for call in review.frames("thread/items/list")] == [None, ""]
    if repeat:
        assert not answer["final"] and answer["reason"] == "native_history_invalid"
    else:
        assert answer["final"] and answer["text"] == FINAL_TEXT


def test_v6_paginated_announcement_does_not_supply_rpc_capability(review):
    opening = thread_steps(review.lab.workspace)
    del opening[1]["send"]["result"]["thread"]["historyMode"]
    review.plan(opening[0], opening[2], opening[1], thread=False)
    with pytest.raises(CodexError) as caught:
        review.open()
    assert caught.value.code == "native_protocol_unsupported"
    reply = review.records[caught.value.native_record_ref["seq"] - 1]["frame"]
    thread = reply["result"]["thread"]
    assert thread["id"] == THREAD_ID and "historyMode" not in thread
    assert not review.emitted("thread_bound")


@pytest.mark.parametrize(("variant", "method"), [
    ("handshake-metadata", "initialize"),
    ("thread-config-enum", "thread/start"),
    ("thread-status-type", "thread/start"),
    ("active-flag", "thread/started"),
    ("early-active-flag", "thread/started"),
    ("status-change-flags", "thread/status/changed"),
    ("settings-nested-extension", "thread/settings/updated"),
    ("new-required-field", "turn/start"),
    ("absent-start-auxiliary-fields", "turn/start"),
    ("new-completed-item", "item/completed"),
    ("early-new-completed-item", "item/completed"),
    ("new-embedded-item", "turn/completed"),
    ("new-payload-fields", "turn/completed"),
    ("new-history-item", "thread/items/list"),
    ("new-history-fields", "thread/items/list"),
    ("malformed-optional-metadata", "turn/completed"),
    ("new-stop-status", "turn/completed"),
])
def test_v7_future_payload_preserves_turn_and_omits_unrecognized_contents(review, variant, method):
    marker = "OFFLINE_V7_PRIVATE_PAYLOAD"
    future_state = "awaitingOfflineWorkspace"
    future_stop = "suspendedByFutureCodex"
    future_type = "offlineNewItemType"
    extension = {"content": marker}
    envelope = {"emittedAtMs": 17, "futureEnvelope": {"variant": variant}}
    item = {"id": "future-item", "type": future_type, "newPrivateField": extension}
    initialize = initialize_steps()
    opening = thread_steps(review.lab.workspace)
    start = turn_steps()
    finishing = completed_steps()
    terminal = finishing[-1]["send"]
    page = {"result": {"data": [{"turnId": TURN_ID, "item": plain_final_item()}],
                       "nextCursor": None, "backwardsCursor": ""}}
    before = []
    during = []
    resume_terminal = []
    if variant == "handshake-metadata":
        changed = initialize[1]["send"]
        changed["result"]["platformOs"] = extension
    elif variant == "thread-config-enum":
        changed = opening[1]["send"]
        changed["result"]["approvalsReviewer"] = marker
    elif variant == "thread-status-type":
        changed = opening[1]["send"]
        changed["result"]["thread"]["status"] = {"type": future_state, "details": extension}
        before = [gate("after-unknown-thread-status"),
                  {"send": {"method": "thread/status/changed",
                            "params": {"threadId": THREAD_ID, "status": {"type": "idle"}}}}]
    elif variant in ("active-flag", "early-active-flag", "status-change-flags"):
        status = {"type": "active", "activeFlags": ["waitingOnApproval", marker]}
        if method == "thread/started":
            changed = opening[-1]["send"]
            changed["params"]["thread"]["status"] = status
            if variant == "early-active-flag":
                opening[-2:] = [opening[-1], opening[-2]]
        else:
            changed = {"method": method, "params": {"threadId": THREAD_ID, "status": status}}
            during = [{"send": changed}]
    elif variant == "settings-nested-extension":
        changed = frame("explicit-effort-settings", workspace=review.lab.workspace)
        changed["params"]["threadSettings"]["sandboxPolicy"]["newSettings"] = extension
        during = [{"send": changed}]
    elif variant in ("new-required-field", "absent-start-auxiliary-fields"):
        changed = start[1]["send"]
        if variant == "absent-start-auxiliary-fields":
            changed["result"]["turn"] = {"id": TURN_ID}
        changed["result"]["newRequiredInFuture"] = extension
    elif variant in ("new-completed-item", "early-new-completed-item"):
        changed = {"method": method, "params": {
            "threadId": THREAD_ID, "turnId": TURN_ID, "item": item, "completedAtMs": 0,
        }}
        if variant == "early-new-completed-item":
            start.insert(1, {"send": changed})
        else:
            during = [{"send": changed}]
    elif variant in ("new-embedded-item", "new-payload-fields", "malformed-optional-metadata"):
        changed = terminal
        if variant == "new-embedded-item":
            changed["params"]["turn"]["items"].append(item)
        elif variant == "new-payload-fields":
            changed["params"]["futureNoticeField"] = extension
            changed["params"]["turn"]["items"][0]["futureItemField"] = extension
        else:
            changed["params"]["turn"]["itemsView"] = extension
            changed["params"]["turn"]["completedAt"] = extension
    elif variant in ("new-history-item", "new-history-fields"):
        changed = page
        if variant == "new-history-item":
            page["result"]["data"].insert(0, {"turnId": TURN_ID, "item": item})
        else:
            page["result"]["futurePageField"] = extension
            entry = page["result"]["data"][0]
            entry["futureEntryField"] = extension
            entry["item"]["futureItemField"] = extension
    else:
        changed = deepcopy(terminal)
        changed["params"]["turn"].update(status=future_stop, futureTerminalDetails=extension)
        resume_terminal = [finishing.pop()]
        finishing.extend([{"send": changed}, gate("known-terminal")])
    changed.update(envelope)

    review.plan(
        *opening, *before, *start, *during, *finishing, *resume_terminal,
        respond_to("thread/items/list", {"threadId": THREAD_ID, "turnId": TURN_ID}, page),
        gate("future-fixture-ready"), thread=False, opening=initialize,
    )
    review.open()
    if variant == "thread-status-type":
        with pytest.raises(CodexError) as caught:
            review.start()
        assert caught.value.code == "native_protocol_unsupported"
        assert caught.value.write_status == "not_written"
        assert not review.frames("turn/start")
        assert review.emitted("thread_bound")[0]["thread_status"] == future_state
        review.release("after-unknown-thread-status")
        review.wait_frame(before[-1]["send"])
    assert review.start() == TURN_ID
    if variant == "new-stop-status":
        review.wait_gate("known-terminal")
        review.wait_event("diagnostic", lambda event: event["method"] == method)
        assert not review.emitted("terminal") and not review.emitted("answer")
        review.release("known-terminal")
    assert review.wait_event("answer", lambda event: event["final"])["text"] == FINAL_TEXT
    review.wait_gate("future-fixture-ready")
    terminal_event, = review.emitted("terminal")
    assert terminal_event["native_turn_id"] == TURN_ID and terminal_event["stop_reason"] == "completed"
    if variant == "malformed-optional-metadata":
        assert terminal_event["completed_at"] is None
    if method == "thread/started":
        assert review.emitted("thread_started")
    if variant == "settings-nested-extension":
        assert review.emitted("configuration")

    original, = [record for record in review.records if record["direction"] == "in" and record["method"] == method
                 and record["frame"].get("futureEnvelope") == envelope["futureEnvelope"]]
    assert {k: original["frame"][k] for k in envelope} == envelope
    reference = {"seq": review.records.index(original) + 1}
    diagnostic, = [event for event in review.emitted("diagnostic") if event["native_record_ref"] == reference]
    assert diagnostic["code"] == "native_payload_unrecognized"
    if variant == "early-active-flag":
        assert original["thread_id"] is None and diagnostic["thread_id"] == THREAD_ID
        assert review.events.index(review.emitted("thread_bound")[0]) < review.events.index(diagnostic)
    if variant == "early-new-completed-item":
        assert original["operation_id"] is original["turn_id"] is original["native_turn_id"] is None
        assert (diagnostic["operation_id"], diagnostic["turn_id"], diagnostic["native_turn_id"]) == (
            action().operation_id, action().turn_id, TURN_ID,
        )
        assert review.events.index(review.emitted("turn_bound")[0]) < review.events.index(diagnostic)
    assert not any(event["code"] == "native_protocol_unsupported" for event in review.emitted("diagnostic"))
    retained = json.dumps((review.records, review.events))
    assert marker not in retained
    assert future_type not in json.dumps(original)
    assert "payloadOmitted" in json.dumps(original)
    if variant == "new-stop-status":
        assert original["frame"]["params"]["turn"]["status"] == future_stop
    if variant == "thread-status-type":
        assert original["frame"]["result"]["thread"]["status"]["type"] == future_state
    assert len(review.frames("turn/start")) == 1
    receipt, = review.emitted("write_receipt")
    assert receipt["write_status"] == "written"


def test_v7_history_future_state_does_not_claim_terminal_or_block_recovery(review, short_codex_start_receipt):
    marker = "OFFLINE_V7_PRIVATE_HISTORY"
    status = "suspendedByFutureCodex"
    native = terminal_turn(status=status)
    native["newHistoryField"] = {"content": marker}
    history = history_steps(review.lab.workspace, turns=[[native]],
                            items={TURN_ID: [[user_item(CLIENT_ID), plain_final_item()]]})
    review.plan(*history, turn_steps()[0], gate("after-future-history"), *completed_steps())
    review.open()
    short_codex_start_receipt(review.driver)
    assert review.start() == TURN_ID
    assert not review.emitted("terminal") and not review.emitted("answer")
    unknown = review.wait_event("diagnostic", lambda event: event["method"] == "thread/turns/list")
    [summary] = diagnostic_summary(unknown)
    assert (summary["code"], summary["severity"]) == ("native_payload_unrecognized", "error")
    assert (summary["write_status_scope"], summary["write_status"]) == ("native_rpc", "written")
    original = review.records[unknown["native_record_ref"]["seq"] - 1]["frame"]
    assert original["result"]["data"][0]["status"] == status
    assert marker not in json.dumps((review.records, review.events))
    review.release("after-future-history")
    assert review.wait_event("answer", lambda event: event["final"])["text"] == FINAL_TEXT
    assert review.emitted("terminal")[0]["stop_reason"] == "completed"
    assert len(review.frames("turn/start")) == 1
    assert review.emitted("write_receipt")[0]["write_status"] == "written"


@pytest.mark.parametrize("method", ("thread/turns/list", "thread/items/list"))
def test_v7_overlapping_pages_compare_only_evidence_needed_by_the_driver(review, short_codex_start_receipt, method):
    marker = "OFFLINE_V7_PRIVATE_OVERLAP"
    turn = terminal_turn()
    answer = plain_final_item()
    changed = {"futureMetadata": {"content": marker}}
    turns = [[turn], [turn | changed]] if method == "thread/turns/list" else [[turn]]
    items = [[user_item(CLIENT_ID), answer], [answer | changed]] if method == "thread/items/list" else [
        [user_item(CLIENT_ID), answer],
    ]
    review.plan(*history_steps(review.lab.workspace, turns=turns, items={TURN_ID: items}), turn_steps()[0])
    review.open()
    short_codex_start_receipt(review.driver)
    assert review.start() == TURN_ID
    assert review.wait_event("answer", lambda event: event["final"])["text"] == FINAL_TEXT
    assert review.emitted("terminal")[0]["stop_reason"] == "completed"
    diagnostic, = [event for event in review.emitted("diagnostic") if event["method"] == method]
    assert diagnostic["code"] == "native_payload_unrecognized"
    assert marker not in json.dumps((review.records, review.events))
    assert len(review.frames(method)) == 2
    assert len(review.frames("turn/start")) == 1


def test_v7_history_answer_does_not_require_an_unrelated_user_client_id(review):
    marker = "OFFLINE_V7_PRIVATE_CLIENT_ID"
    malformed = user_item(CLIENT_ID)
    malformed["clientId"] = {"future": marker}
    review.plan(*turn_steps(), *history_steps(
        review.lab.workspace, items={TURN_ID: [[malformed, plain_final_item()]]},
    ), *completed_steps())
    review.open()
    assert review.start() == TURN_ID
    assert review.wait_event("answer", lambda event: event["final"])["text"] == FINAL_TEXT
    assert review.emitted("terminal")[0]["stop_reason"] == "completed"
    diagnostic, = review.emitted("diagnostic")
    assert diagnostic["code"] == "native_payload_unrecognized"
    assert marker not in json.dumps((review.records, review.events))


def test_v7_history_association_requires_typed_client_ids(review, short_codex_start_receipt):
    malformed = user_item(None, item_id="offline-malformed-client-id")
    malformed["clientId"] = {"future": "OFFLINE_V7_PRIVATE_CLIENT_ID"}
    review.plan(*history_steps(
        review.lab.workspace, turns=[[terminal_turn()]],
        items={TURN_ID: [[user_item(CLIENT_ID), malformed, plain_final_item()]]},
    ), turn_steps()[0])
    review.open()
    short_codex_start_receipt(review.driver)
    assert review.start() is None
    assert not review.emitted("turn_bound") and not review.emitted("terminal")
    unknown, = [event for event in review.emitted("diagnostic") if event.get("native_prompt_send_unknown")]
    assert unknown["code"] == "native_history_invalid" and unknown["write_status"] == "written"
    assert len(review.frames("turn/start")) == 1


def test_v7_unknown_thread_status_does_not_become_idle_from_turn_terminal(review):
    finishing = completed_steps()
    unknown = finishing[-2]["send"]
    idle = deepcopy(unknown)
    unknown["params"]["status"] = {"type": "pendingNativeWork", "details": {"private": "OFFLINE_V7_THREAD_STATE"}}
    review.plan(
        *turn_steps(), *history_steps(review.lab.workspace, items={TURN_ID: [[plain_final_item()]]}),
        *finishing, gate("known-idle"), {"send": idle}, *turn_steps(turn_id=AFTER_TURN, label="next-turn"),
    )
    review.open()
    assert review.start() == TURN_ID
    assert review.wait_event("answer", lambda event: event["final"])["text"] == FINAL_TEXT
    with pytest.raises(CodexError) as caught:
        review.start(operation=2, client="next-client-message")
    assert caught.value.code == "native_protocol_unsupported"
    assert caught.value.write_status == "not_written"
    assert len(review.frames("turn/start")) == 1
    diagnostic, = review.emitted("diagnostic")
    archived = review.records[diagnostic["native_record_ref"]["seq"] - 1]["frame"]
    assert diagnostic["code"] == "native_payload_unrecognized"
    assert archived["params"]["status"] == {"type": "pendingNativeWork", "payloadOmitted": True}
    review.release("known-idle")
    review.wait_frame(idle)
    assert review.start(operation=2, client="next-client-message") == AFTER_TURN


@pytest.mark.parametrize("prior_state", ("idle", "active"))
def test_v8_malformed_same_thread_status_revokes_the_write_window(review, prior_state):
    had_turn = prior_state == "active"
    malformed = {"method": "thread/status/changed", "params": {
        "threadId": THREAD_ID, "status": {"type": {"private": "OFFLINE_V8_STATUS"}},
    }}
    idle = frame("thread-idle")
    finished_turn = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    operation = 2 if had_turn else 1
    review.plan(
        *history_steps(review.lab.workspace, turns=[[]], items={TURN_ID: [[plain_final_item()]]}),
        *(turn_steps() if had_turn else []),
        gate("before-bad-status"), {"send": malformed},
        *([{"send": finished_turn}] if had_turn else []),
        gate("new-idle"), {"send": idle}, *turn_steps(turn_id=AFTER_TURN, label="after-idle"),
    )
    review.open()
    if had_turn:
        assert review.start() == TURN_ID
        review.wait_event("native_start")
        with pytest.raises(CodexError) as busy:
            review.start(operation=operation, client="next-input")
        assert busy.value.code == "native_turn_unsettled"
        assert busy.value.write_status == "not_written"
    review.wait_gate("before-bad-status")
    review.release("before-bad-status")
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == "thread/status/changed")
    assert diagnostic["code"] == "native_protocol_unsupported"
    assert "OFFLINE_V8_STATUS" not in json.dumps((review.records, review.events))
    if had_turn:
        assert review.wait_event("terminal")["native_turn_id"] == TURN_ID
    with pytest.raises(CodexError) as blocked:
        review.start(operation=operation, client="next-input")
    assert blocked.value.code == "native_protocol_unsupported"
    assert blocked.value.write_status == "not_written"
    assert "thread status" in str(blocked.value) and "idle" in str(blocked.value)
    assert len(review.frames("turn/start")) == int(had_turn)
    review.release("new-idle")
    review.wait_frame(idle)
    assert review.start(operation=operation, client="next-input") == AFTER_TURN


def test_v8_foreign_malformed_status_does_not_revoke_verified_idle(review):
    malformed = {"method": "thread/status/changed", "params": {
        "threadId": "offline-other-thread", "status": {"type": {"unknown": True}},
    }}
    review.plan(gate("foreign-status"), {"send": malformed}, *turn_steps())
    review.open()
    review.release("foreign-status")
    review.wait_frame(malformed)
    assert review.start() == TURN_ID
    assert not review.emitted("diagnostic")


def test_v8_first_byte_guard_rechecks_invalidated_status_after_preparation(review, monkeypatch):
    malformed = {"method": "thread/status/changed", "params": {
        "threadId": THREAD_ID, "status": {"type": {"unknown": True}},
    }}
    review.plan(gate("between-write-checks"), {"send": malformed}, *turn_steps())
    review.open()

    def prepare(*_):
        review.release("between-write-checks")
        review.wait_frame(malformed)

    monkeypatch.setattr(review.driver, "_prepare_prompt", prepare)
    with pytest.raises(CodexError) as blocked:
        review.start()
    assert blocked.value.code == "native_protocol_unsupported" and blocked.value.write_status == "not_written"
    assert not review.frames("turn/start")
    receipt, = review.emitted("write_receipt")
    assert receipt["write_status"] == "not_written" and receipt["code"] == "native_protocol_unsupported"


def test_v8_read_only_history_does_not_require_thread_status(review):
    history = history_steps(
        review.lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[plain_final_item()]]}, other_process=True,
    )
    reply = history[0]["respond_to"]["send"]
    reply["result"]["thread"].pop("status")
    review.plan(*history, thread=False)
    review.open(thread_id=THREAD_ID)
    observed = review.wait_event("thread_observed")
    assert observed["thread_status"] == "notLoaded"
    original = review.records[observed["native_record_ref"]["seq"] - 1]["frame"]
    assert "status" not in original["result"]["thread"]
    assert not review.driver.writable
    assert review.driver.recover_turn(action(), CLIENT_ID, native_turn_id=TURN_ID) == TURN_ID
    assert review.wait_event("answer", lambda event: event["final"])["text"] == FINAL_TEXT
    assert not review.frames("turn/start")


@pytest.mark.parametrize(("proof", "source", "reason"), [
    ("read", "thread/items/read", None),
    ("missing", "thread/items/list", "native_answer_output_deferred"),
    ("still-deferred", "thread/items/list", "native_answer_output_deferred"),
    ("unavailable", "thread/items/list", "native_answer_output_deferred"),
    ("wrong-turn", "thread/items/list", "native_answer_output_deferred"),
    ("wrong-item", "thread/items/list", "native_answer_output_deferred"),
    ("unexpected-user", "thread/items/list", "native_answer_output_deferred"),
    ("malformed-response", "thread/items/list", "native_answer_output_deferred"),
    ("conflicting-text", "thread/items/read", "native_answer_source_conflict"),
    ("live", "item/completed", None),
    ("foreign-live", "thread/items/list", "native_answer_output_deferred"),
])
def test_v8_deferred_answer_requires_complete_same_item_evidence(review, proof, source, reason):
    full = plain_final_item()
    prefix = full["text"][:len(full["text"]) // 2]
    selected = {"turnId": TURN_ID, "outputDeferred": True, "item": full | {"text": prefix}}
    confirmed = {"turnId": TURN_ID, "outputDeferred": False, "item": full}
    data = [confirmed]
    if proof in ("missing", "live", "foreign-live"):
        data = []
    elif proof == "still-deferred":
        data = [selected]
    elif proof == "wrong-turn":
        data = [confirmed | {"turnId": OTHER_TURN}]
    elif proof == "wrong-item":
        data = [confirmed | {"item": full | {"id": "other-item"}}]
    elif proof == "conflicting-text":
        data = [confirmed | {"item": full | {"text": "incompatible offline text"}}]
    elif proof == "unexpected-user":
        data = [confirmed | {"item": user_item("other", text="OFFLINE_V8_DEFERRED_READ", item_id=full["id"])}]
    reply = {"result": {"data": data, "newOpaqueField": {"private": "OFFLINE_V8_DEFERRED_READ"}}}
    if proof == "unavailable":
        reply = {"error": {"code": -32601, "message": "offline method unavailable",
                           "data": {"private": "OFFLINE_V8_DEFERRED_READ"}}}
    elif proof == "malformed-response":
        reply = {"result": [{"private": "OFFLINE_V8_DEFERRED_READ"}]}
    payload = {"threadId": THREAD_ID, "turnId": TURN_ID}
    read_payload = payload | {"itemIds": [full["id"]]}
    live = []
    if proof in ("live", "foreign-live"):
        full_notification = agent_message_steps(item_id=full["id"],
                                                thread_id=THREAD_ID if proof == "live" else "offline-other-thread")
        live = full_notification[1:]  # The completed item and its actual text, with the matching deltas.
    terminal = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    review.plan(
        *history_steps(review.lab.workspace, items={TURN_ID: [[selected]]}),
        respond_to("thread/items/read", read_payload, reply), *turn_steps(), *live, {"send": terminal},
    )
    review.open()
    assert review.start() == TURN_ID
    stop = review.wait_event("terminal")
    assert stop["prompt_terminal"] and not stop["final"]
    answer = review.wait_event("answer")
    assert answer["method"] == source and answer["native_turn_id"] == TURN_ID
    original = review.records[answer["native_record_ref"]["seq"] - 1]
    assert original["method"] == source
    if reason is None:
        assert answer["final"] and answer["text"] == FINAL_TEXT and answer["text"] != prefix
    else:
        assert not answer["final"] and answer["reason"] == reason and "text" not in answer
        if source == "thread/items/list":
            assert original["frame"]["result"]["data"][0]["outputDeferred"] is True
    expected_reads = [] if proof == "live" else [read_payload]
    assert [call["params"] for call in review.frames("thread/items/read")] == expected_reads
    if proof == "malformed-response":
        record, = [r for r in review.records if r["direction"] == "in" and r["method"] == "thread/items/read"]
        assert record["frame"]["result"] == {"payloadOmitted": True}
    assert len(review.frames("turn/start")) == 1
    assert "OFFLINE_V8_DEFERRED_READ" not in json.dumps((review.records, review.events))


def test_v8_complete_overlap_can_supply_the_deferred_item_without_a_new_read(review):
    full = plain_final_item()
    prefix = {"turnId": TURN_ID, "outputDeferred": True, "item": full | {"text": full["text"][:5]}}
    complete = {"turnId": TURN_ID, "outputDeferred": False, "item": full}
    terminal = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    review.plan(
        *history_steps(review.lab.workspace, items={TURN_ID: [[prefix], [complete]]}),
        *turn_steps(), {"send": terminal},
    )
    review.open()
    assert review.start() == TURN_ID
    answer = review.wait_event("answer")
    assert answer["final"] and answer["text"] == FINAL_TEXT
    assert not review.frames("thread/items/read")
    original = review.records[answer["native_record_ref"]["seq"] - 1]["frame"]
    assert original["result"]["data"][0]["outputDeferred"] is False


@pytest.mark.parametrize("read_available", (False, True), ids=("no-persisted-output", "persisted-output"))
def test_v8_new_observer_requires_persisted_full_output_even_with_live_replay(review, read_available):
    full = plain_final_item()
    prefix = {"turnId": TURN_ID, "outputDeferred": True, "item": full | {"text": full["text"][:5]}}
    complete = {"turnId": TURN_ID, "item": full}
    replayed = agent_message_steps(item_id=full["id"])[-1]["send"]
    history = history_steps(
        review.lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[prefix]]}, other_process=True,
    )
    review.plan(
        *history, respond_to("thread/items/read", {
            "threadId": THREAD_ID, "turnId": TURN_ID, "itemIds": [full["id"]],
        }, {"result": {"data": [complete] if read_available else []}}),
        gate("observer-replay"), {"send": replayed}, thread=False,
    )
    review.open(thread_id=THREAD_ID)
    review.release("observer-replay")
    review.wait_frame(replayed)
    assert review.driver.recover_turn(action(), CLIENT_ID, native_turn_id=TURN_ID) == TURN_ID
    answer = review.wait_event("answer")
    if read_available:
        assert answer["method"] == "thread/items/read" and answer["final"] and answer["text"] == FINAL_TEXT
    else:
        assert not answer["final"] and answer["reason"] == "native_answer_output_deferred" and "text" not in answer
    assert len(review.frames("thread/items/read")) == 1
    assert not review.frames("turn/start")


def test_v8_late_original_completed_item_can_finish_after_deferred_read_times_out(review, monkeypatch):
    full = plain_final_item()
    prefix = {"turnId": TURN_ID, "outputDeferred": True, "item": full | {"text": full["text"][:5]}}
    completed_item = agent_message_steps(item_id=full["id"])[-1]
    terminal = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    review.plan(
        *history_steps(review.lab.workspace, items={TURN_ID: [[prefix]]}),
        *turn_steps(), {"send": terminal},
        {"recv": {"method": "thread/items/read", "params": {
            "threadId": THREAD_ID, "turnId": TURN_ID, "itemIds": [full["id"]],
        }}},
        gate("deferred-read-timeout"), completed_item,
    )
    review.open()
    review.expire_first_item_request(monkeypatch, "thread/items/read")
    assert review.start() == TURN_ID
    assert not review.wait_event("terminal")["final"]
    answer = review.wait_event("answer")
    assert not answer["final"] and answer["reason"] == "native_rpc_timeout"
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == "thread/items/read")
    assert diagnostic["code"] == "native_rpc_timeout"
    review.release("deferred-read-timeout")
    review.wait_frame(completed_item["send"])
    final = review.wait_event("answer", lambda event: event["final"])
    assert final["method"] == "item/completed" and final["text"] == FINAL_TEXT
    assert len(review.frames("thread/items/list")) == 1
    assert len(review.frames("thread/items/read")) == 1
    assert len(review.frames("turn/start")) == 1


@pytest.fixture
def deferred_item():
    full = plain_final_item()
    complete = {"turnId": TURN_ID, "item": full}
    prefix = complete | {"outputDeferred": True, "item": full | {"text": full["text"][:5]}}
    request = {"method": "thread/items/read", "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "itemIds": [full["id"]],
    }}
    return prefix, complete, request


@pytest.mark.parametrize(("fault", "reason", "message_prefix"), [
    ("timeout", "native_rpc_timeout", ""),
    ("rpc-error", "native_rpc_error", ""),
    ("rpc-error", "native_rpc_error", "Paginated "),
    ("rpc-error", "native_rpc_error", "historyMode "),
    ("rpc-error", "native_rpc_error", "experimentalApi "),
], ids=("timeout", "rpc-error", "paginated", "history-mode", "experimental-api"))
def test_v9_deferred_read_retries_on_the_attached_writer(
    review, deferred_item, monkeypatch, fault, reason, message_prefix,
):
    prefix, complete, request = deferred_item
    error = {"code": -32603, "message": f"{message_prefix}temporarily busy, retry later",
             "data": {"opaque": "OFFLINE_V9_RETRY"}}
    if fault == "rpc-error":
        first_reply = [{"send": {"error": error}, "reply_to": "first-read"}]
        late_reply = []
    else:
        first_reply = []
        late_reply = [{"send": {"result": {"data": []}}, "reply_to": "first-read"}]
    terminal = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    review.plan(
        *history_steps(review.lab.workspace, items={TURN_ID: [[prefix]]}),
        *turn_steps(), {"send": terminal},
        {"recv": request, "capture_id": "first-read"}, *first_reply,
        {"recv": request, "capture_id": "retry-read"}, *late_reply,
        {"send": {"result": {"data": [complete]}}, "reply_to": "retry-read"},
    )
    review.open()
    if fault == "timeout":
        review.expire_first_item_request(monkeypatch, request["method"])
    assert review.start() == TURN_ID
    ended = review.wait_event("terminal")
    assert ended["prompt_terminal"] and not ended["final"]
    unfinished = review.wait_event("answer", lambda event: not event["final"])
    assert unfinished["reason"] == reason and "text" not in unfinished
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == request["method"])
    assert diagnostic["code"] == reason
    assert len(review.frames(request["method"])) == 1

    answer = review.wait_event("answer", lambda event: event["final"])
    assert (answer["turn_id"], answer["native_turn_id"], answer["method"], answer["text"]) == (
        ended["turn_id"], TURN_ID, request["method"], FINAL_TEXT,
    )
    attempts = [event for event in review.lab.peers.events("codex")
                if event["event"] == "recv" and event["message"].get("method") == request["method"]]
    first, retry = [event["message"] for event in attempts]
    assert first["id"] != retry["id"] and first["params"] == retry["params"] == request["params"]
    assert attempts[1]["monotonic_ns"] - attempts[0]["monotonic_ns"] >= 50_000_000
    original = review.records[answer["native_record_ref"]["seq"] - 1]
    assert (original["direction"], original["method"], original["frame"]["id"]) == ("in", request["method"], retry["id"])
    assert original["frame"]["result"]["data"][0]["item"]["text"] == FINAL_TEXT
    assert "OFFLINE_V9_RETRY" not in json.dumps((review.records, review.events))
    assert len(review.frames("thread/items/list")) == len(review.frames("turn/start")) == 1
    receipt, = review.emitted("write_receipt")
    assert receipt["write_status"] == "written"
    assert review.emitted("terminal") == [ended]


@pytest.mark.parametrize(("proof", "diagnostic_code"), [
    ("empty", "native_answer_output_deferred"),
    ("still-deferred", "native_answer_output_deferred"),
    ("not-agent", "native_history_invalid"),
    ("invalid-request", "native_rpc_error"),
])
def test_v9_answered_deferred_read_does_not_retry_without_new_evidence(review, deferred_item, proof, diagnostic_code):
    prefix, complete, request = deferred_item
    if proof == "invalid-request":
        reply = {"error": {"code": -32602, "message": "offline invalid params"}}
    else:
        non_agent = complete | {"item": user_item("other", item_id=complete["item"]["id"])}
        reply = {"result": {"data": {"empty": [], "still-deferred": [prefix], "not-agent": [non_agent]}[proof]}}
    terminal = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    review.plan(
        *history_steps(review.lab.workspace, items={TURN_ID: [[prefix]]}),
        respond_to(request["method"], request["params"], reply), *turn_steps(), {"send": terminal},
    )
    review.open()
    assert review.start() == TURN_ID
    answer = review.wait_event("answer")
    assert answer["reason"] == "native_answer_output_deferred" and not answer["final"] and "text" not in answer
    original = review.records[answer["native_record_ref"]["seq"] - 1]
    assert original["method"] == "thread/items/list"
    diagnostic = review.wait_event("diagnostic", lambda event: event.get("code") == diagnostic_code)
    diagnostic_frame = review.records[diagnostic["native_record_ref"]["seq"] - 1]
    assert diagnostic_frame["direction"] == "in" and diagnostic_frame["method"] == request["method"]
    deadline = monotonic() + 0.3
    while monotonic() < deadline:
        review.driver.poll(0.02)
    assert review.emitted("answer") == [answer]
    assert len(review.frames(request["method"])) == len(review.frames("turn/start")) == 1


@pytest.mark.parametrize("disconnect", ("in-flight", "after-timeout", "during-write"))
def test_v9_disconnected_deferred_read_can_be_recovered_by_a_new_observer(
    review, deferred_item, disconnect, monkeypatch,
):
    prefix, complete, request = deferred_item
    terminal = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    pending = [] if disconnect == "during-write" else [{"recv": request}]
    exit_gate = [] if disconnect == "in-flight" else [gate("exit-writer")]
    review.plan(
        *history_steps(review.lab.workspace, items={TURN_ID: [[prefix]]}),
        *turn_steps(), {"send": terminal}, *pending, *exit_gate, {"exit": 0},
    )
    review.open()
    assert review.start() == TURN_ID
    server = review.driver._server
    if disconnect == "during-write":
        write = server.write

        def write_after_exit(frame, **kwargs):
            if frame.get("method") == request["method"]:
                review.release("exit-writer")
                assert server.transport._process.wait(timeout=EVENT_TIMEOUT) == 0
            return write(frame, **kwargs)

        monkeypatch.setattr(server, "write", write_after_exit)
    elif disconnect == "after-timeout":
        review.expire_first_item_request(monkeypatch, request["method"])
        timed_out = review.wait_event("answer")
        assert timed_out["reason"] == "native_rpc_timeout" and not timed_out["final"]
        review.release("exit-writer")
        with server._condition:
            assert server._condition.wait_for(lambda: any(packet.eof for packet in server._queue), timeout=EVENT_TIMEOUT)

    assert review.wait_event("observation_ended")["reason"] == "native_connection_lost"
    if disconnect != "after-timeout":
        unfinished = review.wait_event("answer")
        assert unfinished["reason"] == "native_connection_lost" and not unfinished["final"]
    assert review.driver.shutdown()["resources_released"]

    review.lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(review.lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[prefix]]}, other_process=True),
        respond_to(request["method"], request["params"], {"result": {"data": [complete]}, "emittedAtMs": 1700}),
    ], connection=2)
    observer = ReviewSession(review.lab, connection=2)
    try:
        observer.open(thread_id=THREAD_ID)
        assert observer.driver.recover_turn(action(), CLIENT_ID, native_turn_id=TURN_ID) == TURN_ID
        answer = observer.wait_event("answer", lambda event: event["final"])
        assert (answer["connection_id"], answer["owner_epoch"], answer["operation_id"], answer["native_turn_id"],
                answer["method"], answer["text"]) == ("review-2", 2, "op-1", TURN_ID, request["method"], FINAL_TEXT)
        read, = observer.frames(request["method"])
        original = observer.records[answer["native_record_ref"]["seq"] - 1]
        assert (original["direction"], original["method"], original["native_turn_id"], original["frame"]["id"]) == (
            "in", request["method"], TURN_ID, read["id"],
        )
        assert original["frame"]["emittedAtMs"] == 1700 and original["frame"]["result"]["data"][0]["item"] == complete["item"]
        assert not observer.frames("turn/start") and not observer.frames("thread/resume")
        assert len(review.frames("turn/start")) == 1
        assert len(review.frames(request["method"])) == (disconnect != "during-write")
    finally:
        assert observer.driver.shutdown()["resources_released"]


@pytest.fixture(params=("", "Paginated "), ids=("plain", "paginated"))
def read_busy(request):
    return {"error": {"code": -32603, "message": f"{request.param}temporarily busy, retry later"}}


def test_v10_item_page_retries_from_first_page_after_rpc_error(review, read_busy):
    method = "thread/items/list"
    base = {"threadId": THREAD_ID, "turnId": TURN_ID}
    next_page = {"method": method, "params": {**base, "cursor": "next-items"}}
    user = {"turnId": TURN_ID, "item": user_item(CLIENT_ID)}
    final = {"turnId": TURN_ID, "item": plain_final_item()}
    terminal = {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}
    review.plan(
        respond_to(method, base, {"result": {"data": [user], "nextCursor": "next-items"}},
                   params_absent=("cursor",)),
        *turn_steps(), {"send": terminal},
        {"recv": next_page, "capture_id": "page-error"}, {"send": read_busy, "reply_to": "page-error"},
        {"recv": next_page, "capture_id": "page-retry"},
        {"send": {"result": {"data": [final], "nextCursor": None}}, "reply_to": "page-retry"},
    )
    review.open()
    assert review.start() == TURN_ID
    unverified = review.wait_event("answer")
    assert not unverified["final"] and unverified["reason"] == "native_rpc_error"
    error_record = review.records[unverified["native_record_ref"]["seq"] - 1]
    assert error_record["method"] == method and error_record["frame"]["error"] == read_busy["error"]
    answer = review.wait_event("answer", lambda event: event["final"])
    assert (answer["method"], answer["native_turn_id"], answer["text"]) == (method, TURN_ID, FINAL_TEXT)
    reads = review.frames(method)
    assert [read["params"].get("cursor") for read in reads] == [None, "next-items", None, "next-items"]
    assert len({read["id"] for read in reads}) == 4
    assert len(review.frames("turn/start")) == 1


def test_v10_turn_directory_reports_retryable_rpc_error_before_recovery(review, read_busy):
    method = "thread/turns/list"
    base = {"threadId": THREAD_ID, "itemsView": "notLoaded"}
    next_page = {"method": method, "params": {**base, "cursor": "next-turns"}}
    review.plan(
        *history_steps(review.lab.workspace, items={TURN_ID: [[plain_final_item()]]}, other_process=True),
        respond_to(method, base, {"result": {"data": [terminal_turn(OTHER_TURN)], "nextCursor": "next-turns"}},
                   params_absent=("cursor",)),
        {"recv": next_page, "capture_id": "directory-error"}, {"send": read_busy, "reply_to": "directory-error"},
        {"recv": next_page, "capture_id": "directory-retry"},
        {"send": {"result": {"data": [terminal_turn()], "nextCursor": None}}, "reply_to": "directory-retry"},
        thread=False,
    )
    review.open(thread_id=THREAD_ID)
    assert review.driver.recover_turn(action(), CLIENT_ID, native_turn_id=TURN_ID) is None
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == method)
    assert diagnostic["code"] == "native_rpc_error" and diagnostic["raw_error"] == read_busy["error"]
    original = review.records[diagnostic["native_record_ref"]["seq"] - 1]
    assert original["method"] == method and original["frame"]["error"] == read_busy["error"]
    assert not review.emitted("turn_bound") and not review.emitted("terminal")

    assert review.driver.recover_turn(action(), CLIENT_ID, native_turn_id=TURN_ID) == TURN_ID
    answer = review.wait_event("answer", lambda event: event["final"])
    assert (answer["operation_id"], answer["native_turn_id"], answer["text"]) == ("op-1", TURN_ID, FINAL_TEXT)
    assert [read["params"].get("cursor") for read in review.frames(method)] == [None, "next-turns", None, "next-turns"]
    assert not review.frames("turn/start")


@pytest.mark.parametrize(("method", "early"), [
    ("thread/start", False), ("thread/started", False), ("thread/started", True),
    ("thread/resume", False), ("thread/read", False),
])
@pytest.mark.parametrize("critical", (False, True), ids=("extension", "critical"))
def test_thread_schema_diagnostics_distinguish_extensions_from_critical_evidence(review, method, early, critical):
    if method == "thread/read":
        [step] = history_steps(review.lab.workspace)
        steps = [step]
        payload = step["respond_to"]["send"]["result"]
    elif method == "thread/resume":
        steps = resume_steps(review.lab.workspace)
        payload = steps[1]["send"]["result"]
    else:
        steps = thread_steps(review.lab.workspace)
        payload = steps[2]["send"]["params"] if method == "thread/started" else steps[1]["send"]["result"]
        if early:
            steps[1:] = reversed(steps[1:])
    payload["thread"]["futureOptionalField"] = {"fixture": True}
    if critical:
        del payload["thread"]["id"]
    review.plan(*steps, thread=False)
    if critical and method != "thread/started":
        with pytest.raises(CodexError, match="Malformed Codex response"):
            review.open(thread_id=THREAD_ID if method != "thread/start" else None, resume=method == "thread/resume")
    else:
        review.open(thread_id=THREAD_ID if method in {"thread/read", "thread/resume"} else None,
                    resume=method == "thread/resume")
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == method)
    [summary] = diagnostic_summary(diagnostic)
    assert summary["severity"] == ("error" if critical else "info")
    assert diagnostic["code"] == ("native_protocol_unsupported" if critical else "native_payload_unrecognized")
    if method == "thread/started":
        assert "write_status" not in diagnostic
    else:
        assert (diagnostic["write_status_scope"], diagnostic["write_status"]) == ("native_rpc", "written")


@pytest.mark.parametrize(("method", "field"), [
    ("thread/start", "approvalPolicy"), ("thread/started", "status"),
    ("thread/resume", "historyMode"), ("thread/read", "reasoningEffort"),
])
def test_thread_schema_diagnostics_keep_invalid_required_evidence_visible(review, method, field):
    if method == "thread/resume":
        steps = resume_steps(review.lab.workspace)
        payload = steps[1]["send"]["result"]
        payload["thread"][field] = "legacy"
    elif method == "thread/read":
        steps = history_steps(review.lab.workspace)
        payload = steps[0]["respond_to"]["send"]["result"]
        payload["thread"][field] = []
    elif method == "thread/start":
        review.driver._selected_permissions = {"approval_policy": "never"}
        steps = thread_steps(review.lab.workspace, params={field: "never"}, omit_settings=(field,))
        payload = steps[1]["send"]["result"]
    else:
        steps = thread_steps(review.lab.workspace)
        payload = steps[2]["send"]["params"]
        payload["thread"][field] = {"type": []}
        steps[1:] = reversed(steps[1:])
    payload["thread"]["futureOptionalField"] = True
    review.plan(*steps, thread=False)
    if method in {"thread/start", "thread/resume"}:
        expected = "permission_not_applied" if method == "thread/start" else "native_protocol_unsupported"
        with pytest.raises(CodexError) as caught:
            review.open(thread_id=THREAD_ID if method == "thread/resume" else None, resume=method == "thread/resume")
        assert caught.value.code == expected
        assert not review.frames("turn/start")
    else:
        review.open(thread_id=THREAD_ID if method == "thread/read" else None)
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == method)
    [summary] = diagnostic_summary(diagnostic)
    assert summary["severity"] == "error" and summary["affects_execution"] is True
    assert diagnostic["code"] == "native_payload_unrecognized"


def test_v10_thread_read_returns_original_rpc_failure(review, read_busy):
    method = "thread/read"
    review.plan(
        {"recv": {"method": method, "params": {"threadId": THREAD_ID, "includeTurns": False}}, "capture_id": "observe"},
        {"send": read_busy, "reply_to": "observe"}, thread=False,
    )
    with pytest.raises(CodexError) as caught:
        review.open(thread_id=THREAD_ID)
    assert caught.value.code == "native_rpc_error" and caught.value.raw_error == read_busy["error"]
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == method)
    original = review.records[diagnostic["native_record_ref"]["seq"] - 1]
    assert original["method"] == method and original["frame"]["error"] == read_busy["error"]
    assert not review.emitted("thread_observed")
    assert not review.frames("thread/resume") and not review.frames("turn/start")


@pytest.mark.parametrize("case", ("recorded-rejection", "temporary-code", "other-request-error"))
def test_v10_thread_start_requires_capability_rejection_evidence(review, case):
    error = frame("experimental-required")["error"]
    expected = "native_protocol_unsupported"
    if case == "temporary-code":
        error["code"] = -32603
        expected = "native_rpc_error"
    elif case == "other-request-error":
        error["message"] = "historyMode lookup temporarily busy, retry later"
        expected = "native_rpc_error"
    request = thread_steps(review.lab.workspace)[0]
    review.plan(request, {"send": {"error": error}, "reply_to": request["capture_id"]}, thread=False)
    with pytest.raises(CodexError) as caught:
        review.open()
    assert caught.value.code == expected and caught.value.raw_error == error
    diagnostic = review.wait_event("diagnostic", lambda event: event["method"] == "thread/start")
    assert diagnostic["code"] == expected
    original = review.records[diagnostic["native_record_ref"]["seq"] - 1]
    assert original["method"] == "thread/start" and original["frame"]["error"] == error
    assert not review.emitted("thread_bound") and not review.frames("turn/start")
