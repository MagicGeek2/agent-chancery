"""Stage 6 offline probe through the driver, controller and durable readers.

Run every combination with CHANCERY_EVIDENCE_MATRIX=1 python -m pytest
tests/unit/test_codex_evidence_matrix.py.
"""

import json
import os
from collections import deque
from contextlib import nullcontext
from copy import deepcopy
from dataclasses import dataclass
from functools import cache
from hashlib import sha256
from itertools import product
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from chancery.common import dumps, fingerprint
from chancery.native.codex.connection import Packet
from chancery.native.codex.wire_shape import protected_payload_unrecognized
from chancery.state import State
from chancery.state.codex_extension import evidence_ref
from chancery.tasks.codex_controller import CodexController
from chancery.tasks.codex_projection import _callback_event_source
from chancery.tasks.reads import read_status, result
from chancery.tasks.records import new_operation, task_row, turn_row

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/native/codex-v024/frames.jsonl"
TASK = "offline-task"
THREAD = "offline-thread"
A, B = "original-native-turn", "next-native-turn"
FILE = {"id": "f", "type": "fileChange", "status": "completed",
        "changes": [{"path": "example.txt", "kind": {"type": "update", "move_path": None}, "diff": "+example"}]}
AGENT = {"id": "a", "type": "agentMessage", "phase": "commentary", "text": "offline commentary"}
ITEMS = [FILE, AGENT]
SWAPPED = [FILE | {"id": "a"}, AGENT | {"id": "f"}]
TEXT = {A: "offline first answer", B: "offline second answer"}
METHODS = {"a": "item/agentMessage/delta", "f": "item/fileChange/patchUpdated"}
KINDS = {"a": "agentMessage", "f": "fileChange"}
SLOTS = ("thread_read", "before_page", "between_pages", "after_catalog", "after_answer")
CUTS = ("before_answer", "after_answer")
READ_ONLY = {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}


@dataclass(frozen=True)
class Sources:
    label: str
    start: tuple = ()
    terminal: tuple = ()
    answer_page: str | None = None
    first: tuple = ()
    second: tuple = ()
    catalog_conflict: bool = False
    reverse_conflict: bool = False


SOURCES = (
    Sources("none"),
    Sources("start", start=tuple(ITEMS)),
    Sources("terminal", terminal=tuple(ITEMS)),
    Sources("writer_early_page", answer_page="early"),
    Sources("writer_final_page", answer_page="final"),
    Sources("valid_catalog", first=tuple(ITEMS)),
    Sources("invalid_catalog", first=tuple(ITEMS), second=tuple(SWAPPED), catalog_conflict=True),
    Sources("invalid_catalog_reverse", first=tuple(SWAPPED), second=tuple(ITEMS),
            catalog_conflict=True, reverse_conflict=True),
    Sources("independent_conflict", start=tuple(ITEMS), first=tuple(SWAPPED)),
    Sources("independent_agreement", start=tuple(ITEMS), first=tuple(ITEMS)),
    Sources("proved_and_rejected", start=tuple(ITEMS), first=tuple(SWAPPED), second=tuple(ITEMS),
            catalog_conflict=True),
)


def update(kind, item_id, turn=A):
    params = {"threadId": THREAD, "turnId": turn, "itemId": item_id}
    params |= {"delta": "++"} if kind == "a" else {"changes": FILE["changes"]}
    return {"method": METHODS[kind], "params": params}


UPDATES = {
    "a": [update("a", "a"), update("a", "a"), update("a", "f")],
    "f": [update("f", "f"), update("f", "f"), update("f", "a")],
    "controls": [update("a", "missing"), update("f", "missing")],
    "unbound": [update("f", "f", "unbound-native-turn")],
}


def final_item(turn):
    return {"id": f"answer-{turn}", "type": "agentMessage", "phase": "final_answer", "text": TEXT[turn]}


def native_turn(ident, items=(), status="completed"):
    return {"id": ident, "rootTurnId": ident, "items": list(items),
            "itemsView": "summary" if items else "notLoaded", "status": status, "error": None,
            "startedAt": 100, "completedAt": None if status == "inProgress" else 102,
            "durationMs": None if status == "inProgress" else 2000}


def terminal(turn, *, thread=THREAD):
    return {"method": "turn/completed", "params": {"threadId": thread, "turn": turn}}


def oracle(sources, frame):
    """Resolve admissible fixture facts as a set. No driver calls, positions or cuts."""
    params = frame["params"]
    if params["threadId"] != THREAD or params["turnId"] != A:
        return {"verdict": "none", "candidates": []}
    claims = list(sources.start) + list(sources.terminal)
    if sources.answer_page is not None:
        claims.extend(ITEMS)
    if not sources.catalog_conflict:
        claims.extend(sources.first)
        claims.extend(sources.second)
    candidates = sorted({item["type"] for item in claims if item["id"] == params["itemId"]})
    required = next(KINDS[kind] for kind, method in METHODS.items() if method == frame["method"])
    if len(candidates) > 1:
        verdict = "multiple"
    elif candidates == [required]:
        verdict = "unique"
    else:
        verdict = "none"
    return {"verdict": verdict, "candidates": candidates}


class Peer:
    """Supplies decoded Packets. No child process, waits or wall-time ordering."""
    def __init__(self, respond):
        self.respond = respond
        self.transport = SimpleNamespace(start=lambda: None)
        self.pending = deque()
        self.read = []
        self.writes = []
        self.seq = 0
        self.unfinished_receives = set()
        self.stopped = False

    def send(self, frame, label=None):
        self.seq += 1
        self.unfinished_receives.add(self.seq)
        size = len(dumps(frame).encode()) + 1
        self.pending.append((label, Packet(message=deepcopy(frame), size=size,
                                           receive_seq=self.seq, received_at=monotonic())))

    def reply(self, request, payload, label=None):
        self.send({"id": request["id"], "result": payload}, label)

    def write(self, frame, first_write_guard=None):
        with first_write_guard() if first_write_guard else nullcontext():
            self.writes.append(deepcopy(frame))
        self.respond(self, frame)

    def receive(self, timeout, *, received_by=None):
        if not self.pending:
            return None
        label, packet = self.pending.popleft()
        assert received_by is None or packet.received_at <= received_by
        self.read.append((label, packet))
        return packet

    def receive_pending(self):
        return bool(self.pending)

    def wake_receiver(self):
        # This peer is synchronous and receive never waits for a wakeup.
        pass

    def receive_prefix(self, accepts, *, frames, size, deadline, received_by=None):
        picked = []
        while self.pending and not self.stopped and len(picked) < frames and monotonic() < deadline:
            packet = self.pending[0][1]
            if (packet.size > size or received_by is not None and packet.received_at > received_by
                    or not accepts(packet)):
                break
            picked.append(self.receive(0, received_by=received_by))
            size -= packet.size
        return picked

    def receive_credit_blocked(self):
        return False

    def stop_receiving(self):
        self.stopped = True

    def unfinished_receive_sequences(self, receive_seq=None):
        if receive_seq is None:
            return sorted(self.unfinished_receives)
        return [receive_seq] if receive_seq in self.unfinished_receives else []

    def finish_receive(self, receive_seq):
        if receive_seq not in self.unfinished_receives:
            return False
        self.unfinished_receives.remove(receive_seq)
        return True

    write_guard = staticmethod(nullcontext)

    def shutdown(self):
        self.stop_receiving()
        return {"unnumbered_receive_bytes": 0}


class Service:
    """Minimal service shell. Real controller, owner lock and evidence store."""
    settings = {}
    clock = staticmethod(monotonic)

    def __init__(self, store, owner, epoch, guard, task_id=TASK):
        self.state = store
        self.instance_id = owner
        self.ctrl = CodexController(self, task_id, guard, epoch=epoch)

    def changed(self):
        pass

    def controller(self, task):
        assert task == self.ctrl.task_id
        return self.ctrl

    def known_write(self, action):
        return None

    def recovery_status(self, task):
        assert task["task_id"] == self.ctrl.task_id
        return None

    def schedule_recovery(self, task, **kwargs):
        # The probe invokes the same controller recovery component at explicit cuts.
        assert task == self.ctrl.task_id


class Audit:
    def __getattr__(self, name):
        if name in {"bind", "admit", "record_native_version"}:
            return lambda *args, **kwargs: None
        raise AttributeError(name)

    invocation_id = "offline-audit"

    def measure(self, name):
        return nullcontext()

    def errors(self, op):
        return []


def start_store(directory, *, task_id=TASK, state=None):
    db_root = directory / "s"
    store = State(db_root) if state is None else state
    guard = store.create_task_lock(task_id)
    with store.write() as db:
        db.execute("""
            INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,
              legacy_seq,owner_epoch,owner_id,head_json)
            VALUES (?,'codex','.','.','{}','offline',0,1,'writer',?)
        """, (task_id, dumps({"lock_identity": guard.identity})))
    return Service(store, "writer", 1, guard, task_id)


def reopen(service):
    root = service.state.root
    identity = service.ctrl.guard.identity
    task_id = service.ctrl.task_id
    service.ctrl.driver.shutdown()
    service.ctrl.guard.close()
    service.state.close()
    other = State(root)
    guard = other.try_task_lock(task_id, identity)
    assert guard is not None
    with other.write() as db:
        db.execute("UPDATE codex_task SET owner_id='observer',owner_epoch=2 WHERE task_id=?", (task_id,))
    return Service(other, "observer", 2, guard, task_id)


def operation(service, label):
    with service.state.write() as db:
        task = task_row(db, service.ctrl.task_id)
        kind = "dispatch" if label == A else "followup"
        return new_operation(db, task, ("codex", kind, label, label), "offline instruction", Audit())["operation_id"]


def start(ctrl, peer, op):
    with patch("chancery.tasks.codex.AppServer", return_value=peer):
        ctrl.begin(op, Audit())
    assert ctrl.driver is not None and ctrl.driver.writable


def read_turn(service, op):
    with service.state.read() as db:
        return dict(turn_row(db, op, "codex"))


def snapshot(service, op):
    turn = read_turn(service, op)
    args = (service, Audit(), service.ctrl.task_id)
    page = result(*args, section="turns", turn_id=turn["turn_id"], limit=50000)
    [detail] = json.loads(page["text"])["turns"]
    answer = result(*args, section="answer", turn_id=turn["turn_id"], limit=50000)
    return {
        "operation_id": detail["operation_id"], "turn_id": detail["turn_id"],
        "terminal_kind": detail["terminal_kind"], "stop_reason": detail.get("stop_reason"),
        "binding_ref": detail["native_binding"].get("native_record_ref"),
        "terminal_ref": detail.get("terminal_ref"), "answer_ref": detail.get("answer_ref"),
        "final": answer["final"], "state": answer["state"], "text": answer["text"],
    }


def respond_common(peer, frame, *, thread=THREAD):
    method = frame.get("method")
    if method == "initialize":
        hello = native_fixture("initialized-result")["result"] | {"userAgent": "offline-peer/1"}
        peer.reply(frame, hello, method)
    elif method == "initialized":
        pass
    elif method in {"thread/start", "thread/read"}:
        fixture = "thread-start-result" if method == "thread/start" else "thread-read-result"
        body = deepcopy(native_fixture(fixture)["result"])
        body["thread"].update(id=thread, sessionId=thread, status={"type": "idle"}, turns=[])
        peer.reply(frame, body, method)
    else:
        return False
    return True


def history_answer(peer, frame, source):
    params = frame["params"]
    turn = params["turnId"]
    check(params["threadId"] == THREAD and turn in {A, B}, "item request has the wrong binding")
    check(params.get("cursor") is None or (turn == A and params["cursor"] == "next-answer"
                                          and source.answer_page == "early"), "unexpected answer cursor")
    label = "first" if "cursor" not in params else "last"
    if turn == A and source.answer_page == "early" and label == "first":
        items, cursor = ITEMS, "next-answer"
    else:
        items, cursor = [final_item(turn)], None
        if turn == A and source.answer_page == "final":
            items = ITEMS + items
    peer.reply(frame, {"data": [{"turnId": turn, "item": item} for item in items], "nextCursor": cursor, "backwardsCursor": None},
               f"answer-{turn}-{label}")


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def _evidence_with_payload(db, query, args=()):
    from chancery.state.codex_payload import decode_payload

    return [dict(row, payload=decode_payload(db, row)) for row in db.execute(query, args)]


def read_refs(service):
    with service.state.read() as db:
        return _evidence_with_payload(db, "SELECT * FROM codex_evidence ORDER BY event_id")


def read_current_evidence(service):
    from chancery.tasks.codex_evidence import current_codex_record_bindings

    with service.state.read() as db:
        rows = _evidence_with_payload(db,
            "SELECT * FROM codex_evidence WHERE task_id=? ORDER BY event_id", (service.ctrl.task_id,)
        )
        bindings = list(current_codex_record_bindings(db, service.ctrl.task_id))
    return rows, bindings


def verify_ref(row, ref):
    return ref == {
        "source": "codex_app_server", "event_id": row["event_id"], "byte_length": row["bytes"], "sha256": row["sha256"],
    } and len(row["payload"]) == row["bytes"] and sha256(row["payload"]).hexdigest() == row["sha256"]


def physical_key(connection, epoch, packet):
    return connection, epoch, packet.receive_seq


def physical_records(rows):
    physical = {}
    for row in rows:
        raw = json.loads(row["payload"])
        if row["kind"] == "native_record" and raw["direction"] == "in" and "capture_native_record_ref" not in raw:
            key = (row["connection_id"], row["owner_epoch"], raw["receive_seq"])
            physical.setdefault(key, []).append((row, raw))
    return physical


def check_physical(physical, receive_inputs):
    """Verify every receive identity against the peer ledger."""
    assert physical.keys() == receive_inputs.keys(), {
        "missing": receive_inputs.keys() - physical.keys(),
        "unexpected": physical.keys() - receive_inputs.keys(),
    }
    for key, packet in receive_inputs.items():
        [(row, raw)] = physical[key]
        # Redaction can project a safe shape for protected history and handshakes.
        assert raw["frame"].get("id") == packet.message.get("id")
        assert raw["frame"].get("method") == packet.message.get("method")
        assert verify_ref(row, evidence_ref(row))


def check_updates(rows, bindings, physical, updates, expected):
    """Compare actual direct or derived links with the independent fixture verdicts."""
    by_event = {row["event_id"]: row for row in rows}
    links = {}
    for link in bindings:
        ref = link["native_record_ref"]
        assert ref["event_id"] in by_event and verify_ref(by_event[ref["event_id"]], ref)
        links.setdefault(ref["event_id"], []).append(link)
    event_ids = []
    for (label, key, packet), (verdict, expected_binding) in zip(updates, expected, strict=True):
        [(row, raw)] = physical[key]
        ref = evidence_ref(row)
        event_ids.append(ref["event_id"])
        assert raw["frame"] == packet.message
        assert verify_ref(row, ref)
        memberships = []
        if row["operation_id"] is not None or row["turn_id"] is not None:
            memberships.append((row["operation_id"], row["turn_id"], raw["native_turn_id"]))
        for link in links.get(ref["event_id"], []):
            memberships.append((link["operation_id"], link["turn_id"], link["native_turn_id"]))
        assert memberships == expected_binding, (label, packet.receive_seq, packet.message, verdict, memberships)
    assert event_ids == sorted(event_ids)


def measure(rows, bindings, receive_inputs, after, before, updates, source, writer, observer):
    """Compare stored arrivals, current bindings and public projections with the peer ledger."""
    physical = physical_records(rows)
    check_physical(physical, receive_inputs)
    expected = [oracle(source, packet.message) for _, _, packet in updates]
    original = after[A]
    binding = (original["operation_id"], original["turn_id"], A)
    check_updates(rows, bindings, physical, updates,
                  [(fact, [binding] if fact["verdict"] == "unique" else []) for fact in expected])

    by_event = {row["event_id"]: row for row in rows}
    for turn in (A, B):
        pub = after[turn]
        expected = {"text": TEXT[turn], "terminal_kind": "native_stop", "stop_reason": "completed",
                    "final": True, "state": "completed"}
        assert {field: pub[field] for field in expected} == expected
        for field in ("binding_ref", "terminal_ref", "answer_ref"):
            ref = pub[field]
            assert ref is not None and ref["event_id"] in by_event
            row = by_event[ref["event_id"]]
            assert verify_ref(row, ref)
            raw = json.loads(row["payload"])
            wire = raw["frame"]
            assert raw.get("direction") == "in" and row["operation_id"] == pub["operation_id"]
            if field == "binding_ref":
                assert raw["method"] == "turn/start" and wire["result"]["turn"]["id"] == turn
            elif field == "terminal_ref":
                assert raw["method"] == "turn/completed" and wire["params"]["turn"]["id"] == turn
            else:
                assert raw["method"] == "thread/items/list" and any(
                    entry["turnId"] == turn and entry["item"] == final_item(turn)
                    for entry in wire["result"]["data"]
                )
            assert before[turn].get(field) in (None, ref)

    writer_methods = [frame.get("method") for frame in writer.writes]
    observer_methods = [frame.get("method") for frame in observer.writes]
    assert writer_methods.count("turn/start") == 2
    assert set(writer_methods) <= READ_ONLY | {"thread/start", "turn/start"}
    assert set(observer_methods) <= READ_ONLY


def run_case(directory, source, cut, a_slot, f_slot, unbound_slot=None, *, opened=None):
    writer_turns = deque((A, B))
    hold_original = cut == "before_answer"

    def writer_respond(peer, frame):
        if respond_common(peer, frame):
            return
        method = frame["method"]
        if method == "turn/start":
            turn = writer_turns.popleft()
            peer.reply(frame, {"turn": native_turn(turn, source.start if turn == A else (), "inProgress")}, method)
        elif method == "thread/items/list":
            if frame["params"]["turnId"] == A and not hold_original:
                history_answer(peer, frame, source)
        else:
            raise AssertionError(f"unexpected writer method {method}")

    writer = Peer(writer_respond)
    service = start_store(directory)
    try:
        if opened is not None:
            opened(service)
        ctrl = service.ctrl
        op_a = operation(service, A)
        start(ctrl, writer, op_a)
        writer.send(terminal(native_turn(A, source.terminal)), "terminal-a")
        for _ in range(4):
            ctrl._run_driver(ctrl.driver.poll)
        first = snapshot(service, op_a)
        check(first["final"] == (cut == "after_answer") and first["stop_reason"] == "completed",
              "writer did not reach the selected cut")
        op_b = operation(service, B)
        start(ctrl, writer, op_b)
        writer.send(terminal(native_turn(B)), "terminal-b")
        ctrl._run_driver(ctrl.driver.poll)
        second = snapshot(service, op_b)
        check(second["final"] is False and second["stop_reason"] == "completed", "wrong second-turn control")
        old_conn = ctrl.connection
        saved = {"original": read_turn(service, op_a), "next": read_turn(service, op_b)}
        before = {A: first, B: second}
        service = reopen(service)
        if opened is not None:
            opened(service)
        ctrl = service.ctrl
        emitted = set()
        catalog_reads = 0

        def send_slot(peer, slot):
            if slot in emitted:
                return
            emitted.add(slot)
            for group, place in (("a", a_slot), ("f", f_slot), ("controls", "after_catalog"),
                                 ("unbound", unbound_slot)):
                if place == slot:
                    for ordinal, frame in enumerate(UPDATES[group], 1):
                        peer.send(frame, f"update:{group}:{ordinal}")

        def observer_respond(peer, frame):
            nonlocal catalog_reads
            method = frame["method"]
            if method == "thread/read":
                send_slot(peer, "thread_read")
            if respond_common(peer, frame):
                return
            if method == "thread/items/list":
                history_answer(peer, frame, source)
                return
            check(method == "thread/turns/list", f"unexpected observer method {method}")
            params = frame["params"]
            check(params["threadId"] == THREAD and params["itemsView"] == "notLoaded",
                  "catalog request differs from frozen entry point")
            if params.get("cursor") == "other-turns":
                if catalog_reads == 1:
                    send_slot(peer, "between_pages")
                status = "completed" if source.reverse_conflict else "interrupted"
                second_page = [native_turn(A, source.second, status)] if source.catalog_conflict else []
                peer.reply(frame, {"data": second_page, "nextCursor": None, "backwardsCursor": None}, "catalog-second")
            else:
                catalog_reads += 1
                if catalog_reads == 1:
                    send_slot(peer, "before_page")
                status = "interrupted" if source.reverse_conflict else "completed"
                peer.reply(frame, {"data": [native_turn(A, source.first, status), native_turn(B)],
                                   "nextCursor": "other-turns", "backwardsCursor": None}, "catalog-first")

        observer = Peer(observer_respond)
        with patch("chancery.tasks.codex.AppServer", return_value=observer):
            ctrl._recover_original(saved["original"] if hold_original else saved["next"])
        send_slot(observer, "after_catalog")
        for _ in range(4):
            ctrl._run_driver(ctrl.driver.poll)
        if hold_original:
            with patch("chancery.tasks.codex.AppServer", return_value=observer):
                ctrl._recover_original(saved["next"])
        for _ in range(4):
            ctrl._run_driver(ctrl.driver.poll)
        assert snapshot(service, op_a)["final"] and snapshot(service, op_b)["final"]
        send_slot(observer, "after_answer")
        ctrl._run_driver(ctrl.driver.poll)
        check(not observer.pending and not writer.pending and len(emitted) == len(SLOTS), "unconsumed probe input")
        new_conn = ctrl.connection
        receive_inputs = {physical_key(conn, epoch, packet): packet
                          for peer, conn, epoch in ((writer, old_conn, 1), (observer, new_conn, 2))
                          for _, packet in peer.read}
        updates = [(label, physical_key(new_conn, 2, packet), packet)
                   for label, packet in observer.read if label and label.startswith("update:")]
        check(len(updates) == 8 + (unbound_slot is not None), "peer did not deliver the complete update input")
        boundaries = {label: packet.receive_seq for label, packet in reversed(observer.read)
                      if label in {"thread/read", "catalog-first", "catalog-second"}}
        answer_pages = [packet.receive_seq for label, packet in observer.read if label and label.startswith("answer-")]
        assert answer_pages
        windows = {
            "thread_read": (0, boundaries["thread/read"]),
            "before_page": (boundaries["thread/read"], boundaries["catalog-first"]),
            "between_pages": (boundaries["catalog-first"], boundaries["catalog-second"]),
            "after_catalog": (boundaries["catalog-second"], answer_pages[0]),
            "after_answer": (answer_pages[-1], float("inf")),
        }
        for group, slot in (("a", a_slot), ("f", f_slot), ("controls", "after_catalog"), ("unbound", unbound_slot)):
            if slot is None:
                continue
            group_seq = [packet.receive_seq for label, _, packet in updates if label.startswith(f"update:{group}:")]
            low, high = windows[slot]
            assert len(group_seq) == len(UPDATES[group])
            assert all(low < seq < high for seq in group_seq), (group, slot, group_seq, low, high)
        rows, bindings = read_current_evidence(service)
        failures = [raw for row in rows if row["kind"] == "diagnostic"
                    and (raw := json.loads(row["payload"])).get("code") == "native_history_invalid"
                    and raw["method"] == "thread/turns/list"]
        assert len(failures) == (catalog_reads if source.catalog_conflict else 0)
        measure(rows, bindings, receive_inputs, {A: snapshot(service, op_a), B: snapshot(service, op_b)},
                before, updates, source, writer, observer)
    finally:
        service.ctrl.guard.close()
        service.state.close()


@cache
def native_fixture(name):
    with FIXTURES.open(encoding="utf-8") as source:
        return next(row["frame"] for line in source if (row := json.loads(line))["name"] == name)


def approval_inputs(kind):
    name = "command-request" if kind == "command" else "file-request"
    callback = deepcopy(native_fixture(name))
    callback["id"] = "approval-rpc"
    params = callback["params"]
    params.update(threadId=THREAD, turnId=A, itemId=FILE["id"])
    if kind == "command":
        params.update(cwd=".", command="offline approval candidate", commandActions=[],
                      reason="offline synthetic reason")
    else:
        params.update(reason="offline synthetic reason", grantRoot=None)
    return callback


def approval_variants(service, rows, event, row):
    """Read-only synthetic row mutations for the publication predicate."""
    raw = json.loads(row["payload"])
    altered = {"valid": raw}
    if "capture_native_record_ref" in raw:
        altered["missing_capture_ref"] = {key: value for key, value in raw.items()
                                          if key != "capture_native_record_ref"}
        altered["null_capture_ref"] = raw | {"capture_native_record_ref": None}
        altered["copy_with_sequence"] = raw | {"receive_seq": 901}
        altered["wrong_capture_ref"] = raw | {"capture_native_record_ref": evidence_ref(rows[0])}
    variants = []
    with service.state.read() as db:
        for label, variant in altered.items():
            payload = dumps(variant, sort_keys=True).encode("utf-8")
            synthetic = row | {"payload": payload, "sha256": sha256(payload).hexdigest(), "bytes": len(payload)}
            new_ref, old_ref = evidence_ref(synthetic), evidence_ref(row)
            request_event = event | {"native_record_ref": new_ref}
            if event["scope_native_record_ref"] == old_ref:
                request_event["scope_native_record_ref"] = new_ref
            variants.append({"variant": label, "expected_accept": label == "valid",
                             "observed_accept": _callback_event_source(db, synthetic, request_event),
                             "native_record_ref": new_ref})
    return variants


def run_approval(directory, kind, placement, arrivals):
    callback = approval_inputs(kind)
    method = callback["method"]
    # Arrival before the durable turn binding or before the file scope is
    # verified requires a separate certified copy of the same arrival.
    deferred = placement in {"early", "historical"}
    scope_item = FILE | {"status": "inProgress"}

    def send_arrivals(peer):
        for _ in range(arrivals):
            peer.send(callback, "callback")

    def respond(peer, frame):
        if respond_common(peer, frame):
            return
        name = frame.get("method")
        if name is None:
            return  # A control response remains in the independent write ledger.
        if name == "turn/start":
            if placement == "early":
                send_arrivals(peer)
            peer.reply(frame, {"turn": native_turn(A, status="inProgress")}, name)
        elif name == "thread/items/list" and placement == "historical":
            peer.reply(frame, {"data": [{"turnId": A, "item": scope_item}], "nextCursor": None,
                               "backwardsCursor": None}, "scope-page")
        else:
            raise AssertionError(f"unexpected approval method {name}")

    peer = Peer(respond)
    service = start_store(directory)
    try:
        ctrl = service.ctrl
        op = operation(service, A)
        start(ctrl, peer, op)
        if kind == "file" and placement != "historical":
            peer.send({"method": "item/started", "params": {"threadId": THREAD, "turnId": A, "item": scope_item}},
                      "live-scope")
        if placement != "early":
            send_arrivals(peer)
        for _ in range(4):
            ctrl._run_driver(ctrl.driver.poll)
        check(not peer.pending, "unconsumed approval input")
        rows = read_refs(service)
        stored = {row["event_id"]: (row, json.loads(row["payload"])) for row in rows}
        expected_arrivals = [packet for label, packet in peer.read if label == "callback"]
        assert len(expected_arrivals) == arrivals
        callback_rows = [
            (row, raw) for row, raw in stored.values()
            if row["kind"] == "native_record" and raw.get("direction") == "in" and raw.get("method") == method
        ]
        physical = [(row, raw) for row, raw in callback_rows if "capture_native_record_ref" not in raw]
        copies = [(row, raw) for row, raw in callback_rows if "capture_native_record_ref" in raw]
        assert [raw["receive_seq"] for _, raw in physical] == [packet.receive_seq for packet in expected_arrivals]
        assert len(copies) == (arrivals if deferred else 0)
        if deferred:
            assert [raw["capture_native_record_ref"] for _, raw in copies] == [evidence_ref(row) for row, _ in physical]
        for row, raw in physical:
            ref = evidence_ref(row)
            assert verify_ref(row, ref)
            if deferred:
                assert raw.get("pending_frame_sha256") == fingerprint(callback)
                assert raw["frame"]["params"].get("reason") != callback["params"]["reason"]
            else:
                assert raw["frame"] == callback
            assert ctrl.record(raw) == ref
        for row, raw in copies:
            capture = raw["capture_native_record_ref"]
            first_row, first_raw = stored[capture["event_id"]]
            ref = evidence_ref(row)
            assert verify_ref(row, ref)
            assert "receive_seq" not in raw and raw["frame"] == callback
            assert first_raw["pending_frame_sha256"] == fingerprint(callback)
            assert verify_ref(first_row, capture)
            assert all(raw[key] == first_raw[key] for key in ("task_id", "connection_id", "owner_epoch"))
            replay = {key: value for key, value in raw.items() if key != "capture_native_record_ref"}
            replay |= {"pending_record_ref": capture, "receive_seq": first_raw["receive_seq"]}
            assert ctrl.record(replay) == ref
        assert len(read_refs(service)) == len(rows)
        [entry] = read_status(service, TASK)["pending_requests"]
        snapshot_page = result(service, Audit(), TASK, request_id=entry["request_id"])
        page = result(service, Audit(), TASK, request_id=entry["request_id"], offset=0,
                      limit=50000, snapshot_sha256=snapshot_page["snapshot_ref"]["sha256"])
        public_refs = (entry["native_record_ref"], snapshot_page["snapshot_ref"]["native_record_ref"],
                       json.loads(page["text"])["native_record_ref"])
        expected_source = copies if deferred else physical
        assert expected_source and all(ref == evidence_ref(expected_source[0][0]) for ref in public_refs)
        [event] = [raw for row, raw in stored.values() if row["kind"] == "callback"]
        source = stored[entry["native_record_ref"]["event_id"]][0]
        allowed = ["initialize", "initialized", "thread/start", "turn/start"]
        if placement == "historical":
            allowed.append("thread/items/list")
        assert [written.get("method") for written in peer.writes] == allowed
        return approval_variants(service, rows, event, source)
    finally:
        service.ctrl.guard.close()
        service.state.close()


def generated_cases():
    for index, (source, cut, a_slot, f_slot) in enumerate(product(SOURCES, CUTS, SLOTS, SLOTS), 1):
        yield f"I{index:03}", source, cut, a_slot, f_slot, None
    for index, (cut, slot) in enumerate(product(CUTS, SLOTS), 1):
        yield f"U{index:02}", SOURCES[1], cut, "after_answer", "after_answer", slot


def matrix_parameters():
    full = os.environ.get("CHANCERY_EVIDENCE_MATRIX") == "1"
    reproduced = {"I176", "I200", "I201", "I225", "I226", "I251", "I275", "I304", "I354", "I401", "I504"}
    for case, source, cut, a_slot, f_slot, unbound_slot in generated_cases():
        # In the default suite cover every source and reopen point, rotate both
        # update windows, and keep the cases named in the R6 root-cause report.
        slot = (SOURCES.index(source) + CUTS.index(cut)) % len(SLOTS)
        selected = (a_slot, f_slot) == (SLOTS[slot], SLOTS[-1 - slot])
        if full or case in reproduced or unbound_slot is not None or selected:
            yield pytest.param(source, cut, a_slot, f_slot, unbound_slot, id=case)


@pytest.mark.parametrize("source,cut,a_slot,f_slot,unbound_slot", list(matrix_parameters()))
def test_item_evidence_matrix(tmp_path, source, cut, a_slot, f_slot, unbound_slot):
    run_case(tmp_path, source, cut, a_slot, f_slot, unbound_slot)


@pytest.mark.parametrize("kind,placement,arrivals", [
    pytest.param(kind, placement, arrivals, id=f"C{index:02}")
    for index, ((kind, placement), arrivals) in enumerate(product(
        (("command", "regular"), ("command", "early"), ("file", "regular"), ("file", "historical")),
        (1, 2),
    ), 1)
])
def test_approval_evidence_matrix(tmp_path, kind, placement, arrivals):
    variants = run_approval(tmp_path, kind, placement, arrivals)
    expected_variants = ["valid"]
    if placement in {"early", "historical"}:
        expected_variants.extend(["missing_capture_ref", "null_capture_ref", "copy_with_sequence", "wrong_capture_ref"])
    assert [variant["variant"] for variant in variants] == expected_variants
    for variant in variants:
        assert variant["observed_accept"] == variant["expected_accept"], variant


def terminal_order_inputs(proof_first):
    proof = deepcopy(native_fixture("turn-completed"))
    thread = proof["params"]["threadId"]
    turn = proof["params"]["turn"]
    agent = native_fixture("commentary-completed")["params"]["item"] | {"id": "item-a"}
    file = native_fixture("file-item-started")["params"]["item"] | {"id": "item-f"}
    turn.update(itemsView="summary", items=[agent, file])
    assert not protected_payload_unrecognized(proof["method"], proof["params"])

    base = {"threadId": thread, "turnId": turn["id"]}
    delta = {"method": "item/agentMessage/delta", "params": base | {"itemId": agent["id"], "delta": "-"}}
    patch_update = {
        "method": "item/fileChange/patchUpdated",
        "params": base | {"itemId": file["id"], "changes": file["changes"]},
    }
    unknown = {"method": patch_update["method"], "params": patch_update["params"] | {"itemId": "unseen"}}
    updates = [delta, delta, patch_update, patch_update, unknown]
    schedule = [proof, *updates] if proof_first else [*updates, proof]

    types = {item["id"]: item["type"] for item in turn["items"]}
    expected = []
    for frame in updates:
        required = "agentMessage" if frame["method"] == delta["method"] else "fileChange"
        expected.append(types.get(frame["params"]["itemId"]) == required)
    return proof, schedule, expected


@pytest.mark.parametrize("proof_first", [pytest.param(False, id="T01"), pytest.param(True, id="T02")])
def test_late_terminal_order(tmp_path, proof_first):
    proof, schedule, expected = terminal_order_inputs(proof_first)
    thread = proof["params"]["threadId"]
    proved = proof["params"]["turn"]
    native_id = proved["id"]
    original_terminal = proved | {"items": [], "itemsView": "notLoaded"}
    writer_turns = deque((native_id, B))

    def respond(peer, frame):
        if respond_common(peer, frame, thread=thread):
            return
        method = frame["method"]
        if method == "turn/start":
            peer.reply(frame, {"turn": native_turn(writer_turns.popleft(), status="inProgress")}, method)
        elif method == "thread/turns/list":
            assert frame["params"]["itemsView"] == "notLoaded"
            peer.reply(frame, {"data": [original_terminal, native_turn(B)], "nextCursor": None, "backwardsCursor": None})
        else:
            assert method == "thread/items/list"
            turn = frame["params"]["turnId"]
            if peer is writer and turn == B:
                return
            item = final_item(A if turn == native_id else B)
            peer.reply(frame, {"data": [{"turnId": turn, "item": item}], "nextCursor": None, "backwardsCursor": None})

    writer = Peer(respond)
    service = start_store(tmp_path)
    try:
        ctrl = service.ctrl
        op_a = operation(service, A)
        start(ctrl, writer, op_a)
        writer.send(terminal(original_terminal, thread=thread))
        for _ in range(4):
            ctrl._run_driver(ctrl.driver.poll)
        before = snapshot(service, op_a)
        assert before["final"] is True and before["text"] == TEXT[A]

        op_b = operation(service, B)
        start(ctrl, writer, op_b)
        writer.send(terminal(native_turn(B), thread=thread))
        ctrl._run_driver(ctrl.driver.poll)
        saved = read_turn(service, op_b)
        old_conn = ctrl.connection

        service = reopen(service)
        ctrl = service.ctrl
        observer = Peer(respond)
        with patch("chancery.tasks.codex.AppServer", return_value=observer):
            ctrl._recover_original(saved)
        for _ in range(4):
            ctrl._run_driver(ctrl.driver.poll)
        assert snapshot(service, op_b)["final"] is True
        writes_before = list(observer.writes)

        for frame in schedule:
            observer.send(frame, "schedule")
        ctrl._run_driver(ctrl.driver.poll)
        assert not observer.pending and not writer.pending
        observed = [packet for label, packet in observer.read if label == "schedule"]
        assert [packet.message for packet in observed] == schedule
        first_seq = observed[0].receive_seq
        assert [packet.receive_seq for packet in observed] == list(range(first_seq, first_seq + 6))
        assert observer.writes == writes_before
        assert {frame.get("method") for frame in observer.writes} <= READ_ONLY
        assert [frame.get("method") for frame in writer.writes].count("turn/start") == 2
        assert {frame.get("method") for frame in writer.writes} <= READ_ONLY | {"thread/start", "turn/start"}
        assert snapshot(service, op_a) == before

        rows, bindings = read_current_evidence(service)
        physical = physical_records(rows)
        receive_inputs = {
            physical_key(connection, epoch, packet): packet
            for peer, connection, epoch in ((writer, old_conn, 1), (observer, ctrl.connection, 2))
            for _, packet in peer.read
        }
        check_physical(physical, receive_inputs)
        schedule_keys = [physical_key(ctrl.connection, 2, packet) for packet in observed]
        event_ids = [physical[key][0][0]["event_id"] for key in schedule_keys]
        assert event_ids == sorted(event_ids)
        updates = [("terminal-order update", key, packet)
                   for key, packet in zip(schedule_keys, observed, strict=True) if packet.message != proof]
        binding = (before["operation_id"], before["turn_id"], native_id)
        check_updates(rows, bindings, physical, updates, [(fact, [binding] if fact else []) for fact in expected])
        for (_, key, _), bound in zip(updates, expected, strict=True):
            if not bound:
                [(row, raw)] = physical[key]
                assert (row["operation_id"], row["turn_id"], raw["native_turn_id"]) == (None, None, None)
    finally:
        service.ctrl.guard.close()
        service.state.close()
