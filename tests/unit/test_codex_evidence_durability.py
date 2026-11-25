"""Crash the offline Codex host between committed evidence transactions.

Set CHANCERY_EVIDENCE_MATRIX=1 to exercise every generated gap and interleaving.
"""

from contextlib import contextmanager
from itertools import product
import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pytest

from chancery.common import ToolError
from chancery.state import State
from chancery.state.codex_extension import evidence_ref
from chancery.tasks.codex_evidence import current_codex_record_bindings
from chancery.tasks.reads import read_status
from test_codex_evidence_matrix import (
    A, AGENT, B, FILE, READ_ONLY, SOURCES, TASK, TEXT, THREAD, Peer, Service, approval_inputs,
    check_physical, history_answer, native_turn, operation, physical_key, physical_records,
    read_refs, read_turn, reopen, respond_common, snapshot, start, start_store, terminal, update, verify_ref,
)


FULL = os.environ.get("CHANCERY_EVIDENCE_MATRIX") == "1"
CASES = ("claim", "conflict", "invalid", "approval")
CRASH = 75
UPDATES = (update("a", "a"), update("a", "a"), update("f", "f"), update("a", "unknown"))


def test_early_terminal_ends_the_live_window_in_the_binding_commit(tmp_path, monkeypatch):
    service = start_store(tmp_path)
    ctrl = service.ctrl
    original_emit = ctrl.emit
    observed = {}

    def respond(peer, frame):
        if respond_common(peer, frame):
            return
        assert frame["method"] == "turn/start"
        peer.send(update("a", "live"), "live")
        peer.send(terminal(native_turn(A, [AGENT])), "terminal")
        peer.send(update("a", "a"), "proved-tail")
        peer.send(update("a", "unknown"), "unknown-tail")
        peer.reply(frame, {"turn": native_turn(A, status="inProgress")}, "start-reply")

    def inspect(event):
        ref = original_emit(event)
        if event["kind"] in {"turn_bound", "terminal"}:
            with service.state.read() as db:
                memberships = []
                for link in current_codex_record_bindings(db, TASK):
                    row = db.execute("SELECT payload FROM codex_evidence WHERE event_id=?",
                                     (link["native_record_ref"]["event_id"],)).fetchone()
                    raw = json.loads(row["payload"])
                    memberships.append((raw["frame"]["params"]["itemId"], link["reason"]))
                observed[event["kind"]] = memberships
        return ref

    peer = Peer(respond)
    monkeypatch.setattr(ctrl, "emit", inspect)
    try:
        start(ctrl, peer, operation(service, A))
        rows = physical_records(read_refs(service))
        check_physical(rows, {physical_key(ctrl.connection, ctrl.epoch, packet): packet for _, packet in peer.read})
        assert observed == {
            "turn_bound": [("live", "original_writer")],
            "terminal": [("live", "original_writer"), ("a", "verified_item_type")],
        }
        assert [frame["method"] for frame in peer.writes] == ["initialize", "initialized", "thread/start", "turn/start"]
    finally:
        ctrl.guard.close()
        service.state.close()


def poll(service):
    for _ in range(4):
        service.ctrl._run_driver(service.ctrl.driver.poll)


def writer_base(directory, case):
    service = start_store(directory)
    start_items = [AGENT] if case in {"conflict", "invalid"} else []

    def respond(peer, frame):
        if respond_common(peer, frame):
            return
        method, params = frame["method"], frame["params"]
        if method == "turn/start":
            turn = A if not any(label == A for label, _ in peer.read) else B
            peer.reply(frame, {"turn": native_turn(turn, start_items if turn == A else (), "inProgress")}, turn)
        elif method == "thread/items/list":
            if params["turnId"] == A:
                history_answer(peer, frame, SOURCES[0])
            elif case == "approval":
                cursor = params.get("cursor")
                assert cursor in (None, "file-more")
                data = [{"turnId": B, "item": FILE}] if cursor else []
                peer.reply(frame, {"data": data, "nextCursor": None if cursor else "file-more"},
                           "scope-last" if cursor else "scope-first")
        else:
            raise AssertionError(f"unexpected writer method {method}")

    peer = Peer(respond)
    original = operation(service, A)
    start(service.ctrl, peer, original)
    peer.send(terminal(native_turn(A)), "original-terminal")
    poll(service)
    assert snapshot(service, original)["final"]
    next_op = operation(service, B)
    start(service.ctrl, peer, next_op)
    if case != "approval":
        peer.send(terminal(native_turn(B)), "next-terminal")
        poll(service)
        assert not snapshot(service, next_op)["final"]
    return service, peer, original, next_op


def observer_peer(case, *, updates):
    def respond(peer, frame):
        if respond_common(peer, frame):
            return
        method, params = frame["method"], frame["params"]
        if method == "thread/items/list":
            history_answer(peer, frame, SOURCES[0])
            return
        assert method == "thread/turns/list" and params["itemsView"] == "notLoaded"
        cursor = params.get("cursor")
        if cursor is None:
            if updates:
                for ordinal, notification in enumerate(UPDATES):
                    peer.send(notification, f"update-{ordinal}")
            first = AGENT if case == "claim" else FILE | {"id": AGENT["id"]}
            page = [native_turn(A, [first, FILE]), native_turn(B)]
            next_cursor = "last"
        else:
            assert cursor == "last"
            # Both pages agree on the turn clocks and status. Only the item type disagrees.
            page = [native_turn(A, [AGENT])] if case == "invalid" else []
            next_cursor = None
        peer.reply(frame, {"data": page, "nextCursor": next_cursor}, "catalog-last" if cursor else "catalog-first")

    return Peer(respond)


def catalog_members(case, complete):
    if case == "claim":
        return {0, 1, 2} if complete else set()
    if case == "conflict":
        return {2} if complete else {0, 1}
    return {0, 1}


def check_catalog(rows, links, physical, peer, connection, epoch, case, original, original_turn):
    scans = [raw for row in rows if row["kind"] == "history_scan"
             and (raw := json.loads(row["payload"]))["method"] == "thread/turns/list"]
    complete = any(scan["scan_error"] is None for scan in scans)
    if case == "invalid":
        assert not complete and all(scan["scan_error"] == "native_history_invalid" for scan in scans)
    bindings = {link["native_record_ref"]["event_id"]: link for link in links}
    ordinals = set()
    for label, packet in peer.read:
        if not label or not label.startswith("update-"):
            continue
        ordinal = int(label.removeprefix("update-"))
        [(row, raw)] = physical[physical_key(connection, epoch, packet)]
        assert raw["frame"] == UPDATES[ordinal] and row["operation_id"] is None and row["turn_id"] is None
        link = bindings.get(row["event_id"])
        if link is not None:
            assert (link["operation_id"], link["turn_id"], link["native_turn_id"]) == (original, original_turn, A)
            assert verify_ref(row, link["native_record_ref"])
            ordinals.add(ordinal)
        assert (link is not None) == (ordinal in catalog_members(case, complete))
    if case == "conflict" and complete:
        by_id = {row["event_id"]: row for row in rows}
        releases = [json.loads(row["payload"]) for row in rows if row["kind"] == "native_record_unbound"]
        assert len(releases) == 2
        for release in releases:
            assert release["reason"] == "conflicting_item_types"
            proofs = {declaration["item_type"]: declaration["native_record_ref"]
                      for declaration in release["declarations"]}
            assert set(proofs) == {"agentMessage", "fileChange"}
            for ref in proofs.values():
                assert verify_ref(by_id[ref["event_id"]], ref)
    return sorted(ordinals)


def check_approval(service, rows, interactions, case):
    pending = read_status(service, TASK).get("pending_requests", [])
    callback_rows = [row for row in rows if row["kind"] == "callback"]
    assert len(interactions) == len(callback_rows) == (1 if callback_rows else 0)
    copies = [(row, raw) for row in rows if row["kind"] == "native_record"
              and "capture_native_record_ref" in (raw := json.loads(row["payload"]))]
    if not copies:
        assert not callback_rows and not pending
        return []
    assert case == "approval"
    [(row, copy)] = copies
    first, scope = evidence_ref(row), copy["scope_native_record_ref"]
    by_id = {row["event_id"]: row for row in rows}
    assert verify_ref(by_id[first["event_id"]], first) and verify_ref(by_id[scope["event_id"]], scope)
    receipt = copy["capture_native_record_ref"]
    assert verify_ref(by_id[receipt["event_id"]], receipt)
    captured = json.loads(by_id[receipt["event_id"]]["payload"])
    assert captured["frame"]["params"]["payloadOmitted"] is True
    assert "reason" not in captured["frame"]["params"]
    case_frame = approval_inputs("file")
    case_frame["params"]["turnId"] = B
    assert copy["frame"] == case_frame and "receive_seq" not in copy
    assert receipt["event_id"] < scope["event_id"] < first["event_id"]
    matches = [row for row in rows if row["kind"] == "native_record"
               and json.loads(row["payload"])["frame"].get("consumed_file_page_ref") == scope]
    [marker] = matches
    assert scope["event_id"] < marker["event_id"] < first["event_id"]
    if not interactions:
        assert not pending
        return []
    [interaction] = interactions
    review = json.loads(interaction["review_json"])
    assert (review["native_record_ref"], review["scope_native_record_ref"]) == (first, scope)
    assert first["event_id"] < callback_rows[0]["event_id"]
    if pending:
        [entry] = pending
        assert (entry["native_record_ref"], entry["scope_native_record_ref"]) == (first, scope)
    return [first, scope, receipt]


def inspect_commit(service, peers, case, original, next_op, before, previous):
    with service.state.read() as db:
        rows = [dict(row) for row in db.execute("SELECT * FROM codex_evidence ORDER BY event_id")]
        links = list(current_codex_record_bindings(db, TASK, before["turn_id"]))
        assert links == list(current_codex_record_bindings(db, TASK))
        interactions = db.execute("SELECT review_json FROM codex_interaction WHERE task_id=?", (TASK,)).fetchall()
        connections = dict(db.execute("SELECT owner_epoch,connection_id FROM codex_connection WHERE task_id=?", (TASK,)))
    assert rows[:len(previous)] == previous
    physical = physical_records(rows)
    arrivals = {physical_key(connections[epoch], epoch, packet): packet
                for epoch, peer in peers for _, packet in peer.read}
    check_physical(physical, arrivals)
    assert snapshot(service, original) == before
    answer = snapshot(service, next_op)
    assert not answer["final"] or answer["text"] == TEXT[B]
    approved = check_approval(service, rows, interactions, case)
    members = []
    if case != "approval":
        epoch, observer = peers[-1]
        members = check_catalog(rows, links, physical, observer, connections.get(epoch), epoch, case,
                                original, before["turn_id"])
    for epoch, peer in peers:
        methods = [frame.get("method") for frame in peer.writes]
        if epoch == 1:
            assert methods.count("turn/start") == 2 and methods.count("thread/start") == 1
            assert set(methods) <= READ_ONLY | {"thread/start", "turn/start"}
        else:
            assert set(methods) <= READ_ONLY
    kinds = []
    for row in rows[len(previous):]:
        raw = json.loads(row["payload"])
        kind = row["kind"]
        if kind == "native_record":
            kind = f"{raw['direction']}:{raw['method']}"
        kinds.append(kind)
    return rows, {"kinds": kinds, "members": members, "answer": answer,
                  "approval": approved, "links": links}


def run_child(directory, case, cut):
    service, writer, original, next_op = writer_base(directory, case)
    before = snapshot(service, original)
    if case == "approval":
        peer = writer
        peers = [(1, writer)]
    else:
        service = reopen(service)
        peer = observer_peer(case, updates=True)
        peers = [(1, writer), (2, peer)]
    saved = read_turn(service, next_op)
    previous = read_refs(service)
    trail = []
    delivered = None
    write = service.state.write

    def checkpoint(record):
        (directory / "trace.json").write_text(json.dumps({
            "original": original, "next_op": next_op, "before": before, "commits": trail,
            "latest": record, "refs": [evidence_ref(row) for row in previous],
        }), encoding="utf-8")

    @contextmanager
    def tracked_write(**kwargs):
        nonlocal delivered, previous
        with write(**kwargs) as db:
            yield db
        previous, record = inspect_commit(service, peers, case, original, next_op, before, previous)
        if delivered is not None:
            assert record["answer"] == delivered
        elif record["answer"]["final"]:
            delivered = record["answer"]
        trail.append(record["kinds"])
        checkpoint(record)
        if len(trail) == cut:
            os._exit(CRASH)

    try:
        with patch.object(service.state, "write", tracked_write):
            if case == "approval":
                callback = approval_inputs("file")
                callback["params"]["turnId"] = B
                peer.send(callback, "waiting-approval")
                poll(service)
                assert read_status(service, TASK)["pending_requests"]
            else:
                with patch("chancery.tasks.codex.AppServer", return_value=peer):
                    service.ctrl._recover_original(saved)
                poll(service)
                assert snapshot(service, next_op)["final"]
            assert not peer.pending
            inspect_commit(service, peers, case, original, next_op, before, previous)
    finally:
        service.ctrl.guard.close()
        service.state.close()


def child_trace(directory, case, cut=0):
    directory.mkdir()
    proc = subprocess.run([sys.executable, str(Path(__file__).resolve()), str(directory), case, str(cut)],
                          capture_output=True, text=True, timeout=25)
    assert proc.returncode == (CRASH if cut else 0), (case, cut, proc.stdout, proc.stderr)
    return json.loads((directory / "trace.json").read_text(encoding="utf-8"))


def cold_read(directory, case, trace):
    store = State(directory / "s")
    with store.read() as db:
        task = db.execute("SELECT * FROM codex_task WHERE task_id=?", (TASK,)).fetchone()
        identity = json.loads(task["head_json"])["lock_identity"]
    guard = store.try_task_lock(TASK, identity)
    assert guard is not None, "crashed owner still holds its task lock"
    service = Service(store, task["owner_id"], task["owner_epoch"], guard)
    latest = trace["latest"]
    try:
        rows = read_refs(service)
        assert len(rows) == len(trace["refs"])
        assert all(verify_ref(row, ref) for row, ref in zip(rows, trace["refs"], strict=True))
        assert snapshot(service, trace["original"]) == trace["before"]
        assert snapshot(service, trace["next_op"]) == latest["answer"]
        with store.read() as db:
            assert list(current_codex_record_bindings(db, TASK)) == latest["links"]
            recorded = [json.loads(row[0])["native_record_ref"] for row in db.execute(
                "SELECT review_json FROM codex_interaction WHERE task_id=?", (TASK,)
            )]
        assert recorded == latest["approval"][:1]
        assert not read_status(service, TASK).get("pending_requests")
        saved = read_turn(service, trace["next_op"])
        epoch = task["owner_epoch"] + 1
        with store.write() as db:
            db.execute("UPDATE codex_task SET owner_id='replacement',owner_epoch=? WHERE task_id=?", (epoch, TASK))
        service = Service(store, "replacement", epoch, guard)
        peer = observer_peer(case, updates=False)
        with patch("chancery.tasks.codex.AppServer", return_value=peer):
            service.ctrl._recover_original(saved)
        poll(service)
        assert set(frame.get("method") for frame in peer.writes) <= READ_ONLY
        assert snapshot(service, trace["original"]) == trace["before"]
        answer = snapshot(service, trace["next_op"])
        assert answer["final"] and answer["text"] == TEXT[B]
        if latest["answer"]["final"]:
            assert answer == latest["answer"]
        after = read_refs(service)
        assert after[:len(rows)] == rows
        if case == "approval":
            assert not read_status(service, TASK).get("pending_requests")
            assert all(row["kind"] != "callback" and "capture_native_record_ref" not in json.loads(row["payload"])
                       for row in after[len(rows):])
        arrivals = [row for row in rows if row["kind"] == "native_record"
                    and row["turn_id"] is None and (raw := json.loads(row["payload"]))["frame"] in UPDATES]
        expected = {row["event_id"] for ordinal, row in enumerate(arrivals) if ordinal in catalog_members(case, True)}
        with store.read() as db:
            assert {link["native_record_ref"]["event_id"] for link in current_codex_record_bindings(db, TASK)} == expected
    finally:
        guard.close()
        store.close()


@pytest.mark.parametrize("case", CASES)
def test_codex_recovers_at_generated_evidence_commit_gaps(tmp_path, case):
    good = child_trace(tmp_path / "complete", case)
    kinds = good["commits"]
    assert len(kinds) > 4
    if case == "approval":
        assert good["latest"]["approval"]
    else:
        assert good["latest"]["members"] == sorted(catalog_members(case, True))
    cuts = range(1, len(kinds))
    if not FULL:
        milestones = ({"in:thread/items/list", "callback"} if case == "approval"
                      else {"in:thread/turns/list", "history_scan"})
        cuts = [index for index in cuts if set(kinds[index - 1]) & milestones]
        assert len(cuts) >= 2
    for cut in cuts:
        directory = tmp_path / f"cut-{cut}"
        trace = child_trace(directory, case, cut)
        assert trace["commits"] == kinds[:cut], (case, cut)
        cold_read(directory, case, trace)


def receipt(service, sequence):
    frame = UPDATES[0]
    return {**service.ctrl._binding(None), "direction": "in", "thread_id": THREAD, "native_turn_id": None,
            "receive_seq": sequence, "method": frame["method"], "frame": frame}


def check_interleaved(store, committed):
    with store.read() as db:
        rows = db.execute("SELECT * FROM codex_evidence ORDER BY event_id").fetchall()
        assert len(rows) == len(committed)
        for (task_id, ref, wire), row in zip(committed, rows, strict=True):
            assert row["task_id"] == task_id and verify_ref(row, ref)
            assert json.loads(row["payload"]) == wire
        assert not list(current_codex_record_bindings(db, "task-a"))
        assert not list(current_codex_record_bindings(db, "task-b"))


@pytest.mark.parametrize("first,owner_before_peer", list(product(("a", "b"), (False, True))) if FULL else [("a", True)])
def test_codex_interleaved_tasks_keep_only_committed_references(tmp_path, first, owner_before_peer):
    old = start_store(tmp_path, task_id=f"task-{first}")
    store, old_id = old.state, old.ctrl.task_id
    other = start_store(tmp_path, task_id="task-b" if first == "a" else "task-a", state=store)
    owner, committed = None, []
    write = store.write

    def commit(service, wire):
        ref = service.ctrl.record(wire)
        assert service.ctrl.record(wire) == ref
        committed.append((service.ctrl.task_id, ref, wire))
        check_interleaved(store, committed)
        return ref

    try:
        for service in (old, other):
            service.ctrl._bind_connection()
            commit(service, receipt(service, 1))
        wire = receipt(old, 2)
        rolled_back = None

        @contextmanager
        def rollback(**kwargs):
            nonlocal rolled_back
            with write(**kwargs) as db:
                yield db
                row = db.execute("SELECT * FROM codex_evidence WHERE task_id=? ORDER BY event_id DESC LIMIT 1",
                                 (old_id,)).fetchone()
                rolled_back = evidence_ref(row)
                check_interleaved(store, committed)
                raise RuntimeError("interrupt receipt before commit")

        with patch.object(store, "write", rollback), pytest.raises(RuntimeError, match="interrupt receipt"):
            old.ctrl.record(wire)
        check_interleaved(store, committed)
        winner = commit(other, receipt(other, 2))
        replay = commit(old, wire)
        assert rolled_back["event_id"] == winner["event_id"] < replay["event_id"]
        assert rolled_back["sha256"] == replay["sha256"] and rolled_back != winner

        identity = old.ctrl.guard.identity
        old.ctrl.guard.close()
        guard = store.try_task_lock(old_id, identity)
        assert guard is not None
        with store.write() as db:
            db.execute("UPDATE codex_task SET owner_id='new-writer',owner_epoch=2 WHERE task_id=?", (old_id,))
        owner = Service(store, "new-writer", 2, guard, old_id)
        owner.ctrl._bind_connection()
        for old_wire in (wire, receipt(old, 3)):
            with pytest.raises(ToolError) as rejected:
                old.ctrl.record(old_wire)
            assert rejected.value.code == "owner_conflict"
            check_interleaved(store, committed)
        steps = [(owner, 2), (other, 3)]
        for service, seq in steps if owner_before_peer else reversed(steps):
            commit(service, receipt(service, seq))
    finally:
        (owner or old).ctrl.guard.close()
        other.ctrl.guard.close()
        store.close()

    reopened = State(tmp_path / "s")
    try:
        check_interleaved(reopened, committed)
    finally:
        reopened.close()


if __name__ == "__main__":
    run_child(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]))
