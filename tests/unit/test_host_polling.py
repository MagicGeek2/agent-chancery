"""Exercise the Mode B reminder workers across their persisted wake and lease boundaries."""

from datetime import UTC, datetime, timedelta
from io import BytesIO
import json
import subprocess
import sys
from threading import Event
from time import monotonic
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.common import fingerprint
from chancery.hosts import agy, codex_end, modeb_claude, modeb_codex, modeb_watch, wake_plan
from chancery.hosts.modeb import scope
from chancery.state.modeb_store import NativeBinding, RecipientProof, ReserveRequest, TerminalEvidence
from chancery.state.types import AdmissionKey
from tests.unit.test_modeb_hosts import _reserve, _result, _subscribe, _terminal, state as state
from tests.unit.test_modeb_watch import ENV, OWNER, _pending_ticket


WIRE = {"home": "fixture", "sqlite_home": None}
CONTEXT = fingerprint(WIRE)


def _worker(state, monkeypatch, sent=None):
    def send(thread, instruction, deadline):
        assert sent is not None, "unexpected queue send"
        sent.append((thread, instruction, deadline))
        return {"state": "queued", "queue_message_id": str(uuid4())}

    monkeypatch.setattr(modeb_codex, "Wire", lambda _: SimpleNamespace(context=WIRE, enqueue=send))
    return modeb_codex.Observer(state, {})


def _work_thread(state, thread, *, context=CONTEXT, active=True):
    op = _terminal(state, thread, answer=None)
    ticket = _subscribe(state, op, thread, context)
    with state.write() as tx:
        modeb_codex._store_turn(tx, f"turn/{thread}/{context}/1", "idle", "foreground")
        if not active:
            tx._db.execute("UPDATE subscription SET state='closed' WHERE ticket=?", (ticket,))
    return op, ticket


def test_codex_reconciles_history_once_and_wake_interrupts_idle_wait(state, monkeypatch):
    for _ in range(4):
        _work_thread(state, str(uuid4()), active=False)
    _work_thread(state, str(uuid4()), context="other-home")
    outgoing = []
    worker = _worker(state, monkeypatch, outgoing)
    thread, projections, delays = str(uuid4()), [], []
    deliver = modeb_codex._deliver

    def sample(state, host, context, **options):
        projections.append(host)
        return deliver(state, host, context, **options)

    def advance(delay):
        delays.append(delay)
        if len(delays) == 1:
            assert delay is None
            _work_thread(state, thread)
        elif outgoing:
            worker._stop.set()
        return False

    monkeypatch.setattr(modeb_codex, "_deliver", sample)
    monkeypatch.setattr(worker._wake, "wait", advance)
    worker._run()
    assert projections == [thread] and len(outgoing) == 1
    assert outgoing[0][0] == thread and "notification_id" in outgoing[0][1]


@pytest.mark.parametrize(("event", "phase"), [("Stop", "idle"), ("Interrupt", "interrupted")])
def test_codex_closed_subscription_keeps_late_hook_read_and_unknown_queue_receipt(state, event, phase):
    thread = str(uuid4())
    _, ticket = _work_thread(state, thread, active=False)
    with state.write() as tx:
        modeb_codex._store_turn(tx, f"turn/{thread}/{CONTEXT}/1", "busy", "foreground")
    boundary = {"event": event, "turn_id": "foreground", "seq": 1, "stop_hook_active": False}
    with codex_end.record(state, thread, CONTEXT, boundary) as path:
        leased = []
        modeb_codex.recover_ends(state, leased=leased)
        assert leased == [path] and path.exists()
    modeb_codex.recover_ends(state)
    assert not path.exists()
    with state.read() as db:
        assert modeb_codex._turn(db, state, thread, CONTEXT)[2] == phase
        assert db.execute("SELECT state FROM subscription WHERE ticket=?", (ticket,)).fetchone()[0] == "closed"
        assert db.execute("SELECT count(*) FROM call_audit WHERE tool IN ('codex_stop','codex_interrupt')").fetchone()[0] == 1


def test_codex_idle_worker_checks_unknown_queue_receipt_at_its_deadline(state, monkeypatch):
    thread = str(uuid4())
    _, ticket = _work_thread(state, thread)
    notice = _result(state, ticket)["completed"][2]
    group = uuid4().hex
    lease = state.leases.try_acquire("host", f"delivery:{notice}")
    assert lease is not None
    try:
        with state.write() as tx:
            assert state.notification_store.claim_delivery(
                tx, notice, RecipientProof("codex", f"host:{thread}", thread, CONTEXT), lease=lease,
            )
            tx.put_meta("host", f"notice-group/{group}", {
                "v": 1, "install_epoch": state.generation.install_epoch, "host": "codex", "session": thread,
                "context": CONTEXT, "events": [notice],
            })
            tx.put_meta("host", modeb_codex._active_key(thread, CONTEXT), {
                "v": 1, "install_epoch": state.generation.install_epoch, "group_id": group,
            })
        worker = _worker(state, monkeypatch)
        delays = []

        def advance(delay):
            delays.append(delay)
            if len(delays) == 1:
                assert delay == modeb_codex.POLL_SECONDS
                lease.release(defer_cleanup=True)
            else:
                worker._stop.set()
            return False

        monkeypatch.setattr(worker._wake, "wait", advance)
        worker._run()
        assert delays == [modeb_codex.POLL_SECONDS, None]
        assert _result(state, ticket)["completed"][0] == "delivery_unknown"
    finally:
        lease.release()


@pytest.mark.parametrize("kind", ["host_wait", "end_hook"])
def test_codex_rechecks_after_a_lock_holder_crashes_without_a_hint(state, monkeypatch, kind):
    thread = str(uuid4())
    op, _ = _work_thread(state, thread)
    worker = _worker(state, monkeypatch, [])
    code = """
import os, sys
from contextlib import ExitStack
from chancery.hosts import codex_end
from chancery.state.modeb_audit import ModeBAuditLog, wait_facts, wait_lease_key
from chancery.state.modeb_store import ModeBState
root, kind, thread, context, task = sys.argv[1:]
with ModeBState.open(root) as state, ExitStack() as stack:
    if kind == 'end_hook':
        stack.enter_context(codex_end.record(state, thread, context, {
            "event": "Interrupt", "turn_id": "foreground", "seq": 1,
        }))
    else:
        log = ModeBAuditLog(state)
        lease = stack.enter_context(state.leases.try_acquire("host", wait_lease_key(log.connection_id)))
        with state.write(notify=False) as tx:
            tx.put_meta("host", "wait/fixture", wait_facts(state, log.connection_id, thread, context, [task], lease))
    os.write(1,b'1')
    os.read(0,1)
    os._exit(23)
"""
    with subprocess.Popen([sys.executable, "-B", "-c", code, str(state.root), kind, thread, CONTEXT, op.task_id],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as holder:
        try:
            assert holder.stdout.read(1) == b"1"
            delays = []

            def advance(delay):
                delays.append(delay)
                if len(delays) == 1:
                    assert delay == modeb_codex.POLL_SECONDS
                    holder.stdin.close()
                    assert holder.wait(timeout=2) == 23
                else:
                    worker._stop.set()
                return False

            monkeypatch.setattr(worker._wake, "wait", advance)
            worker._run()
            assert len(delays) == 2
        finally:
            if holder.poll() is None:
                holder.kill()
    with state.read() as db:
        if kind == "end_hook":
            assert modeb_codex._turn(db, state, thread, CONTEXT)[2] == "interrupted"
        else:
            assert db.execute("SELECT 1 FROM state_meta WHERE ns='host' AND k='wait/fixture'").fetchone() is None


def test_host_observer_stop_unsubscribes_after_the_thread_exits(state, monkeypatch):
    monitor = _worker(state, monkeypatch)
    monitor.stop()
    monitor = _worker(state, monkeypatch)
    monitor.start()
    assert monitor._worker.is_alive()
    monitor.stop()
    monitor.stop()
    assert monitor._unsubscribe is None and not monitor._worker.is_alive()


def test_claude_hook_unsubscribes_after_finishing(state, monkeypatch):
    from contextlib import contextmanager

    read = state.read

    @contextmanager
    def witness():
        assert state.changes._callbacks
        with read() as db:
            yield db

    monkeypatch.setattr(state, "read", witness)
    assert modeb_claude._observe(state, str(uuid4()), BytesIO(), deadline=monotonic() + 1, hook_event="Stop") == 0
    assert not state.changes._callbacks


def test_agy_delivers_codex_answer_pending_at_the_due_time_without_external_writes(state, monkeypatch):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    op = state.admission_store.reserve(ReserveRequest(
        AdmissionKey("codex", "dispatch", "due-answer", fingerprint("due-answer"), 1), "workspace", "project", "ask",
    )).ref
    with state.leases.try_acquire("task", op.task_id, owner_id="writer") as lease, state.write() as tx:
        owner = tx.claim_owner(op.task_id, 0, lease=lease)
        native = NativeBinding("profile", str(uuid4()), "native", owner.epoch, 1, "native-turn")
        op = tx.bind_turn(op, native, {}, lease=lease)
        tx.record_terminal(op, TerminalEvidence("completed", native, {"reason": "completed"}), defer_completion=True)
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        ticket = _pending_ticket(state, op, "agy", origin)
        bound, live = modeb_watch._bind(state, ticket, "proof", ENV)
        with state.read() as db:
            terminal_us = db.execute("SELECT terminal_us FROM turn WHERE turn_id=?", (op.turn_id,)).fetchone()[0]
        start = datetime.fromtimestamp(terminal_us / 1_000_000, UTC) + timedelta(seconds=wake_plan.ANSWER_WAIT_SECONDS - .9)
        elapsed, delays = 0, []

        def advance(seconds):
            nonlocal elapsed
            delays.append(seconds)
            elapsed += seconds

        monkeypatch.setattr(modeb_watch, "monotonic", lambda: elapsed)
        monkeypatch.setattr(wake_plan, "now", lambda: start + timedelta(seconds=elapsed))
        output = BytesIO()
        wake = SimpleNamespace(wait=advance, clear=lambda: None)
        assert modeb_watch._observe(state, bound, output, wake, 1, live)[0] == 0
        assert delays == pytest.approx([.9])
        frame = json.loads(output.getvalue())
        assert frame["event"] == "completed" and frame["answer_pending"] and not frame["final"]
        assert frame["final_reason"] == "native_final_answer_missing" and frame["ref"]["turn_id"] == op.turn_id
        assert _result(state, ticket)["completed"][0] == "host_received"


def test_agy_rechecks_origin_before_claiming_shutdown_notice(state, monkeypatch):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    op = _reserve(state, "origin-closed")
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        ticket = _pending_ticket(state, op, "agy", origin)
        bound, _ = modeb_watch._bind(state, ticket, "proof", ENV)
        with state.write() as tx:
            state.notification_store.publish_event(tx, scope(bound), "observation_ended", "original", {})
        alive = iter([True, False])
        outcome, _ = modeb_watch._observe(state, bound, BytesIO(), Event(), monotonic() + 1,
                                         origin_alive=lambda: next(alive))
        assert outcome == "watch_origin_closed"
        assert _result(state, ticket)["observation_ended"][0] == "pending"


@pytest.mark.parametrize("end", ["origin", "deadline", "progress", "recovery"])
def test_agy_projects_only_at_local_changes_and_due_times_during_unrelated_writes(state, monkeypatch, end):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    op = _reserve(state, "original")
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        ticket = _pending_ticket(state, op, "agy", origin)
        bound, original_alive = modeb_watch._bind(state, ticket, "proof", ENV)
        elapsed, delays = 0, []

        def advance(seconds):
            nonlocal elapsed
            delays.append(seconds)
            elapsed += seconds
            with state.write() as tx:
                tx.put_meta("collector", "config", {"v": 1, "enabled": len(delays) % 2 == 1})
                if end in ("progress", "recovery") and len(delays) == 1:
                    key = "progress" if end == "progress" else "observation_ended"
                    state.notification_store.publish_event(tx, op, key, "local-change", {})

        monkeypatch.setattr(modeb_watch, "monotonic", lambda: elapsed)
        output = BytesIO()
        wake = SimpleNamespace(clear=lambda: None, wait=advance)
        outcome, _ = modeb_watch._observe(
            state, bound, output, wake, 3.25,
            origin_alive=lambda: original_alive() and (end != "origin" or len(delays) < 3),
        )
        if end == "origin":
            assert outcome == "watch_origin_closed" and delays == [1, 1, 1]
        elif end == "deadline":
            assert outcome == "no_new_event" and delays == [1, 1, 1, .25]
        else:
            assert outcome == 0 and delays == [1]
            frame = json.loads(output.getvalue())
            assert frame["event"] == ("progress" if end == "progress" else "observation_ended")
            assert frame["ref"]["operation_id"] == op.operation_id
