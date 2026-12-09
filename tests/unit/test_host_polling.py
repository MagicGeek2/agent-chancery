"""The reminder workers keep polling bounded by the work they own."""

from contextlib import closing
from datetime import datetime, timedelta
from io import BytesIO
import json
import subprocess
import sys
from threading import Thread
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.common import dumps
from chancery.hosts import claude_liveness, codex, codex_end, notifications as reminders, wake_plan, watch
from chancery.hosts.codex_wait import _lease_path
from chancery.state import State, codex_observation
from chancery.state.v026 import OperationRef
from chancery.state.v026_notifications import notifications
from tests.unit.test_a_v026_schema import add_operation


OP = OperationRef("kimi", "task", "operation")
AT = "2026-12-01T00:00:00Z"
WIRE = {"home": "fixture", "sqlite_home": None}
CONTEXT = dumps(WIRE)


@pytest.fixture
def state(tmp_path):
    with closing(State(tmp_path / "state")) as state:
        with state.write() as db:
            db.execute("""
                INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
                VALUES ('task','kimi','project','project','{}',?,'{}'), ('other','kimi','project','project','{}',?,'{}')
            """, (AT, AT))
            db.execute("""
                INSERT INTO operation VALUES ('operation','task','kimi','dispatch','key','fingerprint',
                                              'prompt','digest',?,'{"state":"running"}')
            """, (AT,))
            db.execute("""
                INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version)
                VALUES ('kimi','task','operation',1)
            """)
        yield state


def _audit(db, invocation, *, out="{}", seq=None, operation=OP):
    db.execute("""
        INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,task_id,operation_id,timing_json,output_json)
        VALUES (?,?,'origin','wait',?,?,'{}',?)
    """, (invocation, seq, operation.task_id, operation.operation_id, out))


def _desktop_thread(db, thread, *, wire=WIRE, closed=True):
    context = dumps(wire)
    _audit(db, thread)
    db.execute("INSERT INTO host_subscription VALUES (?,'codex',?,?,'task','operation',?)",
               (thread, thread, thread, dumps({"wire": wire})))
    seq = db.execute("""
        INSERT INTO codex_turn(host_session,host_context,turn_id,phase) VALUES (?,?,'foreground','idle') RETURNING seq
    """, (thread, context)).fetchone()[0]
    transport = db.execute("SELECT * FROM host_subscription WHERE ticket=?", (thread,)).fetchone()
    ticket = reminders.register_direct(db, OP, transport, context, None)
    if closed:
        notifications.set_subscription_state(db, ticket, "closed")
    return seq, ticket


def _worker(state, monkeypatch):
    monkeypatch.setattr(codex, "Wire", lambda _: SimpleNamespace(context=WIRE, identity=lambda: WIRE))
    worker = codex.Codex(state, {})
    monkeypatch.setattr(worker, "_send", lambda *_: pytest.fail("Unexpected queue send"))
    return worker


def test_codex_reconciles_history_once_and_wake_interrupts_idle_wait(state, monkeypatch):
    history = [str(uuid4()) for _ in range(80)]
    new = str(uuid4())
    with state.write() as db:
        for thread in history:
            _desktop_thread(db, thread)
        _desktop_thread(db, str(uuid4()), wire={**WIRE, "home": "different"}, closed=False)
    worker = _worker(state, monkeypatch)
    projected, sent = [], []
    project = codex._thread_events
    current = codex._current_events

    def complete_new_subscription(state, db, sub, at, **kwargs):
        if sub["ticket"] == new:
            return [("completed", "1", {"event": "completed", "task_id": OP.task_id,
                                       "operation_id": OP.operation_id, "turn_id": None,
                                       "state": "completed", "prompt_terminal": True})]
        return current(state, db, sub, at, **kwargs)

    def observe_projection(state, db, thread, context, **kwargs):
        projected.append(thread)
        return project(state, db, thread, context, **kwargs)

    counts = []
    verify, pending = codex._verify_reads, codex_end.pending

    def count_reads(*args, **kwargs):
        counts.append("reads")
        return verify(*args, **kwargs)

    def count_hooks(*args, **kwargs):
        counts.append("hooks")
        return pending(*args, **kwargs)

    monkeypatch.setattr(codex, "_thread_events", observe_projection)
    monkeypatch.setattr(codex, "_current_events", complete_new_subscription)
    monkeypatch.setattr(worker, "_send", lambda *args: sent.append(args))
    monkeypatch.setattr(codex, "_verify_reads", count_reads)
    monkeypatch.setattr(codex_end, "pending", count_hooks)
    delays = []
    wait = worker._change.wait

    def advance(delay):
        delays.append(delay)
        assert len(delays) <= 7, "The new subscription never sent its reminder"
        if len(delays) == 1:
            assert delay is None
            with state.write() as db:
                _desktop_thread(db, new, closed=False)
            worker.wake()
            return wait(0)
        if sent and delay != codex.POLL_SECONDS:
            worker._stop.set()
        return False

    monkeypatch.setattr(worker._change, "wait", advance)
    worker._run()
    assert projected == [*sorted(history), new, new]
    assert counts == ["hooks", "reads"] * len(delays)
    assert delays[0] is None
    assert all(delay == codex.POLL_SECONDS for delay in delays[1:-1])
    [(thread, notice, message)] = sent
    assert thread == new and notice in message
    with state.read() as db:
        assert db.execute("SELECT active FROM host_delivery WHERE notification_id=?", (notice,)).fetchone()[0] == 1


@pytest.mark.parametrize(("event", "phase"), [("Stop", "idle"), ("Interrupt", "interrupted")])
def test_codex_closed_subscription_keeps_late_hook_read_and_unknown_queue_receipt(state, monkeypatch, event, phase):
    late, read, queued = (str(uuid4()) for _ in range(3))
    with state.write() as db:
        late_seq, _ = _desktop_thread(db, late)
        _desktop_thread(db, read)
        queue_seq, ticket = _desktop_thread(db, queued)
        db.execute("UPDATE codex_turn SET phase='busy' WHERE seq=?", (late_seq,))
        db.execute("INSERT INTO host_event VALUES (?,'completed','1','{}','{}',NULL,NULL)", (read,))
        _audit(db, "read", seq=1, out=dumps({
            "client_info": {"name": "codex-mcp-client"}, "client_meta": {"threadId": read},
            "host_observations": [[read, "completed", "1"]], "flushed": True,
            "frame_bytes": 128, "bytes_written": 128,
        }))
        event_id = notifications.publish(db, {
            "binding": {"provider": "kimi", "task_id": "task", "operation_id": "operation"},
            "kind": "completed", "revision": "fixture", "recorded_at": AT, "facts": {},
        })
        db.execute("""
            INSERT INTO v026_delivery(notification_id,ticket,event_id,provider,task_id,operation_id,state,claim_json)
            VALUES ('shared',?,?,'kimi','task','operation','claimed','{"token":"queued"}')
        """, (ticket, event_id))
        db.execute("""
            INSERT INTO host_delivery VALUES ('queued','codex',?,1,'unknown',NULL,?,?,
                '{"shared_deliveries":["shared"],"source":"queue","reason":"queue_send_unconfirmed"}')
        """, (queued, queue_seq, codex.monotonic_ns() - codex.QUEUE_GRACE_NS - 1))
    boundary = {"event": event, "turn_id": "foreground", "seq": late_seq, "stop_hook_active": False}
    worker = _worker(state, monkeypatch)
    with codex_end.record(state, late, CONTEXT, boundary) as path:
        assert worker._poll()
        assert path.exists()
    assert worker._poll()
    assert not path.exists()
    with state.read() as db:
        assert db.execute("SELECT phase FROM codex_turn WHERE seq=?", (late_seq,)).fetchone()[0] == phase
        assert json.loads(db.execute("SELECT consumption_json FROM host_event").fetchone()[0])["invocation_id"] == "read"
        assert db.execute("SELECT state FROM v026_delivery WHERE notification_id='shared'").fetchone()[0] == "delivery_unknown"
        assert db.execute("SELECT active FROM host_delivery WHERE notification_id='queued'").fetchone()[0] == 1


def test_codex_idle_worker_checks_unknown_queue_receipt_at_its_deadline(state, monkeypatch):
    with state.write() as db:
        context = {"provider": OP.provider, "task_id": OP.task_id, "operation_id": OP.operation_id}
        event = notifications.publish(db, {"binding": context, "kind": "completed", "revision": "fixture",
                                           "recorded_at": AT, "facts": {}})
        for status in ("host_received", "delivery_unknown"):
            thread = str(uuid4())
            turn, ticket = _desktop_thread(db, thread)
            db.execute("""
                UPDATE v026_delivery SET state=?,claim_json='{"token":"queued"}' WHERE ticket=? AND event_id=?
            """, (status, ticket, event))
    worker = _worker(state, monkeypatch)
    clock, delays = 2 * codex.QUEUE_GRACE_NS, []
    monkeypatch.setattr(codex, "monotonic_ns", lambda: clock)
    monkeypatch.setattr(codex, "monotonic", lambda: clock / 1e9)

    def advance(delay):
        nonlocal clock
        delays.append(delay)
        assert len(delays) <= 4
        if len(delays) == 1:
            assert delay is None
            with state.write() as db:
                db.execute("""
                    INSERT INTO host_delivery VALUES ('queued','codex',?,1,'unknown',NULL,?,?,'{"source":"queue"}')
                """, (thread, turn, clock))
            worker.wake()
        elif delay is None:
            worker._stop.set()
        else:
            clock += round(delay * 1_000_000_000)
        return False

    monkeypatch.setattr(worker._change, "wait", advance)
    worker._run()
    assert delays[0] is delays[-1] is None
    assert delays[1:-1] == pytest.approx([(codex.QUEUE_GRACE_NS + 1) / 1e9, codex.POLL_SECONDS])
    with state.read() as db:
        evidence = db.execute("SELECT evidence_json FROM host_delivery WHERE notification_id='queued'").fetchone()[0]
        assert json.loads(evidence)["receipt_unconfirmed"] is True


@pytest.mark.parametrize("lease", ["host_wait", "end_hook"])
def test_codex_rechecks_after_a_lock_holder_crashes_without_a_hint(state, monkeypatch, lease):
    thread, connection = str(uuid4()), str(uuid4())
    with state.write() as db:
        seq, _ = _desktop_thread(db, thread, closed=False)
        if lease == "host_wait":
            db.execute("INSERT INTO host_wait VALUES(?,?,?,?)", ("invocation", OP.task_id, thread, connection))
    path = (_lease_path(state, connection) if lease == "host_wait" else
            state.root / "locks" / (codex_end._prefix(state, thread, CONTEXT) + uuid4().hex))
    path.write_text(dumps({"seq": seq, "event": "Interrupt", "turn_id": "foreground"}))
    path.chmod(0o600)
    worker = _worker(state, monkeypatch)
    code = "import fcntl,os,sys; f= open(sys.argv[1], 'r+'); fcntl.flock(f, fcntl.LOCK_EX); os.write(1,b'1'); os.read(0,1); os._exit(23)"
    with subprocess.Popen([sys.executable, "-c", code, str(path)], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as holder, closing(state._connect(read_only=True)) as revision:
        try:
            assert holder.stdout.read(1) == b"1"
            stamp = path.parent.stat().st_mtime_ns
            version = revision.execute("PRAGMA data_version").fetchone()[0]
            delays = []

            def advance(delay):
                delays.append(delay)
                if len(delays) == 1:
                    assert 0 < delay <= codex.WAIT_LEASE_RECHECK_SECONDS
                    holder.stdin.close()
                    assert holder.wait(timeout=2) == 23
                    assert path.parent.stat().st_mtime_ns == stamp
                    assert revision.execute("PRAGMA data_version").fetchone()[0] == version
                    assert not worker._change.is_set()
                else:
                    worker._stop.set()
                return False

            monkeypatch.setattr(worker._change, "wait", advance)
            worker._run()
            assert len(delays) == 2
        finally:
            if holder.poll() is None:
                holder.kill()
    assert not path.exists()
    with state.read() as db:
        if lease == "host_wait":
            assert db.execute("SELECT count(*) FROM host_wait").fetchone()[0] == 0
        else:
            assert db.execute("SELECT phase FROM codex_turn WHERE seq=?", (seq,)).fetchone()[0] == "interrupted"


def test_claude_monitor_stop_unsubscribes_after_the_thread_exits(state, monkeypatch):
    monitor = claude_liveness.Monitor(state, "fixture")
    monitor.stop()
    monitor = claude_liveness.Monitor(state, "fixture")
    monkeypatch.setattr(monitor, "_thread", Thread(target=lambda: None))
    monitor.start()
    monitor._thread.join(1)
    assert monitor._wake.set in state.changes._callbacks and not monitor._thread.is_alive()
    monitor.stop()
    monitor.stop()
    assert monitor._unsubscribe is None and monitor._wake.set not in state.changes._callbacks


def _agy_ticket(db, operation=OP):
    _audit(db, "agy", operation=operation)
    context = dumps({"owner": "fixture", "session": "conversation"})
    ticket = notifications.subscribe(db, operation, {
        "host": "agy", "recipient_key": "agy", "channel": "event_wake", "connection_id": "origin",
        "origin_invocation_id": "agy", "host_context": context, "progress_interval_seconds": 300,
    })
    notifications.claim_subscription(db, ticket, {"host": "agy", "host_session": "conversation", "host_context": context})
    if operation == OP:
        db.execute("UPDATE task SET current_operation_id='operation',active_operation_id='operation' WHERE task_id='task'")
    return ticket


def test_agy_rechecks_origin_before_claiming_shutdown_notice(state):
    with state.write() as db:
        ticket = _agy_ticket(db)
        ended = {"state": "interrupted", "observation_end_basis": {
            "local_end": {"reason": "controller_stopped", "recorded_at": AT},
        }}
        db.execute("UPDATE operation SET outcome_json=? WHERE operation_id=?", (dumps(ended), OP.operation_id))

    alive = iter([True, False])
    output = BytesIO()
    assert watch._observe(state, ticket, OP, output, host="agy", deadline=watch.monotonic() + 3,
                          origin_alive=lambda: next(alive)) == 0
    assert json.loads(output.getvalue())["state"] == "watch_origin_closed"
    with state.read() as db:
        assert not db.execute("SELECT 1 FROM v026_delivery WHERE ticket=?", (ticket,)).fetchall()


def test_agy_delivers_codex_answer_pending_at_the_due_time_without_writes(state, monkeypatch):
    operation = OperationRef("codex", "codex-task", "codex-operation")
    with state.write() as db:
        add_operation(db, {"provider": "codex", "task_id": operation.task_id, "operation_id": operation.operation_id,
                           "request_key": "codex", "prompt_action_id": "codex-prompt"}, version=1)
        db.execute("UPDATE codex_operation SET outcome_json=? WHERE operation_id=?",
                   (dumps({"state": "completed"}), operation.operation_id))
        db.execute("INSERT INTO codex_connection VALUES('connection',?,1,?)", (operation.task_id, AT))
        db.execute("""
            INSERT INTO codex_task_turn(turn_id,task_id,operation_id,client_user_message_id,connection_id,
                session_prompt_seq,native_binding_json,terminal_kind,terminal_at,terminal_seq,outcome_json,
                answer_characters,answer_sha256)
            VALUES('turn',?,?,'user','connection',1,'{}','native_stop',?,1,'{"stop_reason":"completed"}',0,'')
        """, (operation.task_id, operation.operation_id, AT))
        ticket = _agy_ticket(db, operation)
    elapsed, delays = 0, []
    start = datetime.fromisoformat(AT) + timedelta(seconds=codex_observation.BACKGROUND_SECONDS - .9)

    def advance(seconds):
        nonlocal elapsed
        delays.append(seconds)
        elapsed = round(elapsed + seconds, 8)

    monkeypatch.setattr(watch, "monotonic", lambda: elapsed)
    monkeypatch.setattr(watch, "Event", lambda: SimpleNamespace(set=lambda: None, clear=lambda: None, wait=advance))
    monkeypatch.setattr(wake_plan, "now", lambda: start + timedelta(seconds=elapsed))
    monkeypatch.setattr(codex_observation, "time", lambda: wake_plan.now().timestamp())
    output = BytesIO()
    assert watch._observe(state, ticket, operation, output, host="agy", deadline=1, origin_alive=lambda: True) == 0
    assert delays == pytest.approx([.9])
    frame = json.loads(output.getvalue())
    assert frame["event"] == "completed" and frame["answer_pending"] and not frame["final"]
    assert frame["final_reason"] == "native_final_answer_missing"
    assert frame["ref"] == {"task_id": operation.task_id, "operation_id": operation.operation_id, "turn_id": "turn"}
    with state.read() as db:
        assert db.execute("SELECT state FROM v026_delivery WHERE ticket=?", (ticket,)).fetchone()[0] == "host_received"


@pytest.mark.parametrize("end", ["origin", "deadline", "progress", "recovery"])
def test_agy_projects_only_at_local_changes_and_due_times_during_unrelated_writes(state, monkeypatch, end):
    with state.write() as db:
        ticket = _agy_ticket(db)
        if end == "progress":
            db.execute("INSERT INTO native_session VALUES ('session','task','kimi','home','native','logs','{}')")
            db.execute("INSERT INTO attachment VALUES ('origin','task',1,'home','session',?,'{}')", (AT,))
            facts = {"native_start_evidence": {"kind": "started"},
                     "wake_activity": {"seq": 1, "stamp": AT, "running_tools": False, "phase": "model"}}
            db.execute("""
                INSERT INTO turn VALUES ('turn','task','operation','session','origin',1,'1','{}',
                                         NULL,NULL,NULL,?,0,'')
            """, (dumps(facts),))
    elapsed, delays, projections = 0, [], []
    start = datetime.fromisoformat(AT) + timedelta(seconds=299.1 if end == "progress" else 0)
    current = reminders.current

    def project(*args, **kwargs):
        projections.append(elapsed)
        return current(*args, **kwargs)

    def advance(seconds):
        nonlocal elapsed
        delays.append(seconds)
        elapsed = round(elapsed + seconds, 8)
        with state.write() as db:
            db.execute("UPDATE task SET revision=revision+1 WHERE task_id='other'")
            if end == "origin" and len(delays) == 2:
                db.execute("UPDATE task SET revision=revision+1 WHERE task_id='task'")

    monkeypatch.setattr(watch, "monotonic", lambda: elapsed)
    monkeypatch.setattr(watch, "Event", lambda: SimpleNamespace(set=lambda: None, clear=lambda: None, wait=advance))
    monkeypatch.setattr(wake_plan, "now", lambda: start + timedelta(seconds=elapsed))
    monkeypatch.setattr(reminders, "current", project)
    if end == "recovery":
        monkeypatch.setattr(reminders, "operation_recovery", lambda *_:
                            {"state": "in_progress", "reason": "recovery_in_progress"} if elapsed >= .65 else None)
    output = BytesIO()
    deadline = 3.25 if end == "deadline" else 3
    assert watch._observe(state, ticket, OP, output, host="agy", deadline=deadline,
                          origin_alive=lambda: end != "origin" or len(delays) < 3) == 0
    frame = json.loads(output.getvalue())
    if end == "origin":
        assert frame["state"] == "watch_origin_closed"
        assert delays == pytest.approx([1, 1, 1])
        assert projections == [0, 2]
    elif end == "deadline":
        assert frame["state"] == "no_new_event"
        assert delays == pytest.approx([1, 1, 1, .25])
        assert projections == [0]
    else:
        assert frame["event"] == "progress"
        assert projections[0] == 0
        if end == "progress":
            assert delays == pytest.approx([.9])
            assert set(projections[1:]) == {.9}
        else:
            assert frame["state"] == "recovery_in_progress"
            assert delays == pytest.approx([1])
            assert set(projections[1:]) == {1}
        with state.read() as db:
            assert db.execute("SELECT state FROM v026_delivery WHERE ticket=?", (ticket,)).fetchone()[0] == "host_received"
