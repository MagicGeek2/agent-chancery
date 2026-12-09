"""Indexed task pages and repeated snapshots through the actual task service."""

from contextlib import closing, contextmanager, nullcontext
from datetime import datetime, timedelta
import sqlite3
from types import SimpleNamespace

import pytest

from chancery.api.caller_sessions import bind_task
from chancery.common import ToolError, dumps
from chancery.state import State
from chancery.tasks import TaskService, reads
from chancery.tasks import codex_controller
from chancery.tasks.codex import RECEIVE_DRAIN_TIMEOUT, ReceiveWriteBusy
from chancery.tasks.records import operation_row
import chancery.tasks as task_service
from tests.unit.test_a_v026_schema import OBSERVED_AT, add_operation


def audit(connection="mine"):
    return SimpleNamespace(log=SimpleNamespace(connection_id=connection), claude_process_session_id=None,
                           claude_hook_session_id=None, bind=lambda **_: None, measure=lambda _: nullcontext())


def seed(db, name, provider="kimi", *, state="running", capacity="held", caller="mine"):
    task, op, action = f"task-{name}", f"op-{name}", f"action-{name}"
    add_operation(db, {"provider": provider, "task_id": task, "operation_id": op,
                       "request_key": name, "prompt_action_id": action, "prompt_phase": "sent"}, version=1)
    prefix = "codex_" if provider == "codex" else ""
    db.execute(f"UPDATE {prefix}operation SET outcome_json=? WHERE operation_id=?", (dumps({"state": state}), op))
    db.execute(f"UPDATE {prefix}task SET current_operation_id=? WHERE task_id=?", (op, task))
    if provider == "kimi":
        db.execute("""UPDATE task SET startup_json='{"kimi_permission_mode":"yolo"}' WHERE task_id=?""", (task,))
    if provider == "codex":
        db.execute("UPDATE codex_task SET legacy_seq=(SELECT coalesce(max(seq),0) FROM task) WHERE task_id=?", (task,))
    release = (OBSERVED_AT, "native_terminal", "{}") if capacity == "released" else (None, None, None)
    db.execute("INSERT INTO v026_capacity VALUES(?,?,?,?,?,?,?,?)", (provider, task, op, OBSERVED_AT, capacity, *release))
    bind_task(db, audit(caller), task)
    return task, op


def attach(db, task, op, provider="kimi"):
    db.execute("INSERT INTO native_session VALUES('session',?,?,'home','native','log','{}')", (task, provider))
    db.execute("INSERT INTO attachment VALUES('connection',?,0,'home','session',?,'{}')", (task, OBSERVED_AT))
    db.execute("""INSERT INTO turn VALUES('turn',?,?,'session','connection',1,'1','{}',
                                         NULL,NULL,NULL,'{}',0,'no-answer')""", (task, op))


def callback(db, task, op, kind="question"):
    body = {"kind": kind, "native_record_ref": {}, "params": {"question": "Choose a value"}}
    method = "session/request_permission" if kind != "question" else "question"
    db.execute("INSERT INTO interaction VALUES('callback',?,?,'turn','2',?,1,?,'pending')",
               (task, op, method, dumps(body)))


@pytest.fixture
def service(tmp_path, monkeypatch):
    with closing(State(tmp_path / "state")) as state:
        monkeypatch.setattr(TaskService, "_check_native_program", lambda *_: None)
        routes = {provider: object() for provider in ("kimi", "agy", "dsh", "codex")}
        with closing(TaskService(state, {"agent_routes": routes})) as service:
            yield service


@pytest.mark.parametrize("kind", ["question", "permission"])
def test_active_filter_pages_original_held_operations_and_scopes(service, kind):
    with service.state.write() as db:
        task, op = seed(db, "old-question")
        attach(db, task, op)
        callback(db, task, op, kind)
        # A historical held operation must be returned under its own reference.
        db.execute("""
            INSERT INTO operation
            SELECT 'op-newer',task_id,provider,'followup','newer',fingerprint,prompt_text,prompt_sha256,accepted_at,
                   '{"state":"completed"}' FROM operation WHERE operation_id=?
        """, (op,))
        db.execute("""
            INSERT INTO action SELECT 'action-newer',task_id,'op-newer',NULL,NULL,kind,'prompt:op-newer',
                attempt_no,fingerprint,target_json,receipt_json,phase FROM action WHERE operation_id=?
        """, (op,))
        db.execute("UPDATE task SET current_operation_id='op-newer' WHERE task_id=?", (task,))
        seed(db, "held-unknown", capacity="held_unknown", state="unknown")
        seed(db, "other-caller", caller="other")
        seed(db, "dsh", "dsh")
        seed(db, "codex", "codex")
        for number in range(36):
            seed(db, f"finished-{number}", state="completed", capacity="released")

    default = reads.tasks_page(service)
    assert len(default["tasks"]) == 20 and all(row["task_id"].startswith("task-finished-") for row in default["tasks"])
    assert all("attention" not in row for row in default["tasks"])
    active = reads.tasks_page(service, state_filter="active")
    assert [row["operation_id"] for row in active["tasks"]] == [
        "op-codex", "op-dsh", "op-other-caller", "op-held-unknown", op,
    ]
    historical = active["tasks"][-1]
    assert historical["pending_requests_limitation"] == "original_native_connection_unobservable"
    assert historical["attention"] == {"category": "observation_unknown", "reason": historical["pending_requests_limitation"]}

    opts = {"provider": "kimi", "scope": "mine", "state_filter": "active", "limit": 1, "audit": audit()}
    first = reads.tasks_page(service, **opts)
    assert first["scope_basis"] == "connection"
    assert first["tasks"][0]["attention"] == {"category": "send_unconfirmed", "reason": "native_prompt_send_unknown"}
    cursor = first["next_cursor"]
    second = reads.tasks_page(service, cursor=cursor, **opts)
    assert [row["operation_id"] for row in second["tasks"]] == [op]
    assert second["next_cursor"] is None
    first_summary = reads.tasks_page(service, view="summary", **opts)
    assert first_summary["next_cursor"] == cursor and first_summary["scope_basis"] == first["scope_basis"]
    assert first_summary["tasks"][0]["attention"] == first["tasks"][0]["attention"]
    second_summary = reads.tasks_page(service, cursor=cursor, view="summary", **opts)
    assert second_summary["tasks"][0]["operation_id"] == op and second_summary["next_cursor"] is None
    for mismatch in ({"provider": "dsh"}, {"scope": "all"}, {"audit": audit("other")}, {"state_filter": "all"}):
        with pytest.raises(ToolError) as refused:
            reads.tasks_page(service, cursor=cursor, **(opts | mismatch))
        assert refused.value.code == "invalid_cursor"


def test_active_attention_waits_until_the_native_projection_is_current(service):
    with service.state.write() as db:
        task, op = seed(db, "waiting")
        attach(db, task, op)
        callback(db, task, op)
    control = SimpleNamespace(epoch=0, connection="connection", session_key="session", session="native",
                              eof=False, stopping=False, caught_up=False)
    control._caught_up = lambda **_: control.caught_up
    service._controllers[task] = control
    try:
        [lagging] = reads.tasks_page(service, state_filter="active")["tasks"]
        assert lagging["pending_requests_limitation"] == "native_projection_pending"
        assert lagging["attention"] == {"category": "observation_unknown", "reason": "native_projection_pending"}
        control.caught_up = True
        [observed] = reads.tasks_page(service, state_filter="active")["tasks"]
        assert observed["attention"] == {"category": "waiting_for_user", "reason": "pending_native_question"}
        [summary] = reads.tasks_page(service, view="summary")["tasks"]
        assert summary["attention"] == observed["attention"] and summary["state"] == observed["state"]
        assert summary["duration_seconds"] >= 0
        with service.state.write() as db:
            db.execute("""UPDATE v026_capacity SET state='released',released_at=?,release_basis='not_sent',
                          release_evidence_json='{}' WHERE operation_id=?""", (OBSERVED_AT, op))
        [summary] = reads.tasks_page(service, view="summary")["tasks"]
        assert summary["attention"] == observed["attention"]
        assert summary["duration_seconds"] is None
        assert reads.tasks_page(service, view="summary", state_filter="active")["tasks"] == []
    finally:
        service._controllers.pop(task)


@pytest.mark.parametrize("pending_projection", [False, True], ids=["terminal-deadline", "projection-retry"])
def test_codex_reader_retires_without_another_frame_or_state_change(service, monkeypatch, pending_projection):
    with service.state.write() as db:
        task, _ = seed(db, "codex-reader", "codex")
        db.execute("UPDATE codex_task SET owner_id=?,owner_epoch=1 WHERE task_id=?", (service.instance_id, task))
    controller = codex_controller.CodexController(service, task, None, epoch=1)
    now = [100.0]
    waits, attempts = [], []

    def idle_poll(delay, *, interrupt):
        expected = .05 if pending_projection else RECEIVE_DRAIN_TIMEOUT
        assert delay == pytest.approx(expected)
        assert not interrupt()
        waits.append(delay)
        now[0] += expected

    @contextmanager
    def event_write():
        attempts.append(True)
        if len(attempts) == 1:
            raise ReceiveWriteBusy("fixture busy")
        with service.state.write() as db:
            yield db

    monkeypatch.setattr(codex_controller, "monotonic", lambda: now[0])
    monkeypatch.setattr(controller, "_record_receive_observation", lambda _: None)
    monkeypatch.setattr(controller, "_close_driver", lambda: setattr(controller, "driver", None))
    monkeypatch.setattr(controller, "_event_write", event_write)
    monkeypatch.setattr(controller, "_storage_write", service.state.write)
    controller.read_only = True
    class IdleDriver:
        active_turn = None
        recovered_turn = None if pending_projection else "original"

        poll = staticmethod(idle_poll)
        observing_steers = staticmethod(lambda: False)

    controller.driver = IdleDriver()
    if pending_projection:
        controller._native_projection_pending = True
        controller._run_driver(lambda: None)
        assert controller._native_projection_pending
    controller._retire_reader_if_done()
    assert controller.driver is not None
    controller._poll()
    assert len(waits) == 1 and controller.driver is None and not controller._native_projection_pending
    assert len(attempts) == (2 if pending_projection else 0)


def seed_historical_acp(service, provider, *, terminal):
    with service.state.write() as db:
        task, op = seed(db, "historical", provider, state="completed" if terminal else "running",
                        capacity="released" if terminal else "held")
        attach(db, task, op, provider)
        if terminal:
            db.execute("""UPDATE turn SET terminal_kind='native_stop',terminal_at=?,outcome_json=?
                          WHERE operation_id=?""", (OBSERVED_AT, dumps({"stop_reason": "end_turn"}), op))
        db.execute("""
            INSERT INTO operation
            SELECT 'op-current',task_id,provider,'followup','current',fingerprint,prompt_text,prompt_sha256,accepted_at,
                   '{"state":"running"}' FROM operation WHERE operation_id=?
        """, (op,))
        db.execute("""
            INSERT INTO action SELECT 'action-current',task_id,'op-current',NULL,NULL,kind,'prompt:op-current',
                attempt_no,fingerprint,target_json,receipt_json,phase FROM action WHERE operation_id=?
        """, (op,))
        db.execute("INSERT INTO attachment VALUES('connection-current',?,1,'home','session',?,'{}')",
                   (task, OBSERVED_AT))
        db.execute("""INSERT INTO turn VALUES('turn-current',?,'op-current','session','connection-current',2,'2','{}',
                                              NULL,NULL,NULL,'{}',0,'no-answer')""", (task,))
        db.execute("UPDATE task SET current_operation_id='op-current',owner_epoch=1 WHERE task_id=?", (task,))
    return {"task_id": task, "operation_id": op, "turn_id": "turn"}


@pytest.mark.parametrize("provider", ["kimi", "agy"])
def test_historical_terminal_acp_pending_requests_ignore_current_projection_lag(service, monkeypatch, provider):
    ref = seed_historical_acp(service, provider, terminal=True)
    control = SimpleNamespace(epoch=1, connection="connection-current", session_key="session", session="native",
                              eof=False, stopping=False, caught_up=True, live_projection=lambda **_: None)
    control._caught_up = lambda **_: control.caught_up
    monkeypatch.setattr(service, "controller", lambda task_id: control if task_id == ref["task_id"] else None)

    [fresh] = service.wait(audit(), tasks=[ref], seconds=0)["completed"]
    control.caught_up = False
    current = service.status(audit(), ref["task_id"])
    assert current["attached"] and current["operation_id"] == "op-current"
    assert current["pending_requests_limitation"] == "native_projection_pending"
    [lagging] = service.wait(audit(), tasks=[ref], seconds=0)["completed"]

    for head in (fresh, lagging):
        assert head["operation_id"] == ref["operation_id"] and head["prompt_terminal"]
        assert head["pending_requests"] == []
        assert "pending_requests_limitation" not in head
    assert lagging["revision"] == fresh["revision"]


@pytest.mark.parametrize("provider", ["kimi", "agy"])
def test_historical_nonterminal_acp_without_connection_reports_pending_requests_limitation(service, provider):
    ref = seed_historical_acp(service, provider, terminal=False)
    [head] = service.wait(audit(), tasks=[ref], seconds=0)["unknown"]

    assert head["operation_id"] == ref["operation_id"]
    assert not head["prompt_terminal"] and not head["attached"]
    assert head["pending_requests_limitation"] == "original_native_connection_unobservable"
    assert "pending_requests" not in head


def test_mixed_active_cursor_pages_shared_legacy_sequences_across_capacity_release(service):
    with service.state.write() as db:
        seed(db, "codex-before-acp", "codex")
        seed(db, "acp-old")
        for suffix in ("a", "b", "c", "d"):
            seed(db, f"codex-tie-{suffix}", "codex")
        seed(db, "acp-new")
        seed(db, "codex-after-acp", "codex")
        assert db.execute("SELECT COUNT(DISTINCT legacy_seq) FROM codex_task WHERE task_id LIKE 'task-codex-tie-%'").fetchone()[0] == 1

    cursor = None
    expected = ["codex-after-acp", "acp-new", "codex-tie-d", "codex-tie-b", "codex-tie-a", "acp-old", "codex-before-acp"]
    for index, name in enumerate(expected):
        page = reads.tasks_page(service, provider=None, limit=1, state_filter="active", cursor=cursor)
        assert [row["task_id"] for row in page["tasks"]] == [f"task-{name}"]
        cursor = page["next_cursor"]
        assert (cursor is None) == (index == len(expected) - 1)
        if name == "codex-tie-d":
            with service.state.write() as db:
                db.execute("""UPDATE v026_capacity SET state='released',released_at=?,release_basis='native_terminal',
                              release_evidence_json='{}' WHERE operation_id IN ('op-codex-tie-c','op-codex-tie-d')""",
                           (OBSERVED_AT,))


def test_page_and_mixed_read_share_policy_and_program_checks(service, monkeypatch):
    with service.state.write() as db:
        refs = [{"task_id": seed(db, f"running-{n}")[0]} for n in range(20)]
    load = task_service.load_policy_snapshot
    files, programs = [], []

    def observe(root):
        files.append(root)
        return load(root)

    monkeypatch.setattr(task_service, "load_policy_snapshot", observe)
    monkeypatch.setattr(service, "_check_native_program", lambda task, route: programs.append(task["provider"]))
    assert len(reads.tasks_page(service)["tasks"]) == len(refs)
    assert len(files) == 1 and programs == ["kimi"]
    service.wait(audit(), tasks=refs[:3], seconds=0)
    assert len(files) == 2 and programs == ["kimi", "kimi"]


def test_task_summary_batches_reads_and_uses_bound_configuration_evidence(service, monkeypatch):
    accepted_at = datetime.fromisoformat(OBSERVED_AT)
    with service.state.write() as db:
        task, op = seed(db, "configured", state="completed")
        attach(db, task, op)
        db.execute("UPDATE v026_operation SET caller_family='claude',label='review' WHERE operation_id=?", (op,))
        db.execute("""UPDATE v026_turn_configuration SET requested_json=?,effective_json=? WHERE operation_id=?""", (
            dumps({"model": {"value": "requested-model"}, "reasoning_effort": {"value": "high"}}),
            dumps({"fields": {"model": {"value": "observed-model", "level": "server_reported"},
                             "reasoning_effort": {"value": None, "level": "unknown"}}}), op,
        ))
        outcome = {"native_started_at": accepted_at.timestamp() + 5, "stop_reason": "end_turn", "readable_reply": True}
        db.execute("""UPDATE turn SET terminal_kind='native_stop',terminal_at=?,outcome_json=?,answer_characters=8
                      WHERE turn_id='turn'""", ((accepted_at + timedelta(seconds=12)).isoformat(), dumps(outcome)))
        db.execute("INSERT INTO v026_task_close VALUES('kimi',?,?,?,'closed','{}')", (task, op, OBSERVED_AT))
        older, _ = seed(db, "legacy", state="failed", capacity="released")
        db.execute("""UPDATE task SET startup_json='{"model":"legacy-model"}' WHERE task_id=?""", (older,))
        codex, _ = seed(db, "cold", "codex", state="failed", capacity="released")
        for index in range(12):
            seed(db, f"past-{index}", state="failed", capacity="released")

    statements = []
    read = service.state.read

    @contextmanager
    def trace():
        with read() as db:
            db.set_trace_callback(statements.append)
            try:
                yield db
            finally:
                db.set_trace_callback(None)

    monkeypatch.setattr(service.state, "read", trace)
    monkeypatch.setattr(reads, "operation_head", lambda *_a, **_kw: pytest.fail("summary built a full head"))
    rows = {row["task_id"]: row for row in reads.tasks_page(service, view="summary")["tasks"]}
    assert len(statements) == 4
    assert sum(sql.lstrip().startswith("WITH page") for sql in statements) == 2
    assert rows[task] == {
        "task_id": task, "provider": "kimi", "operation_id": op, "turn_id": "turn", "label": "review",
        "workspace": "project", "created_at": OBSERVED_AT, "state": "completed", "prompt_terminal": True,
        "final": False, "task_closed": True, "answer_characters": 8, "attention": None, "caller_family": "claude",
        "model": "observed-model", "reasoning_effort": "high", "config_source": "mixed",
        "model_source": "effective", "reasoning_effort_source": "requested", "duration_seconds": 7,
    }
    assert (rows[older]["model"], rows[older]["config_source"], rows[older]["caller_family"]) == ("legacy-model", "mixed", None)
    assert (rows[older]["model_source"], rows[older]["reasoning_effort_source"]) == ("requested", "unknown")
    assert rows[codex]["config_source"] == "unknown" and rows[codex]["duration_seconds"] is None


def test_task_summary_matches_legacy_codex_answer_verification_and_native_stop_evidence(service):
    from chancery.tasks.process_recovery import PROCESS_EXITED

    with service.state.write() as db:
        for name, text in (("answer", "Legacy answer"), ("blank", "\u2003  ")):
            task, op = seed(db, name, "codex", state="completed")
            conn, turn = f"connection-{name}", f"turn-{name}"
            db.execute("INSERT INTO codex_connection VALUES(?,?,1,?)", (conn, task, OBSERVED_AT))
            facts = {"final": True, "answer_ref": {"event_id": name}, "stop_reason": "completed"}
            if name == "answer":
                facts["terminal_basis"] = {"reason": PROCESS_EXITED}
                facts["stop_reason"] = "interrupted"
            db.execute("""INSERT INTO codex_task_turn(turn_id,task_id,operation_id,connection_id,client_user_message_id,
                          session_prompt_seq,native_binding_json,outcome_json,answer_characters,answer_sha256)
                          VALUES(?,?,?,?,?,1,'{}',?,?,'fixture')""", (turn, task, op, conn, name, dumps(facts), len(text)))
            db.execute("UPDATE codex_task_turn SET terminal_kind='native_stop',terminal_at=? WHERE turn_id=?",
                       (OBSERVED_AT, turn))
            db.execute("INSERT INTO codex_answer_chunk VALUES(?,0,?,?)", (turn, len(text), text))
    page = reads.tasks_page(service, view="summary")["tasks"]
    assert [(row["task_id"], row["final"]) for row in page] == [("task-blank", False), ("task-answer", True)]
    assert page[0]["duration_seconds"] == 0 and page[1]["duration_seconds"] is None
    full = reads.tasks_page(service)["tasks"]
    assert [row["final"] for row in full] == [row["final"] for row in page]


@pytest.mark.parametrize("change", ["none", "local_ready", "disconnect", "recovery_due", "cross_process_at_deadline", "stop"])
def test_wait_rebuilds_on_changed_head_and_checks_deadline(service, monkeypatch, change):
    with service.state.write() as db:
        task, op = seed(db, "waiting")
        attach(db, task, op)
        if change == "local_ready":
            callback(db, task, op)
    clock = [0]
    control = SimpleNamespace(epoch=0, connection="connection", session_key="session", session="native",
                              eof=False, stopping=False, caught_up=change != "local_ready",
                              live_projection=lambda **_: None)
    control._caught_up = lambda **_: control.caught_up
    if change != "recovery_due":
        service._controllers[task] = control
    scheduled = []
    if change == "recovery_due":
        monkeypatch.setattr(reads, "process_exit_due", lambda *_: clock[0] >= 4 and not scheduled)
        monkeypatch.setattr(service, "schedule_recovery", lambda task_id: scheduled.append((clock[0], task_id)))
        monkeypatch.setattr(service, "recovery_status", lambda _: {"state": "in_progress"} if scheduled else None)
    monkeypatch.setattr(service, "clock", lambda: clock[0])
    original = reads.operation_head
    seen = []

    def rebuild(*args, **kwargs):
        seen.append(clock[0])
        return original(*args, **kwargs)

    def advance(version, remaining):
        clock[0] += 1
        if change == "local_ready" and clock[0] == 4:
            control.caught_up = True
            service.changed()
        elif change == "disconnect" and clock[0] == 4:
            control.eof = True
        elif change == "cross_process_at_deadline" and clock[0] == 8:
            with closing(sqlite3.connect(service.state.db_path)) as peer, peer:
                callback(peer, task, op)
        elif change == "stop" and clock[0] == 3:
            service.stop_observing()

    monkeypatch.setattr(reads, "operation_head", rebuild)
    monkeypatch.setattr(service, "_await_change", advance)
    try:
        if change in {"cross_process_at_deadline", "stop"}:
            result = service.wait(audit(), tasks=[{"task_id": task}], seconds=8)
        else:
            result = service.wait(audit(), task_id=task, seconds=8)
    finally:
        service._controllers.pop(task, None)
    assert seen == {
        "local_ready": [0, 4], "disconnect": [0, 4, 8], "recovery_due": [0, 5, 8], "stop": [0, 3],
    }.get(change, [0, 8])
    if change == "none":
        assert result["wait_timed_out"]
    elif change == "stop":
        assert result["observation_stopped"] and not result["wait_timed_out"]
    elif change == "local_ready":
        assert result["state"] == "waiting_for_user" and not result["wait_timed_out"]
    elif change == "disconnect":
        assert result["state"] == "unknown" and not result["attached"]
    elif change == "recovery_due":
        assert scheduled == [(4, task)] and result["recovery"]["state"] == "in_progress"
    else:
        assert result["needs_interaction"][0]["state"] == "waiting_for_user" and not result["wait_timed_out"]


def test_mixed_wait_refreshes_snapshot_when_deadline_passes_between_refs(service, monkeypatch):
    with service.state.write() as db:
        first, _ = seed(db, "first", "dsh")
        second, op = seed(db, "second")
        attach(db, second, op)
    control = SimpleNamespace(epoch=0, connection="connection", session_key="session", session="native",
                              eof=False, stopping=False, _caught_up=lambda **_: True, live_projection=lambda **_: None)
    service._controllers[second] = control
    clock = [0]
    monkeypatch.setattr(service, "clock", lambda: clock[0])
    monkeypatch.setattr(service, "_await_change", lambda *_: clock.__setitem__(0, .9))
    head = reads.WaitHeads.head

    def crossing_deadline(self, service, db, task, operation, access, **kwargs):
        result = head(self, service, db, task, operation, access, **kwargs)
        if task["task_id"] == first and clock[0] == .9:
            clock[0] = 1.01
            with closing(sqlite3.connect(service.state.db_path)) as peer, peer:
                callback(peer, second, op)
        return result

    monkeypatch.setattr(reads.WaitHeads, "head", crossing_deadline)
    try:
        groups = service.wait(audit(), tasks=[{"task_id": task} for task in (first, second)], seconds=1)
    finally:
        service._controllers.pop(second)
    [waiting] = groups["needs_interaction"]
    assert (waiting["operation_id"], waiting["state"]) == (op, "waiting_for_user")
    assert waiting["pending_requests"][0]["request_id"] == "callback" and not groups["wait_timed_out"]


@pytest.mark.parametrize("prior_read", [False, True], ids=["expired_on_entry", "previous_snapshot"])
def test_mixed_wait_final_read_stops_rebuilding_when_its_budget_expires(service, monkeypatch, prior_read):
    with service.state.write() as db:
        refs = [{"task_id": seed(db, name, "dsh")[0]} for name in ("first", "second", "third")]
    clock, rebuilt = [0], []
    monkeypatch.setattr(service, "clock", lambda: clock[0])
    monkeypatch.setattr(service, "_await_change", lambda *_: clock.__setitem__(0, 1))
    head = reads.WaitHeads.head

    def slow_final_head(self, *args, final=False):
        result = head(self, *args, final=final)
        if final:
            rebuilt.append(result["task_id"])
            clock[0] += task_service._FINAL_WAIT_READ_SECONDS + .01
        return result

    monkeypatch.setattr(reads.WaitHeads, "head", slow_final_head)
    groups = service.wait(audit(), tasks=refs, seconds=int(prior_read))
    assert rebuilt == [refs[0]["task_id"]]
    assert groups["wait_timed_out"]
    missed = [row for row in groups["unknown"] if row["reason"] == "deadline_before_read"]
    assert [row["task_id"] for row in missed] == [ref["task_id"] for ref in refs[1:]]
    assert [row.get("last_observed_state") for row in missed] == ["unknown" if prior_read else None] * 2


def test_full_task_page_matches_legacy_bytes_and_batches_sql(service, monkeypatch):
    def legacy_full_page(service, db, page, *, active):
        rows = []
        access = reads.ReadAccess()
        for _, task in page:
            reads.schedule_steering_repair(service, db, task)
            op_id = task["held_operation"] if active else task["current_operation_id"]
            op = operation_row(db, op_id, task["provider"])
            head = reads.operation_head(service, db, task, op, include_projection=False, read_access=access)
            if active:
                head["attention"] = reads._attention(db, task, op, head)
            rows.append({"workspace": task["workspace"], "created_at": task["created_at"], **head})
        return rows

    with service.state.write() as db:
        for i in range(25):
            provider = "codex" if i % 2 else "kimi"
            seed(db, f"retained-{i}", provider, state="unknown", caller="other" if i < 3 else "mine")
        closed, op = seed(db, "closed", state="completed", capacity="released")
        db.execute("INSERT INTO v026_task_close VALUES('kimi',?,?,?,'closed','{}')", (closed, op, OBSERVED_AT))
        acp, op = seed(db, "acp-pending")
        attach(db, acp, op)
        callback(db, acp, op)
        codex, op = seed(db, "codex-pending", "codex")
        db.execute("INSERT INTO codex_connection VALUES('codex-connection',?,1,?)", (codex, OBSERVED_AT))
        db.execute("""
            INSERT INTO codex_task_turn(turn_id,task_id,operation_id,connection_id,client_user_message_id,
                session_prompt_seq,native_binding_json,outcome_json,answer_characters,answer_sha256)
            VALUES('codex-turn',?,?,'codex-connection','user-message',1,'{}','{}',0,'fixture')
        """, (codex, op))
        db.execute("""
            INSERT INTO codex_interaction VALUES('codex-question',?,?,'codex-turn','codex-connection','1',
                'item/tool/requestUserInput',1,'{"kind":"question","blocking":true}','pending')
        """, (codex, op))
    controls = {
        acp: SimpleNamespace(epoch=0, connection="connection", session_key="session", session="native",
                             eof=False, stopping=False, _caught_up=lambda **_: True),
        codex: SimpleNamespace(epoch=1, connection="codex-connection", session_key="thread",
                               eof=False, stopping=False, observed_read_only=False, driver=None),
    }
    service._controllers.update(controls)
    traced = []
    original = service.state.read

    @contextmanager
    def trace():
        with original() as db:
            db.set_trace_callback(traced.append)
            try:
                yield db
            finally:
                db.set_trace_callback(None)

    monkeypatch.setattr(service.state, "read", trace)
    try:
        for options in ({}, {"scope": "mine", "audit": audit()},
                        {"state_filter": "active", "scope": "mine", "audit": audit()}, {"provider": "codex"}):
            cursor = None
            for index in range(2):
                traced.clear()
                actual = reads.tasks_page(service, view="full", cursor=cursor, **options)
                assert len(traced) <= 30
                with monkeypatch.context() as baseline:
                    baseline.setattr(reads, "_full_page", legacy_full_page)
                    expected = reads.tasks_page(service, view="full", cursor=cursor, **options)
                assert actual == expected
                assert dumps(actual).encode() == dumps(expected).encode()
                if not options and index == 0:
                    assert len(actual["tasks"]) == 20
                    by_task = {task["task_id"]: task for task in actual["tasks"]}
                    assert by_task[closed]["task_closed"]
                    assert by_task[acp]["pending_requests"][0]["kind"] == "question"
                    assert by_task[codex]["pending_requests"][0]["request_id"] == "codex-question"
                cursor = actual["next_cursor"]
                if cursor is None:
                    break
    finally:
        for task in controls:
            service._controllers.pop(task)
