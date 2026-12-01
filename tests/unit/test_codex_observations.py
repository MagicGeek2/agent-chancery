"""Exercise observation admission and deadlines independently of process timing."""

from math import nextafter
from queue import Queue
from time import monotonic

import pytest

from chancery.native.process import ProcessExit
from chancery.tasks.observations import CodexObservationBudget


def test_durable_answer_probe_retains_schedule_across_owner_changes(tmp_path):
    from contextlib import closing
    from hashlib import sha256

    from chancery.state import State, codex_observation as observations
    from chancery.state.codex_records import insert_record

    root = tmp_path / "state"
    identity = ("task", "operation", "turn")
    t0 = 1_796_000_000.0
    raw = b"{}"
    digest = sha256(raw).hexdigest()
    with closing(State(root)) as store, store.write() as db:
        db.execute("""
            INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,legacy_seq,owner_epoch,head_json)
            VALUES('task','codex','.','.','{}','offline',0,1,'{}')
        """)
        db.execute("""
            INSERT INTO codex_operation(operation_id,task_id,provider,kind,request_key,fingerprint,prompt_text,
              prompt_sha256,accepted_at,outcome_json) VALUES('operation','task','codex','dispatch','key','fp','','','offline','{}')
        """)
        db.execute("INSERT INTO codex_connection VALUES('conn','task',1,'offline')")
        opening = insert_record(db, ("task", "operation", None, "conn", 1, None, None),
                                "observer", "thread_bound", "offline", raw, len(raw), digest, digest)
        db.execute("INSERT INTO codex_callee_thread VALUES('native-thread','task',?)", (opening,))
        db.execute("""
            INSERT INTO codex_task_turn(turn_id,task_id,operation_id,thread_id,native_turn_id,client_user_message_id,
              connection_id,session_prompt_seq,native_binding_json,terminal_kind,terminal_at,outcome_json,
              answer_characters,answer_sha256)
            VALUES('turn','task','operation','native-thread','native-turn','client','conn',1,'{}','native_stop',
                   '2026-12-01T00:00:00Z','{}',0,'')
        """)
        scope = (*identity, "conn", 1, None, None)
        terminal = insert_record(db, scope, "observer", "terminal", "offline", raw, len(raw), digest, "terminal")
        db.execute("UPDATE codex_task_turn SET terminal_seq=?", (terminal,))
        turn = db.execute("SELECT * FROM codex_task_turn").fetchone()
        assert observations.begin_probe(db, turn, t0, 1) == (0.0, False)
        assert observations.begin_probe(db, turn, t0 + 1, 1, public=True)[0] > 0
        observations.finish_probe(db, "task", "turn", 1, t0 + 0.25)
    with closing(State(root)) as store, store.write() as db:
        assert observations.delay_until_due(db, turn, t0 + 0.5, public=True) == 0.25
        assert observations.begin_probe(db, turn, t0 + 0.75, 2) == (0.0, False)
        observations.finish_probe(db, "task", "turn", 2, t0 + 1)
        assert observations.delay_until_due(db, turn, t0 + 1) == 1
        expires = t0 + observations.BACKGROUND_SECONDS
        assert observations.begin_probe(db, turn, expires, 3) == (float("inf"), True)
        assert observations.end_basis(db, turn)["local_end"]["reason"] == "native_final_answer_missing"
        assert observations.delay_until_due(db, turn, expires + 1) == float("inf")
        assert observations.begin_probe(db, turn, expires + 2, 4, public=True) == (0.0, False)
        observations.finish_probe(db, "task", "turn", 4, expires + 2)
        assert observations.delay_until_due(db, turn, expires + 3, public=True) == 29
        late = insert_record(db, scope, "native_event", "native_record", "offline", raw, len(raw), digest, "late")
        observations.wake(db, turn, late, expires + 3)
        assert observations.end_basis(db, turn) is None
        assert observations.begin_probe(db, turn, expires + 3, 4) == (0.0, False)
        assert observations.observation(db, turn)["revision"] == late


def test_codex_observation_transport_launches_are_spaced_by_at_least_250_ms():
    now = 0.0
    budget = CodexObservationBudget(lambda: now)
    try:
        first = budget.reserve(after=0)
        assert first is not None
        budget.started(first)
        now = nextafter(0.25, 0.0)
        assert budget.reserve(after=0) is None
        now = 0.25
        assert budget.reserve(after=0) is not None
    finally:
        budget.stop()
        budget.join(2)


def test_new_codex_observations_do_not_jump_a_due_retry():
    now = 0.0
    budget = CodexObservationBudget(lambda: now)
    granted = Queue()
    try:
        first = budget.reserve(after=0)
        assert first is not None
        budget.started(first)
        now = 1.0
        second = budget.reserve(after=0)
        assert second is not None
        budget.started(second)

        budget.submit(2.0, lambda _: granted.put("old-retry"))
        now = 3.0
        for index in range(6):
            budget.submit(0, lambda _, number=index: granted.put(number))
        budget.release(second)
        assert granted.get(timeout=2) == "old-retry"
    finally:
        budget.stop()
        budget.join(2)


@pytest.mark.parametrize("exit_state", [ProcessExit.UNKNOWN, ProcessExit.ALIVE])
def test_retrying_reader_yields_only_when_the_retiring_slot_is_still_held(exit_state):
    now = 0.0
    budget = CodexObservationBudget(lambda: now)
    try:
        first = budget.reserve(after=0)
        assert first is not None
        budget.started(first)
        now = 1.0
        second = budget.reserve(after=0)
        assert second is not None
        budget.started(second)
        now = 2.0
        budget.submit(0, lambda _: None)
        assert budget.waiting_for_slot()
        budget.release(first, inspect=lambda _: (exit_state, []), diagnose=lambda *_: None)
        assert budget.waiting_for_slot() is (exit_state is ProcessExit.ALIVE)
    finally:
        budget.stop()
        budget.join(2)


def test_known_survivors_keep_both_slots_and_wake_waiters_when_one_exits(monkeypatch):
    monkeypatch.setattr(CodexObservationBudget, "START_INTERVAL", 0)
    monkeypatch.setattr(CodexObservationBudget, "LIVE_RECHECK", 0.01)
    monkeypatch.setattr(CodexObservationBudget, "REAP_INTERVAL", 0.01)
    budget = CodexObservationBudget(monotonic)
    granted, failures = Queue(), Queue()
    states = [ProcessExit.ALIVE, ProcessExit.ALIVE]
    try:
        for index in range(2):
            slot = budget.reserve(0)
            assert slot is not None
            budget.started(slot)
            budget.release(slot, inspect=lambda _, item=index: (states[item], []),
                           diagnose=lambda state, _, __, item=index: failures.put((item, state)))
        budget.submit(0, granted.put)
        assert {failures.get(timeout=2) for _ in range(2)} == {(0, ProcessExit.ALIVE), (1, ProcessExit.ALIVE)}
        assert granted.empty() and budget.reserve(0) is None
        states[1] = ProcessExit.EXITED
        assert granted.get(timeout=2) is not None
        assert failures.empty()
    finally:
        budget.stop()
        budget.join(2)
