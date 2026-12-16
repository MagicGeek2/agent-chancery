"""Exercise observation admission and deadlines independently of process timing."""

from math import nextafter
from queue import Queue
from time import monotonic

import pytest

from chancery.native.process import ProcessExit
from chancery.tasks.observations import CodexObservationBudget


def test_durable_answer_probe_retains_schedule_across_owner_changes(tmp_path):
    from chancery.state.generation import open_state
    from chancery.state.modeb_store import TerminalEvidence
    from chancery.tasks.modeb import ModeBTaskService
    from tests.unit.test_modeb_provider import _reserve_and_bind

    root = tmp_path / "state"
    with open_state(root) as store:
        ref, native, lease, claim = _reserve_and_bind(store, "codex")
        with claim, lease:
            with store.write(task=ref) as tx:
                tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "codex"}),
                                   defer_completion=True)
            with open_state(root) as observer:
                service = ModeBTaskService(observer, {})
                try:
                    service.start_recovery()
                    assert service.status(None, ref.task_id)["answer_pending"]
                finally:
                    service.close()
    with open_state(root) as observer:
        service = ModeBTaskService(observer, {})
        try:
            service.start_recovery()
            head = service.status(None, ref.task_id)
            assert not head["final"] and not head["in_flight"]
            assert head["answer_attribution"]["reason"] == "owner_lease_unavailable"
            service.start_recovery()
            assert service.status(None, ref.task_id)["revision"] == head["revision"]
        finally:
            service.close()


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
