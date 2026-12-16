"""Kill isolated writers between Mode B turn, approval and answer commits."""

from itertools import product
import os
from pathlib import Path
import subprocess
import sys

import pytest

from chancery.state.generation import open_state
from chancery.state.modeb_projection import ModeBProjection
from chancery.common import ToolError
from chancery.state.modeb_store import ModeBError, ModeBTransaction, TerminalEvidence
from chancery.tasks.modeb import ModeBTaskService
from tests.unit.test_modeb_provider import _reserve_and_bind
from test_codex_evidence_matrix import (
    A, SOURCES, TEXT, THREAD, UPDATES, bound_driver, capture_for, deliver_answer, native_turn, receive, receipts, terminal,
)


FULL = os.environ.get("CHANCERY_EVIDENCE_MATRIX") == "1"
CASES = ("claim", "conflict", "invalid", "approval")


def test_early_terminal_ends_the_live_window_in_the_binding_commit(tmp_path):
    with open_state(tmp_path / "early") as store, bound_driver(store, tmp_path, bind=False) as (ctrl, driver, binding):
        # Simulate an early completion dequeued before the start response.
        driver._recovering = True
        receive(driver, 1, terminal(native_turn(A)))
        assert not ctrl.service.status(None, binding.task_id)["prompt_terminal"]
        driver._bind_turn(binding, "original-user", A, "turn/start", {"seq": 2}, from_start=True)
        head = ctrl.service.status(None, binding.task_id)
        assert head["prompt_terminal"] and head["answer_pending"] and not head["final"]
        assert head["terminal_basis"]["sequence"] == 1
        deliver_answer(driver, SOURCES[0], 3)
        assert ctrl.service.status(None, binding.task_id)["final"]

    with open_state(tmp_path / "state") as store:
        ref, native, lease, claim = _reserve_and_bind(store, "codex", native_turn_id=A)
        with claim, lease:
            with store.write(task=ref) as tx:
                tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "turn/start"}),
                                   defer_completion=True)
            head = ModeBProjection(store).status(ref.task_id)
            assert head["prompt_terminal"] and head["answer_pending"] and not head["final"]
            assert head["terminal_basis"]["source"] == "turn/start"
            with store.write(task=ref) as tx:
                tx.publish_answer(ref, TEXT[A], final=True)
                tx.finish_codex_answer(ref)
            assert ModeBProjection(store).status(ref.task_id)["final"]


def write_child(root, case, cut):
    def checkpoint(index):
        if cut == index:
            os._exit(91)

    with open_state(root) as store, bound_driver(store, root.parent) as (ctrl, driver, binding):
        ref, native = ctrl.current, ctrl.original
        checkpoint(1)
        source = SOURCES[{"claim": 5, "conflict": 8, "invalid": 6, "approval": 1}[case]]
        receive(driver, 1, {"method": "turn/started", "params": {
            "threadId": THREAD, "turn": native_turn(A, source.start, "inProgress")}})
        receive(driver, 2, UPDATES["f"][0])

        def history(method, params, *args, **kwargs):
            assert method == "thread/turns/list"
            last = bool(params.get("cursor"))
            return {"data": [native_turn(A, source.second if last else source.first, "inProgress")],
                    "nextCursor": None if last else "last"}, {"seq": 4 if last else 3}
        driver._call = history
        driver.recover_turn(binding, "original-user", A)
        assert bool(driver.recovery_error) == source.catalog_conflict
        ctrl._turns[ref.operation_id].barrier()
        checkpoint(2)
        with store.write(task=ref, epoch=ctrl.epoch) as tx:
            if case == "approval":
                capture_for(ref, native, "file", 5).record(tx)
            else:
                tx.publish_answer(ref, "incomplete", final=False)
            checkpoint(3)
        checkpoint(4)
        receive(driver, 6, terminal(native_turn(A)))
        checkpoint(5)
        publish = ModeBTransaction.publish_answer
        def crash_before_commit(self, *args, **kwargs):
            result = publish(self, *args, **kwargs)
            checkpoint(6)
            return result
        ModeBTransaction.publish_answer = crash_before_commit
        deliver_answer(driver, source, 7)
        checkpoint(7)


@pytest.mark.parametrize("case", CASES)
def test_codex_recovers_at_generated_evidence_commit_gaps(tmp_path, case):
    for cut in range(1, 8) if FULL else (2, 3, 4, 5, 6, 7):
        root = tmp_path / str(cut)
        env = dict(os.environ, PYTHONPATH=os.pathsep.join(sys.path))
        proc = subprocess.run([sys.executable, __file__, str(root), case, str(cut)], env=env, timeout=15)
        assert proc.returncode == 91, (case, cut)
        with open_state(root) as store:
            with store.read() as db:
                task, = db.execute("SELECT task_id FROM task").fetchone()
                assert not db.execute("PRAGMA foreign_key_check").fetchall()
                assert db.execute("SELECT count(*) FROM interaction WHERE part='request'").fetchone()[0] == (
                    1 if case == "approval" and cut >= 4 else 0)
            head = ModeBProjection(store).status(task)
            assert head["prompt_terminal"] == (cut >= 5)
            assert head["final"] == (cut == 7)
            assert not head["attached"]
            page = ModeBProjection(store).result(task)
            expected = TEXT[A] if cut == 7 else "incomplete" if cut >= 4 and case != "approval" else ""
            assert page["text"] == expected
            from chancery.state.modeb_projection import select_operation, ref_for
            with store.read() as db:
                ref = ref_for(select_operation(db, task))
            if cut >= 2:
                [saved] = receipts(store, ref)
                assert saved["sequence"] == 2
                assert saved["verdict"] == {"claim": "unique", "invalid": "none", "conflict": "multiple",
                                             "approval": "unique"}[case]
            service = ModeBTaskService(store, {})
            try:
                with store.leases.try_acquire("task", task, owner_id=service.instance_id) as lease:
                    lease.verify()
                    with store.write(task=ref) as tx:
                        assert tx.claim_owner(task, 1, lease=lease).epoch == 2
                    with pytest.raises(ModeBError) as stale:
                        with store.write(task=ref, epoch=1) as tx:
                            tx.publish_answer(ref, "stale writer", final=True)
                    assert stale.value.code == "stale"
                assert service.status(None, task)["final"] == (cut == 7)
                assert service.modeb_projection.result(task)["text"] == expected
            finally:
                service.close()


@pytest.mark.parametrize("first,owner_before_peer", list(product(("a", "b"), (False, True))))
def test_codex_interleaved_tasks_keep_only_committed_references(tmp_path, first, owner_before_peer):
    root = tmp_path / "state"
    with open_state(root) as store, open_state(root) as other:
        a, left, l1, c1 = _reserve_and_bind(store, "codex", suffix=first)
        b, right, l2, c2 = _reserve_and_bind(other, "codex", suffix="a" if first == "b" else "b")
        with c1, l1, c2, l2:
            competitor = ModeBTaskService(other, {})
            try:
                with pytest.raises(ToolError) as rejected:
                    competitor._new_owner(a, str(tmp_path), left)
                assert rejected.value.code == "owner_conflict"
            finally:
                competitor.close()
            if owner_before_peer:
                with store.write(task=a) as tx:
                    tx.publish_answer(a, "partial", final=False)
            with other.write(task=b) as tx:
                tx.record_terminal(b, TerminalEvidence("completed", right, {"source": "codex"}))
                tx.publish_answer(b, "committed", final=True)
            with pytest.raises(RuntimeError, match="rollback"):
                with store.write(task=a) as tx:
                    tx.record_terminal(a, TerminalEvidence("completed", left, {"source": "codex"}))
                    tx.publish_answer(a, "uncommitted", final=True)
                    raise RuntimeError("rollback")
    with open_state(root) as state:
        assert not ModeBProjection(state).status(a.task_id)["prompt_terminal"]
        assert ModeBProjection(state).result(a.task_id)["text"] == ("partial" if owner_before_peer else "")
        assert state.read_answer_page(b).text == "committed"


if __name__ == "__main__":
    write_child(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]))
