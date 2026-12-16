"""Verify native watch lifecycle evidence through the Mode B review reader."""

from datetime import date
from io import BytesIO
import json
from time import monotonic

import pytest

from chancery.feedback.review import review
from chancery.hosts import KIMI_BASH_TIMEOUT, agy, modeb_watch
from chancery.hosts.render import WATCH_REHANG
from chancery.state import modeb_store
from chancery.state.modeb_store import ModeBError, NativeBinding
from tests.unit.test_modeb_hosts import _finish, _reserve, _result, _terminal, state as state
from tests.unit.test_modeb_watch import ENV, OWNER, _pending_ticket


@pytest.fixture
def origin(state, monkeypatch):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    with state.leases.try_acquire("host", "agy-origin:origin") as lease:
        yield lease


def _binding(state, ticket):
    with state.read() as db:
        return json.loads(db.execute("SELECT binding FROM subscription WHERE ticket=?", (ticket,)).fetchone()[0])


def _run(state, ticket, *, started=None, output=None):
    if output is None:
        output = BytesIO()
    if started is None:
        started = monotonic()
    assert modeb_watch.run(state, ticket, "proof", output, started=started, environ=ENV) == 0
    [frame] = output.getvalue().splitlines()
    return json.loads(frame)


def _review_losses(state, **scope):
    counts = review(state.root, **scope)["approvals_and_notifications"]["subscriptions"]["watch_loss_count"]
    assert counts["denominator"] == 1 and counts["missing_evidence"] == 0
    return counts


def test_agy_watch_window_and_sandbox_hint():
    assert modeb_watch.WATCH_SECONDS == {"agy": 3600, "dsh": 600, "kimi": KIMI_BASH_TIMEOUT - 10}
    assert modeb_watch.ORIGIN_RECHECK_SECONDS == 1.0
    receipt = agy.receipt({"task_id": "task", "operation_id": "op"}, {"ticket": "ticket", "state": "pending_binding"},
                          "bin/chancery", "state", ["completed"])
    assert receipt["host_action"] == {"tool": "run_command", "arguments": {
        "CommandLine": "bin/chancery hook watch --state-dir state --ticket ticket", "WaitMsBeforeAsync": 500,
    }}
    assert "工作区外的受管二进制和状态目录" in receipt["hint"] and "请在沙箱外执行" in receipt["hint"]


def test_agy_watch_reports_unavailable_state_with_original_read(state, origin, monkeypatch):
    op = _reserve(state, "unavailable-read")
    ticket = _pending_ticket(state, op, "agy", origin)

    def unavailable(*args, **kwargs):
        raise OSError("state read failed")

    monkeypatch.setattr(modeb_watch, "_rows", unavailable)
    frame = _run(state, ticket)
    assert frame["state"] == "watch_unavailable" and frame["hint"] == WATCH_REHANG
    assert frame["read"]["arguments"]["tasks"] == [{"task_id": op.task_id, "operation_id": op.operation_id}]


def test_long_quiet_agy_watch_delivers_once_and_review_knows_zero_losses(state, origin, monkeypatch):
    op = _reserve(state, "long-watch")
    ticket = _pending_ticket(state, op, "agy", origin)
    assert "watch_loss_count" not in _binding(state, ticket)
    output = BytesIO()
    waits = []

    class Wake:
        def set(self):
            pass

        def clear(self):
            pass

        def wait(self, delay):
            waits.append(delay)
            assert waits == [1.0] and not output.getvalue()
            listening = _binding(state, ticket)
            assert listening["watch_loss_count"] == 0 and listening["watch_started_at"].endswith("Z")
            _finish(state, op, "long-watch", answer="finished")

    monkeypatch.setattr(modeb_watch, "Event", Wake)
    frame = _run(state, ticket, started=monotonic() - 45 * 60, output=output)
    assert frame["event"] == "completed" and frame["ref"]["operation_id"] == op.operation_id
    saved = _binding(state, ticket)
    assert saved["watch_last_exit"]["instance_id"] == saved["watch_instance_id"]
    assert saved["watch_last_exit"]["reason"] == "event_delivered" and saved["watch_loss_count"] == 0
    assert _review_losses(state)["count"] == 0


@pytest.mark.parametrize("contended", [False, True])
def test_timeout_and_rehang_record_normal_exits_on_the_same_ticket(state, origin, monkeypatch, contended):
    op = _reserve(state, "timeout")
    ticket = _pending_ticket(state, op, "agy", origin)
    record = state.notification_store.record_watch
    busy_until = None

    def record_with_busy_exit(tx, *args, reason, **kwargs):
        nonlocal busy_until
        if reason == "no_new_event":
            if busy_until is None:
                busy_until = monotonic() + 2 * modeb_watch.POLL_SECONDS
            if monotonic() < busy_until:
                raise ModeBError("busy", "fixture writer is busy during exit")
        return record(tx, *args, reason=reason, **kwargs)

    if contended:
        monkeypatch.setattr(state.notification_store, "record_watch", record_with_busy_exit)
    with monkeypatch.context() as short:
        short.setitem(modeb_watch.WATCH_SECONDS, "agy", .05)
        frame = _run(state, ticket)
    assert frame["state"] == "no_new_event" and "沿原票重挂" in frame["message"] and "event" not in frame
    expired = _binding(state, ticket)
    assert expired["watch_last_exit"]["reason"] == "no_new_event"
    assert (expired["watch_timeout_count"], expired["watch_rehang_count"], expired["watch_loss_count"]) == (1, 0, 0)

    _finish(state, op, "after-timeout", answer="finished")
    assert _run(state, ticket)["event"] == "completed"
    reattached = _binding(state, ticket)
    assert reattached["watch_instance_id"] != expired["watch_instance_id"]
    assert (reattached["watch_timeout_count"], reattached["watch_rehang_count"], reattached["watch_loss_count"]) == (1, 1, 0)
    assert "watch_last_loss" not in reattached


def test_interaction_frame_guides_rehang_and_records_normal_exit(state, origin):
    op = _reserve(state, "interactive")
    with state.leases.try_acquire("task", op.task_id, owner_id="writer") as lease, state.write() as tx:
        owner = tx.claim_owner(op.task_id, 0, lease=lease)
        native = NativeBinding("profile", "session", "native-connection", owner.epoch, 1, "turn")
        op = tx.bind_turn(op, native, {}, lease=lease)
        tx.record_interaction(op, part="request", conn=native.connection_id, seq=1, generation=1,
                              method="session/request_permission", rpc=7, request_id="question", binding={"kind": "question"},
                              body=b'{"jsonrpc":"2.0","id":7,"method":"session/request_permission","params":{}}')
        state.notification_store.publish_event(tx, op, "needs_interaction", "1",
                                               {"request_id": "question", "generation": 1, "kind": "question"})
    ticket = _pending_ticket(state, op, "agy", origin)
    frame = _run(state, ticket)
    assert frame["event"] == "needs_interaction" and WATCH_REHANG in frame["hint"]
    saved = _binding(state, ticket)
    assert saved["watch_last_exit"]["reason"] == "event_delivered" and saved["watch_loss_count"] == 0


@pytest.mark.parametrize("active", [True, False])
def test_unavailable_exit_counts_only_while_operation_is_active(state, origin, monkeypatch, active):
    op = _reserve(state, "active") if active else _terminal(state, "terminal")
    ticket = _pending_ticket(state, op, "agy", origin)
    detected = "2001-01-02T03:04:05.000000Z"

    def unavailable(*_):
        raise OSError("state read failed")

    monkeypatch.setattr(modeb_watch, "_rows", unavailable)
    monkeypatch.setattr(modeb_store, "utc_now", lambda: detected)
    frame = _run(state, ticket)
    assert frame["state"] == "watch_unavailable" and frame["hint"] == WATCH_REHANG
    saved = _binding(state, ticket)
    assert saved["watch_last_exit"]["reason"] == "watch_unavailable" and saved["watch_loss_count"] == int(active)
    if active:
        assert saved["watch_last_loss"]["detected_at"] == detected
        assert saved["watch_last_loss"]["reason"] == "watch_unavailable"
        # Only loss_at falls in this historical window, so review must read it from binding.
        day = date.fromisoformat(detected[:10])
        losses = _review_losses(state, since=day, until=day)
        assert losses["count"] == 1 and losses["evidence_refs"][0]["operation_id"] == op.operation_id
    else:
        assert "watch_last_loss" not in saved


def test_replacing_an_unfinished_instance_counts_once_and_live_watch_refuses_takeover(state, origin, monkeypatch):
    op = _reserve(state, "orphan")
    ticket = _pending_ticket(state, op, "agy", origin)
    assert modeb_watch._bind(state, ticket, "proof", ENV)
    store = state.notification_store
    record = store.record_watch

    def repeat(*args, **kwargs):
        record(*args, **kwargs)
        record(*args, **kwargs)

    monkeypatch.setattr(store, "record_watch", repeat)
    with state.leases.try_acquire("host", f"watch:{ticket}") as lease:
        with state.write(notify=False) as tx:
            store.record_watch(tx, op, ticket, lease=lease)
        previous = _binding(state, ticket)
        assert _run(state, ticket)["state"] == "watch_already_running"
        assert _binding(state, ticket) == previous
    # Simulate disappearance by releasing the lease without an exit observation.
    monkeypatch.setitem(modeb_watch.WATCH_SECONDS, "agy", .05)
    assert _run(state, ticket)["state"] == "no_new_event"
    replaced = _binding(state, ticket)
    assert replaced["watch_last_loss"]["instance_id"] == previous["watch_instance_id"]
    assert replaced["watch_last_loss"]["reason"] == "watch_replaced"
    assert (replaced["watch_loss_count"], replaced["watch_rehang_count"], replaced["watch_timeout_count"]) == (1, 1, 1)
    assert _run(state, ticket)["state"] == "no_new_event"
    current = _binding(state, ticket)
    assert current["watch_last_loss"] == replaced["watch_last_loss"]
    assert (current["watch_loss_count"], current["watch_rehang_count"], current["watch_timeout_count"]) == (1, 2, 2)
    assert _review_losses(state)["count"] == 1


@pytest.mark.parametrize("phase", ["start", "exit"])
def test_observation_write_failure_preserves_single_delivery_and_releases_lease(state, origin, monkeypatch, phase):
    op = _terminal(state, "stats-write-failed", answer=None)
    ticket = _pending_ticket(state, op, "agy", origin)
    store = state.notification_store
    record = store.record_watch

    def fail(tx, ref, ticket, *, lease, reason=None, **facts):
        if (reason is None) == (phase == "start"):
            raise ModeBError("stale", "observation write failed")
        record(tx, ref, ticket, lease=lease, reason=reason, **facts)

    monkeypatch.setattr(store, "record_watch", fail)
    assert _run(state, ticket)["event"] == "completed"
    assert _result(state, ticket)["completed"][0] == "host_received"
    with state.leases.try_acquire("host", f"watch:{ticket}") as lease:
        assert lease is not None
