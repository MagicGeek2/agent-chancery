"""Exercise watch binding and one-shot advice against the live notification store."""

from uuid import uuid4

import pytest

from chancery.hosts.modeb import _scheduled_advice, subscription
from chancery.hosts.modeb_watch import _bind
from chancery.state.modeb_store import AuditCall, ModeBError, RecipientProof, Subscription
from tests.unit.test_modeb_hosts import _reserve, state as state
from tests.unit.test_modeb_watch import _pending_ticket


def test_pending_watch_claim_binds_original_dsh_session_and_delivery(state):
    original = _reserve(state, "original")
    store = state.notification_store
    with state.write() as tx:
        store.publish_event(tx, original, "start_failed", "failure", {})
    ticket = _pending_ticket(state, original, "dsh")
    assert not store.list_pending(ticket=ticket)
    assert _bind(state, ticket, "", {}) is None
    identity = {"DSH_SESSION_ID": "dsh-origin"}
    binding, origin = _bind(state, ticket, "", identity)
    assert (binding["state"], binding["level"], binding["session"], origin) == ("active", "session", "dsh-origin", None)
    assert _bind(state, ticket, "", identity)[0]["ticket"] == ticket
    assert _bind(state, ticket, "", {"DSH_SESSION_ID": "other"}) is None
    [delivery] = store.list_pending(ticket=ticket)
    assert delivery.event_key == "start_failed" and delivery.revision == "failure"
    with state.leases.try_acquire("host", f"delivery:{delivery.notification_id}") as lease:
        with pytest.raises(ModeBError, match="recipient"):
            with state.write() as tx:
                store.claim_delivery(tx, delivery.notification_id, RecipientProof("dsh", "origin", "other", None),
                                     lease=lease)
        with state.write() as tx:
            assert store.claim_delivery(tx, delivery.notification_id,
                                        RecipientProof("dsh", "origin", "dsh-origin", None), lease=lease)
    assert store.list_pending(ticket=ticket)[0].state == "claimed"


def test_ticket_only_kimi_and_pause_without_binding(state):
    ticket = _pending_ticket(state, _reserve(state, "paused"), "kimi")
    with state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='paused' WHERE ticket=?", (ticket,))
    paused, _ = _bind(state, ticket, "", {})
    assert (paused["state"], paused["level"], paused["session"]) == ("paused", "pending", None)
    with state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='pending_binding' WHERE ticket=?", (ticket,))
    bound, _ = _bind(state, ticket, "", {})
    later, _ = _bind(state, ticket, "", {"KIMI_CODE_SESSION_ID": "later"})
    assert (bound["level"], later["level"], later["session"]) == ("ticket_only", "ticket_only", None)


def test_kimi_watch_binds_the_native_session_and_rechecks_it_on_rehang(state):
    ticket = _pending_ticket(state, _reserve(state, "kimi-rehang"), "kimi")
    env = {"KIMI_CODE_SESSION_ID": "original"}
    binding, _ = _bind(state, ticket, "", env)
    assert (binding["state"], binding["level"], binding["session"]) == ("active", "session", "original")
    assert _bind(state, ticket, "", env)[0]["ticket"] == ticket
    assert _bind(state, ticket, "", {}) is None
    assert _bind(state, ticket, "", {"KIMI_CODE_SESSION_ID": "other"}) is None
    assert _bind(state, ticket, "", {"DSH_SESSION_ID": "original"}) is None


def test_web_schedule_advice_uses_revision_and_becomes_false_on_pause(state):
    original = _reserve(state, "scheduled")
    origin = uuid4().hex
    with state.write() as tx:
        tx.insert_call_audit(AuditCall(origin, "origin", "dispatch", ref=original, identity={"host": "dsh"}))
        ticket = state.notification_store.subscribe(tx, Subscription(
            original, origin, "origin", "dsh", "recipient", "origin_connection", channel="scheduled_check",
            schedule={"progress_interval_seconds": 600},
        ))
        tx.publish_call_audit(origin, {"v": 1, "flushed": True, "bytes_written": 50, "frame_bytes": 50})
    with state.read() as db:
        row = subscription(db, ticket)
    first = _scheduled_advice(state, row)["scheduled_check"]
    assert first["allow_reschedule"] is True and first["next_at"]
    assert _scheduled_advice(state, row)["scheduled_check"] == first
    with state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='paused' WHERE ticket=?", (ticket,))
    with state.read() as db:
        row = subscription(db, ticket)
    paused = _scheduled_advice(state, row)["scheduled_check"]
    assert paused["allow_reschedule"] is False and paused["next_at"] is None and paused["revision"] != first["revision"]
