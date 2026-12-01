"""Exercise the shared watch, delivery, and scheduled-read state transitions."""

from contextlib import closing
import sqlite3

import pytest

from chancery.state.v026 import OperationRef
from chancery.state.v026_notifications import notifications
from chancery.state.v026_schema import DDL


OP = OperationRef("kimi", "task", "operation")
AT = "2026-11-28T00:00:00Z"


@pytest.fixture
def db():
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.executescript(DDL)
        db.execute("""
            INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
            VALUES ('task','kimi','project','project','{}',?,'{}')
        """, (AT,))
        db.execute("""
            INSERT INTO operation VALUES ('operation','task','kimi','dispatch','key','fingerprint',
                                          'prompt','digest',?,'{}')
        """, (AT,))
        db.execute("""
            INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version)
            VALUES ('kimi','task','operation',1)
        """)
        db.execute("""
            INSERT INTO call_audit(invocation_id,connection_id,tool,task_id,operation_id,timing_json,output_json)
            VALUES ('call','origin','dispatch','task','operation','{}','{}')
        """)
        yield db


def subscribe(db, host, *, channel="event_wake"):
    return notifications.subscribe(db, OP, {
        "host": host, "recipient_key": host + channel, "host_session": None, "host_context": None,
        "connection_id": "origin", "origin_invocation_id": "call", "channel": channel, "progress_interval_seconds": 600,
    })


def test_pending_watch_claim_binds_original_dsh_session_and_delivery(db):
    event = {
        "binding": {"state_root_id": "fixture", "provider": OP.provider, "task_id": OP.task_id,
                    "operation_id": OP.operation_id},
        "kind": "start_failed", "revision": "failure", "recorded_at": AT, "facts": {},
    }
    original_event = notifications.publish(db, event)
    ticket = subscribe(db, "dsh")
    assert subscribe(db, "dsh") == ticket
    assert notifications.pending_deliveries(db, ticket, limit=1) == []
    assert notifications.claim_subscription(db, ticket, {"host": "dsh", "host_session": None}) is None
    identity = {"host": "dsh", "host_session": "dsh-origin"}
    assert notifications.claim_subscription(db, ticket, identity) == {
        "operation": OP, "state": "active", "level": "session", "host_session": "dsh-origin", "host_context": None,
    }
    assert notifications.claim_subscription(db, ticket, identity)["state"] == "active"
    assert notifications.claim_subscription(db, ticket, identity | {"host_session": "other"}) is None
    [delivery] = notifications.pending_deliveries(db, ticket, limit=1)
    marker = delivery["notification_id"]
    proof = identity | {"via": "watch_ticket", "ticket": ticket, "operation_id": OP.operation_id,
                        "event_id": original_event, "revision": "failure"}
    claim = proof | {"token": "one"}
    assert not notifications.claim_delivery(db, marker, claim | {"revision": "stale"})
    assert notifications.claim_delivery(db, marker, claim)
    assert not notifications.consume(db, marker, proof)
    assert not notifications.record_delivery(db, marker, "host_received", claim_token="another", facts={})
    assert notifications.record_delivery(db, marker, "host_received", claim_token="one", facts={})
    db.execute("""
        INSERT INTO v026_capacity VALUES ('kimi','task','operation',?,'released',?,'not_sent','{}')
    """, (AT, AT))
    assert not notifications.consume(db, marker, proof | {"host_session": "other"})
    assert notifications.consume(db, marker, proof)
    assert not notifications.consume(db, marker, proof)
    assert notifications.claim_subscription(db, ticket, identity)["state"] == "closed"


def test_ticket_only_kimi_and_pause_without_binding(db):
    ticket = subscribe(db, "kimi")
    proof = {"host": "kimi", "host_session": None}
    notifications.set_subscription_state(db, ticket, "paused")
    assert notifications.claim_subscription(db, ticket, proof)["state"] == "paused"
    notifications.set_subscription_state(db, ticket, "active")
    assert notifications.claim_subscription(db, ticket, proof)["level"] == "ticket_only"
    same_ticket = notifications.claim_subscription(db, ticket, proof | {"host_session": "later"})
    assert same_ticket["level"] == "ticket_only" and same_ticket["host_session"] is None


def test_kimi_watch_binds_the_native_session_and_rechecks_it_on_rehang(db):
    ticket = subscribe(db, "kimi")
    assert notifications.host_for_ticket(db, ticket) == "kimi"
    assert notifications.host_for_ticket(db, "unknown") is None
    assert notifications.host_for_ticket(db, subscribe(db, "dsh", channel="scheduled_check")) is None

    proof = {"host": "kimi", "host_session": "kimi-native-session"}
    binding = notifications.claim_subscription(db, ticket, proof)
    assert binding == {
        "operation": OP, "state": "active", "level": "session",
        "host_session": "kimi-native-session", "host_context": None,
    }
    assert notifications.claim_subscription(db, ticket, proof) == binding
    assert notifications.claim_subscription(db, ticket, proof | {"host_session": None}) is None
    assert notifications.claim_subscription(db, ticket, proof | {"host_session": "another-session"}) is None
    assert notifications.claim_subscription(db, ticket, proof | {"host": "dsh"}) is None


def test_web_schedule_advice_uses_revision_and_becomes_false_on_pause(db):
    ticket = subscribe(db, "dsh", channel="scheduled_check")
    first = {"revision": "r1", "allow_reschedule": True, "next_at": AT}
    assert notifications.set_schedule(db, ticket, first, expected_revision=None)
    assert not notifications.set_schedule(db, ticket, first, expected_revision="stale")
    notifications.set_subscription_state(db, ticket, "paused")
    assert not notifications.set_schedule(db, ticket, first, expected_revision="r1")
    advice = db.execute("""
        SELECT json_extract(schedule_json,'$.allow_reschedule'),json_extract(schedule_json,'$.next_at')
        FROM v026_subscription WHERE ticket=?
    """, (ticket,)).fetchone()
    assert tuple(advice) == (0, None)
