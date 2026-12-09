"""Native watch jobs using Mode B subscriptions and delivery leases."""

from dataclasses import asdict
from contextlib import contextmanager
from hashlib import sha256
import os
from threading import Event
from time import monotonic

from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import DeliveryReceipt, RecipientProof, Subscription
from chancery.state.v026_notifications import agy_read_key
from . import agy, render
from .modeb import (
    _agy_origin_live, _secret_matches, agy_watch_key, current_event, delivery_rows, hook_audit, item_for, origin_flushed,
    scope, subscription, valid_subscription,
)
from .watch import WATCH_BYTES, WATCH_SECONDS, _reply, collect_identity


def _bind(state, ticket, secret, environ):
    with state.read() as db:
        row = subscription(db, ticket)
        if (row is None or row["host"] not in WATCH_SECONDS or row["channel"] != "event_wake"
                or not valid_subscription(state, row, pending=True) or not origin_flushed(row)):
            return None
    host = row["host"]
    identity = collect_identity(host, environ)
    session, level = identity.session_id, identity.binding_level
    if host == "agy":
        origin = load_json(row["context"])
        if (session is None or not _agy_origin_live(state, row, origin)
                or row["level"] == "pending" and not _secret_matches(origin.get("claim_sha256"), secret)):
            return None
    if row["state"] == "active":
        if row["level"] == "session" and row["session"] != session:
            return None
        return row
    if level == "pending" or level == "ticket_only" and host != "kimi":
        return None
    with state.write() as tx:
        row = subscription(tx._db, ticket)
        if row is None or not valid_subscription(state, row, pending=True):
            return None
        if host == "agy" and not _agy_origin_live(state, row, origin):
            return None
        if row["state"] == "active":
            return row if (row["level"], row["session"]) == (level, session) else None
        state.notification_store.subscribe(tx, Subscription(
            scope(row), row["origin"], row["conn"], host, row["recipient_key"], level, session,
            row["context"], ticket=ticket, schedule=load_json(row["schedule"]),
        ))
        hook_audit(tx, tool="watch_bind", host=host, connection=row["conn"], session=session,
                   context=row["context"], ref=scope(row))
        return subscription(tx._db, ticket)


def deliver_one(state, row, output, deadline, *, make_frame, write_frame, from_connection=None):
    """Reserve, write once and record the pipe result while the lease stays held."""
    notice, host = row["notification_id"], row["host"]
    lease = state.leases.try_acquire("host", f"delivery:{notice}")
    if lease is None:
        return None
    store = state.notification_store
    with lease:
        with state.write() as tx:
            current = delivery_rows(tx._db, notice=notice)
            if not current:
                return None
            row = current[0]
            if not valid_subscription(state, row) or not origin_flushed(row) or not current_event(tx._db, row):
                return None
            # MCP shutdown can release the origin after the watcher reads its pending events.
            if host == "agy" and not _agy_origin_live(state, row, load_json(row["context"])):
                return None
            if store.recover_delivery(tx, notice, lease=lease):
                hook_audit(tx, tool="watch_recover", host=host, connection=row["conn"],
                           session=row["session"], context=row["context"], ref=scope(row))
                return None
            if row["delivery_state"] not in ("pending", "not_sent"):
                return None
            recipient = RecipientProof(host, from_connection or row["conn"], row["session"], row["context"])
            claim = store.claim_delivery(tx, notice, recipient, lease=lease)
            if claim is None:
                return None
            frame = make_frame(item_for(row), claim, row)
            hook_audit(tx, tool="watch_claim", host=host, connection=recipient.conn,
                       session=row["session"], context=row["context"], ref=scope(row))
        delivery = write_frame(output, frame, deadline)
        with state.write() as tx:
            store.record_delivery(tx, claim, delivery, lease=lease)
            hook_audit(tx, tool="watch_delivery", host=host, connection=recipient.conn,
                       session=row["session"], context=row["context"], ref=scope(row),
                       failure=None if delivery.flushed else "notification_delivery_unconfirmed",
                       receipt=delivery, wire_sha=sha256(frame).hexdigest())
        return delivery.flushed


def _rows(state, ticket):
    with state.read() as db:
        row = subscription(db, ticket)
        if row is None or not valid_subscription(state, row) or not origin_flushed(row):
            return None, ()
        return row, tuple(event for event in delivery_rows(db, ticket=ticket)
                          if event["delivery_state"] in ("claimed", "pending", "not_sent") and current_event(db, event))


@contextmanager
def _listening(state, row, lease):
    from chancery.state.modeb_audit import wait_facts

    with lease:
        if row["host"] != "agy":
            yield
            return
        key = agy_watch_key(row["ticket"])
        with state.write() as tx:
            lease.verify()
            tx.put_meta("host", key, wait_facts(state, row["conn"], row["session"], row["context"],
                                               [row["task_id"]], lease))
            hook_audit(tx, tool="watch_listen", host="agy", connection=row["conn"],
                       session=row["session"], context=row["context"], ref=scope(row))
        try:
            yield
        finally:
            with state.write() as tx:
                tx.delete_meta("host", key)
                hook_audit(tx, tool="watch_unlisten", host="agy", connection=row["conn"],
                           session=row["session"], context=row["context"], ref=scope(row))


def run(state, ticket, secret, output, *, started, environ=None):
    from .modeb_codex import _write

    environ = os.environ if environ is None else environ
    deadline = started + 2
    wake = Event()
    unsubscribe = state.changes.subscribe(wake.set)
    try:
        while (row := _bind(state, ticket, secret, environ)) is None:
            if monotonic() >= deadline:
                _reply(output, "watch_binding_unverified", "未能核实票据与当前宿主会话，请用原派发回执的 wait 入口。")
                return 0
            wake.wait(min(.15, max(0, deadline - monotonic())))
            wake.clear()
        host = row["host"]
        lease = state.leases.try_acquire("host", f"watch:{ticket}")
        if lease is None:
            _reply(output, "watch_already_running", "票据已有后台监听，请沿原回执核对绑定。")
            return 0

        def frame(item, claim, sub):
            read_id = claim.delivery.notification_id
            if host == "agy" and load_json(sub["context"]).get("claim_sha256"):
                read_id += "." + agy_read_key(claim.token)
            return render.notification_frame(item, ceiling=WATCH_BYTES[host], notification_id=read_id)

        deadline = started + WATCH_SECONDS[host]
        with _listening(state, row, lease):
            while monotonic() < deadline:
                wake.clear()
                row, events = _rows(state, ticket)
                if row is None or host == "agy" and not _agy_origin_live(state, row, load_json(row["context"])):
                    break
                for event in events:
                    result = deliver_one(state, event, output, deadline, make_frame=frame,
                                         write_frame=lambda stream, data, _until: _write(stream, data))
                    if result is not None:
                        return 0 if result else 1
                if not row["active"] and not events:
                    break
                wake.wait(min(1 if host == "agy" else 2, max(0, deadline - monotonic())))
        if row is not None:
            _reply(output, "watch_ended", "请按原回执回读操作。", operation=scope(row), turn_id=row["turn_id"])
        return 0
    finally:
        unsubscribe()
