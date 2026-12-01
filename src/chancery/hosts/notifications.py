"""Original-operation registration and readback for native watch receipts."""

import json
from uuid import uuid4

from chancery.common import dumps, fingerprint
from chancery.state.v026 import OperationRef
from chancery.state.v026_notifications import notifications
from chancery.tasks.recovery import recovery_observation

from . import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT, events, wake_plan
from .render import WATCH_REHANG, notification_frame, pending_watch_receipt


WATCH_HOSTS = frozenset({"kimi", "dsh"})


def operation_of(row):
    return OperationRef(row["provider"], row["task_id"], row["operation_id"])


def _scope(operation):
    return operation.provider, operation.task_id, operation.operation_id


def revoked(db, operation):
    # A cancel request can fail or race the original terminal. Only the
    # explicit close barrier revokes subscriptions on the task.
    return db.execute("SELECT 1 FROM v026_task_close WHERE provider=? AND task_id=?",
                      _scope(operation)[:2]).fetchone() is not None


def subscription(db, ticket):
    return db.execute("SELECT * FROM v026_subscription WHERE ticket=?", (ticket,)).fetchone()


def direct_subscription(db, operation, host, session, context):
    return db.execute("""
        SELECT * FROM v026_subscription WHERE (provider,task_id,operation_id)=(?,?,?)
          AND host=? AND host_session=? AND host_context=? AND channel='event_wake'
    """, (*_scope(operation), host, session, context)).fetchone()


def register_direct(db, operation, transport, context, interval):
    """Preserve a verified channel's original audit binding alongside its transport."""
    if not context or not transport["host_session"] or revoked(db, operation):
        return None
    origin = db.execute("SELECT connection_id FROM call_audit WHERE invocation_id=?",
                        (transport["origin_invocation_id"],)).fetchone()
    if origin is None or not db.execute("SELECT 1 FROM v026_operation WHERE (provider,task_id,operation_id)=(?,?,?)",
                                        _scope(operation)).fetchone():
        return None
    host, session = transport["host"], transport["host_session"]
    ticket = notifications.subscribe(db, operation, {
        "host": host, "recipient_key": fingerprint([host, session, context, "event_wake"]),
        "host_session": session, "host_context": context, "connection_id": origin["connection_id"],
        "origin_invocation_id": transport["origin_invocation_id"], "channel": "event_wake",
        "progress_interval_seconds": interval,
    })
    table = "codex_host_subscription" if operation.provider == "codex" else "host_subscription"
    db.execute(f"""
        UPDATE {table} SET binding_json=json_set(binding_json,'$.notification_ticket',?)
        WHERE ticket=? AND json_extract(binding_json,'$.notification_ticket') IS NOT ?
    """, (ticket, transport["ticket"], ticket))
    return ticket


def event_key(event):
    return event["kind"], event["revision"]


def operation_recovery(db, state, operation):
    task = wake_plan.task_for(db, {"provider": operation.provider, "task_id": operation.task_id})
    if task is not None and task["current_operation_id"] == operation.operation_id:
        return recovery_observation(state, task)


def current(db, state, operation, interval, at):
    return {event_key(event): event for event in
            events.current(db, state.state_root_id, operation, at=at, interval_seconds=interval,
                           recovery=operation_recovery(db, state, operation))}


def projected_recovery(projected):
    return next((event["facts"]["recovery"] for event in projected.values() if "recovery" in event["facts"]), None)


def unpublished(db, operation, current_events):
    saved = db.execute("""
        SELECT e.kind,e.revision FROM json_each(?) j JOIN v026_event e
        ON (e.provider,e.task_id,e.operation_id,e.kind,e.revision)=
           (?,?,?,json_extract(j.value,'$[0]'),json_extract(j.value,'$[1]'))
    """, (dumps(list(current_events)), *_scope(operation)))
    return current_events.keys() - {tuple(row) for row in saved}


def publish_current(db, state, operation, interval, at):
    projected = current(db, state, operation, interval, at)
    missing = unpublished(db, operation, projected) if projected else ()
    for key, event in projected.items():
        if key in missing:
            notifications.publish(db, event)
    return projected


def _original_watch(db, operation, host, connection):
    return db.execute("""
        SELECT * FROM v026_subscription WHERE (provider,task_id,operation_id)=(?,?,?)
          AND host=? AND connection_id=? AND channel='event_wake'
    """, (*_scope(operation), host, connection)).fetchone()


def watch_receipt(state, call, body, command, state_dir):
    operation = operation_of(body)
    host, connection = call.caller.family, call.log.connection_id
    with state.read() as db:
        row = _original_watch(db, operation, host, connection)
        if revoked(db, operation):
            return None
    if row is None and not body.get("replayed"):
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            if revoked(db, operation) or events.original(db, operation) is None:
                return None
            task = wake_plan.task_for(db, body)
            interval = wake_plan.interval(task) if task is not None else None
            ticket = notifications.subscribe(db, operation, {
                "host": host, "recipient_key": fingerprint([host, connection, "event_wake"]),
                "host_session": None, "host_context": None, "connection_id": connection,
                "origin_invocation_id": call.invocation_id, "channel": "event_wake",
                "progress_interval_seconds": interval,
            })
            publish_current(db, state, operation, interval, wake_plan.now())
            row = subscription(db, ticket)
    if row is None or row["state"] not in {"pending_binding", "active"}:
        return None
    return pending_watch_receipt(body, host=host, command=command, state_dir=state_dir, ticket=row["ticket"],
                                 events=events.EVENT_KINDS, state=row["state"])


def _watch_proof(row, event_id, revision):
    return {"ticket": row["ticket"], "operation_id": row["operation_id"], "event_id": event_id,
            "revision": revision, "host": row["host"], "via": "watch_ticket",
            "host_session": row["host_session"], "host_context": row["host_context"]}


def _watch_item(item):
    if item["event"] not in events.SETTLED_KINDS or events.awaiting_recovery(item):
        return {**item, "continuation_hint": WATCH_REHANG}
    return item


def claim_next(db, row, projected, ceiling):
    """Suppress stale revisions and claim one current frame under the same write lock."""
    for pending in notifications.pending_deliveries(db, row["ticket"], limit=32):
        notice = pending["notification_id"]
        saved = pending["event"]
        event = projected.get(event_key(saved))
        if event is not None:
            continue
        token = uuid4().hex
        claim = {**_watch_proof(row, pending["event_id"], saved["revision"]), "token": token}
        if notifications.claim_delivery(db, notice, claim):
            notifications.record_delivery(db, notice, "suppressed", claim_token=token,
                                          facts={"reason": "original_revision_superseded"})
    for pending in notifications.pending_deliveries(db, row["ticket"], limit=1, current=projected):
        notice = pending["notification_id"]
        saved = pending["event"]
        token = uuid4().hex
        claim = {**_watch_proof(row, pending["event_id"], saved["revision"]), "token": token}
        if not notifications.claim_delivery(db, notice, claim):
            continue
        # Keep native job output compact. The bound notification read carries the full configuration.
        item = events.reminder_item(db, projected[event_key(saved)], include_configuration=False)
        item = events.request_guidance(None, db, item)
        frame = notification_frame(_watch_item(item), ceiling=ceiling, notification_id=notice)
        return notice, token, frame


def close_settled(db, ticket, operation):
    """Retire after stale deliveries are suppressed, even if no new read occurs."""
    if db.execute("""
        SELECT 1 WHERE (
          EXISTS (SELECT 1 FROM v026_native_terminal WHERE (provider,task_id,operation_id)=(?,?,?))
          OR EXISTS (SELECT 1 FROM v026_capacity WHERE (provider,task_id,operation_id)=(?,?,?) AND state='released')
        ) AND NOT EXISTS (
          SELECT 1 FROM v026_delivery WHERE ticket=? AND state NOT IN ('consumed','suppressed')
        )
    """, (*_scope(operation), *_scope(operation), ticket)).fetchone():
        notifications.set_subscription_state(db, ticket, "closed")
        return True
    return False


def _watched_delivery(db, call, notice):
    return db.execute("""
        SELECT s.*,d.event_id,d.state AS delivery_state,d.claim_json,d.delivery_json,
               e.kind,e.revision,e.binding_json,e.facts_json
        FROM v026_delivery d JOIN v026_subscription s USING(ticket) JOIN v026_event e USING(event_id)
        WHERE d.notification_id=? AND s.host=? AND s.connection_id=? AND s.channel='event_wake'
          AND (s.state='active' AND d.state IN ('claimed','delivery_unknown','host_received','consumed')
               OR s.state='closed' AND d.state='consumed')
    """, (notice, call.caller.family, call.log.connection_id)).fetchone()


def read_watch(state, call, notice):
    """Read the exact claimed revision through the subscription's original connection."""
    with state.read() as db:
        row = _watched_delivery(db, call, notice)
        if row is None or revoked(db, operation_of(row)):
            return None
        proof = _watch_proof(row, row["event_id"], row["revision"])
        claim = json.loads(row["claim_json"] or "{}")
        delivery = json.loads(row["delivery_json"] or "{}")
        if not claim.get("token") or any(claim.get(key) != value for key, value in proof.items()):
            return None
        fully_written = delivery.get("source") == "watch_stdout" and delivery.get("fully_written") is True
        event = {"kind": row["kind"], "revision": row["revision"], "binding": json.loads(row["binding_json"]),
                 "facts": json.loads(row["facts_json"])}
        projected = current(db, state, operation_of(row), row["progress_interval_seconds"], wake_plan.now())
        latest = projected.get(event_key(event))
        # A historical reminder remains readable. Flag it when its original revision has changed.
        item = events.reminder_item(db, latest or event)
        if latest is not None:
            item = events.request_guidance(state, db, item)
        if latest is None and item["event"] not in events.SETTLED_KINDS:
            if recovery := projected_recovery(projected):
                item = events.recovery_notice(db, operation_of(row), recovery)
        if latest is None and event["kind"] == "needs_interaction":
            item.pop("request_id", None)
            item.pop("generation", None)
            if not item.get("recovery") and events.request_event(item):
                item["reason"] = "original_revision_superseded"
        body = json.loads(notification_frame(_watch_item(item), ceiling=CODEX_CEILING_BYTES))
        if row["delivery_state"] != "consumed":
            call.watch_read = notice, proof
        return {**body, **events.ref(item), "provider": row["provider"], "notification_id": notice,
                "delivery_state": "host_received" if fully_written else "delivery_unknown",
                "wait_timed_out": False, "superseded": latest is None}


def finish_watch_read(state, call):
    notice, proof = call.watch_read
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        row = _watched_delivery(db, call, notice)
        if row is not None and not revoked(db, operation_of(row)):
            call.ensure_durable(db)
            notifications.consume(db, notice, {**proof, "read_invocation_id": call.invocation_id})
