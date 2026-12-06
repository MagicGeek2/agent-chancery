"""Original-operation registration and readback for native watch receipts."""

from hashlib import sha256
import json
from secrets import token_urlsafe
from uuid import uuid4

from chancery.common import ToolError, dumps, fingerprint
from chancery.state.v026 import WATCH_HOSTS, OperationRef
from chancery.state.v026_notifications import agy_origin, agy_read_key, agy_reader_matches, agy_secret_matches, notifications
from chancery.state.v026_schema import subscription_layout
from chancery.tasks.recovery import recovery_observation

from . import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT, agy, events, render, wake_plan
from .render import WATCH_REHANG, notification_body, notification_frame, pending_watch_receipt, wait_entry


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


def current(db, state, operation, interval, at, *, deadlines=None):
    return {event_key(event): event for event in
            events.current(db, state.state_root_id, operation, at=at, interval_seconds=interval,
                           recovery=operation_recovery(db, state, operation), deadlines=deadlines)}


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


def watch_receipt(state, call, body, command, state_dir, *, fallback, agy_connection=None):
    operation = operation_of(body)
    host, connection = call.caller.family, call.log.connection_id
    with state.read() as db:
        if host == "agy" and subscription_layout(db) != "agy":
            return {**fallback, "state": "failed", "reason": "agy_subscription_upgrade_required"}
        row = _original_watch(db, operation, host, connection)
        if revoked(db, operation):
            return None
    context = claim = status = None
    if host == "agy":
        owner = (agy_connection.open() if row is None and not body.get("replayed")
                 else agy_connection.context)
        if owner is None:
            return {**fallback, "state": "failed", "reason": "agy_origin_unverified"}
        session = agy.session_id()
        if row is not None:
            origin = agy_origin(row["host_context"])
            if origin is None or owner != origin["owner"] or not _agy_session_matches(row, origin, session):
                return {**fallback, "state": "binding_unverified", "reason": "agy_conversation_unverified"}
        elif not body.get("replayed"):
            origin = {"owner": owner, "session": session}
            if session is None:
                claim, status = token_urlsafe(32), token_urlsafe(32)
                origin.update(claim_sha256=sha256(claim.encode()).hexdigest(),
                              status_sha256=sha256(status.encode()).hexdigest())
            context = dumps(origin, sort_keys=True)
    if row is None and not body.get("replayed"):
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            if revoked(db, operation) or events.original(db, operation) is None:
                return None
            task = wake_plan.task_for(db, body)
            interval = wake_plan.interval(task) if task is not None else None
            ticket = notifications.subscribe(db, operation, {
                "host": host, "recipient_key": fingerprint([host, connection, "event_wake"]),
                "host_session": None, "host_context": context, "connection_id": connection,
                "origin_invocation_id": call.invocation_id, "channel": "event_wake",
                "progress_interval_seconds": interval,
            })
            publish_current(db, state, operation, interval, wake_plan.now())
            row = subscription(db, ticket)
    if row is None or row["state"] not in {"pending_binding", "active"}:
        return None
    if host == "agy":
        return agy.receipt(body, row, command, state.root, events.EVENT_KINDS, claim=claim, status=status)
    return pending_watch_receipt(body, host=host, command=command, state_dir=state_dir, ticket=row["ticket"],
                                 events=events.EVENT_KINDS, state=row["state"])


def _agy_session_matches(row, origin, session):
    return session is not None and session == (row["host_session"] or origin.get("session"))


def _agy_status(db, state, item, row, *, authorized):
    status, bound, listening = "binding_unverified", False, False
    reason = "agy_conversation_unverified"
    if authorized:
        status = "closed" if revoked(db, operation_of(row)) else row["state"]
        bound = status == "active" and row["binding_level"] == "session"
        listening = bound and agy.watch_alive(state.root, row["ticket"])
        reason = {
            "pending_binding": "awaiting_native_binding",
            "active": "session_bound" if listening else "watch_inactive",
            "paused": "subscription_paused",
            "closed": "subscription_closed",
        }[status]
    return {"host": "agy", "state": status, "bound": bound, "can_end_turn": listening, "reason": reason,
            "mode": "event_wake" if status in {"pending_binding", "active"} else "wait_only",
            "read": wait_entry(item)}


def watch_status(state, call, body, context):
    """Add a read-only observation of the agy subscription on the original MCP connection."""
    connection, session = call.log.connection_id, agy.session_id()

    def observe(db, item):
        if not all(item.get(key) for key in ("provider", "task_id", "operation_id")):
            return item
        operation = operation_of(item)
        row = _original_watch(db, operation, "agy", connection)
        if row is not None:
            origin = agy_origin(row["host_context"])
            if origin is not None and origin["owner"] != context:
                return item
            authorized = origin is not None and _agy_session_matches(row, origin, session)
            return {**item, "notification": _agy_status(db, state, item, row, authorized=authorized)}
        origin = db.execute("""
            SELECT 1 FROM call_audit WHERE (provider,task_id,operation_id)=(?,?,?)
            AND connection_id=? AND tool IN ('dispatch','followup')
            AND json_type(output_json,'$.admitted')='true'
        """, (*_scope(operation), connection)).fetchone()
        if origin is None:
            return item
        if subscription_layout(db) == "legacy":
            reason = "agy_subscription_upgrade_required"
        else:
            reason = "notification_registration_unavailable" if context else "agy_origin_unverified"
        return {**item, "notification": {"host": "agy", "state": "failed", "bound": False, "mode": "wait_only",
                                         "can_end_turn": False, "reason": reason, "read": wait_entry(item)}}

    with state.read() as db:
        body = observe(db, body)
        return {**body, **{
            key: [observe(db, item) for item in body[key]]
            for key in ("completed", "in_flight", "needs_interaction", "unknown")
            if isinstance(body.get(key), list)
        }}


def _read_agy_status(db, state, call, ticket, owner, secret):
    row = db.execute("""
        SELECT * FROM v026_subscription WHERE ticket=? AND host='agy' AND channel='event_wake' AND connection_id=?
    """, (ticket, call.log.connection_id)).fetchone()
    origin = agy_origin(row["host_context"]) if row is not None else None
    if origin is None or not owner or owner != origin["owner"]:
        return None
    session = agy.session_id()
    authorized = (_agy_session_matches(row, origin, session) if session is not None
                  else agy_secret_matches(secret, origin.get("status_sha256")))
    if not authorized:
        return None
    return {"notification_id": ticket, "wait_timed_out": False,
            "notification": _agy_status(db, state, dict(row), row, authorized=True)}


def _watch_proof(row, event_id, revision):
    return {"ticket": row["ticket"], "operation_id": row["operation_id"], "event_id": event_id,
            "revision": revision, "host": row["host"], "via": "watch_ticket",
            "host_session": row["host_session"], "host_context": row["host_context"],
            **({"connection_id": row["connection_id"]} if row["host"] == "agy" else {})}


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
        read_id = notice
        if row["host"] == "agy" and (origin := agy_origin(row["host_context"])) and origin.get("session") is None:
            read_id = f"{notice}.{agy_read_key(token)}"
        frame = notification_frame(_watch_item(item), ceiling=ceiling, notification_id=read_id)
        return notice, token, frame

def _watched_delivery(db, call, notice):
    return db.execute("""
        SELECT s.*,d.event_id,d.state AS delivery_state,d.claim_json,d.delivery_json,
               e.kind,e.revision,e.binding_json,e.facts_json
        FROM v026_delivery d JOIN v026_subscription s USING(ticket) JOIN v026_event e USING(event_id)
        WHERE d.notification_id=? AND s.host=? AND s.connection_id=? AND s.channel='event_wake'
          AND (s.state='active' AND d.state IN ('claimed','delivery_unknown','host_received','consumed')
               OR s.state='closed' AND d.state='consumed')
    """, (notice, call.caller.family, call.log.connection_id)).fetchone()


def read_watch(state, call, notice, *, context=None):
    """Read the exact claimed revision through the subscription's original connection."""
    with state.read() as db:
        reader = None
        if call.caller.family == "agy":
            if ".status." in notice:
                ticket, _, secret = notice.partition(".status.")
                return _read_agy_status(db, state, call, ticket, context, secret)
            notice, _, credential = notice.partition(".")
            reader = {"owner": context, "session": agy.session_id(), "credential": credential}
        row = _watched_delivery(db, call, notice)
        if row is None or revoked(db, operation_of(row)) or reader is not None and not agy_reader_matches(row, **reader):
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
        from chancery.api.stdio import _tool_body

        extra = {**events.ref(item), "provider": row["provider"], "notification_id": notice,
                 "delivery_state": "host_received" if fully_written else "delivery_unknown",
                 "wait_timed_out": False, "superseded": latest is None}

        def fits(candidate):
            return len(_tool_body(call.rpc_id, {**candidate, **extra}, False)) <= CODEX_CEILING_BYTES

        try:
            body, _ = notification_body(_watch_item(item) if latest is not None else item, fits=fits)
        except render.NotificationBudgetError as exc:
            raise ToolError("notification_frame_budget", "Use the original dispatch receipt's wait entry.") from exc
        if row["delivery_state"] != "consumed":
            call.watch_read = notice, proof, reader
        return {**body, **extra}


def finish_watch_read(state, call):
    notice, proof, reader = call.watch_read
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        row = _watched_delivery(db, call, notice)
        if row is not None and not revoked(db, operation_of(row)):
            call.ensure_durable(db)
            notifications.consume(db, notice, {**proof, "read_invocation_id": call.invocation_id}, agy_reader=reader)
