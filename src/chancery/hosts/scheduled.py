"""DSH Web one-shot checks on an explicitly configured origin connection."""

import json
import sqlite3
from time import monotonic
from uuid import uuid4

from chancery.common import fingerprint
from chancery.state.v026_notifications import notifications
from chancery.tasks.records import LIVE_STATES, turn_row

from . import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT, events, retry_busy, wake_plan, write_busy
from . import notifications as reminders
from .notifications import event_key, operation_of, projected_recovery, publish_current, revoked, subscription
from .render import notification_entry, notification_frame, scheduled_check_reply, wait_entry

CHECK_WRITE_SECONDS = 2


def _origin(db, call, ticket):
    return db.execute("""
        SELECT * FROM v026_subscription
        WHERE ticket=? AND host='dsh' AND channel='scheduled_check' AND binding_level='origin_connection'
          AND connection_id=?
    """, (ticket, call.log.connection_id)).fetchone()


def _recovery(db, state, operation, projected):
    recovery = projected_recovery(projected)
    if recovery is None and any(events.awaiting_recovery({"event": event["kind"], **event["facts"]})
                                for event in projected.values()):
        # The local-end event remains readable during recovery. Keep the
        # next check when the original operation is under active recovery.
        return reminders.operation_recovery(db, state, operation)
    return recovery


def _advise(db, row, at, *, running):
    body = scheduled_check_reply({}, operation_running=running, subscription_state=row["state"],
                                 interval_seconds=row["progress_interval_seconds"])
    advice = body["scheduled_check"]
    allow = advice["allow_reschedule"]
    old = json.loads(row["schedule_json"] or "{}")
    if old.get("allow_reschedule") is allow and (not allow or old["next_at"] > wake_plan._stamp(at)):
        return {**old, **advice}
    saved = {"revision": uuid4().hex, "allow_reschedule": allow,
             "next_at": wake_plan._after(at, advice["interval_seconds"]) if allow else None}
    if not notifications.set_schedule(db, row["ticket"], saved, expected_revision=old.get("revision")):
        raise RuntimeError("Scheduled check advice changed during registration")
    return {**saved, **advice}


def receipt(state, call, body):
    operation = operation_of(body)
    host, connection = call.caller.family, call.log.connection_id
    recipient = fingerprint([host, connection, "scheduled_check"])
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        if revoked(db, operation) or (origin := events.original(db, operation)) is None:
            return None
        task = wake_plan.task_for(db, body)
        interval = wake_plan.interval(task) if task is not None else None
        if interval is None:
            return None
        if body.get("replayed"):
            row = db.execute("""
                SELECT * FROM v026_subscription
                WHERE provider=? AND task_id=? AND operation_id=? AND recipient_key=?
            """, (operation.provider, operation.task_id, operation.operation_id, recipient)).fetchone()
        else:
            ticket = notifications.subscribe(db, operation, {
                "host": host, "recipient_key": recipient, "host_session": None, "host_context": None,
                "connection_id": connection, "origin_invocation_id": call.invocation_id, "channel": "scheduled_check",
                "progress_interval_seconds": interval,
            })
            row = subscription(db, ticket)
        if row is None or row["state"] != "active":
            return None
        at = wake_plan.now()
        projected = publish_current(db, state, operation, interval, at)
        recovery = _recovery(db, state, operation, projected)
        advice = _advise(db, row, at, running=recovery is not None
                         or events.codex_completion_pending(db, operation)
                         or json.loads(origin["outcome_json"])["state"] in LIVE_STATES)
    entry = notification_entry(row["ticket"])
    result = {"mode": "scheduled_check", "host": host, "state": row["state"], "bound": True,
              "can_end_turn": False, "events": list(events.EVENT_KINDS), "ticket": row["ticket"],
              "scheduled_check": advice, "read": entry, "fallback_read": wait_entry(body)}
    if recovery is not None:
        result["recovery"] = recovery
    if advice["allow_reschedule"]:
        result["host_action"] = {"kind": "one_shot_schedule", "interval_seconds": advice["interval_seconds"],
                                 "message": "机枢院提醒。定时回查入口 wait " + json.dumps(entry["arguments"])}
        result["hint"] = "在原会话成功登记一次性 Schedule 后即可结束本轮。"
    else:
        result["hint"] = "请按回执立即读回原操作。"
    return result


def _proof(row, pending):
    return {"ticket": row["ticket"], "operation_id": row["operation_id"], "event_id": pending["event_id"],
            "revision": pending["event"]["revision"], "host": row["host"], "via": "origin_connection",
            "connection_id": row["connection_id"]}


def _next_event(db, row, projected, token):
    for pending in notifications.pending_deliveries(db, row["ticket"], limit=32):
        if event_key(pending["event"]) in projected:
            continue
        proof = _proof(row, pending)
        notice = pending["notification_id"]
        suppression = uuid4().hex
        if notifications.claim_delivery(db, notice, {**proof, "token": suppression}):
            notifications.record_delivery(db, notice, "suppressed", claim_token=suppression,
                                          facts={"reason": "original_revision_superseded"})
    for pending in notifications.pending_deliveries(db, row["ticket"], limit=1, current=projected):
        proof = _proof(row, pending)
        notice = pending["notification_id"]
        if notifications.claim_delivery(db, notice, {**proof, "token": token}):
            return projected[event_key(pending["event"])], notice, proof
    return None


def read(state, call, ticket):
    with state.read() as db:
        row = _origin(db, call, ticket)
        if row is None:
            return None
        original = {"task_id": row["task_id"], "operation_id": row["operation_id"], "turn_id": None}
    try:
        body, selected = retry_busy(lambda: _read_once(state, call, ticket), monotonic() + CHECK_WRITE_SECONDS)
    except sqlite3.OperationalError as exc:
        if not write_busy(exc):
            raise
        return {**original, "ref": original, "provider": row["provider"], "source": "机枢院提醒",
                "notification_id": ticket, "state": "check_unavailable", "read": wait_entry(original),
                "wait_timed_out": False, "scheduled_check": {"allow_reschedule": False, "next_at": None},
                "next_read": notification_entry(ticket),
                "hint": "状态库暂忙。请立即重试这次回查，或按原操作用 wait 查证。"}
    if selected is not None:
        _, notice, proof = selected
        call.schedule_read = ticket, notice, proof
    return body


def _read_once(state, call, ticket):
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        row = _origin(db, call, ticket)
        if row is None:
            return None, None
        operation = operation_of(row)
        if row["state"] != "closed" and revoked(db, operation):
            notifications.set_subscription_state(db, ticket, "closed")
            row = subscription(db, ticket)
        origin = events.original(db, operation)
        turn = turn_row(db, operation.operation_id, operation.provider)
        terminal = turn is not None and turn["terminal_kind"] is not None
        running = not terminal and origin is not None and json.loads(origin["outcome_json"])["state"] in LIVE_STATES
        ref = {"task_id": operation.task_id, "operation_id": operation.operation_id,
               "turn_id": turn["turn_id"] if turn is not None else None}
        at = wake_plan.now()
        selected = recovery = None
        backlog = False
        if row["state"] == "active":
            _recover_reads(db, row)
            row = subscription(db, ticket)
        if row["state"] == "active":
            projected = publish_current(db, state, operation, row["progress_interval_seconds"], at)
            selected = _next_event(db, row, projected, call.invocation_id)
            recovery = _recovery(db, state, operation, projected)
            if selected is not None:
                call.ensure_durable(db)
            backlog = bool(notifications.pending_deliveries(db, ticket, limit=1, current=projected))
            if selected is None and terminal and notifications.close_settled(db, ticket, operation):
                row = subscription(db, ticket)
        advice = _advise(db, row, at, running=running or recovery is not None
                         or (row["state"] == "active" and events.codex_completion_pending(db, operation)))
        if selected is not None:
            event, _, _ = selected
            item = events.reminder_item(db, event)
            item = events.request_guidance(state, db, item)
            body = json.loads(notification_frame(item, ceiling=CODEX_CEILING_BYTES))
        elif recovery is not None:
            item = events.recovery_notice(db, operation, recovery)
            body = json.loads(notification_frame(item, ceiling=CODEX_CEILING_BYTES))
            # A recovery snapshot remains readable after its event was
            # claimed. Only a newly claimed revision carries an event.
            body.pop("event")
        else:
            name, message = {
                "paused": ("check_paused", "提醒已暂停"),
                "closed": ("check_closed", "提醒已停用"),
                "active": ("no_new_event", "无新事件"),
            }[row["state"]]
            body = {"source": "机枢院提醒", "state": name, "message": message,
                    "ref": ref, "read": wait_entry(ref), "prompt_terminal": terminal, "final": False}
        if backlog and not advice["allow_reschedule"]:
            hint = "还有已经到达的提醒，请立即按 next_read 回查。"
            if body.get("hint"):
                hint = f"{body['hint']} 处理本条后，按 next_read 回查已到达的提醒。"
            body.update(next_read=notification_entry(ticket), pending_event=True, hint=hint)
        elif selected is None and row["state"] == "active" and (uncertain := _uncertain(db, ticket)):
            body.update(state=uncertain, hint="请用原操作的 wait 入口查证已有提醒。")
        return ({**body, **body["ref"], "provider": operation.provider, "notification_id": ticket,
                 "wait_timed_out": False, "scheduled_check": advice}, selected)


def _uncertain(db, ticket):
    row = db.execute("""
        SELECT state FROM v026_delivery WHERE ticket=? AND state IN ('claimed','delivery_unknown')
        ORDER BY state DESC LIMIT 1
    """, (ticket,)).fetchone()
    if row is not None:
        return "delivery_unknown" if row[0] == "delivery_unknown" else "check_in_progress"


def _record_read(db, notice, proof, token, *, sent, complete):
    phase = "host_received" if complete else "not_sent" if sent == 0 else "delivery_unknown"
    if notifications.record_delivery(db, notice, phase, claim_token=token,
                                     facts={"source": "scheduled_check_stdout", "invocation_id": token}):
        if complete:
            notifications.consume(db, notice, {**proof, "read_invocation_id": token})


def _recover_reads(db, row):
    # The output writer can miss a receipt while the DB is busy. Its durable
    # audit is sufficient to reconcile that reservation on the original pipe.
    for delivery in db.execute("""
        SELECT d.notification_id,d.event_id,e.revision,a.invocation_id,a.output_json
        FROM v026_delivery d JOIN v026_event e USING(event_id)
        JOIN call_audit a ON a.invocation_id=json_extract(d.claim_json,'$.token')
        WHERE d.ticket=? AND d.state='claimed' AND a.published_seq IS NOT NULL
          AND a.tool='wait' AND a.connection_id=?
        LIMIT 32
    """, (row["ticket"], row["connection_id"])).fetchall():
        out = json.loads(delivery["output_json"])
        exact = out.get("notification_id") == row["ticket"] and out.get("is_error") is False
        sent = out.get("bytes_written") if exact else 0
        complete = exact and out.get("flushed") is True and type(sent) is int and sent > 0 and sent == out.get("frame_bytes")
        proof = _proof(row, {"event_id": delivery["event_id"], "event": {"revision": delivery["revision"]}})
        _record_read(db, delivery["notification_id"], proof, delivery["invocation_id"], sent=sent, complete=complete)


def finish_read(state, call, *, flushed, sent):
    ticket, notice, proof = call.schedule_read
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        row = _origin(db, call, ticket)
        if row is None or revoked(db, operation_of(row)):
            return
        matched = getattr(call, "schedule_reply", False)
        _record_read(db, notice, proof, call.invocation_id, sent=sent if matched else 0, complete=flushed and matched)
