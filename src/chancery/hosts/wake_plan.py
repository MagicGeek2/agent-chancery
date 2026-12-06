"""Keep each Claude subscription's listening window and optional progress schedule."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import json

from chancery.state.codex_payload import decode_payload
from chancery.tasks.records import delivery, operation_row, prompt_action, turn_row


QUIET_SECONDS = {"model": 900, "tool": 1800, "other": 300, "waiting_start": 300}
WATCH_WINDOW_SECONDS = 7200
TOOL_TYPES = frozenset({
    "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
    "collabAgentToolCall", "webSearch", "imageGeneration",
})


def _stamp(value):
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _after(now, seconds):
    try:
        return _stamp(now + timedelta(seconds=seconds))
    except OverflowError:
        return _stamp(datetime.max.replace(tzinfo=UTC))


def now():
    return datetime.now(UTC)


def available(db):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='v025_wake_plan'").fetchone() is not None


def subscription_table(subscription):
    return "codex_host_subscription" if subscription.get("provider") == "codex" else "host_subscription"


def task_for(db, subscription):
    table = "codex_task" if subscription.get("provider") == "codex" else "task"
    return db.execute(f"SELECT * FROM {table} WHERE task_id=?", (subscription["task_id"],)).fetchone()


def interval(task):
    seconds = json.loads(task["startup_json"]).get("progress_interval_seconds")
    return seconds if type(seconds) is int and seconds >= 300 else None


def register(db, subscription, *, arm_sequence=None, watch_seconds=None, until=None, rearm=False):
    if not available(db) or (task := task_for(db, subscription)) is None:
        return
    seconds = interval(task)
    if watch_seconds is None and seconds is None:
        return
    at = now()
    ticket = subscription["ticket"]
    # Only opted-in tasks read progress_due_at, which the existing schema
    # requires on every plan. The verified subscription stores its own deadline.
    db.execute("""
        INSERT OR IGNORE INTO v025_wake_plan(ticket,task_id,operation_id,provider,host_session,progress_due_at)
        VALUES(?,?,?,?,?,?)
    """, (ticket, task["task_id"], subscription["operation_id"], task["provider"],
          subscription["host_session"], _after(at, seconds or 0)))
    table = subscription_table(subscription)
    until = until or (_after(at, watch_seconds) if watch_seconds is not None else None)
    if arm_sequence is not None:
        armed = db.execute(f"""
            UPDATE {table}
            SET binding_json=json_set(binding_json,'$.watch_until',
                CASE WHEN ? THEN coalesce(json_extract(binding_json,'$.watch_until'),?)
                     ELSE min(coalesce(json_extract(binding_json,'$.watch_until'),?),?) END,
                '$.watch_arm_sequence',?)
            WHERE ticket=? AND coalesce(json_extract(binding_json,'$.watch_arm_sequence'),0)<?
              AND (? OR EXISTS (SELECT 1 FROM v025_wake_plan WHERE ticket=? AND closed_at IS NULL))
        """, (rearm, until, until, until, arm_sequence, ticket, arm_sequence, rearm, ticket)).rowcount
        if armed and rearm:
            db.execute("UPDATE v025_wake_plan SET closed_at=NULL WHERE ticket=? AND closed_at IS NOT NULL", (ticket,))
            # Extending now could promise beyond the current owner's deadline.
            # A new hook renews only after it has taken the ticket lock.
            set_rehang_pending(db, subscription, True)
    elif watch_seconds is not None:
        db.execute(f"""
            UPDATE {table} SET binding_json=json_set(binding_json,'$.watch_until',?)
            WHERE ticket=? AND json_extract(binding_json,'$.watch_until') IS NULL
        """, (until, ticket))


def open_plan(db, subscription):
    if available(db):
        table = subscription_table(subscription)
        return db.execute(f"""
            SELECT p.*, json_extract(s.binding_json,'$.watch_until') AS watch_until,
                        json_extract(s.binding_json,'$.watch_rehang_pending') AS watch_rehang_pending
            FROM v025_wake_plan p JOIN {table} s USING(ticket)
            WHERE p.ticket=? AND p.host_session=? AND p.task_id=? AND p.operation_id=?
              AND (s.host_session,s.task_id,s.operation_id)=(p.host_session,p.task_id,p.operation_id)
        """, (subscription["ticket"], subscription["host_session"], subscription["task_id"],
              subscription["operation_id"])).fetchone()


def expired(plan, at):
    return plan["watch_until"] is not None and plan["watch_until"] <= _stamp(at)


def needs_renewal(db, subscription):
    plan = open_plan(db, subscription)
    if plan is None or plan["closed_at"] is not None:
        return False
    if not plan["watch_rehang_pending"]:
        return False
    task = task_for(db, subscription)
    return task is not None and task["current_operation_id"] == subscription["operation_id"]


def renew(db, subscription, until):
    if needs_renewal(db, subscription):
        table = subscription_table(subscription)
        db.execute(f"""
            UPDATE {table}
            SET binding_json=json_remove(json_set(binding_json,'$.watch_until',?), '$.watch_rehang_pending')
            WHERE ticket=?
        """, (until, subscription["ticket"]))


def limit(db, subscription, until):
    table = subscription_table(subscription)
    db.execute(f"""
        UPDATE {table} SET binding_json=json_set(binding_json,'$.watch_until',?)
        WHERE ticket=? AND json_extract(binding_json,'$.watch_until')>?
    """, (until, subscription["ticket"], until))


def set_rehang_pending(db, subscription, pending):
    table = subscription_table(subscription)
    patch = json.dumps({"watch_rehang_pending": True if pending else None})
    db.execute(f"UPDATE {table} SET binding_json=json_patch(binding_json,?) WHERE ticket=?",
               (patch, subscription["ticket"]))


def advance(db, ticket, seconds, at):
    db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE ticket=?", (_after(at, seconds), ticket))


def retire(db, ticket):
    db.execute("UPDATE v025_wake_plan SET closed_at=? WHERE ticket=? AND closed_at IS NULL", (_stamp(now()), ticket))


def record_loss(db, subscription, marker, via):
    table = subscription_table(subscription)
    db.execute(f"""
        UPDATE {table}
        SET binding_json=json_set(binding_json,
            '$.watch_loss_count',coalesce(json_extract(binding_json,'$.watch_loss_count'),0)+1,
            '$.watch_last_loss',json_object('detected_at',?,'watch_until',json_extract(binding_json,'$.watch_until'),
                                           'via',?),
            '$.watch_loss_marker',?)
        WHERE ticket=? AND json_extract(binding_json,'$.watch_loss_marker') IS NOT ?
          AND EXISTS (SELECT 1 FROM v025_wake_plan WHERE ticket=? AND closed_at IS NULL)
    """, (_stamp(now()), via, marker, subscription["ticket"], marker, subscription["ticket"]))


def loss_status(db, subscription):
    table = subscription_table(subscription)
    row = db.execute(f"SELECT binding_json FROM {table} WHERE ticket=?", (subscription["ticket"],)).fetchone()
    if row is not None:
        binding = json.loads(row["binding_json"])
        if count := binding.get("watch_loss_count"):
            return {"loss_count": count, "last_loss": binding["watch_last_loss"]}


_VERIFIED_REPLY = """
    a.published_seq IS NOT NULL AND json_type(a.output_json,'$.flushed')='true'
    AND json_extract(a.output_json,'$.frame_bytes')>0
    AND json_extract(a.output_json,'$.frame_bytes')=json_extract(a.output_json,'$.bytes_written')
    AND json_type(a.output_json,'$.host_body_sha256')='text'
"""


def verified_origin(db, subscription):
    return db.execute(f"""
        SELECT 1 FROM call_audit a WHERE invocation_id=? AND (task_id,operation_id)=(?,?)
          AND {_VERIFIED_REPLY}
    """, (subscription["origin_invocation_id"], subscription["task_id"], subscription["operation_id"])).fetchone() is not None


def subscriptions(db, session_id=None, *, awaiting_reply=False, connection_id=None):
    if (session_id is None and connection_id is None) or not available(db):
        return []
    scope = "p.host_session=?" if session_id is not None else "p.host_session IS NOT NULL"
    origin_scope = "a.connection_id=?" if connection_id is not None else "1"
    params = [session_id, session_id] if session_id is not None else []
    if connection_id is not None:
        params.append(connection_id)
    params += [awaiting_reply, awaiting_reply]
    rows = db.execute(f"""
        WITH bound AS (
            SELECT s.*,p.provider FROM v025_wake_plan p JOIN host_subscription s USING(ticket)
            WHERE {scope} AND p.closed_at IS NULL AND s.host='claude' AND s.host_session=p.host_session
              AND s.task_id=p.task_id AND s.operation_id=p.operation_id AND p.provider<>'codex'
            UNION ALL
            SELECT s.*,p.provider FROM v025_wake_plan p JOIN codex_host_subscription s USING(ticket)
            WHERE {scope} AND p.closed_at IS NULL AND s.host='claude' AND s.host_session=p.host_session
              AND s.task_id=p.task_id AND s.operation_id=p.operation_id AND p.provider='codex'
        )
        SELECT b.* FROM bound b JOIN call_audit a ON b.origin_invocation_id=a.invocation_id
          AND (b.task_id,b.operation_id)=(a.task_id,a.operation_id)
        WHERE {origin_scope} AND ((? AND a.published_seq IS NULL) OR (NOT ? AND {_VERIFIED_REPLY}))
    """, params)
    return [dict(row) for row in rows]


@dataclass(frozen=True)
class Activity:
    stamp: str
    revision: str
    phase: str
    write_status: str | None = None


def _written_at(db, task, turn, facts):
    if facts.get("prompt_written_at"):
        return facts["prompt_written_at"]
    provider, op = task["provider"], turn["operation_id"]
    action = prompt_action(db, op, provider)
    if action is None or delivery(action)["write_status"] != "written":
        return None
    receipt = json.loads(action["receipt_json"] or "{}")
    if provider == "codex":
        ref = receipt.get("write_receipt_ref") or {}
        row = db.execute("SELECT recorded_at FROM codex_evidence WHERE event_id=? AND turn_id=?",
                         (ref.get("event_id"), turn["turn_id"])).fetchone()
    else:
        ref = receipt.get("write_ref") or {}
        row = db.execute("SELECT time_utc FROM native_event WHERE task_id=? AND seq=? AND turn_id=?",
                         (task["task_id"], ref.get("seq"), turn["turn_id"])).fetchone()
    return row[0] if row is not None else None


def _codex_activity(db, turn, progress, started):
    rows = db.execute("""
        SELECT * FROM codex_evidence
        WHERE turn_id=? AND connection_id=? AND kind='native_record'
        ORDER BY event_id DESC
    """, (turn["turn_id"], turn["connection_id"]))
    active_tool = any(item.get("status") == "inProgress" for item in progress.get("recent_tools", ()))
    phase = "tool" if active_tool else "other"
    stamp = progress.get("last_activity_at")
    for row in rows:
        if (payload := decode_payload(db, row)) is None:
            continue
        try:
            event = json.loads(payload)
        except ValueError:
            continue
        if (not isinstance(event, dict) or event.get("direction") != "in"
                or event.get("native_turn_id") != turn["native_turn_id"]
                or not isinstance(frame := event.get("frame"), dict)
                or not isinstance(frame.get("method"), str)):
            continue
        if not active_tool:
            method = event.get("method")
            method = method if isinstance(method, str) else ""
            params = frame.get("params")
            item = params.get("item") if isinstance(params, dict) else None
            item_type = item.get("type") if isinstance(item, dict) and isinstance(item.get("type"), str) else None
            if method == "item/started" and item_type in TOOL_TYPES:
                phase = "tool"
            elif (method == "turn/started" or method.startswith(("item/reasoning/", "item/agentMessage/"))
                  or (method == "item/started" and item_type in {"reasoning", "agentMessage"})):
                phase = "model"
        stamp = max(stamp or "", row["recorded_at"])
        return Activity(stamp, f"{row['event_id']}:{stamp}", phase)
    if stamp:
        return Activity(stamp, stamp, phase)
    ref = (started or {}).get("native_record_ref") or {}
    if ref.get("event_id") is not None:
        source = db.execute("SELECT * FROM codex_evidence WHERE event_id=? AND turn_id=?",
                            (ref["event_id"], turn["turn_id"])).fetchone()
        if decode_payload(db, source) is not None:
            return Activity(source["recorded_at"], str(ref["event_id"]), "model" if started["kind"] == "turn/started" else "other")
    return None


def _acp_activity(db, turn, facts, started):
    activity = facts.get("wake_activity")
    if activity:
        phase = "tool" if activity["running_tools"] else activity["phase"]
        return Activity(activity["stamp"], str(activity["seq"]), phase)
    progress = facts.get("progress") or {}
    if stamp := progress.get("last_activity_at"):
        return Activity(stamp, stamp, "other")
    ref = (started or {}).get("native_record_ref") or {}
    row = db.execute("SELECT time_utc FROM native_event WHERE task_id=? AND seq=? AND turn_id=?",
                     (turn["task_id"], ref.get("seq"), turn["turn_id"])).fetchone()
    if row is not None:
        return Activity(row[0], str(ref["seq"]), "other")
    return None


def _activity(db, task, turn, facts, progress):
    started = facts.get("native_start_evidence")
    if not started:
        written = _written_at(db, task, turn, facts)
        if written:
            return Activity(written, written, "waiting_start", "written")
        return None
    if task["provider"] == "codex":
        return _codex_activity(db, turn, progress, started)
    return _acp_activity(db, turn, facts, started)


def elapsed_at(stamp, seconds, at):
    return _after(datetime.fromisoformat(stamp), seconds) <= _stamp(at)


def _before_start(db, operation, facts):
    if facts.get("native_start_evidence"):
        return None
    action = prompt_action(db, operation["operation_id"], operation["provider"])
    if action is not None:
        status = delivery(action)["write_status"]
        stamp = operation["accepted_at"]
        return Activity(stamp, f"{stamp}:{status}", "waiting_start", status)


def live_events(db, plan, task, at, *, deadlines=None):
    op = plan["operation_id"]
    if task["active_operation_id"] != op:
        return
    operation = operation_row(db, op, plan["provider"])
    turn = turn_row(db, op, plan["provider"])
    if (operation is None or (turn is not None and turn["terminal_kind"] is not None)
            or json.loads(operation["outcome_json"]).get("state") not in {"starting", "running"}):
        return
    facts = json.loads(turn["outcome_json"]) if turn is not None else {}
    progress = facts.get("progress") or {}
    native_activity = _activity(db, task, turn, facts, progress) if turn is not None else None
    activity = native_activity or _before_start(db, operation, facts)
    if activity is None:
        return
    binding = {key: plan[key] for key in ("task_id", "operation_id")}
    binding["turn_id"] = turn["turn_id"] if turn is not None else None
    quiet_due = _after(datetime.fromisoformat(activity.stamp), QUIET_SECONDS[activity.phase])
    if _stamp(at) >= quiet_due:
        delivery_fields = {}
        if activity.write_status is not None:
            delivery_fields = {"write_status": activity.write_status, "prompt_terminal": False}
        yield "stuck", activity.revision, {
            **binding, "event": "stuck", "quiet_phase": activity.phase, **delivery_fields,
        }
    elif deadlines is not None:
        deadlines.append(datetime.fromisoformat(quiet_due))
    if (native_activity is not None and _stamp(at) >= plan["progress_due_at"]
            and not elapsed_at(activity.stamp, WATCH_WINDOW_SECONDS, at)):
        summary = dict(progress)
        if activity.phase == "waiting_start":
            summary["waiting_start_seconds"] = max(0, int((at - datetime.fromisoformat(activity.stamp)).total_seconds()))
        else:
            summary["last_activity_at"] = activity.stamp
            if (started := facts.get("native_started_at")) is not None:
                summary["running_seconds"] = max(0, at.timestamp() - started)
        # Two listeners for the same scheduled report share its revision, even
        # when the next report would observe the same native activity.
        yield "progress", plan["progress_due_at"], {**binding, "event": "progress", "progress": summary}
