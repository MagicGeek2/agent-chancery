"""Keep each Claude subscription's listening window and optional progress schedule."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import json

from chancery.tasks.records import delivery, operation_row, prompt_action, turn_row


QUIET_SECONDS = {"model": 900, "tool": 1800, "other": 300, "waiting_start": 300}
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


def register(db, subscription, *, arm_sequence=None, watch_seconds=None):
    if not available(db) or (task := task_for(db, subscription)) is None:
        return
    seconds = interval(task)
    if arm_sequence is None and seconds is None:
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
    if arm_sequence is not None:
        table = subscription_table(subscription)
        armed = db.execute(f"""
            UPDATE {table}
            SET binding_json=json_set(binding_json,'$.watch_until',?,'$.watch_arm_sequence',?)
            WHERE ticket=? AND coalesce(json_extract(binding_json,'$.watch_arm_sequence'),0)<?
        """, (_after(at, watch_seconds), arm_sequence, ticket, arm_sequence)).rowcount
        if armed:
            db.execute("UPDATE v025_wake_plan SET closed_at=NULL WHERE ticket=? AND closed_at IS NOT NULL", (ticket,))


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


def needs_renewal(db, subscription, at):
    plan = open_plan(db, subscription)
    if plan is None or plan["closed_at"] is not None:
        return False
    if plan["watch_until"] is not None and not (plan["watch_rehang_pending"] or expired(plan, at)):
        return False
    task = task_for(db, subscription)
    return (task is not None and task["active_operation_id"] == subscription["operation_id"]
            and interval(task) is not None)


def renew(db, subscription, at, watch_seconds):
    if needs_renewal(db, subscription, at):
        table = subscription_table(subscription)
        db.execute(f"""
            UPDATE {table}
            SET binding_json=json_remove(json_set(binding_json,'$.watch_until',?), '$.watch_rehang_pending')
            WHERE ticket=?
        """, (_after(at, watch_seconds), subscription["ticket"]))


def set_rehang_pending(db, subscription, pending):
    table = subscription_table(subscription)
    patch = json.dumps({"watch_rehang_pending": True if pending else None})
    db.execute(f"UPDATE {table} SET binding_json=json_patch(binding_json,?) WHERE ticket=?",
               (patch, subscription["ticket"]))


def advance(db, ticket, seconds, at):
    db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE ticket=?", (_after(at, seconds), ticket))


def retire(db, ticket):
    db.execute("UPDATE v025_wake_plan SET closed_at=? WHERE ticket=? AND closed_at IS NULL", (_stamp(now()), ticket))


def subscriptions(db, session_id):
    if not available(db):
        return []
    rows = db.execute("""
        SELECT s.*,p.provider FROM v025_wake_plan p JOIN host_subscription s USING(ticket)
        WHERE p.host_session=? AND p.closed_at IS NULL AND s.host='claude' AND s.host_session=p.host_session
          AND s.task_id=p.task_id AND s.operation_id=p.operation_id AND p.provider<>'codex'
        UNION ALL
        SELECT s.*,p.provider FROM v025_wake_plan p JOIN codex_host_subscription s USING(ticket)
        WHERE p.host_session=? AND p.closed_at IS NULL AND s.host='claude' AND s.host_session=p.host_session
          AND s.task_id=p.task_id AND s.operation_id=p.operation_id AND p.provider='codex'
    """, (session_id, session_id))
    return [dict(row) for row in rows]


@dataclass(frozen=True)
class Activity:
    stamp: str
    revision: str
    phase: str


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
    row = db.execute("""
        SELECT event_id, recorded_at, json_extract(CAST(payload AS TEXT),'$.method') AS method,
               json_extract(CAST(payload AS TEXT),'$.frame.params.item.type') AS item_type
        FROM codex_evidence
        WHERE turn_id=? AND connection_id=? AND kind='native_record'
          AND json_extract(CAST(payload AS TEXT),'$.direction')='in'
          AND json_extract(CAST(payload AS TEXT),'$.native_turn_id')=?
          AND json_type(CAST(payload AS TEXT),'$.frame.method')='text'
        ORDER BY event_id DESC LIMIT 1
    """, (turn["turn_id"], turn["connection_id"], turn["native_turn_id"])).fetchone()
    active_tool = any(item.get("status") == "inProgress" for item in progress.get("recent_tools", ()))
    phase = "tool" if active_tool else "other"
    if row is not None and not active_tool:
        method = row["method"] or ""
        if method == "item/started" and row["item_type"] in TOOL_TYPES:
            phase = "tool"
        elif (method == "turn/started" or method.startswith(("item/reasoning/", "item/agentMessage/"))
              or (method == "item/started" and row["item_type"] in {"reasoning", "agentMessage"})):
            phase = "model"
    stamp = progress.get("last_activity_at")
    if row is not None:
        stamp = max(stamp or "", row["recorded_at"])
        return Activity(stamp, f"{row['event_id']}:{stamp}", phase)
    if stamp:
        return Activity(stamp, stamp, phase)
    ref = (started or {}).get("native_record_ref") or {}
    if ref.get("event_id") is not None:
        source = db.execute("SELECT recorded_at FROM codex_evidence WHERE event_id=? AND turn_id=?",
                            (ref["event_id"], turn["turn_id"])).fetchone()
        if source is not None:
            return Activity(source[0], str(ref["event_id"]), "model" if started["kind"] == "turn/started" else "other")
    return None


def _acp_activity(db, turn, facts, started):
    activity = facts.get("wake_activity")
    if activity:
        phase = "tool" if activity["running_tools"] else activity["phase"]
        return Activity(activity["stamp"], str(activity["seq"]), phase)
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
            return Activity(written, written, "waiting_start")
        return None
    if task["provider"] == "codex":
        return _codex_activity(db, turn, progress, started)
    return _acp_activity(db, turn, facts, started)


def elapsed_at(stamp, seconds, at):
    return _after(datetime.fromisoformat(stamp), seconds) <= _stamp(at)


def live_events(db, plan, task, at):
    op = plan["operation_id"]
    if task["active_operation_id"] != op:
        return
    operation = operation_row(db, op, plan["provider"])
    turn = turn_row(db, op, plan["provider"])
    if (operation is None or turn is None or turn["terminal_kind"] is not None
            or json.loads(operation["outcome_json"]).get("state") not in {"starting", "running"}):
        return
    facts = json.loads(turn["outcome_json"])
    progress = facts.get("progress") or {}
    activity = _activity(db, task, turn, facts, progress)
    if activity is None:
        return
    binding = {key: plan[key] for key in ("task_id", "operation_id")} | {"turn_id": turn["turn_id"]}
    if elapsed_at(activity.stamp, QUIET_SECONDS[activity.phase], at):
        yield "stuck", activity.revision, {
            **binding, "event": "stuck", "quiet_phase": activity.phase,
        }
    if _stamp(at) >= plan["progress_due_at"]:
        if activity.phase == "waiting_start":
            summary = {"waiting_start_seconds": max(0, int((at - datetime.fromisoformat(activity.stamp)).total_seconds()))}
        else:
            summary = {"last_activity_at": activity.stamp}
            if "tool_calls" in progress:
                summary["tool_calls"] = progress["tool_calls"]
        # Two listeners for the same scheduled report share its revision, even
        # when the next report would observe the same native activity.
        yield "progress", plan["progress_due_at"], {**binding, "event": "progress", "progress": summary}
