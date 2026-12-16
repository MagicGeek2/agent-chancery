"""Evaluate progress and quiet-time thresholds against committed native activity."""

from datetime import UTC, datetime

from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import action_attempts
from . import READ_WRITE_TIMEOUT


QUIET_SECONDS = {"waiting_start": 300, "model": 900, "tool": 1800, "other": 300}
ANSWER_WAIT_SECONDS = 30 * 60


def now():
    return datetime.now(UTC)


def _interval(row):
    seconds = load_json(row["schedule"]).get("progress_interval_seconds")
    return seconds if type(seconds) is int and seconds > 0 else None


def _activity(db, row):
    if row["turn_id"] is None:
        return "waiting_start", row["accepted_us"], 0
    progress = load_json(row["task_progress"]) if row["task_progress"] is not None else {}
    if progress.get("phase") in ("interrupted", "degraded", "waiting_for_approval", "waiting_for_user"):
        return None
    activity = progress.get("activity")
    if isinstance(activity, dict):
        phase, at, seq = activity.get("phase"), activity.get("observed_us"), activity.get("seq")
        if isinstance(phase, str) and phase in QUIET_SECONDS and type(at) is int and type(seq) is int:
            return phase, at, seq
    if progress.get("last_durable_seq"):
        return None
    if row["provider"] == "codex" and db.execute(
        "SELECT 1 FROM turn WHERE op=? AND native_turn IS NOT NULL", (row["op"],),
    ).fetchone():
        # Codex model deltas stay live until a semantic barrier. A bound
        # native turn already disproves a "waiting for native start" notice.
        return None
    prompt = db.execute("""
        SELECT receipt FROM action WHERE op=? AND kind='prompt' AND phase IN ('sent','confirmed')
    """, (row["op"],)).fetchone()
    if prompt is not None and prompt[0] is not None:
        attempts = action_attempts(prompt[0])
        if attempts and type(at := attempts[-1].get("recorded_us")) is int:
            return "waiting_start", at, 0
    return None


def quiet_revision(db, row):
    if row["active"] and row["terminal_kind"] is None and (activity := _activity(db, row)) is not None:
        phase, at, seq = activity
        return f"quiet:{phase}:{seq}:{at}", phase, at + QUIET_SECONDS[phase] * 1_000_000
    return None


def recovery_event(state, db, row):
    from chancery.state.modeb_projection import ModeBProjection, select_operation

    owner = db.execute("""
        SELECT t.owner_epoch FROM task t JOIN operation o ON (t.id,t.provider)=(o.task,o.provider)
        WHERE o.id=? AND json_extract(t.head,'$.recovering')=o.operation_id
    """, (row["op"],)).fetchone()
    if owner is None:
        return None
    operation = select_operation(db, row["task_id"], operation_id=row["operation_id"], provider=row["provider"])
    head = ModeBProjection(state).head(db, operation)
    if recovery := head.get("recovery"):
        return f"recovering:{owner[0]}", {
            "state": "recovery_in_progress", "recovery": recovery,
            "source_ref": head.get("observation_end_basis") or {"reason": "owner_lease_unavailable"},
            "write_status": head["write_status"],
        }
    return None


def _answer_due(db, row):
    if (row["provider"] == "codex" and row["terminal_kind"] == "completed" and row["active"]
            and type(row["terminal_us"]) is int and not load_json(row["attribution"] or "{}").get("final")):
        if not db.execute("""
            SELECT 1 FROM delivery WHERE op=? AND state='event' AND event_key='completed' LIMIT 1
        """, (row["op"],)).fetchone():
            return row["terminal_us"] + ANSWER_WAIT_SECONDS * 1_000_000
    return None


def _due_events(state, db, row, observed):
    if row["state"] != "active" or not row["active"]:
        return ()
    if row["terminal_kind"] is not None:
        due = _answer_due(db, row)
        if due is not None and observed >= due:
            return (("completed", "answer-observation-due", {
                "state": "completed", "reason": "native_final_answer_missing", "observed_us": due,
            }),)
        return ()
    candidates = []
    facts = {"state": "running" if row["turn_id"] else "starting", "observed_us": observed}
    if recovering := recovery_event(state, db, row):
        revision, evidence = recovering
        candidates.append(("observation_ended", revision, {**evidence, "observed_us": observed}))
    else:
        if row["task_progress"] is not None:
            facts["progress"] = load_json(row["task_progress"])
        if quiet := quiet_revision(db, row):
            revision, phase, deadline = quiet
            if phase == "waiting_start":
                started = deadline - QUIET_SECONDS[phase] * 1_000_000
                facts["progress"] = {"waiting_start_seconds": max(0, (observed - started) // 1_000_000)}
            if observed >= deadline:
                write_status = "written"
                if row["turn_id"] is None:
                    prompt = db.execute("SELECT phase FROM action WHERE op=? AND kind='prompt'", (row["op"],)).fetchone()
                    write_status = {"intent": "not_started", "not_sent": "not_written", "sent": "written",
                                    "confirmed": "written"}.get(prompt[0], "unknown") if prompt else "not_started"
                candidates.append(("stuck", revision, {**facts, "quiet_phase": phase, "write_status": write_status}))
        if seconds := _interval(row):
            elapsed = (observed - row["accepted_us"]) // (seconds * 1_000_000)
            if elapsed > 0:
                candidates.append(("progress", f"period:{seconds}:{elapsed}", facts))
    return tuple((key, revision, details) for key, revision, details in candidates if not db.execute("""
        SELECT 1 FROM delivery WHERE op=? AND state='event' AND event_key=? AND revision=?
    """, (row["op"], key, revision)).fetchone())


def refresh_progress(state, ticket, *, latest_due_us=None):
    from .modeb import origin_flushed, scope, subscription, valid_subscription

    observed = int(now().timestamp() * 1_000_000)
    expired = latest_due_us is not None and observed >= latest_due_us
    if expired:
        observed = latest_due_us

    def due(db, row):
        return tuple(event for event in _due_events(state, db, row, observed) if not expired or event[0] == "stuck")

    with state.read() as db:
        row = subscription(db, ticket)
        if row is None or not origin_flushed(row) or not due(db, row):
            return
    with state.write(timeout=READ_WRITE_TIMEOUT) as tx:
        row = subscription(tx._db, ticket)
        if row is None or not valid_subscription(state, row) or not origin_flushed(row):
            return
        for key, revision, facts in due(tx._db, row):
            state.notification_store.publish_event(tx, scope(row), key, revision, facts, recorded_us=observed)


def next_progress_delay(state, tickets):
    from .modeb import origin_flushed, subscription, valid_subscription

    observed = int(now().timestamp() * 1_000_000)
    deadlines = []
    with state.read() as db:
        for ticket in tickets:
            row = subscription(db, ticket)
            if (row is None or not row["active"] or row["state"] != "active"
                    or not valid_subscription(state, row) or not origin_flushed(row)):
                continue
            if row["terminal_kind"] is not None:
                if (answer_due := _answer_due(db, row)) is not None:
                    deadlines.append(answer_due)
                continue
            if recovery_event(state, db, row) is not None:
                deadlines.append(observed + 1_000_000)
                continue
            if seconds := _interval(row):
                period = seconds * 1_000_000
                elapsed = max(0, (observed - row["accepted_us"]) // period)
                deadlines.append(row["accepted_us"] + (elapsed + 1) * period)
            if quiet := quiet_revision(db, row):
                revision, _, deadline = quiet
                if not db.execute("""
                    SELECT 1 FROM delivery WHERE op=? AND state='event' AND event_key='stuck' AND revision=?
                """, (row["op"], revision)).fetchone():
                    deadlines.append(deadline)
    return max(0, (min(deadlines) - observed) / 1_000_000) if deadlines else None
