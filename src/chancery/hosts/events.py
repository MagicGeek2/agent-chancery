"""Collect reminder events from committed task and native evidence."""

from datetime import datetime, timedelta
import json
from uuid import uuid4

from chancery.common import dumps, fingerprint
from chancery.state import codex_observation
from chancery.state.v026 import OperationRef
from chancery.state.v026_notifications import notifications
from chancery.tasks.records import (
    answer_facts, codex_answer_conflict, codex_answer_failure, codex_completed_turn, delivery, prompt_action, turn_row,
)
from . import wake_plan
from .render import (
    REQUEST_READ_HINT, diagnostic_summary, interaction_hint, outcome_diagnostic_summary, terminal_fields, wait_entry,
)

REF_FIELDS = ("task_id", "operation_id", "turn_id")
READ_TOOLS = ("status", "wait", "result")
ARM_TOOLS = ("dispatch", "followup", "respond")
EVENT_KINDS = (
    "completed", "failed", "start_failed", "start_unconfirmed", "observation_ended", "needs_interaction", "stuck", "progress",
)
SETTLED_KINDS = frozenset({"completed", "failed", "start_failed", "start_unconfirmed", "observation_ended"})


def ref(body):
    return {key: body.get(key) for key in REF_FIELDS}


def rpc_bodies(body):
    yield body
    for name in ("completed", "unknown", "pending", "tasks", "turns", "diagnostics"):
        rows = body.get(name)
        if isinstance(rows, list):
            yield from (row for row in rows if isinstance(row, dict))


def interaction_event(binding, request_id, generation, **facts):
    return f"interaction:{request_id}", str(generation), {
        **binding, "event": "needs_interaction", "request_id": request_id, **facts,
    }


def request_event(item):
    return item["event"] == "needs_interaction" and item.get("kind") != "diagnostic"


def request_guidance(state, db, item):
    if not request_event(item) or not item.get("request_id"):
        return item
    # Only the owning MCP service can see an unframed receive prefix.
    lookup = getattr(state, "live_request", None)
    probe = lookup() if lookup is not None else None
    request, reason = probe(db, item) if probe is not None else (None, "original_native_connection_unobservable")
    public = {**item, "read": wait_entry(item)}
    if request is None:
        return {**public, "hint": REQUEST_READ_HINT, "pending_requests_limitation": reason}
    return {**public, "hint": interaction_hint(request)}


def awaiting_recovery(item):
    """This revision leaves native terminal or final-answer evidence outstanding."""
    return (item.get("answer_pending") is True
            or item["event"] in {"observation_ended", "start_unconfirmed"}
            and item.get("write_status") in {"unknown", "written"})


def codex_completion_pending(db, operation):
    """Keep watching while the first Codex completion frame is still gated."""
    if operation.provider != "codex":
        return False
    turn = turn_row(db, operation.operation_id, "codex")
    return (turn is not None and turn["task_id"] == operation.task_id
            and answer_facts(db, "codex", turn).get("answer_pending") is True)


def codex_completion_owed(db, ticket, operation):
    """Keep the subscription until the current settled answer revision was consumed."""
    if operation.provider != "codex":
        return False
    turn = turn_row(db, operation.operation_id, "codex")
    if turn is None or turn["task_id"] != operation.task_id:
        return False
    outcome = json.loads(turn["outcome_json"])
    if not codex_completed_turn(turn, outcome):
        return False
    answer = answer_facts(db, "codex", turn, outcome)
    if answer.get("answer_pending"):
        return True
    revision = str(turn["terminal_seq"])
    if answer["final"]:
        revisions, final = (revision, f"{revision}:final"), "true"
    elif "final_reason" in answer:
        revisions, final = (f"{revision}:answer_unverified", None), "false"
    else:
        return False
    return db.execute("""
        SELECT 1 FROM v026_event e JOIN v026_delivery d USING(event_id)
        WHERE e.provider='codex' AND e.task_id=? AND e.operation_id=? AND e.kind='completed'
          AND e.revision IN (?,?) AND json_extract(e.binding_json,'$.turn_id')=?
          AND json_type(e.facts_json,'$.final')=? AND d.ticket=? AND d.state='consumed'
        LIMIT 1
    """, (operation.task_id, operation.operation_id, *revisions, turn["turn_id"], final, ticket)).fetchone() is None


def _observation_revision(item):
    return fingerprint({key: item.get(key) for key in (
        "event", "state", "turn_id", "observation_end_basis", "native_start_evidence",
        "write_status", "write_status_scope", "start_action_id", "diagnostic",
    )})


def _diagnostic_event(binding, outcome):
    from chancery.tasks.records import needs_user_attention

    diagnostic = outcome.get("diagnostic")
    if binding["turn_id"] is None or not needs_user_attention(diagnostic):
        return None
    if (diagnostic.get("operation_id"), diagnostic.get("turn_id")) != (binding["operation_id"], binding["turn_id"]):
        return None
    if diagnostic.get("task_id", binding["task_id"]) != binding["task_id"]:
        return None
    summaries = diagnostic_summary(diagnostic)
    if not summaries:
        return None
    summary = summaries[0]
    source = diagnostic.get("request_id") or diagnostic.get("request") or diagnostic.get("native_record_ref")
    revision = fingerprint([binding["turn_id"], summary["code"], summary.get("method"), source])
    return "diagnostic", revision, {
        **binding, "event": "needs_interaction", "kind": "diagnostic", "blocking": False,
        "state": outcome["state"], "prompt_terminal": False, "diagnostic": summary,
    }


def publish_diagnostic(db, operation, outcome):
    from chancery.state import SCHEMA_VERSION

    if db.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION:
        return
    provider, task, op = (operation[key] for key in ("provider", "task_id", "operation_id"))
    turn = turn_row(db, op, provider)
    if turn is None or turn["terminal_kind"] is not None:
        return
    binding = dict(task_id=task, operation_id=op, turn_id=turn["turn_id"])
    candidate = _diagnostic_event(binding, outcome)
    if candidate is None:
        return
    _, revision, item = candidate
    root = db.execute("""
        SELECT root_id FROM state_meta WHERE singleton=1 AND EXISTS (
            SELECT 1 FROM v026_operation WHERE (provider,task_id,operation_id)=(?1,?2,?3)
        ) AND NOT EXISTS (
            SELECT 1 FROM v026_event
            WHERE (provider,task_id,operation_id,kind,revision)=(?1,?2,?3,'needs_interaction',?4)
        )
    """, (provider, task, op, revision)).fetchone()
    if root is not None:
        event = _document(db, root[0], OperationRef(provider, task, op), revision, item, outcome, wake_plan.now())
        notifications.publish(db, event)


def _diagnostic_candidates(db, provider, binding, outcome, *, terminal):
    saved = set()
    for row in db.execute("""
        SELECT revision,recorded_at,facts_json FROM v026_event
        WHERE (provider,task_id,operation_id)=(?,?,?) AND kind='needs_interaction'
          AND json_extract(facts_json,'$.kind')='diagnostic'
          AND json_extract(binding_json,'$.turn_id')=? ORDER BY event_id
    """, (provider, *(binding[key] for key in REF_FIELDS))):
        saved.add(row["revision"])
        yield "diagnostic", row["revision"], {
            **binding, **json.loads(row["facts_json"]), "event": "needs_interaction", "observed_at": row["recorded_at"],
        }
    if not terminal and (current := _diagnostic_event(binding, outcome)) and current[1] not in saved:
        # Older operations may have the diagnosis but no event row.
        yield current


def _codex_completion(db, row, turn, item, answer, *, at, deadlines):
    """Choose a stable answer stage without changing the native terminal."""
    revision = str(row["terminal_seq"])
    if "observed_at" in item:
        item["native_terminal_at"] = row["terminal_at"]
    if not item["final"] and not item.get("answer_pending"):
        if "final_reason" not in answer:
            # A historical terminal without an answer receipt retains its native revision.
            return revision, item
        reason = item["final_reason"]
        item.update(business_state="unknown", business_outcome={"state": "unknown", "reason": reason})
        if "observed_at" in item:
            conflict = codex_answer_conflict(turn)
            if conflict and conflict.get("recorded_at"):
                item["observed_at"] = wake_plan._stamp(datetime.fromisoformat(conflict["recorded_at"]))
        return f"{revision}:answer_unverified", item
    args = (row["task_id"], row["operation_id"], revision)
    earlier = db.execute("""
        SELECT facts_json,recorded_at FROM v026_event
        WHERE provider='codex' AND task_id=?1 AND operation_id=?2
          AND kind='completed' AND revision IN (?3,?3 || ':answer_pending')
        ORDER BY event_id LIMIT 1
    """, args).fetchone()
    legacy = db.execute("""
        SELECT observed_json FROM codex_host_subscription s JOIN codex_host_event e USING(ticket)
        WHERE s.task_id=?1 AND s.operation_id=?2 AND e.event_key='completed' AND e.event_revision=?3
    """, args).fetchone()
    saved = json.loads(earlier[0]) if earlier is not None else {}
    legacy_facts = json.loads(legacy[0]) if legacy is not None else {}
    if item["final"]:
        if legacy_facts.get("final") is True or (saved.get("final") is True and not saved.get("answer_pending")):
            return revision, item
        if "observed_at" in item:
            proved = db.execute("""
                SELECT observed_at FROM v026_business_outcome
                WHERE provider='codex' AND task_id=? AND operation_id=? AND state='succeeded'
            """, args[:2]).fetchone()
            if proved is not None:
                item["observed_at"] = proved[0]
        return f"{revision}:final", item

    if saved.get("final") is True or legacy_facts.get("final") is True:
        return None
    end = codex_answer_failure(turn) or codex_answer_failure(item) or item.get("answer_attribution", {}).get(
        "observation_end_basis", {},
    ).get("local_end")
    if not end and row["terminal_at"]:
        deadline = datetime.fromisoformat(row["terminal_at"]) + timedelta(seconds=codex_observation.BACKGROUND_SECONDS)
        if at >= deadline:
            end = {"reason": "native_final_answer_missing", "recorded_at": deadline.isoformat()}
        elif deadlines is not None and not (saved or legacy_facts):
            deadlines.append(deadline)
    reason = saved.get("final_reason") or (end or {}).get("reason")
    if not reason and not (saved or legacy_facts):
        return None
    reason = reason or "native_final_answer_unverified"
    item.update(answer_pending=True, final_reason=reason, business_state="unknown",
                business_outcome={"state": "unknown", "reason": reason})
    if "observed_at" in item:
        observed_at = earlier["recorded_at"] if earlier is not None else (end or {}).get("recorded_at")
        if observed_at:
            item["observed_at"] = wake_plan._stamp(datetime.fromisoformat(observed_at))
    if legacy_facts or saved and not saved.get("answer_pending"):
        return revision, item
    return f"{revision}:answer_pending", item


def candidates(db, subscription, *, include_unconfirmed_replies=False, include_observed_at=False, at=None, deadlines=None):
    from chancery.tasks.records import business_outcome, operation_diagnostic

    task, op = subscription["task_id"], subscription["operation_id"]
    codex = "provider" in subscription.keys() and subscription["provider"] == "codex"
    operations, turns = ("codex_operation", "codex_task_turn") if codex else ("operation", "turn")
    row = db.execute(f"""
        SELECT o.outcome_json AS operation_outcome, o.provider, t.*
        FROM {operations} o LEFT JOIN {turns} t USING(operation_id)
        WHERE o.task_id=? AND o.operation_id=?
        """, (task, op)).fetchone()
    if row is None:
        return
    binding = dict(task_id=task, operation_id=op, turn_id=row["turn_id"])
    operation = json.loads(row["operation_outcome"])
    turn = json.loads(row["outcome_json"] or "{}")
    yield from _diagnostic_candidates(db, row["provider"], binding, operation, terminal=row["terminal_kind"])
    start = {"native_start_evidence": turn.get("native_start_evidence")}
    causes = {}
    if row["terminal_kind"] or operation.get("observation_end_basis"):
        diagnostic = operation_diagnostic(db, row["provider"], op, row if row["turn_id"] else None, operation)
        if summaries := diagnostic_summary(diagnostic):
            summary = summaries[0]
            causes["diagnostic"] = {**summary, "affects_execution": summary["severity"] != "info"}
    if row["terminal_kind"]:
        answer = answer_facts(db, row["provider"], row, turn)
        business = business_outcome(db, row["provider"], task, op, answer, terminal=True)
        business_state = business["state"]
        failed = (operation["state"] == "failed" or business_state == "failed"
                  or row["terminal_kind"] == "native_rpc_error")
        item = {
            **binding, "event": "failed" if failed else "completed",
            "state": operation["state"], "business_state": business_state, "prompt_terminal": True,
            "terminal_kind": row["terminal_kind"], "stop_reason": turn.get("stop_reason"),
            **answer, "business_outcome": business, **start, **causes,
            **({"observed_at": row["terminal_at"]} if include_observed_at else {}),
        }
        item.update(terminal_fields(item))
        if codex and not failed and codex_completed_turn(row, turn):
            if published := _codex_completion(db, row, turn, item, answer, at=at or wake_plan.now(), deadlines=deadlines):
                yield "completed", *published
        else:
            # Preserve the native revision for failure, cancellation and ACP.
            yield "completed", str(row["terminal_seq"]), item
        return
    if basis := operation.get("observation_end_basis"):
        kind = "observation_ended"
        write = {}
        if (prompt := prompt_action(db, op, row["provider"])) is not None:
            receipt = delivery(prompt)
            write.update({key: receipt[key] for key in ("write_status", "write_status_scope")})
            status = write["write_status"]
            if operation["state"] == "failed" and status == "not_written":
                kind = "start_failed"
            elif not start["native_start_evidence"] and status in {"written", "unknown"}:
                kind = "start_unconfirmed"
            if kind != "observation_ended":
                write["start_action_id"] = prompt["action_id"]
        item = {
            **binding, "event": kind, "state": operation["state"], "prompt_terminal": False,
            "observation_ended": True, "observation_end_basis": basis, **start, **write, **causes,
            **({"observed_at": (basis.get("local_end") or {}).get("recorded_at")} if include_observed_at else {}),
        }
        revision = _observation_revision(item)
        if "ticket" in subscription.keys():
            # Keep an already stored revision if it identifies the same conclusion.
            legacy = fingerprint(basis)
            stored = event_row(db, subscription["ticket"], "observation_ended", legacy)
            if stored is not None and _observation_revision(json.loads(stored["observed_json"])) == revision:
                revision = legacy
        yield "observation_ended", revision, item
        return
    if row["turn_id"] is None or row["provider"] == "dsh":
        return
    # The committed request still identifies the readback while projection is behind.
    interactions = "codex_interaction" if codex else "interaction"
    for request in db.execute(f"""
        SELECT request_id,generation,review_json FROM {interactions} WHERE turn_id=?
          AND (state='pending' OR (? AND state IN ('reply_written','reply_unknown')))
        """, (row["turn_id"], include_unconfirmed_replies)):
        review = json.loads(request["review_json"])
        stamp = None
        if include_observed_at:
            native = review.get("native_record_ref") or {}
            if codex:
                observation = db.execute("""
                    SELECT recorded_at FROM codex_evidence
                    WHERE event_id=? AND (task_id,operation_id,turn_id)=(?,?,?)
                """, (native.get("event_id"), task, op, row["turn_id"])).fetchone()
            else:
                observation = db.execute("""
                    SELECT time_utc FROM native_event
                    WHERE task_id=? AND seq=? AND (operation_id,turn_id)=(?,?)
                """, (task, native.get("seq"), op, row["turn_id"])).fetchone()
            stamp = observation[0] if observation is not None else None
        yield interaction_event(binding, request["request_id"], request["generation"], kind=review["kind"],
                                **({"blocking": False} if review.get("blocking") is False else {}), **start,
                                **({"observed_at": stamp} if stamp else {}))


def original(db, operation):
    from chancery.tasks.records import operation_row

    row = operation_row(db, operation.operation_id, operation.provider)
    if row is not None and (row["task_id"], row["provider"]) == (operation.task_id, operation.provider):
        return row


def recovery_notice(db, operation, recovery):
    turn = turn_row(db, operation.operation_id, operation.provider)
    return {"task_id": operation.task_id, "operation_id": operation.operation_id,
            "turn_id": turn["turn_id"] if turn is not None else None,
            "event": "progress", "state": "recovery_in_progress", "recovery": recovery}


def recovery_candidates(db, operation, recovery, current):
    if recovery is None:
        yield from current
        return
    for candidate in current:
        if candidate[2]["event"] in SETTLED_KINDS:
            yield candidate
            return
    yield "progress", fingerprint(recovery), recovery_notice(db, operation, recovery)


def current(db, root_id, operation, *, at, interval_seconds=None, recovery=None, deadlines=None):
    """Rebuild event revisions from the committed facts of the original operation."""
    origin = original(db, operation)
    if origin is None:
        return
    scope = {"provider": operation.provider, "task_id": operation.task_id, "operation_id": operation.operation_id}
    task = wake_plan.task_for(db, scope)
    active = recovery is None and task is not None and task["active_operation_id"] == operation.operation_id
    outcome = json.loads(origin["outcome_json"])
    blocked = False
    projected = candidates(db, scope, include_observed_at=True, at=at, deadlines=deadlines)
    for _, revision, item in recovery_candidates(db, operation, recovery, projected):
        kind = item["event"]
        if request_event(item):
            if not active:
                continue
            blocked |= item.get("blocking", True)
        yield _document(db, root_id, operation, revision, item, outcome, at)
        if kind in SETTLED_KINDS:
            return

    if not active or blocked:
        return
    for _, revision, item in live(db, scope, task, origin, at, interval_seconds, deadlines=deadlines):
        yield _document(db, root_id, operation, revision, item, outcome, at)


def _document(db, root_id, operation, revision, item, outcome, at):
    kind = item["event"]
    binding = {"state_root_id": root_id, "provider": operation.provider,
               "task_id": operation.task_id, "operation_id": operation.operation_id}
    if item["turn_id"] is not None:
        binding["turn_id"] = item["turn_id"]
    facts = {key: item[key] for key in ("state", "prompt_terminal", "terminal_kind", "stop_reason", "final",
                                       "answer_pending", "final_reason",
                                       "kind", "blocking", "business_state", "write_status", "write_status_scope",
                                       "quiet_phase", "recovery") if key in item}
    if request_event(item):
        binding.update(request_id=item["request_id"], generation=int(revision))
        revision = f"{item['request_id']}:{revision}"
        facts.update(state=outcome["state"], prompt_terminal=False)
    elif kind == "start_failed":
        revision = item.get("start_action_id", revision)
    if kind in {"progress", "stuck"}:
        if progress := item.get("progress"):
            facts["progress"] = {key: progress[key] for key in ("last_activity_at", "waiting_start_seconds", "tool_calls")
                                 if key in progress}
    elif diagnostic := (item.get("diagnostic") or next(iter(diagnostic_summary(outcome.get("diagnostic"))), None)):
        facts["diagnostic"] = {**diagnostic, "affects_execution": diagnostic["severity"] != "info"}
    if kind in {"start_unconfirmed", "observation_ended"}:
        revision = _observation_revision(item)
        legacy = (item.get("start_action_id") if kind == "start_unconfirmed"
                  else fingerprint(item["observation_end_basis"]))
        saved = db.execute("""
            SELECT binding_json,facts_json FROM v026_event
            WHERE (provider,task_id,operation_id,kind,revision)=(?,?,?,?,?)
        """, (operation.provider, operation.task_id, operation.operation_id, kind, legacy)).fetchone()
        if saved is not None and json.loads(saved["binding_json"]) == binding and json.loads(saved["facts_json"]) == facts:
            revision = legacy
    return {"binding": binding, "kind": kind, "revision": revision,
            "recorded_at": item.get("observed_at") or wake_plan._stamp(at), "facts": facts}


def live(db, scope, task, origin, at, interval_seconds, *, deadlines=None):
    due = "9999"
    if interval_seconds:
        accepted = datetime.fromisoformat(origin["accepted_at"])
        interval = timedelta(seconds=interval_seconds)
        if (slot := (at - accepted) // interval) > 0:
            due = wake_plan._stamp(accepted + slot * interval)
        if deadlines is not None:
            deadlines.append(datetime.fromisoformat(wake_plan._after(accepted, max(1, slot + 1) * interval_seconds)))
    yield from wake_plan.live_events(db, {**scope, "progress_due_at": due}, task, at, deadlines=deadlines)


def live_progress(db, provider, item):
    turn = turn_row(db, item["operation_id"], provider)
    progress = {}
    if turn is not None and all(turn[key] == item[key] for key in REF_FIELDS):
        progress = json.loads(turn["outcome_json"]).get("progress") or {}
    return {**progress, **item.get("progress", {})}


def reminder_turn_fields(db, item, *, provider=None, include_configuration=True):
    from chancery.state.v026 import OperationRef
    from chancery.state.v026_store import observations
    from chancery.tasks.records import answer_facts, business_outcome, operation_diagnostic, operation_row, turn_row
    if item.get("recovery"):
        return {}
    if item.get("turn_id") is None:
        operation = operation_row(db, item["operation_id"], provider)
        if operation is None or operation["task_id"] != item["task_id"]:
            return {}
        outcome = json.loads(operation["outcome_json"])
        diagnostic = item.get("diagnostic") or operation_diagnostic(
            db, operation["provider"], item["operation_id"], None, outcome,
        )
        summary = outcome_diagnostic_summary(diagnostic, outcome)
        return {"diagnostic_summary": summary} if summary else {}
    turn = turn_row(db, item["operation_id"], provider)
    if turn is None or any(turn[key] != item[key] for key in REF_FIELDS):
        return {}
    operation = operation_row(db, item["operation_id"], provider)
    provider = operation["provider"]
    outcome = json.loads(turn["outcome_json"])
    fields = {}
    if item["event"] in {"progress", "stuck"}:
        progress = outcome.get("progress") or {}
        fields["progress"] = {**progress, **item.get("progress", {})}
    if item["event"] in SETTLED_KINDS and turn["terminal_kind"] is not None and (
        provider != "codex" or item.get("final") is True
    ):
        answer = answer_facts(db, provider, turn, outcome)
        if provider != "codex" or answer["final"]:
            fields.update(answer)
        else:
            fields.update(final=False, final_reason=answer.get("answer_attribution", {}).get("reason")
                          or "native_final_answer_unverified")
        business = business_outcome(db, provider, item["task_id"], item["operation_id"], answer, terminal=True)
        fields.update(business_state=business["state"], business_outcome=business)
    if item.get("answer_pending") or (provider == "codex" and item.get("final_reason") and not item.get("final")):
        fields.setdefault("business_outcome", {"state": "unknown", "reason": item.get("final_reason")
                                               or "native_final_answer_unverified"})
    operation_outcome = json.loads(operation["outcome_json"])
    diagnostic = item.get("diagnostic")
    if provider == "dsh" and fields.get("business_state") == "failed":
        # Older reminders can lack the cause even when the original log already proves it.
        diagnostic = operation_diagnostic(db, provider, item["operation_id"], turn, operation_outcome,
                                          failure_only=True) or diagnostic
    if diagnostic is None and (item["event"] not in SETTLED_KINDS or item.get("state") == operation_outcome["state"]):
        diagnostic = operation_outcome.get("diagnostic")
    if summaries := outcome_diagnostic_summary(diagnostic, operation_outcome, outcome):
        fields["diagnostic_summary"] = summaries
    if include_configuration:
        ref = OperationRef(provider, item["task_id"], item["operation_id"])
        fields["turn_configuration"] = observations.configuration(db, ref, turn["turn_id"])
    return fields


def reminder_item(db, event, *, include_configuration=True):
    from . import wake_plan

    bound = event["binding"]
    item = {**ref(bound), **event["facts"], "event": event["kind"]}
    if event["kind"] == "start_failed":
        # Controller launch failure may already be committed by the admitting transaction.
        item.setdefault("state", "failed")
        item.setdefault("write_status", item.get("prompt_write", "not_written"))
        item.setdefault("prompt_terminal", False)
    if "write_status" in item:
        item.setdefault("write_status_scope", "business_action")
    if "request_id" in bound:
        item["request_id"] = bound["request_id"]
        if "generation" in bound:
            item["generation"] = bound["generation"]
    if (task := wake_plan.task_for(db, bound)) is not None:
        item["label"] = json.loads(task["startup_json"]).get("label")
    item.update(reminder_turn_fields(db, item, provider=bound["provider"], include_configuration=include_configuration))
    return item


def event_table(db, ticket):
    return ("codex_host_event" if db.execute("SELECT 1 FROM codex_host_subscription WHERE ticket=?", (ticket,)).fetchone()
            is not None else "host_event")


def _shared_subscription(db, table, ticket):
    transport_table = "codex_host_subscription" if table == "codex_host_event" else "host_subscription"
    return db.execute(f"""
        SELECT s.*, r.state_root_id FROM {transport_table} t
        JOIN v026_subscription s ON s.ticket=json_extract(t.binding_json,'$.notification_ticket')
          AND (s.host,s.host_session,s.origin_invocation_id,s.task_id,s.operation_id)=
              (t.host,t.host_session,t.origin_invocation_id,t.task_id,t.operation_id)
        JOIN v025_settings r ON r.singleton=1
        WHERE t.ticket=? AND s.state='active'
    """, (ticket,)).fetchone()


def _shared_event(db, sub, revision, item):
    operation = OperationRef(sub["provider"], sub["task_id"], sub["operation_id"])
    row = original(db, operation)
    if row is None or (item["task_id"], item["operation_id"]) != (sub["task_id"], sub["operation_id"]):
        return None
    event = _document(db, sub["state_root_id"], operation, revision, item, json.loads(row["outcome_json"]), wake_plan.now())
    saved = db.execute("""
        SELECT event_id FROM v026_event WHERE (provider,task_id,operation_id,kind,revision)=(?,?,?,?,?)
    """, (operation.provider, operation.task_id, operation.operation_id, event["kind"], event["revision"])).fetchone()
    return saved[0] if saved is not None else notifications.publish(db, event)


def _shared_delivery(db, ticket, key, revision):
    table = event_table(db, ticket)
    sub = _shared_subscription(db, table, ticket)
    if sub is None or (row := event_row(db, ticket, key, revision)) is None:
        return None
    event_id = _shared_event(db, sub, revision, json.loads(row["observed_json"]))
    delivery = db.execute("""
        SELECT notification_id,state,revision FROM v026_delivery JOIN v026_event USING(event_id)
        WHERE ticket=? AND event_id=?
    """, (sub["ticket"], event_id)).fetchone()
    if delivery is None:
        return None
    proof = {"ticket": sub["ticket"], "operation_id": sub["operation_id"], "event_id": event_id,
             "revision": delivery["revision"], "host": sub["host"], "via": "host_session",
             "host_session": sub["host_session"], "host_context": sub["host_context"]}
    return delivery, proof


def claim_direct(db, ticket, key, revision, token):
    if result := _shared_delivery(db, ticket, key, revision):
        delivery, proof = result
        if notifications.claim_delivery(db, delivery["notification_id"], {**proof, "token": token}):
            return delivery["notification_id"]


def record_direct(db, notices, token, state, facts):
    for notice in notices:
        notifications.record_delivery(db, notice, state, claim_token=token, facts=facts)


def save(db, ticket, events):
    table = event_table(db, ticket)
    sub = _shared_subscription(db, table, ticket)
    for key, revision, item in events:
        public = {field: value for field, value in item.items() if field != "permission"}
        db.execute(f"""INSERT INTO {table}(ticket,event_key,event_revision,orig_ref_json,observed_json)
                   VALUES(?,?,?,?,?) ON CONFLICT(ticket,event_key,event_revision) DO UPDATE
                   SET observed_json=excluded.observed_json
                   WHERE json_extract(observed_json,'$.event')<>json_extract(excluded.observed_json,'$.event')
                     AND orig_ref_json=excluded.orig_ref_json""",
                   (ticket, key, revision, dumps(ref(item)), dumps(public)))
        if sub is not None:
            _shared_event(db, sub, revision, public)


def confirmed_interactions(db, ticket):
    for row in db.execute("""
        SELECT i.task_id,i.operation_id,i.turn_id,i.request_id,a.action_id,a.target_json,a.receipt_json
        FROM host_subscription s JOIN interaction i ON (i.task_id,i.operation_id)=(s.task_id,s.operation_id)
        JOIN action a ON a.scope_key='reply:' || i.operation_id || ':' || i.request_id
            AND (a.task_id,a.operation_id,a.turn_id,a.request_id)=(i.task_id,i.operation_id,i.turn_id,i.request_id)
            AND a.kind='reply' AND a.phase='confirmed'
        WHERE s.ticket=?
        """, (ticket,)):
        target = json.loads(row["target_json"])
        native_receipt = json.loads(row["receipt_json"] or "{}").get("native_receipt") or {}
        # The receipt belongs to the answer's generation, even after a later conflict.
        if native_receipt.get("confirmed_effect") == "native_interaction_answered" and (
            native := native_receipt.get("native_record_ref")
        ):
            binding = {field: row[field] for field in REF_FIELDS}
            yield interaction_event(binding, row["request_id"], target.get("generation")), {
                "source": "native_reply", "action_id": row["action_id"], "native_record_ref": native,
            }


def event_row(db, ticket, key, revision):
    table = event_table(db, ticket)
    return db.execute(f"SELECT * FROM {table} WHERE ticket=? AND event_key=? AND event_revision=?",
                      (ticket, key, revision)).fetchone()


def consume(db, ticket, key, revision, basis):
    table = event_table(db, ticket)
    db.execute(f"UPDATE {table} SET consumption_json=? WHERE ticket=? AND event_key=? AND event_revision=? "
               "AND consumption_json IS NULL", (dumps(basis), ticket, key, revision))
    if result := _shared_delivery(db, ticket, key, revision):
        delivery, proof = result
        notice = delivery["notification_id"]
        if delivery["state"] in {"pending", "not_sent"}:
            notifications.claim_delivery(db, notice, {**proof, "token": uuid4().hex})
        if invocation := basis.get("invocation_id"):
            proof["read_invocation_id"] = invocation
        notifications.consume(db, notice, proof)


def matches_read(item, body, tool, *, allow_final_growth=False):
    if ref(item) != ref(body) or body.get("unchanged"):
        return False
    if item["event"] in {"completed", "failed"}:
        final = item.get("final") is True
        final_matches = body.get("final") is final or (
            (allow_final_growth or item.get("answer_pending")) and not final and body.get("final") is True
        )
        if body.get("prompt_terminal") is True:
            return (body.get("terminal_kind") == item["terminal_kind"] and final_matches
                    and "stop_reason" in body and body["stop_reason"] == item["stop_reason"])
        return (tool == "result" and body.get("source") == "answer" and final_matches
                and body.get("state") == item["state"])
    if item["event"] in {"observation_ended", "start_failed", "start_unconfirmed"}:
        return (body.get("prompt_terminal") is False
                and body.get("observation_end_basis") == item["observation_end_basis"])
    return False
