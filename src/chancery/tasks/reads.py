"""Read task heads and selected evidence through short WAL snapshots."""

from datetime import UTC, datetime
import json

from chancery.api import caller_sessions
from chancery.codex_permissions import public_task_permissions
from chancery.common import ToolError, decode_cursor, diagnostic_write_facts, digest, dumps, encode_cursor, fingerprint
from chancery.hosts.render import (
    INTERACTION_KINDS, REQUEST_READ_HINT, completion_fields, diagnostic_summary, interaction_hint,
    outcome_diagnostic_summary, progress_summary, wait_entry,
)
from chancery.permissions import respond as permission_replies
from chancery.permissions.projection import SOURCE_ERRORS, latest_frontier, public_request, public_review, request_binding
from chancery.permissions.review import PENDING_REVIEW, awaiting_review
from chancery.permissions.source import read_snapshot, reference
from chancery.policy.presentation import quote_excerpt
from chancery.state import StateError
from chancery.state.artifact import read_artifact
from chancery.state import codex_observation
from chancery.state.codex_extension import evidence_ref
from chancery.state.codex_payload import decode_payload
from chancery.state.configuration_view import model_settings
from chancery.state.retirement import child_processes
from chancery.state.v026 import OperationRef
from chancery.state.v026_store import observations
from .page_records import PageRecords
from .process_recovery import PROCESS_ALIVE, PROCESS_EXITED, process_exit_due
from .recovery import NATIVE_RECOVERY_EXHAUSTED, NATIVE_RECOVERY_UNVERIFIED, ReadAccess
from .records import (
    ACP_RECOVERY_REASONS, EMPTY_SHA, LIVE_STATES, PENDING_CONTROL, PHASE_FOR_WRITE,
    acceptance, answer_attribution, answer_facts, answer_is_final, attachments, business_outcome, by_scope,
    delivery, has_saved_steering, has_steer_storage, legacy_configuration_head, needs_user_attention,
    operation_close, operation_diagnostic, operation_row, pending_codex_answers, pending_interaction, prompt_action,
    saved_answer_projection, task_row, turn_attachment, turn_row, unconfirmed_codex_turns,
)


def identity(task, operation, turn):
    return {"task_id": task["task_id"], "provider": task["provider"],
            "operation_id": operation["operation_id"], "turn_id": turn["turn_id"] if turn is not None else None}


def _native_binding(row):
    binding = json.loads(row["native_binding_json"])
    binding.pop("writer_process_identity", None)
    binding.pop("configuration_head", None)
    return binding


def schedule_steering_repair(service, db, task):
    task_id = task["task_id"]
    if task["provider"] == "codex" and has_saved_steering(db, (task_id,)):
        from . import codex_steering

        if codex_steering.needs_projection_repair(db, (task_id,)):
            service.schedule_steering_repair(task_id)


def observed_delivery(service, action, *, recovering=False):
    out = delivery(action)
    known = service.known_write(action)
    if known is not None and action["phase"] in {"intent", "attempting", "unknown"}:
        out.update(phase=PHASE_FOR_WRITE[known], write_status=known)
    elif known == "written" and out["write_status"] == "unknown":
        out["write_status"] = known
    if recovering and out["phase"] == "attempting" and out["write_status"] == "unknown":
        # The original attempt can no longer publish its write receipt.
        out["phase"] = "unknown"
    return out


def _pending(db, turn, *, store, fresh, session, rows=None):
    if turn is None:
        return []
    if rows is None:
        rows = db.execute("SELECT * FROM interaction WHERE turn_id=? AND state='pending' ORDER BY rowid",
                          (turn["turn_id"],))
    requests = []
    for row in rows:
        review = json.loads(row["review_json"])
        permission_review = None
        if review["kind"] != "question":
            permission_review = public_review(store, review, row["generation"]) if fresh else None
            if permission_review is None:
                previous = review.get("permission_review") or {}
                binding = previous.get("binding") or request_binding(row, review, turn, session)
                reason = "permission_review_pending" if fresh else "native_projection_pending"
                permission_review = awaiting_review(binding, review["params"], reason)
        requests.append(public_request(row, review, permission_review))
    return requests


def ready_requests(head):
    if (head["prompt_terminal"] or head["state"] not in {"running", "waiting_for_user", "waiting_for_approval"}
            or head.get("observation_end_basis") or head.get("recovery") or head.get("native_access")
            or head["native_session_closed"]
            or head.get("task_closed") or head.get("pending_requests_limitation")
            or (head.get("projection") or {}).get("pending_record_count")):
        return []
    return [item for item in head.get("pending_requests", ())
            if item["kind"] in INTERACTION_KINDS
            and (item.get("permission_review") or {}).get("reason") not in PENDING_REVIEW]


def wait_guidance(head, ready):
    if head["prompt_terminal"]:
        if (head["state"] != "failed" and head["terminal_kind"] != "native_rpc_error"
                and (head.get("business_outcome") or {}).get("state") != "failed"):
            return completion_fields(head)
    elif ready:
        return {"hint": " ".join(dict.fromkeys(interaction_hint(item) for item in ready))}
    elif (head.get("pending_requests") or head.get("pending_requests_limitation") == "native_projection_pending"
          or (head.get("projection") or {}).get("pending_record_count")):
        return {"hint": REQUEST_READ_HINT, "read": wait_entry(head)}
    return {}


def live_request(service, db, item):
    """Recheck the exact reminder revision against the owning service's current head."""
    try:
        task = task_row(db, item["task_id"])
    except ToolError:
        return None, "original_native_connection_unobservable"
    operation_id = item["operation_id"]
    if task["active_operation_id"] != operation_id:
        return None, "original_revision_superseded"
    if service.controller(task["task_id"]) is None:
        return None, "original_native_connection_unobservable"
    operation = operation_row(db, operation_id, task["provider"])
    if operation is None:
        return None, "original_revision_superseded"
    head = operation_head(service, db, task, operation, include_projection=False)
    if head["turn_id"] != item["turn_id"]:
        return None, "original_revision_superseded"
    if limitation := head.get("pending_requests_limitation"):
        return None, limitation
    for request in ready_requests(head):
        if all(request.get(key) == item.get(key) for key in ("request_id", "generation", "kind")):
            return request, None
    return None, "original_request_not_ready"


def callback_diagnostic(head):
    return needs_user_attention(head.get("diagnostic"))


def _codex_pending(db, turn, connection, rows=None):
    if turn is None or connection is None:
        return []
    if rows is None:
        rows = db.execute("SELECT * FROM codex_interaction WHERE turn_id=? AND connection_id=? "
                          "AND state='pending' ORDER BY rowid", (turn["turn_id"], connection))
    return [
        {**{field: row[field] for field in ("request_id", "method", "generation")},
         **json.loads(row["review_json"])}
        for row in rows if row["connection_id"] == connection
    ]


def _waiting_state(state, pending):
    if state != "running":
        return state
    blocking = [request for request in pending if request.get("blocking", True)]
    if not blocking:
        return state
    return "waiting_for_user" if any(request["kind"] == "question" for request in blocking) else "waiting_for_approval"


def _codex_attachment(db, task):
    return db.execute("""
        SELECT c.connection_id,c.owner_epoch,c.opened_at,t.thread_id AS native_session_id,
            t.thread_id AS session_key, NULL AS home_ref, NULL AS log_root_ref, '{}' AS facts_json
        FROM codex_connection c LEFT JOIN codex_callee_thread t USING(task_id)
        WHERE c.task_id=? ORDER BY c.rowid DESC LIMIT 1
        """, (task["task_id"],)).fetchone()


def _attachment(db, task):
    if task["provider"] == "codex":
        return _codex_attachment(db, task)
    return attachments(db, task["task_id"])


def projection(service, db, task, attachment=None, *, details=False):
    ctrl = service.controller(task["task_id"])
    if ctrl is not None and ctrl.epoch == task["owner_epoch"]:
        live = ctrl.live_projection(details=details)
        if live is not None:
            if task["provider"] == "codex":
                # Projection backlog counts records, including derived facts.
                count, oldest = db.execute("""
                    SELECT count(*),min(recorded_at) FROM codex_evidence
                    WHERE event_id>? AND event_id<=? AND task_id=?
                    """, (task["consumed_seq"] or 0, task["durable_seq"], task["task_id"])).fetchone()
                live.update({key: task[key] for key in ("received_seq", "durable_seq", "consumed_seq")},
                            pending_record_count=count, oldest_pending_received_at=oldest)
            return live
    return {
        "observation": "retained" if task["consumed_seq"] is not None else "unknown",
        "connection_id": attachment["connection_id"] if attachment is not None else None,
        "owner_epoch": attachment["owner_epoch"] if attachment is not None else None,
        "received_seq": task["received_seq"], "durable_seq": task["durable_seq"], "consumed_seq": task["consumed_seq"],
        "pending_record_count": None, "oldest_pending_received_at": None,
    }


def _availability(service, db, task, operation, read_access):
    history_limitation = getattr(service, "history_limitation", None)
    limitation = history_limitation(db, task, operation=operation, read_access=read_access) if history_limitation else None
    recovery = (service.recovery_status(task)
                if operation == task["current_operation_id"] and limitation is None else None)
    return limitation, recovery


def operation_head(service, db, task, operation, *, include_projection=True, read_access=None, availability=None,
                   page=None):
    provider = task["provider"]
    op = operation["operation_id"]
    current = op == task["current_operation_id"]
    codex = provider == "codex"
    turn = turn_row(db, op, provider) if page is None else page.turns.get((codex, op))
    pending_rows = None
    if page is not None and turn is not None:
        pending_rows = page.pending.get((codex, turn["turn_id"]), ())
    load_json = json.loads if page is None else page.load_json
    outcome = load_json(operation["outcome_json"])
    turn_outcome = load_json(turn["outcome_json"]) if turn is not None else {}
    projected = saved_answer_projection(db, provider, turn, turn_outcome, page=page)
    if projected is not None:
        turn_outcome, replacement = projected
        answer_characters = len(replacement)
    else:
        answer_characters = turn["answer_characters"] if turn is not None else 0
    task_facts = load_json(task["head_json"])
    startup = load_json(task["startup_json"])
    terminal = turn["terminal_kind"] if turn is not None else None
    limitation, recovery = availability if availability is not None else _availability(service, db, task, op, read_access)
    if page is None:
        prompt = prompt_action(db, op, provider)
        cancel = by_scope(db, f"cancel:{op}", provider)
        close = operation_close(db, task_facts, op) if provider == "dsh" else None
    else:
        prompt = page.actions.get((codex, f"prompt:{op}"))
        cancel = page.actions.get((codex, f"cancel:{op}"))
        close = page.close_action(task_facts, op) if provider == "dsh" else None
    prompt_delivery = observed_delivery(service, prompt, recovering=recovery is not None)
    phase = prompt_delivery["phase"]
    native_closed = bool(close is not None and task_facts.get("native_session_closed"))
    ctrl = service.controller(task["task_id"])
    observable = (recovery is None and ctrl is not None and ctrl.epoch == task["owner_epoch"]
                  and not (ctrl.eof or ctrl.stopping))
    attached = bool(observable and ctrl.session_key is not None and (
        current or turn is not None and turn["connection_id"] == ctrl.connection
    ) and not native_closed)

    state = outcome["state"]
    out = identity(task, operation, turn)
    if limitation is not None:
        out["native_access"] = {"state": "unavailable", "reason": limitation}
    if recovery is not None:
        out["recovery"] = recovery
    if not (observable or terminal or outcome.get("observation_end_basis")) and state in LIVE_STATES:
        out.update(last_recorded_state=state, limitation="original_native_connection_unobservable")
        state = "unknown"
    if provider in ("kimi", "agy"):
        if outcome.get("observation_end_basis") and phase == "not_sent" or turn_outcome.get("stop_reason") == "cancelled":
            out["pending_requests"] = []
        elif terminal and (not current or not observable) and not (pending_interaction(db, turn) if page is None
                                                                     else pending_rows):
            out["pending_requests"] = []
        elif observable:
            fresh = ctrl._caught_up(consumed_seq=task["consumed_seq"], include_unframed=True)
            pending = _pending(db, turn, store=service.state.store, fresh=fresh, session=ctrl.session,
                               rows=pending_rows)
            if pending or fresh:
                out["pending_requests"] = pending
            if not fresh:
                out["pending_requests_limitation"] = "native_projection_pending"
            if pending and state == "running":
                state = ("waiting_for_user" if any(p["kind"] == "question" for p in pending)
                         else "waiting_for_approval")
        else:
            out["pending_requests_limitation"] = "original_native_connection_unobservable"
    elif provider == "codex":
        if terminal or phase == "not_sent":
            out["pending_requests"] = []
        elif outcome.get("observation_end_basis") or observable and current and ctrl.observed_read_only:
            out["pending_requests"] = []
            out["pending_requests_limitation"] = "original_native_connection_unobservable"
        elif attached and current and not outcome.get("observation_end_basis"):
            pending = _codex_pending(db, turn, ctrl.connection, pending_rows)
            if (task["consumed_seq"] != task["durable_seq"]
                    or pending and ctrl.driver is not None and ctrl.driver.receive_pending()):
                out["pending_requests_limitation"] = "native_projection_pending"
            else:
                out["pending_requests"] = pending
                state = _waiting_state(state, pending)
        else:
            out["pending_requests_limitation"] = "original_native_connection_unobservable"
    if native_closed:
        state = "closed"
    elif close is not None and close["phase"] in PENDING_CONTROL:
        close_end = json.loads(close["receipt_json"] or "{}").get("observation_end")
        if close_end is not None:
            out["close_observation_end_basis"] = close_end
        elif observable:
            state = "closing"

    accepted = acceptance(operation["kind"], phase, send_unknown=outcome.get("native_prompt_send_unknown"))
    out.update(
        state=state, prompt_terminal=bool(terminal), terminal_kind=terminal,
        stop_reason=turn_outcome.get("stop_reason"),
        acceptance=accepted, attached=attached,
        write_status=prompt_delivery["write_status"], write_status_scope=prompt_delivery["write_status_scope"],
        native_start_evidence=turn_outcome.get("native_start_evidence"),
        native_prompt_send_unknown=accepted == "native_prompt_send_unknown",
        cancel_requested=cancel is not None, native_stop_confirmed=bool(cancel is not None and
            cancel["phase"] == "confirmed" and turn_outcome.get("stop_reason") in {"cancelled", "interrupted"}),
        session_close_requested=close is not None, native_session_closed=native_closed,
        answer_characters=answer_characters,
    )
    if current:
        if page is None:
            local_close = db.execute("""
                SELECT native_state FROM v026_task_close WHERE provider=? AND task_id=?
            """, (provider, task["task_id"])).fetchone()
        else:
            local_close = page.closes.get((provider, task["task_id"]))
        if local_close is not None:
            out.update(task_closed=True, native_close=local_close["native_state"])
            if provider != "codex":
                out.update(session_close_requested=True, native_session_closed=local_close["native_state"] == "closed")
    if current and include_projection:
        attached_record = _attachment(db, task) if not observable else None
        out["projection"] = projection(service, db, task, attached_record)
    for key in ("observation_end_basis", "last_recorded_state", "limitation"):
        if outcome.get(key) is not None:
            out[key] = outcome[key]
    if diagnostic := operation_diagnostic(db, provider, op, turn, outcome, page=page):
        out["diagnostic"] = diagnostic
    if terminal and (basis := turn_outcome.get("terminal_basis")):
        out["terminal_basis"] = basis
    answer = answer_facts(db, provider, turn, turn_outcome, projected=projected, page=page)
    out.update(answer)
    if business := business_outcome(db, provider, task["task_id"], op, answer, terminal=bool(terminal), page=page):
        out["business_outcome"] = business
    dsh_business_failed = provider == "dsh" and business is not None and business["state"] == "failed"
    if current and task_facts.get("integrity_error") and outcome["state"] != "failed" and not dsh_business_failed:
        out["diagnostic"] = {"origin": "native_journal_integrity", "message": task_facts["integrity_error"]}
    if "label" in startup:
        out["label"] = startup["label"]
    if provider == "codex":
        out.update(public_task_permissions(startup, task_facts, outcome))
        if warning := outcome.get("sidebar_warning") or task_facts.get("sidebar_warning"):
            out["sidebar_warning"] = warning
    if provider == "codex" and include_projection and current and has_steer_storage(db):
        from . import codex_steering

        out["steers"] = [
            codex_steering.public_status(codex_steering.receipt_view(db, item))
            for item in (codex_steering.rows(db, task["task_id"], turn["turn_id"]) if turn is not None else ())
        ]
    show_progress = include_projection and current and not terminal and state in LIVE_STATES
    if show_progress and (summary := progress_summary(turn_outcome.get("progress"))):
        out["progress"] = summary
    if diagnostics := outcome_diagnostic_summary(out.get("diagnostic"), outcome, turn_outcome):
        out["diagnostic_summary"] = diagnostics
    if provider == "codex":
        status = dict(out)
        if "projection" in status:
            # Evidence frontiers can advance for an older turn without changing
            # the current operation or its progress.
            status["projection"] = {key: out["projection"][key] for key in (
                "observation", "connection_id", "owner_epoch",
            )}
        if status.get("pending_requests_limitation") == "native_projection_pending":
            status["pending_requests"] = pending
            status["state"] = _waiting_state(status["state"], pending)
            if not pending:
                # An unrelated receive frontier must not change an empty pending set.
                status.pop("pending_requests_limitation")
        out["revision"] = fingerprint(status)
    else:
        out["revision"] = fingerprint([task["revision"] if current else None, out])
    if (current and task["active_operation_id"] == op and state in LIVE_STATES and not terminal
            and (show_progress or not turn_outcome.get("native_start_evidence"))):
        _progress_clock(out, operation, turn_outcome)
    return out


def _progress_clock(out, operation, turn_outcome):
    now = datetime.now(UTC)
    if (started := turn_outcome.get("native_started_at")) is not None:
        out.setdefault("progress", {})["running_seconds"] = max(0, now.timestamp() - started)
    elif not turn_outcome.get("native_start_evidence"):
        stamp = turn_outcome.get("prompt_written_at") or operation["accepted_at"]
        out.setdefault("progress", {})["waiting_start_seconds"] = max(
            0, (now - datetime.fromisoformat(stamp)).total_seconds(),
        )


def _recover_codex_original(service, db, head, *, allow_attach=True):
    if head["provider"] != "codex" or "native_access" in head:
        return
    controller = service.controller(head["task_id"])
    if allow_attach and head["turn_id"] is not None and head["prompt_terminal"] and not head["final"]:
        for turn in pending_codex_answers(db, turn_id=head["turn_id"]):
            now = codex_observation.time()
            if codex_observation.delay_until_due(db, turn, now, public=True) == 0:
                service.schedule_recovery(head["task_id"], codex_turn_id=head["turn_id"], public_answer=True)
                return
            if controller is None:
                delay = codex_observation.delay_until_due(db, turn, now)
                if delay != float("inf"):
                    service.schedule_codex_answer_recovery(head["task_id"], delay=delay)
            else:
                controller.wake_pending_answers()
            return
    if allow_attach and head["turn_id"] is not None and (head["prompt_terminal"] or not head["attached"]):
        from . import codex_steering

        if has_steer_storage(db):
            pending_steers = codex_steering.pending_turns(db, head["task_id"], head["turn_id"])
            now = codex_observation.time()
            if any(turn["terminal_kind"] is None or codex_observation.steer_delay(db, turn, now) == 0
                   for turn in pending_steers):
                service.schedule_recovery(head["task_id"], codex_turn_id=head["turn_id"])
                return
    if controller is not None and controller.wake_pending_answers():
        return
    if not allow_attach or head["attached"] or head["turn_id"] is None:
        return
    locally_owned = controller is not None
    unconfirmed = (not head["prompt_terminal"] and head.get("observation_end_basis") and any(
        turn["turn_id"] == head["turn_id"]
        for turn in unconfirmed_codex_turns(db, head["task_id"], written_only=locally_owned)))
    if unconfirmed:
        service.schedule_recovery(head["task_id"], codex_turn_id=head["turn_id"])


def read_status(service, task_id, audit=None, *, wait_heads=None, final=False):
    if (projection := getattr(service, "modeb_projection", None)) is not None:
        return projection.status(task_id, audit=audit)
    with service.state.read() as db:
        task = task_row(db, task_id)
        op = operation_row(db, task["current_operation_id"], task["provider"])
        if wait_heads is None:
            schedule_steering_repair(service, db, task)
            out = operation_head(service, db, task, op)
        else:
            out = wait_heads.head(service, db, task, op, ReadAccess(), final=final)
        _recover_codex_original(service, db, out)
        _recover_inactive_owner(service, db, task, op, out)
    if audit is not None:
        audit.bind(**out)
    return out


def _recover_inactive_owner(service, db, task, op, head):
    if ("native_access" in head or head["operation_id"] != task["current_operation_id"]
            or service.controller(task["task_id"]) is not None):
        return
    if head["provider"] == "codex":
        from .codex_evidence import pending_item_bindings

        if pending_item_bindings(task) is not None:
            service.schedule_recovery(task["task_id"])
            return
    if not head["prompt_terminal"] and process_exit_due(db, task, op):
        service.schedule_recovery(task["task_id"])
        return
    if head["state"] != "unknown":
        return
    basis = (head.get("observation_end_basis") or {}).get("local_end") or {}
    acp_retry = head["provider"] != "codex" and basis.get("reason") in ACP_RECOVERY_REASONS
    if (basis.get("reason") not in {NATIVE_RECOVERY_EXHAUSTED, NATIVE_RECOVERY_UNVERIFIED, PROCESS_ALIVE}
            and (task["owner_id"] or task["active_operation_id"] or acp_retry)):
        service.schedule_recovery(task["task_id"])


def receipt(service, db, task, operation, replayed, audit=None):
    if replayed:
        head = operation_head(service, db, task, operation, include_projection=False)
    else:
        head = {**identity(task, operation, None), "state": "starting", "native_prompt_send_unknown": False,
                "acceptance": acceptance(operation["kind"], "intent")}
    summary = {k: head[k] for k in ("task_id", "provider", "operation_id", "turn_id", "state", "acceptance")}
    out = {**summary, "request_key": operation["request_key"], "replayed": replayed, "operation": summary,
           "native_prompt_send_unknown": head["native_prompt_send_unknown"]}
    policy = db.execute("SELECT policy_revision FROM v026_operation WHERE provider=? AND task_id=? AND operation_id=?",
                        (task["provider"], task["task_id"], operation["operation_id"])).fetchone()
    out["policy_revision"] = policy[0] if policy is not None else None
    if out["policy_revision"] is None:
        out["policy_revision_reason"] = "missing_legacy_evidence"
    if head.get("diagnostic"):
        out["diagnostic"] = head["diagnostic"]
    if recovery := head.get("recovery"):
        out["recovery"] = recovery
    if audit is not None:
        op = operation["operation_id"]
        audit.bind(**summary, action_id=prompt_action(db, op, task["provider"])["action_id"])
        if errors := audit.errors(op):
            out["audit_errors"] = errors
    return out


def _task_cursor(value, provider, owner_key):
    try:
        parts = decode_cursor(value)
        if encode_cursor(parts) != value:
            raise ValueError
        if owner_key is not None:
            scope, *parts = parts
            if scope != owner_key:
                raise ValueError
        saved_provider, seq, *extra = parts
        if saved_provider != provider or type(seq) is not int:
            raise ValueError
        if not extra and 0 < seq < 2**63:
            return seq, 0
        if (provider is None and len(extra) == 1 and 0 <= seq < 2**63
                and type(extra[0]) is int and 0 < extra[0] < 2**63):
            return seq, extra[0]
        raise ValueError
    except (UnicodeError, ValueError, TypeError, OverflowError) as exc:
        context = "provider and caller scope" if owner_key is not None else "provider filter"
        raise ToolError("invalid_cursor", f"Task cursor is invalid for this {context}") from exc


def _task_scope(db, audit, *, task_key="task_id"):
    caller = caller_sessions.for_call(audit)
    details = {"scope": "mine"}
    if caller.session_id is not None:
        predicate, owner_id = "session_id=?", caller.session_id
        details["scope_basis"] = "session"
    else:
        predicate, owner_id = "session_id IS NULL AND connection_id=?", caller.connection_id
        details["scope_basis"] = "connection"
        details["scope_reason"] = ("session_id_mismatch" if caller.source == "uncertain"
                                   else "hook_unverified" if caller.process_session_id else "session_id_unavailable")
    owner_key = fingerprint([details["scope_basis"], owner_id])
    if not caller_sessions.available(db):
        return ["0"], [], details, owner_key
    return [f"{task_key} IN (SELECT ref FROM v025_caller_session WHERE kind='task' AND {predicate})"], [owner_id], details, owner_key


def _task_where(conditions):
    return (" WHERE " + " AND ".join(conditions)) if conditions else ""


def _active_cursor(value, provider, owner_key):
    try:
        kind, owner, source, seq, secondary, operation_id = decode_cursor(value)
        if (encode_cursor([kind, owner, source, seq, secondary, operation_id]) != value
                or (kind, owner, source) != ("active", owner_key, provider)
                or type(seq) is not int or not 0 <= seq < 2**63
                or type(secondary) is not int or not 0 <= secondary < 2**63
                or (not seq and not secondary) or (provider is not None and secondary)
                or not isinstance(operation_id, str) or not operation_id):
            raise ValueError
        return seq, secondary, operation_id
    except (UnicodeError, ValueError, TypeError, OverflowError) as exc:
        raise ToolError("invalid_cursor", "Task cursor is invalid for this state filter, provider and caller scope") from exc


_SUMMARY_TASK_COLUMNS = ("seq", "task_id", "provider", "workspace", "created_at", "current_operation_id",
                         "active_operation_id", "owner_epoch", "consumed_seq", "durable_seq")


def _active_task_rows(db, provider, cursor, owner_key, where, params, limit, *, summary=False):
    before = _active_cursor(cursor, provider, owner_key) if cursor is not None else None
    columns = ",".join(f"t.{name}" for name in _SUMMARY_TASK_COLUMNS) if summary else "t.*"
    for table in ("task", "codex_task"):
        codex = table == "codex_task"
        if provider is not None and (provider == "codex") != codex:
            continue
        seq, secondary = ("t.legacy_seq", "t.seq") if codex and provider is None else ("t.seq", "0")
        key = f"{seq},{secondary},c.operation_id"
        conditions = [*where, "c.state IN ('held','held_unknown')", "c.provider=t.provider"]
        values = params.copy()
        if provider is not None:
            conditions.append("c.provider=?")
            values.append(provider)
        if before is not None:
            conditions.append(f"({key})<(?,?,?)")
            values.extend(before)
        for row in db.execute(f"""
            SELECT {columns}, {seq} AS page_seq, {secondary} AS page_secondary,
                   c.operation_id AS held_operation, c.state AS capacity_state
            FROM v026_capacity c INDEXED BY v026_capacity_held
            CROSS JOIN {table} t ON t.task_id=c.task_id
            {_task_where(conditions)}
            ORDER BY page_seq DESC,page_secondary DESC,c.operation_id DESC LIMIT ?
        """, (*values, limit + 1)):
            yield (row["page_seq"], row["page_secondary"], row["held_operation"]), row


def _attention(db, task, op, head, *, page=None):
    outcome = json.loads(op["outcome_json"])
    if task["capacity_state"] == "held_unknown" or head["native_prompt_send_unknown"]:
        return {"category": "send_unconfirmed", "reason": outcome.get("capacity_hold_reason") or "native_prompt_send_unknown"}
    request_limitation = head.get("pending_requests_limitation") if not head["prompt_terminal"] else None
    if request_limitation or head["state"] == "unknown" or head.get("observation_end_basis") or head.get("native_access"):
        reason = (outcome.get("capacity_hold_reason")
                  or ((head.get("observation_end_basis") or {}).get("local_end") or {}).get("reason")
                  or (head.get("native_access") or head.get("recovery") or {}).get("reason")
                  or request_limitation or head.get("limitation") or "observation_unavailable")
        return {"category": "observation_unknown", "reason": reason}
    if not head["prompt_terminal"] and head["turn_id"] is not None:
        if page is not None:
            reviews = [(row["review_json"],)
                       for row in page.pending.get((task["provider"] == "codex", head["turn_id"]), ())]
        elif task["provider"] == "codex":
            reviews = db.execute("""
                SELECT review_json FROM codex_interaction WHERE turn_id=? AND state='pending'
            """, (head["turn_id"],))
        else:
            reviews = db.execute("""
                SELECT review_json FROM interaction WHERE turn_id=? AND state='pending'
            """, (head["turn_id"],))
        requests = [request for (review,) in reviews if (request := json.loads(review)).get("blocking", True)]
        if any(request.get("kind") == "question" for request in requests):
            return {"category": "waiting_for_user", "reason": "pending_native_question"}
        if requests:
            return {"category": "waiting_for_approval", "reason": "pending_native_approval"}
    return {"category": "in_flight", "reason": head["state"]}


def workspace_in_flight(db, workspace, operation_id):
    return [dict(row) | {"label": quote_excerpt(row["label"], 40)} for row in db.execute("""
        SELECT c.task_id,c.operation_id,c.provider,
               coalesce(json_extract(a.outcome_json,'$.state'),json_extract(k.outcome_json,'$.state'),'unknown') AS state,
               o.label
        FROM v026_capacity c INDEXED BY v026_capacity_held
        JOIN v026_operation o USING(provider,task_id,operation_id)
        LEFT JOIN task t ON c.provider<>'codex' AND t.task_id=c.task_id
        LEFT JOIN codex_task ct ON c.provider='codex' AND ct.task_id=c.task_id
        LEFT JOIN operation a ON c.provider<>'codex' AND a.operation_id=c.operation_id
        LEFT JOIN codex_operation k ON c.provider='codex' AND k.operation_id=c.operation_id
        WHERE c.state IN ('held','held_unknown') AND c.operation_id<>?
          AND coalesce(t.workspace,ct.workspace)=?
        ORDER BY c.started_at DESC,c.operation_id DESC LIMIT 3
    """, (operation_id, workspace))]


def _summary_settings_columns(field):
    effective = f"$.fields.{field}"
    return f"""
        CASE WHEN json_extract(cfg.effective_json,'{effective}.level')<>'unknown'
             THEN nullif(json_extract(cfg.effective_json,'{effective}.value'),'unknown') END AS effective_{field},
        coalesce(nullif(json_extract(cfg.requested_json,'$.{field}.value'),'unknown'),
                 nullif(json_extract(saved.selection_json,'$.settings.resolved.{field}'),'unknown'),
                 CASE WHEN o.kind='dispatch' THEN nullif(json_extract(t.startup_json,'$.{field}'),'unknown') END
        ) AS requested_{field}
    """


def _summary_facts(db, page, *, codex):
    if not page:
        return {}
    tasks, operations, turns, actions, requests = (
        ("codex_task", "codex_operation", "codex_task_turn", "codex_action", "codex_interaction") if codex else
        ("task", "operation", "turn", "action", "interaction")
    )
    close_fields = "NULL AS close_phase,NULL AS close_ended,0 AS native_closed" if codex else """
        closing.phase AS close_phase,json_extract(closing.receipt_json,'$.observation_end') AS close_ended,
        closing.action_id IS NOT NULL AND json_extract(t.head_json,'$.native_session_closed') AS native_closed
    """
    close_join = "" if codex else """
        LEFT JOIN action closing ON o.provider='dsh' AND closing.action_id=json_extract(t.head_json,'$.close_action_id')
          AND coalesce(json_extract(closing.target_json,'$.attempt_operation_id'),closing.operation_id)=o.operation_id
    """
    values = ",".join("(?,?)" for _ in page)
    params = [value for ref in page for value in ref]
    return {row["operation_id"]: row for row in db.execute(f"""
        WITH page(task_id,operation_id) AS (VALUES {values})
        SELECT o.task_id,o.operation_id,o.accepted_at,json_extract(o.outcome_json,'$.state') AS state,
               json_extract(o.outcome_json,'$.limitation') AS limitation,
               json_extract(o.outcome_json,'$.observation_end_basis.local_end.reason') AS end_reason,
               json_type(o.outcome_json,'$.observation_end_basis')='object' AS observation_ended,
               json_type(o.outcome_json,'$.writer_exit_evidence')='object' AS writer_exited,
               json_extract(o.outcome_json,'$.capacity_hold_reason') AS hold_reason,
               json_extract(o.outcome_json,'$.native_prompt_send_unknown') AS send_unknown,
               n.turn_id,n.connection_id,n.terminal_kind,n.terminal_at,n.answer_characters,n.outcome_json,
               coalesce(saved.label,json_extract(t.startup_json,'$.label')) AS label,
               saved.caller_family,cap.state AS capacity_state,closed.native_state IS NOT NULL AS task_closed,
               prompt.phase AS prompt_phase,{close_fields},
               (SELECT max(CASE WHEN json_extract(i.review_json,'$.blocking')=0 THEN 1
                                WHEN json_extract(i.review_json,'$.kind')='question' THEN 3 ELSE 2 END)
                FROM {requests} i
                WHERE (i.task_id,i.operation_id,i.turn_id)=(n.task_id,n.operation_id,n.turn_id)
                  AND i.state='pending') AS pending,
               {_summary_settings_columns('model')},{_summary_settings_columns('reasoning_effort')}
        FROM page p JOIN {tasks} t USING(task_id) JOIN {operations} o USING(task_id,operation_id)
        LEFT JOIN {turns} n ON (n.task_id,n.operation_id)=(o.task_id,o.operation_id)
        LEFT JOIN v026_operation saved ON (saved.provider,saved.task_id,saved.operation_id)=(o.provider,o.task_id,o.operation_id)
        LEFT JOIN v026_turn_configuration cfg
           ON (cfg.provider,cfg.task_id,cfg.operation_id,cfg.turn_id)=(o.provider,o.task_id,o.operation_id,n.turn_id)
        LEFT JOIN v026_task_close closed ON (closed.provider,closed.task_id)=(o.provider,o.task_id)
        LEFT JOIN v026_capacity cap ON (cap.provider,cap.task_id,cap.operation_id)=(o.provider,o.task_id,o.operation_id)
        LEFT JOIN {actions} prompt ON prompt.scope_key='prompt:'||o.operation_id
        {close_join}
    """, params)}


def _summary_duration(row, outcome, now, *, in_flight):
    if (outcome.get("terminal_basis") or {}).get("reason") == PROCESS_EXITED:
        return None
    if not row["terminal_kind"] and (
        not in_flight or row["state"] not in LIVE_STATES or row["observation_ended"] or row["writer_exited"]
    ):
        return None
    try:
        start = outcome.get("native_started_at")
        if start is None:
            start = datetime.fromisoformat(row["accepted_at"]).timestamp()
        end = datetime.fromisoformat(row["terminal_at"]).timestamp() if row["terminal_kind"] else now
        return round(end - start, 3) if end >= start else None
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _summary_state(service, task, row, *, held):
    state, pending = row["state"], row["pending"]
    provider = task["provider"]
    terminal = bool(row["terminal_kind"])
    ctrl = service.controller(task["task_id"]) if not terminal and state in LIVE_STATES else None
    recovery = getattr(ctrl, "recovery", None)
    observable = (ctrl is not None and ctrl.epoch == task["owner_epoch"] and not (ctrl.eof or ctrl.stopping)
                  and (recovery is None or recovery.done()))
    current = row["operation_id"] == task["current_operation_id"]
    pending_state = {2: "waiting_for_approval", 3: "waiting_for_user"}.get(pending)
    pending_limitation = None
    if observable and provider in {"kimi", "agy"}:
        if not ctrl._caught_up(consumed_seq=task["consumed_seq"], include_unframed=True):
            pending_limitation = "native_projection_pending"
    elif observable and provider == "codex" and row["prompt_phase"] != "not_sent":
        if not (current and row["connection_id"] == ctrl.connection and ctrl.session_key is not None
                and not ctrl.observed_read_only):
            pending_limitation = "original_native_connection_unobservable"
        elif task["consumed_seq"] != task["durable_seq"] or pending and ctrl.driver is not None and ctrl.driver.receive_pending():
            pending_limitation = "native_projection_pending"
    if row["native_closed"]:
        state = "closed"
    elif observable and row["close_phase"] in PENDING_CONTROL and not row["close_ended"]:
        state = "closing"
    elif not terminal and state in LIVE_STATES and not observable and not row["observation_ended"]:
        state = "unknown"
    elif state == "running" and pending_state and observable and pending_limitation is None:
        state = pending_state

    attention = None
    if held or pending:
        if row["capacity_state"] == "held_unknown" or row["send_unknown"] or row["prompt_phase"] == "unknown":
            attention = {"category": "send_unconfirmed", "reason": row["hold_reason"] or "native_prompt_send_unknown"}
        elif state == "unknown" or row["observation_ended"] or pending_limitation:
            reason = (row["hold_reason"] or row["end_reason"] or pending_limitation or row["limitation"]
                      or "original_native_connection_unobservable")
            attention = {"category": "observation_unknown", "reason": reason}
        elif pending and (terminal or row["task_closed"] or not observable):
            attention = {"category": "observation_unknown", "reason": "original_request_not_ready"}
        elif pending_state:
            reason = "pending_native_question" if pending_state == "waiting_for_user" else "pending_native_approval"
            attention = {"category": pending_state, "reason": reason}
        else:
            attention = {"category": "in_flight", "reason": "pending_native_request" if pending else state}
    return state, attention


def _summary_configuration(row):
    def setting(field):
        if value := row[f"effective_{field}"]:
            return value, "effective"
        if value := row[f"requested_{field}"]:
            return value, "requested"
        return None, "unknown"

    model, model_source = setting("model")
    effort, effort_source = setting("reasoning_effort")
    fields = {"model": model, "reasoning_effort": effort, "config_source": model_source}
    if model_source != effort_source:
        fields.update(config_source="mixed", model_source=model_source, reasoning_effort_source=effort_source)
    return fields


def _summary_page(service, db, page, *, active):
    groups, ordered = {True: [], False: []}, []
    for _, task in page:
        codex = task["provider"] == "codex"
        operation_id = task["held_operation"] if active else task["current_operation_id"]
        groups[codex].append((task["task_id"], operation_id))
        ordered.append((task, codex, operation_id))
    facts = {codex: _summary_facts(db, refs, codex=codex) for codex, refs in groups.items()}
    now = datetime.now(UTC).timestamp()
    summaries = []
    legacy_answers = {True: {}, False: {}}
    for task, codex, operation_id in ordered:
        row = facts[codex][operation_id]
        provider = task["provider"]
        turn = row if row["turn_id"] is not None else None
        outcome = json.loads(row["outcome_json"]) if turn is not None else {}
        projected = saved_answer_projection(db, provider, turn, outcome)
        characters = len(projected[1]) if projected is not None else (row["answer_characters"] or 0)
        answer = projected[0] if projected is not None else outcome
        attribution = answer_attribution(provider, answer, row["terminal_kind"], characters)
        final = answer_is_final(provider, row["terminal_kind"], answer, characters, attribution)
        held = row["capacity_state"] in {"held", "held_unknown"}
        in_flight = held or (row["capacity_state"] is None and task["active_operation_id"] == operation_id)
        state, attention = _summary_state(service, task, row, held=held)
        summary = {
            "task_id": task["task_id"], "provider": provider, "operation_id": operation_id, "turn_id": row["turn_id"],
            "label": row["label"], "workspace": task["workspace"], "created_at": task["created_at"], "state": state,
            "prompt_terminal": bool(row["terminal_kind"]), "final": final, "task_closed": bool(row["task_closed"]),
            "answer_characters": characters, "attention": attention, "caller_family": row["caller_family"],
            **_summary_configuration(row),
            "duration_seconds": _summary_duration(row, outcome, now, in_flight=in_flight),
        }
        if final and projected is None and "readable_reply" not in outcome:
            legacy_answers[codex][row["turn_id"]] = summary
        summaries.append(summary)
    # Older projections did not record whether the saved answer was nonblank.
    for codex, candidates in legacy_answers.items():
        if candidates:
            table = "codex_answer_chunk" if codex else "answer_chunk"
            params = ",".join("?" for _ in candidates)
            readable = set()
            for turn_id, body in db.execute(f"SELECT turn_id,body FROM {table} WHERE turn_id IN ({params})",
                                           tuple(candidates)):
                if turn_id not in readable and body.strip():
                    readable.add(turn_id)
            for turn_id, summary in candidates.items():
                summary["final"] = turn_id in readable
    return summaries


def _full_page(service, db, page, *, active):
    if not page:
        return []
    operation_field = "held_operation" if active else "current_operation_id"
    refs = [(task, task[operation_field]) for _, task in page]
    records = PageRecords(db, refs)
    access = ReadAccess(records)
    tasks = []
    for task, op_id in refs:
        task_id, provider = task["task_id"], task["provider"]
        codex = provider == "codex"
        if codex and task_id in records.repairs:
            service.schedule_steering_repair(task_id)
        op = records.operations[codex, op_id]
        head = operation_head(service, db, task, op, include_projection=False, read_access=access, page=records)
        if active:
            head["attention"] = _attention(db, task, op, head, page=records)
        tasks.append({"workspace": task["workspace"], "created_at": task["created_at"], **head})
    return tasks


def tasks_page(service, provider=None, cursor=None, limit=20, *, scope="all", state_filter="all", view="full", audit=None):
    if (projection := getattr(service, "modeb_projection", None)) is not None:
        caller = service.caller_for(audit) if scope == "mine" else None
        page = projection.page_tasks(provider, cursor, limit, scope=scope, state_filter=state_filter, view=view,
                                     owner_key=caller.key if caller is not None else None)
        if caller is not None:
            page["scope_basis"] = caller.granularity
        return page
    rows = []
    active = state_filter == "active"
    summary = view == "summary"
    columns = ",".join(_SUMMARY_TASK_COLUMNS) if summary else "*"
    with service.state.read() as db:
        where, params, scope_details, owner_key = (_task_scope(db, audit, task_key="c.task_id" if active else "task_id")
                                                   if scope == "mine" else ([], [], {}, None))
        if active:
            rows.extend(_active_task_rows(db, provider, cursor, owner_key, where, params, limit, summary=summary))
        before, secondary = _task_cursor(cursor, provider, owner_key) if cursor is not None and not active else (None, 0)
        if not active and provider != "codex":
            legacy_where, legacy_params = where.copy(), params.copy()
            if provider is not None:
                legacy_where.append("provider=?")
                legacy_params.append(provider)
            if before is not None:
                legacy_where.append("seq<=?" if secondary else "seq<?")
                legacy_params.append(before)
            filt = _task_where(legacy_where)
            rows.extend(((row["seq"], 0), row) for row in db.execute(
                f"SELECT {columns} FROM task{filt} ORDER BY seq DESC LIMIT ?", (*legacy_params, limit+1),
            ))
        if not active and provider in {None, "codex"}:
            mixed = provider is None
            if before is not None:
                where.append("(legacy_seq,seq)<(?,?)" if mixed else "seq<?")
                params.extend((before, secondary) if mixed else (before,))
            filt = _task_where(where)
            order = "legacy_seq DESC,seq DESC" if mixed else "seq DESC"
            codex_columns = f"{columns},legacy_seq" if summary else columns
            rows.extend(((row["legacy_seq"], row["seq"]) if mixed else (row["seq"], 0), row)
                        for row in db.execute(f"SELECT {codex_columns} FROM codex_task{filt} ORDER BY {order} LIMIT ?",
                                              (*params, limit+1)))
        rows.sort(key=lambda item: item[0], reverse=True)
        page = rows[:limit]
        if summary:
            tasks = _summary_page(service, db, page, active=active)
        else:
            tasks = _full_page(service, db, page, active=active)
    next_cursor = None
    if len(rows) > limit:
        key = rows[limit - 1][0]
        if active:
            next_cursor = encode_cursor(["active", owner_key, provider, *key])
        else:
            seq, secondary = key
            parts = [provider, seq, secondary] if secondary else [provider, seq]
            next_cursor = encode_cursor([owner_key, *parts] if owner_key is not None else parts)
    return {"tasks": tasks, "next_cursor": next_cursor, **scope_details}


def _select_operation(db, task, op_id=None, turn_id=None):
    provider = task["provider"]
    if turn_id is not None:
        table = "codex_task_turn" if provider == "codex" else "turn"
        row = db.execute(f"SELECT operation_id FROM {table} WHERE task_id=? AND turn_id=?",
                         (task["task_id"], turn_id)).fetchone()
        if row is None or op_id is not None and row["operation_id"] != op_id:
            raise ToolError("binding_mismatch", "Turn does not belong to the specified task and operation",
                            task_id=task["task_id"], operation_id=op_id, turn_id=turn_id)
        op_id = row["operation_id"]
    op = operation_row(db, op_id or task["current_operation_id"], provider)
    if op is None or op["task_id"] != task["task_id"]:
        raise ToolError("binding_mismatch", "Operation does not belong to the specified task",
                        task_id=task["task_id"], operation_id=op_id)
    return op


class WaitHeads:
    """Keep unchanged heads within one wait call, including across poll snapshots."""

    def __init__(self):
        self._heads = {}

    @staticmethod
    def _key(service, db, task, op, availability):
        provider, task_id, operation = task["provider"], task["task_id"], op["operation_id"]
        turn = turn_row(db, operation, provider)
        prompt = prompt_action(db, operation, provider)
        cancel = by_scope(db, f"cancel:{operation}", provider)
        close = operation_close(db, json.loads(task["head_json"]), operation) if provider == "dsh" else None
        local_close = db.execute("SELECT native_state FROM v026_task_close WHERE provider=? AND task_id=?",
                                 (provider, task_id)).fetchone()
        business = db.execute("""
            SELECT state,reason,json_extract(evidence_json,'$.source_ref') FROM v026_business_outcome
            WHERE (provider,task_id,operation_id)=(?,?,?)
        """, (provider, task_id, operation)).fetchone()
        callbacks = ()
        steers = ()
        if turn is not None and provider != "dsh":
            table = "codex_interaction" if provider == "codex" else "interaction"
            if turn["terminal_kind"] is None:
                callbacks = tuple(db.execute(
                    f"SELECT request_id,generation FROM {table} WHERE turn_id=? AND state='pending' ORDER BY rowid",
                    (turn["turn_id"],),
                ))
            if provider == "codex" and has_steer_storage(db):
                steers = tuple(db.execute(
                    "SELECT steer_id,state,updated_at FROM v025_steer WHERE turn_id=? ORDER BY created_at,steer_id",
                    (turn["turn_id"],),
                ))
        ctrl = service.controller(task_id)
        live = None
        if ctrl is not None and ctrl.epoch == task["owner_epoch"]:
            if provider == "codex":
                driver = ctrl.driver
                native_ready = ctrl.observed_read_only, bool(driver is not None and callbacks and driver.receive_pending())
            else:
                native_ready = ctrl._caught_up(consumed_seq=task["consumed_seq"], include_unframed=True)
            live = (id(ctrl), ctrl.connection, ctrl.session_key, ctrl.eof, ctrl.stopping,
                    native_ready, ctrl.live_projection())
        return (task, op, turn, prompt, cancel, close, local_close, business, callbacks, steers,
                availability, live, service.known_write(prompt))

    def head(self, service, db, task, op, access, *, final=False):
        availability = _availability(service, db, task, op["operation_id"], access)
        key = (task["task_id"], op["operation_id"])
        previous, head = self._heads.get(key, (None, None))
        if final:
            signature = None
        else:
            signature = self._key(service, db, task, op, availability)
        if final or signature != previous:
            schedule_steering_repair(service, db, task)
            head = operation_head(service, db, task, op, availability=availability)
            self._heads[key] = signature, head
        return head.copy()


def mixed_snapshot(service, refs, bound, observations, deadline, *, wait_heads=None, final=False):
    buckets = {name: [] for name in ("completed", "in_flight", "needs_interaction", "unknown")}
    seen = {}
    with service.state.read() as db:
        access = ReadAccess()
        expired = False
        for index, ref in enumerate(refs):
            expired = expired or service.clock() >= deadline
            if expired:
                key, last = observations.get(index, (None, {}))
                item = {**ref, "reason": "deadline_before_read"}
                if key is not None:
                    item.update({name: last[name] for name in ("provider", "task_id", "operation_id", "turn_id")},
                                last_observed_state=last["state"])
                group = "unknown"
            else:
                key, group, item = _observe_ref(service, db, refs, index, bound, seen, access, wait_heads, final=final)
                observations[index] = key, item
            if key is None or key not in seen:
                buckets[group].append(item)
            if key is not None:
                seen[key] = group, item
    return buckets


def _observe_ref(service, db, refs, index, bound, seen, access, wait_heads, *, final):
    ref = refs[index]
    try:
        task = task_row(db, ref["task_id"])
        op = _select_operation(db, task, bound.get(index, ref.get("operation_id")), ref.get("turn_id"))
        op_id = op["operation_id"]
        bound[index] = op_id
        key = (ref["task_id"], op_id)
        if key in seen:
            return (key, *seen[key])
        if wait_heads is None:
            schedule_steering_repair(service, db, task)
            head = operation_head(service, db, task, op, read_access=access)
        else:
            head = wait_heads.head(service, db, task, op, access, final=final)
    except ToolError as exc:
        if exc.code == "binding_mismatch" and len(refs) == 1:
            raise
        return None, "unknown", {**ref, "reason": exc.code}
    _recover_codex_original(service, db, head)
    _recover_inactive_owner(service, db, task, op, head)
    ready = ready_requests(head)
    head.update(wait_guidance(head, ready))
    if head["prompt_terminal"]:
        return key, "completed", head
    if head.get("observation_end_basis"):
        return key, "unknown", {**head, "reason": "observation_ended_without_prompt_terminal",
                                "observation_ended": True}
    if head.get("recovery"):
        return key, "unknown", {**head, "reason": "recovery_in_progress"}
    if "native_access" in head and not head["attached"]:
        return key, "unknown", {**head, "reason": head["native_access"]["reason"]}
    if head["state"] == "unknown":
        return key, "unknown", {**head, "reason": head.get("limitation", "observation_unavailable")}
    if ready:
        return key, "needs_interaction", head
    return key, "in_flight", head


def _page(text, offset, sha, total, want_sha):
    if want_sha is not None and want_sha != sha:
        raise ToolError("snapshot_changed", "The selected snapshot has changed", snapshot_sha256=sha)
    if offset > total:
        raise ToolError("invalid_params", "Offset exceeds the selected text", field="offset", total_characters=total)
    end = offset + len(text)
    return {"text": text, "offset": offset, "next_offset": end, "eof": end == total,
            "total_characters": total, "snapshot_sha256": sha}


def _json_page(value, offset, limit, want_sha):
    whole = dumps(value, sort_keys=True)
    return _page(whole[offset:offset+limit], offset, digest(whole), len(whole), want_sha)


def _answer(db, turn, offset, limit, provider):
    if turn is None or offset >= turn["answer_characters"]:
        return ""
    end = offset + limit
    table = "codex_answer_chunk" if provider == "codex" else "answer_chunk"
    rows = db.execute(f"""
        SELECT from_char,body FROM {table} AS a
        WHERE turn_id=:turn AND from_char>=coalesce((
            SELECT max(from_char) FROM {table} WHERE turn_id=:turn AND from_char<=:start
        ),0) AND from_char<:end ORDER BY from_char
    """, {"turn": turn["turn_id"], "start": offset, "end": end})
    return "".join(row["body"][max(0, offset-row["from_char"]):end-row["from_char"]] for row in rows)


def _codex_startup_failed(db, row, event):
    outcome = json.loads(row["operation_outcome"] or "{}")
    diagnostic = outcome.get("diagnostic") or {}
    if diagnostic.get("method") != "initialize" or diagnostic.get("code") != event.get("code"):
        return False
    published = diagnostic.get("native_record_ref")
    if not isinstance(published, dict):
        return False
    if original := event.get("native_record_ref"):
        return original == published
    if published == evidence_ref(row):
        return True
    # A launch error can precede any original frame. Its settled observation
    # must then come from the same operation, connection and owner epoch.
    receipt = db.execute("""
        SELECT * FROM codex_evidence
        WHERE event_id=? AND event_id>? AND kind='observation_ended'
          AND (task_id,operation_id,connection_id,owner_epoch)=(?,?,?,?)
    """, (published.get("event_id"), row["event_id"], row["task_id"], row["operation_id"],
          row["connection_id"], row["owner_epoch"])).fetchone()
    return receipt is not None and evidence_ref(receipt) == published and decode_payload(db, receipt) is not None


def _codex_resource_facts(db, task_id, head):
    connections = {}
    for row in db.execute("""
        SELECT e.*,o.outcome_json AS operation_outcome FROM codex_evidence e
        LEFT JOIN codex_operation o ON (o.task_id,o.operation_id)=(e.task_id,e.operation_id)
        WHERE e.task_id=? AND e.kind IN ('initialized','diagnostic') ORDER BY e.event_id
    """, (task_id,)):
        if (payload := decode_payload(db, row)) is None:
            continue
        event = json.loads(payload)
        if event.get("method") == "initialize" and (program := event.get("program")):
            if row["kind"] == "initialized":
                state = "initialized"
            else:
                state = "startup_failed" if _codex_startup_failed(db, row, event) else "startup_unconfirmed"
            connections.setdefault(row["connection_id"], {
                "connection_id": row["connection_id"], "owner_epoch": row["owner_epoch"], "program": program,
                "state": state,
            })
    facts = {"connection_programs": list(connections.values())}
    if children := head.get("codex_child_processes"):
        facts["chancery_mcp_processes"] = [child for child in children if child["role"] == "chancery_mcp"]
    if "thread_creation_program" in head or "thread_id" not in head:
        return facts
    # Older writers kept the most recent source in the head. The bound
    # creation reply is still retained and can recover the original fact.
    for row in db.execute("""
        SELECT e.*, t.binding_event_id FROM codex_callee_thread t
        JOIN codex_evidence e ON e.task_id=t.task_id AND e.kind='thread_bound'
        WHERE t.task_id=? ORDER BY e.event_id
    """, (task_id,)):
        if (payload := decode_payload(db, row)) is None:
            continue
        event = json.loads(payload)
        if not event.get("new_thread") or (event.get("native_record_ref") or {}).get("event_id") != row["binding_event_id"]:
            continue
        facts["native_thread_source"] = event.get("source")
        if standalone := event.get("codex_app_server"):
            facts["thread_creation_program"] = {"mode": "standalone", **standalone}
        else:
            binding = db.execute("""
                SELECT native_binding_json FROM codex_task_turn
                WHERE task_id=? AND connection_id=? ORDER BY session_prompt_seq LIMIT 1
            """, (task_id, row["connection_id"])).fetchone()
            route = (json.loads(binding[0]).get("agent_route") or {}) if binding else {}
            facts["thread_creation_program"] = {
                "mode": "cli", "path": route.get("path"), "version": event.get("version"),
            }
        break
    return facts


def _turn_configuration_head(db, task, turn, head):
    binding = json.loads(turn["native_binding_json"])
    if "configuration_head" in binding:
        return binding["configuration_head"]
    if snapshot := legacy_configuration_head(db, task, turn, head, binding):
        return snapshot

    # When the task head cannot be attributed, keep the original identity.
    if task["provider"] == "codex":
        configuration = {"thread_id": turn["thread_id"]} if turn["thread_id"] is not None else {}
    else:
        attachment = turn_attachment(db, turn)
        configuration = {}
        if attachment is not None:
            configuration["session_id"] = attachment["native_session_id"]
            if method := json.loads(attachment["facts_json"]).get("session_start_method"):
                configuration["session_start_method"] = method
    return {"configuration": configuration}


def _details(service, db, task, op, turn, section, selected, audit, *, recovery=None):
    task_id = task["task_id"]
    provider = task["provider"]
    head = json.loads(task["head_json"])
    if section == "usage":
        from chancery.usage.report import task_usage

        return task_usage(db, service.state.store, task, turn["turn_id"] if selected else None)
    if section == "configuration":
        startup = json.loads(task["startup_json"])
        if turn is not None:
            configuration_head = _turn_configuration_head(db, task, turn, head)
        else:
            configuration_head = head if op["operation_id"] == task["current_operation_id"] else {}
        result = {"requested": startup, **configuration_head.get("configuration", {})}
        if provider == "codex":
            result.update(public_task_permissions(startup, configuration_head, json.loads(op["outcome_json"])))
        if turn is not None:
            ref = OperationRef(provider, task_id, op["operation_id"])
            configuration = observations.configuration(db, ref, turn["turn_id"])
            first = op["kind"] == "dispatch"
            values = model_settings(configuration, startup, json.loads(turn["outcome_json"]), first=first)
            requested = {key: value for key, value in startup.items()
                         if first or key not in ("model", "reasoning_effort")}
            for key, value in values["requested"].items():
                source = configuration["requested"].get(key, {}).get("source")
                if value != "unknown" and (key in requested or source != "native_default"):
                    requested[key] = value
            result.update({"requested": requested, "thread_settings": values["thread_settings"],
                           "effective": values["effective"], "turn_configuration": configuration})
            # Keep saved compatibility values when the three columns have no legacy evidence.
            settings = configuration["thread_settings"]
            missing_legacy_evidence = all(
                field.get("reason") == "missing_legacy_evidence" for field in settings.values()
            )
            for key, value in values["thread_settings"].items():
                field = f"effective_{key}"
                if not missing_legacy_evidence or result.get(field) is None:
                    result[field] = value
            if provider == "codex" and not missing_legacy_evidence:
                if native := result.get("native"):
                    result["native"] = {**native, "model": result["effective_model"],
                                        "reasoningEffort": result["effective_reasoning_effort"]}
                if "permissions" in result:
                    result["permissions"] = {**result["permissions"], "effective": {
                        key: settings.get(f"permissions.{key}", {}).get("value") or "unknown"
                        for key in ("sandbox", "approval_policy")
                    }}
            elif provider != "codex":
                result["requested_model"] = requested.get("model")
                result["requested_reasoning_effort"] = requested.get("reasoning_effort")
        elif op["kind"] == "followup":
            selected = db.execute("""
                SELECT selection_json FROM v026_operation WHERE provider=? AND task_id=? AND operation_id=?
            """, (provider, task_id, op["operation_id"])).fetchone()
            resolved = json.loads(selected[0])["settings"]["resolved"] if selected and selected[0] else {}
            keys = ("model", "reasoning_effort")
            result = {"requested": {key: resolved[key] for key in keys if key in resolved},
                      **{f"effective_{key}": "unknown" for key in keys}}
        return result
    if section == "transcript":
        from chancery.state.transcript import transcript

        return transcript(db, service.state.store, task, turn)
    if section in {"resource", "stderr"}:
        ctrl = service.controller(task_id)
        current = _attachment(db, task) if section == "resource" or provider == "codex" and ctrl is not None else None
        if provider == "codex" and ctrl is not None and (
                current is None or (current["connection_id"], current["owner_epoch"]) != (ctrl.connection, ctrl.epoch)):
            ctrl = None
        transport = ctrl.transport if ctrl is not None else None
        if section == "stderr":
            if transport is None:
                tail = head.get("stderr") or {"tail": "", "observation": "unknown"}
            elif provider in ("codex", "agy"):
                tail = transport.stderr_snapshot(include_tail=False) | {"observation": "live"}
            else:
                tail = transport.stderr_snapshot()
            if provider == "agy":
                tail = {**tail, "tail": ""}
            return {key: value for key, value in tail.items() if key != "bytes_retained"}
        fields = {key: value for key, value in head.items() if key != "configuration"}
        fields.pop("recovery_owner_epoch", None)
        fields.pop("owner_claim_id", None)
        fields.pop("writer_process_identity", None)
        if provider == "agy" and fields.get("stderr"):
            fields["stderr"] = {key: value for key, value in fields["stderr"].items() if key != "tail"}
        if retirement := observations.retirement(db, provider, task_id):
            fields["retirement"] = retirement
        attached = bool(ctrl and ctrl.session_key)
        if provider == "codex":
            fields.pop("stderr", None)
            if tree_ref := fields.pop("codex_child_processes_ref", None):
                try:
                    children = child_processes(service.state.store, tree_ref)
                except (KeyError, OSError, StateError, TypeError, ValueError) as exc:
                    service.retirements.report(exc, task_id)
                else:
                    fields["codex_child_processes"] = children
                    head = {**head, "codex_child_processes": children}
            fields.update(_codex_resource_facts(db, task_id, head))
            if transport is not None:
                fields.update(transport.resource_snapshot())
            attached = attached and transport is not None and not (ctrl.eof or ctrl.stopping or fields["process_exited"])
        return fields | {"attached": attached, "native_session_id": current["native_session_id"] if current else None,
                         "attachment": _read_attachment(current)}
    if section == "projection":
        frontiers = projection(service, db, task, _attachment(db, task), details=True)
        if head.get("slow_native"):
            frontiers["slow_native"] = head["slow_native"] | frontiers.get("slow_native", {})
        oldest = frontiers["oldest_pending_received_at"]
        age = (datetime.now(UTC) - datetime.fromisoformat(oldest)).total_seconds() if oldest else None
        return {**frontiers, "oldest_pending_age_seconds": max(age, 0) if age is not None else None,
                "recovery": head.get("recovery")}
    if section == "observation" and provider == "codex":
        return _codex_observation(service, db, task, op)
    if section == "observation":
        status = operation_head(service, db, task, op)
        latest = db.execute(
            "SELECT e.seq,e.connection_id,e.time_utc,e.disposition,m.file_rel,m.byte_offset,m.byte_length,m.sha256 "
            "FROM native_event e JOIN native_member m ON m.task_id=e.task_id AND m.first_seq=e.member_first_seq "
            "WHERE e.task_id=? AND e.turn_id=? ORDER BY e.seq DESC LIMIT 1", (task_id, status["turn_id"])
        ).fetchone()
        interactions = []
        for row in db.execute(
            "SELECT request_id,operation_id,turn_id,method,native_rpc_json,state,generation "
            "FROM interaction WHERE turn_id=? ORDER BY rowid", (status["turn_id"],)
        ):
            item = dict(row)
            item["native_request_id"] = json.loads(item.pop("native_rpc_json"))
            interactions.append(item)
        return {"attached": status["attached"], "projection": status["projection"],
                "observation_end_basis": status.get("observation_end_basis"),
                **({"diagnostic_summary": status["diagnostic_summary"]} if "diagnostic_summary" in status else {}),
                "native_session": _read_attachment(attachments(db, task_id)),
                "latest_indexed_event": dict(latest) if latest is not None else None,
                "interactions": interactions}
    if section == "actions":
        table = "codex_action" if provider == "codex" else "action"
        rows = db.execute(f"""
            SELECT a.* FROM {table} a WHERE a.task_id=? ORDER BY a.rowid
        """, (task_id,))
        result = {"actions": [
            {**{k: row[k] for k in ("action_id","operation_id","turn_id","request_id","kind")},
             **observed_delivery(service, row, recovering=recovery is not None
                                 and row["operation_id"] == task["current_operation_id"]),
             "target": json.loads(row["target_json"]),
             "evidence": json.loads(row["receipt_json"] or "{}")}
            for row in rows
        ], "audit_errors": audit.errors(op["operation_id"])}
        if provider == "codex" and has_steer_storage(db):
            from . import codex_steering

            result["steers"] = codex_steering.public_actions(db, task_id)
            result["earlier_final_answers"] = codex_steering.earlier_answers(db, task_id)
        return result
    if section == "turns":
        if provider == "codex":
            return _codex_turns(db, task_id, turn["turn_id"] if selected else None)
        query = ("SELECT r.*,s.native_session_id,o.outcome_json AS operation_outcome FROM turn r "
                 "JOIN native_session s USING(session_key) JOIN operation o USING(operation_id) WHERE r.task_id=?"
                 + (" AND r.turn_id=?" if selected else "") + " ORDER BY r.rowid")
        params = (task_id, turn["turn_id"]) if selected else (task_id,)
        return {"turns": [
            {**{k: row[k] for k in ("task_id","operation_id","turn_id","native_session_id","session_prompt_seq",
                                    "connection_id","terminal_kind","terminal_at","terminal_seq")},
             "prompt_rpc_id": json.loads(row["prompt_rpc_json"]), "native_binding": _native_binding(row),
             **_turn_outcome(db, provider, row), **_turn_failure(db, provider, row)}
            for row in db.execute(query, params)
        ]}
    diagnostics = []
    table = "codex_operation" if provider == "codex" else "operation"
    for operation in db.execute(f"SELECT * FROM {table} WHERE task_id=? ORDER BY rowid", (task_id,)):
        turn = turn_row(db, operation["operation_id"], provider)
        action = prompt_action(db, operation["operation_id"], provider)
        outcome = json.loads(operation["outcome_json"])
        if diagnostic := operation_diagnostic(db, provider, operation["operation_id"], turn, outcome):
            outcome["diagnostic"] = diagnostic
        turn_outcome = json.loads(turn["outcome_json"]) if turn is not None else {}
        if summary := outcome_diagnostic_summary(outcome.get("diagnostic"), outcome, turn_outcome):
            outcome["diagnostic_summary"] = summary
        recovering = recovery is not None and operation["operation_id"] == task["current_operation_id"]
        prompt = observed_delivery(service, action, recovering=recovering)
        accepted = acceptance(operation["kind"], prompt["phase"], send_unknown=outcome.get("native_prompt_send_unknown"))
        if provider == "codex" or recovering:
            outcome["native_prompt_send_unknown"] = accepted == "native_prompt_send_unknown"
        if recovering and (turn is None or turn["terminal_kind"] is None) and outcome["state"] in LIVE_STATES:
            outcome.update(state="unknown", last_recorded_state=outcome["state"])
        diagnostics.append({
            **identity(task, operation, turn), **outcome, "acceptance": accepted,
            "delivery": prompt, "audit_errors": audit.errors(operation["operation_id"]),
        })
    return {"diagnostics": diagnostics}


def _read_attachment(row):
    if row is None:
        return None
    return {**{k: row[k] for k in ("connection_id","owner_epoch","native_session_id","session_key","home_ref",
                                   "log_root_ref","opened_at")},
            "facts": json.loads(row["facts_json"])}


def _turn_outcome(db, provider, turn):
    outcome = json.loads(turn["outcome_json"])
    projected = saved_answer_projection(db, provider, turn, outcome)
    answer = answer_facts(db, provider, turn, outcome, projected=projected)
    if projected is not None:
        outcome, _ = projected
    outcome.update(answer)
    if business := business_outcome(db, provider, turn["task_id"], turn["operation_id"], answer,
                                    terminal=turn["terminal_kind"] is not None):
        outcome["business_outcome"] = business
    outcome.pop("readable_reply", None)
    outcome.pop("last_readable_answer_seq", None)
    return {"prompt_terminal": turn["terminal_kind"] is not None, **outcome}


def _diagnostic_reference(diagnostic):
    summaries = diagnostic_summary(diagnostic)
    if summaries:
        summary = summaries[0]
        facts = {"code": summary["code"], "native_record_ref": diagnostic.get("native_record_ref")}
        if write := diagnostic_write_facts(diagnostic):
            facts.update(write)
            if "method" in summary:
                facts["method"] = summary["method"]
        return {"diagnostic": facts}
    return {}


def _turn_failure(db, provider, row):
    if row["terminal_kind"] is not None:
        outcome = json.loads(row["operation_outcome"])
        diagnostic = operation_diagnostic(db, provider, row["operation_id"], row, outcome, failure_only=True)
        return _diagnostic_reference(diagnostic)
    return {}


def _codex_turns(db, task_id, turn_id):
    query = ("SELECT t.*,o.outcome_json AS operation_outcome FROM codex_task_turn t "
             "JOIN codex_operation o USING(operation_id) WHERE t.task_id=?")
    params = (task_id,)
    if turn_id is not None:
        query += " AND turn_id=?"
        params += (turn_id,)
    turns = []
    for row in db.execute(query + " ORDER BY session_prompt_seq", params):
        outcome = _turn_outcome(db, "codex", row)
        operation = json.loads(row["operation_outcome"])
        diagnostic = operation_diagnostic(db, "codex", row["operation_id"], row, operation)
        if summary := outcome_diagnostic_summary(diagnostic, operation, outcome):
            outcome["diagnostic_summary"] = summary
        turns.append({
            **{key: row[key] for key in ("task_id", "operation_id", "turn_id", "thread_id", "native_turn_id",
                                         "client_user_message_id", "connection_id", "session_prompt_seq",
                                         "terminal_kind", "terminal_at", "terminal_seq")},
            "native_session_id": row["thread_id"], "prompt_rpc_id": json.loads(row["prompt_rpc_json"] or "null"),
            "native_binding": _native_binding(row),
            **outcome,
            **_turn_failure(db, "codex", row),
        })
    return {"turns": turns}


def _codex_observation(service, db, task, op):
    from .codex_evidence import current_codex_record_bindings

    head = operation_head(service, db, task, op)
    evidence = db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND operation_id=?
          AND kind<>'native_record_unbound'
        ORDER BY event_id DESC
    """, (task["task_id"], op["operation_id"]))
    event = None
    current = None
    for latest in evidence:
        if latest["kind"] == "native_record_bound":
            if current is None:
                current = {link["event_id"] for link in current_codex_record_bindings(db, task["task_id"], head["turn_id"])}
            if latest["event_id"] not in current:
                continue
        payload = decode_payload(db, latest)
        if payload is None:
            break
        try:
            raw = json.loads(payload)
        except ValueError:
            break
        if isinstance(raw, dict):
            if latest["kind"] == "native_record" and "pending_frame_sha256" in raw:
                continue
            event = {**{key: latest[key] for key in ("connection_id", "recorded_at", "category", "kind")},
                     "native_record_ref": evidence_ref(latest)}
        break
    interactions = [
        {**dict(row), "native_request_id": json.loads(row["native_rpc_json"])}
        for row in db.execute("SELECT request_id,operation_id,turn_id,method,native_rpc_json,state,generation "
                              "FROM codex_interaction WHERE turn_id=? ORDER BY rowid", (head["turn_id"],))
    ]
    return {"attached": head["attached"], "projection": head["projection"],
            "observation_end_basis": head.get("observation_end_basis"), "diagnostic": head.get("diagnostic"),
            **({"diagnostic_summary": head["diagnostic_summary"]} if "diagnostic_summary" in head else {}),
            "native_session": _read_attachment(_attachment(db, task)), "latest_indexed_event": event,
            "interactions": [{key: value for key, value in item.items() if key != "native_rpc_json"}
                             for item in interactions]}


def _permission_result(service, audit, task_id, request_id, offset, limit, snapshot_sha256):
    with service.state.read() as db:
        task = task_row(db, task_id)
        if task["provider"] == "codex":
            row = db.execute("SELECT * FROM codex_interaction WHERE task_id=? AND request_id=?",
                             (task_id, request_id)).fetchone()
            if row is None or row["operation_id"] != task["current_operation_id"]:
                raise ToolError("binding_mismatch", "The request does not belong to the current Codex turn",
                                task_id=task_id, request_id=request_id)
            fields = {key: row[key] for key in ("task_id", "operation_id", "turn_id", "request_id")}
            audit.bind(provider="codex", **fields)
            request = json.loads(row["review_json"])
            raw = dumps(request)
            sha = digest(raw)
            operation = operation_row(db, row["operation_id"], "codex")
            head = operation_head(service, db, task, operation, include_projection=False)
            body = {
                **fields, "provider": "codex", "source": "permission_operation_details",
                "acceptance": head["acceptance"], "write_status": head["write_status"],
                "write_status_scope": head["write_status_scope"],
                "native_prompt_send_unknown": head["native_prompt_send_unknown"],
            }
            details_status = row["state"]
            if recovery := head.get("recovery"):
                body["recovery"] = recovery
                if details_status == "pending":
                    details_status = "unobservable"
            if offset is None:
                return {**body, "details_status": details_status, "readable_detail": True,
                        "snapshot_ref": {"sha256": sha, "native_record_ref": request["native_record_ref"]}}
            return {**body, **_page(raw[offset:offset+limit], offset, sha, len(raw), snapshot_sha256)}
        task, request, facts, fields = permission_replies.lookup_request(db, task_id, request_id)
        audit.bind(provider=task["provider"], **fields)
        if facts["kind"] != "permission" or task["current_operation_id"] != request["operation_id"]:
            raise ToolError("binding_mismatch", "The request is not a native permission of the current turn", **fields)
        body = {**fields, "provider": task["provider"], "source": "permission_operation_details"}
        if limitation := service.history_limitation(db, task):
            body["native_access"] = {"state": "unavailable", "reason": limitation}
        elif recovery := service.recovery_status(task):
            body["recovery"] = recovery
        review = public_review(None, facts, request["generation"])
        want_sha = snapshot_sha256 or (review or {}).get("source_snapshot_sha256")
        snapshot = db.execute("SELECT * FROM permission_snapshot WHERE request_id=? AND sha256=?",
                              (request_id, want_sha)).fetchone()
        latest = latest_frontier(db, request, facts)
    if offset is None:
        return {**body, "details_status": (review or {}).get("status", "review_required"),
                "readable_detail": snapshot is not None,
                "snapshot_ref": reference(service.state.store, snapshot) if snapshot is not None else None}
    if snapshot is None:
        raise ToolError("snapshot_changed" if snapshot_sha256 is not None else "source_unavailable",
                        "The requested fixed permission original is unavailable", **fields)
    with audit.measure("artifact_read"):
        try:
            text, doc = read_snapshot(service.state.store, snapshot, task_id)
        except SOURCE_ERRORS as exc:
            raise ToolError("source_unavailable", "The fixed permission original failed verification", **fields) from exc
    return {**body, "binding": doc["binding"], "source_snapshot_sha256": snapshot["sha256"],
            "snapshot_native_frontier": snapshot["through_seq"], "latest_native_frontier": latest,
            "updates_after_snapshot": latest > snapshot["through_seq"],
            **_page(text[offset:offset+limit], offset, snapshot["sha256"], len(text), snapshot_sha256)}


def result(service, audit, task_id, section="answer", turn_id=None, request_id=None, offset=None, limit=12000,
           snapshot_sha256=None, *, transcript_view="summary", source_ref=None):
    if (projection := getattr(service, "modeb_projection", None)) is not None:
        return projection.result(task_id, section, turn_id, request_id, offset, limit, snapshot_sha256,
                                 transcript_view=transcript_view, source_ref=source_ref, audit=audit)
    if transcript_view != "summary" or source_ref is not None:
        raise ToolError("invalid_params", "Native transcript selection requires a Mode B root")
    if request_id is not None:
        return _permission_result(service, audit, task_id, request_id, offset, limit, snapshot_sha256)
    offset = 0 if offset is None else offset
    with service.state.read() as db:
        task = task_row(db, task_id)
        schedule_steering_repair(service, db, task)
        op = _select_operation(db, task, turn_id=turn_id)
        turn = turn_row(db, op["operation_id"], task["provider"])
        identity_fields = identity(task, op, turn)
        audit.bind(**identity_fields)
        codex = task["provider"] == "codex"
        head = operation_head(service, db, task, op, include_projection=False)
        if section == "answer":
            if offset and turn_id is None:
                raise ToolError("invalid_params", "Answer continuation requires its turn_id", field="turn_id")
            projected = saved_answer_projection(db, task["provider"], turn,
                                                json.loads(turn["outcome_json"]) if turn is not None else {})
            if projected is not None:
                _, replacement = projected
                sha, total = digest(replacement), len(replacement)
                text = replacement[offset:offset+limit]
            else:
                sha, total = (turn["answer_sha256"], turn["answer_characters"]) if turn is not None else (EMPTY_SHA, 0)
                text = _answer(db, turn, offset, limit, task["provider"]) if snapshot_sha256 in {None, sha} else ""
            page = _page(text, offset, sha, total, snapshot_sha256)
        else:
            details = _details(service, db, task, op, turn, section, turn_id is not None, audit,
                               recovery=head.get("recovery"))
            page = _json_page(details, offset, limit, snapshot_sha256)
        _recover_codex_original(service, db, head, allow_attach=offset == 0)
        if offset == 0:
            _recover_inactive_owner(service, db, task, op, head)
        delivery_fields = {}
        if codex:
            delivery_fields = {key: head[key] for key in ("acceptance", "write_status", "write_status_scope", "native_prompt_send_unknown")}
            if warning := head.get("sidebar_warning"):
                delivery_fields["sidebar_warning"] = warning
        answer_metadata = {}
        if section in {"answer", "transcript", "usage", "turns"}:
            answer_metadata = {key: head[key] for key in ("answer_attribution", "business_outcome") if key in head}
        return {**identity_fields, "source": section, "state": head["state"], "final": head["final"],
                **delivery_fields, **answer_metadata,
                **{key: head[key] for key in ("recovery", "native_access", "task_closed", "native_close") if key in head},
                **({"terminal_basis": head["terminal_basis"]} if "terminal_basis" in head else {}),
                **(_diagnostic_reference(head.get("diagnostic"))
                   if head["state"] == "failed" or head.get("observation_end_basis") or head["prompt_terminal"] else {}),
                **page}


def artifact(service, audit, task_id, relative_path, offset=0, limit=12000, snapshot_sha256=None):
    if (projection := getattr(service, "modeb_projection", None)) is not None:
        head = projection.status(task_id, audit=audit)
        page = read_artifact(head["workspace"], relative_path, offset, limit, head["provider"],
                             snapshot_sha256=snapshot_sha256)
        return {**{key: head[key] for key in ("provider", "task_id", "operation_id", "turn_id")}, **page}
    with service.state.read() as db:
        task = task_row(db, task_id)
        provider = task["provider"]
        op = operation_row(db, task["current_operation_id"], provider)
        fields = identity(task, op, turn_row(db, op["operation_id"], provider))
    audit.bind(**fields)
    with audit.measure("artifact_read"):
        page = read_artifact(task["workspace"], relative_path, offset, limit, task["provider"],
                             snapshot_sha256=snapshot_sha256)
    return {**fields, **page}
