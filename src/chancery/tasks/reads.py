"""Read task heads and selected evidence through short WAL snapshots."""

from datetime import UTC, datetime
import json

from chancery.api import caller_sessions
from chancery.codex_permissions import public_task_permissions
from chancery.common import ToolError, decode_cursor, digest, dumps, encode_cursor, fingerprint
from chancery.permissions import respond as permission_replies
from chancery.permissions.projection import SOURCE_ERRORS, latest_frontier, public_request, public_review, request_binding
from chancery.permissions.review import PENDING_REVIEW, awaiting_review
from chancery.permissions.source import read_snapshot, reference
from chancery.state.artifact import read_artifact
from chancery.state.codex_extension import evidence_ref, verified_payload
from .records import (
    EMPTY_SHA, LIVE_STATES, PENDING_CONTROL, PHASE_FOR_WRITE,
    acceptance, attachments, by_scope,
    delivery, has_steer_storage, operation_close, operation_row, pending_codex_answers, pending_interaction,
    prompt_action, task_row, turn_row,
    unconfirmed_codex_turns,
)


def identity(task, operation, turn):
    return {"task_id": task["task_id"], "provider": task["provider"],
            "operation_id": operation["operation_id"], "turn_id": turn["turn_id"] if turn is not None else None}


def observed_delivery(service, action):
    out = delivery(action)
    known = service.known_write(action)
    if known is not None and action["phase"] in {"intent", "attempting", "unknown"}:
        out.update(phase=PHASE_FOR_WRITE[known], write_status=known)
    elif known == "written" and out["write_status"] == "unknown":
        out["write_status"] = known
    return out


def _pending(db, turn, *, store, fresh, session):
    if turn is None:
        return []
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
    return any(item.get("permission_review", {}).get("reason") not in PENDING_REVIEW
               for item in head.get("pending_requests", ()))


def callback_diagnostic(head):
    return (head.get("diagnostic") or {}).get("code") in {
        "unsupported_native_callback", "native_callback_unbound", "native_command_decisions_unavailable",
    }


def _codex_pending(db, turn, connection):
    if turn is None or connection is None:
        return []
    return [
        {**{field: row[field] for field in ("request_id", "method", "generation")},
         **json.loads(row["review_json"])}
        for row in db.execute("SELECT * FROM codex_interaction WHERE turn_id=? AND connection_id=? "
                              "AND state='pending' ORDER BY rowid", (turn["turn_id"], connection))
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


def operation_head(service, db, task, operation, *, include_projection=True, prompt_delivery=None):
    provider = task["provider"]
    op = operation["operation_id"]
    current = op == task["current_operation_id"]
    turn = turn_row(db, op, provider)
    outcome = json.loads(operation["outcome_json"])
    turn_outcome = json.loads(turn["outcome_json"]) if turn is not None else {}
    task_facts = json.loads(task["head_json"])
    startup = json.loads(task["startup_json"])
    terminal = turn["terminal_kind"] if turn is not None else None
    if prompt_delivery is None:
        prompt_delivery = observed_delivery(service, prompt_action(db, op, provider))
    phase = prompt_delivery["phase"]
    cancel = by_scope(db, f"cancel:{op}", provider)
    close = operation_close(db, task_facts, op) if provider == "dsh" else None
    native_closed = bool(close is not None and task_facts.get("native_session_closed"))
    ctrl = service.controller(task["task_id"])
    observable = ctrl is not None and ctrl.epoch == task["owner_epoch"] and not (ctrl.eof or ctrl.stopping)
    attached = bool(observable and ctrl.session_key is not None and (
        current or turn is not None and turn["connection_id"] == ctrl.connection
    ) and not native_closed)

    state = outcome["state"]
    out = identity(task, operation, turn)
    if not (observable or terminal or outcome.get("observation_end_basis")) and state in LIVE_STATES:
        out.update(last_recorded_state=state, limitation="original_native_connection_unobservable")
        state = "unknown"
    if provider == "kimi":
        if outcome.get("observation_end_basis") and phase == "not_sent" or turn_outcome.get("stop_reason") == "cancelled":
            out["pending_requests"] = []
        elif observable:
            fresh = ctrl._caught_up(consumed_seq=task["consumed_seq"], include_unframed=True)
            pending = _pending(db, turn, store=service.state.store, fresh=fresh, session=ctrl.session)
            if pending or fresh:
                out["pending_requests"] = pending
            if not fresh:
                out["pending_requests_limitation"] = "native_projection_pending"
            if pending and state == "running":
                state = ("waiting_for_user" if any(p["kind"] == "question" for p in pending)
                         else "waiting_for_approval")
        elif terminal and not pending_interaction(db, turn):
            out["pending_requests"] = []
        else:
            out["pending_requests_limitation"] = "original_native_connection_unobservable"
    elif provider == "codex":
        if terminal or phase == "not_sent":
            out["pending_requests"] = []
        elif observable and current and ctrl.observed_read_only:
            out["pending_requests"] = []
            out["pending_requests_limitation"] = "original_native_connection_unobservable"
        elif attached and current and not outcome.get("observation_end_basis"):
            if task["consumed_seq"] != task["durable_seq"]:
                out["pending_requests_limitation"] = "native_projection_pending"
            else:
                pending = _codex_pending(db, turn, ctrl.connection)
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
        stop_reason=turn_outcome.get("stop_reason"), final=bool(turn_outcome.get("final")),
        acceptance=accepted, attached=attached,
        write_status=prompt_delivery["write_status"], native_start_evidence=turn_outcome.get("native_start_evidence"),
        native_prompt_send_unknown=accepted == "native_prompt_send_unknown",
        cancel_requested=cancel is not None, native_stop_confirmed=bool(cancel is not None and
            cancel["phase"] == "confirmed" and turn_outcome.get("stop_reason") in {"cancelled", "interrupted"}),
        session_close_requested=close is not None, native_session_closed=native_closed,
        answer_characters=turn["answer_characters"] if turn is not None else 0,
    )
    if current and include_projection:
        attached_record = _attachment(db, task) if not observable else None
        out["projection"] = projection(service, db, task, attached_record)
    for key in ("diagnostic", "observation_end_basis", "last_recorded_state", "limitation"):
        if outcome.get(key) is not None:
            out[key] = outcome[key]
    if turn_outcome.get("answer_attribution"):
        out["answer_attribution"] = turn_outcome["answer_attribution"]
    if current and task_facts.get("integrity_error"):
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
            codex_steering.public_status(item)
            for item in (codex_steering.rows(db, task["task_id"], turn["turn_id"]) if turn is not None else ())
        ]
    show_progress = provider == "codex" and include_projection and current and not terminal and state in LIVE_STATES
    if show_progress and turn_outcome.get("progress"):
        out["progress"] = dict(turn_outcome["progress"])
    if provider == "codex":
        status = dict(out)
        if "projection" in status:
            # Evidence frontiers can advance for an older turn without changing
            # the current operation or its progress.
            status["projection"] = {key: out["projection"][key] for key in (
                "observation", "connection_id", "owner_epoch",
            )}
        if status.get("pending_requests_limitation") == "native_projection_pending":
            status.pop("pending_requests_limitation")
            pending = status["pending_requests"] = _codex_pending(db, turn, ctrl.connection)
            status["state"] = _waiting_state(status["state"], pending)
        out["revision"] = fingerprint(status)
    else:
        out["revision"] = fingerprint([task["revision"] if current else None, out])
    if show_progress:
        _progress_clock(out, turn_outcome)
    return out


def _progress_clock(out, turn_outcome):
    now = datetime.now(UTC)
    if (started := turn_outcome.get("native_started_at")) is not None:
        out.setdefault("progress", {})["running_seconds"] = max(0, now.timestamp() - started)
    elif not turn_outcome.get("native_start_evidence") and (written := turn_outcome.get("prompt_written_at")):
        out.setdefault("progress", {})["waiting_start_seconds"] = max(
            0, (now - datetime.fromisoformat(written)).total_seconds(),
        )


def _recover_codex_original(service, db, head, *, allow_attach=True):
    if head["provider"] != "codex":
        return
    controller = service.controller(head["task_id"])
    if controller is not None and controller.wake_pending_answers():
        return
    if not allow_attach or head["attached"] or head["turn_id"] is None:
        return
    pending_answer = (head["prompt_terminal"] and not head["final"]
                      and pending_codex_answers(db, turn_id=head["turn_id"]))
    from . import codex_steering

    pending_steer = has_steer_storage(db) and codex_steering.pending_turns(db, head["task_id"], head["turn_id"])
    locally_owned = controller is not None
    unconfirmed = (not head["prompt_terminal"] and head.get("observation_end_basis") and any(
        turn["turn_id"] == head["turn_id"]
        for turn in unconfirmed_codex_turns(db, head["task_id"], written_only=locally_owned)))
    if pending_answer or unconfirmed or pending_steer:
        service.schedule_recovery(head["task_id"], codex_turn_id=head["turn_id"])


def read_status(service, task_id, audit=None):
    with service.state.read() as db:
        task = task_row(db, task_id)
        op = operation_row(db, task["current_operation_id"], task["provider"])
        out = operation_head(service, db, task, op)
        _recover_codex_original(service, db, out)
    if audit is not None:
        audit.bind(**out)
    if out["state"] == "unknown" and task["owner_id"] and not service.controller(task_id):
        service.schedule_recovery(task_id)
    return out


def receipt(service, db, task, operation, replayed, audit=None):
    if replayed:
        head = operation_head(service, db, task, operation, include_projection=False)
    else:
        head = {**identity(task, operation, None), "state": "starting", "native_prompt_send_unknown": False,
                "acceptance": acceptance(operation["kind"], "intent")}
    summary = {k: head[k] for k in ("task_id", "provider", "operation_id", "turn_id", "state", "acceptance")}
    out = {**summary, "request_key": operation["request_key"], "replayed": replayed, "operation": summary,
           "native_prompt_send_unknown": head["native_prompt_send_unknown"]}
    if head.get("diagnostic"):
        out["diagnostic"] = head["diagnostic"]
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


def _task_scope(db, audit):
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
    return [f"task_id IN (SELECT ref FROM v025_caller_session WHERE kind='task' AND {predicate})"], [owner_id], details, owner_key


def _task_where(conditions):
    return (" WHERE " + " AND ".join(conditions)) if conditions else ""


def tasks_page(service, provider=None, cursor=None, limit=20, *, scope="all", audit=None):
    rows = []
    with service.state.read() as db:
        where, params, scope_details, owner_key = _task_scope(db, audit) if scope == "mine" else ([], [], {}, None)
        before, secondary = _task_cursor(cursor, provider, owner_key) if cursor is not None else (None, 0)
        if provider != "codex":
            legacy_where, legacy_params = where.copy(), params.copy()
            if provider is not None:
                legacy_where.append("provider=?")
                legacy_params.append(provider)
            if before is not None:
                legacy_where.append("seq<=?" if secondary else "seq<?")
                legacy_params.append(before)
            filt = _task_where(legacy_where)
            rows.extend(((row["seq"], 0), row) for row in db.execute(
                "SELECT * FROM task" + filt + " ORDER BY seq DESC LIMIT ?", (*legacy_params, limit+1),
            ))
        if provider in {None, "codex"}:
            mixed = provider is None
            if before is not None:
                where.append("(legacy_seq,seq)<(?,?)" if mixed else "seq<?")
                params.extend((before, secondary) if mixed else (before,))
            filt = _task_where(where)
            order = "legacy_seq DESC,seq DESC" if mixed else "seq DESC"
            rows.extend(((row["legacy_seq"], row["seq"]) if mixed else (row["seq"], 0), row)
                        for row in db.execute(f"SELECT * FROM codex_task{filt} ORDER BY {order} LIMIT ?", (*params, limit+1)))
        rows.sort(key=lambda item: item[0], reverse=True)
        tasks = []
        for _, task in rows[:limit]:
            op = operation_row(db, task["current_operation_id"], task["provider"])
            head = operation_head(service, db, task, op, include_projection=False)
            tasks.append({"workspace": task["workspace"], "created_at": task["created_at"], **head})
    next_cursor = None
    if len(rows) > limit:
        seq, secondary = rows[limit - 1][0]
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


def mixed_snapshot(service, refs, bound, observations, deadline):
    buckets = {name: [] for name in ("completed", "in_flight", "needs_interaction", "unknown")}
    seen = {}
    with service.state.read() as db:
        for index, ref in enumerate(refs):
            if index > 0 and deadline is not None and service.clock() >= deadline:
                key, group, item = observations.get(index, (None, "unknown", {**ref, "reason": "deadline_before_read"}))
            else:
                key, group, item = _observe_ref(service, db, refs, index, bound, seen)
                observations[index] = key, group, item
            if key is None or key not in seen:
                buckets[group].append(item)
            if key is not None:
                seen[key] = group, item
    return buckets


def _observe_ref(service, db, refs, index, bound, seen):
    ref = refs[index]
    try:
        task = task_row(db, ref["task_id"])
        op = _select_operation(db, task, bound.get(index, ref.get("operation_id")), ref.get("turn_id"))
        op_id = op["operation_id"]
        bound[index] = op_id
        key = (ref["task_id"], op_id)
        if key in seen:
            return (key, *seen[key])
        head = operation_head(service, db, task, op)
    except ToolError as exc:
        if exc.code == "binding_mismatch" and len(refs) == 1:
            raise
        return None, "unknown", {**ref, "reason": exc.code}
    _recover_codex_original(service, db, head)
    if head["prompt_terminal"]:
        return key, "completed", head
    if head.get("observation_end_basis"):
        return key, "unknown", {**head, "reason": "observation_ended_without_prompt_terminal",
                                "observation_ended": True}
    if head["state"] == "unknown":
        if task["owner_id"] and not service.controller(task["task_id"]):
            service.schedule_recovery(task["task_id"])
        return key, "unknown", {**head, "reason": head.get("limitation", "observation_unavailable")}
    if ready_requests(head) and not (head.get("projection") or {}).get("pending_record_count"):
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


def _codex_resource_facts(db, task_id, head):
    connections = {}
    for row in db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND kind IN ('initialized','diagnostic') ORDER BY event_id
    """, (task_id,)):
        if not verified_payload(row):
            continue
        event = json.loads(row["payload"])
        if event.get("method") == "initialize" and (program := event.get("program")):
            connections.setdefault(row["connection_id"], {
                "connection_id": row["connection_id"], "owner_epoch": row["owner_epoch"], "program": program,
                "state": "initialized" if row["kind"] == "initialized" else "startup_failed",
            })
    facts = {"connection_programs": list(connections.values())}
    if "thread_creation_program" in head or "thread_id" not in head:
        return facts
    # Older writers kept the most recent source in the head. The bound
    # creation reply is still retained and can recover the original fact.
    for row in db.execute("""
        SELECT e.*, t.binding_event_id FROM codex_callee_thread t
        JOIN codex_evidence e ON e.task_id=t.task_id AND e.kind='thread_bound'
        WHERE t.task_id=? ORDER BY e.event_id
    """, (task_id,)):
        if not verified_payload(row):
            continue
        event = json.loads(row["payload"])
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


def _details(service, db, task, op, turn, section, selected, audit, *, selected_delivery=None):
    task_id = task["task_id"]
    provider = task["provider"]
    head = json.loads(task["head_json"])
    if section == "usage":
        from chancery.usage.report import task_usage

        return task_usage(db, service.state.store, task, turn["turn_id"] if selected else None)
    if section == "configuration":
        startup = json.loads(task["startup_json"])
        result = {"requested": startup, **head.get("configuration", {})}
        if provider == "codex":
            result.update(public_task_permissions(startup, head, json.loads(op["outcome_json"])))
        return result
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
            elif provider == "codex":
                tail = transport.stderr_snapshot(include_tail=False) | {"observation": "live"}
            else:
                tail = transport.stderr_snapshot()
            return {key: value for key, value in tail.items() if key != "bytes_retained"}
        fields = {key: value for key, value in head.items() if key != "configuration"}
        attached = bool(ctrl and ctrl.session_key)
        if provider == "codex":
            fields.pop("writer_process_identity", None)
            fields.pop("stderr", None)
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
            "FROM interaction WHERE turn_id=?", (status["turn_id"],)
        ):
            item = dict(row)
            item["native_request_id"] = json.loads(item.pop("native_rpc_json"))
            interactions.append(item)
        return {"attached": status["attached"], "projection": status["projection"],
                "observation_end_basis": status.get("observation_end_basis"),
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
             **observed_delivery(service, row), "target": json.loads(row["target_json"]),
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
        query = ("SELECT r.*,s.native_session_id FROM turn r JOIN native_session s USING(session_key) WHERE r.task_id=?"
                 + (" AND r.turn_id=?" if selected else "") + " ORDER BY r.rowid")
        params = (task_id, turn["turn_id"]) if selected else (task_id,)
        return {"turns": [
            {**{k: row[k] for k in ("task_id","operation_id","turn_id","native_session_id","session_prompt_seq",
                                    "connection_id","terminal_kind","terminal_at","terminal_seq")},
             "prompt_rpc_id": json.loads(row["prompt_rpc_json"]), "native_binding": json.loads(row["native_binding_json"]),
             "prompt_terminal": row["terminal_kind"] is not None, **json.loads(row["outcome_json"])}
            for row in db.execute(query, params)
        ]}
    diagnostics = []
    table = "codex_operation" if provider == "codex" else "operation"
    for operation in db.execute(f"SELECT * FROM {table} WHERE task_id=? ORDER BY rowid", (task_id,)):
        turn = turn_row(db, operation["operation_id"], provider)
        action = prompt_action(db, operation["operation_id"], provider)
        outcome = json.loads(operation["outcome_json"])
        prompt = (selected_delivery if selected_delivery is not None and operation["operation_id"] == op["operation_id"]
                  else observed_delivery(service, action))
        if provider == "codex":
            accepted = acceptance(operation["kind"], prompt["phase"], send_unknown=outcome.get("native_prompt_send_unknown"))
            outcome["native_prompt_send_unknown"] = accepted == "native_prompt_send_unknown"
        else:
            accepted = acceptance(operation["kind"], action["phase"])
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


def _codex_turns(db, task_id, turn_id):
    query = "SELECT * FROM codex_task_turn WHERE task_id=?"
    params = (task_id,)
    if turn_id is not None:
        query += " AND turn_id=?"
        params += (turn_id,)
    turns = []
    for row in db.execute(query + " ORDER BY session_prompt_seq", params):
        turns.append({
            **{key: row[key] for key in ("task_id", "operation_id", "turn_id", "thread_id", "native_turn_id",
                                         "client_user_message_id", "connection_id", "session_prompt_seq",
                                         "terminal_kind", "terminal_at", "terminal_seq")},
            "native_session_id": row["thread_id"], "prompt_rpc_id": json.loads(row["prompt_rpc_json"] or "null"),
            "native_binding": json.loads(row["native_binding_json"]),
            "prompt_terminal": row["terminal_kind"] is not None, **json.loads(row["outcome_json"]),
        })
    return {"turns": turns}


def _codex_observation(service, db, task, op):
    from .codex_evidence import current_codex_record_bindings

    head = operation_head(service, db, task, op)
    evidence = db.execute("""
        SELECT *, json_valid(payload) AS valid_json FROM codex_evidence WHERE task_id=? AND operation_id=?
          AND kind<>'native_record_unbound'
          AND CASE WHEN kind='native_record' AND json_valid(payload)
              THEN json_type(payload,'$.pending_frame_sha256') IS NULL ELSE 1 END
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
        if latest["valid_json"] and verified_payload(latest):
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
                "native_prompt_send_unknown": head["native_prompt_send_unknown"],
            }
            if offset is None:
                return {**body, "details_status": row["state"], "readable_detail": True,
                        "snapshot_ref": {"sha256": sha, "native_record_ref": request["native_record_ref"]}}
            return {**body, **_page(raw[offset:offset+limit], offset, sha, len(raw), snapshot_sha256)}
        task, request, facts, fields = permission_replies.lookup_request(db, task_id, request_id)
        audit.bind(provider=task["provider"], **fields)
        if facts["kind"] != "permission" or task["current_operation_id"] != request["operation_id"]:
            raise ToolError("binding_mismatch", "The request is not a native permission of the current turn", **fields)
        body = {**fields, "provider": task["provider"], "source": "permission_operation_details"}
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
           snapshot_sha256=None):
    if request_id is not None:
        return _permission_result(service, audit, task_id, request_id, offset, limit, snapshot_sha256)
    offset = 0 if offset is None else offset
    with service.state.read() as db:
        task = task_row(db, task_id)
        op = _select_operation(db, task, turn_id=turn_id)
        turn = turn_row(db, op["operation_id"], task["provider"])
        identity_fields = identity(task, op, turn)
        audit.bind(**identity_fields)
        codex = task["provider"] == "codex"
        prompt = observed_delivery(service, prompt_action(db, op["operation_id"], "codex")) if codex else None
        head = operation_head(service, db, task, op, include_projection=False, prompt_delivery=prompt)
        if section == "answer":
            if offset and turn_id is None:
                raise ToolError("invalid_params", "Answer continuation requires its turn_id", field="turn_id")
            sha, total = (turn["answer_sha256"], turn["answer_characters"]) if turn is not None else (EMPTY_SHA, 0)
            text = _answer(db, turn, offset, limit, task["provider"]) if snapshot_sha256 in {None, sha} else ""
        else:
            whole = dumps(_details(service, db, task, op, turn, section, turn_id is not None, audit,
                                   selected_delivery=prompt))
            sha, total = digest(whole), len(whole)
            text = whole[offset:offset+limit]
        page = _page(text, offset, sha, total, snapshot_sha256)
        _recover_codex_original(service, db, head, allow_attach=offset == 0)
        delivery_fields = {}
        if codex:
            delivery_fields = {key: head[key] for key in ("acceptance", "write_status", "native_prompt_send_unknown")}
            if warning := head.get("sidebar_warning"):
                delivery_fields["sidebar_warning"] = warning
        return {**identity_fields, "source": section, "state": head["state"], "final": head["final"],
                **delivery_fields,
                **({"answer_attribution": head["answer_attribution"]}
                   if section == "answer" and "answer_attribution" in head else {}),
                **page}


def artifact(service, audit, task_id, relative_path, offset=0, limit=12000, snapshot_sha256=None):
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
