"""Durable task, operation and action transitions shared by control and replay."""

import json
from uuid import uuid4

from chancery.common import ToolError, diagnostic_write_facts, digest, dumps, fingerprint, utc_now
from chancery.state.v026_scheduling import clear_pause

UNREAD = object()
EMPTY_SHA = digest("")
LIVE_STATES = {"starting", "running", "waiting_for_user", "waiting_for_approval", "stopping", "closing"}
PENDING_CONTROL = {"intent", "attempting", "sent", "unknown"}
ACCEPTANCE = {
    "attempting": "native_prompt_send_pending",
    "not_sent": "prompt_not_sent",
    "sent": "native_prompt_sent",
    "confirmed": "native_prompt_sent",
    "unknown": "native_prompt_send_unknown",
}
WRITE_STATUS = {
    "intent": "not_started",
    "attempting": "unknown",
    "not_sent": "not_written",
    "sent": "written",
    "confirmed": "unknown",
    "unknown": "unknown",
}
PHASE_FOR_WRITE = {"written": "sent", "not_written": "not_sent", "unknown": "unknown"}
# Only the first group has pending work in the driver on its current connection.
CODEX_ANSWER_POLL_REASONS = ("", "native_rpc_timeout", "native_rpc_error", "native_write_intent_unavailable")
CODEX_ANSWER_CONFLICTS = ("native_answer_conflict", "native_answer_source_conflict")
CODEX_ANSWER_BINDING_FAILURES = frozenset((*CODEX_ANSWER_CONFLICTS, "binding_mismatch", "native_final_answer_ambiguous"))
ACP_RECOVERY_REASONS = ("original_owner_exited", "native_session_recovery_unavailable")
ACTIONABLE_DIAGNOSTICS = frozenset({
    "native_callback_conflict", "native_callback_id_conflict", "native_command_decisions_unavailable",
    "unsupported_native_callback", "native_callback_unbound",
})


def new_id():
    return str(uuid4())


def redact_codex_answers(answers, review):
    questions = review["params"].get("questions") or []
    secrets = {question["id"] for question in questions if isinstance(question, dict)
               and isinstance(question.get("id"), str) and question.get("isSecret") is True}
    return {key: {"redacted": True} if key in secrets else value for key, value in answers.items()}


def task_row(db, task_id):
    row = db.execute("SELECT * FROM task WHERE task_id=?", (task_id,)).fetchone()
    if row is None:
        row = db.execute("SELECT * FROM codex_task WHERE task_id=?", (task_id,)).fetchone()
    if row is None:
        raise ToolError("task_not_found", "Task not found", task_id=task_id)
    return row


def operation_row(db, operation_id, provider=None):
    table = "codex_operation" if provider == "codex" else "operation"
    return db.execute(f"SELECT * FROM {table} WHERE operation_id=?", (operation_id,)).fetchone()


def turn_row(db, operation_id, provider=None):
    table = "codex_task_turn" if provider == "codex" else "turn"
    return db.execute(f"SELECT * FROM {table} WHERE operation_id=?", (operation_id,)).fetchone()


def answer_attribution(provider, outcome, terminal_kind, answer_characters):
    """Describe the scope of the stored text, including older turn projections."""
    if saved := outcome.get("answer_attribution"):
        state = saved["state"]
        return {"complete": state in {"verified_final", "unseparated"},
                "final_separated": state == "verified_final", **saved}
    if provider == "codex":
        # Older projections only recorded answer_ref after verifying the final item.
        if outcome.get("final") and (ref := outcome.get("answer_ref")):
            return {"state": "verified_final", "complete": True, "final_separated": True, "native_record_ref": ref}
    elif terminal_kind is not None:
        # ACP message IDs bind fragments. They do not identify a final answer.
        return {
            "state": "limited",
            "complete": bool(answer_characters) and outcome.get("stop_reason") == "end_turn",
            "final_separated": False,
            "reason": "native_final_message_marker_unavailable",
        }
    return None


def legacy_answer_check(provider, turn, outcome):
    attribution = answer_attribution(provider, outcome, turn["terminal_kind"], turn["answer_characters"])
    return attribution, (attribution is not None and "readable_reply" not in outcome and turn["answer_characters"]
                         and (outcome.get("final") or attribution["complete"]))


def stored_answer_attribution(db, provider, turn, outcome=None, *, nonblank=UNREAD):
    """Check legacy text before presenting it as a complete or final answer."""
    outcome = json.loads(turn["outcome_json"]) if outcome is None else outcome
    attribution, check = legacy_answer_check(provider, turn, outcome)
    if not check:
        return attribution
    if nonblank is UNREAD:
        table = "codex_answer_chunk" if provider == "codex" else "answer_chunk"
        nonblank = any(row[0].strip() for row in db.execute(
            f"SELECT body FROM {table} WHERE turn_id=? ORDER BY from_char", (turn["turn_id"],)))
    if nonblank:
        return attribution
    return {**attribution, "state": "unseparated", "complete": False, "final_separated": False,
            "reason": "native_final_answer_blank"}


def saved_answer_projection(db, provider, turn, outcome, *, page=None):
    if provider == "codex" and turn is not None:
        from .codex_projection import saved_steer_projection

        return saved_steer_projection(db, turn, outcome, storage=None if page is None else page.steer_storage)


def codex_completed_turn(turn, outcome):
    return turn["terminal_kind"] == "native_stop" and outcome.get("stop_reason") == "completed"


def codex_legacy_final_flag(outcome):
    return outcome.get("final") is True and not outcome.get("answer_ref")


def codex_answer_conflict(outcome):
    reason = (outcome.get("answer_attribution") or {}).get("reason")
    failure = outcome.get("answer_observation_failure") or {}
    if failure.get("reason") in CODEX_ANSWER_CONFLICTS:
        return failure
    if reason in CODEX_ANSWER_CONFLICTS or outcome.get("answer_conflict"):
        return {**failure, "reason": reason or failure.get("reason") or "native_answer_conflict"}
    return None


def codex_answer_failure(outcome):
    if failure := outcome.get("answer_observation_failure"):
        return failure
    reason = (outcome.get("answer_attribution") or {}).get("reason")
    if outcome.get("answer_conflict") or reason in CODEX_ANSWER_BINDING_FAILURES:
        return {"reason": reason or "native_answer_conflict"}
    return None


def answer_is_final(provider, terminal_kind, outcome, characters, attribution):
    stop = "completed" if provider == "codex" else "end_turn"
    answer_stop = outcome.get("stop_reason") == stop
    if provider == "codex" and not answer_stop:
        from .process_recovery import PROCESS_EXITED

        # A final item proved by later history is independent of the local stop.
        answer_stop = (outcome.get("terminal_basis") or {}).get("reason") == PROCESS_EXITED
    return bool(
        terminal_kind == "native_stop" and answer_stop and outcome.get("final")
        and characters and attribution and attribution["state"] == "verified_final"
        and attribution.get("complete") and attribution.get("final_separated")
    )


def answer_facts(db, provider, turn, outcome=None, *, projected=None, page=None):
    if turn is None:
        return {"final": False}
    outcome = json.loads(turn["outcome_json"]) if outcome is None else outcome
    characters = turn["answer_characters"]
    if projected is None and page is None:
        projected = saved_answer_projection(db, provider, turn, outcome)
    if projected is None:
        nonblank = UNREAD if page is None else (provider == "codex", turn["turn_id"]) in page.nonblank
        attribution = stored_answer_attribution(db, provider, turn, outcome, nonblank=nonblank)
    else:
        outcome, text = projected
        characters = len(text)
        attribution = answer_attribution(provider, outcome, turn["terminal_kind"], characters)
    final = answer_is_final(provider, turn["terminal_kind"], outcome, characters, attribution)
    if provider == "codex" and turn["terminal_kind"] and not final:
        from chancery.state.codex_observation import end_basis

        basis = end_basis(db, turn) if page is None else page.answer_end.get(turn["turn_id"])
        if basis:
            attribution = {
                **(attribution or {"state": "unknown", "complete": False, "final_separated": False,
                                   "reason": basis["local_end"]["reason"]}),
                "observation_end_basis": basis,
            }
    facts = {"final": final}
    if provider == "codex" and not final and codex_completed_turn(turn, outcome):
        if conflict := codex_answer_conflict(outcome):
            facts["final_reason"] = conflict["reason"]
        elif not codex_legacy_final_flag(outcome):
            facts["answer_pending"] = True
    if attribution is not None:
        facts["answer_attribution"] = attribution
    return facts


def business_outcome(db, provider, task_id, op, answer, *, terminal=False, shared=True, page=None):
    if page is None:
        row = db.execute("""
            SELECT state,reason FROM v026_business_outcome WHERE (provider,task_id,operation_id)=(?,?,?)
        """, (provider, task_id, op)).fetchone() if shared else None
    else:
        row = page.business.get((provider, task_id, op)) if shared else None
    reason = answer.get("answer_attribution", {}).get("reason")
    if row is None:
        return {"state": "unknown", "reason": reason or "missing_legacy_evidence"} if terminal else None
    if row["state"] == "succeeded" and not answer["final"]:
        return {"state": "unknown", "reason": reason or "native_answer_unverified"}
    if reason and row["state"] == "unknown" and row["reason"] in {None, "answer_pending", "native_business_outcome_unverified"}:
        return {"state": "unknown", "reason": reason}
    return {"state": row["state"], "reason": row["reason"]}


def has_steer_storage(db):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='v025_steer'").fetchone() is not None


def has_saved_steering(db, task_ids):
    if task_ids == () or not has_steer_storage(db):
        return False
    if task_ids is None:
        return db.execute("SELECT 1 FROM v025_steer LIMIT 1").fetchone() is not None
    return db.execute("""
        SELECT 1 FROM v025_steer WHERE task_id IN (SELECT value FROM json_each(?)) LIMIT 1
    """, (dumps(task_ids),)).fetchone() is not None


def pending_codex_answers(db, task_id=None, *, turn_id=None):
    # Connection diagnostics do not settle an answer. Persisted contradictory
    # answer evidence still vetoes automatic publication from one new source.
    from .process_recovery import PROCESS_EXITED
    from .recovery import NATIVE_RECOVERY_UNAVAILABLE

    # A verified writer exit can produce a native stop during a refused
    # recovery. Exclude that operation from answer recovery so it can retire.
    sql = """
        SELECT * FROM codex_task_turn
        WHERE native_turn_id IS NOT NULL AND terminal_kind = 'native_stop'
          AND coalesce(json_extract(outcome_json,'$.final'),0) = 0
          AND coalesce(json_extract(outcome_json,'$.answer_conflict'),0) = 0
          AND coalesce(json_extract(outcome_json,'$.answer_attribution.reason'),'') NOT IN (?,?)
          AND coalesce(json_extract(outcome_json,'$.answer_observation_failure.reason'),'') NOT IN (?,?)
          AND NOT (coalesce(json_extract(outcome_json,'$.stop_reason'),'')='interrupted'
               AND coalesce(json_extract(outcome_json,'$.answer_attribution.reason'),'')='native_final_answer_missing'
               AND coalesce(json_extract(outcome_json,'$.terminal_basis.reason'),'')<>?)
          AND NOT EXISTS (
              SELECT 1 FROM codex_operation o WHERE o.operation_id=codex_task_turn.operation_id
                AND json_extract(o.outcome_json,'$.state')='failed'
                AND json_extract(o.outcome_json,'$.diagnostic.code')=?
          )
    """
    args = (*CODEX_ANSWER_CONFLICTS, *CODEX_ANSWER_CONFLICTS, PROCESS_EXITED, NATIVE_RECOVERY_UNAVAILABLE)
    if task_id is not None:
        sql += " AND task_id=?"
        args += (task_id,)
    if turn_id is not None:
        sql += " AND turn_id=?"
        args += (turn_id,)
    return db.execute(sql + " ORDER BY session_prompt_seq", args).fetchall()


def unconfirmed_codex_turns(db, task_id=None, *, written_only=False):
    return db.execute("""
        SELECT t.* FROM codex_task_turn t
        JOIN codex_task k ON k.task_id=t.task_id AND t.operation_id=coalesce(k.active_operation_id,k.current_operation_id)
        JOIN codex_action a ON a.operation_id=t.operation_id AND a.kind='prompt'
        JOIN codex_operation o ON o.operation_id=t.operation_id
        WHERE t.terminal_kind IS NULL AND t.thread_id IS NOT NULL
          AND a.phase IN ('attempting','sent','confirmed','unknown')
          AND (t.native_turn_id IS NOT NULL OR t.prompt_rpc_json IS NOT NULL)
          AND coalesce(json_extract(o.outcome_json,'$.state'),'') <> 'failed'
          AND coalesce(json_extract(o.outcome_json,'$.observation_end_basis.local_end.reason'),'')
              NOT IN ('native_session_recovery_retry_exhausted','native_session_recovery_unverified',
                      'original_native_process_alive')
        """ + (" AND (t.native_turn_id IS NOT NULL OR json_extract(a.receipt_json,'$.write_status')='written')"
                 if written_only else "") + (" AND t.task_id=?" if task_id is not None else ""),
        (task_id,) if task_id is not None else ()).fetchall()


def pending_interaction(db, turn, *, include_conflict=False):
    if turn is None:
        return False
    states = "'pending','conflict'" if include_conflict else "'pending'"
    return db.execute(f"SELECT 1 FROM interaction WHERE turn_id=? AND state IN ({states}) LIMIT 1",
                      (turn["turn_id"],)).fetchone() is not None


def attachments(db, task_id, *, bound=False):
    return db.execute(
        "SELECT a.*, s.native_session_id, s.log_root_ref, s.identity_evidence_json "
        "FROM attachment a LEFT JOIN native_session s USING(session_key) "
        "WHERE a.task_id=?" + (" AND a.session_key IS NOT NULL" if bound else "") +
        " ORDER BY a.owner_epoch DESC LIMIT 1", (task_id,)
    ).fetchone()


def turn_attachment(db, turn):
    return db.execute("""
        SELECT s.native_session_id, a.facts_json
        FROM attachment a JOIN native_session s USING (task_id, session_key)
        WHERE a.task_id=? AND a.connection_id=? AND a.session_key=?
    """, (turn["task_id"], turn["connection_id"], turn["session_key"])).fetchone()


def legacy_configuration_head(db, task, turn, head, binding):
    """Recover compatibility metadata only while its original scope can be proved."""
    configuration = head.get("configuration")
    if not configuration or task["current_operation_id"] != turn["operation_id"]:
        return None
    if task["provider"] == "codex":
        from chancery.state.codex_extension import evidence_ref

        if turn["thread_id"] is None or configuration.get("thread_id") != turn["thread_id"]:
            return None
        reference = configuration.get("native_record_ref") or {}
        event_id = reference.get("event_id")
        if type(event_id) is not int:
            return None
        # An idle thread observation can name the same operation and connection.
        if turn["terminal_seq"] is not None and event_id > turn["terminal_seq"]:
            return None
        record = db.execute("""
            SELECT event_id, bytes, sha256 FROM codex_evidence
            WHERE event_id=? AND kind='native_record' AND (task_id,operation_id,connection_id)=(?,?,?)
              AND (turn_id IS NULL OR turn_id=?)
        """, (event_id, turn["task_id"], turn["operation_id"],
              turn["connection_id"], turn["turn_id"])).fetchone()
        if record is None or evidence_ref(record) != reference:
            return None
        if db.execute("SELECT 1 FROM codex_task_turn WHERE task_id=? AND session_prompt_seq>?",
                      (turn["task_id"], turn["session_prompt_seq"])).fetchone() is not None:
            return None
        snapshot = {"configuration": configuration}
        mismatch = head.get("permission_mismatch") or {}
        if mismatch.get("turn_id") == turn["turn_id"]:
            snapshot["permission_mismatch"] = mismatch
        return snapshot

    # ACP configures only for the admitted prompt. A read-only recovery or
    # close can open another attachment without replacing that configuration.
    original = turn_attachment(db, turn)
    if original is None:
        return None
    facts = json.loads(original["facts_json"])
    method = facts.get("session_start_method")
    if (not method or method != configuration.get("session_start_method")
            or original["native_session_id"] != configuration.get("session_id")
            or not (basis := binding.get("session_start_basis")) or basis != facts.get("session_start_basis")):
        return None
    if db.execute("SELECT 1 FROM turn WHERE session_key=? AND session_prompt_seq>?",
                  (turn["session_key"], turn["session_prompt_seq"])).fetchone() is not None:
        return None
    return {"configuration": configuration}


def preserve_legacy_configuration(db, task, head):
    provider = task["provider"]
    turn = turn_row(db, task["current_operation_id"], provider)
    if turn is None:
        return
    binding = json.loads(turn["native_binding_json"])
    if "configuration_head" in binding:
        return
    if snapshot := legacy_configuration_head(db, task, turn, head, binding):
        table = "codex_task_turn" if provider == "codex" else "turn"
        db.execute(f"UPDATE {table} SET native_binding_json=? WHERE turn_id=?",
                   (dumps({**binding, "configuration_head": snapshot}), turn["turn_id"]))


def owner_check(db, task_id, owner, epoch):
    task = task_row(db, task_id)
    if task["owner_id"] != owner or task["owner_epoch"] != epoch:
        raise ToolError("owner_conflict", "Task owner changed", task_id=task_id)
    return task


def task_recovery_pending(task, facts=None):
    facts = json.loads(task["head_json"]) if facts is None else facts
    return bool(task["owner_id"] and facts.get("recovery_owner_epoch") == task["owner_epoch"])


def keyed_operation(db, provider, kind, request_key, input_sha):
    table = "codex_operation" if provider == "codex" else "operation"
    row = db.execute(f"SELECT * FROM {table} WHERE provider=? AND kind=? AND request_key=?",
                     (provider, kind, request_key)).fetchone()
    if row is not None and row["fingerprint"] != input_sha:
        raise ToolError("request_key_conflict", "Request key is already bound to other inputs",
                        provider=provider, request_key=request_key)
    return row


def by_scope(db, scope_key, provider=None):
    table = "codex_action" if provider == "codex" else "action"
    return db.execute(f"SELECT * FROM {table} WHERE scope_key=?", (scope_key,)).fetchone()


def by_action(db, action_id, provider=None):
    table = "codex_action" if provider == "codex" else "action"
    return db.execute(f"SELECT * FROM {table} WHERE action_id=?", (action_id,)).fetchone()


def close_action(db, task_facts):
    close_id = task_facts.get("close_action_id")
    return by_action(db, close_id) if close_id else None


def operation_close(db, task_facts, operation_id):
    close = close_action(db, task_facts)
    if close is not None and action_binding(close)[0] == operation_id:
        return close


def prompt_action(db, operation_id, provider=None):
    return by_scope(db, f"prompt:{operation_id}", provider)


def add_action(db, task, operation_id, turn_id, kind, scope, target, audit=None, request_id=None):
    action_id = new_id()
    target = dict(target)
    if audit is not None:
        target["invocation_id"] = audit.invocation_id
    table = "codex_action" if task["provider"] == "codex" else "action"
    return db.execute(
        f"INSERT INTO {table}(action_id,task_id,operation_id,turn_id,request_id,kind,scope_key,attempt_no,"
        "fingerprint,target_json,phase) VALUES (?,?,?,?,?,?,?,0,?,?,'intent') RETURNING *",
        (action_id, task["task_id"], operation_id, turn_id, request_id, kind, scope,
         fingerprint({k: v for k, v in target.items() if k != "invocation_id"}), dumps(target)),
    ).fetchone()


def new_operation(db, task, key, text, audit, *, context="", audit_admission=True):
    provider, kind, request_key, input_sha = key
    op = new_id()
    operation_table, task_table = ("codex_operation", "codex_task") if provider == "codex" else ("operation", "task")
    columns = "operation_id,task_id,provider,kind,request_key,fingerprint,prompt_text,prompt_sha256,accepted_at,outcome_json"
    operation = db.execute(
        f"INSERT INTO {operation_table}({columns}) VALUES (?,?,?,?,?,?,?,?,?,?) RETURNING *",
        (op, task["task_id"], provider, kind, request_key, input_sha, text, digest(text),
         utc_now(), dumps({"state": "starting"})),
    ).fetchone()
    if provider == "codex" and context:
        db.execute("UPDATE codex_operation SET prompt_context=? WHERE operation_id=?", (context, op))
    if kind == "followup":
        preserve_legacy_configuration(db, task, json.loads(task["head_json"]))
    db.execute(f"UPDATE {task_table} SET current_operation_id=?, active_operation_id=?, revision=revision+1 WHERE task_id=?",
               (op, op, task["task_id"]))
    action = add_action(db, task, op, None, "prompt", f"prompt:{op}",
                        {"owner_epoch": task["owner_epoch"]}, audit)
    if audit_admission:
        audit.admit(db, provider=provider, task_id=task["task_id"], operation_id=op,
                    action_id=action["action_id"])
    return operation


def revise(db, task_id, provider=None):
    table = "codex_task" if provider == "codex" else "task"
    db.execute(f"UPDATE {table} SET revision=revision+1 WHERE task_id=?", (task_id,))


def update_task_head(db, task_id, **values):
    task = task_row(db, task_id)
    head = json.loads(task["head_json"])
    head.update(values)
    table = "codex_task" if task["provider"] == "codex" else "task"
    db.execute(f"UPDATE {table} SET head_json=?,revision=revision+1 WHERE task_id=?", (dumps(head), task_id))


def set_outcome(db, op, *, provider=None, **values):
    row = operation_row(db, op, provider)
    outcome = json.loads(row["outcome_json"])
    outcome.update(values)
    table = "codex_operation" if provider == "codex" else "operation"
    db.execute(f"UPDATE {table} SET outcome_json=? WHERE operation_id=?", (dumps(outcome), op))
    revise(db, row["task_id"], provider)
    if needs_user_attention(values.get("diagnostic")):
        from chancery.hosts.events import publish_diagnostic

        publish_diagnostic(db, row, outcome)


def needs_user_attention(diagnostic):
    return (isinstance(diagnostic, dict) and diagnostic.get("affects_execution") is not False
            and (diagnostic.get("requires_user_action") is True
                 or (diagnostic.get("code") or diagnostic.get("origin")) in ACTIONABLE_DIAGNOSTICS))


def release_operation(db, task_id, op, provider=None):
    table = "codex_task" if provider == "codex" else "task"
    db.execute(f"UPDATE {table} SET active_operation_id=NULL WHERE task_id=? AND active_operation_id=?", (task_id, op))


def transition_action(db, action, phase, *, provider=None, receipt=None, **new_values):
    """Keep every explicit attempt and merge delayed write and native receipts."""
    previous = json.loads(action["receipt_json"] or "{}")
    attempts = previous.pop("attempts", [])
    attempt_no = action["attempt_no"]
    if phase == "attempting":
        if attempt_no and action["phase"] != "intent":
            attempts.append({"attempt_no": attempt_no, "phase": action["phase"], **previous})
        attempt_no += 1
        previous = {}
    if receipt is not None:
        previous["native_receipt"] = receipt
    previous.update(new_values)
    previous.setdefault("write_status", WRITE_STATUS[phase])
    if action["phase"] == "confirmed" and phase != "attempting":
        phase = "confirmed"
    table = "codex_action" if provider == "codex" else "action"
    return db.execute(f"UPDATE {table} SET phase=?,attempt_no=?,receipt_json=? WHERE action_id=? RETURNING *",
                      (phase, attempt_no, dumps({**previous, "attempts": attempts}), action["action_id"])).fetchone()


def action_binding(action):
    target = json.loads(action["target_json"])
    return target.get("attempt_operation_id", action["operation_id"]), target.get("attempt_turn_id", action["turn_id"])


def arm_close(db, action, op, turn):
    """Keep the close action's session scope and archive the previous attempt."""
    target = json.loads(action["target_json"])
    receipt = json.loads(action["receipt_json"] or "{}")
    attempts = receipt.pop("attempts", [])
    if action["attempt_no"]:
        attempts.append({**receipt, "attempt_no": action["attempt_no"], "phase": action["phase"], "target": target.copy()})
    target.update(attempt_operation_id=op, attempt_turn_id=turn)
    return db.execute("UPDATE action SET phase='intent',target_json=?,receipt_json=? WHERE action_id=? RETURNING *",
                      (dumps(target), dumps({"attempts": attempts}), action["action_id"])).fetchone()


def delivery(action):
    receipt = json.loads(action["receipt_json"] or "{}")
    return {
        "phase": action["phase"], "attempt_no": action["attempt_no"],
        "write_status": receipt.get("write_status", WRITE_STATUS[action["phase"]]),
        "write_status_scope": "business_action",
        "native_receipt": receipt.get("native_receipt"),
    }


def acceptance(kind, phase, *, send_unknown=False):
    if send_unknown:
        return ACCEPTANCE["unknown"]
    if phase == "intent":
        return "recorded_before_native_start" if kind == "dispatch" else "followup_recorded_before_native_send"
    return ACCEPTANCE[phase]


def notify_due(db, op, reason, ref=None, *, newer=False):
    # usage_due triggers mark the new revision in the same terminal transaction.
    db.execute(
        "INSERT INTO usage_due(operation_id, revision, notified_at, terminal_evidence_ref, reason) VALUES ( ?,1,?,?,?) "
        "ON CONFLICT(operation_id) DO UPDATE SET revision=revision+1,notified_at=excluded.notified_at,"
        "terminal_evidence_ref=coalesce(excluded.terminal_evidence_ref,usage_due.terminal_evidence_ref),reason=excluded.reason "
        "WHERE ? OR usage_due.reason<>excluded.reason OR "
        "(excluded.terminal_evidence_ref IS NOT NULL AND usage_due.terminal_evidence_ref IS NOT excluded.terminal_evidence_ref)",
        (op, utc_now(), dumps(ref) if ref is not None else None, reason, newer),
    )


def finish_observation(db, op, state, reason, *, diagnostic=None, provider=None, supersede_unknown=False):
    row = operation_row(db, op, provider)
    turn = turn_row(db, op, provider)
    if turn is not None and turn["terminal_kind"] is not None:
        return
    outcome = json.loads(row["outcome_json"])
    if outcome.get("observation_end_basis") and not (supersede_unknown and outcome["state"] == "unknown"):
        return
    clear_pause(db, row["provider"], row["task_id"], "observation_ended", operation_id=op)
    prompt = prompt_action(db, op, provider)
    local_phase = {"intent": "not_sent", "attempting": "unknown"}.get(prompt["phase"])
    if local_phase:
        prompt = transition_action(db, prompt, local_phase, provider=provider, write_status=WRITE_STATUS[local_phase])
    facts = {
        "state": state,
        "observation_end_basis": {"local_end": {"reason": reason, "recorded_at": utc_now()}},
    }
    if state == "unknown":
        facts.update(last_recorded_state=outcome["state"], limitation="original_native_connection_unobservable")
    elif supersede_unknown:
        facts.update(last_recorded_state=None, limitation=None)
    if diagnostic is None and state == "failed":
        diagnostic = outcome.get("diagnostic") or {
            "origin": reason, "code": reason, "operation_id": op,
            "turn_id": turn["turn_id"] if turn is not None else None, "native_record_ref": None,
        }
    if diagnostic is not None:
        facts["diagnostic"] = diagnostic
    set_outcome(db, op, provider=provider, **facts)
    release_operation(db, row["task_id"], op, provider)
    if provider != "codex":
        notify_due(db, op, "not_sent" if prompt["phase"] == "not_sent" else "observation_ended")


def operation_diagnostic(db, provider, op, turn, outcome, *, failure_only=False, page=None):
    """Read the cause of failure, including older outcomes with only a receipt."""
    if provider == "dsh" and turn is not None and turn["terminal_kind"] == "native_stop":
        # The original session log can establish business failure after the ACP stop.
        # Read its cause from the same durable record as the business outcome.
        if page is None:
            business = db.execute("""
                SELECT reason,json_extract(evidence_json,'$.source_ref') AS source_ref
                FROM v026_business_outcome
                WHERE (provider,task_id,operation_id)=(?,?,?) AND state='failed'
                  AND json_extract(evidence_json,'$.binding.turn_id')=?
            """, (provider, turn["task_id"], op, turn["turn_id"])).fetchone()
        else:
            business = page.business.get((provider, turn["task_id"], op))
            if business is not None and (business["state"], business["business_turn_id"]) != ("failed", turn["turn_id"]):
                business = None
        if business is not None:
            code = business["reason"] or "failure_diagnostic_unavailable"
            return {"origin": code, "code": code, "operation_id": op, "turn_id": turn["turn_id"],
                    "native_record_ref": business["source_ref"]}
    diagnostic = outcome.get("diagnostic")
    if provider == "codex" and isinstance(diagnostic, dict):
        write = diagnostic_write_facts(diagnostic)
        diagnostic = {key: value for key, value in diagnostic.items()
                      if key not in {"write_status", "write_status_scope"}} | write
    if outcome["state"] != "failed" and failure_only:
        return None
    if diagnostic is None and outcome["state"] == "failed":
        end = (outcome.get("observation_end_basis") or {}).get("local_end") or {}
        code = end.get("reason")
        native_ref = None
        if code == "prompt_not_written" and provider == "codex":
            prompt = prompt_action(db, op, provider) if page is None else page.actions.get((True, f"prompt:{op}"))
            if prompt:
                receipt = json.loads(prompt["receipt_json"] or "{}")
                code = receipt.get("write_error") or code
                native_ref = receipt.get("write_receipt_ref")
        elif turn is not None and turn["turn_id"] and turn["terminal_kind"]:
            code = "native_turn_failed" if provider == "codex" else "native_prompt_response"
            native_ref = json.loads(turn["outcome_json"]).get("terminal_ref")
        code = code or "failure_diagnostic_unavailable"
        diagnostic = {"origin": code, "code": code, "operation_id": op, "turn_id": turn["turn_id"] if turn else None,
                      "native_record_ref": native_ref}
    if provider == "codex" and diagnostic and diagnostic.get("code") == "native_turn_unsettled":
        operation = operation_row(db, op, provider) if page is None else page.operations.get((True, op))
        if operation is None or operation["kind"] != "followup":
            return diagnostic
        prompt = prompt_action(db, op, provider) if page is None else page.actions.get((True, f"prompt:{op}"))
        unsent = (prompt is not None and delivery(prompt)["write_status"] == "not_written"
                  and not outcome.get("native_prompt_send_unknown"))
        cause = diagnostic.get("message")
        if not isinstance(cause, str) or not cause.strip():
            cause = "Codex has no verified idle window for a new turn"
        prior = ("Use wait with the prior operation_id to read the earlier turn. "
                 "If it still owns an active turn, wait for it or cancel that turn.")
        if unsent:
            action = "Once the thread is verified idle, explicitly retry followup with a new request_key."
        else:
            action = ("Use wait and the same request_key to verify this followup's delivery "
                      "before considering any new send.")
        diagnostic = {**diagnostic, "message": f"{cause.rstrip('. ')}. {prior} {action}"}
    return diagnostic
