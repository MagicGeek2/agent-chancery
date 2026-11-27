"""Durable task, operation and action transitions shared by control and replay."""

import json
from uuid import uuid4

from chancery.common import ToolError, digest, dumps, fingerprint, utc_now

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


def has_steer_storage(db):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='v025_steer'").fetchone() is not None


def pending_codex_answers(db, task_id=None, *, turn_id=None):
    # Connection diagnostics do not settle an answer. Persisted contradictory
    # answer evidence still vetoes automatic publication from one new source.
    sql = """
        SELECT * FROM codex_task_turn
        WHERE native_turn_id IS NOT NULL AND terminal_kind = 'native_stop'
          AND coalesce(json_extract(outcome_json,'$.final'),0) = 0
          AND coalesce(json_extract(outcome_json,'$.answer_conflict'),0) = 0
          AND coalesce(json_extract(outcome_json,'$.answer_attribution.reason'),'')
              NOT IN ('native_answer_conflict','native_answer_source_conflict')
    """
    args = ()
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
        WHERE t.terminal_kind IS NULL AND t.thread_id IS NOT NULL
          AND a.phase IN ('attempting','sent','confirmed','unknown')
          AND (t.native_turn_id IS NOT NULL OR t.prompt_rpc_json IS NOT NULL)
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


def owner_check(db, task_id, owner, epoch):
    task = task_row(db, task_id)
    if task["owner_id"] != owner or task["owner_epoch"] != epoch:
        raise ToolError("owner_conflict", "Task owner changed", task_id=task_id)
    return task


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


def new_operation(db, task, key, text, audit, *, context=""):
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
    db.execute(f"UPDATE {task_table} SET current_operation_id=?, active_operation_id=?, revision=revision+1 WHERE task_id=?",
               (op, op, task["task_id"]))
    action = add_action(db, task, op, None, "prompt", f"prompt:{op}",
                        {"owner_epoch": task["owner_epoch"]}, audit)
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
        "native_receipt": receipt.get("native_receipt"),
    }


def acceptance(kind, phase, *, send_unknown=False):
    if send_unknown:
        return ACCEPTANCE["unknown"]
    if phase == "intent":
        return "recorded_before_native_start" if kind == "dispatch" else "followup_recorded_before_native_send"
    return ACCEPTANCE[phase]


def notify_due(db, op, reason, ref=None, *, newer=False):
    db.execute(
        "INSERT INTO usage_due(operation_id, revision, notified_at, terminal_evidence_ref, reason) VALUES ( ?,1,?,?,?) "
        "ON CONFLICT(operation_id) DO UPDATE SET revision=revision+1,notified_at=excluded.notified_at,"
        "terminal_evidence_ref=coalesce(excluded.terminal_evidence_ref,usage_due.terminal_evidence_ref),reason=excluded.reason "
        "WHERE ? OR usage_due.reason<>excluded.reason OR "
        "(excluded.terminal_evidence_ref IS NOT NULL AND usage_due.terminal_evidence_ref IS NOT excluded.terminal_evidence_ref)",
        (op, utc_now(), dumps(ref) if ref is not None else None, reason, newer),
    )


def finish_observation(db, op, state, reason, *, diagnostic=None, provider=None):
    row = operation_row(db, op, provider)
    turn = turn_row(db, op, provider)
    if turn is not None and turn["terminal_kind"] is not None:
        return
    outcome = json.loads(row["outcome_json"])
    if outcome.get("observation_end_basis"):
        return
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
    if diagnostic is not None:
        facts["diagnostic"] = diagnostic
    set_outcome(db, op, provider=provider, **facts)
    release_operation(db, row["task_id"], op, provider)
    if provider != "codex":
        notify_due(db, op, "not_sent" if prompt["phase"] == "not_sent" else "observation_ended")
