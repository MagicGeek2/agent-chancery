"""Keep persisted control targets in refusal replies."""

import sqlite3

from chancery.common import ToolError, is_utf8
from chancery.state import StateError
from .records import operation_row, task_row, turn_row


CONTROL_TOOLS = frozenset({"respond", "cancel", "close", "steer", "followup"})


def with_operation(error, operation_id):
    details = error.details.copy()
    if details.get("operation_id") is None:
        details["operation_id"] = operation_id
    return ToolError(error.code, str(error), may_have_sent=error.may_have_sent, **details)


def complete_refusal(state, tool, args, body):
    if not isinstance(tool, str) or tool not in CONTROL_TOOLS or not isinstance(args, dict):
        return
    if tool == "followup" and body.get("reason") == "recovery_in_progress":
        return
    task_id = args.get("task_id")
    if not isinstance(task_id, str) or not task_id or not is_utf8(task_id):
        return
    if body.get("task_id") not in (None, task_id):
        return
    body["task_id"] = task_id
    if tool == "respond":
        request_id = args.get("request_id")
        if not isinstance(request_id, str) or not request_id or not is_utf8(request_id):
            return
        if body.get("request_id") not in (None, request_id):
            return
        body["request_id"] = request_id
    if body.get("operation_id") is not None and body.get("turn_id") is not None:
        return
    try:
        with state.read() as db:
            saved = _target(db, tool, args, body)
    except (OSError, sqlite3.Error, StateError):
        # Loss of access to the local store must not replace the original refusal.
        return
    if saved is not None and all(body.get(key) in (None, value) for key, value in saved.items()):
        body.update(saved)


def _target(db, tool, args, body):
    task_id = args["task_id"]
    try:
        task = task_row(db, task_id)
    except ToolError:
        return None
    provider = task["provider"]
    if tool == "respond":
        table = "codex_interaction" if provider == "codex" else "interaction"
        request = db.execute(f"""
            SELECT operation_id,turn_id FROM {table} WHERE task_id=? AND request_id=?
        """, (task_id, args["request_id"])).fetchone()
        return dict(request) if request is not None else None

    operation_id = body.get("operation_id")
    if body.get("code") == "request_key_conflict":
        if tool == "steer":
            saved = db.execute("SELECT operation_id FROM v025_steer WHERE task_id=? AND request_key=?",
                               (task_id, args.get("request_key"))).fetchone()
        else:
            table = "codex_operation" if provider == "codex" else "operation"
            saved = db.execute(f"""
                SELECT operation_id FROM {table} WHERE provider=? AND kind='followup' AND task_id=? AND request_key=?
            """, (provider, task_id, args.get("request_key"))).fetchone()
        if saved is None:
            return None
        operation_id = saved["operation_id"]
    elif operation_id is None:
        operation_id = task["current_operation_id"]
    operation = operation_row(db, operation_id, provider)
    if operation is None or operation["task_id"] != task_id:
        return None
    turn = turn_row(db, operation_id, provider)
    return {"operation_id": operation_id, **({"turn_id": turn["turn_id"]} if turn is not None else {})}
