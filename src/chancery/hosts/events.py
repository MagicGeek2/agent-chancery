"""Collect reminder events from committed task and native evidence."""

import json

from chancery.common import dumps, fingerprint

REF_FIELDS = ("task_id", "operation_id", "turn_id")
READ_TOOLS = ("status", "wait", "result")
ARM_TOOLS = ("dispatch", "followup", "respond")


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


def candidates(db, subscription, *, include_unconfirmed_replies=False, include_observed_at=False):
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
    start = {"native_start_evidence": turn.get("native_start_evidence")}
    if row["terminal_kind"]:
        yield "completed", str(row["terminal_seq"]), {
            **binding, "event": "completed", "state": operation["state"], "prompt_terminal": True,
            "terminal_kind": row["terminal_kind"], "stop_reason": turn.get("stop_reason"),
            "final": bool(turn.get("final")), **start,
            **({"observed_at": row["terminal_at"]} if include_observed_at else {}),
        }
        return
    if basis := operation.get("observation_end_basis"):
        yield "observation_ended", fingerprint(basis), {
            **binding, "event": "observation_ended", "state": operation["state"], "prompt_terminal": False,
            "observation_ended": True, "observation_end_basis": basis, **start,
            **({"observed_at": (basis.get("local_end") or {}).get("recorded_at")} if include_observed_at else {}),
        }
        return
    if row["turn_id"] is None or row["provider"] == "dsh":
        return
    if codex and db.execute("SELECT 1 FROM codex_task WHERE task_id=? AND consumed_seq IS NOT durable_seq",
                            (task,)).fetchone():
        return
    interactions = "codex_interaction" if codex else "interaction"
    for request in db.execute(f"""
        SELECT request_id,generation,review_json FROM {interactions} WHERE turn_id=?
          AND (state='pending' OR (? AND state IN ('reply_written','reply_unknown')))
        """, (row["turn_id"], include_unconfirmed_replies)):
        review = json.loads(request["review_json"])
        yield interaction_event(binding, request["request_id"], request["generation"], kind=review["kind"],
                                **({"blocking": False} if review.get("blocking") is False else {}), **start)


def event_table(db, ticket):
    return ("codex_host_event" if db.execute("SELECT 1 FROM codex_host_subscription WHERE ticket=?", (ticket,)).fetchone()
            is not None else "host_event")


def save(db, ticket, events):
    table = event_table(db, ticket)
    for key, revision, item in events:
        public = {field: value for field, value in item.items() if field != "permission"}
        db.execute(f"INSERT OR IGNORE INTO {table}(ticket,event_key,event_revision,orig_ref_json,observed_json)"
                   " VALUES(?,?,?,?,?)",
                   (ticket, key, revision, dumps(ref(item)), dumps(public)))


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


def matches_read(item, body, tool, *, allow_final_growth=False):
    if ref(item) != ref(body) or body.get("unchanged"):
        return False
    if item["event"] == "completed":
        final_matches = body.get("final") is item["final"] or (
            allow_final_growth and item["final"] is False and body.get("final") is True
        )
        if body.get("prompt_terminal") is True:
            return (body.get("terminal_kind") == item["terminal_kind"] and final_matches
                    and "stop_reason" in body and body["stop_reason"] == item["stop_reason"])
        return (tool == "result" and body.get("source") == "answer" and final_matches
                and body.get("state") == item["state"])
    if item["event"] == "observation_ended":
        return (body.get("prompt_terminal") is False
                and body.get("observation_end_basis") == item["observation_end_basis"])
    return False
