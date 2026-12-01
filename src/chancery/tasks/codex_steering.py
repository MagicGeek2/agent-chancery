"""Persist keyed steering and reconcile it with evidence from its original turn."""

import json

from chancery.common import ToolError, dumps, rpc_id, utc_now
from chancery.state.codex_extension import evidence_ref
from chancery.state.codex_payload import decode_payload
from .records import new_id
from .recovery import NATIVE_RECOVERY_EXHAUSTED, NATIVE_RECOVERY_UNAVAILABLE, NATIVE_RECOVERY_UNVERIFIED


_RECHECK_STATES = ("send_unknown", "accepted", "rejected")
_EVIDENCE_ORDER = ("send_unknown", "not_written", "rejected", "accepted", "in_turn")
_MESSAGES = {
    "not_written": "The steering request did not reach Codex.",
    "send_unknown": "It is unconfirmed whether the steering request entered the original Codex turn. Check the original request key without resending.",
    "rejected": "Codex explicitly rejected the steering request.",
    "accepted": "Codex acknowledged the steering request. Entry into the original turn is still unconfirmed.",
    "in_turn": "A matching user message was recorded in the original Codex turn.",
}


def lookup(db, key, fingerprint):
    row = db.execute("SELECT * FROM v025_steer WHERE request_key=?", (key,)).fetchone()
    if row is not None and row["fingerprint"] != fingerprint:
        raise ToolError("request_key_conflict", "Request key is already bound to other inputs",
                        provider="codex", request_key=key)
    return row


def admit(db, turn, key, fingerprint, instruction, *, connection, epoch):
    stamp = utc_now()
    return db.execute("""
        INSERT INTO v025_steer(steer_id,request_key,fingerprint,task_id,operation_id,turn_id,thread_id,native_turn_id,
          connection_id,owner_epoch,client_user_message_id,instruction,state,created_at,updated_at)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'send_unknown',?,?) RETURNING *
    """, (new_id(), key, fingerprint, turn["task_id"], turn["operation_id"], turn["turn_id"],
          turn["thread_id"], turn["native_turn_id"], connection, epoch, new_id(), instruction, stamp, stamp)).fetchone()


def not_active(task_id, turn, *, operation_id=None):
    fields = {"task_id": task_id}
    if turn is not None:
        fields.update(operation_id=turn["operation_id"], turn_id=turn["turn_id"])
    elif operation_id is not None:
        fields["operation_id"] = operation_id
    if turn is not None and turn["terminal_kind"] is not None:
        return ToolError("turn_not_active", "The original turn ended. Use followup to open a new turn.",
                        hint="followup", **fields)
    return ToolError("turn_not_active", "No active Codex writer is verified for this turn. Check status and actions.",
                    hint="status", **fields)


def receipt(row, replayed):
    return {**public_status(row), **{key: row[key] for key in ("task_id", "operation_id", "turn_id", "request_key")},
            "replayed": replayed}


def public_status(row):
    state = row["state"]
    out = {"steer_id": row["steer_id"], "state": state, "message": _MESSAGES[state]}
    if any(proof.get("conflict") for proof in json.loads(row["evidence_json"])):
        out.update(evidence_conflict=True,
                   message="Codex reported conflicting evidence for this steering request. Do not resend it.")
    return out


def rows(db, task_id, turn_id=None):
    if turn_id is not None:
        return db.execute("SELECT * FROM v025_steer WHERE task_id=? AND turn_id=? ORDER BY created_at,steer_id",
                          (task_id, turn_id)).fetchall()
    return db.execute("SELECT * FROM v025_steer WHERE task_id=? ORDER BY created_at,steer_id", (task_id,)).fetchall()


def pending_turns(db, task_id=None, turn_id=None):
    return db.execute("""
        SELECT r.* FROM codex_task_turn r JOIN codex_operation o USING(operation_id)
        WHERE (:task IS NULL OR r.task_id=:task)
          AND NOT (json_extract(o.outcome_json,'$.state')='failed' AND
                   coalesce(json_extract(o.outcome_json,'$.diagnostic.code'),'')=:refused)
          AND coalesce(json_extract(o.outcome_json,'$.observation_end_basis.local_end.reason'),'')
              NOT IN (:exhausted,:unverified)
          AND (:turn IS NULL OR r.turn_id=:turn) AND EXISTS (
            SELECT 1 FROM v025_steer s WHERE s.turn_id=r.turn_id
              AND s.state IN (SELECT value FROM json_each(:states))
              AND (r.terminal_kind IS NULL OR NOT EXISTS (
                SELECT 1 FROM json_each(s.evidence_json) WHERE json_extract(value,'$.kind')='terminal_history_checked'
              )))
    """, {"task": task_id, "turn": turn_id, "states": dumps(_RECHECK_STATES),
          "refused": NATIVE_RECOVERY_UNAVAILABLE,
          "exhausted": NATIVE_RECOVERY_EXHAUSTED, "unverified": NATIVE_RECOVERY_UNVERIFIED}).fetchall()


def recover_unwritten(db, task_id, epoch):
    """Prepare original intents with no recorded first-byte authorization."""
    unissued = db.execute("""
        SELECT steer_id,evidence_json FROM v025_steer s
        WHERE task_id=? AND owner_epoch<? AND state='send_unknown'
          AND NOT EXISTS (
            SELECT 1 FROM json_each(s.evidence_json) WHERE json_extract(value,'$.kind')='write_intent'
          )
    """, (task_id, epoch))
    proof = {"kind": "recovered_unwritten", "owner_epoch": epoch}
    prepared = []
    for row in unissued:
        # The original owner could not pass the first-byte guard without the
        # committed wire intent. The current owner holds the original lock.
        evidence = json.loads(row["evidence_json"])
        if proof not in evidence:
            prepared.append((dumps([*evidence, proof]), row["steer_id"], row["evidence_json"]))
    return prepared


def save_unwritten_batch(db, epoch, batch):
    stamp = utc_now()
    db.executemany("""
        UPDATE v025_steer SET state='not_written',evidence_json=?,updated_at=?
        WHERE steer_id=? AND evidence_json=? AND owner_epoch<? AND state='send_unknown'
    """, ((evidence, stamp, steer_id, previous, epoch) for evidence, steer_id, previous in batch))


def _merge(old, proof, state):
    if state is None or state == old:
        return old, proof
    if old != "send_unknown" and {old, state} != {"accepted", "in_turn"}:
        proof = {**proof, "conflict": True}
    return max((old, state), key=_EVIDENCE_ORDER.index), proof


def _save(db, row, state, evidence):
    db.execute("UPDATE v025_steer SET state=?,evidence_json=?,updated_at=? WHERE steer_id=?",
               (state, dumps(evidence), utc_now(), row["steer_id"]))


def save(db, row, proof, state=None):
    evidence = json.loads(row["evidence_json"])
    if proof not in evidence:
        new, proof = _merge(row["state"], proof, state)
        if proof not in evidence:
            _save(db, row, new, [*evidence, proof])
            return proof.get("conflict", False)
    return False


def _rejection(error, native_turn_id):
    if not isinstance(error, dict) or type(error.get("code")) is not int or error["code"] != -32600:
        return None
    message = error.get("message")
    if message == "no active turn to steer":
        return "no_active_turn"
    if isinstance(message, str):
        prefix = f"expected active turn id {native_turn_id} but found "
        if message.startswith(prefix):
            active = message.removeprefix(prefix)
            if active and active != native_turn_id and len(active.split()) == 1 and active == active.strip():
                return "active_turn_mismatch"
    info = error.get("codexErrorInfo")
    if isinstance(info, dict) and isinstance(details := info.get("activeTurnNotSteerable"), dict):
        if isinstance(turn_kind := details.get("turnKind"), str) and turn_kind:
            return "active_turn_not_steerable"
    return None


def _rpc_proof(row, frame, ref):
    proof = {"kind": "rpc_reply", "native_record_ref": ref, "state": "unknown"}
    if "error" not in frame and isinstance(result := frame.get("result"), dict):
        if result.get("turnId") == row["native_turn_id"]:
            proof["state"] = "accepted"
    elif "result" not in frame and (reason := _rejection(frame.get("error"), row["native_turn_id"])):
        proof.update(state="rejected", rejection=reason)
    return proof


def _reply_state(proof):
    return proof["state"] if proof["state"] != "unknown" else None


def _task_filter(task_ids, column):
    if task_ids is None:
        return "", ()
    return f" AND {column} IN (SELECT value FROM json_each(?))", (dumps(task_ids),)


def legacy_rejections(db, task_ids=None):
    where, args = _task_filter(task_ids, "s.task_id")
    return db.execute("""
        SELECT * FROM v025_steer s WHERE EXISTS (
            SELECT 1 FROM json_each(s.evidence_json)
            WHERE json_extract(value,'$.kind')='rpc_reply' AND json_extract(value,'$.state')='rejected'
              AND json_extract(value,'$.rejection') IS NULL
        )
    """ + where, args)


def turns_with_unprojected_conflicts(db, task_ids=None):
    where, args = _task_filter(task_ids, "t.task_id")
    return db.execute("""
        SELECT t.* FROM codex_task_turn t
        WHERE (json_type(t.outcome_json,'$.steer_fallback_ref')='object'
            OR (json_extract(t.outcome_json,'$.final')=1
                AND json_array_length(t.outcome_json,'$.earlier_final_answers')>0))
          AND EXISTS (SELECT 1 FROM v025_steer s, json_each(s.evidence_json) proof
                      WHERE s.turn_id=t.turn_id AND json_extract(proof.value,'$.conflict')=1)
    """ + where, args)


def needs_projection_repair(db, task_ids=None):
    return (legacy_rejections(db, task_ids).fetchone() is not None
            or turns_with_unprojected_conflicts(db, task_ids).fetchone() is not None)


def repair_tasks(db):
    tasks = {row["task_id"] for row in legacy_rejections(db)}
    tasks.update(row["task_id"] for row in turns_with_unprojected_conflicts(db))
    return tasks


def repair_legacy_rejections(state, task_ids=None, *, timeout=None):
    # Earlier candidates treated every negative RPC code as a refusal. Recover
    # the original receipt and replay its evidence without sending any input.
    with state.read() as snapshot:
        for row in legacy_rejections(snapshot, task_ids):
            previous = row["evidence_json"]
            repaired, evidence = _reconciled_legacy_evidence(snapshot, row, json.loads(previous))
            packed = dumps(evidence)
            with state.write(timeout=timeout) as db:
                db.execute("""
                    UPDATE v025_steer SET state=?,evidence_json=?,updated_at=?
                    WHERE steer_id=? AND state=? AND evidence_json=?
                """, (repaired, packed, utc_now(), row["steer_id"], row["state"], previous))


def _legacy_rejection(proof):
    return proof["kind"] == "rpc_reply" and proof["state"] == "rejected" and proof.get("rejection") is None


def _reconciled_legacy_evidence(db, row, proofs):
    state, evidence = "send_unknown", []
    for proof in proofs:
        proof.pop("conflict", None)
        kind = proof["kind"]
        observed = None
        if kind == "rpc_reply":
            if _legacy_rejection(proof):
                ref = proof["native_record_ref"]
                source = db.execute("""
                    SELECT * FROM codex_evidence WHERE event_id=? AND task_id=? AND turn_id=?
                      AND connection_id=? AND owner_epoch=? AND kind='native_record'
                """, (ref["event_id"], row["task_id"], row["turn_id"], row["connection_id"], row["owner_epoch"])).fetchone()
                proof["state"] = "unknown"
                if source is not None and evidence_ref(source) == ref and (payload := decode_payload(db, source)) is not None:
                    raw = json.loads(payload)
                    if (raw.get("method"), raw.get("direction"), raw.get("steer_id")) == (
                        "turn/steer", "in", row["steer_id"],
                    ):
                        proof = _rpc_proof(row, raw["frame"], ref)
            observed = _reply_state(proof)
        elif kind in {"native_item", "history_item"}:
            observed = "in_turn"
        elif kind in {"recovered_unwritten", "local_not_written"} or (
            kind == "write_receipt" and proof.get("write_status") == "not_written"
        ):
            observed = "not_written"
        state, proof = _merge(state, proof, observed)
        if proof not in evidence:
            evidence.append(proof)
    return state, evidence


def receipt_view(db, row):
    proofs = json.loads(row["evidence_json"])
    if any(_legacy_rejection(proof) for proof in proofs):
        state, evidence = _reconciled_legacy_evidence(db, row, proofs)
        return {**dict(row), "state": state, "evidence_json": dumps(evidence)}
    return row


def has_conflicting_evidence(db, task_id, turn_id):
    for row in rows(db, task_id, turn_id):
        proofs = json.loads(row["evidence_json"])
        if any(_legacy_rejection(proof) for proof in proofs):
            _, proofs = _reconciled_legacy_evidence(db, row, proofs)
        if any(proof.get("conflict") for proof in proofs):
            return True
    return False


def record_rpc(db, turn, source, raw):
    row = db.execute("SELECT * FROM v025_steer WHERE steer_id=?", (raw.get("steer_id"),)).fetchone()
    if row is None or (row["turn_id"], row["connection_id"], row["owner_epoch"], row["native_turn_id"]) != (
        turn["turn_id"], source["connection_id"], source["owner_epoch"], raw.get("native_turn_id"),
    ):
        return
    frame, direction = raw["frame"], raw["direction"]
    ref = evidence_ref(source)
    if direction == "out":
        params = frame.get("params", {})
        if (params.get("threadId"), params.get("expectedTurnId"), params.get("clientUserMessageId")) == (
            row["thread_id"], row["native_turn_id"], row["client_user_message_id"],
        ) and rpc_id(frame.get("id")):
            save(db, row, {"kind": "write_intent", "rpc_id": frame["id"], "native_record_ref": ref})
        return
    if direction == "local":
        status = frame.get("write_status")
        if status in ("written", "not_written", "unknown"):
            return save(db, row, {"kind": "write_receipt", "write_status": status, "native_record_ref": ref},
                        "not_written" if status == "not_written" else None)
        return
    ident = frame.get("id")
    if not rpc_id(ident) or not any(
        item.get("kind") == "write_intent" and type(item.get("rpc_id")) is type(ident) and item["rpc_id"] == ident
        for item in json.loads(row["evidence_json"])
    ):
        return
    proof = _rpc_proof(row, frame, ref)
    return save(db, row, proof, _reply_state(proof))


def record_item(db, turn, source, item, *, history=False):
    from chancery.native.codex.history import text_id

    if item.get("type") != "userMessage" or not text_id(item.get("clientId")) or not text_id(item.get("id")):
        return
    row = db.execute("SELECT * FROM v025_steer WHERE turn_id=? AND client_user_message_id=?",
                     (turn["turn_id"], item["clientId"])).fetchone()
    if row is not None and (row["thread_id"], row["native_turn_id"]) == (turn["thread_id"], turn["native_turn_id"]):
        return save(db, row, {"kind": "history_item" if history else "native_item", "item_id": item["id"],
                              "native_record_ref": evidence_ref(source)}, "in_turn")


def record_history(db, turn, source, raw, event):
    frame = raw.get("frame", {})
    result = frame.get("result")
    if (raw.get("direction") != "in" or raw.get("method") != "thread/items/list"
            or raw.get("thread_id") != turn["thread_id"] or raw.get("native_turn_id") != turn["native_turn_id"]
            or not isinstance(result, dict)):
        return
    if event["kind"] == "steer_history_checked":
        if turn["terminal_kind"] is not None:
            for row in rows(db, turn["task_id"], turn["turn_id"]):
                if row["state"] in _RECHECK_STATES:
                    save(db, row, {"kind": "terminal_history_checked", "native_record_ref": evidence_ref(source)})
        return
    for entry in result.get("data", []):
        item = entry.get("item", {})
        if entry.get("turnId") == turn["native_turn_id"] and item.get("id") == event["item_id"]:
            return record_item(db, turn, source, item, history=True)


def states(db, task_id, turn_id):
    return {
        row["client_user_message_id"]: (
            "conflict" if any(proof.get("conflict") for proof in json.loads(row["evidence_json"])) else row["state"]
        ) for row in rows(db, task_id, turn_id)
    }


def public_actions(db, task_id):
    return [{**public_status(row), **{key: row[key] for key in (
        "task_id", "operation_id", "turn_id", "native_turn_id", "request_key",
    )}, "evidence": json.loads(row["evidence_json"])}
            for row in (receipt_view(db, saved) for saved in rows(db, task_id))]


def earlier_answers(db, task_id):
    result = []
    for turn in db.execute("SELECT turn_id,native_turn_id,outcome_json FROM codex_task_turn WHERE task_id=? "
                           "ORDER BY session_prompt_seq", (task_id,)):
        for item in json.loads(turn["outcome_json"]).get("earlier_final_answers", ()):
            data = {"turn_id": turn["turn_id"], **item}
            ref = item["native_record_ref"]
            row = db.execute("SELECT * FROM codex_evidence WHERE task_id=? AND event_id=? AND kind='native_record'",
                             (task_id, ref["event_id"])).fetchone()
            if row is not None and evidence_ref(row) == ref and (payload := decode_payload(db, row)) is not None:
                raw = json.loads(payload)
                for entry in raw.get("frame", {}).get("result", {}).get("data", []):
                    native = entry.get("item", {})
                    if ((entry.get("turnId"), native.get("id"), native.get("phase")) ==
                        (turn["native_turn_id"], item["item_id"], "final_answer") and isinstance(native.get("text"), str)):
                        data["text"] = native["text"]
                        complete = bool(native["text"].strip())
                        data["answer_attribution"] = ({
                            "state": "verified_final", "complete": True, "final_separated": True, "native_record_ref": ref,
                        } if complete else {"state": "unseparated", "complete": False, "final_separated": False,
                                            "reason": "native_final_answer_blank", "native_record_ref": ref})
                        break
            result.append(data)
    return result
