"""Reduce durable native facts. Live ingestion and owner recovery use the same reducer."""

import hashlib
import json

from chancery.common import dumps, fingerprint, rpc_id
from chancery.permissions.source import native_id, source_text
from .records import (
    PHASE_FOR_WRITE, action_binding, by_action, by_scope, finish_observation, new_id, notify_due,
    pending_interaction, prompt_action, release_operation, revise, set_outcome, task_row,
    transition_action, turn_row, update_task_head,
)

USAGE_EVENTS = {"prompt_not_sent", "policy_observation_ended", "native_stop", "native_rpc_error", "late_usage_update"}


def _response_session_matches(message, session_id):
    error = message.get("error")
    fields = [message, message.get("result"), error.get("data") if isinstance(error, dict) else None]
    return all(not isinstance(part, dict) or "sessionId" not in part or part["sessionId"] == session_id
               for part in fields)


class Projection:
    def __init__(self):
        self.answer_turn = None
        self.answer_hash = None

    def apply(self, db, member, records, *, task):
        task_id = task["task_id"]
        answers, answer_attributions = {}, {}
        start_checked = set()
        self.permission_dirty = set()
        interval = json.loads(task["startup_json"]).get("progress_interval_seconds")
        track_wake = type(interval) is int and interval >= 300

        def flush_answers():
            for turn_id, chunks in answers.items():
                self._answer(db, turn_id, "".join(chunks))
            answers.clear()
            for (turn_id, connection), evidence in answer_attributions.items():
                db.execute("UPDATE turn SET outcome_json=json_set(outcome_json,'$.answer_attribution',json(?)) "
                           "WHERE turn_id=? AND connection_id=? AND json_extract(outcome_json,'$.answer_attribution') IS NULL",
                           (dumps(evidence), turn_id, connection))
            answer_attributions.clear()

        wake_usage = False
        for ordinal, record in enumerate(records):
            message = record.get("_message")
            if "_message" not in record and record.get("well_formed") and record["raw"] is not None:
                message = json.loads(record["raw"])
            ref = member.ref(record)
            disposition = None
            direction = record["direction"]
            origin = record["origin"]
            turn = None
            if record.get("turn_id"):
                turn = db.execute("SELECT * FROM turn WHERE turn_id=? AND operation_id=? AND connection_id=?",
                                  (record["turn_id"], record["operation_id"], record["connection_id"])).fetchone()

            if origin == "write_receipt":
                disposition = self._written(db, record, ref)
                flush_answers()
                if disposition == "prompt_not_sent":
                    op = record["operation_id"]
                    finish_observation(db, op, "failed", "prompt_not_written",
                                       diagnostic=self._diagnostic(record, "native_prompt_write", ref,
                                                                   record.get("error")))
            elif origin == "close_response_timeout":
                action = by_action(db, record["action_id"])
                if (action is not None and action["phase"] in {"sent","unknown"}
                        and action["attempt_no"] == record["attempt_no"]
                        and action_binding(action) == (record["operation_id"],record["turn_id"])):
                    transition_action(db, action, action["phase"], observation_end={
                        "reason": "native_close_response_timeout", "recorded_at": record["time_utc"],
                        "native_record_ref": ref, "effect": "unknown",
                    })
                    revise(db, task_id)
                    disposition = "native_close_response_timeout"
            elif origin == "native_frame_overflow":
                op = record["operation_id"]
                facts = self._diagnostic(record, origin, ref, record["overflow"])
                if op is not None:
                    finish_observation(db, op, "unknown", origin, diagnostic=facts)
                    wake_usage = True
                update_task_head(db, task_id, native_stream_error=facts)
                disposition = origin
            elif direction == "out":
                disposition = "outbound_attempt" if record.get("track") else None
            elif message is not None:
                if record.get("action_id") and "method" not in message:
                    disposition = self._close_response(db, record, ref, message)
                if turn is not None:
                    session = db.execute("SELECT native_session_id, provider FROM native_session WHERE session_key=?",
                                         (turn["session_key"],)).fetchone()
                    if "method" not in message and rpc_id(message.get("id")):
                        if turn["prompt_rpc_json"] == dumps(message["id"]):
                            flush_answers()
                            terminal = self._terminal(db, turn, session, record, ref, message)
                            disposition = terminal or disposition
                    else:
                        disposition = self._notification(db, turn, session, message, answers, record, ref, start_checked,
                                                         track_wake=track_wake)
                elif record.get("track"):
                    disposition = disposition or "initialization_response"
                elif record.get("assignment_basis") in {"ambiguous_session_update", "ambiguous_answer_update"}:
                    disposition = record["assignment_basis"]
                    if disposition == "ambiguous_answer_update":
                        window = record["receive_window"]
                        answer_attributions.setdefault((window["turn_id"], record["connection_id"]), {
                            "state": "unknown", "reason": "native_message_id_absent", "first_unassigned_native_record_ref": ref,
                        })
            if disposition == "untagged_answer_after_cancelled_prompt":
                answer_attributions.setdefault((turn["turn_id"], record["connection_id"]), {
                    "state": "limited", "reason": "previous_prompt_cancelled",
                    "limitation": "Untagged fragments follow stream order and may include trailing text from the cancelled prompt.",
                    "previous_turn_id": record["receive_window"]["previous_turn_id"], "native_record_ref": ref,
                })
            if disposition:
                wake_usage |= disposition in USAGE_EVENTS
                rpc = message.get("id") if message is not None else None
                db.execute(
                    "INSERT INTO native_event VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (task_id, record["seq"], member.first_seq, ordinal, record["connection_id"],
                     record["operation_id"], turn["turn_id"] if turn is not None else None,
                     origin, direction, dumps(rpc) if rpc_id(rpc) else None, record["time_utc"], disposition),
                )
                if disposition == "tool_call_update" and session["provider"] == "kimi":
                    db.execute("INSERT INTO permission_tool_event VALUES (?,?,?,?)",
                               (turn["turn_id"], message["params"]["update"]["toolCallId"], task_id, record["seq"]))

        flush_answers()
        return wake_usage

    def _answer(self, db, turn_id, text):
        if not text:
            return
        turn = db.execute("SELECT answer_characters FROM turn WHERE turn_id=?", (turn_id,)).fetchone()
        offset = turn["answer_characters"]
        if self.answer_turn != turn_id or self.answer_hash is None:
            self.answer_turn = turn_id
            self.answer_hash = hashlib.sha256()
            for row in db.execute("SELECT body FROM answer_chunk WHERE turn_id=? ORDER BY from_char", (turn_id,)):
                self.answer_hash.update(row["body"].encode("utf-8"))
        self.answer_hash.update(text.encode("utf-8"))
        db.execute("INSERT INTO answer_chunk VALUES (?,?,?,?)", (turn_id, offset, offset+len(text), text))
        db.execute("UPDATE turn SET answer_characters=?, answer_sha256=? WHERE turn_id=?",
                   (offset+len(text), self.answer_hash.hexdigest(), turn_id))

    @staticmethod
    def _diagnostic(record, origin, ref, error):
        return {
            "origin": origin, "operation_id": record["operation_id"], "turn_id": record["turn_id"],
            "native_record_ref": ref, "raw_error": error,
        }

    def _written(self, db, record, ref):
        action = by_action(db, record["action_id"])
        if action is None or action_binding(action) != (record["operation_id"], record["turn_id"]):
            return None
        target = json.loads(action["target_json"])
        if target.get("connection_id") != record["connection_id"] or action["attempt_no"] != record["attempt_no"]:
            return None
        status = record["write_status"]
        phase = PHASE_FOR_WRITE[status]
        transition_action(db, action, phase, write_status=status, write_ref=ref, write_error=record.get("error"))
        if action["kind"] == "prompt" and phase == "not_sent":
            return "prompt_not_sent"
        if action["kind"] != "reply":
            return "action_write_receipt"
        if phase == "sent":
            db.execute("UPDATE interaction SET state='reply_written' WHERE request_id=? AND state IN ('pending','auto_pending')",
                       (action["request_id"],))
            error = target.get("automatic_policy_error")
            if error:
                finish_observation(
                    db, action["operation_id"], "failed", "native_permission_policy",
                    diagnostic=self._diagnostic(record, "native_permission_policy", ref, error),
                )
                return "policy_observation_ended"
        elif phase == "unknown":
            db.execute("UPDATE interaction SET state='reply_unknown' WHERE request_id=? AND state='pending'",
                       (action["request_id"],))
        return "action_write_receipt"

    def _terminal(self, db, turn, session, record, ref, message):
        if not _response_session_matches(message, session["native_session_id"]):
            return "prompt_session_mismatch"
        if turn["terminal_kind"] is not None:
            return "duplicate_prompt_response"
        provider = session["provider"]
        error = message.get("error")
        result = message.get("result")
        reason = result.get("stopReason") if isinstance(result, dict) else None
        op, turn_id, task_id = turn["operation_id"], turn["turn_id"], turn["task_id"]
        current = turn_row(db, op)
        outcome = json.loads(current["outcome_json"])
        if isinstance(error, dict) and "result" not in message:
            kind, state, final = "native_rpc_error", "failed", provider == "dsh"
            diagnostic = self._diagnostic(record, "native_prompt_response", ref, error)
            reason = None
        elif isinstance(reason, str) and reason and "error" not in message:
            kind, diagnostic, final = "native_stop", None, True
            if reason == "cancelled":
                state = "cancelled"
            elif provider == "dsh":
                state = "prompt_ended"
            elif (reason == "end_turn" and current["answer_characters"]
                  and (outcome.get("answer_attribution") or {}).get("state") != "unknown"
                  and not pending_interaction(db, turn, include_conflict=True)):
                state = "completed"
            else:
                state = "needs_review"
        else:
            return "unrecognized_prompt_response"

        outcome.update(stop_reason=reason, final=final, terminal_ref=ref)
        if reason == "end_turn":
            outcome.setdefault("native_start_evidence", {"kind": "session/prompt", "native_record_ref": ref})
        db.execute("UPDATE turn SET terminal_kind=?,terminal_at=?,terminal_seq=?,outcome_json=? WHERE turn_id=?",
                   (kind, record["time_utc"], record["seq"], dumps(outcome), turn_id))
        transition_action(db, prompt_action(db, op), "confirmed",
                          receipt={"rpc_id": message["id"], "native_record_ref": ref})
        cancel = by_scope(db, f"cancel:{op}")
        if reason == "cancelled" and cancel is not None and cancel["phase"] == "sent":
            transition_action(db, cancel, "confirmed",
                              receipt={"native_record_ref": ref, "confirmed_effect": "native_prompt_cancelled"})
        db.execute("UPDATE interaction SET state='ended' WHERE turn_id=? AND state='auto_pending'", (turn_id,))
        if reason == "cancelled":
            db.execute("UPDATE interaction SET state='ended' WHERE turn_id=? AND state IN ('pending','conflict')", (turn_id,))
        set_outcome(db, op, state=state, diagnostic=diagnostic, observation_end_basis=None,
                    limitation=None, last_recorded_state=None)
        release_operation(db, task_id, op)
        notify_due(db, op, "native_terminal", ref)
        return kind

    def _close_response(self, db, record, ref, message):
        action = by_action(db, record["action_id"])
        if action is None or action["kind"] != "close" or action["phase"] not in {"attempting", "sent", "unknown"}:
            return None
        target = json.loads(action["target_json"])
        op, turn = action_binding(action)
        if (not rpc_id(message.get("id")) or dumps(target.get("rpc_id")) != dumps(message["id"])
                or target.get("connection_id") != record["connection_id"]
                or (op, turn) != (record["operation_id"], record["turn_id"])):
            return None
        if not _response_session_matches(message, target["native_session_id"]):
            return "close_session_mismatch"
        error = message.get("error")
        closed = isinstance(message.get("result"), dict) and "error" not in message
        if not closed and not isinstance(error, dict):
            return "unrecognized_close_response"
        receipt = {"rpc_id": message["id"], "native_record_ref": ref, "native_session_closed": closed}
        if error is not None:
            receipt["raw_error"] = error
            data = error.get("data")
            receipt["native_rejected_without_effect"] = isinstance(data, dict) and data.get("session_still_usable") is True
        transition_action(db, action, "confirmed", receipt=receipt)
        task = task_row(db, action["task_id"])
        if task["current_operation_id"] == op and closed:
            update_task_head(db, task["task_id"], native_session_closed=True)
        return "native_session_close_response"

    @staticmethod
    def _notification_start(db, turn, provider, record, ref, checked, kind, *, message_id=None):
        turn_id = turn["turn_id"]
        if turn_id in checked or not record.get("prompt_written_before_receive"):
            return
        if provider == "kimi" and turn["session_prompt_seq"] > 1:
            window = record.get("receive_window") or {}
            # ACP cannot identify a late untagged fragment or callback by its order alone.
            if not rpc_id(message_id) or record.get("startup_replay_message_id"):
                return
            previous_stop = window.get("previous_stop_reason")
            if window.get("previous_turn_id") is None:
                # A resumed connection has a new receive window, while its prior turn is durable.
                previous = json.loads(turn["native_binding_json"]).get("previous_turn_id")
                original = db.execute("SELECT outcome_json FROM turn WHERE turn_id=? AND session_key=? "
                                      "AND terminal_kind='native_stop'", (previous, turn["session_key"])).fetchone()
                previous_stop = json.loads(original["outcome_json"]).get("stop_reason") if original is not None else None
            if previous_stop != "end_turn":
                return
        checked.add(turn_id)
        evidence = {"kind": kind, "native_record_ref": ref}
        db.execute("UPDATE turn SET outcome_json=json_set(outcome_json,'$.native_start_evidence',json(?)) "
                   "WHERE turn_id=? AND json_extract(outcome_json,'$.native_start_evidence') IS NULL",
                   (dumps(evidence), turn_id))

    @staticmethod
    def _wake_activity(db, turn, record, phase, update=None):
        if (not record.get("prompt_written_before_receive")
                or record.get("assignment_limitation") == "previous_prompt_cancelled"):
            return False
        previous = json.loads(turn["outcome_json"]).get("wake_activity") or {}
        tools = set(previous.get("running_tools", ()))
        if update is not None:
            ident, status = update.get("toolCallId"), update.get("status")
            if status == "in_progress":
                tools.add(ident)
            elif status in ("completed", "failed", "pending"):
                tools.discard(ident)
        activity = {"seq": record["seq"], "stamp": record["time_utc"],
                    "phase": phase, "running_tools": sorted(tools)}
        return bool(db.execute("""
            UPDATE turn SET outcome_json=json_set(outcome_json,'$.wake_activity',json(?))
            WHERE turn_id=? AND terminal_kind IS NULL AND EXISTS (
                SELECT 1 FROM task WHERE task_id=turn.task_id AND active_operation_id=turn.operation_id
            )
        """, (dumps(activity), turn["turn_id"])).rowcount)

    def _notification(self, db, turn, session, message, answers, record, ref, checked, *, track_wake):
        method, params = message.get("method"), message.get("params")
        if not isinstance(params, dict) or params.get("sessionId") != session["native_session_id"]:
            return
        update = params.get("update")
        provider = session["provider"]
        if method == "session/update" and isinstance(update, dict):
            kind = update.get("sessionUpdate")
            if provider == "kimi" and kind == "usage_update":
                disposition = self._usage_update(db, turn, update)
                if track_wake and disposition and turn["terminal_kind"] is None:
                    self._wake_activity(db, turn, record, "other")
                return disposition
            if turn["terminal_kind"] is not None:
                if kind == "agent_message_chunk" and rpc_id(update.get("messageId")):
                    # Remember which original window saw the ID even after its
                    # answer was sealed so later fragments cannot open a new turn.
                    self._belongs_to_turn(db, turn, update)
                    return "late_answer_update"
                return
            if kind == "agent_message_chunk":
                content = update.get("content")
                if (isinstance(content, dict) and content.get("type") == "text"
                        and isinstance(content.get("text"), str) and self._belongs_to_turn(db, turn, update)):
                    answers.setdefault(turn["turn_id"], []).append(content["text"])
                    if content["text"]:
                        self._notification_start(db, turn, provider, record, ref, checked, kind,
                                                 message_id=update.get("messageId"))
                        if track_wake:
                            self._wake_activity(db, turn, record, "model")
                    if content["text"] and record.get("assignment_limitation") == "previous_prompt_cancelled":
                        return "untagged_answer_after_cancelled_prompt"
            elif kind in {"tool_call", "tool_call_update"}:
                if not isinstance(tool_id := update.get("toolCallId"), str) or not tool_id:
                    return
                self._notification_start(db, turn, provider, record, ref, checked, kind)
                if track_wake:
                    self._wake_activity(db, turn, record, "other", update)
                if provider == "kimi":
                    self._invalidate_reviews(db, turn["turn_id"], tool_id)
                    if kind == "tool_call_update" and update.get("status") in ("completed", "failed"):
                        self._confirm_interaction(db, turn, tool_id, ref)
                return "tool_call_update"
            elif track_wake and kind == "agent_thought_chunk":
                if self._wake_activity(db, turn, record, "model"):
                    self._notification_start(db, turn, provider, record, ref, checked, kind)
            elif track_wake and kind == "plan":
                self._wake_activity(db, turn, record, "other")
            return
        if turn["terminal_kind"] is None and native_id(message.get("id")) and method in {
            "session/request_permission", "elicitation/create"
        }:
            if provider == "dsh" and method != "session/request_permission":
                return
            disposition = self._interaction(db, turn, provider, method, params, message["id"], ref)
            if disposition == "interaction_request":
                self._notification_start(db, turn, provider, record, ref, checked, method)
            return disposition

    @staticmethod
    def _usage_update(db, turn, update):
        outcome = json.loads(turn["outcome_json"])
        seen = fingerprint(update)
        if outcome.get("last_usage_update") == seen:
            return
        outcome["last_usage_update"] = seen
        db.execute("UPDATE turn SET outcome_json=? WHERE turn_id=?", (dumps(outcome), turn["turn_id"]))
        if turn["terminal_kind"]:
            notify_due(db, turn["operation_id"], "native_terminal", newer=True)
            return "late_usage_update"

    @staticmethod
    def _belongs_to_turn(db, turn, update):
        msg_id = update.get("messageId")
        if not rpc_id(msg_id):
            return True
        current = turn_row(db, turn["operation_id"])
        outcome = json.loads(current["outcome_json"])
        seen = outcome.get("message_ids", [])
        if msg_id in seen:
            return True
        older = db.execute(
            "SELECT 1 FROM turn t JOIN json_each(t.outcome_json,'$.message_ids') AS msg "
            "WHERE t.session_key=? AND t.session_prompt_seq<? AND msg.value=? LIMIT 1",
            (turn["session_key"], turn["session_prompt_seq"], msg_id),
        ).fetchone()
        if older:
            return False
        outcome["message_ids"] = [*seen, msg_id]
        db.execute("UPDATE turn SET outcome_json=? WHERE turn_id=?", (dumps(outcome), turn["turn_id"]))
        return True

    def _invalidate_reviews(self, db, turn_id, tool_id):
        result = db.execute(
            "UPDATE interaction SET generation=generation+1 WHERE turn_id=? AND state='pending' "
            "AND json_extract(review_json,'$.kind')='permission' "
            "AND json_extract(review_json,'$.tool_call_id')=? RETURNING request_id",
            (turn_id, tool_id),
        )
        self.permission_dirty.update(row["request_id"] for row in result)

    @staticmethod
    def _confirm_interaction(db, turn, tool_id, ref):
        # A matching tool result is affirmative evidence only if the tool
        # identifies one callback and a bound reply was already written.
        rows = db.execute(
            "SELECT * FROM interaction WHERE turn_id=? AND json_extract(review_json,'$.tool_call_id')=?",
            (turn["turn_id"], tool_id),
        ).fetchall()
        if len(rows) != 1 or rows[0]["state"] != "reply_written":
            return
        action = by_scope(db, f"reply:{turn['operation_id']}:{rows[0]['request_id']}")
        if action is None or action["phase"] != "sent":
            return
        target = json.loads(action["target_json"])
        evidence = json.loads(action["receipt_json"] or "{}").get("write_ref")
        if (target.get("connection_id") != turn["connection_id"] or not evidence or evidence["seq"] >= ref["seq"]):
            return
        transition_action(db, action, "confirmed", receipt={
            "rpc_id": json.loads(rows[0]["native_rpc_json"]), "native_record_ref": ref,
            "confirmed_effect": "native_interaction_answered",
        })
        db.execute("UPDATE interaction SET state='confirmed' WHERE request_id=?", (rows[0]["request_id"],))

    def _interaction(self, db, turn, provider, method, params, native_id, ref):
        tool = params.get("toolCall")
        tool = tool if isinstance(tool, dict) else {}
        question = method == "elicitation/create" or tool.get("title") == "AskUserQuestion"
        kind = "question" if question else "permission"
        native_id_json = dumps(native_id)
        old = db.execute("SELECT * FROM interaction WHERE turn_id=? AND native_rpc_json=?",
                         (turn["turn_id"], native_id_json)).fetchone()
        if old:
            review = json.loads(old["review_json"])
            if old["method"] == method and source_text(review["params"]) == source_text(params):
                return "duplicate_interaction_request"
            original = review["native_record_ref"]
            db.execute("UPDATE interaction SET state='conflict',generation=generation+1 WHERE request_id=?",
                       (old["request_id"],))
            set_outcome(db, turn["operation_id"], diagnostic={
                "origin": "native_callback_conflict", "operation_id": turn["operation_id"],
                "turn_id": turn["turn_id"], "request_id": old["request_id"], "native_request_id": native_id,
                "original_native_record_ref": original, "native_record_ref": ref,
                "raw_error": {"reason": "native_request_id_reused_for_different_callback"},
            })
            return "conflicting_interaction_request"
        request_id = new_id()
        tool_id = tool.get("toolCallId") if method != "elicitation/create" else params.get("toolCallId")
        tool_id = tool_id if isinstance(tool_id, str) and tool_id else None
        needs_review = provider == "kimi" and kind == "permission"
        if needs_review and tool_id is not None:
            self._invalidate_reviews(db, turn["turn_id"], tool_id)
        db.execute(
            "INSERT INTO interaction VALUES (?,?,?,?,?,?,1,?,?)",
            (request_id, turn["task_id"], turn["operation_id"], turn["turn_id"], native_id_json, method,
             source_text({"kind": kind, "params": params, "tool_call_id": tool_id, "native_record_ref": ref}),
             "pending" if provider == "kimi" else "auto_pending"),
        )
        if needs_review:
            self.permission_dirty.add(request_id)
        return "interaction_request"
