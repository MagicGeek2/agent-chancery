"""Reduce durable native facts. Live ingestion and owner recovery use the same reducer."""

from datetime import datetime
import hashlib
import json

from chancery.common import dumps, fingerprint, rpc_id
from chancery.native.agy import ENDPOINT_WARNING_LIMIT, endpoint_warning, is_unsupported_model_error
from chancery.permissions.review import PENDING_REVIEW
from chancery.permissions.source import native_id, source_text
from chancery.state.v026 import OperationRef
from chancery.text import commentary_excerpt
from chancery.usage.native import agy_prompt_usage
from .records import (
    PHASE_FOR_WRITE, action_binding, answer_attribution, by_action, by_scope, finish_observation, new_id, notify_due,
    pending_interaction, prompt_action, release_operation, revise, set_outcome, task_row,
    transition_action, turn_row, update_task_head,
)

USAGE_EVENTS = {"prompt_not_sent", "policy_observation_ended", "native_stop", "native_rpc_error", "late_usage_update"}
BLOCKING_ACP_METHODS = {"session/request_permission", "elicitation/create"}


def blocking_request(db, turn, candidate):
    """Find a fresh manual request with no other known executing tool."""
    requests = []
    for row in db.execute("SELECT * FROM interaction WHERE turn_id=? AND state='pending' ORDER BY rowid DESC",
                          (turn["turn_id"],)):
        review = json.loads(row["review_json"])
        if (row["method"] not in BLOCKING_ACP_METHODS or review.get("kind") not in ("permission", "question")
                or review.get("blocking", review.get("params", {}).get("isBlocking", True)) is not True):
            continue
        requests.append((row, review))
    # A different tool blocked by a native request is still blocked while
    # its review is being materialized. Check review readiness for the
    # candidate itself, independently of the other blocked tools.
    running = (json.loads(turn["outcome_json"]).get("wake_activity") or {}).get("running_tools", ())
    if set(running) - {review.get("tool_call_id") for _, review in requests}:
        return None
    for row, review in requests:
        if review["native_record_ref"]["seq"] != candidate:
            continue
        approval = review.get("permission_review") or {}
        if review["kind"] == "permission" and (not approval or approval.get("reason") in PENDING_REVIEW
                                               or review.get("review_generation") != row["generation"]):
            return None
        return row, review["kind"]


def _response_session_matches(message, session_id):
    error = message.get("error")
    fields = [message, message.get("result"), error, error.get("data") if isinstance(error, dict) else None]
    return all(not isinstance(part, dict) or "sessionId" not in part or part["sessionId"] == session_id
               for part in fields)


def read_agy_working_mode(state, *, session_id, home, workspace):
    """Read the verified mode attached to the last prompt of this session."""
    with state.read() as db:
        row = db.execute("""
            SELECT t.native_binding_json, p.phase
            FROM native_session s JOIN task k USING (task_id,provider)
            JOIN turn t USING (task_id,session_key)
            JOIN action p ON (p.task_id,p.operation_id,p.turn_id)=(t.task_id,t.operation_id,t.turn_id)
              AND p.kind='prompt' AND p.scope_key='prompt:' || t.operation_id
            WHERE s.provider='agy' AND s.home_ref=? AND s.native_session_id=? AND k.workspace=?
              AND p.phase <> 'not_sent'
            ORDER BY t.session_prompt_seq DESC LIMIT 1
        """, (home, session_id, workspace)).fetchone()
    if row is None or row["phase"] not in {"sent", "confirmed"}:
        return None
    head = json.loads(row["native_binding_json"]).get("configuration_head") or {}
    saved = head.get("configuration") or {}
    if saved.get("session_id") != session_id or not isinstance(mode := saved.get("mode"), str) or not mode:
        return None
    options = saved.get("config_options")
    observed = [item.get("currentValue") for item in options
                if isinstance(item, dict) and item.get("id") == "mode"] if isinstance(options, list) else []
    return mode if observed == [mode] else None


class Projection:
    def __init__(self, evidence_store=None, state_root_id=None):
        self.answer_hashes = {}
        self.evidence_store = evidence_store
        self.state_root_id = state_root_id

    @staticmethod
    def _answer_prefix(db, turn_id):
        checksum = hashlib.sha256()
        for row in db.execute("SELECT body FROM answer_chunk WHERE turn_id=? ORDER BY from_char", (turn_id,)):
            checksum.update(row["body"].encode("utf-8"))
        return checksum

    def prepare_answers(self, state, records):
        turns = {row["turn_id"] for row in records if row["direction"] == "in" and row.get("turn_id")}
        missing = turns - self.answer_hashes.keys()
        if not missing:
            return
        # The task owner is the only publisher of these answer chunks. Read
        # a previously saved prefix without using the root's writer slot.
        hashes = {turn: self.answer_hashes[turn] for turn in turns - missing}
        with state.read() as db:
            hashes.update((turn, self._answer_prefix(db, turn)) for turn in missing)
        self.answer_hashes = hashes

    def apply(self, db, member, records, *, task):
        task_id = task["task_id"]
        answers, answer_attributions = {}, {}
        start_checked = set()
        self.permission_dirty = set()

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
                    if self.evidence_store is not None:
                        operation = OperationRef(task["provider"], task_id, action["operation_id"])
                        self._record_close(db, operation, action, record, ref, "unconfirmed")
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
                        disposition = self._notification(db, turn, session, message, answers, record, ref, start_checked)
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
                if disposition == "tool_call_update" and session["provider"] in ("kimi", "agy"):
                    db.execute("INSERT INTO permission_tool_event VALUES (?,?,?,?)",
                               (turn["turn_id"], message["params"]["update"]["toolCallId"], task_id, record["seq"]))

        flush_answers()
        return wake_usage

    def _answer(self, db, turn_id, text):
        if not text:
            return
        turn = db.execute("SELECT answer_characters FROM turn WHERE turn_id=?", (turn_id,)).fetchone()
        offset = turn["answer_characters"]
        checksum = self.answer_hashes.get(turn_id)
        if checksum is None:
            checksum = self.answer_hashes[turn_id] = self._answer_prefix(db, turn_id)
        checksum.update(text.encode("utf-8"))
        db.execute("INSERT INTO answer_chunk VALUES (?,?,?,?)", (turn_id, offset, offset+len(text), text))
        db.execute("UPDATE turn SET answer_characters=?, answer_sha256=? WHERE turn_id=?",
                   (offset+len(text), checksum.hexdigest(), turn_id))

    @staticmethod
    def _diagnostic(record, origin, ref, error):
        return {
            "origin": origin, "operation_id": record["operation_id"], "turn_id": record["turn_id"],
            "native_record_ref": ref, "raw_error": error,
        }

    def _bound_evidence(self, db, turn, record, ref, *, reason=None):
        session = db.execute("SELECT native_session_id,provider FROM native_session WHERE session_key=?",
                             (turn["session_key"],)).fetchone()
        native = json.loads(turn["native_binding_json"])
        operation = OperationRef(session["provider"], turn["task_id"], turn["operation_id"])
        evidence = {
            "binding": {"state_root_id": self.state_root_id, "provider": operation.provider,
                        "task_id": operation.task_id, "operation_id": operation.operation_id,
                        "turn_id": turn["turn_id"], "native_session_id": session["native_session_id"],
                        "connection_id": turn["connection_id"], "owner_epoch": native["owner_epoch"],
                        "prompt_rpc_id": json.loads(turn["prompt_rpc_json"])},
            "observed_at": record["time_utc"],
            "source_ref": f"{ref['file_rel']}:{ref['seq']}",
        }
        if reason is not None:
            evidence["reason"] = reason
        return operation, evidence

    def _confirm_settings(self, db, operation, turn):
        configuration = self.evidence_store.configuration(db, operation, turn["turn_id"])
        settings = configuration["thread_settings"]
        if settings.get("model", {}).get("level") == "native_session_setting":
            confirmed = {key: field for key, field in settings.items() if field["level"] != "unknown"}
            permission = configuration["requested"].get("permissions.mode")
            if permission is not None and permission["level"] == "resolved":
                confirmed["permissions.mode"] = {**permission, "source": "chancery.acp_verified_permission_policy"}
            self.evidence_store.confirm_settings(db, operation, confirmed)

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
        if action["kind"] == "prompt" and self.evidence_store is not None and action["phase"] != "confirmed":
            turn = turn_row(db, action["operation_id"])
            if turn is not None:
                op, evidence = self._bound_evidence(db, turn, record, ref, reason=status)
                if status == "written":
                    self._confirm_settings(db, op, turn)
                elif status == "not_written":
                    self.evidence_store.record_not_sent(db, op, evidence)
                else:
                    self.evidence_store.mark_send_unknown(db, op)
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
        last_text = outcome.get("last_readable_answer_seq", 0)
        last_tool = db.execute("""
            SELECT coalesce(max(seq),0) FROM native_event WHERE turn_id=?
                AND disposition IN ('tool_call_update','interaction_request')
        """, (turn_id,)).fetchone()[0]
        readable_reply = (last_text > last_tool and
                          (outcome.get("answer_attribution") or {}).get("state") not in {"unknown", "limited"} and
                          not pending_interaction(db, turn, include_conflict=True))
        if isinstance(error, dict) and "result" not in message:
            kind, state = "native_rpc_error", "failed"
            raw_error = error
            if provider == "agy":
                if is_unsupported_model_error(error):
                    raw_error = error | {"reason": "endpoint_unsupported_model"}
                elif error.get("reason") == "endpoint_unsupported_model":
                    # This reason is assigned by the reducer, not the wire peer.
                    raw_error = {key: value for key, value in error.items() if key != "reason"}
            diagnostic = self._diagnostic(record, "native_prompt_response", ref, raw_error)
            reason = None
        elif isinstance(reason, str) and reason and "error" not in message:
            kind, diagnostic = "native_stop", None
            if reason == "cancelled":
                state = "cancelled"
            elif provider == "agy":
                state = "completed" if reason == "end_turn" and readable_reply else "needs_review"
                if self._agy_endpoint_warning(db, current, result):
                    readable_reply = False
                    state = "needs_review"
                    diagnostic = self._diagnostic(record, "native_prompt_response", ref,
                                                  {"reason": "endpoint_warning_unverified"})
            elif provider == "dsh":
                state = "prompt_ended"
            elif reason == "end_turn" and readable_reply:
                state = "completed"
            else:
                state = "needs_review"
        else:
            return "unrecognized_prompt_response"

        # ACP agent_message_chunk does not distinguish final text from narration.
        outcome.update(stop_reason=reason, final=False, terminal_ref=ref)
        outcome["readable_reply"] = bool(reason == "end_turn" and readable_reply)
        usage = agy_prompt_usage(result) if provider == "agy" and isinstance(result, dict) else None
        if usage is not None:
            outcome.setdefault("progress", {})["tokens"] = usage
        attribution = answer_attribution(provider, outcome, kind, last_text)
        if (current["answer_characters"] and (not last_text or reason == "end_turn" and not readable_reply)
                and "answer_attribution" not in outcome):
            attribution["reason"] = ("native_final_answer_blank" if not last_text else
                                     "native_reply_not_observed_after_activity")
        outcome["answer_attribution"] = attribution
        if reason == "end_turn":
            outcome.setdefault("native_start_evidence", {"kind": "session/prompt", "native_record_ref": ref})
        db.execute("UPDATE turn SET terminal_kind=?,terminal_at=?,terminal_seq=?,outcome_json=? WHERE turn_id=?",
                   (kind, record["time_utc"], record["seq"], dumps(outcome), turn_id))
        transition_action(db, prompt_action(db, op), "confirmed",
                          receipt={"rpc_id": message["id"], "native_record_ref": ref})
        if self.evidence_store is not None:
            operation, evidence = self._bound_evidence(db, turn, record, ref)
            self._confirm_settings(db, operation, turn)
            self.evidence_store.record_terminal(db, operation, turn_id, kind, {**evidence, "reason": reason or kind})
            business = "failed" if state == "failed" else "unknown"
            basis = ("native_cancelled" if reason == "cancelled" else
                     diagnostic["raw_error"].get("reason", "native_rpc_error") if diagnostic else
                     attribution.get("reason") or "native_business_outcome_unverified")
            self.evidence_store.record_outcome(db, operation, business, {**evidence, "reason": basis})
            if provider == "agy":
                if usage is None:
                    settlement, usage_reason = "unknown", "native_usage_unavailable"
                elif usage["total_tokens"] is None:
                    settlement, usage_reason = "partial", "native_usage_total_unavailable"
                else:
                    settlement, usage_reason = "settled", "native_prompt_result_usage"
                self.evidence_store.record_settlement(db, operation, settlement, {**evidence, "reason": usage_reason})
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

    @staticmethod
    def _agy_endpoint_warning(db, turn, result):
        if (result.get("stopReason") != "end_turn" or result.get("usage") is not None
                or not 0 < turn["answer_characters"] <= ENDPOINT_WARNING_LIMIT):
            return None
        chunks = [row["body"] for row in db.execute(
            "SELECT body FROM answer_chunk WHERE turn_id=? ORDER BY from_char", (turn["turn_id"],),
        )]
        return endpoint_warning(chunks, result)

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
        if self.evidence_store is not None:
            op_ref = OperationRef(task["provider"], task["task_id"], op)
            self._record_close(db, op_ref, action, record, ref, "closed" if closed else "unconfirmed")
        if task["current_operation_id"] == op and closed:
            update_task_head(db, task["task_id"], native_session_closed=True)
        return "native_session_close_response"

    def _record_close(self, db, operation, action, record, ref, state):
        target = json.loads(action["target_json"])
        binding = {"state_root_id": self.state_root_id, "provider": operation.provider, "task_id": operation.task_id,
                   "operation_id": operation.operation_id, "connection_id": record["connection_id"],
                   "native_session_id": target["native_session_id"], "owner_epoch": target["owner_epoch"]}
        self.evidence_store.record_close(db, operation, state, {
            "binding": binding, "source_ref": f"{ref['file_rel']}:{ref['seq']}", "observed_at": record["time_utc"],
        })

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
        db.execute("UPDATE turn SET outcome_json=json_set(outcome_json,'$.native_start_evidence',json(?),'$.native_started_at',?) "
                   "WHERE turn_id=? AND json_extract(outcome_json,'$.native_start_evidence') IS NULL",
                   (dumps(evidence), datetime.fromisoformat(record["time_utc"]).timestamp(), turn_id))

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
            UPDATE turn SET outcome_json=json_set(outcome_json,'$.wake_activity',json(?),'$.progress.last_activity_at',?)
            WHERE turn_id=? AND terminal_kind IS NULL AND EXISTS (
                SELECT 1 FROM task WHERE task_id=turn.task_id AND active_operation_id=turn.operation_id
            )
        """, (dumps(activity), activity["stamp"], turn["turn_id"])).rowcount)

    @staticmethod
    def _progress(db, turn, record, fields):
        progress = {"last_activity_at": record["time_utc"], **fields}
        db.execute("""
            UPDATE turn SET outcome_json=json_set(outcome_json,'$.progress',
                json_patch(coalesce(json_extract(outcome_json,'$.progress'),'{}'),json(?)))
            WHERE turn_id=?
        """, (dumps(progress), turn["turn_id"]))

    def _tool_progress(self, db, turn, record, update):
        ident = update["toolCallId"]
        kind = update.get("kind")
        status = update.get("status")
        previous = json.loads(turn["outcome_json"]).get("progress", {}).get("recent_tools", [])
        saved = next((item for item in previous if item["id"] == ident), {})
        kind = kind if kind in ("read", "edit", "delete", "move", "search", "execute", "think", "fetch", "other") else saved.get("type", "other")
        if kind == "execute" or update.get("name") in ("run_command", "Bash") or update.get("title") == "Bash":
            title = "Command"
        else:
            title = commentary_excerpt(update.get("title")) or saved.get("title")
        item = {"id": ident, "type": kind, "title": title,
                "status": status if status in ("pending", "in_progress", "completed", "failed") else saved.get("status", "unknown")}
        recent = [item, *(old for old in previous if old["id"] != ident)]
        self._progress(db, turn, record, {"recent_tools": recent[:3]})

    def _notification(self, db, turn, session, message, answers, record, ref, checked):
        method, params = message.get("method"), message.get("params")
        if not isinstance(params, dict) or params.get("sessionId") != session["native_session_id"]:
            return
        update = params.get("update")
        provider = session["provider"]
        if method == "session/update" and isinstance(update, dict):
            kind = update.get("sessionUpdate")
            if kind == "usage_update":
                disposition = self._usage_update(db, turn, update, record)
                if disposition and turn["terminal_kind"] is None:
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
                        if content["text"].strip():
                            db.execute("UPDATE turn SET outcome_json=json_set(outcome_json,'$.last_readable_answer_seq',?) "
                                       "WHERE turn_id=?", (record["seq"], turn["turn_id"]))
                        self._wake_activity(db, turn, record, "model")
                    if content["text"] and record.get("assignment_limitation") == "previous_prompt_cancelled":
                        return "untagged_answer_after_cancelled_prompt"
                    if content["text"]:
                        if (excerpt := commentary_excerpt(content["text"])) is not None:
                            self._progress(db, turn, record, {"latest_commentary": excerpt})
                        if provider == "agy":
                            if not record.get("prompt_written_before_receive"):
                                return "agy_answer_before_prompt"
                            if not rpc_id(update.get("messageId")):
                                saved = json.loads(turn["native_binding_json"]).get("configuration_head", {})
                                method = saved.get("configuration", {}).get("session_start_method")
                                window = record.get("receive_window") or {}
                                if window.get("previous_turn_id") or method == "session/load":
                                    return "agy_untagged_answer_after_prior_prompt"
                        return "answer_update"
            elif kind in {"tool_call", "tool_call_update"}:
                if not isinstance(tool_id := update.get("toolCallId"), str) or not tool_id:
                    return "agy_unbound_tool_activity" if provider == "agy" else None
                self._notification_start(db, turn, provider, record, ref, checked, kind)
                self._wake_activity(db, turn, record, "other", update)
                self._tool_progress(db, turn, record, update)
                if provider in ("kimi", "agy"):
                    self._invalidate_reviews(db, turn["turn_id"], tool_id)
                    if kind == "tool_call_update" and update.get("status") in ("completed", "failed"):
                        self._confirm_interaction(db, turn, tool_id, ref)
                return "tool_call_update"
            elif kind == "agent_thought_chunk":
                if self._wake_activity(db, turn, record, "model"):
                    self._notification_start(db, turn, provider, record, ref, checked, kind)
                    if provider == "agy":
                        return "agy_thought_update"
            elif kind == "plan" and isinstance(update.get("entries"), list):
                entries = []
                for entry in update["entries"][:16]:
                    if isinstance(entry, dict) and (content := commentary_excerpt(entry.get("content"))) is not None:
                        status = entry.get("status")
                        entries.append({"content": content, "status": status
                                        if status in ("pending", "in_progress", "completed", "failed") else "unknown"})
                self._progress(db, turn, record, {"plan": entries})
                self._wake_activity(db, turn, record, "other")
                return "plan_update"
            return
        if turn["terminal_kind"] is None and native_id(message.get("id")) and method in BLOCKING_ACP_METHODS:
            if provider == "dsh" and method != "session/request_permission":
                return
            disposition = self._interaction(db, turn, provider, method, params, message["id"], ref)
            if disposition == "interaction_request":
                self._notification_start(db, turn, provider, record, ref, checked, method)
            return disposition

    def _usage_update(self, db, turn, update, record):
        outcome = json.loads(turn["outcome_json"])
        seen = fingerprint(update)
        if outcome.get("last_usage_update") == seen:
            return
        outcome["last_usage_update"] = seen
        db.execute("UPDATE turn SET outcome_json=? WHERE turn_id=?", (dumps(outcome), turn["turn_id"]))
        used, size = update.get("used"), update.get("size")
        if not (type(used) is int and used >= 0 and type(size) is int and size > 0):
            return
        self._progress(db, turn, record, {"context_usage": {"used": used, "size": size}})
        if turn["terminal_kind"]:
            notify_due(db, turn["operation_id"], "native_terminal", newer=True)
            return "late_usage_update"
        return "context_usage_update"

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
        question = method == "elicitation/create" or provider == "kimi" and tool.get("title") == "AskUserQuestion"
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
                "method": method,
                "turn_id": turn["turn_id"], "request_id": old["request_id"], "native_request_id": native_id,
                "original_native_record_ref": original, "native_record_ref": ref,
                "raw_error": {"reason": "native_request_id_reused_for_different_callback"},
            })
            return "conflicting_interaction_request"
        request_id = new_id()
        tool_id = tool.get("toolCallId") if method != "elicitation/create" else params.get("toolCallId")
        tool_id = tool_id if isinstance(tool_id, str) and tool_id else None
        mode = json.loads(turn["native_binding_json"]).get("permission_mode")
        auto = kind == "permission" and (provider == "dsh" or provider == "agy" and mode in ("auto-approve", "skip"))
        needs_review = kind == "permission" and not auto
        if needs_review and tool_id is not None:
            self._invalidate_reviews(db, turn["turn_id"], tool_id)
        db.execute(
            "INSERT INTO interaction VALUES (?,?,?,?,?,?,1,?,?)",
            (request_id, turn["task_id"], turn["operation_id"], turn["turn_id"], native_id_json, method,
             source_text({"kind": kind, "params": params, "tool_call_id": tool_id, "native_record_ref": ref}),
             "auto_pending" if auto else "pending"),
        )
        if needs_review:
            self.permission_dirty.add(request_id)
        return "interaction_request"
