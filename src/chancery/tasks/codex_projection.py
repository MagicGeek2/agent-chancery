"""Project Codex app-server events from durable, bound evidence."""

from dataclasses import dataclass
import hashlib
import json

from chancery.common import ToolError, diagnostic_write_facts, digest, dumps, fingerprint, rpc_id, utc_now
from chancery.native.codex import CodexError
from chancery.native.codex.callbacks import FILE, METHODS, decode_callback
from chancery.native.codex.history import AMBIGUOUS_FINAL, text_id
from chancery.native.codex.settings import observed_service_tier
from chancery.state import codex_observation
from chancery.state.codex_extension import evidence_ref
from chancery.state.codex_payload import PreparedPayload, decode_payload, prepare_payload, store_page
from chancery.state.codex_records import INLINE_STORAGE, find_receipt, insert_record, scope_key
from chancery.state.v026 import Binding, EvidenceStore, OperationRef, SettingsPlan
from chancery.usage.codex import CONFIGURATION_FIELDS, MODEL_SETTINGS_FIELDS, configuration_fields, effective_configuration
from . import codex_steering
from .codex_evidence import HISTORY_LISTS, project_item_bindings, received_frame_key
from .records import (
    CODEX_ANSWER_BINDING_FAILURES, CODEX_ANSWER_CONFLICTS, PHASE_FOR_WRITE, action_binding, answer_facts,
    codex_answer_conflict,
    by_action, by_scope, finish_observation,
    has_steer_storage, new_id, operation_row, preserve_legacy_configuration, prompt_action, redact_codex_answers,
    release_operation, set_outcome, task_row, transition_action, turn_row, update_task_head,
)

_CODEX_TURN_EVENTS = {
    "native_start", "terminal", "answer", "callback", "callback_resolved", "usage", "progress", "model_rerouted",
    "steer_item", "steer_history_checked", "turn_settings_read", "turn_context_read", "recovered_active",
}
_CODEX_ACTION_EVENTS = {"write_receipt", "control_result"}
_CODEX_CATEGORIES = {"native_event", "transport_receipt", "observer"}
_CODEX_STATES = {"completed": "completed", "failed": "failed", "interrupted": "cancelled"}
_SETTINGS_EVENTS = {"turn_bound", "turn_settings_read", "turn_context_read", "model_rerouted"}
_EFFORT_RECEIPT_FIELDS = ("available_efforts", "available_efforts_reason")


def configuration_binding(root_id, operation: OperationRef, envelope, turn=None) -> Binding:
    binding = {"state_root_id": root_id, "provider": "codex", "task_id": operation.task_id,
               "operation_id": operation.operation_id}
    for local, wire in (("connection_id", "connection_id"), ("owner_epoch", "owner_epoch"),
                        ("native_session_id", "thread_id"), ("native_turn_id", "native_turn_id"), ("turn_id", "turn_id")):
        if (value := envelope.get(wire)) is not None:
            binding[local] = value
    if turn is not None:
        binding.update(turn_id=turn["turn_id"], native_session_id=turn["thread_id"])
        if turn["native_turn_id"] is not None:
            binding["native_turn_id"] = turn["native_turn_id"]
        if turn["prompt_rpc_json"] is not None:
            binding["prompt_rpc_id"] = json.loads(turn["prompt_rpc_json"])
    return binding


def initialize_configuration(db, store: EvidenceStore, operation: OperationRef, binding: Binding,
                             plan: SettingsPlan, observed_at, native_defaults=None):
    selection = (native_defaults or {}) | plan["resolved"]
    requested = {}
    for key in dict.fromkeys((*CONFIGURATION_FIELDS, *selection)):
        requested.update(configuration_fields(selection, binding, observed_at, level="resolved",
                                              source=plan["sources"].get(key, "native_default"),
                                              missing_reason="native_default_not_observed", keys=(key,)))
    store.record_configuration(db, operation, binding["turn_id"], {
        "requested": requested,
        "thread_settings": configuration_fields({}, binding, None, level="unknown", source=None,
                                                 missing_reason="native_thread_settings_unavailable"),
        "effective": effective_configuration([], binding),
    })


def project_managed_codex_event(db, store: EvidenceStore, root_id, event, event_ref, *, settlement=None):
    kind, op_id = event["kind"], event.get("operation_id")
    if op_id is None or kind not in _SETTINGS_EVENTS | {"terminal", "answer", "usage", "observation_ended", "write_receipt"}:
        return
    operation = OperationRef("codex", event["task_id"], op_id)
    turn = turn_row(db, op_id, "codex")
    binding = configuration_binding(root_id, operation, event, turn)
    observed_at = utc_now()
    ref = event.get("native_record_ref") or event_ref
    evidence = {"binding": binding, "observed_at": observed_at, "source_ref": f"codex_evidence:{ref['event_id']}"}
    if kind == "write_receipt":
        if event["write_status"] == "not_written":
            prompt = prompt_action(db, op_id, "codex")
            if event.get("action_id") == prompt["action_id"] and prompt["phase"] == "not_sent":
                store.record_not_sent(db, operation, evidence)
        return
    if kind == "observation_ended":
        if event.get("native_prompt_send_unknown"):
            store.mark_send_unknown(db, operation)
        elif event.get("not_sent") and prompt_action(db, op_id, "codex")["phase"] == "not_sent":
            store.record_not_sent(db, operation, evidence)
        return
    if (turn is None or turn["native_turn_id"] is None or event.get("turn_id") != turn["turn_id"]
            or event.get("native_turn_id") != turn["native_turn_id"]):
        return
    turn_id = turn["turn_id"]
    if kind in _SETTINGS_EVENTS:
        _project_settings(db, store, operation, turn, binding, observed_at, event, ref)
        return
    outcome = json.loads(turn["outcome_json"])
    stop_reason = outcome.get("stop_reason")
    terminal = kind == "terminal" and outcome.get("terminal_ref") == event.get("native_record_ref")
    if terminal:
        basis = {"terminal_basis": outcome["terminal_basis"]} if "terminal_basis" in outcome else {}
        terminal_evidence = {**evidence, "reason": stop_reason, **basis}
        store.record_terminal(db, operation, turn_id, turn["terminal_kind"], terminal_evidence)
        if basis:
            # The lifecycle trigger may have saved a minimal receipt first.
            db.execute("""
                UPDATE v026_native_terminal SET evidence_json=json_patch(evidence_json,json(?))
                WHERE (provider,task_id,operation_id,turn_id)=('codex',?,?,?)
            """, (dumps(terminal_evidence), operation.task_id, op_id, turn_id))
    if terminal or (kind == "answer" and stop_reason == "completed"
                    and (not outcome.get("final") or outcome.get("answer_ref") == event.get("native_record_ref"))):
        answer = answer_facts(db, "codex", turn, outcome)
        state = "failed" if stop_reason == "failed" else "succeeded" if answer["final"] else "unknown"
        reason = ("native_cancelled" if stop_reason == "interrupted" else
                  answer.get("answer_attribution", {}).get("reason") or "answer_pending") if state == "unknown" else None
        store.record_outcome(db, operation, state, {**evidence, **({"reason": reason} if reason else {})})
    if settlement is not None:
        state, reason = settlement
        store.record_settlement(db, operation, state, {**evidence, **({"reason": reason} if reason else {})})


def _thread_service_tier(db, turn, event, binding, turn_ref):
    if not (snapshot := event.get("service_tier_ref")) or event["connection_id"] != turn["connection_id"]:
        return {}
    method, ref = snapshot
    row = db.execute("""
        SELECT * FROM codex_evidence WHERE event_id=? AND task_id=? AND connection_id=? AND owner_epoch=?
          AND kind='native_record' AND event_id<?
    """, (ref["event_id"], binding["task_id"], binding["connection_id"], binding["owner_epoch"],
          turn_ref["event_id"])).fetchone()
    if row is None or evidence_ref(row) != ref or (payload := decode_payload(db, row)) is None:
        return {}
    raw = json.loads(payload)
    if raw.get("direction") != "in" or raw.get("method") != method:
        return {}
    if method == "thread/settings/updated":
        settings = raw["frame"].get("params") or {}
        thread, values = settings.get("threadId"), settings.get("threadSettings") or {}
    elif method in {"thread/start", "thread/resume"}:
        values = raw["frame"].get("result") or {}
        thread = (values.get("thread") or {}).get("id")
    else:
        return {}
    if thread != turn["thread_id"]:
        return {}
    return configuration_fields({"service_tier": observed_service_tier(values)}, binding, row["recorded_at"],
                                level="native_session_setting", source=method, keys=("service_tier",),
                                missing_reason="native_service_tier_unavailable")


def _project_settings(db, store, operation, turn, binding, observed_at, event, ref):
    turn_id = turn["turn_id"]
    record = store.configuration(db, operation, turn_id)
    kind = event["kind"]
    if kind == "turn_bound":
        record["requested"] = {key: {**field, "binding": binding} for key, field in record["requested"].items()}
        record["thread_settings"].update(_thread_service_tier(db, turn, event, binding, ref))
    elif kind == "turn_settings_read":
        if event["connection_id"] != turn["connection_id"]:
            return
        fields = configuration_fields(event["settings"], binding, observed_at, level="native_session_setting",
                                      source="thread/read", missing_reason="native_thread_settings_unavailable",
                                      keys=MODEL_SETTINGS_FIELDS)
        record["thread_settings"].update(fields)
        confirmed = {key: field for key, field in record["thread_settings"].items() if field["value"] is not None}
        if permission_ref := event.get("permission_ref"):
            permissions = {f"permissions.{key}": value for key, value in event["permissions"].items()}
            observed = configuration_fields(permissions, binding, observed_at, level="native_session_setting",
                                            source=permission_ref[0], missing_reason="permission_not_observed",
                                            keys=permissions)
            record["thread_settings"].update(observed)
            # A resolved native choice delegates that dimension to the
            # provider. Keep the actual mode in the native permission receipt.
            confirmed.update({key: {**field, "value": "native"}
                              if record["requested"].get(key, {}).get("value") == "native" else field
                              for key, field in observed.items()})
        required = {key: field["value"] for key, field in record["requested"].items()
                    if field["value"] is not None}
        prompt = prompt_action(db, operation.operation_id, "codex")
        if (all(fields[key]["value"] is not None for key in MODEL_SETTINGS_FIELDS)
                and all(confirmed.get(key, {}).get("value") == value for key, value in required.items())
                and json.loads(prompt["receipt_json"] or "{}").get("write_status") == "written"):
            store.confirm_settings(db, operation, confirmed)
    else:
        old_steps = record["effective"]["steps"]
        if kind == "turn_context_read":
            steps = []
            for sample in event["steps"]:
                step = f"rollout:{sample['line']}"
                fields = configuration_fields({"model": sample["model"], "reasoning_effort": sample["effort"],
                                               "service_tier": sample.get("service_tier")},
                                              {**binding, "step_ref": step}, observed_at, level="native_turn_config",
                                              source="turn_context", missing_reason="field_missing_from_turn_context")
                steps.append({"step_ref": step, "fields": fields})
            steps.extend(step for step in old_steps if not step["step_ref"].startswith("rollout:"))
        else:
            step = f"codex_evidence:{ref['event_id']}"
            fields = configuration_fields({"model": event["reroute"]["toModel"]}, {**binding, "step_ref": step},
                                          observed_at, level="server_reported", source="model/rerouted",
                                          missing_reason="not_reported_for_rerouted_model")
            steps = [entry for entry in old_steps if entry["step_ref"] != step] + [{"step_ref": step, "fields": fields}]
        record["effective"] = effective_configuration(steps, binding)
    store.record_configuration(db, operation, turn_id, record)


def prepare_usage_settlement(db, event):
    """Verify the usage prefix before taking the writer for a terminal or usage event."""
    from chancery.usage.report import _codex_usage_limit

    turn = turn_row(db, event["operation_id"], "codex")
    if turn is None or turn["turn_id"] != event.get("turn_id"):
        return None
    outcome = json.loads(turn["outcome_json"])
    if event["kind"] == "terminal" and _terminal_applies(turn, event):
        ref = event["native_record_ref"]
        turn = {**dict(turn), "terminal_kind": "native_stop", "terminal_seq": ref["event_id"]}
        outcome.update(stop_reason=event["stop_reason"], terminal_ref=ref)
    if not turn["terminal_kind"]:
        return "pending", "native_usage_pending"
    rows = db.execute("""
        SELECT u.parts_json,u.issues_json,u.total_sha256,e.* FROM codex_usage_snapshot u
        JOIN codex_evidence e USING(event_id) WHERE u.turn_id=? ORDER BY e.event_id
    """, (turn["turn_id"],))
    keys, updates = set(), []
    has_parts = incomplete = False
    for row in rows:
        keys.add(row["total_sha256"])
        payload = decode_payload(db, row)
        if payload is not None and json.loads(row["parts_json"]):
            has_parts = True
            if row["connection_id"] == turn["connection_id"]:
                updates.append(json.loads(payload)["native_record_ref"]["event_id"])
        if payload is None or json.loads(row["issues_json"]):
            incomplete = True
    if event["kind"] == "usage":
        index = fingerprint(event["snapshot_key"])
        if index not in keys:
            parts, issues, _ = _usage_delta(db, turn, event)
            keys.add(index)
            has_parts |= bool(parts)
            incomplete |= bool(issues)
            if parts and event["connection_id"] == turn["connection_id"]:
                updates.append(event["native_record_ref"]["event_id"])
    if not keys:
        return "pending", "native_usage_pending"
    reason = ("native_usage_evidence_incomplete" if incomplete
              else _codex_usage_limit(db, turn, outcome, updates, keys))
    return ("settled" if not reason else "partial" if has_parts else "unknown"), reason


def _point_read_answer_source(original, raw, event):
    if any(original[field] != event[field] for field in ("operation_id", "turn_id", "connection_id", "owner_epoch")):
        return False
    if any(raw.get(field) != event[field] for field in (
            "method", "thread_id", "native_turn_id", "connection_id", "owner_epoch",
    )):
        return False
    frame = raw.get("frame")
    if not isinstance(frame, dict) or not rpc_id(frame.get("id")):
        return False
    result = frame.get("result")
    if (raw.get("direction") != "in" or "error" in frame or not isinstance(result, dict)
            or result.get("threadId", event["thread_id"]) != event["thread_id"]):
        return False
    entries = result.get("data")
    if not isinstance(entries, list) or len(entries) != 1 or not isinstance(entries[0], dict):
        return False
    entry = entries[0]
    item = entry.get("item")
    answer = event.get("text")
    if event.get("reason") == "native_final_answer_blank":
        answer = event.get("unseparated_text")
    return (entry.get("turnId") == event["native_turn_id"] and entry.get("outputDeferred", False) is False
            and isinstance(item, dict) and text_id(item.get("id"))
            and item.get("type") == "agentMessage" and item.get("phase") == "final_answer"
            and isinstance(answer, str) and item.get("text") == answer)


def _recovery_history_matches(db, turn, event, original, *, thread_status, turn_status, thread_status_ref):
    if not isinstance(thread_status_ref, dict) or original is None or original["kind"] != "native_record":
        return False
    source = json.loads(decode_payload(db, original))
    history = (source["frame"].get("result") or {}).get("data", [])
    if source.get("method") != "thread/turns/list" or source.get("direction") != "in" or not any(
        isinstance(item, dict) and item.get("id") == turn["native_turn_id"] and item.get("status") == turn_status
        and (turn_status != "interrupted" or item.get("completedAt") is None) for item in history
    ):
        return False
    scope = tuple(event[key] for key in ("task_id", "operation_id", "turn_id", "connection_id", "owner_epoch"))
    row = db.execute("""
        SELECT * FROM codex_evidence WHERE event_id=? AND kind='native_record'
          AND (task_id,operation_id,turn_id,connection_id,owner_epoch)=(?,?,?,?,?)
    """, (thread_status_ref.get("event_id"), *scope)).fetchone()
    if (row is None or evidence_ref(row) != thread_status_ref
            or (payload := decode_payload(db, row)) is None):
        return False
    raw = json.loads(payload)
    thread = (raw["frame"].get("result") or {}).get("thread", {})
    return (raw.get("method") in {"thread/read", "thread/resume"} and raw.get("direction") == "in"
            and thread.get("id") == turn["thread_id"] and (thread.get("status") or {}).get("type") == thread_status)


def _recovered_live_terminal(turn, event, original, original_payload):
    if (event["kind"] != "terminal" or event.get("method") != "turn/completed"
            or original is None or original["kind"] != "native_record"):
        return False
    proof = json.loads(turn["outcome_json"]).get("recovered_active") or {}
    if (proof.get("connection_id"), proof.get("owner_epoch")) != (event["connection_id"], event["owner_epoch"]):
        return False
    raw = json.loads(original_payload)
    params = raw["frame"].get("params") or {}
    native = params.get("turn") or {}
    return (raw.get("direction") == "in" and raw.get("method") == "turn/completed"
            and params.get("threadId") == turn["thread_id"] and native.get("id") == turn["native_turn_id"]
            and native.get("status") == event.get("stop_reason"))


def _receipt_scope(event):
    return tuple(event.get(key) for key in ("task_id", "operation_id", "turn_id", "connection_id",
                                             "owner_epoch", "action_id", "attempt_no"))


@dataclass(frozen=True)
class PreparedEvent:
    payload: PreparedPayload
    scope_key: bytes
    receive_key: str | None
    answer: tuple[str, str] | None


def needs_effort_receipt(event):
    return (event["kind"] == "write_receipt" and event.get("method") == "turn/start"
            and event.get("write_status") == "not_written" and event.get("code") == "native_settings_mismatch"
            and event.get("settings_dimension") != "service_tier")


def prepare_codex_event(event, *, observer=False, read_ref=None, sql_templates=False):
    kind = event["kind"]
    raw = event.get("raw") if kind == "native_record" else {key: val for key, val in event.items() if key != "raw"}
    # Verified callbacks and sensitive replies require a DB lookup before
    # the final payload and receipt key are known.
    if kind == "native_record":
        if not isinstance(raw, dict) or "pending_record_ref" in raw:
            return None
        if (event.get("action_id") and raw.get("direction") == "out"
                and isinstance(result := raw["frame"].get("result"), dict) and isinstance(result.get("answers"), dict)):
            return None
    if needs_effort_receipt(event) or event.get("action_id") and "raw_error" in event:
        return None
    payload = prepare_payload(kind, raw, scope=event, observer=observer, read_ref=read_ref,
                              sql_templates=sql_templates)
    receive_key = received_frame_key(raw, event["connection_id"], event["owner_epoch"]) if kind == "native_record" else None
    text = event.get("text") if isinstance(event.get("text"), str) else event.get("unseparated_text")
    answer = (text, digest(text)) if kind == "answer" and isinstance(text, str) else None
    return PreparedEvent(payload, scope_key(_receipt_scope(event)), receive_key, answer)


def codex_event(db, task, event, *, item_bindings=None, history_page=None, prepared=None):
    """Persist one bound fact and update the Codex projection in the same transaction."""
    kind = event["kind"]
    category = event.get("evidence_kind", "observer")
    if category not in _CODEX_CATEGORIES or kind in {"native_record_bound", "native_record_unbound"}:
        return None
    task_id, op, turn_id, connection, epoch = (event[key] for key in (
        "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch",
    ))
    if event["provider"] != "codex" or task["task_id"] != task_id or task["owner_epoch"] != epoch:
        return None
    operation = operation_row(db, op, "codex") if op else None
    turn = turn_row(db, op, "codex") if operation is not None else None
    if (op is not None and (operation is None or operation["task_id"] != task_id)
            or turn_id is not None and (turn is None or turn["turn_id"] != turn_id)):
        return None
    action_id, attempt = event.get("action_id"), event.get("attempt_no")
    action = by_action(db, action_id, "codex") if action_id else None
    if action_id is not None and (action is None or action["task_id"] != task_id or action_binding(action) != (op, turn_id)
            or action["attempt_no"] != attempt):
        return None
    if kind in _CODEX_ACTION_EVENTS and (action is None or json.loads(action["target_json"])["connection_id"] != connection):
        return None

    original_ref = event.get("native_record_ref")
    original = None
    original_payload = None
    if original_ref is not None:
        original = db.execute("SELECT * FROM codex_evidence WHERE event_id=? AND task_id=? AND connection_id=?",
                              (original_ref.get("event_id"), task_id, connection)).fetchone()
        if (original is None or evidence_ref(original) != original_ref or original["operation_id"] not in {None, op}
                or original["turn_id"] not in {None, turn_id}):
            return None
        original_payload = decode_payload(db, original)
        if original_payload is None:
            return None
        if kind in _CODEX_ACTION_EVENTS and (original["action_id"], original["attempt_no"]) != (action_id, attempt):
            return None
    method = event.get("method")
    point_answer = kind == "answer" and method == "thread/items/read"
    if kind == "answer" and (event.get("final") is True or "unseparated_text" in event):
        if original is None or original["kind"] != "native_record":
            return None
        source = json.loads(original_payload)
        if not isinstance(source, dict) or not isinstance(method, str) or source.get("method") != method:
            return None
        if point_answer and not _point_read_answer_source(original, source, event):
            return None
    history = point_answer or isinstance(method, str) and method in HISTORY_LISTS
    if kind in _CODEX_TURN_EVENTS and (turn_id is None or not turn["native_turn_id"]
            or (turn["thread_id"], turn["native_turn_id"]) != (event.get("thread_id"), event.get("native_turn_id"))
            or turn["connection_id"] != connection and not (
                history or _recovered_live_terminal(turn, event, original, original_payload)
                or kind in {"callback", "callback_resolved", "usage"}
            )):
        return None
    if basis := event.get("terminal_basis"):
        if (kind != "terminal" or method != "thread/turns/list" or event.get("stop_reason") != "interrupted"
                or event.get("completed_at") is not None or basis.get("reason") != "history_interrupted_without_completion_time"
                or not _recovery_history_matches(db, turn, event, original, thread_status="idle",
                                                 turn_status="interrupted", thread_status_ref=basis.get("thread_status_ref"))):
            return None
    if kind == "recovered_active":
        status = event.get("thread_status")
        if status not in {"active", "notLoaded"} or not _recovery_history_matches(
            db, turn, event, original, thread_status=status, turn_status="inProgress",
            thread_status_ref=event.get("thread_status_ref"),
        ):
            return None
    if kind == "callback" and not _callback_event_source(db, original, event):
        return None

    raw = event.get("raw")
    capture = None
    callback_record = None
    if kind == "native_record":
        if not isinstance(raw, dict) or "capture_native_record_ref" in raw:
            return None
        capture_sequence = None
        if "pending_record_ref" in raw:
            capture = raw["pending_record_ref"]
            capture_sequence = raw.get("receive_seq")
            if type(capture_sequence) is not int or "scope_sha256" not in raw:
                return None
            raw = {key: value for key, value in raw.items() if key not in ("pending_record_ref", "receive_seq")}
            raw["capture_native_record_ref"] = capture
        if "scope_sha256" in raw or recorded_callback_scope(raw) is not None:
            if turn is None:
                return None
            callback_event = {**event, "thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"]}
            callback_record = _verify_callback_record(db, callback_event, raw, capture_sequence=capture_sequence)
            if callback_record is None:
                return None
    facts = {key: value for key, value in event.items() if key != "raw"}
    if action is not None and action["kind"] == "reply":
        facts.pop("raw_error", None)
        if kind == "native_record" and raw["direction"] == "out":
            row = db.execute("SELECT review_json FROM codex_interaction WHERE request_id=?",
                             (action["request_id"],)).fetchone()
            reply = raw["frame"].get("result")
            answers = reply.get("answers") if isinstance(reply, dict) else None
            if row is not None and isinstance(answers, dict):
                redacted = redact_codex_answers(answers, json.loads(row["review_json"]))
                raw = {**raw, "frame": {**raw["frame"], "result": {**reply, "answers": redacted}}}
    if prepared is not None:
        history_page = prepared.payload.page
    if history_page is None:
        payload = (prepared.payload.payload if prepared is not None else
                   dumps(raw if kind == "native_record" else facts, sort_keys=True).encode("utf-8"))
        size, sha = len(payload), prepared.payload.digest if prepared is not None else hashlib.sha256(payload).hexdigest()
        storage = INLINE_STORAGE
    else:
        payload = None
        size, sha = history_page.length, history_page.digest
        storage = store_page(db, history_page)
    event_key = sha
    if callback_record is not None:
        _, event_key = callback_record
    elif kind == "native_record" and "receive_seq" in raw:
        receive_seq = raw["receive_seq"]
        if type(receive_seq) is not int or receive_seq < 1 or raw["direction"] not in ("in", "local"):
            raise ToolError("binding_mismatch", "Invalid Codex receive sequence")
        # A receipt identifies the occurrence. The payload digest still verifies bytes.
        event_key = prepared.receive_key if prepared is not None else received_frame_key(raw, connection, epoch)
    stamp = utc_now()
    scope = (task_id, op, turn_id, connection, epoch, action_id, attempt)
    event_id = insert_record(db, scope, category, kind, stamp, payload, size, sha, event_key,
                             storage=storage, idempotent=True,
                             prepared_scope_key=prepared.scope_key if prepared is not None else None)
    if event_id is None:
        saved = find_receipt(db, task["seq"], event_key)
        same_bytes = (saved["payload"] == payload and tuple(saved[key] for key in (
            "body_id", "page_prefix", "page_suffix", "packed", "pack_kind", "scan_start", "template_id",
        )) == storage)
        if not same_bytes:
            original_bytes = (prepared.payload.payload if prepared is not None else
                              dumps(raw if kind == "native_record" else facts, sort_keys=True).encode("utf-8"))
            same_bytes = decode_payload(db, saved) == original_bytes
        if not same_bytes or (saved["bytes"], saved["sha256"]) != (size, sha):
            message = ("A Codex verified callback was reused with different evidence" if capture is not None
                       else "A Codex receive sequence was reused with different evidence")
            raise ToolError("binding_mismatch", message)
        return evidence_ref(saved)
    if kind == "native_record" and raw.get("method") == "item/agentMessage/delta" and turn_id is not None:
        # A bound delta cannot create late-binding links. Its incoming facts
        # and just-written receipt identity are already available here.
        row = {"event_id": event_id, "bytes": size, "sha256": sha, "kind": kind, "task_id": task_id, "turn_id": turn_id}
    else:
        row = db.execute("SELECT * FROM codex_evidence WHERE event_id=?", (event_id,)).fetchone()
    ref = evidence_ref(row)
    facts = {**facts, "native_record_ref": original_ref or ref, "recorded_at": stamp, "event_id": row["event_id"]}
    steer_conflict = False
    if kind == "native_record":
        if (native_id := codex_observation.notification_turn(raw)) is not None:
            answer_turn = turn
            if isinstance(scope := raw.get("answer_observation"), dict):
                answer_turn = db.execute("""
                    SELECT * FROM codex_task_turn WHERE (task_id,operation_id,turn_id)=(?,?,?)
                """, (task_id, scope.get("operation_id"), scope.get("turn_id"))).fetchone()
            if (answer_turn is not None and answer_turn["terminal_kind"] and answer_turn["thread_id"] is not None
                    and (raw.get("thread_id"), native_id) == (answer_turn["thread_id"], answer_turn["native_turn_id"])
                    and not json.loads(answer_turn["outcome_json"]).get("final")):
                codex_observation.wake(db, answer_turn, ref["event_id"], codex_observation.time())
        _codex_bind_prompt_rpc(db, turn, raw)
        if (turn is not None and turn["connection_id"] == connection and raw["direction"] == "in"
                and raw.get("native_turn_id") == turn["native_turn_id"] and turn["native_turn_id"] is not None
                and "method" in raw["frame"]):
            _codex_progress(db, turn, recorded_at=stamp)
        if turn is not None and raw.get("steer_id") and raw.get("method") == "turn/steer":
            steer_conflict = codex_steering.record_rpc(db, turn, row, raw)
        if (turn is not None and turn["connection_id"] == connection and raw["direction"] == "in"
                and raw.get("method") in {"item/started", "item/completed"}):
            params = raw["frame"].get("params", {})
            item = params.get("item", {})
            if (item.get("type") == "userMessage" and item.get("clientId")
                    and (params.get("threadId"), params.get("turnId")) == (turn["thread_id"], turn["native_turn_id"])
                    and has_steer_storage(db)):
                steer_conflict = codex_steering.record_item(db, turn, row, item)
    elif kind == "initialized":
        update_task_head(db, task_id, native_version=event.get("version"), initialization_ref=original_ref)
    elif kind in {"thread_bound", "thread_observed"}:
        _codex_thread(db, task, facts)
    elif kind == "thread_started" and json.loads(task["head_json"]).get("thread_id") == event.get("thread_id"):
        update_task_head(db, task_id, thread_started_ref=original_ref)
    elif kind == "configuration":
        source_turn = (turn if original is not None and original["kind"] == "native_record"
                       and original["turn_id"] == turn_id else None)
        _codex_configuration(db, task, facts, source_turn)
    elif kind == "turn_bound":
        _codex_bind_turn(db, turn, connection, facts, original, original_payload)
    elif kind in _CODEX_ACTION_EVENTS:
        _codex_action_event(db, action, turn, facts)
    elif kind == "native_start":
        _codex_started(db, turn, facts)
        if original is not None and method == "turn/started":
            _codex_progress(db, turn, recorded_at=original["recorded_at"])
    elif kind == "terminal":
        _codex_terminal(db, turn, facts)
    elif kind == "recovered_active":
        _codex_recovered_active(db, task, turn, facts)
    elif kind == "answer":
        _codex_answer(db, turn, facts, answer_event_ref=ref, prepared=prepared.answer if prepared is not None else None)
    elif kind in {"callback", "callback_resolved"}:
        _codex_callback(db, turn, facts)
    elif kind == "usage":
        _codex_usage(db, turn, facts)
        if original is not None and turn["connection_id"] == connection:
            _codex_progress(db, turn, recorded_at=original["recorded_at"])
    elif kind == "progress":
        _codex_progress(db, turn, facts["progress"], recorded_at=original["recorded_at"] if original else None)
    elif kind == "model_rerouted" and original is not None:
        reroute = facts["reroute"]
        db.execute("""
            UPDATE codex_task_turn SET outcome_json=json_set(
              json_insert(outcome_json,'$.model_reroutes',json('[]')),
              '$.effective_model',?, '$.model_reroutes[#]',json(?)) WHERE turn_id=?
        """, (reroute["toModel"], dumps({**reroute, "native_record_ref": original_ref}), turn_id))
    elif kind in {"steer_item", "steer_history_checked"} and original is not None:
        steer_conflict = codex_steering.record_history(db, turn, original, json.loads(original_payload), facts)
    elif kind in {"diagnostic", "observation_ended"}:
        _codex_diagnostic(db, task, operation, facts)
    if steer_conflict:
        _reconcile_steer_answer(db, turn)
    awaits_projection = kind == "native_record" and raw["direction"] == "in"
    deferred = item_bindings is not None and item_bindings.defer
    if deferred:
        # Keep the input and the pending index durable together. The reader
        # continues to expose the previous coherent index until all links land.
        update_task_head(db, task_id, pending_item_bindings={
            "event_id": row["event_id"],
            "publish_frontier": not awaits_projection and task["consumed_seq"] == task["durable_seq"],
        })
        linked = []
    else:
        linked = project_item_bindings(db, row, facts, raw, item_bindings)
    # Both forms of an inbound record have effects to project. These are
    # evidence offsets, not a count of transport arrivals.
    frontier = max(linked, default=row["event_id"])
    db.execute("""
        UPDATE codex_task SET received_seq=?,durable_seq=?,revision=revision+?,
            consumed_seq=CASE WHEN NOT ? AND consumed_seq IS durable_seq THEN ? ELSE consumed_seq END
        WHERE task_id=?
    """, (frontier, frontier, 1 + len(linked), awaits_projection or deferred, frontier, task_id))
    return ref


def _codex_bind_prompt_rpc(db, turn, raw):
    if turn is None or raw["direction"] != "out" or raw.get("method") != "turn/start":
        return
    frame = raw["frame"]
    if not rpc_id(frame.get("id")):
        raise ToolError("binding_mismatch", "The original Codex prompt has no typed RPC ID")
    rpc = dumps(frame["id"])
    params = frame.get("params") or {}
    if (params.get("threadId"), params.get("clientUserMessageId")) != (turn["thread_id"], turn["client_user_message_id"]):
        raise ToolError("binding_mismatch", "The original Codex prompt identity differs from the durable intent")
    if turn["prompt_rpc_json"] not in {None, rpc}:
        raise ToolError("binding_mismatch", "The original Codex prompt already has a different RPC ID")
    db.execute("UPDATE codex_task_turn SET prompt_rpc_json=? WHERE turn_id=?", (rpc, turn["turn_id"]))


def _codex_thread(db, task, event):
    thread_id = event["thread_id"]
    if not isinstance(thread_id, str) or not thread_id:
        raise ToolError("binding_mismatch", "Codex did not return a native thread reference")
    previous = db.execute("SELECT thread_id FROM codex_callee_thread WHERE task_id=?", (task["task_id"],)).fetchone()
    if previous is not None and previous["thread_id"] != thread_id:
        raise ToolError("binding_mismatch", "Codex returned a different native thread", task_id=task["task_id"])
    facts = {}
    if previous is None:
        if event["kind"] != "thread_bound" or not event.get("new_thread"):
            raise ToolError("binding_mismatch", "A Codex read cannot establish a new task thread", task_id=task["task_id"])
        db.execute("INSERT INTO codex_callee_thread VALUES(?,?,?)",
                   (thread_id, task["task_id"], event["native_record_ref"]["event_id"]))
        facts.update(native_thread_source=event.get("source"), thread_creation_program=event.get("program"))
    elif event.get("method") in {"thread/read", "thread/resume"}:
        facts["latest_thread_observation"] = {
            "source": event.get("source"), "method": event["method"], "connection_id": event["connection_id"],
            "native_record_ref": event["native_record_ref"],
        }
    observed_turn = turn_row(db, event["operation_id"], "codex") if event["turn_id"] is not None else None
    _codex_configuration(db, task, event, observed_turn)
    writer = {"writer_exit_evidence": None, "writer_connection_id": event["connection_id"]} if event["kind"] == "thread_bound" else {}
    update_task_head(db, task["task_id"], thread_id=thread_id, session_creation="created",
                     native_thread_status=event.get("thread_status"), **writer, **facts)


def _codex_configuration(db, task, event, turn):
    head = json.loads(task["head_json"])
    version = event.get("version") or head.get("native_version")
    previous = head.get("configuration") or {}
    update = event.get("config", {})
    config = previous.get("native", {}) | update
    confirmed = {field: config[key] for field, key in (
        ("effective_model", "model"), ("effective_reasoning_effort", "reasoningEffort"),
        ("model_provider", "modelProvider"), ("approval_policy", "approvalPolicy"),
        ("approvals_reviewer", "approvalsReviewer"), ("sandbox", "sandbox"), ("effective_cwd", "cwd"),
    ) if key in config}
    permission_facts = {}
    if permissions := event.get("permissions"):
        confirmed["permissions"] = permissions
        observed_after_write = turn is not None and turn["native_turn_id"] is not None and (
            event.get("method") == "thread/read" and event["thread_id"] == turn["thread_id"]
            or event.get("method") == "thread/settings/updated"
            and event.get("native_turn_id") == turn["native_turn_id"]
        )
        if observed_after_write and "permission_mismatch" not in head and any(
            permissions["effective"][key] not in (value, "unknown")
            for key, value in permissions["requested"].items()
        ):
            permission_facts["permission_mismatch"] = {
                "code": "permission_mismatch", **permissions, "turn_id": turn["turn_id"],
                "native_record_ref": event["native_record_ref"],
            }
    configuration = {
        "thread_id": event.get("thread_id"), "version": version, "native": config, **confirmed,
        "configuration_scope": event.get("configuration_scope", "thread"),
        "native_record_ref": event["native_record_ref"],
    }
    # A later thread observation may replace the head before another operation is admitted.
    original_turn = (
        turn is not None and turn["terminal_kind"] is None
        and turn["operation_id"] == task["current_operation_id"]
        and (turn["connection_id"], turn["thread_id"]) == (event["connection_id"], event["thread_id"])
    )
    if not original_turn:
        preserve_legacy_configuration(db, task, head)
    update_task_head(db, task["task_id"], native_version=version, configuration=configuration, **permission_facts)
    if original_turn:
        saved = json.loads(turn["native_binding_json"]).get("configuration_head", {})
        snapshot = {**saved, "configuration": configuration, **permission_facts}
        db.execute("UPDATE codex_task_turn SET native_binding_json=json_set(native_binding_json, "
                   "'$.configuration_head',json(?)) WHERE turn_id=?", (dumps(snapshot), turn["turn_id"]))
    model = update.get("model")
    if turn is not None and (settings := event.get("thread_settings")) is not None:
        db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.thread_settings',json(?)) "
                   "WHERE turn_id=? AND json_extract(outcome_json,'$.native_start_evidence') IS NULL",
                   (dumps(settings), turn["turn_id"]))
    if (turn is not None and turn["terminal_kind"] is None and turn["native_turn_id"] is not None
            and event.get("configuration_scope") == "turn" and text_id(model)
            and (event.get("thread_id"), event.get("native_turn_id")) == (turn["thread_id"], turn["native_turn_id"])):
        db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.effective_model',?) WHERE turn_id=?",
                   (model, turn["turn_id"]))


def _codex_bind_turn(db, turn, connection, event, original, original_payload):
    if turn is None or turn["turn_id"] != event["turn_id"] or turn["thread_id"] != event.get("thread_id"):
        return
    ident = event.get("native_turn_id")
    if not isinstance(ident, str) or not ident or turn["native_turn_id"] is not None:
        return
    if event.get("method") in HISTORY_LISTS:
        if event.get("client_user_message_id") != turn["client_user_message_id"]:
            return
    else:
        raw = json.loads(original_payload) if original is not None and original["kind"] == "native_record" else {}
        frame = raw.get("frame", {})
        rpc = frame.get("id")
        native = (frame.get("result") or {}).get("turn") or {}
        if (event.get("method") != "turn/start" or connection != turn["connection_id"] or not rpc_id(rpc)
                or raw.get("direction") != "in" or turn["prompt_rpc_json"] != dumps(rpc)
                or event.get("client_user_message_id") != turn["client_user_message_id"] or native.get("id") != ident):
            return
    other = db.execute("SELECT 1 FROM codex_task_turn WHERE thread_id=? AND native_turn_id=?",
                       (turn["thread_id"], ident)).fetchone()
    if other is not None:
        return
    binding = json.loads(turn["native_binding_json"]) | {"native_record_ref": event["native_record_ref"]}
    db.execute("UPDATE codex_task_turn SET native_turn_id=?,native_binding_json=? WHERE turn_id=?",
               (ident, dumps(binding), turn["turn_id"]))
    if (settings := event.get("thread_settings")) is not None:
        db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.thread_settings',json(?)) "
                   "WHERE turn_id=?", (dumps(settings), turn["turn_id"]))
    op = turn["operation_id"]
    action = prompt_action(db, op, "codex")
    transition_action(db, action, "confirmed", provider="codex", receipt={"native_record_ref": event["native_record_ref"],
                      "native_turn_id": ident})
    outcome = json.loads(operation_row(db, op, "codex")["outcome_json"])
    update = {"diagnostic": None} if (outcome.get("diagnostic") or {}).get("code") == "native_prompt_send_unknown" else {}
    set_outcome(db, op, provider="codex", native_prompt_send_unknown=False, **update)


def _codex_started(db, turn, event):
    method = event.get("method")
    started_at = event.get("started_at")
    if method == "turn/started" or (method == "thread/turns/list" and type(started_at) is int):
        evidence = {"kind": method, "native_record_ref": event["native_record_ref"]}
        if event.get("native_start_evidence") != evidence:
            return
        db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.native_start_evidence',json(?)) "
                   "WHERE turn_id=? AND json_extract(outcome_json,'$.native_start_evidence') IS NULL",
                   (dumps(evidence), turn["turn_id"]))
        if method == "turn/started" and type(started_at) is int:
            db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.native_started_at',?) "
                       "WHERE turn_id=?", (started_at, turn["turn_id"]))


def _codex_progress(db, turn, fields=None, *, recorded_at=None):
    db.execute("""
        UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.progress_pending',json_patch(
          json_patch(coalesce(json_extract(outcome_json,'$.progress_pending'),
                              json_extract(outcome_json,'$.progress'),'{}'),json(?)),
          CASE WHEN coalesce(json_extract(outcome_json,'$.progress_pending.last_activity_at'),
                             json_extract(outcome_json,'$.progress.last_activity_at'),'') < ?
               THEN json_object('last_activity_at',?) ELSE '{}' END))
        WHERE turn_id=? AND terminal_kind IS NULL
          AND operation_id=(SELECT active_operation_id FROM codex_task WHERE task_id=?)
    """, (dumps(fields or {}), recorded_at, recorded_at, turn["turn_id"], turn["task_id"]))


def publish_progress(db, task_id):
    db.execute("""
        UPDATE codex_task_turn SET outcome_json=json_remove(
          json_set(outcome_json,'$.progress',json_extract(outcome_json,'$.progress_pending')),'$.progress_pending')
        WHERE operation_id=(SELECT current_operation_id FROM codex_task WHERE task_id=?)
          AND json_type(outcome_json,'$.progress_pending')='object'
    """, (task_id,))


def _codex_action_event(db, action, turn, event):
    op = action["operation_id"]
    ref = event["native_record_ref"]
    if event["kind"] == "control_result":
        previous = json.loads(action["receipt_json"] or "{}").get("native_receipt") or {}
        transition_action(db, action, action["phase"], provider="codex", receipt={
            "native_record_ref": ref, **previous, "result": event.get("result"),
        })
        return
    status = event["write_status"]
    phase = PHASE_FOR_WRITE[status]
    previous = json.loads(action["receipt_json"] or "{}")
    if previous.get("write_status") in {"written", "not_written"}:
        return
    action = transition_action(db, action, phase, provider="codex", write_status=status, write_receipt_ref=ref,
                               write_ref=event.get("write_ref"), rpc_id=event.get("rpc_id"), write_error=event.get("code"))
    if action["kind"] == "prompt" and turn is not None and status == "written":
        db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.prompt_written_at',?) WHERE turn_id=?",
                   (event["recorded_at"], turn["turn_id"]))
    if action["kind"] == "prompt" and status == "not_written":
        diagnostic = _diagnostic_facts(event, op, action["turn_id"], event.get("code") or "prompt_not_written")
        finish_observation(db, op, "failed", "prompt_not_written", diagnostic=diagnostic, provider="codex")
    if action["kind"] == "cancel" and turn is not None:
        if turn["terminal_kind"] is None and status == "not_written":
            set_outcome(db, op, provider="codex", state="running")
        elif turn["terminal_kind"] is not None and status == "written":
            _codex_confirm_cancel(db, action, turn, json.loads(turn["outcome_json"]))
    if action["kind"] == "reply" and status != "not_written":
        state = "reply_written" if status == "written" else "reply_unknown"
        db.execute("UPDATE codex_interaction SET state=? WHERE request_id=? AND state='pending'",
                   (state, action["request_id"]))
        if status == "written":
            request = db.execute("SELECT * FROM codex_interaction WHERE request_id=?", (action["request_id"],)).fetchone()
            _codex_confirm_reply(db, action, request, json.loads(request["review_json"]).get("resolution"))


def _codex_written_control(db, action, connection, method):
    if action["phase"] != "sent":
        return False
    receipt = json.loads(action["receipt_json"] or "{}")
    ref = receipt.get("write_receipt_ref")
    target = json.loads(action["target_json"])
    if receipt.get("write_status") != "written" or ref is None or target.get("connection_id") != connection:
        return False
    row = db.execute("""
        SELECT * FROM codex_evidence WHERE event_id=? AND task_id=? AND operation_id=? AND turn_id=?
            AND connection_id=? AND owner_epoch=? AND action_id=? AND attempt_no=? AND kind='native_record'
        """, (ref["event_id"], action["task_id"], action["operation_id"], action["turn_id"], connection,
              target.get("owner_epoch"), action["action_id"], action["attempt_no"])).fetchone()
    if row is None or evidence_ref(row) != ref or (payload := decode_payload(db, row)) is None:
        return False
    raw = json.loads(payload)
    return (raw.get("direction") == "local" and raw.get("method") == method
            and raw.get("frame", {}).get("write_status") == "written")


def _codex_confirm_reply(db, action, request, resolution):
    if resolution is None or action is None or (resolution.get("action_id"), resolution.get("attempt_no")) != (
            action["action_id"], action["attempt_no"]):
        return
    if (json.loads(action["target_json"]).get("generation") == request["generation"]
            and _codex_written_control(db, action, request["connection_id"], request["method"])):
        transition_action(db, action, "confirmed", provider="codex", receipt={
            "native_record_ref": resolution["native_record_ref"], "confirmed_effect": "native_request_closed",
        })


def _codex_recovered_active(db, task, turn, event):
    op = turn["operation_id"]
    if (turn["terminal_kind"] is not None or task["current_operation_id"] != op
            or task["active_operation_id"] not in (None, op)):
        return
    proof = {key: event[key] for key in ("connection_id", "owner_epoch", "native_record_ref", "thread_status_ref")}
    active = event["thread_status"] == "active"
    db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,?,json(?)) WHERE turn_id=?",
               ("$.recovered_active" if active else "$.recovery_candidate", dumps(proof), turn["turn_id"]))
    if not active:
        return
    db.execute("UPDATE codex_task SET active_operation_id=? WHERE task_id=?", (op, task["task_id"]))
    outcome = json.loads(operation_row(db, op, "codex")["outcome_json"])
    state = "stopping" if outcome["state"] == "stopping" else "running"
    set_outcome(db, op, provider="codex", state=state, observation_end_basis=None, last_recorded_state=None,
                limitation=None, native_prompt_send_unknown=False)


def _terminal_applies(turn, event):
    return (turn["terminal_kind"] is None and event.get("stop_reason") in _CODEX_STATES
            and (event.get("method") == "turn/completed"
                 or event.get("method") == "thread/turns/list"
                 and (type(event.get("completed_at")) is int or event.get("terminal_basis"))))


def _codex_terminal(db, turn, event):
    if not _terminal_applies(turn, event):
        return
    reason = event["stop_reason"]
    op, turn_id = turn["operation_id"], turn["turn_id"]
    ref = event["native_record_ref"]
    outcome = json.loads(turn["outcome_json"]) | {"stop_reason": reason, "terminal_ref": ref}
    if basis := event.get("terminal_basis"):
        outcome["terminal_basis"] = basis
    db.execute("UPDATE codex_task_turn SET terminal_kind='native_stop',terminal_at=?,terminal_seq=?,outcome_json=? "
               "WHERE turn_id=?", (event["recorded_at"], ref["event_id"], dumps(outcome), turn_id))
    cancel = by_scope(db, f"cancel:{op}", "codex")
    _codex_confirm_cancel(db, cancel, turn, outcome)
    db.execute("UPDATE codex_interaction SET state='ended' WHERE turn_id=? AND state IN "
               "('pending','reply_written','reply_unknown','unobservable','conflict')", (turn_id,))
    error = event.get("raw_error")
    diagnostic = None
    if reason == "failed" or error:
        diagnostic = {"origin": event["method"], "operation_id": op,
                      "turn_id": turn_id, "native_record_ref": ref}
        if reason == "failed":
            diagnostic["code"] = "native_turn_failed"
        if error:
            diagnostic["raw_error"] = error
    set_outcome(db, op, provider="codex", state=_CODEX_STATES[reason], diagnostic=diagnostic,
                native_prompt_send_unknown=False, observation_end_basis=None, last_recorded_state=None, limitation=None)
    release_operation(db, turn["task_id"], op, "codex")


def _codex_confirm_cancel(db, action, turn, outcome):
    if (action is None or outcome.get("stop_reason") != "interrupted" or not outcome.get("terminal_ref")
            or action_binding(action) != (turn["operation_id"], turn["turn_id"])):
        return
    target = json.loads(action["target_json"])
    connection = target.get("connection_id")
    if ((target.get("thread_id"), target.get("native_turn_id")) != (turn["thread_id"], turn["native_turn_id"])
            or connection not in {turn["connection_id"], (outcome.get("recovered_active") or {}).get("connection_id")}
            or not _codex_written_control(db, action, connection, "turn/interrupt")):
        return
    receipt = json.loads(action["receipt_json"]).get("native_receipt") or {}
    transition_action(db, action, "confirmed", provider="codex", receipt={
        **receipt, "native_record_ref": outcome["terminal_ref"], "confirmed_effect": "native_prompt_cancelled",
    })


def _codex_answer(db, turn, event, *, answer_event_ref=None, prepared=None):
    outcome = json.loads(turn["outcome_json"])
    if outcome.get("final") or codex_answer_conflict(outcome):
        return
    if fallback := event.get("steer_fallback"):
        if "conflict" in codex_steering.states(db, turn["task_id"], turn["turn_id"]).values():
            _apply_steer_fallback(db, turn, outcome, fallback)
            return
        outcome["steer_fallback_ref"] = answer_event_ref
    _store_codex_answer(db, turn, outcome, event, prepared=prepared)


def _store_codex_answer(db, turn, outcome, event, *, prepared=None):
    if projection := _answer_projection(outcome, event):
        _write_answer_projection(db, turn, *projection, prepared=prepared)


def _answer_projection(outcome, event):
    replacement = None
    text = event.get("text")
    ref = event["native_record_ref"]
    attribution = event.get("answer_attribution") or {}
    unseparated = event.get("unseparated_text")
    if isinstance(text, str) and not text.strip():
        unseparated, text = text, None
        attribution = {"complete": False, "final_separated": False}
        event = {**event, "reason": "native_final_answer_blank"}
    if not isinstance(text, str) or event.get("final") is not True:
        reason = event.get("reason") or "native_answer_unverified"
        conflict = event.get("answer_conflict") or reason in CODEX_ANSWER_CONFLICTS
        if not conflict and outcome.get("answer_attribution", {}).get("complete") and not isinstance(unseparated, str):
            return
        state = "unseparated" if isinstance(unseparated, str) else "unknown"
        outcome["answer_attribution"] = {**attribution, "state": state, "reason": reason, "native_record_ref": ref}
        if conflict:
            outcome["answer_conflict"] = True
            outcome["answer_observation_failure"] = {"reason": reason, "recorded_at": event.get("recorded_at")}
        elif event.get("observation_unrecoverable") or reason in CODEX_ANSWER_BINDING_FAILURES:
            outcome.setdefault("answer_observation_failure", {"reason": reason, "recorded_at": event.get("recorded_at")})
        if isinstance(unseparated, str):
            replacement = unseparated
            outcome.update(final=False, readable_reply=False)
            outcome.pop("answer_ref", None)
    else:
        replacement = text
        outcome.pop("answer_attribution", None)
        outcome.pop("answer_observation_failure", None)
        if attribution:
            outcome["answer_attribution"] = {**attribution, "state": "verified_final", "native_record_ref": ref}
        if not event.get("steer_fallback"):
            outcome.pop("steer_fallback_ref", None)
        outcome.update(final=True, readable_reply=True, answer_ref=ref)
        if earlier := event.get("earlier_final_answers"):
            outcome["earlier_final_answers"] = earlier
    return outcome, replacement


def _write_answer_projection(db, turn, outcome, replacement, *, prepared=None):
    if replacement is not None:
        sha = prepared[1] if prepared is not None and prepared[0] == replacement else digest(replacement)
        _store_answer_chunks(db, turn, replacement, sha)
    db.execute("UPDATE codex_task_turn SET outcome_json=? WHERE turn_id=?", (dumps(outcome), turn["turn_id"]))


def _store_answer_chunks(db, turn, text, sha):
    if (turn["answer_characters"], turn["answer_sha256"]) == (len(text), sha):
        frontier = 0
        for start, end, body in db.execute("""
            SELECT from_char,to_char,body FROM codex_answer_chunk WHERE turn_id=? ORDER BY from_char
        """, (turn["turn_id"],)):
            if start != frontier or not start < end <= len(text) or body != text[start:end]:
                break
            frontier = end
        else:
            if frontier == len(text):
                return
    db.execute("DELETE FROM codex_answer_chunk WHERE turn_id=?", (turn["turn_id"],))
    chunks = ((turn["turn_id"], start, min(start + 16000, len(text)), text[start:start + 16000])
              for start in range(0, len(text), 16000))
    db.executemany("INSERT INTO codex_answer_chunk VALUES(?,?,?,?)", chunks)
    db.execute("UPDATE codex_task_turn SET answer_characters=?,answer_sha256=? WHERE turn_id=?",
               (len(text), sha, turn["turn_id"]))


def _apply_steer_fallback(db, turn, outcome, fallback):
    # Answer chunks are a public projection. The native pages, earlier
    # answer references and the superseded answer event remain in evidence.
    _write_answer_projection(db, turn, *_steer_fallback_projection(outcome, fallback))


def _steer_fallback_projection(outcome, fallback):
    outcome = outcome.copy()
    outcome.pop("steer_fallback_ref", None)
    outcome.pop("answer_ref", None)
    outcome.pop("answer_attribution", None)
    outcome["final"] = False
    projected, text = _answer_projection(outcome, {**fallback, "final": "text" in fallback,
                                                    "answer_conflict": fallback.get("reason") == AMBIGUOUS_FINAL})
    return projected, text if text is not None else ""


def _saved_steer_fallback(db, turn, outcome):
    if ref := outcome.get("steer_fallback_ref"):
        saved = db.execute("""
            SELECT * FROM codex_evidence WHERE event_id=? AND task_id=? AND operation_id=? AND turn_id=? AND kind='answer'
        """, (ref["event_id"], turn["task_id"], turn["operation_id"], turn["turn_id"])).fetchone()
        if saved is not None and evidence_ref(saved) == ref and (payload := decode_payload(db, saved)) is not None:
            if fallback := json.loads(payload).get("steer_fallback"):
                return fallback
    if outcome.get("final") and outcome.get("earlier_final_answers"):
        # Older projections recorded the earlier finals instead of a fallback.
        return {"reason": AMBIGUOUS_FINAL, "native_record_ref": outcome.get("answer_ref")}
    return {"reason": "native_answer_unverified", "native_record_ref": None}


def saved_steer_projection(db, turn, outcome, *, storage=None):
    """Project a saved conflict without requiring a writer or a native read."""
    if not (outcome.get("steer_fallback_ref") or outcome.get("final") and outcome.get("earlier_final_answers")):
        return None
    if storage is None:
        storage = has_steer_storage(db)
    if storage and codex_steering.has_conflicting_evidence(db, turn["task_id"], turn["turn_id"]):
        return _steer_fallback_projection(outcome, _saved_steer_fallback(db, turn, outcome))


def _reconcile_steer_answer(db, turn):
    if projection := saved_steer_projection(db, turn, json.loads(turn["outcome_json"])):
        _write_answer_projection(db, turn, *projection)
        return True
    return False


def repair_saved_steering(state, task_ids=None, *, timeout=None):
    codex_steering.repair_legacy_rejections(state, task_ids, timeout=timeout)
    with state.read() as db:
        turns = [row["turn_id"] for row in codex_steering.turns_with_unprojected_conflicts(db, task_ids)]
    for turn_id in turns:
        with state.read() as db:
            turn = db.execute("SELECT * FROM codex_task_turn WHERE turn_id=?", (turn_id,)).fetchone()
            if turn is None:
                continue
            revision = task_row(db, turn["task_id"])["revision"]
            projection = saved_steer_projection(db, turn, json.loads(turn["outcome_json"]))
        if projection is None:
            continue
        with state.write(timeout=timeout) as db:
            if task_row(db, turn["task_id"])["revision"] != revision:
                continue
            _write_answer_projection(db, turn, *projection)
            db.execute("UPDATE codex_task SET revision=revision+1 WHERE task_id=?", (turn["task_id"],))


def blocking_request(db, turn, connection, rpc):
    row = db.execute("""
        SELECT * FROM codex_interaction WHERE turn_id=? AND connection_id=? AND native_rpc_json=?
          AND state='pending' ORDER BY generation DESC LIMIT 1
    """, (turn["turn_id"], connection, dumps(rpc))).fetchone()
    if row is not None:
        review = json.loads(row["review_json"])
        if (review.get("blocking") is True and review.get("respondable") is True
                and review.get("kind") in ("permission", "question")):
            return row, review["kind"]


def _codex_callback(db, turn, event):
    request = event.get("request") or {}
    ident = request.get("rpc_id")
    if (not rpc_id(ident) or (request.get("thread_id"), request.get("native_turn_id")) !=
            (turn["thread_id"], turn["native_turn_id"]) or turn["terminal_kind"] is not None):
        return
    connection, turn_id = event["connection_id"], turn["turn_id"]
    if (request.get("connection_id"), request.get("owner_epoch")) != (connection, event["owner_epoch"]):
        return
    native_key = dumps(ident)
    rows = db.execute("SELECT * FROM codex_interaction WHERE connection_id=? AND turn_id=? AND native_rpc_json=?",
                      (connection, turn_id, native_key)).fetchall()
    if event["kind"] == "callback_resolved":
        if len(rows) != 1 or json.loads(rows[0]["review_json"]).get("request") != request:
            return
        request = rows[0]
        action = by_scope(db, f"reply:{turn['operation_id']}:{request['request_id']}", "codex")
        resolution = {"native_record_ref": event["native_record_ref"]}
        if action is not None:
            resolution.update(action_id=action["action_id"], attempt_no=action["attempt_no"])
        review = json.loads(request["review_json"]) | {"resolution": resolution}
        db.execute("UPDATE codex_interaction SET state='ended',review_json=? WHERE request_id=?",
                   (dumps(review), request["request_id"]))
        _codex_confirm_reply(db, action, request, resolution)
        return

    method = event["method"]
    if request.get("method") != method:
        return
    review = {key: event[key] for key in ("params", "blocking", "options", "request", "file_changes",
                                        "scope_native_record_ref", "scope_sha256", "respondable", "limitation") if key in event}
    review.update(kind=event["callback_kind"], native_record_ref=event["native_record_ref"],
                  review_sha256=event["scope_sha256"])
    if rows:
        for row in rows:
            if row["state"] != "pending":
                continue
            saved = json.loads(row["review_json"])
            if row["method"] != method or saved["review_sha256"] != review["review_sha256"]:
                db.execute("UPDATE codex_interaction SET state='conflict',generation=generation+1 WHERE request_id=?",
                           (row["request_id"],))
            elif saved["request"] == request and event["respondable"] is False:
                saved.update(respondable=False, withdrawal_ref=event["native_record_ref"])
                db.execute("UPDATE codex_interaction SET state='unrespondable',review_json=? WHERE request_id=?",
                           (dumps(saved), row["request_id"]))
        return
    if codex_reply_attempted(db, turn["task_id"], request, review["scope_sha256"]):
        return
    generation = 1
    for previous in db.execute("SELECT * FROM codex_interaction WHERE turn_id=? AND native_rpc_json=? "
                               "AND method=? ORDER BY generation DESC", (turn_id, native_key, method)):
        saved = json.loads(previous["review_json"])
        if codex_request_key(saved.get("request", {})) != codex_request_key(request):
            continue
        if previous["state"] not in {"pending", "unobservable", "unrespondable"} or saved["scope_sha256"] != review["scope_sha256"]:
            return
        generation = previous["generation"] + 1
        db.execute("UPDATE codex_interaction SET state='unobservable' WHERE request_id=?", (previous["request_id"],))
        break
    state = "pending" if event["respondable"] else "unrespondable"
    db.execute("INSERT INTO codex_interaction VALUES(?,?,?,?,?,?,?,?,?,?)",
               (new_id(), turn["task_id"], turn["operation_id"], turn_id, connection, native_key, method, generation,
                dumps(review), state))
    if not event["respondable"] and event.get("limitation"):
        _codex_diagnostic(db, task_row(db, turn["task_id"]), operation_row(db, turn["operation_id"], "codex"),
                          {**event, "code": event["limitation"]})


def codex_request_key(request):
    return tuple(request.get(key) for key in (
        "thread_id", "native_turn_id", "rpc_id", "method", "item_id", "approval_id", "server_name",
    ))


def _recorded_callback_request(raw):
    method, frame = raw.get("method"), raw.get("frame")
    if (raw.get("direction") != "in" or "pending_frame_sha256" in raw
            or not isinstance(method, str) or method not in METHODS
            or not isinstance(frame, dict) or frame.get("method") != method or not rpc_id(frame.get("id"))):
        return None
    params = frame.get("params")
    thread_id, turn_id = raw.get("thread_id"), raw.get("native_turn_id")
    if (not isinstance(params, dict) or not text_id(thread_id) or not text_id(turn_id)
            or (params.get("threadId"), params.get("turnId")) != (thread_id, turn_id)
            or not text_id(raw.get("connection_id")) or type(raw.get("owner_epoch")) is not int):
        return None
    request = {"thread_id": thread_id, "native_turn_id": turn_id, "rpc_id": frame["id"], "method": method}
    for field, native in (("item_id", "itemId"), ("approval_id", "approvalId"), ("server_name", "serverName")):
        if text_id(params.get(native)):
            request[field] = params[native]
    return request


def recorded_callback_scope(raw):
    """Read the verified request scope just before the driver's lookup."""
    request = _recorded_callback_request(raw)
    if request is None:
        return None
    method, params = raw["method"], raw["frame"]["params"]
    if method == FILE:
        scope = raw.get("scope_sha256")
        if not text_id(scope) or not isinstance(raw.get("scope_native_record_ref"), dict):
            return None
    else:
        try:
            scope = decode_callback(method, params, None).scope_sha256
        except CodexError:
            return None
    return raw["connection_id"], raw["owner_epoch"], codex_request_key(request), scope


def _callback_event_source(db, original, event):
    if (original is None or original["kind"] != "native_record"
            or evidence_ref(original) != event.get("native_record_ref")):
        return False
    raw = _callback_row_payload(db, original)
    if raw is None:
        return False
    verified = _verify_callback_record(db, event, raw, source_event_id=original["event_id"])
    if verified is None:
        return False
    callback, identity_key = verified
    request = event.get("request")
    if (identity_key != original["event_sha256"] or not isinstance(request, dict) or not rpc_id(request.get("rpc_id"))
            or type(request.get("owner_epoch")) is not int
            or (request.get("connection_id"), request.get("owner_epoch")) != (event["connection_id"], event["owner_epoch"])
            or codex_request_key(request) != codex_request_key(_recorded_callback_request(raw))):
        return False
    scope_ref = raw["scope_native_record_ref"] if raw["method"] == FILE else evidence_ref(original)
    return (callback.method == event.get("method") and callback.params == event.get("params")
            and scope_ref == event.get("scope_native_record_ref") and callback.changes == event.get("file_changes")
            and callback.scope_sha256 == event.get("scope_sha256") and list(callback.options) == event.get("options")
            and callback.kind == event.get("callback_kind") and callback.blocking is event.get("blocking"))


def _callback_ref_event_id(ref):
    event_id = ref.get("event_id") if isinstance(ref, dict) else None
    return event_id if type(event_id) is int and 0 < event_id < 2**63 else None


def _callback_row_payload(db, row):
    payload = decode_payload(db, row)
    if payload is None:
        return None
    try:
        raw = json.loads(payload)
    except ValueError:
        return None
    if (not isinstance(raw, dict) or type(raw.get("owner_epoch")) is not int
            or any(raw.get(field) != row[field] for field in (
                "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch",
            ))):
        return None
    return raw


def _callback_source_row(db, event, event_id):
    row = db.execute("""
        SELECT * FROM codex_evidence WHERE event_id=? AND task_id=? AND connection_id=? AND owner_epoch=?
          AND kind='native_record'
    """, (event_id, event["task_id"], event["connection_id"], event["owner_epoch"])).fetchone()
    if (row is None or row["operation_id"] not in (None, event["operation_id"]) or row["turn_id"] not in (None, event["turn_id"])):
        return None
    return row


def _historical_file_scope_request(db, event, source, scope_ref, source_event_id):
    thread_id, turn_id = event["thread_id"], event["native_turn_id"]
    ident = source["frame"].get("id")
    result = source["frame"].get("result")
    if (not rpc_id(ident) or type(ident) is int and not -(2**63) <= ident < 2**63
            or source.get("native_turn_id") != turn_id or "error" in source["frame"] or "method" in source["frame"]
            or not isinstance(result, dict) or result.get("threadId", thread_id) != thread_id):
        return False
    candidates = db.execute("""
        SELECT * FROM codex_evidence
        WHERE task_id=? AND connection_id=? AND owner_epoch=? AND operation_id=? AND turn_id=?
          AND kind='native_record' AND event_id<?
          AND (payload IS NULL AND pack_kind IN (3,5) AND body_id IS NULL OR CASE WHEN json_valid(payload) THEN
            json_extract(payload,'$.direction')='out' AND json_extract(payload,'$.method')='thread/items/list'
            AND json_extract(payload,'$.frame.method')='thread/items/list'
            AND json_type(payload,'$.frame.id')=? AND json_extract(payload,'$.frame.id')=?
            AND json_extract(payload,'$.frame.params.threadId')=? AND json_extract(payload,'$.frame.params.turnId')=?
          ELSE 0 END)
        ORDER BY event_id DESC
    """, (event["task_id"], event["connection_id"], event["owner_epoch"], event["operation_id"], event["turn_id"],
          scope_ref["event_id"],
          "integer" if type(ident) is int else "text", ident, thread_id, turn_id))
    for request in candidates:
        raw = _callback_row_payload(db, request)
        if raw is None:
            return False
        frame = raw.get("frame")
        if raw.get("direction") != "out" or raw.get("method") != "thread/items/list" or not isinstance(frame, dict):
            continue
        params = frame.get("params")
        if (frame.get("method") != "thread/items/list" or type(frame.get("id")) is not type(ident) or frame["id"] != ident
                or not isinstance(params, dict) or (params.get("threadId"), params.get("turnId")) != (thread_id, turn_id)):
            continue
        if request["event_sha256"] != request["sha256"] or (
                raw.get("thread_id"), raw.get("native_turn_id")) != (thread_id, turn_id):
            return False
        break
    else:
        return False
    consumed = db.execute("""
        SELECT * FROM codex_evidence
        WHERE task_id=? AND connection_id=? AND owner_epoch=? AND operation_id=? AND turn_id=?
          AND kind='native_record' AND event_id>? AND (? IS NULL OR event_id<?)
          AND CASE WHEN json_valid(payload) THEN
            json_extract(payload,'$.direction')='local' AND json_extract(payload,'$.method')='thread/items/list'
            AND json_type(payload,'$.frame.consumed_file_page_ref.event_id')='integer'
            AND json_extract(payload,'$.frame.consumed_file_page_ref.event_id')=?
          ELSE 0 END
        ORDER BY event_id LIMIT 1
    """, (event["task_id"], event["connection_id"], event["owner_epoch"], event["operation_id"], event["turn_id"],
          scope_ref["event_id"], source_event_id, source_event_id, scope_ref["event_id"])).fetchone()
    if consumed is None or consumed["event_sha256"] != consumed["sha256"]:
        return False
    raw = _callback_row_payload(db, consumed)
    return (raw is not None and (raw.get("thread_id"), raw.get("native_turn_id"), raw["frame"]["consumed_file_page_ref"])
            == (thread_id, turn_id, scope_ref))


def _file_scope_changes(source, thread_id, turn_id, item_id):
    method, frame = source.get("method"), source.get("frame")
    if not isinstance(frame, dict):
        return None
    if method == "thread/items/list":
        result = frame.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("data"), list):
            return None
        for entry in result["data"]:
            if not isinstance(entry, dict):
                continue
            item = entry.get("item", {})
            if (entry.get("turnId") == turn_id and entry.get("outputDeferred", False) is False
                    and isinstance(item, dict) and item.get("id") == item_id and item.get("type") == "fileChange"):
                return item.get("changes")
        return None
    params = frame.get("params")
    if (frame.get("method") != method or "id" in frame or not isinstance(params, dict)
            or (params.get("threadId"), params.get("turnId")) != (thread_id, turn_id)):
        return None
    if method == "item/fileChange/patchUpdated" and params.get("itemId") == item_id:
        return params.get("changes")
    if method in ("item/started", "item/completed"):
        item = params.get("item")
        if isinstance(item, dict) and (item.get("id"), item.get("type")) == (item_id, "fileChange"):
            return item.get("changes")
    return None


def _verified_file_scope(db, event, scope_ref, item_id, source_event_id):
    scope_id = _callback_ref_event_id(scope_ref)
    if scope_id is None or source_event_id is not None and scope_id >= source_event_id:
        return None
    row = _callback_source_row(db, event, scope_id)
    if row is None or evidence_ref(row) != scope_ref:
        return None
    source = _callback_row_payload(db, row)
    thread_id, turn_id = event["thread_id"], event["native_turn_id"]
    if (source is None or source.get("direction") != "in" or source.get("thread_id") != thread_id
            or source.get("native_turn_id") not in (None, turn_id) or "capture_native_record_ref" in source
            or received_frame_key(source, row["connection_id"], row["owner_epoch"]) != row["event_sha256"]):
        return None
    changes = _file_scope_changes(source, thread_id, turn_id, item_id)
    if changes is None or (source["method"] == "thread/items/list"
                           and not _historical_file_scope_request(db, event, source, scope_ref, source_event_id)):
        return None
    return changes


def _verify_callback_record(db, event, raw, *, source_event_id=None, capture_sequence=None):
    """Verify the same inbound frame and identity at creation and publication."""
    request = _recorded_callback_request(raw)
    if (request is None or "pending_record_ref" in raw or not text_id(event.get("turn_id"))
            or any(raw.get(field) != event.get(field) for field in (
                "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch", "thread_id", "native_turn_id",
            ))):
        return None
    if "capture_native_record_ref" in raw:
        capture = _callback_capture_source(db, event, raw, raw["capture_native_record_ref"])
        if (capture is None or "receive_seq" in raw or "scope_sha256" not in raw
                or source_event_id is not None and capture["event_id"] >= source_event_id
                or capture_sequence is not None and capture["receive_seq"] != capture_sequence):
            return None
        event_key = fingerprint(["codex_verified_callback", capture["event_id"]])
    else:
        event_key = received_frame_key(raw, event["connection_id"], event["owner_epoch"])
        if event_key is None:
            return None
    changes = None
    if raw["method"] == FILE:
        changes = _verified_file_scope(db, event, raw.get("scope_native_record_ref"), request.get("item_id"), source_event_id)
        if changes is None or "scope_sha256" not in raw:
            return None
    try:
        callback = decode_callback(raw["method"], raw["frame"]["params"], changes)
    except CodexError:
        return None
    if "scope_sha256" in raw and raw["scope_sha256"] != callback.scope_sha256:
        return None
    return callback, event_key


def _callback_capture_source(db, event, raw, receipt):
    receipt_id = _callback_ref_event_id(receipt)
    if receipt_id is None:
        return None
    row = _callback_source_row(db, event, receipt_id)
    if row is None or receipt != evidence_ref(row):
        return None
    captured = _callback_row_payload(db, row)
    thread_id, turn_id = raw["thread_id"], raw["native_turn_id"]
    if (captured is None or captured.get("direction") != "in" or captured.get("method") != raw["method"]
            or "capture_native_record_ref" in captured or "pending_record_ref" in captured
            or captured.get("thread_id") != thread_id or captured.get("native_turn_id") not in (None, turn_id)
            or received_frame_key(captured, row["connection_id"], row["owner_epoch"]) != row["event_sha256"]):
        return None
    frame, native = captured.get("frame"), raw["frame"]
    if (not isinstance(frame, dict) or frame.get("method") != native["method"]
            or not rpc_id(frame.get("id")) or type(frame["id"]) is not type(native.get("id"))
            or frame["id"] != native["id"]):
        return None
    retained = frame.get("params")
    if (not isinstance(retained, dict) or (retained.get("threadId"), retained.get("turnId")) != (thread_id, turn_id)
            or captured.get("pending_frame_sha256") != fingerprint(native)):
        return None
    return {**captured, "event_id": row["event_id"]}


def codex_reply_attempted(db, task_id, request, scope_sha256):
    rows = db.execute("""
        SELECT i.review_json FROM codex_interaction i JOIN codex_task_turn t USING(turn_id)
        JOIN codex_action a USING(request_id)
        WHERE i.task_id=? AND i.native_rpc_json=? AND i.method=?
          AND t.thread_id=? AND t.native_turn_id=?
          AND (a.phase IN ('sent','confirmed','unknown') OR (a.phase='attempting' AND i.connection_id<>?))
        """, (task_id, dumps(request["rpc_id"]), request["method"], request["thread_id"], request["native_turn_id"],
              request["connection_id"]))
    key = codex_request_key(request)
    for row in rows:
        review = json.loads(row["review_json"])
        if review.get("scope_sha256") == scope_sha256 and codex_request_key(review.get("request", {})) == key:
            return True
    return False


def _usage_delta(db, turn, event):
    from chancery.usage.codex import UsageSnapshot, assess_usage

    def snapshot_of(fact):
        return UsageSnapshot.from_event({"threadId": fact["thread_id"], "turnId": fact["native_turn_id"],
                                         "tokenUsage": {"total": fact["total"], "last": fact["last"]}})

    front = db.execute("""
        SELECT e.*,t.session_prompt_seq
        FROM codex_usage_frontier f JOIN codex_usage_snapshot u USING(event_id)
        JOIN codex_evidence e USING(event_id) JOIN codex_task_turn t USING(turn_id)
        WHERE f.thread_id=?
        """, (turn["thread_id"],)).fetchone()
    parts, issues, advance = {}, [], False
    payload = decode_payload(db, front)
    if front is not None and payload is None:
        issues.append("stored Codex usage baseline failed verification")
    else:
        previous = snapshot_of(json.loads(payload)) if payload is not None else None
        # A turn terminal does not certify its most recent cumulative snapshot.
        assessment = assess_usage(snapshot_of(event), previous,
                                  new_thread=front is None and turn["session_prompt_seq"] == 1,
                                  late=front is not None and front["session_prompt_seq"] > turn["session_prompt_seq"])
        names = {"totalTokens": "total_tokens", "inputTokens": "input_tokens", "cachedInputTokens": "cache_read_tokens",
                 "cacheWriteInputTokens": "cache_write_tokens", "outputTokens": "output_tokens",
                 "reasoningOutputTokens": "reasoning_output_tokens"}
        parts = {names.get(key, key): value for key, value in (assessment.delta or {}).items()}
        if assessment.state == "unknown":
            issues.append(assessment.reason or "Codex usage could not be attributed to the original turn")
        advance = assessment.advance
    return parts, issues, advance


def _codex_usage(db, turn, event):
    index = fingerprint(event["snapshot_key"])
    if db.execute("SELECT 1 FROM codex_usage_snapshot WHERE turn_id=? AND total_sha256=?",
                  (turn["turn_id"], index)).fetchone() is not None:
        return
    parts, issues, advance = _usage_delta(db, turn, event)
    db.execute("INSERT INTO codex_usage_snapshot VALUES(?,?,?,?,?)",
               (event["event_id"], turn["turn_id"], index, dumps(parts), dumps(issues)))
    if parts and turn["terminal_kind"] is None and turn["connection_id"] == event["connection_id"]:
        outcome = json.loads(turn["outcome_json"])
        saved = outcome.get("progress_pending", outcome.get("progress", {})).get("tokens", {})
        tokens = {key: saved.get(key, 0) + value for key, value in parts.items()}
        _codex_progress(db, turn, {"tokens": {**tokens, "provisional": True}})
    if advance:
        db.execute("INSERT INTO codex_usage_frontier VALUES(?,?) ON CONFLICT(thread_id) DO UPDATE SET event_id=excluded.event_id",
                   (turn["thread_id"], event["event_id"]))


def _diagnostic_facts(event, op, turn_id, code):
    diagnostic = {"origin": code, "code": code, "operation_id": op, "turn_id": turn_id,
                  "native_record_ref": event["native_record_ref"]}
    for field in ("method", "mode", "request", "thread_id", "native_turn_id", "raw_error", "message",
                  "client_user_message_id", "affects_execution", *_EFFORT_RECEIPT_FIELDS):
        if field in event:
            diagnostic[field] = event[field]
    return diagnostic | diagnostic_write_facts(event)


def _codex_diagnostic(db, task, operation, event):
    op = operation["operation_id"] if operation is not None else task["current_operation_id"]
    if op is None:
        return
    turn = turn_row(db, op, "codex")
    code = event.get("code") or event.get("reason") or event["kind"]
    if operation is None:
        operation = operation_row(db, op, "codex")
    outcome = json.loads(operation["outcome_json"])
    if event.get("affects_execution") is False:
        source = json.loads(turn["outcome_json"]) if turn is not None else outcome
        saved = source.get("progress_diagnostics", [])
        facts = {"code": code, "method": event.get("method"), "affects_execution": False,
                 **diagnostic_write_facts(event)}
        match = next((item for item in saved if all(item.get(key) == value for key, value in facts.items())), None)
        if match is None:
            saved.append({**facts, "count": 1})
        else:
            match["count"] += 1
        if turn is None:
            set_outcome(db, op, provider="codex", progress_diagnostics=saved)
        else:
            db.execute("UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.progress_diagnostics',json(?)) "
                       "WHERE turn_id=?", (dumps(saved), turn["turn_id"]))
        return
    if turn is not None and turn["terminal_kind"] is not None:
        answer_read = event.get("answer_read") or event.get("method") in {"thread/read", "thread/turns/list"}
        if event["turn_id"] == turn["turn_id"] and answer_read:
            _codex_answer(db, turn, {**event, "reason": code})
            return
        if event["kind"] == "observation_ended":
            return
    saved = outcome.get("diagnostic")
    if outcome.get("state") == "failed" and saved:
        return
    resume_refused = code == "native_owner_conflict" and event.get("method") == "thread/resume" and turn is None
    if event.get("defer_failure") and not resume_refused:
        return
    diagnostic = _diagnostic_facts(event, op, event["turn_id"], code)
    if saved is not None and saved.get("code") == code and not any(key in event for key in _EFFORT_RECEIPT_FIELDS):
        diagnostic.update({key: saved[key] for key in _EFFORT_RECEIPT_FIELDS if key in saved})
    if event.get("native_prompt_send_unknown"):
        set_outcome(db, op, provider="codex", native_prompt_send_unknown=True)
    if code == "native_history_terminal_unconfirmed":
        # Keep the actionable callback diagnostic visible. The incomplete history
        # still supplies the local end of the observation without confirming a stop.
        if saved is not None and saved.get("request") is not None:
            finish_observation(db, op, "unknown", code, provider="codex")
            return
    if event["kind"] == "observation_ended" or resume_refused:
        prompt = prompt_action(db, op, "codex")
        state = "failed" if event.get("not_sent") or prompt["phase"] in {"intent", "not_sent"} else "unknown"
        finish_observation(db, op, state, code, diagnostic=diagnostic, provider="codex")
    else:
        set_outcome(db, op, provider="codex", diagnostic=diagnostic)
