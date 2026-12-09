"""Shared task recovery observations."""

import json

from chancery.common import ToolError, utc_now
from chancery.policy.selection import RouteBinding
from chancery.state import StateError
from chancery.state import task_claims
from chancery.state.v026 import OperationRef
from .records import finish_observation, operation_row, set_outcome, task_recovery_pending


NATIVE_RECOVERY_UNAVAILABLE = "native_session_recovery_unavailable"
NATIVE_RECOVERY_UNVERIFIED = "native_session_recovery_unverified"
NATIVE_RECOVERY_EXHAUSTED = "native_session_recovery_retry_exhausted"
_NATIVE_RECOVERY_ATTEMPTS = 3
_REQUEST_REFUSALS = {-32700, -32600, -32601, -32602}
_LOCAL_REFUSALS = {"native_session_unavailable", "auth_required", "local_capability_rejection", "local_executable_lookup"}
_TEMPORARY_FAILURES = {
    "native_initialization", "native_rpc_timeout", "native_connection_lost",
    "native_transport", "native_write_failed", "native_receive_persistence_busy", "native_owner_conflict",
}


class ReadAccess:
    """Reuse route checks while building heads from one read snapshot."""

    def __init__(self, page=None):
        self.page = page
        self._policy = None
        self._policy_error = None
        self._programs = {}
        self._selections = {}

    def policy(self, service, load):
        if self._policy is None and self._policy_error is None:
            try:
                document = load(service.state.root).document
                binding = service.settings.get("policy_binding") or RouteBinding.from_settings(service.settings)
                self._policy = document, binding
            except ToolError as exc:
                self._policy_error = exc
        self._raise(self._policy_error)
        return self._policy

    @staticmethod
    def _raise(error):
        if error is not None:
            # Native-access reporting adds task-specific details to the error.
            raise ToolError(error.code, str(error), may_have_sent=error.may_have_sent, **error.details)

    def check_program(self, service, task, route):
        provider = task["provider"]
        # Codex executable resolution can vary with workspace.
        key = provider, task["workspace"] if provider == "codex" else None
        if key not in self._programs:
            try:
                service._check_native_program(task, route)
            except ToolError as exc:
                self._programs[key] = exc
            else:
                self._programs[key] = None
        self._raise(self._programs[key])

    def check_selection(self, key, check, *args, **kwargs):
        if key not in self._selections:
            try:
                check(*args, **kwargs)
            except ToolError as exc:
                self._selections[key] = exc
            else:
                self._selections[key] = None
        self._raise(self._selections[key])


def held_claim(state, task):
    try:
        return task_claims.held(state.root, task["task_id"], json.loads(task["head_json"]).get("lock_identity"))
    except (OSError, StateError):
        return None


def claim_is_writer(state, task, claim):
    facts = json.loads(task["head_json"])
    if (claim is None or claim["owner_id"] != task["owner_id"]
            or claim["claim_id"] != facts.get("owner_claim_id") or task_recovery_pending(task, facts)):
        return False
    try:
        guard = state.try_task_lock(task["task_id"], facts.get("lock_identity"))
    except (OSError, StateError):
        return False
    if guard is not None:
        guard.close()
        return False
    return True


def recovery_observation(state, task, *, queued=None):
    claim = held_claim(state, task)
    if claim is not None:
        if claim_is_writer(state, task, claim):
            return None
        return {**(queued or {"state": "in_progress", "reason": "recovery_in_progress"}), "owner_id": claim["owner_id"]}
    if queued is None and not (task["owner_id"] or task["active_operation_id"]):
        return None
    try:
        guard = state.try_task_lock(task["task_id"], json.loads(task["head_json"]).get("lock_identity"))
    except (OSError, StateError):
        return None
    if guard is None:
        if task_recovery_pending(task):
            return {"state": "in_progress", "reason": "recovery_in_progress", "owner_id": task["owner_id"]}
        return None
    guard.close()
    return queued or {"state": "in_progress", "reason": "recovery_in_progress"}


def native_recovery_disposition(code, origin, raw_error, source):
    """Classify matched request refusals separately from temporary I/O failures."""
    rpc_code = raw_error.get("code") if isinstance(raw_error, dict) and source is not None else None
    if code == "native_owner_conflict":
        return "retryable"
    if origin in _LOCAL_REFUSALS:
        return "refused"
    if type(rpc_code) is int:
        if rpc_code in _REQUEST_REFUSALS:
            return "refused"
        if rpc_code == -32603:
            return "retryable"
        return "unverified"
    if code == "native_protocol_unsupported" and source is not None and raw_error is None:
        return "refused"
    if code in _TEMPORARY_FAILURES:
        return "retryable"
    return "unverified"


def record_native_recovery_failure(db, state, task, op, turn, *, code, origin, raw_error, source, source_ref):
    provider = task["provider"]
    previous = json.loads(operation_row(db, op, provider)["outcome_json"])
    disposition = native_recovery_disposition(code, origin, raw_error, source)
    failures = previous.get("native_recovery_attempts", 0)
    retry = disposition == "retryable"
    if retry:
        failures += 1
        retry = failures < _NATIVE_RECOVERY_ATTEMPTS
        set_outcome(db, op, provider=provider, native_recovery_attempts=failures)
    reason = (NATIVE_RECOVERY_EXHAUSTED if disposition == "retryable" and not retry else
              NATIVE_RECOVERY_UNVERIFIED if disposition == "unverified" else NATIVE_RECOVERY_UNAVAILABLE)
    turn_id = turn["turn_id"] if turn is not None else None
    diagnostic = {"origin": origin, "code": reason, "operation_id": op, "turn_id": turn_id,
                  "native_record_ref": source}
    if isinstance(raw_error, dict) and type(rpc_code := raw_error.get("code")) is int:
        diagnostic["native_rpc_code"] = rpc_code
    finish_observation(db, op, "failed" if disposition == "refused" else "unknown", reason,
                       provider=provider, diagnostic=diagnostic, supersede_unknown=True)
    operation = OperationRef(provider, task["task_id"], op)
    binding = {"provider": provider, "state_root_id": state.state_root_id, "task_id": operation.task_id,
               "operation_id": op, "turn_id": turn_id}
    state.evidence_store.record_outcome(db, operation, "unknown", {
        "binding": binding, "observed_at": utc_now(), "source_ref": source_ref, "reason": reason,
    })
    return retry
