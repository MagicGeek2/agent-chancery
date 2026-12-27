"""Bind Codex app-server evidence to a durably admitted Chancery task."""

from __future__ import annotations

from collections import deque
from contextlib import nullcontext, contextmanager
from copy import deepcopy
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
import re
import sqlite3
from threading import Lock
from time import monotonic, sleep

from chancery import __version__
from chancery.agents.codex_catalog import CODEX_LIVE_QUOTA_READ_SECONDS
from chancery.codex_permissions import native_params, observed_permissions
from chancery.common import ToolError, dumps, fingerprint, rpc_id
from chancery.native import NativeError, compose_prompt
from chancery.native.codex import CodexError
from chancery.native.codex.callbacks import (
    COMMAND, ELICITATION, FILE, METHODS, SENSITIVE_PREFIXES, Callback, build_reply, decode_callback, reply_evidence,
)
from chancery.native.codex.connection import (
    DIAGNOSTIC_LINE_BYTES, DIAGNOSTIC_TIMEOUT, AppServer, Packet, ReceiveDiagnostic, ReceivePrefixPending,
    app_server_argv, child_environment, is_chancery_mcp, queue_receive_diagnostic,
)
from chancery.native.codex.history import (
    Answer, HISTORY_METHODS, HistoryItem, ItemPages, ItemScan, TERMINAL_STATES, list_items, list_turns,
    optional_strings, read_persisted_item, text_id,
)
from chancery.native.codex.progress import TOOL_ITEMS, TOOL_STATES, diff_file_count, program_name
from chancery.native.codex.rollout import read_turn_contexts
from chancery.native.codex.settings import native_service_tier, observed_service_tier
from chancery.native.codex.wire_shape import (
    KNOWN_ITEM_TYPES, active_flag_known, file_changes_shape, json_integer, method_field_shape, native_field_shape,
    protected_payload_issue, protected_payload_shape, thread_config_value_shape,
)
from chancery.state import codex_observation, write_busy
from chancery.text import commentary_excerpt, contains_credentials, plan_steps
from chancery.usage.codex import UsageSnapshot


_THREAD_CONFIG = (
    "model", "modelProvider", "reasoningEffort", "approvalPolicy", "approvalsReviewer", "sandbox", "cwd", "serviceTier",
)
_MODEL_FIELDS = {"model": "model", "reasoning_effort": "reasoningEffort"}
_THREAD_METADATA = ("id", "historyMode", "status", "cliVersion", "source")
_TURN_FIELDS = ("id", "rootTurnId", "status", "startedAt", "completedAt", "durationMs", "itemsView", "error")
_ITEM_CONTENT = {"userMessage": ("clientId",), "agentMessage": ("text", "phase"), "fileChange": ("changes",)}
_REJECTED_REQUEST_FIELDS = ("threadId", "turnId", "mode", "itemId", "approvalId", "serverName")
_THREAD_REPLIES = {"thread/start", "thread/read", "thread/resume"}
_KNOWN_THREAD_STATUSES = {"idle", "active", "notLoaded", "systemError"}
_PROTECTED_REPLIES = _THREAD_REPLIES | HISTORY_METHODS | {
    "initialize", "thread/settings/update", "turn/start", "turn/interrupt", "turn/steer",
}
_TURN_NOTIFICATIONS = {"turn/started", "turn/completed"}
_ITEM_NOTIFICATIONS = {"item/started", "item/completed"}
_ITEM_UPDATES = {"item/agentMessage/delta", "item/fileChange/patchUpdated"}
_PROGRESS_NOTIFICATIONS = {"turn/plan/updated", "turn/diff/updated"}
_MODEL_NOTIFICATION = "model/rerouted"
_DELTA_METHOD = "item/agentMessage/delta"
_OPT_OUT_NOTIFICATIONS = ("account/rateLimits/updated",)
_PROTECTED_NOTIFICATIONS = _TURN_NOTIFICATIONS | _ITEM_NOTIFICATIONS | _PROGRESS_NOTIFICATIONS | {
    "thread/started", "thread/settings/updated", "thread/status/changed",
}
_NOTIFICATIONS = _PROGRESS_NOTIFICATIONS | {
    "thread/started", "thread/status/changed", "thread/settings/updated", "turn/started", "turn/completed",
    "item/started", "item/completed", "item/agentMessage/delta", "item/fileChange/patchUpdated",
    "serverRequest/resolved", "thread/tokenUsage/updated", _MODEL_NOTIFICATION,
}
_REQUEST_METHODS = METHODS | {
    "item/tool/call", "account/chatgptAuthTokens/refresh", "attestation/generate", "applyPatchApproval",
    "execCommandApproval",
}
_AUTH_ERROR = re.compile(
    r"401 unauthorized|403 forbidden|http\s+401|status(?: code)?\s*[:=]?\s*401\b|"
    r"token.+(?:expired|invalid)|authentication (?:failed|required)|not logged in|"
    r"(?:refresh|restore).{0,40}(?:auth|access) token|bearer\s+\S+",
    re.IGNORECASE,
)
_ANSWER_RETRYABLE = {"native_rpc_timeout", "native_rpc_error", "native_write_intent_unavailable"}
_ITEM_READ_REQUEST_ERRORS = {-32700, -32600, -32601, -32602}
_START_DECODE_GRACE = 0.25
_RECEIVE_RETRY_DELAY = 0.05
_RECEIVE_RETRY_MAX = 0.5
_DELTA_BATCH_FRAMES = 24
_DELTA_BATCH_BYTES = 128 * 1024
_DELTA_BATCH_SECONDS = 0.002
_IGNORED_REPORT_FRAMES = 64
_IGNORED_REPORT_INTERVAL = 0.2
RECEIVE_DRAIN_TIMEOUT = 1.0
_TURN_SETTINGS_RETRY_DELAY = 0.25
_TURN_SETTINGS_READ_TIMEOUT = 0.75


class ReceiveStopped(Exception):
    """The controller has requested transport retirement."""


class ReceiveWriteBusy(Exception):
    """The receive commit could not enter the controller's event gate in time."""


class _ReceiveArchived(Exception):
    """The physical record is durable during shutdown."""


def receive_write_busy(error):
    return isinstance(error, ReceiveWriteBusy) or write_busy(error)


@dataclass(frozen=True)
class CodexBinding:
    task_id: str
    operation_id: str | None = None
    turn_id: str | None = None
    action_id: str | None = None
    attempt_no: int | None = None
    steer_id: str | None = None


@dataclass
class _ReceiveReport:
    line: str
    sequences: tuple[int, ...]
    attempt: ReceiveDiagnostic | None = None
    retry_at: float = 0.0
    failed: bool = False


@dataclass
class _Prompt:
    binding: CodexBinding
    client_id: str
    write_status: str = "not_started"
    settings: list[tuple[dict, dict]] = field(default_factory=list)
    service_tier_ref: tuple[str, dict] | None = None
    receipt_rpc_id: int | None = None
    receipt_deadline: float = 0
    receipt_response: tuple[dict, dict] | None = None
    recovery_started: bool = False
    history_conflict: bool = False
    history: _StartHistory | None = None

    @property
    def written(self) -> bool:
        return self.write_status == "written"


@dataclass
class _WriteReceipt:
    method: str
    fields: dict
    data: dict
    record_ref: dict | None = None


@dataclass(frozen=True)
class _StartReply:
    native_id: str
    ref: dict


@dataclass(frozen=True)
class _RecoveredTurn:
    native_id: str
    method: str
    ref: dict
    items: ItemScan | None = None
    terminal_before_items: str | None = None


@dataclass
class _StartHistory:
    turns: dict[str, tuple[dict, dict]] = field(default_factory=dict)
    fault: tuple[str, CodexError] | None = None
    match: _RecoveredTurn | None = None
    scans: dict[str, tuple[ItemScan | None, str | None]] = field(default_factory=dict)
    other_inputs: set[str] = field(default_factory=set)
    observed_claims: set[tuple[str, str]] = field(default_factory=set)

    def retain(self, earlier: _StartHistory) -> None:
        self.other_inputs.update(earlier.other_inputs)
        self.observed_claims.update(earlier.observed_claims)
        for ident, entry in earlier.turns.items():
            current = self.turns.get(ident)
            if current is None or (_history_terminal(entry[0]) and not _history_terminal(current[0])):
                self.turns[ident] = entry
        for ident, scan in earlier.scans.items():
            items, stopped = self.scans.get(ident, (None, None))
            if items is None or (stopped is None and scan[0] is not None and scan[1] is not None):
                self.scans[ident] = scan


@dataclass
class _Turn:
    binding: CodexBinding
    native_id: str
    client_id: str
    from_start: bool
    answer: Answer = field(default_factory=Answer)
    started: bool = False
    recovered_active: bool = False
    terminal: tuple[dict, str, dict] | None = None
    saved_terminal: bool = False
    saved_status: str | None = None
    recovery_ref: dict | None = None
    answer_published: bool = False
    answer_reason: str | None = None
    deferred_answer: tuple[str, ItemScan] | None = None
    tool_ids: set[str] = field(default_factory=set)
    running_tools: set[str] = field(default_factory=set)
    recent_tools: dict[str, dict] = field(default_factory=dict)

    @property
    def stopped(self):
        return self.saved_terminal or self.terminal is not None


@dataclass
class _ItemRead:
    turn: _Turn
    pages: ItemPages
    response: tuple[dict, dict] | None = None
    rpc_id: int | None = None
    write_ref: dict | None = None
    deadline: float = 0
    page_requests: list[dict] = field(default_factory=list)

    @property
    def wake_at(self) -> float:
        return self.deadline if self.rpc_id is not None and self.response is None else 0


@dataclass
class _AnswerRead(_ItemRead):
    ready: ItemScan | None = None
    deferred: HistoryItem | None = None
    hydrated: HistoryItem | None = None
    hydration_done: bool = False
    retry_at: float = 0
    retry_delay: float = 0.1


@dataclass(frozen=True)
class _DeferredFrame:
    packet: Packet
    record_ref: dict | None


@dataclass
class _FileRead(_ItemRead):
    requests: list[_DeferredFrame] = field(default_factory=list)


@dataclass
class _Request:
    turn: _Turn
    callback: Callback
    identity: dict
    record_ref: dict
    scope_ref: dict
    attempted: bool = False
    changed: bool = False


def _object(value) -> dict:
    return value if isinstance(value, dict) else {}


def _pick(value, keys) -> dict:
    return {key: value[key] for key in keys if key in value}


def _verified_fields(value: dict, keys, shape) -> dict:
    return {key: value[key] for key in keys if key in value and shape(key, value[key])}


def _item_identity(item) -> bool:
    return isinstance(item, dict) and text_id(item.get("id")) and text_id(item.get("type"))


def _history_identity(entry) -> bool:
    return isinstance(entry, dict) and text_id(entry.get("turnId")) and _item_identity(entry.get("item"))


def _critical_payload_shape(method: str, value) -> bool:
    """Check fields needed to interpret this operation, independent of the archival schema."""
    if not isinstance(value, dict):
        return False
    if method == "initialize":
        return isinstance(value.get("userAgent"), str)
    if method in _THREAD_REPLIES or method == "thread/started":
        thread = _object(value.get("thread"))
        return text_id(thread.get("id")) and (
            method in ("thread/started", "thread/read") or text_id(_object(thread.get("status")).get("type"))
        )
    if method == "turn/start":
        return text_id(_object(value.get("turn")).get("id")) and (
            "threadId" not in value or text_id(value["threadId"])
        )
    if method in {"turn/interrupt", "thread/settings/update"}:
        return True
    if method == "turn/steer":
        return text_id(value.get("turnId"))
    if method in HISTORY_METHODS:
        data, cursor = value.get("data"), value.get("nextCursor")
        if not isinstance(data, list) or (
            method != "thread/items/read" and cursor is not None and not isinstance(cursor, str)
        ):
            return False
        if method == "thread/turns/list":
            return all(text_id(_object(entry).get("id")) for entry in data)
        return all(_history_identity(entry) for entry in data)
    if not text_id(value.get("threadId")):
        return False
    if method == "thread/status/changed":
        return text_id(_object(value.get("status")).get("type"))
    if method == "thread/settings/updated":
        return isinstance(value.get("threadSettings"), dict)
    if method in _TURN_NOTIFICATIONS:
        turn = _object(value.get("turn"))
        return text_id(turn.get("id")) and text_id(turn.get("status"))
    if method in _PROGRESS_NOTIFICATIONS:
        return text_id(value.get("turnId")) and (
            isinstance(value.get("plan"), list) if method == "turn/plan/updated"
            else isinstance(value.get("diff"), str)
        )
    return text_id(value.get("turnId")) and _item_identity(value.get("item"))


def _protected_payload_key(method: str | None, frame: dict) -> str | None:
    if "method" in frame:
        return "params" if method in _PROTECTED_NOTIFICATIONS else None
    return "result" if method in _PROTECTED_REPLIES and "error" not in frame else None


def _retained_error_info(value) -> bool:
    if value is None or isinstance(value, str):
        return True
    if not isinstance(value, dict) or len(value) != 1:
        return False
    variant, details = next(iter(value.items()))
    if not isinstance(details, dict):
        return False
    if variant == "activeTurnNotSteerable":
        return set(details) == {"turnKind"} and text_id(details["turnKind"])
    return (
        variant in ("httpConnectionFailed", "responseStreamConnectionFailed",
                    "responseStreamDisconnected", "responseTooManyFailedAttempts")
        and details.keys() <= {"httpStatusCode"}
        and (details.get("httpStatusCode") is None or json_integer(details["httpStatusCode"]))
    )


def _safe_error(value, *, rpc: bool = False) -> dict:
    error = _object(value)
    message = error.get("message")
    has_code = json_integer(error.get("code"))
    if not isinstance(message, str) or (rpc and not has_code):
        return {}
    safe = _pick(error, ("code",)) if has_code else {}
    if _AUTH_ERROR.search(message):
        return {**safe, "message": "Native authentication error (payload omitted)"}
    if contains_credentials(message):
        return {**safe, "message": "Native error (sensitive text omitted)"}
    safe["message"] = message
    # The wire schema permits opaque extensions. Retain only the stable error
    # metadata and typed Codex details.
    if "codexErrorInfo" in error and _retained_error_info(error["codexErrorInfo"]):
        safe["codexErrorInfo"] = error["codexErrorInfo"]
    if "additionalDetails" in error:
        details = error["additionalDetails"]
        if details is None or (isinstance(details, str) and not (_AUTH_ERROR.search(details) or contains_credentials(details))):
            safe["additionalDetails"] = details
    return safe


def _mark_omission(original, retained: dict) -> dict:
    if retained != original:
        retained["payloadOmitted"] = True
    return retained


def _item_content_shape(key: str, field) -> bool:
    if key == "changes":
        return file_changes_shape(field)
    return isinstance(field, str) or (key in ("clientId", "phase") and field is None)


def _evidence_item(value) -> dict:
    if not _item_identity(value):
        return {"payloadOmitted": True}
    item = value
    kind = item["type"]
    retained = _pick(item, ("id",))
    if kind in KNOWN_ITEM_TYPES:
        retained["type"] = kind
        retained.update(_verified_fields(
            item, ("startedAtMs", "completedAtMs"),
            lambda key, field: native_field_shape("ThreadItem", key, field),
        ))
        retained.update(_verified_fields(item, _ITEM_CONTENT.get(kind, ()), _item_content_shape))
        if kind == "agentMessage" and item.get("phase") == "commentary" and isinstance(item.get("text"), str):
            if contains_credentials(item["text"]):
                retained.pop("text", None)
    return _mark_omission(item, retained)


def _evidence_turn(value) -> dict:
    turn = _object(value)
    retained = _verified_fields(
        turn, _TURN_FIELDS,
        lambda key, field: text_id(field) if key == "status"
        else key == "error" or native_field_shape("Turn", key, field),
    )
    if isinstance(turn.get("items"), list):
        retained["items"] = turn["items"]
    _mark_omission(value, retained)
    if "items" in retained:
        retained["items"] = [_evidence_item(item) for item in retained["items"]]
    if (error := retained.get("error")) is not None:
        retained["error"] = _mark_omission(error, _safe_error(error))
    return retained


def _evidence_item_entry(entry: dict) -> dict:
    retained = _verified_fields(
        entry, ("turnId", "startedAtMs", "completedAtMs", "outputDeferred"),
        lambda key, field: native_field_shape("ThreadItemEntry", key, field),
    )
    retained["item"] = entry["item"]
    _mark_omission(entry, retained)
    retained["item"] = _evidence_item(entry["item"])
    return retained


def _config_fields(value: dict, *, thread: bool = False) -> dict:
    return {key: value[key] for key in _THREAD_CONFIG
            if key in value and (key != "serviceTier" or not thread and observed_service_tier(value) is not None)
            and (thread_config_value_shape(key, value[key])
                                 or (thread and key == "model" and value[key] is None))}


def _settings_fields(value: dict) -> dict:
    selected = _verified_fields(
        value, ("effort", "sandboxPolicy"), lambda key, field: native_field_shape("ThreadSettings", key, field),
    )
    return _config_fields(value) | selected


def _evidence_thread_status(value) -> dict:
    status = _object(value)
    kind = status.get("type")
    retained = {"type": kind} if text_id(kind) else {}
    if kind == "active" and isinstance(status.get("activeFlags"), list):
        flags = status["activeFlags"]
        known = [flag for flag in flags if active_flag_known(flag)]
        if known or not flags:
            retained["activeFlags"] = known
    return _mark_omission(value, retained)


def _evidence_thread(thread: dict) -> dict:
    retained = _config_fields(thread, thread=True) | _verified_fields(
        thread, _THREAD_METADATA,
        lambda key, field: text_id(field) if key == "historyMode"
        else key == "status" or native_field_shape("Thread", key, field),
    )
    _mark_omission(thread, retained)
    if "status" in retained:
        retained["status"] = _evidence_thread_status(retained["status"])
    return retained


def _chancery_mcp_enabled(result, targets=()):
    config = _object(result).get("config")
    servers = config.get("mcp_servers", {}) if isinstance(config, dict) else None
    if not isinstance(servers, dict):
        return None
    states = [_object(server).get("enabled", True) if isinstance(server, dict) else None
              for name, server in servers.items() if name in targets or is_chancery_mcp(name, server)]
    if any(enabled is True for enabled in states):
        return True
    return None if any(enabled is not False for enabled in states) else False


def _inbound_evidence(method: str | None, frame: dict, *, rejected: bool = False, malformed: bool = False) -> dict:
    if method == "config/read":
        # The full reply may contain unrelated MCP credentials.
        record = {"payloadOmitted": True}
        if rpc_id(frame.get("id")):
            record["id"] = frame["id"]
        if "error" not in frame and (enabled := _chancery_mcp_enabled(frame.get("result"))) is not None:
            record["agent_chancery_enabled"] = enabled
        return record
    if method and method.startswith(SENSITIVE_PREFIXES):
        record = {"method": method, "payloadOmitted": True}
        if rpc_id(frame.get("id")):
            record["id"] = frame["id"]
        return record
    response = "method" not in frame
    if "error" in frame:
        if response and "result" in frame:
            return {**frame, "error": {"payloadOmitted": True}, "result": {"payloadOmitted": True}}
        error = frame["error"]
        frame = {**frame, "error": _mark_omission(error, _safe_error(error, rpc=True))}
        if response:
            return frame
    protected_key = _protected_payload_key(method, frame)
    payload_key = "result" if response else "params"
    value = frame.get(payload_key)
    if (malformed or (rejected and not isinstance(value, dict))
            or (protected_key is not None and not _critical_payload_shape(method, value))):
        return {**frame, payload_key: {"payloadOmitted": True}}
    if payload_key not in frame:
        return frame
    payload = _object(value)
    if rejected:
        retained = {key: payload[key] for key in _REJECTED_REQUEST_FIELDS if text_id(payload.get(key))}
        return {**frame, payload_key: _mark_omission(value, retained)}
    if method in _ITEM_UPDATES:
        retained = {key: payload[key] for key in ("threadId", "turnId", "itemId") if text_id(payload.get(key))}
        if method == "item/agentMessage/delta" and isinstance(payload.get("delta"), str):
            retained["delta"] = payload["delta"]
        if method == "item/fileChange/patchUpdated" and file_changes_shape(payload.get("changes")):
            retained["changes"] = payload["changes"]
        return {**frame, payload_key: _mark_omission(value, retained)}
    if method == _MODEL_NOTIFICATION:
        retained = {key: payload[key] for key in ("threadId", "turnId", "fromModel", "toModel", "reason")
                    if text_id(payload.get(key)) and not contains_credentials(payload[key])}
        return {**frame, payload_key: _mark_omission(value, retained)}
    if protected_key is None:
        return frame
    return {**frame, payload_key: _evidence_payload(method, payload)}


def _evidence_payload(method: str, payload: dict) -> dict:
    def verified(keys):
        return _verified_fields(payload, keys, lambda key, field: method_field_shape(method, key, field))

    if method == "initialize":
        retained = verified(("userAgent", "codexHome", "platformFamily", "platformOs"))
    elif method in _THREAD_REPLIES:
        retained = _config_fields(payload) | {"thread": payload["thread"]}
    elif method == "thread/started":
        retained = {"thread": payload["thread"]}
    elif method == "thread/status/changed":
        retained = _pick(payload, ("threadId", "status"))
    elif method == "thread/settings/updated":
        retained = _pick(payload, ("threadId", "threadSettings"))
    elif method in _TURN_NOTIFICATIONS or method == "turn/start":
        retained = _pick(payload, ("threadId", "turn"))
    elif method in _PROGRESS_NOTIFICATIONS:
        retained = _pick(payload, ("threadId", "turnId")) | _turn_progress(method, payload)
    elif method == "turn/steer":
        retained = _pick(payload, ("turnId",))
    elif method in _ITEM_NOTIFICATIONS:
        clocks = ("startedAtMs",) if method == "item/started" else ("completedAtMs", "contentTokenCount")
        retained = _pick(payload, ("threadId", "turnId", "item")) | verified(clocks)
    elif method in HISTORY_METHODS:
        retained = {"data": payload["data"]}
        if method != "thread/items/read":
            retained.update(verified(("nextCursor", "backwardsCursor")))
    else:
        retained = {}  # turn/interrupt acknowledges the RPC with an object.
    _mark_omission(payload, retained)
    if "thread" in retained:
        retained["thread"] = _evidence_thread(retained["thread"])
    if "status" in retained:
        retained["status"] = _evidence_thread_status(retained["status"])
    if "threadSettings" in retained:
        settings = retained["threadSettings"]
        retained["threadSettings"] = _mark_omission(settings, _settings_fields(settings))
    if "turn" in retained:
        retained["turn"] = _evidence_turn(retained["turn"])
    if "item" in retained:
        retained["item"] = _evidence_item(retained["item"])
    if "data" in retained:
        archive_row = _evidence_turn if method == "thread/turns/list" else _evidence_item_entry
        retained["data"] = [archive_row(entry) for entry in retained["data"]]
    return retained


def _turn_progress(method: str, params: dict) -> dict:
    if method == "turn/plan/updated":
        steps = plan_steps(params["plan"])
        return {"plan": steps} if steps is not None else {}
    count = diff_file_count(params["diff"])
    return {"changed_file_count": count} if count is not None else {}


def _effective_config(result: dict, thread: dict) -> dict:
    return _config_fields(thread, thread=True) | _config_fields(result)


def _history_terminal(native: dict) -> bool:
    status, completed = native.get("status"), native.get("completedAt")
    return isinstance(status, str) and status in TERMINAL_STATES and type(completed) is int and completed >= 0


def _live_terminal(native: dict, *, from_start: bool) -> bool:
    status = native.get("status")
    return isinstance(status, str) and status in TERMINAL_STATES and (from_start or _history_terminal(native))


def _native_rejected_start(error: CodexError) -> bool:
    return (
        error.origin == "native_rpc_error" and _object(error.raw_error).get("code") in (-32600, -32601, -32602)
    )


class CodexDriver:
    """One task, one connection generation. Invoke methods on its task executor."""

    def __init__(
        self, *, workspace: str, connection_id: str, owner_epoch: int, record, emit, owner_guard,
        prepare_prompt, prepare_callback_error, reply_attempted, binary: str = "codex", home: str | None = None,
        rpc_timeout: float = 30.0, write_timeout: float = 10.0, permissions=None, steer_states=None,
        env: dict[str, str] | None = None, managed_turns: bool = False, start_answer_read=None,
        finish_answer_read=None, prepare_delta_commit=None, observe_receive=None, nested_delegation="allow",
        receive_limits=None, authorize_write=None, observe_write=None, worker_task_id=None, worker_delegation=None,
    ):
        self.workspace = workspace
        self.connection_id = connection_id
        self.owner_epoch = owner_epoch
        self._record = record
        self._prepare_delta_commit = prepare_delta_commit
        self._observe_receive = observe_receive
        self._emit = emit
        self._owner_guard = owner_guard
        self._prepare_prompt = prepare_prompt
        self._prepare_callback_error = prepare_callback_error
        self._reply_attempted = reply_attempted
        self._authorize_write = authorize_write
        self._observe_write = observe_write
        self._rpc_timeout = rpc_timeout
        self._write_timeout = write_timeout
        self._selected_permissions = permissions or {}
        self._permission_settings = {}
        self._permission_ref = None
        self._checked_settings = None
        self._service_tier = None
        self._service_tier_ref = None
        self._codex_home = None
        self._codex_home_invalid = False
        self._rollout_path = None
        self._steer_states = steer_states
        self._managed_turns = managed_turns
        self._start_answer_read = start_answer_read
        self._finish_answer_read = finish_answer_read
        self._attempted_steers = set()
        env = child_environment(home) if env is None else env
        self._configured_home = env.get("CODEX_HOME")
        self._finishing_archive = False
        argv = app_server_argv(binary, env=env, cwd=workspace)
        if nested_delegation == "deny":
            # Older startup records can have only the standalone denial.
            worker_delegation = {**(worker_delegation or {}), "nested_delegation": "deny"}
        self.program = {"mode": "cli", "path": argv[0], "version": None}
        self._program_identity = None
        self._server = AppServer(argv, workspace, env,
                                 write_timeout=write_timeout, retain_receives=self.retain_queued_receives,
                                 worker_task_id=worker_task_id, worker_delegation=worker_delegation,
                                 **({"receive_limits": receive_limits, "retain_callback_bytes": True}
                                    if receive_limits is not None else {}))
        self._task: CodexBinding | None = None
        self._initial_context: CodexBinding | None = None
        self._request_seq = 0
        self._sent_rpcs: dict[int | str, tuple[str, CodexBinding | None, str | None]] = {}
        self._late_steer_rpcs = set()
        self._waiting_rpc: int | None = None
        self._response: tuple[dict, dict] | None = None
        self._eof = False
        self._initialized = False
        self._creating = False
        self._resuming = False
        self.resume_attempted = False
        self._early_thread_starts: list[tuple[str, dict, dict | None]] = []
        self._recovering = False
        self._writer = False
        self._conflict = False
        self._damaged = False
        self.thread_id: str | None = None
        self.version: str | None = None
        self.config: dict = {}
        self._thread_status: str | None = None
        self._thread_status_ref: dict | None = None
        self.recovery_error: CodexError | None = None
        self.recovery_other_turn_active = False
        self.recovery_original_in_progress = False
        self._active: str | None = None
        self._prompt: _Prompt | None = None
        self._attempted: set[str] = set()
        self._not_written: set[str] = set()
        self._turns: dict[str, _Turn] = {}
        self._operations: dict[str, str] = {}
        self._turn_settings_retry: tuple[_Turn, int, float] | None = None
        self._early: dict[str, list[_DeferredFrame]] = {}
        self._requests: dict[int | str, _Request] = {}
        self._resolved: set[int | str] = set()
        self._early_resolutions: dict[int | str, dict] = {}
        self._files: dict[tuple[str, str], tuple[list | None, dict]] = {}
        self._file_reads: dict[str, _FileRead] = {}
        self._steer_reads: dict[str, _ItemRead] = {}
        self._pending_usage: dict[str, dict[tuple, tuple[dict, dict]]] = {}
        self._seen_usage: set[tuple] = set()
        self._answer_reads: dict[str, _AnswerRead] = {}
        self._reading_answer: _AnswerRead | None = None
        self._error_queue: deque[tuple[dict, dict]] = deque()
        self._deferred_receipts: deque[_WriteReceipt] = deque()
        self._rejected: set[int | str] = set()
        self._flushing_errors = False
        self._receive_deadline: float | None = None
        self._archiving_receives = False
        self._drain_stdout = False
        self._receive_drain_finished = False
        self._receive_report_lock = Lock()
        self._receive_reports: list[_ReceiveReport] = []
        self._ignored_receives: dict[int, bool] = {}
        self._ignored_report_at = 0.0
        self._receive_log_lost = False
        self._receive_credit_stalled_at: float | None = None
        self._receive_gap = False

    @property
    def receiving_stopped(self) -> bool:
        return self._receive_deadline is not None

    @property
    def writable(self) -> bool:
        return self._writer and not (self.receiving_stopped or self._eof or self._conflict or self._damaged)

    @property
    def active_turn(self) -> str | None:
        return self._active if self._thread_status == "active" and not self._eof else None

    @property
    def recovered_turn(self) -> str | None:
        turn = self._turns.get(self._active)
        return turn.native_id if turn is not None and turn.recovered_active and not self._eof else None

    def has_answer_read(self, native_turn_id: str) -> bool:
        reading = self._reading_answer
        return native_turn_id in self._answer_reads or (reading is not None and reading.turn.native_id == native_turn_id)

    def has_steer_read(self, native_turn_id):
        return native_turn_id in self._steer_reads

    def wake_queued_answer(self, native_turn_id):
        if read := self._answer_reads.get(native_turn_id):
            read.retry_at = 0.0

    @property
    def pid(self) -> int | None:
        return self._server.transport.pid

    def _fields(self, binding: CodexBinding | None, native_turn_id: str | None) -> dict:
        fields = asdict(binding or self._task)
        if fields["steer_id"] is None:
            del fields["steer_id"]
        return {
            "provider": "codex", **fields,
            "connection_id": self.connection_id, "owner_epoch": self.owner_epoch,
            "thread_id": self.thread_id, "native_turn_id": native_turn_id,
        }

    def _thread_extension_compatible(self, method, payload):
        thread = payload["thread"]
        status = _object(thread.get("status")).get("type")
        if ((self.thread_id is not None and thread["id"] != self.thread_id)
                or (method == "thread/start" and self._early_thread_starts
                    and not any(ident == thread["id"] for ident, _, _ in self._early_thread_starts))
                or thread.get("historyMode") != "paginated"
                or not text_id(status) or status not in _KNOWN_THREAD_STATUSES):
            return False
        critical_config = (*_MODEL_FIELDS.values(), "sandbox", "approvalPolicy")
        for fields in (thread, payload):
            config = _config_fields(fields, thread=fields is thread)
            if any(key in fields and key not in config for key in critical_config):
                return False
        if method in {"thread/start", "thread/resume"}:
            effective = observed_permissions(_effective_config(payload, thread),
                                             requested_sandbox=self._selected_permissions.get("sandbox"))
            return all(effective[key] == value for key, value in self._selected_permissions.items())
        return True

    def _capture(self, direction, method, frame, binding=None, native_turn_id=None, *,
                 rejected=False, malformed=False, receive_seq=None, diagnose=True, pending_frame_sha256=None,
                 answer_observation=None) -> dict:
        issue = None
        if direction == "in":
            payload_key = _protected_payload_key(method, frame)
            if diagnose and payload_key is not None and not (rejected or malformed):
                payload = frame.get(payload_key)
                if _critical_payload_shape(method, payload):
                    issue = protected_payload_issue(method, payload)
            frame = _inbound_evidence(method, frame, rejected=rejected, malformed=malformed)
        evidence = {
            **self._fields(binding, native_turn_id), "direction": direction, "method": method, "frame": frame,
        }
        if receive_seq is not None:
            evidence["receive_seq"] = receive_seq
        if pending_frame_sha256 is not None:
            evidence["pending_frame_sha256"] = pending_frame_sha256
        if answer_observation is not None:
            evidence["answer_observation"] = answer_observation
        ref = self._commit_record(evidence)
        if issue is not None:
            facts = {}
            if method in _THREAD_REPLIES or method == "thread/started":
                facts["affects_execution"] = not self._thread_extension_compatible(method, payload)
            elif method in HISTORY_METHODS:
                facts["affects_execution"] = (payload.get("threadId", self.thread_id) != self.thread_id
                                             or not protected_payload_shape(method, payload))
            self._diagnose_unrecognized_payload(method, ref, binding, native_turn_id, issue, **facts)
        return ref

    def _commit_record(self, evidence):
        if "receive_seq" not in evidence or "pending_record_ref" in evidence:
            return self._record(deepcopy(evidence))
        envelope = deepcopy(evidence)
        terminal = self._managed_turns and evidence.get("method") == "turn/completed"
        return self._persist_receives(lambda: self._record(envelope), (evidence["receive_seq"],), terminal=terminal)

    def _persist_receives(self, persist, sequences, *, terminal=False):
        # Keep the capture envelope and its physical identity in the current
        # receive step. Successful commit resumes that step once.
        delay = _RECEIVE_RETRY_DELAY
        while True:
            deadline = self._receive_deadline
            if deadline is not None and monotonic() >= deadline:
                raise ReceiveStopped
            try:
                refs = persist()
            except (sqlite3.OperationalError, ReceiveWriteBusy) as error:
                if not receive_write_busy(error):
                    raise
                if delay == _RECEIVE_RETRY_DELAY:
                    with self._receive_report_lock:
                        self._receive_diagnostic("native_receive_persistence_busy", sequences)
                deadline = self._receive_deadline
                sleep(delay if deadline is None else max(0, min(delay, deadline - monotonic())))
                delay = min(2 * delay, _RECEIVE_RETRY_MAX)
            else:
                for seq in sequences:
                    self._server.finish_receive(seq)
                # A bound completion already read from stdout is a durable
                # barrier, even if shutdown sealed the rest of the queue.
                if terminal:
                    return refs
                if self._archiving_receives:
                    raise _ReceiveArchived
                if self._receive_deadline is not None:
                    raise ReceiveStopped
                return refs

    def _receive_diagnostic(self, code, sequences, *, disposition=False, ignored=None, **facts):
        fields = {
            "code": code, "task_id": self._task.task_id, "connection_id": self.connection_id,
            "owner_epoch": self.owner_epoch, **facts,
        }

        def encode(part):
            counts = {} if ignored is None else {"ignored_unknown_notifications": sum(ignored[seq] for seq in part)}
            return dumps({**fields, "receive_seqs": part, "receive_count": len(part), **counts}) + "\n"

        line = encode(sequences)
        if len(line.encode()) <= DIAGNOSTIC_LINE_BYTES:
            parts = [(line, sequences)]
        else:
            # Twelve sequence numbers fit even at SQLite's maximum integer width.
            chunks = [sequences[i:i + 12] for i in range(0, len(sequences), 12)]
            parts = [(encode(part), part) for part in chunks]
        for line, part in parts:
            pending = _ReceiveReport(line, part if disposition else ())
            self._submit_receive_report(pending, monotonic())
            if disposition or pending.attempt is not None:
                self._receive_reports.append(pending)
            else:
                self._receive_log_lost = True

    @staticmethod
    def _submit_receive_report(pending, now):
        pending.attempt = queue_receive_diagnostic(pending.line)
        if pending.attempt is None:
            pending.failed = True
            pending.retry_at = now + _RECEIVE_RETRY_DELAY

    def _reap_receive_reports(self, *, retry=False, force=False):
        now = monotonic()
        waiting = []
        for pending in self._receive_reports:
            if (attempt := pending.attempt) is not None:
                done = attempt.done.is_set()
                if done and attempt.written:
                    for seq in pending.sequences:
                        self._server.finish_receive(seq)
                    if pending.sequences:
                        self._receive_credit_stalled_at = None
                    continue
                if not done and now < attempt.deadline:
                    waiting.append(pending)
                    continue
                pending.attempt = None
                pending.failed = True
                pending.retry_at = now + _RECEIVE_RETRY_DELAY
            if not pending.sequences:
                self._receive_log_lost = True
                continue
            if retry and (force or now >= pending.retry_at):
                self._submit_receive_report(pending, now)
            waiting.append(pending)
        self._receive_reports = waiting

    def _flush_ignored_receives(self, *, force=False):
        if not self._ignored_receives:
            return
        if not force and len(self._ignored_receives) < _IGNORED_REPORT_FRAMES and monotonic() < self._ignored_report_at:
            return
        self._receive_diagnostic("native_receive_not_recorded", tuple(self._ignored_receives), disposition=True,
                                 ignored=self._ignored_receives)
        self._ignored_receives.clear()
        self._ignored_report_at = monotonic() + _IGNORED_REPORT_INTERVAL

    def receive_observation(self):
        with self._receive_report_lock:
            self._reap_receive_reports()
            incomplete = self._receive_log_lost or any(report.failed for report in self._receive_reports)
            return {
                "state": "incomplete" if self._receive_gap or incomplete else "complete",
                "diagnostics_incomplete": incomplete,
                "raw_receives_incomplete": self._receive_gap,
            }

    def _diagnose_unrecognized_payload(self, method, ref, binding, native_turn_id, issue, **facts) -> None:
        if method in HISTORY_METHODS:
            facts.update(write_status="written", write_status_scope="native_rpc")
        self._diagnostic(CodexError(
            "native_payload_unrecognized", f"Codex reported unfamiliar or invalid fields for {method}",
            native_record_ref=ref, write_status="written",
        ), method, binding, native_turn_id, payload_issue=issue, **facts)

    def _capture_received(self, packet: Packet, method, binding=None, native_turn_id=None, *,
                          rejected=False, malformed=False, diagnose=True, pending_frame_sha256=None,
                          answer_observation=None) -> dict:
        return self._capture("in", method, packet.message, binding, native_turn_id,
                             rejected=rejected, malformed=malformed, receive_seq=packet.receive_seq, diagnose=diagnose,
                             pending_frame_sha256=pending_frame_sha256, answer_observation=answer_observation)

    def _event(self, kind, method, ref, binding=None, native_turn_id=None, *, evidence_kind="native_event", **data):
        event = {
            **self._fields(binding, native_turn_id), "kind": kind, "method": method,
            "evidence_kind": evidence_kind, "native_record_ref": ref, **data,
        }
        self._emit(deepcopy(event))
        return event

    def _diagnostic(self, error: CodexError, method, binding=None, native_turn_id=None, *, defer_failure=False, **data):
        if method in _THREAD_REPLIES:
            rpc_write_status = getattr(error, "rpc_write_status", error.write_status)
            data.update(write_status=rpc_write_status, write_status_scope="native_rpc")
            if defer_failure:
                error.rpc_write_status = rpc_write_status
        if defer_failure:
            # Keep the incident as native evidence. The caller that settles
            # this operation will publish the diagnostic with the outcome.
            error.method = method
            data["defer_failure"] = True
        return self._event(
            "diagnostic", method, error.native_record_ref, binding, native_turn_id,
            evidence_kind="native_event" if error.origin == "native_rpc_error" else "observer",
            code=error.code, message=str(error), raw_error=error.raw_error, **data,
        )

    def _verify_binding(self, binding: CodexBinding, *, operation: bool = False, action: bool = False) -> None:
        if self._task is None or binding.task_id != self._task.task_id:
            raise CodexError("binding_mismatch", "The Codex connection belongs to a different task")
        if operation and not (text_id(binding.operation_id) and text_id(binding.turn_id)):
            raise CodexError("binding_mismatch", "The Codex operation and local turn are required")
        if action and not (text_id(binding.action_id) and type(binding.attempt_no) is int):
            raise CodexError("binding_mismatch", "The persisted Codex action and attempt are required")

    def _require_writer(self) -> None:
        if not self.writable:
            code = "native_owner_conflict" if self._conflict else "native_writer_unavailable"
            raise CodexError(code, "The Codex thread currently has only an observation connection")

    def _write(self, frame, method, binding, native_turn_id=None, *, check=None, action=False, safe=None):
        if self._receive_deadline is not None:
            raise ReceiveStopped
        try:
            ref = self._capture("out", method, frame if safe is None else safe, binding, native_turn_id)
        except Exception as cause:
            error = CodexError("native_write_intent_unavailable", "The Codex write intent could not be persisted")
            if action:
                error.native_record_ref = self._save_receipt(method, binding, native_turn_id, frame.get("id"),
                                                             None, error)
            raise error from cause
        error = None
        guard = None
        if check is not None or self._authorize_write is not None:
            @contextmanager
            def guard():
                # The owner lock and the received byte frontier cover the first
                # nonblocking write attempt. No polling takes place within them.
                with self._owner_guard(binding), self._server.write_guard():
                    if check is not None:
                        check()
                    if self._authorize_write is not None:
                        self._authorize_write(frame, method, binding, action)
                    yield
        try:
            prefix_deadline = None
            while True:
                try:
                    self._server.write(frame, first_write_guard=guard)
                    break
                except ReceivePrefixPending:
                    if prefix_deadline is None:
                        prefix_deadline = monotonic() + self._write_timeout
                    if not self._pump_until(prefix_deadline):
                        raise CodexError("native_received_prefix_pending", "Pending Codex frames precede the write")
        except (NativeError, ToolError) as exc:
            if isinstance(exc, CodexError):
                error = exc
            elif isinstance(exc, ToolError):
                if exc.code == "audit_unavailable":
                    # A failed admission guard precedes the first write. Keep its
                    # structured retry reason and never manufacture a receipt.
                    raise
                error = CodexError(exc.code, str(exc))
            else:
                raw_error = _object(exc.raw_error)
                # A broken item-read pipe can be detected before stdout queues EOF.
                code = ("native_connection_lost" if method == "thread/items/read"
                        and isinstance(exc.__cause__, BrokenPipeError) else "native_write_failed")
                error = CodexError(code, str(exc), origin=exc.origin,
                                   write_status=exc.write_status,
                                   raw_error={k: v for k, v in raw_error.items() if k != "prefix_hex"} or None)
            if error.write_status == "unknown":
                self._damaged = True
            if error.native_record_ref is None:
                error.native_record_ref = ref
        if error is None and "method" in frame and rpc_id(frame.get("id")):
            self._sent_rpcs[frame["id"]] = method, binding, native_turn_id
        if action:
            try:
                self._save_receipt(method, binding, native_turn_id, frame.get("id"), ref, error)
            except CodexError:
                if error is None and method == "turn/steer":
                    self._late_steer_rpcs.add(frame["id"])
                raise
        elif self._observe_write is not None:
            self._observe_write(method, frame.get("id"), "written" if error is None else error.write_status)
        if error is not None:
            raise error
        return ref

    def _save_receipt(self, method, binding, native_turn_id, ident, ref, error) -> dict:
        status = error.write_status if error is not None else "written"
        if method == "turn/start":
            self._prompt.write_status = status
            if status == "written":
                self._prompt.receipt_rpc_id = ident
                self._prompt.receipt_deadline = monotonic() + self._rpc_timeout
        receipt = {"write_status": status, "rpc_id": ident}
        if ref is not None:
            receipt["write_ref"] = ref
        if error is not None:
            receipt["code"] = error.code
            if getattr(error, "service_tier", False):
                receipt["settings_dimension"] = "service_tier"
            if method == "turn/start" and status == "not_written":
                receipt["message"] = str(error)
                if error.raw_error is not None:
                    receipt["raw_error"] = error.raw_error
        pending = _WriteReceipt(method, self._fields(binding, native_turn_id), receipt)
        try:
            self._persist_receipt(pending)
        except CodexError:
            self._deferred_receipts.append(pending)
            raise
        return pending.record_ref

    def _persist_receipt(self, receipt: _WriteReceipt) -> None:
        try:
            if receipt.record_ref is None:
                receipt.record_ref = self._record(deepcopy({
                    **receipt.fields, "direction": "local", "method": receipt.method, "frame": receipt.data,
                }))
            self._emit(deepcopy({
                **receipt.fields, **receipt.data, "kind": "write_receipt", "method": receipt.method,
                "evidence_kind": "transport_receipt", "native_record_ref": receipt.record_ref,
                "write_ref": receipt.data.get("write_ref", receipt.record_ref),
            }))
        except Exception as error:
            raise CodexError(
                "native_receipt_unavailable", "The Codex write result could not be persisted",
                write_status=receipt.data["write_status"],
                native_record_ref=receipt.record_ref or receipt.data.get("write_ref"),
            ) from error

    def _retry_receipts(self) -> None:
        for _ in range(len(self._deferred_receipts)):
            receipt = self._deferred_receipts.popleft()
            try:
                self._persist_receipt(receipt)
            except CodexError:
                self._deferred_receipts.append(receipt)

    @staticmethod
    def _take_start_reply(prompt: _Prompt) -> tuple[dict, dict] | None:
        response = prompt.receipt_response
        if response is not None:
            prompt.receipt_response = prompt.receipt_rpc_id = None
        return response

    def _drain_start_window(self, prompt: _Prompt) -> None:
        deadline = min(prompt.receipt_deadline, monotonic() + _START_DECODE_GRACE)
        while prompt.receipt_response is None and not self._eof:
            if not self._pump_until(deadline):
                break

    def _pump_until(self, deadline):
        # Arrival of the complete native frame owns the deadline. The processor
        # can still be recording an earlier frame when this deadline elapses.
        if self._pump(max(0, deadline - monotonic()), received_by=deadline):
            return True
        while self._server.completed_receive_pending(deadline):
            if self._pump(_START_DECODE_GRACE, received_by=deadline):
                return True
        return False

    def _wait_rpc_reply(self, prompt: _Prompt | None, *, timeout=None) -> tuple[dict, dict] | None:
        interval = self._rpc_timeout if timeout is None else min(timeout, self._rpc_timeout)
        deadline = prompt.receipt_deadline if prompt else monotonic() + interval
        while not self._eof:
            response = prompt.receipt_response if prompt else self._response
            if response is not None or not self._pump_until(deadline):
                break
            self._flush_errors()
        if prompt is None:
            return self._response
        self._drain_start_window(prompt)
        return self._take_start_reply(prompt)

    def _call(self, method, params, binding, native_turn_id=None, *, check=None, action=False,
              page_requests=None, timeout=None) -> tuple[dict, dict]:
        if self._eof:
            raise CodexError("native_connection_lost", f"Codex stdio closed before {method}")
        self._request_seq += 1
        ident = self._request_seq
        self._waiting_rpc = ident
        self._response = None
        frame = {"id": ident, "method": method}
        if params is not None:
            frame["params"] = params
        prompt = self._prompt if method == "turn/start" else None
        try:
            write_ref = self._write(frame, method, binding, native_turn_id, check=check, action=action)
            matched = self._wait_rpc_reply(prompt) if timeout is None else self._wait_rpc_reply(prompt, timeout=timeout)
            if matched is None:
                code = "native_connection_lost" if self._eof else "native_rpc_timeout"
                raise CodexError(code, f"No matched Codex response for {method}", write_status="written",
                                 native_record_ref=write_ref)
            response, ref = matched
        finally:
            self._waiting_rpc = self._response = None
        if page_requests is not None:
            self._consume_history_page(page_requests, method, write_ref, ref, binding, native_turn_id)
        return self._rpc_result(method, response, ref)

    @staticmethod
    def _rpc_result(method, response, ref) -> tuple[dict, dict]:
        if "error" in response and "result" not in response:
            error = _safe_error(response["error"], rpc=True)
            message = error.get("message")
            rpc_code = error.get("code")
            if json_integer(rpc_code) and isinstance(message, str):
                code = "native_rpc_error"
                if method == "thread/resume" and "already has an active writer" in message.lower():
                    code = "native_owner_conflict"
                elif method == "thread/resume" and rpc_code == -32600 and "archiv" in message.lower():
                    code = "thread_archived_externally"
                    message = "Unarchive the thread in Codex App before retrying followup."
                elif (
                    method == "initialize" or rpc_code == -32601
                    or (
                        method == "thread/start" and rpc_code == -32600
                        and message.strip().casefold() == "thread/start.historymode requires experimentalapi capability"
                    )
                ):
                    code = "native_protocol_unsupported"
                raise CodexError(code, message, origin="native_rpc_error", raw_error=error,
                                 native_record_ref=ref, write_status="written")
        elif "error" not in response and isinstance(response.get("result"), dict):
            result = response["result"]
            if method == "turn/interrupt":
                return {}, ref
            if method not in _PROTECTED_REPLIES or _critical_payload_shape(method, result):
                return result, ref
            if method in HISTORY_METHODS:
                raise CodexError("native_history_invalid", "Codex returned an invalid history page",
                                 native_record_ref=ref, write_status="written")
        raise CodexError("native_protocol_unsupported", f"Malformed Codex response for {method}",
                         native_record_ref=ref, write_status="written")

    def open(self, binding: CodexBinding, *, thread_id: str | None = None, resume: bool = False,
             initialize_only=False, before_resume=None,
             service_tier: str | None = None, record_setting_effect=None) -> dict:
        if self._task is not None:
            raise CodexError("binding_mismatch", "This Codex connection generation has already been opened")
        if not text_id(binding.task_id) or (thread_id is not None and not text_id(thread_id)):
            raise CodexError("binding_mismatch", "The Codex task or original thread ID is invalid")
        self._task = CodexBinding(binding.task_id)
        self._initial_context = binding
        self.thread_id = thread_id
        self._recovering = thread_id is not None
        try:
            from chancery.agents.routes import program_file_identity

            path = self.program["path"]
            self._program_identity = (path, program_file_identity(path)) if path is not None else None
            self._server.transport.start()
            hello, ref = self._call("initialize", {
                "clientInfo": {"name": "agent-chancery", "version": __version__},
                "capabilities": {"experimentalApi": True, "optOutNotificationMethods": list(_OPT_OUT_NOTIFICATIONS)},
            }, binding)
            user_agent = hello.get("userAgent")
            parts = user_agent.split(maxsplit=1) if isinstance(user_agent, str) else []
            product, _, version = parts[0].partition("/") if parts else ("", "", "")
            if not product:
                raise CodexError("native_protocol_unsupported", "Codex initialize has an invalid userAgent",
                                 native_record_ref=ref, write_status="written")
            self.version = version or None
            raw_home = hello.get("codexHome")
            self._codex_home_invalid = "codexHome" in hello and not text_id(raw_home)
            self._codex_home = raw_home if text_id(raw_home) else None
            self.program["version"] = self.version
            self._write({"method": "initialized"}, "initialized", binding)
            self._initialized = True
            self._event("initialized", "initialize", ref, binding, version=self.version, user_agent=user_agent,
                        program=self.program, requested_notification_opt_out=list(_OPT_OUT_NOTIFICATIONS))
        except NativeError as error:
            self.shutdown()
            if not isinstance(error, CodexError):
                error = CodexError("native_process_start_failed", str(error), origin=error.origin,
                                   write_status=error.write_status)
            self._diagnostic(error, "initialize", binding, defer_failure=True, program=self.program)
            raise error
        except BaseException:
            self.shutdown()
            raise
        if thread_id is None:
            self._creating = True
            try:
                params = {"cwd": self.workspace, "historyMode": "paginated", **native_params(self._selected_permissions)}
                thread = self._open_thread("thread/start", params, binding, lambda: None,
                                           service_tier, record_setting_effect)
                self._check_permissions()
                self._writer = True
                for ident, notice, diagnosis in self._early_thread_starts:
                    if ident == self.thread_id:
                        if diagnosis is not None:
                            self._diagnose_unrecognized_payload("thread/started", notice, binding, None, **diagnosis)
                        self._event("thread_started", "thread/started", notice, self._initial_context)
                self._drain()
                return thread
            except CodexError as error:
                if error.code != "permission_not_applied":
                    self._diagnostic(error, "thread/start", binding, defer_failure=True)
                raise
            finally:
                self._creating = False
                self._early_thread_starts.clear()
        if initialize_only:
            return {}
        if resume:
            if before_resume is not None:
                before_resume()
            return self.resume(binding, service_tier=service_tier, record_setting_effect=record_setting_effect)
        try:
            result, ref = self._call("thread/read", {"threadId": thread_id, "includeTurns": False}, binding)
            return self._bind_thread(result, ref, "thread/read", binding)
        except CodexError as error:
            self._diagnostic(error, "thread/read", binding, defer_failure=True)
            raise

    def set_archived(self, binding, thread_id, home, *, archived, check):
        def guard():
            self._verify_binding(binding)
            if not self._initialized or self.thread_id != thread_id or home != self._codex_home:
                raise CodexError("binding_mismatch", "Codex did not confirm the original home and thread")
            if archived and (self._active is not None or self._thread_status == "active" or self._requests
                             or self._error_queue or self._prompt is not None):
                raise CodexError("archive_ineligible", "Codex still has pending work")
            if check is not None:
                check()

        guard()
        method = "thread/archive" if archived else "thread/unarchive"
        self._finishing_archive = archived
        try:
            result, ref = self._call(method, {"threadId": thread_id}, binding, check=guard,
                                     timeout=min(self._rpc_timeout, 5.0))
        finally:
            self._finishing_archive = False
        if "thread" in result and _object(result["thread"]).get("id") != thread_id:
            raise CodexError("binding_mismatch", "Codex returned a different thread", write_status="unknown")
        self._writer = False
        self.resume_attempted = False
        return ref

    def read_archive_state(self, binding, thread_id, home):
        """Read-only probe for outcome_unknown recovery; returns True/False or None if unverified."""
        self._verify_binding(binding)
        if not self._initialized or self.thread_id != thread_id or home != self._codex_home:
            return None
        try:
            result, _ = self._call("thread/read", {"threadId": thread_id, "includeTurns": False},
                                   binding, timeout=min(self._rpc_timeout, 5.0))
        except CodexError:
            return None
        thread = _object(result.get("thread"))
        if thread.get("id") != thread_id:
            return None
        path = thread.get("path")
        if not isinstance(path, str) or not path:
            return None
        try:
            parts = Path(path).resolve().relative_to(Path(home).resolve()).parts
        except (OSError, ValueError):
            return None
        if parts and parts[0] == "archived_sessions":
            self._writer = False
            self.resume_attempted = False
            return True
        if parts and parts[0] == "sessions":
            return False
        return None

    def read_rate_limits(self, binding, *, expected_home=None, deadline=None):
        """Read full account rate limits over the already-open app-server pipe."""
        from chancery.agents.quota import QuotaResult, parse_codex_quota
        from chancery.common import utc_now

        self._verify_binding(binding)
        if not self._initialized or self._eof or self._damaged:
            return QuotaResult(reason="transport_error", probed=False)
        if expected_home is not None:
            actual_home = None if self._codex_home_invalid else (self._codex_home or self._configured_home)
            if actual_home is None:
                return QuotaResult(reason="route_mismatch", probed=False)
            try:
                if Path(actual_home).resolve() != Path(expected_home).resolve():
                    return QuotaResult(reason="route_mismatch", probed=False)
            except OSError:
                return QuotaResult(reason="route_mismatch", probed=False)
        program = self._program_identity
        rpc_timeout = min(self._rpc_timeout, CODEX_LIVE_QUOTA_READ_SECONDS)
        if deadline is not None:
            remaining = deadline - monotonic()
            if remaining <= 0:
                return QuotaResult(reason="rpc_timeout", probed=False, program=program)
            rpc_timeout = min(rpc_timeout, remaining)
        try:
            result, _ = self._call("account/rateLimits/read", None, binding, timeout=rpc_timeout)
        except CodexError as exc:
            if exc.code == "native_protocol_unsupported":
                return QuotaResult(reason="method_unsupported", program=program)
            if exc.code == "native_rpc_timeout":
                return QuotaResult(reason="rpc_timeout", program=program)
            if (exc.code == "native_rpc_error" and isinstance(exc.raw_error, dict)
                    and exc.raw_error.get("code") in (401, 403)):
                return QuotaResult(reason="auth_required", program=program)
            return QuotaResult(reason="transport_error", program=program)
        snapshot = parse_codex_quota(result, utc_now())
        if snapshot is None:
            return QuotaResult(reason="invalid_response", program=program)
        return QuotaResult(snapshot, reason=None if any(g.windows for g in snapshot.groups) else "no_windows",
                           program=program)

    def resume(self, binding: CodexBinding, *, service_tier: str | None = None, record_setting_effect=None) -> dict:
        self._verify_binding(binding)
        if not self._initialized or self.thread_id is None or self._writer or self.resume_attempted:
            raise CodexError("native_writer_unavailable", "Codex resume requires an unused recovery connection")
        self.resume_attempted = True
        self._resuming = True

        def check_connection():
            if self._eof or self._damaged:
                raise CodexError("native_writer_unavailable", "The Codex recovery connection is unavailable")

        try:
            params = {
                "threadId": self.thread_id, "cwd": self.workspace, "excludeTurns": True,
                **native_params(self._selected_permissions, resume=True),
            }
            thread = self._open_thread("thread/resume", params, binding, check_connection,
                                       service_tier, record_setting_effect)
            self._check_permissions()
            self._writer = True
            self._flush_errors()
            return thread
        except CodexError as error:
            self._conflict = error.code == "native_owner_conflict"
            if error.code != "permission_not_applied":
                self._diagnostic(error, "thread/resume", binding, defer_failure=True)
            raise
        finally:
            self._resuming = False

    def _open_thread(self, method, params, binding, check, service_tier, record_setting_effect):
        if service_tier is not None:
            params["serviceTier"] = native_service_tier(service_tier)
        record = record_setting_effect if service_tier is not None else None
        if record is not None:
            record(method, service_tier, "attempting", None)
        ref = None
        try:
            result, ref = self._call(method, params, binding, check=check)
            check()
            thread = self._bind_thread(result, ref, method, binding)
        except CodexError as error:
            if ref is not None:
                error.rpc_write_status = "written"
            if record is not None:
                state = "not_applied" if error.write_status == "not_written" else "unconfirmed"
                record(method, service_tier, state, error.native_record_ref)
            raise
        if record is not None:
            state = self._setting_state(self._service_tier, service_tier)
            record(method, service_tier, state, ref)
        return thread

    def _bind_thread(self, result: dict, ref: dict, method: str, binding: CodexBinding) -> dict:
        thread = _object(result.get("thread"))
        ident = thread.get("id")
        status = _object(thread.get("status")).get("type")
        if (not text_id(ident) or (self.thread_id is not None and ident != self.thread_id)
                or thread.get("historyMode") != "paginated" or (method != "thread/read" and not text_id(status))):
            raise CodexError("native_protocol_unsupported", "Codex did not confirm the original paginated thread",
                             native_record_ref=ref, write_status="written")
        early_ids = {ident for ident, _, _ in self._early_thread_starts}
        if early_ids and ident not in early_ids:
            raise CodexError("native_protocol_unsupported", "Codex announced a different newly created thread",
                             native_record_ref=ref, write_status="written")
        self.thread_id = ident
        self._rollout_path = thread.get("path") if text_id(thread.get("path")) else None
        self._thread_status = status if text_id(status) else None
        self._thread_status_ref = ref if self._thread_status is not None else None
        new_thread = method == "thread/start"
        source = thread.get("source")
        source = source if native_field_shape("Thread", "source", source) else None
        creation = {"program": self.program} if new_thread else {}
        cli_version = thread.get("cliVersion")
        if text_id(cli_version):
            self.version = cli_version
        update = _effective_config(result, thread)
        if method != "thread/read":
            self._observe_service_tier(update, method, ref)
        self.config.update(update)
        self._permission_settings = update.copy() if self._selected_permissions else {}
        if "sandbox" in update or "approvalPolicy" in update:
            self._permission_ref = (method, ref)
        return self._event(
            "thread_observed" if method == "thread/read" else "thread_bound", method, ref, binding,
            version=self.version, config=self.config, thread_status=self._thread_status or "notLoaded",
            new_thread=new_thread, source=source, **creation, **self._permission_facts(),
        )

    def _permission_facts(self):
        if not self._selected_permissions:
            return {}
        return {"permissions": {"requested": self._selected_permissions,
                                "effective": self._observed_permissions()}}

    def _observed_permissions(self):
        return observed_permissions(self._permission_settings, requested_sandbox=self._selected_permissions.get("sandbox"))

    def _check_permissions(self):
        effective = self._observed_permissions()
        if any(effective[key] != value for key, value in self._selected_permissions.items()):
            raise CodexError("permission_not_applied", "Codex did not confirm the selected task permissions")

    def check_permission_selection(self, selected):
        if selected != self._selected_permissions:
            raise CodexError("permission_not_applied", "The admitted permissions do not match the original Codex writer")

    def _read_model_settings(self, binding, native_turn_id=None, *, timeout=None, update=True):
        try:
            result, ref = self._call("thread/read", {"threadId": self.thread_id, "includeTurns": False},
                                     binding, native_turn_id, **({"timeout": timeout} if timeout is not None else {}))
        except CodexError as error:
            error.method = "thread/read"
            error.rpc_write_status = error.write_status
            raise
        thread = result["thread"]
        if thread.get("id") != self.thread_id:
            error = CodexError("binding_mismatch", "Codex read back a different thread", native_record_ref=ref)
            error.method = "thread/read"
            error.rpc_write_status = "written"
            raise error
        settings = _config_fields(thread, thread=True)
        if update:
            if text_id(thread.get("path")):
                self._rollout_path = thread["path"]
            for wire in _MODEL_FIELDS.values():
                self.config[wire] = settings.get(wire)
        return {field: settings.get(wire) for field, wire in _MODEL_FIELDS.items()}, ref

    @staticmethod
    def _setting_state(observed, wanted):
        return "unconfirmed" if observed is None else "applied" if observed == wanted else "not_applied"

    def verify_settings(self, binding, resolved, record_effect):
        """Verify the settings on the native writer before admitting its prompt bytes."""
        self._verify_binding(binding, operation=True, action=True)
        # A later operation must never satisfy an earlier turn's settings read.
        self._advance_turn_configuration()
        self._turn_settings_retry = None
        # Settings have their own receipt. An RPC reply here never counts as a
        # prompt write, even when the operation uses the same durable action ID.
        scope = replace(binding, action_id=None, attempt_no=None)
        self._checked_settings = {}
        self._drain()
        self._check_new_turn()
        self._check_permissions()
        current, ref = self._read_model_settings(scope)
        wanted = {key: resolved.get(key, value) for key, value in current.items()}
        changes = {key: value for key, value in wanted.items() if value != current[key]}
        service_tier = resolved.get("service_tier")
        if service_tier is not None and (changes or service_tier != self._service_tier):
            changes["service_tier"] = service_tier
        if changes:
            record_effect(changes, dict.fromkeys(changes, "attempting"), None)
            before = None
            updated = False

            def check():
                nonlocal before
                self._check_new_turn()
                self._check_permissions()
                before = self._service_tier_ref

            try:
                params = {"threadId": self.thread_id}
                params.update({("effort" if field == "reasoning_effort" else field): value
                               for field, value in wanted.items() if value is not None})
                if "service_tier" in changes:
                    params["serviceTier"] = native_service_tier(service_tier)
                self._call("thread/settings/update", params, scope, check=check)
                updated = True
                current, ref = self._read_model_settings(scope)
                if "service_tier" in changes:
                    self._wait_service_tier_update(before)
            except CodexError as error:
                rejected = error.write_status == "not_written"
                record_effect(changes, dict.fromkeys(changes, "not_applied" if rejected else "unconfirmed"),
                              error.native_record_ref)
                if (not updated and _MODEL_FIELDS.keys() & changes.keys() and error.code == "native_rpc_error"
                        and _object(error.raw_error).get("code") == -32602):
                    error.model_settings_rejected = True
                raise
            models = {key: value for key, value in changes.items() if key in _MODEL_FIELDS}
            if models:
                record_effect(models, {key: self._setting_state(current[key], value) for key, value in models.items()}, ref)
            if "service_tier" in changes:
                observed = self._service_tier if self._service_tier_ref is not before else None
                tier_ref = self._service_tier_ref[1] if self._service_tier_ref is not before else None
                record_effect({"service_tier": service_tier},
                              {"service_tier": self._setting_state(observed, service_tier)}, tier_ref)
                if observed is None:
                    raise CodexError("native_settings_unavailable", "Codex did not provide a service tier readback",
                                     native_record_ref=tier_ref)
        self._checked_settings = wanted | ({"service_tier": service_tier} if service_tier is not None else {})
        self._check_settings()
        return {key: value for key, value in wanted.items() if value is not None}

    def _wait_service_tier_update(self, before):
        deadline = monotonic() + self._rpc_timeout
        while self._service_tier_ref is before and not self._eof:
            if not self._pump_until(deadline):
                break

    def _check_settings(self):
        if self._checked_settings is None:
            return
        if any(self.config.get(wire) != self._checked_settings.get(key) for key, wire in _MODEL_FIELDS.items()):
            raise CodexError("native_settings_mismatch", "Codex did not confirm the resolved model and reasoning effort")
        if "service_tier" in self._checked_settings and self._service_tier != self._checked_settings["service_tier"]:
            ref = self._service_tier_ref[1] if self._service_tier_ref is not None else None
            code = "native_settings_unavailable" if self._service_tier is None else "native_settings_mismatch"
            error = CodexError(code, "Codex did not confirm the resolved service tier", native_record_ref=ref)
            error.service_tier = True
            raise error

    def read_turn_configuration(self, binding, native_turn_id):
        turn = self._get_turn(binding, native_turn_id)
        self._read_bound_turn_configuration(turn, retries=2)

    def _read_bound_turn_configuration(self, turn, *, retries):
        scope = replace(turn.binding, action_id=None, attempt_no=None)
        try:
            fields, ref = self._read_model_settings(scope, turn.native_id, timeout=_TURN_SETTINGS_READ_TIMEOUT,
                                                    update=False)
        except CodexError as error:
            self._event("diagnostic", "thread/read", error.native_record_ref, scope, turn.native_id,
                        code="native_turn_settings_read_failed", affects_execution=False,
                        write_status=error.rpc_write_status, write_status_scope="native_rpc")
            raw_error = error.raw_error if isinstance(error.raw_error, dict) else {}
            transient = error.code == "native_rpc_timeout" or (
                error.code == "native_rpc_error" and raw_error.get("code") == -32603
            )
            if transient and retries and self.writable:
                self._turn_settings_retry = (turn, retries, monotonic() + _TURN_SETTINGS_RETRY_DELAY)
            return
        permissions = observed_permissions(self.config, requested_sandbox=self._selected_permissions.get("sandbox"))
        self._event("turn_settings_read", "thread/read", ref, turn.binding, turn.native_id, settings=fields,
                    permissions={key: value for key, value in permissions.items() if value != "unknown"},
                    permission_ref=self._permission_ref)

    def _advance_turn_configuration(self):
        if self._turn_settings_retry is None:
            return
        turn, retries, retry_at = self._turn_settings_retry
        if not self.writable or self._prompt is not None or self._active not in (None, turn.native_id):
            self._turn_settings_retry = None
            return
        if not turn.stopped and (not turn.started or monotonic() < retry_at):
            return
        self._turn_settings_retry = None
        self._read_bound_turn_configuration(turn, retries=0 if turn.stopped else retries - 1)

    def capture_turn_contexts(self, binding, native_turn_id):
        turn = self._get_turn(binding, native_turn_id)
        contexts = read_turn_contexts(self._codex_home, self._rollout_path, self.thread_id, native_turn_id)
        if contexts:
            steps = [asdict(context) for context in contexts]
            ref = self._capture("local", "rollout/turn_context", {"steps": steps}, turn.binding, native_turn_id)
            self._event("turn_context_read", "rollout/turn_context", ref, turn.binding, native_turn_id, steps=steps)
        return bool(contexts)

    def receive_pending(self):
        return self._server.receive_pending() or bool(self._server.unfinished_receive_sequences())

    def blocking_callback_live(self, native_turn_id, rpc):
        request = self._requests.get(rpc)
        if (not self.writable or self._active != native_turn_id or request is None
                or self._thread_status in {"idle", "notLoaded", "systemError"}
                or request.turn.native_id != native_turn_id or request.turn.stopped
                or request.attempted or request.changed or not request.callback.blocking
                or self._receive_gap or self._receive_log_lost or self._error_queue):
            return False
        blocked = {pending.identity.get("item_id") for pending in self._requests.values()
                   if pending.turn is request.turn and not (pending.attempted or pending.changed)
                   and pending.callback.blocking}
        return not request.turn.running_tools - blocked

    def retirement_pending(self, native_turn_id):
        read = self._answer_reads.get(native_turn_id)
        return bool(self._server.receive_pending()
                    or self._turn_settings_retry is not None and self._turn_settings_retry[0].native_id == native_turn_id
                    or self._reading_answer and self._reading_answer.turn.native_id == native_turn_id
                    or read is not None and read.retry_at <= monotonic())

    def start_turn(
        self, binding: CodexBinding, client_user_message_id: str, instruction: str, *,
        context: str = "", model: str | None = None, reasoning_effort: str | None = None,
    ) -> str | None:
        self._verify_binding(binding, operation=True, action=True)
        self._require_writer()
        if not text_id(client_user_message_id):
            raise CodexError("binding_mismatch", "The persisted Codex client message ID is required")
        if binding.operation_id in self._attempted:
            raise CodexError("binding_mismatch", "This Codex operation already entered its send or recovery path")
        self._drain()
        self._check_new_turn()
        self._check_permissions()
        self._check_settings()
        try:
            self._prepare_prompt(binding, self.thread_id, client_user_message_id)
        except ToolError as error:
            raise CodexError(error.code, str(error)) from error
        except Exception as error:
            raise CodexError("native_prompt_prepare_failed", "The Codex prompt binding could not be saved") from error
        self._attempted.add(binding.operation_id)
        prompt = _Prompt(binding, client_user_message_id)
        self._prompt = prompt
        params = {
            "threadId": self.thread_id, "clientUserMessageId": client_user_message_id,
            "input": [{"type": "text", "text": compose_prompt("codex", instruction, context), "text_elements": []}],
            **native_params(self._selected_permissions, turn=True),
        }
        if model is not None:
            params["model"] = model
        if reasoning_effort is not None:
            params["effort"] = reasoning_effort
        def check():
            self._check_new_turn(allow_prompt=True)
            self._check_permissions()
            self._check_settings()
            prompt.service_tier_ref = self._service_tier_ref

        try:
            result, ref = self._call("turn/start", params, binding, action=True, check=check)
            return self._bind_started_prompt(prompt, result, ref)
        except CodexError as error:
            return self._settle_start_error(prompt, error)

    def _bind_started_prompt(self, prompt: _Prompt, result: dict, ref: dict) -> str:
        return self._bind_start_reply(prompt, self._start_reply(result, ref))

    def _start_reply(self, result: dict, ref: dict) -> _StartReply:
        native = _object(result.get("turn"))
        ident = native.get("id")
        if (not text_id(ident) or result.get("threadId", self.thread_id) != self.thread_id or ident in self._turns):
            raise CodexError("native_protocol_unsupported", "Codex did not confirm a new native turn",
                             native_record_ref=ref, write_status="written")
        return _StartReply(ident, ref)

    def _bind_start_reply(self, prompt: _Prompt, reply: _StartReply) -> str:
        self._bind_turn(prompt.binding, prompt.client_id, reply.native_id, "turn/start", reply.ref, from_start=True)
        return reply.native_id

    def _settle_start_error(self, prompt: _Prompt, error: CodexError, *, observed_late=False) -> str | None:
        if error.write_status == "not_written":
            self._not_written.add(prompt.binding.operation_id)
            self._prompt = None
        if error.code == "native_receipt_unavailable":
            raise error
        if error.write_status == "not_written":
            self._diagnostic(error, "turn/start", prompt.binding, defer_failure=True)
            raise error
        # Only a protocol rejection without observed activity establishes
        # rejection here. An internal error can follow a real native start.
        if error.origin == "native_rpc_error":
            self._drain()
            if _native_rejected_start(error) and not self._early:
                self._prompt = None
                self._diagnostic(error, "turn/start", prompt.binding, defer_failure=not observed_late)
                raise error
        self._diagnostic(error, "turn/start", prompt.binding)
        return self.recover_turn(prompt.binding, prompt.client_id, _write_error=error)

    def _observe_deferred_prompt(self) -> None:
        prompt = self._prompt
        if prompt is None or prompt.receipt_rpc_id is None or prompt.history_conflict:
            return
        if prompt.receipt_response is None:
            within_window = not self._eof and monotonic() < prompt.receipt_deadline
            if prompt.recovery_started:
                if (prompt.history is not None and not within_window
                        and not self._server.completed_receive_pending(prompt.receipt_deadline)):
                    prompt.history = None
                return
            if within_window:
                return
            self._drain_start_window(prompt)
            if prompt.receipt_response is None:
                self.recover_turn(prompt.binding, prompt.client_id)
                return
        if prompt.history is not None:
            history, prompt.history = prompt.history, None
            reply, rejected = self._read_recovery_start_reply(prompt)
            try:
                selection = self._select_start_evidence(prompt, history, reply, rejected)
            except CodexError:
                # The original history check already reported the unknown
                # association. The reply and any RPC diagnosis are recorded.
                return
            self._consume_recovered_turn(prompt.binding, prompt.client_id, selection, history, from_start=True)
            return
        try:
            self._bind_stored_start_reply(prompt)
        except CodexError as error:
            try:
                self._settle_start_error(prompt, error, observed_late=True)
            except CodexError:
                # The original call has already returned a receipt error.
                # Any new native rejection is now retained as a diagnostic.
                pass

    def _bind_stored_start_reply(self, prompt: _Prompt) -> str | None:
        reply = self._read_stored_start_reply(prompt)
        return None if reply is None else self._bind_start_reply(prompt, reply)

    def _read_stored_start_reply(self, prompt: _Prompt) -> _StartReply | None:
        response = self._take_start_reply(prompt)
        if response is None:
            return None
        result, ref = self._rpc_result("turn/start", *response)
        return self._start_reply(result, ref)

    def _read_recovery_start_reply(self, prompt: _Prompt | None) -> tuple[_StartReply | None, bool]:
        if prompt is None:
            return None, False
        try:
            return self._read_stored_start_reply(prompt), False
        except CodexError as error:
            self._diagnostic(error, "turn/start", prompt.binding)
            return None, _native_rejected_start(error)

    def _check_new_turn(self, *, allow_prompt=False) -> None:
        self._require_writer()
        if self._thread_status not in _KNOWN_THREAD_STATUSES:
            raise CodexError(
                "native_protocol_unsupported",
                "Codex's latest native thread status could not be interpreted. Waiting for verified idle.",
            )
        if self._thread_status != "idle" or self._active is not None or (self._prompt and not allow_prompt):
            if self._thread_status != "idle":
                reason = f"the latest native thread status is {self._thread_status}, so idle is unverified"
            elif self._active is not None:
                reason = "an earlier native turn is still active despite the idle thread status"
            else:
                reason = "the earlier prompt on this thread still lacks a settled write or turn binding"
            raise CodexError(
                "native_turn_unsettled",
                f"Codex refused to start a new turn because {reason}.",
            )

    def _bind_turn(self, binding, client_id, ident, method, ref, *, from_start, saved_terminal=False) -> _Turn:
        existing = self._turns.get(ident)
        old_id = self._operations.get(binding.operation_id)
        if (old_id is not None and old_id != ident) or (existing is not None and (
            (existing.binding.operation_id, existing.binding.turn_id, existing.client_id)
            != (binding.operation_id, binding.turn_id, client_id)
        )):
            raise CodexError("binding_mismatch", "This Codex turn already belongs to another local operation",
                             native_record_ref=ref)
        if existing is not None:
            if saved_terminal:
                existing.saved_terminal = True
                if self._active == ident:
                    self._active = None
            self._recovering = False
            return existing
        pending = self._prompt
        tier = {}
        if pending is not None and pending.binding.operation_id == binding.operation_id and pending.written:
            tier = {"service_tier_ref": pending.service_tier_ref}
        if not saved_terminal:
            self._event("turn_bound", method, ref, binding, ident, client_user_message_id=client_id, **tier,
                        **({"thread_settings": self._thread_model_settings()} if from_start else {}))
        turn = _Turn(binding, ident, client_id, from_start, saved_terminal=saved_terminal)
        self._turns[ident] = turn
        self._operations[binding.operation_id] = ident
        self._flush_usage(turn)
        if pending is not None and pending.binding.operation_id == binding.operation_id:
            self._active = ident
            self._prompt = None
            for params, settings_ref in pending.settings:
                self._observe_settings(params, settings_ref, turn)
        early = self._early.pop(ident, ())
        for received in early:
            packet = received.packet
            frame = packet.message
            method, params = frame["method"], _object(frame.get("params"))
            if "id" in frame:
                self._callback(packet, method, params, turn, record_ref=received.record_ref)
            else:
                if (received.record_ref is not None and method in _PROTECTED_NOTIFICATIONS
                        and (issue := protected_payload_issue(method, params)) is not None):
                    self._diagnose_unrecognized_payload(method, received.record_ref, binding, ident, issue)
                self._turn_notification(method, params, turn, received.record_ref)
        self._recovering = False
        if pending is not None and self._prompt is None:
            # Only settlement of that prompt can retire its other candidates.
            self._reject_unbound_callbacks()
            self._early.clear()
        return turn

    def recover_turn(
        self, binding: CodexBinding, client_user_message_id: str, native_turn_id: str | None = None, *,
        answer_pending: bool = False, saved_terminal: bool = False,
        owner_exited: bool = False, _write_error: CodexError | None = None,
    ) -> str | None:
        self.recovery_error = None
        self.recovery_other_turn_active = False
        self.recovery_original_in_progress = False
        self._verify_binding(binding, operation=True)
        if not self._initialized or self.thread_id is None or not text_id(client_user_message_id):
            raise CodexError("binding_mismatch", "The original Codex thread and client message ID are required")
        if binding.operation_id in self._not_written:
            return None
        pending = self._prompt
        if pending is not None and pending.binding.operation_id != binding.operation_id:
            pending = None
        if pending is not None and (
            pending.binding.turn_id != binding.turn_id or pending.client_id != client_user_message_id
        ):
            raise CodexError("binding_mismatch", "The original Codex prompt does not match this operation")
        self._attempted.add(binding.operation_id)
        recorded_id = self._operations.get(binding.operation_id)
        if native_turn_id is not None and (not text_id(native_turn_id) or (recorded_id and native_turn_id != recorded_id)):
            raise CodexError("binding_mismatch", "The original Codex turn ID conflicts with this operation")
        known = native_turn_id or recorded_id
        if saved_terminal:
            if known is None:
                raise CodexError("binding_mismatch", "The saved Codex terminal lacks an original native turn ID")
            self._bind_turn(binding, client_user_message_id, known, None, None, from_start=False, saved_terminal=True)
        if answer_pending and known in self._turns:
            # The projection can withhold an answer the driver tried to publish.
            # Only the durable projection decides whether this item is still due.
            self._get_turn(binding, known).answer_published = False
        recovering_prompt = pending if known is None else None
        reply_may_follow_history = False
        if recovering_prompt is not None:
            recovering_prompt.recovery_started = True
            reply_may_follow_history = (
                recovering_prompt.receipt_rpc_id is not None and monotonic() < recovering_prompt.receipt_deadline
            )
        self._recovering = True
        history = _StartHistory()
        page_requests = []
        method = "thread/turns/list"
        try:
            list_turns(self._history_rpc(binding, page_requests=page_requests), self.thread_id, history.turns)
        except CodexError as error:
            history.fault = (method, error)
        self.recovery_other_turn_active = any(
            native_id != known and turn.get("status") == "inProgress"
            for native_id, (turn, _) in history.turns.items()
        )
        self._finish_history_scan(page_requests, method, binding, None, history.fault[1] if history.fault else None)
        try:
            if known is not None:
                if known not in history.turns and not saved_terminal:
                    if history.fault is not None:
                        raise history.fault[1]
                    raise CodexError("native_history_unavailable", "The bound Codex turn is missing from history")
                selection = _RecoveredTurn(known, method, history.turns[known][1] if known in history.turns else None)
            else:
                selection = self._reconcile_start(
                    binding, client_user_message_id, recovering_prompt, history,
                    reply_may_follow_history=reply_may_follow_history,
                )
            ident = self._consume_recovered_turn(
                binding, client_user_message_id, selection, history, from_start=pending is not None,
                owner_exited=owner_exited, answer_pending=answer_pending,
            )
            if history.fault is not None:
                self.recovery_error = history.fault[1]
            if known is None and self._prompt is None:
                self._reject_unbound_callbacks()
                self._early.clear()
                self._flush_errors()
            return ident
        except CodexError as error:
            self._recovering = False
            self.recovery_error = error
            if error.code == "binding_mismatch" and known is not None:
                raise
            if known is None:
                write_status = pending.write_status if pending is not None else None
                if write_status in (None, "not_started"):
                    write_status = _write_error.write_status if _write_error is not None else None
                self._diagnostic(
                    error, "thread/turns/list", binding, acceptance="native_prompt_send_unknown",
                    native_prompt_send_unknown=True, client_user_message_id=client_user_message_id,
                    **({"write_status": write_status, "write_status_scope": "business_action"}
                       if write_status is not None else {}),
                )
            else:
                self._diagnostic(error, "thread/turns/list", binding, known)
            if self._prompt is None:
                self._reject_unbound_callbacks()
            self._flush_errors()
            return None

    def _consume_recovered_turn(self, binding, client_id, selection, history, *, from_start, owner_exited=False,
                                answer_pending=False):
        if selection is None:
            self._prompt = None
            self._recovering = False
            ident = None
        else:
            ident, items = selection.native_id, selection.items
            if items is not None:
                self._restore_file_scopes(ident, items[0])
            turn = self._bind_turn(binding, client_id, ident, selection.method, selection.ref, from_start=from_start)
            if turn.saved_terminal:
                turn.recovery_ref = selection.ref or self._thread_status_ref
            if ident in history.turns:
                status_ref = self._thread_status_ref if owner_exited and history.fault is None else None
                states = [item.get("status") for item, _ in history.turns.values()] if status_ref else []
                idle = status_ref if self._thread_status == "idle" and all(state in TERMINAL_STATES for state in states) else None
                active = (status_ref if self._thread_status in {"active", "notLoaded"} and states.count("inProgress") == 1
                          else None)
                self._observe_history(turn, *history.turns[ident], idle_ref=idle, active_ref=active)
            if turn.stopped and not turn.answer_published and (answer_pending or not turn.saved_terminal):
                if turn.terminal is None or selection.terminal_before_items != turn.terminal[0]["status"]:
                    items = None
                self._queue_answer(turn, items)
        if history.fault is not None:
            failed_method, error = history.fault
            self._diagnostic(error, failed_method, binding, ident)
        self._flush_errors()
        return ident

    def _reconcile_start(self, binding, client_id, prompt, history, *, reply_may_follow_history):
        # An unavailable page can withhold uniqueness. Only inspected items
        # can affirm that the timely reply points at a different input.
        earlier = prompt.history if prompt is not None else None
        reply, rejected = self._read_recovery_start_reply(prompt)
        reply_id = reply.native_id if reply is not None else None
        pending_reply = (reply_may_follow_history or earlier is not None) and prompt.receipt_rpc_id is not None
        for candidate, (native, _) in history.turns.items():
            stopped = self._stop_before_history_items(candidate, native, from_start=prompt is not None)
            pages = ItemPages(self.thread_id, candidate, verify_client_ids=True)
            items = None
            page_requests = []
            method = "thread/items/list"
            try:
                items = list_items(self._history_rpc(binding, candidate, page_requests=page_requests), pages)
            except CodexError as error:
                self._finish_history_scan(page_requests, method, binding, candidate, error)
                if history.fault is None:
                    history.fault = (method, error)
            else:
                self._finish_history_scan(page_requests, method, binding, candidate)
                self._record_file_history_pages(items[0], binding, candidate)
            can_be_reply_target = candidate == reply_id or pending_reply
            if can_be_reply_target:
                history.scans[candidate] = items, stopped
            for item_id, entry in pages.items.items():
                item, ref = entry.item, entry.ref
                observed_id = item.get("clientId")
                if item["type"] != "userMessage" or not text_id(observed_id):
                    continue
                if observed_id != client_id:
                    if can_be_reply_target:
                        history.other_inputs.add(candidate)
                    continue
                if history.match is not None:
                    if prompt is not None:
                        prompt.history_conflict = True
                        prompt.history = None
                    raise CodexError("native_turn_association_ambiguous",
                                     "More than one native user item matches the Codex client message ID",
                                     native_record_ref=ref)
                history.match = _RecoveredTurn(candidate, "thread/items/list", ref, items, stopped)
                history.observed_claims.add((candidate, item_id))

        if pending_reply:
            # An explicit recovery can start while the original window is
            # still open. Keep this scan available to a later eligible reply.
            reply, rejected = self._read_recovery_start_reply(prompt)
        if earlier is not None:
            history.retain(earlier)
        if prompt is not None:
            prompt.history = history if pending_reply and prompt.receipt_rpc_id is not None and history.turns else None
        return self._select_start_evidence(prompt, history, reply, rejected)

    def _select_start_evidence(self, prompt, history, reply, rejected):
        match = history.match
        if match is not None and history.fault is None:
            if reply is not None and match.native_id == reply.native_id:
                return _RecoveredTurn(reply.native_id, "turn/start", reply.ref, match.items, match.terminal_before_items)
            return match
        if reply is not None:
            ident = reply.native_id
            claims = history.observed_claims
            contradiction = (
                len(claims) > 1 or any(candidate != ident for candidate, _ in claims)
                or (not claims and ident in history.other_inputs)
            )
            if not contradiction:
                return _RecoveredTurn(ident, "turn/start", reply.ref, *history.scans.get(ident, (None, None)))
            prompt.history_conflict = True
        if rejected and not history.observed_claims and not self._early:
            return None
        if history.fault is not None:
            raise history.fault[1]
        raise CodexError("native_turn_association_missing", "No native user item matches the Codex client ID")

    def _stop_before_history_items(self, candidate, native, *, from_start):
        if _history_terminal(native):
            return native["status"]
        for received in self._early.get(candidate, ()):
            frame = received.packet.message
            if frame.get("method") == "turn/completed":
                turn = frame["params"]["turn"]
                if _live_terminal(turn, from_start=from_start):
                    return turn["status"]
        return None

    def _history_rpc(self, binding, native_turn_id=None, *, page_requests):
        def call(method, params):
            return self._call(method, params, binding, native_turn_id, page_requests=page_requests)
        return call

    def _consume_history_page(self, requests, method, request_ref, response_ref, binding, native_turn_id):
        self._event("history_page_consumed", method, response_ref, binding, native_turn_id,
                    proof_version=1, scan_ref=requests[0] if requests else request_ref,
                    request_ref=request_ref, page_index=len(requests))
        requests.append(request_ref)

    def _finish_history_scan(self, requests, method, binding, native_turn_id, error=None):
        if requests:
            self._event("history_scan", method, None, binding, native_turn_id, proof_version=1,
                        scan_ref=requests[0], page_count=len(requests), scan_error=error.code if error else None)

    def _observe_history(self, turn: _Turn, native: dict, ref: dict, *, idle_ref=None, active_ref=None) -> None:
        started = native.get("startedAt")
        if type(started) is int and started >= 0:
            self._started(turn, "thread/turns/list", ref, started)
        if turn.saved_terminal:
            # A persisted stop alone does not identify a successful turn.
            turn.saved_status = native["status"] if _history_terminal(native) else None
            return
        completed = native.get("completedAt")
        status = native.get("status")
        if _history_terminal(native):
            self._set_terminal(turn, native, "thread/turns/list", ref)
        elif not turn.from_start and status == "interrupted" and completed is None:
            if idle_ref is not None:
                self._set_terminal(turn, native, "thread/turns/list", ref, terminal_basis={
                    "reason": "history_interrupted_without_completion_time", "thread_status_ref": idle_ref,
                })
            else:
                self._event("diagnostic", "thread/turns/list", ref, turn.binding, turn.native_id,
                            evidence_kind="observer", code="native_history_terminal_unconfirmed",
                            message="Codex history reports interruption without a completion timestamp")
        if turn.terminal is None and status == "inProgress":
            self.recovery_original_in_progress = True
            self._event("recovered_active", "thread/turns/list", ref, turn.binding, turn.native_id,
                        evidence_kind="observer", thread_status=self._thread_status, thread_status_ref=active_ref)
            if active_ref is not None and self._active in (None, turn.native_id) and self._thread_status == "active":
                turn.recovered_active = True
                self._active = turn.native_id
            elif self.writable and self._thread_status == "active" and self._active is None:
                self._active = turn.native_id

    def interrupt(self, binding: CodexBinding, native_turn_id: str) -> dict:
        self._verify_binding(binding, operation=True, action=True)
        turn = self._get_turn(binding, native_turn_id)

        def check():
            self._require_writer()
            if (turn.stopped or self._active != turn.native_id
                    or turn.recovered_active and self.active_turn != turn.native_id):
                raise CodexError("binding_mismatch", "The original Codex turn is no longer active")

        try:
            result, ref = self._call("turn/interrupt", {
                "threadId": self.thread_id, "turnId": turn.native_id,
            }, binding, turn.native_id, check=check, action=True)
        except CodexError as error:
            if error.code != "native_receipt_unavailable":
                self._diagnostic(error, "turn/interrupt", binding, turn.native_id)
            raise
        self._event("control_result", "turn/interrupt", ref, binding, turn.native_id, result=result)
        return result

    def check_steer(self, binding, native_turn_id):
        self._verify_binding(binding, operation=True)
        self._require_writer()
        turn = self._get_turn(binding, native_turn_id)
        if turn.stopped or self._active != native_turn_id:
            raise CodexError("turn_not_active", "The original Codex turn is no longer active")
        self._check_permissions()

    def steer(self, binding, native_turn_id, client_id, instruction):
        if not text_id(binding.steer_id) or not text_id(client_id) or binding.steer_id in self._attempted_steers:
            raise CodexError("binding_mismatch", "A new durable Codex steering attempt is required")
        self._attempted_steers.add(binding.steer_id)
        self.check_steer(binding, native_turn_id)
        result, _ = self._call("turn/steer", {
            "threadId": self.thread_id, "expectedTurnId": native_turn_id, "clientUserMessageId": client_id,
            "input": [{"type": "text", "text": instruction, "text_elements": []}],
        }, binding, native_turn_id, action=True, check=lambda: self.check_steer(binding, native_turn_id))
        return result

    def drain_received(self):
        self._drain()

    def queue_steer_history(self, native_turn_id):
        turn = self._turns.get(native_turn_id)
        if turn is None or self._eof or self._steer_states is None:
            return False
        if self.has_answer_read(native_turn_id):
            return True
        if native_turn_id not in self._steer_reads:
            self._steer_reads[native_turn_id] = _ItemRead(
                turn, ItemPages(self.thread_id, native_turn_id, verify_client_ids=True),
            )
        return True

    def observing_steers(self):
        return bool(self._steer_reads)

    def _get_turn(self, binding: CodexBinding, native_turn_id: str) -> _Turn:
        turn = self._turns.get(native_turn_id) if text_id(native_turn_id) else None
        if turn is None or (turn.binding.operation_id, turn.binding.turn_id) != (binding.operation_id, binding.turn_id):
            raise CodexError("binding_mismatch", "The native Codex turn does not match this local operation")
        return turn

    def close(self) -> None:
        raise CodexError("unsupported_provider", "Codex does not support the public close action")

    def stop_receiving(self, deadline: float, *, drain_stdout=False) -> None:
        if self._receive_deadline is not None:
            return
        self._receive_deadline = deadline
        self._drain_stdout = drain_stdout
        if drain_stdout:
            self._server.begin_receive_drain()
        else:
            self._server.stop_receiving()

    def retain_queued_receives(self) -> None:
        """Commit the numbered input within the shutdown deadline."""
        if self._receive_drain_finished:
            return
        if self._receive_deadline is None:
            self._receive_deadline = monotonic() + RECEIVE_DRAIN_TIMEOUT
        self._archiving_receives = True
        try:
            while (remaining := self._receive_deadline - monotonic()) > 0:
                try:
                    if not self._pump(remaining if self._drain_stdout else 0):
                        break
                except _ReceiveArchived:
                    continue
                except ReceiveStopped:
                    break
        finally:
            if self._drain_stdout:
                self._server.stop_receiving()
            self._archiving_receives = False
            self._receive_drain_finished = True

    def report_unretained_receives(self) -> None:
        if self._task is None:
            return
        with self._receive_report_lock:
            self._reap_receive_reports(retry=True, force=True)
            self._flush_ignored_receives(force=True)
            diagnosing = {seq for report in self._receive_reports for seq in report.sequences}
            unretained = tuple(seq for seq in self._server.unfinished_receive_sequences() if seq not in diagnosing)
            if unretained:
                self._receive_gap = True
                self._receive_diagnostic("native_receive_drain_incomplete", unretained, disposition=True,
                                         observation_complete=False)
        # The executor never waits for a diagnostic while receiving. At
        # shutdown give the spool a bounded chance to finish or retry the reports.
        deadline = monotonic() + DIAGNOSTIC_TIMEOUT
        while True:
            with self._receive_report_lock:
                remaining = deadline - monotonic()
                self._reap_receive_reports(retry=remaining > 0)
                if not self._receive_reports or remaining <= 0:
                    if self._server.unfinished_receive_sequences():
                        self._receive_gap = True
                    return
                attempt = self._receive_reports[0].attempt
            wait = min(_RECEIVE_RETRY_DELAY, remaining)
            if attempt is None:
                sleep(wait)
            else:
                attempt.done.wait(wait)

    def shutdown(self) -> dict:
        try:
            summary = self._server.shutdown()
        finally:
            self._writer = False
            self.report_unretained_receives()
        if summary.pop("unnumbered_receive_bytes"):
            with self._receive_report_lock:
                self._receive_gap = True
        summary["receive_observation"] = self.receive_observation()
        return summary

    def wake_receiver(self):
        if callable(wake := getattr(self._server, "wake_receiver", None)):
            wake()

    def poll(self, timeout: float | None = 0, *, interrupt=None) -> bool:
        if self._task is None:
            return False
        self._retry_receipts()
        for ident in tuple(self._pending_usage):
            if (turn := self._turns.get(ident)) is not None:
                self._flush_usage(turn)
        activity = self._pump(self._poll_wait(timeout), interrupt=interrupt)
        self._drain()
        self._observe_deferred_prompt()
        self._advance_turn_configuration()
        self._advance_file_scopes()
        self._flush_errors()
        self._advance_steer_history()
        self._advance_answer()
        return activity

    def _drain(self) -> None:
        while self._pump(0):
            pass
        self._flush_errors()

    def _check_receive_credit(self):
        failed = {seq for report in self._receive_reports if report.failed for seq in report.sequences}
        if not failed or not self._server.receive_credit_blocked():
            self._receive_credit_stalled_at = None
            return
        unfinished = self._server.unfinished_receive_sequences()
        if not unfinished or not failed.issuperset(unfinished):
            self._receive_credit_stalled_at = None
            return
        now = monotonic()
        if self._receive_credit_stalled_at is None:
            self._receive_credit_stalled_at = now
        elif now - self._receive_credit_stalled_at >= RECEIVE_DRAIN_TIMEOUT:
            self._damaged = True
            raise CodexError("native_receive_observation_incomplete",
                             "Codex receive credits are held by unreported observations")

    def _receive_with_reports(self, timeout, received_by, interrupt):
        deadline = None if timeout is None else monotonic() + timeout
        while True:
            remaining = None if deadline is None else max(0, deadline - monotonic())
            with self._receive_report_lock:
                reports_due = bool(self._receive_reports or self._ignored_receives)
            # Keep paying down receive credits even during a long RPC wait.
            wait = remaining
            if reports_due:
                wait = _RECEIVE_RETRY_DELAY if remaining is None else min(remaining, _RECEIVE_RETRY_DELAY)
            draining = self._archiving_receives and self._drain_stdout
            interruptible = getattr(self._server, "interruptible_receive", None) if interrupt is not None else None
            scope = interruptible(interrupt) if callable(interruptible) else nullcontext()
            with scope:
                packet = (self._server.receive(wait, received_by=received_by, drain=True) if draining
                          else self._server.receive(wait, received_by=received_by))
            with self._receive_report_lock:
                self._reap_receive_reports(retry=True)
                self._flush_ignored_receives()
                if packet is None and not self._archiving_receives:
                    self._check_receive_credit()
                else:
                    self._receive_credit_stalled_at = None
            if (packet is not None or wait == remaining or interrupt is not None and interrupt()
                    or self.receiving_stopped and not draining):
                return packet

    def _pump(self, timeout: float | None, *, received_by: float | None = None, interrupt=None) -> bool:
        if self._receive_deadline is not None and not self._archiving_receives:
            raise ReceiveStopped
        packet = self._receive_with_reports(timeout, received_by, interrupt)
        if packet is None:
            return False
        batch = [packet]
        turn = self._ordinary_delta(packet) if self._prepare_delta_commit is not None else None
        if turn is not None and packet.size < _DELTA_BATCH_BYTES:
            batch.extend(self._server.receive_prefix(
                lambda following: self._ordinary_delta(following) is turn,
                frames=_DELTA_BATCH_FRAMES - 1, size=_DELTA_BATCH_BYTES - packet.size,
                deadline=monotonic() + _DELTA_BATCH_SECONDS, received_by=received_by,
            ))
        try:
            if len(batch) > 1:
                self._handle_delta_batch(turn, batch)
                return True
            ignored = self._handle_receive(packet)
        except (ReceiveStopped, _ReceiveArchived):
            raise
        except BaseException:
            with self._receive_report_lock:
                sequences = tuple(item.receive_seq for item in batch
                                  if self._server.unfinished_receive_sequences(item.receive_seq))
                if sequences:
                    self._receive_gap = True
                    self._receive_diagnostic("native_receive_processing_failed", sequences, disposition=True,
                                             observation_complete=False)
            raise
        if self._server.unfinished_receive_sequences(packet.receive_seq):
            with self._receive_report_lock:
                if not self._ignored_receives:
                    self._ignored_report_at = monotonic() + _IGNORED_REPORT_INTERVAL
                self._ignored_receives[packet.receive_seq] = ignored == "unknown_notification"
                self._flush_ignored_receives()
        return True

    def _ordinary_delta(self, packet):
        frame = packet.message
        if (self._archiving_receives or not self._writer or frame is None or frame.get("method") != _DELTA_METHOD
                or "id" in frame or "error" in frame):
            return None
        params = _object(frame.get("params"))
        if (params.get("threadId") != self.thread_id or not text_id(params.get("turnId"))
                or not text_id(params.get("itemId")) or not isinstance(params.get("delta"), str)):
            return None
        turn = self._turns.get(params["turnId"])
        return turn if turn is not None and not turn.stopped else None

    def _handle_delta_batch(self, turn, batch):
        fields = self._fields(turn.binding, turn.native_id)
        evidence = [{**fields, "direction": "in", "method": _DELTA_METHOD, "receive_seq": packet.receive_seq,
                     "frame": _inbound_evidence(_DELTA_METHOD, packet.message)} for packet in batch]
        commit = self._prepare_delta_commit(evidence)
        refs = self._persist_receives(commit, tuple(packet.receive_seq for packet in batch))
        for packet, ref in zip(batch, refs, strict=True):
            self._turn_notification(_DELTA_METHOD, packet.message["params"], turn, ref)

    def _handle_receive(self, packet: Packet):
        if self._observe_receive is not None:
            self._observe_receive(packet.message)
        if not packet.eof and packet.message is not None:
            return self._route(packet)
        binding, ident = self._active_context()
        if packet.eof:
            self._eof = True
            reason = "native_connection_lost"
            ref = self._capture("local", None, {"reason": reason}, binding, ident, receive_seq=packet.receive_seq)
        else:
            self._damaged = True
            reason = "native_frame_overflow" if packet.overflow else "native_protocol_unsupported"
            if packet.overflow:
                self._receive_gap = True
            ref = self._capture("local", None,
                                {"reason": reason, "overflow": packet.overflow, "size": packet.size}, binding, ident,
                                receive_seq=packet.receive_seq)
            self._diagnostic(CodexError(reason, "Invalid Codex stdio frame", native_record_ref=ref),
                             None, binding, ident, defer_failure=True,
                             **({"overflow": packet.overflow} if packet.overflow else {}))
        self._event("observation_ended", None, ref, binding, ident, evidence_kind="observer", reason=reason)

    def _active_context(self):
        turn = self._turns.get(self._active)
        if turn is not None:
            return turn.binding, self._active
        if self._prompt is not None:
            return self._prompt.binding, None
        return self._initial_context, None

    def _route_reply(self, packet: Packet) -> None:
        frame, received_at = packet.message, packet.received_at
        ident = frame.get("id")
        if not rpc_id(ident):
            return
        sent = self._sent_rpcs.get(ident)
        if sent is None:
            return
        method, binding, native_turn_id = sent
        prompt = self._prompt
        starts_turn = (prompt is not None and ident == prompt.receipt_rpc_id and prompt.receipt_response is None
                       and received_at is not None and received_at <= prompt.receipt_deadline)
        synchronous = ident == self._waiting_rpc and method != "turn/start" and self._response is None
        item_reads = (self._reading_answer, next(iter(self._file_reads.values()), None),
                      next(iter(self._steer_reads.values()), None))
        item_read = next((read for read in item_reads
                          if read is not None and ident == read.rpc_id and read.response is None
                          and received_at is not None and received_at <= read.deadline), None)
        # The sent RPC identifies the receipt even after its consumer has gone.
        ref = self._capture_received(packet, method, binding, native_turn_id,
                                     diagnose=starts_turn or synchronous or item_read is not None)
        if starts_turn:
            prompt.receipt_response = frame, ref
        elif synchronous:
            self._response = frame, ref
        elif item_read is not None:
            item_read.response = frame, ref
        elif method == "turn/steer" and ident in self._late_steer_rpcs:
            self._late_steer_rpcs.remove(ident)
            try:
                result, _ = self._rpc_result(method, frame, ref)
            except CodexError as exc:
                self._event("late_steer_reply", method, ref, binding, native_turn_id, rpc_id=ident,
                            code=exc.code, raw_error=exc.raw_error)
            else:
                self._event("late_steer_reply", method, ref, binding, native_turn_id, rpc_id=ident, result=result)

    def _route(self, packet: Packet):
        frame = packet.message
        method = frame.get("method")
        if "method" not in frame:
            self._route_reply(packet)
            return
        if not text_id(method):
            return
        params = _object(frame.get("params"))
        thread = params.get("threadId")
        native = _object(params.get("turn"))
        ident = native.get("id") if method in _TURN_NOTIFICATIONS else params.get("turnId")
        turn = self._turns.get(ident) if thread == self.thread_id and text_id(ident) else None

        if ("id" not in frame and method in _PROTECTED_NOTIFICATIONS
                and not _critical_payload_shape(method, frame.get("params"))):
            if self.thread_id is not None and text_id(thread) and thread != self.thread_id:
                return
            binding = turn.binding if turn is not None else self._active_context()[0]
            native_id = turn.native_id if turn is not None else None
            ref = self._capture_received(packet, method, binding, native_id)
            if method == "thread/status/changed" and text_id(thread) and thread == self.thread_id:
                self._thread_status = None
                self._thread_status_ref = None
            if method == "thread/settings/updated" and thread == self.thread_id:
                self._observe_service_tier({}, method, ref)
                if self._selected_permissions:
                    self._permission_settings.clear()
                    self._event("configuration", method, ref, binding, native_id, config={}, **self._permission_facts())
            self._diagnostic(CodexError("native_protocol_unsupported", f"Malformed Codex notification for {method}",
                                        native_record_ref=ref), method, binding, native_id)
            return

        if "id" in frame or method in _REQUEST_METHODS:
            if (turn is None and thread == self.thread_id and text_id(ident)
                    and (self._recovering or (self._prompt and self._prompt.written))
                    and method in METHODS and (method != ELICITATION or params.get("mode") == "form")
                    and rpc_id(frame.get("id")) and frame["id"] not in self._requests):
                ref = self._capture_deferred_callback(packet, method, params)
                self._early.setdefault(ident, []).append(_DeferredFrame(packet, ref))
            else:
                self._callback(packet, method, params, turn)
            return
        if method.startswith(SENSITIVE_PREFIXES):
            self._capture_received(packet, method)
            return
        if method not in _NOTIFICATIONS:
            return "unknown_notification"
        if method == "thread/started":
            self._thread_started(packet, _object(params.get("thread")))
            return
        if self.thread_id is None or thread != self.thread_id:
            return
        if method == "thread/tokenUsage/updated":
            self._observe_usage(packet, params, turn)
            return
        if method == "serverRequest/resolved":
            self._resolve_request(packet, params)
            return
        if method == "thread/status/changed":
            status = params["status"]["type"]
            if status != self._thread_status:
                self._thread_status_ref = None
            self._thread_status = status
            if protected_payload_issue(method, params) is not None:
                binding, native_id = self._active_context()
                self._capture_received(packet, method, binding, native_id)
            return
        if method == "thread/settings/updated":
            binding, native_id = self._active_context()
            raw_settings = params["threadSettings"]
            checked = _settings_fields(raw_settings)
            unknown_permissions = [
                "sandbox" if key == "sandboxPolicy" else key for key in ("sandboxPolicy", "sandbox", "approvalPolicy")
                if key in raw_settings and key not in checked
            ]
            selected = {"threadId": thread, "threadSettings": checked, "unknownPermissions": unknown_permissions}
            ref = self._capture_received(packet, method, binding, native_id)
            if self._prompt and self._prompt.written:
                self._prompt.settings.append((selected, ref))
            else:
                self._observe_settings(selected, ref, self._turns.get(self._active))
            return
        if method not in _ITEM_UPDATES | _ITEM_NOTIFICATIONS | _TURN_NOTIFICATIONS | _PROGRESS_NOTIFICATIONS | {
            _MODEL_NOTIFICATION,
        }:
            return
        # Keep a committed receipt even when there is no business consumer.
        # Keep steering evidence bound even if its notification follows the terminal frame.
        live = turn is not None and self._writer and not turn.stopped
        steer_item = (self._steer_states is not None and method in _ITEM_NOTIFICATIONS
                      and params["item"].get("type") == "userMessage" and text_id(params["item"].get("clientId")))
        scoped = turn is not None and (live or method in _TURN_NOTIFICATIONS or method == _MODEL_NOTIFICATION or steer_item)
        observation = None
        if turn is not None and turn.stopped and not scoped and codex_observation.answer_item_notification(method, params):
            # A notice can wake a bound turn. Item attribution still needs
            # the independently verified item proof used by the evidence index.
            observation = {"operation_id": turn.binding.operation_id, "turn_id": turn.binding.turn_id,
                           "native_turn_id": ident}
        ref = self._capture_received(packet, method, turn.binding if scoped else None,
                                     ident if scoped else None, diagnose=turn is not None, answer_observation=observation)
        if turn is not None:
            self._turn_notification(method, params, turn, ref)
        elif text_id(ident) and (self._recovering or (self._prompt and self._prompt.written)):
            self._early.setdefault(ident, []).append(_DeferredFrame(packet, ref))

    def _thread_started(self, packet: Packet, thread) -> None:
        ident = thread.get("id")
        if not text_id(ident):
            return
        if self.thread_id is None and self._creating:
            method = "thread/started"
            ref = self._capture_received(packet, method, diagnose=False)
            payload = packet.message["params"]
            issue = protected_payload_issue(method, payload)
            diagnosis = None if issue is None else {
                "issue": issue, "affects_execution": not self._thread_extension_compatible(method, payload),
            }
            self._early_thread_starts.append((ident, ref, diagnosis))
        elif ident == self.thread_id:
            ref = self._capture_received(packet, "thread/started", self._initial_context)
            self._event("thread_started", "thread/started", ref, self._initial_context)

    def _observe_settings(self, params, ref, turn) -> None:
        settings = params["threadSettings"]
        config = _pick(settings, _THREAD_CONFIG)
        if "effort" in settings:
            config["reasoningEffort"] = settings["effort"]
        if "sandboxPolicy" in settings:
            config["sandbox"] = settings["sandboxPolicy"]
        self._observe_service_tier(config, "thread/settings/updated", ref)
        self.config.update(config)
        if "sandbox" in config or "approvalPolicy" in config:
            self._permission_ref = ("thread/settings/updated", ref)
        if self._selected_permissions:
            for key in params.get("unknownPermissions", ()):
                self._permission_settings[key] = None
            for key in ("sandbox", "approvalPolicy"):
                if key in config:
                    self._permission_settings[key] = config[key] if turn is not None or self._checked_settings is not None else None
        self._event("configuration", "thread/settings/updated", ref, turn.binding if turn else None,
                    turn.native_id if turn else None, config=config, configuration_scope="thread",
                    **self._permission_facts(),
                    **({"thread_settings": self._thread_model_settings()}
                       if turn is not None and turn.from_start and not turn.started else {}))

    def _observe_service_tier(self, settings, method, ref):
        self._service_tier = observed_service_tier(settings)
        self._service_tier_ref = (method, ref)
        if "serviceTier" not in settings:
            self.config.pop("serviceTier", None)

    @property
    def service_tier_observation(self):
        if self._service_tier is not None and self._service_tier_ref is not None:
            return self._service_tier, *self._service_tier_ref
        return None

    def _thread_model_settings(self):
        return {"model": self.config.get("model") or "unknown",
                "reasoning_effort": self.config.get("reasoningEffort") or "unknown"}

    def _turn_notification(self, method: str, params: dict, turn: _Turn, ref) -> None:
        ident = turn.native_id
        if method == _MODEL_NOTIFICATION:
            settings = {key: params.get(key) for key in ("fromModel", "toModel", "reason")}
            if ref is not None and all(text_id(value) and not contains_credentials(value) for value in settings.values()):
                self._event("model_rerouted", method, ref, turn.binding, ident, reroute=settings)
            return
        if method in _TURN_NOTIFICATIONS:
            native = params["turn"]
            if method == "turn/started" and turn.from_start and native.get("status") == "inProgress":
                started = native.get("startedAt")
                self._started(turn, method, ref, int(started) if json_integer(started) else None)
            elif method == "turn/completed" and _live_terminal(native, from_start=turn.from_start or turn.recovered_active):
                self._set_terminal(turn, native, method, ref)
            return
        if turn.stopped and (
            turn.answer_published or method not in ("item/agentMessage/delta", "item/completed")
        ):
            return
        if method in _PROGRESS_NOTIFICATIONS:
            if ref is not None and self._writer and (progress := _turn_progress(method, params)):
                self._event("progress", method, ref, turn.binding, ident, progress=progress)
            return
        file_item = None
        completed_item = None
        if method == "item/fileChange/patchUpdated":
            if text_id(params.get("itemId")):
                file_item = (params["itemId"], params.get("changes"))
        elif method in _ITEM_NOTIFICATIONS:
            item = _object(params.get("item"))
            if turn.from_start and not turn.stopped:
                self._item_progress(turn, method, item, ref)
            if method == "item/completed" and item.get("type") == "agentMessage":
                completed_item = item
            elif not turn.stopped and item.get("type") == "fileChange" and text_id(item.get("id")):
                file_item = (item["id"], item.get("changes"))
        if method == "item/agentMessage/delta":
            turn.answer.add_delta(params)
        if completed_item is not None:
            turn.answer.add_item(completed_item, ref)
            deferred = turn.deferred_answer
            if deferred is not None and completed_item["id"] == deferred[0]:
                turn.deferred_answer = None
                self._queue_answer(turn, deferred[1])
                if (queued := self._answer_reads.get(ident)) is not None:
                    queued.hydration_done = True
        if file_item is not None:
            self._remember_files(ident, *file_item, ref)

    def _item_progress(self, turn, method, item, ref):
        kind, item_id = item.get("type"), item.get("id")
        if ref is None or not (text_id(kind) and text_id(item_id)):
            return
        if kind in TOOL_ITEMS:
            turn.tool_ids.add(item_id)
            state = item.get("status")
            if not isinstance(state, str) or state not in TOOL_STATES:
                state = "inProgress" if method == "item/started" else "completed"
            if state == "inProgress" and method != "item/completed":
                turn.running_tools.add(item_id)
            else:
                turn.running_tools.discard(item_id)
            previous = turn.recent_tools.pop(item_id, {})
            fields = {"type": kind, "status": state}
            if kind == "commandExecution":
                program = program_name(item.get("command")) or previous.get("command")
                if program:
                    fields["command"] = program
            turn.recent_tools[item_id] = fields
            if len(turn.recent_tools) > 3:
                del turn.recent_tools[next(iter(turn.recent_tools))]
            progress = {"tool_calls": len(turn.tool_ids), "recent_tools": list(reversed(turn.recent_tools.values()))}
        elif kind == "agentMessage" and item.get("phase") == "commentary" and method == "item/completed":
            progress = {"latest_commentary": commentary_excerpt(item.get("text"))}
        else:
            return
        self._event("progress", method, ref, turn.binding, turn.native_id, progress=progress)

    def _remember_files(self, ident, item_id, changes, ref):
        self._files[(ident, item_id)] = (changes if file_changes_shape(changes) else None, ref)

    def _restore_file_scopes(self, ident, items):
        for entry in items.values():
            item = entry.item
            if item["type"] == "fileChange" and not entry.output_deferred and file_changes_shape(item.get("changes")):
                # A live update in the current generation takes precedence over history.
                self._files.setdefault((ident, item["id"]), (item["changes"], entry.ref))

    def _record_file_history_pages(self, items, binding, native_turn_id):
        refs = []
        for entry in items.values():
            if entry.item["type"] == "fileChange" and entry.ref not in refs:
                refs.append(entry.ref)
                self._capture("local", "thread/items/list", {"consumed_file_page_ref": entry.ref}, binding, native_turn_id)

    def _observe_usage(self, packet: Packet, params, turn) -> None:
        method = "thread/tokenUsage/updated"
        binding = turn.binding if turn is not None else None
        ident = params["turnId"] if text_id(params.get("turnId")) else None
        ref = self._capture_received(packet, method, binding, ident)
        try:
            snapshot = UsageSnapshot.from_event(params)
        except ValueError as error:
            self._diagnostic(CodexError("native_usage_invalid", str(error), native_record_ref=ref),
                             method, binding, ident)
            return
        key = snapshot.key
        if key in self._seen_usage:
            return
        pending = self._pending_usage.setdefault(snapshot.native_turn_id, {})
        pending.setdefault(key, (params["tokenUsage"], ref))
        if turn is not None:
            self._flush_usage(turn)

    def _flush_usage(self, turn: _Turn) -> None:
        pending = self._pending_usage.get(turn.native_id)
        if pending is None:
            return
        for key, (counters, ref) in tuple(pending.items()):
            try:
                self._event("usage", "thread/tokenUsage/updated", ref, turn.binding, turn.native_id,
                            total=counters["total"], last=counters["last"], snapshot_key=key)
            except Exception:
                # The next poll or a native replay can retry the original proof.
                return
            self._seen_usage.add(key)
            del pending[key]
        del self._pending_usage[turn.native_id]

    def _started(self, turn, method, ref, started) -> None:
        if not turn.started:
            self._event("native_start", method, ref, turn.binding, turn.native_id,
                        started_at=started, native_start_evidence={"kind": method, "native_record_ref": ref})
            turn.started = True

    def _set_terminal(self, turn, native, method, ref, *, terminal_basis=None) -> None:
        if turn.saved_terminal:
            return
        if turn.terminal is not None:
            if turn.terminal[0]["status"] != native["status"]:
                self._event("diagnostic", method, ref, turn.binding, turn.native_id, code="native_terminal_conflict",
                            message="Codex reported different terminal states for the same turn")
            return
        turn.terminal = (native, method, ref)
        if self._active == turn.native_id:
            self._active = None
            if self._thread_status == "active":
                self._thread_status = "idle"
                self._thread_status_ref = None
        for ident, request in tuple(self._requests.items()):
            if request.turn is turn:
                self._close_request(ident, request, method, ref, "turn_terminal")
        self._file_reads.pop(turn.native_id, None)
        self._steer_reads.pop(turn.native_id, None)
        for key in [key for key in self._files if key[0] == turn.native_id]:
            del self._files[key]
        status = native["status"]
        completed = native.get("completedAt")
        self._event(
            "terminal", method, ref, turn.binding, turn.native_id,
            terminal_kind="native_stop", stop_reason=status, final=turn.answer_published, prompt_terminal=True,
            state={"completed": "completed", "failed": "failed", "interrupted": "cancelled"}[status],
            completed_at=int(completed) if json_integer(completed) else None,
            raw_error=_safe_error(native.get("error")) or None,
            **({"terminal_basis": terminal_basis} if terminal_basis is not None else {}),
        )
        self._queue_answer(turn)

    def _queue_answer(self, turn: _Turn, items=None) -> None:
        if turn.answer_published or (self._reading_answer is not None and self._reading_answer.turn is turn):
            return
        read = self._answer_reads.get(turn.native_id)
        if read is None:
            read = _AnswerRead(turn, ItemPages(self.thread_id, turn.native_id,
                                              verify_client_ids=bool(self._steer_states and self._steer_states(turn.binding))))
            self._answer_reads[turn.native_id] = read
        if items is not None:
            read.ready = items
            read.retry_at = 0
            read.deadline = monotonic() + self._rpc_timeout

    def _poll_wait(self, timeout: float | None) -> float | None:
        if self._eof:
            # A synchronous RPC can consume EOF before the controller's next poll.
            return 0
        now = monotonic()
        deadline = float("inf") if timeout is None else now + timeout
        # Return to the controller when receive credits or their diagnostics
        # may change, even if the peer sends no further frame.
        with self._receive_report_lock:
            if self._ignored_receives:
                deadline = min(deadline, self._ignored_report_at)
            if self._receive_reports:
                deadline = min(deadline, now + _RECEIVE_RETRY_DELAY)
        if self._deferred_receipts or self._pending_usage.keys() & self._turns.keys():
            deadline = min(deadline, now + _RECEIVE_RETRY_DELAY)
        if self._turn_settings_retry is not None:
            turn, _, retry_at = self._turn_settings_retry
            if turn.started or turn.stopped:
                deadline = min(deadline, 0 if turn.stopped else retry_at)
        prompt = self._prompt
        if prompt is not None and prompt.receipt_rpc_id is not None and not prompt.history_conflict:
            if prompt.receipt_response is not None:
                return 0
            if not prompt.recovery_started:
                deadline = min(deadline, prompt.receipt_deadline)
        file_read = next(iter(self._file_reads.values()), None)
        if file_read is not None:
            deadline = min(deadline, file_read.wake_at)
        if steer_read := next(iter(self._steer_reads.values()), None):
            deadline = min(deadline, steer_read.wake_at)
        read = self._reading_answer
        if read is None:
            deadline = min(deadline, min((item.retry_at for item in self._answer_reads.values()), default=deadline))
        elif read.ready is None or read.rpc_id is not None:
            deadline = min(deadline, read.wake_at)
        elif self._damaged or not self._server.receive_pending():
            return 0
        else:
            deadline = min(deadline, read.deadline)
        return None if deadline == float("inf") else max(0, deadline - now)

    def _advance_item_pages(self, read: _ItemRead) -> ItemScan | None:
        method = "thread/items/list"
        turn = read.turn
        try:
            if read.response is not None:
                raw, ref = read.response
                read.response = read.rpc_id = None
                self._consume_history_page(read.page_requests, method, read.write_ref, ref, turn.binding, turn.native_id)
                result, _ = self._rpc_result(method, raw, ref)
                if read.pages.accept(result, ref):
                    self._finish_history_scan(read.page_requests, method, turn.binding, turn.native_id)
                    if isinstance(read, _FileRead):
                        self._record_file_history_pages(read.pages.items, turn.binding, turn.native_id)
                    return read.pages.items, ref
            self._request_item_rpc(read, method, read.pages.params())
        except CodexError as error:
            self._finish_history_scan(read.page_requests, method, turn.binding, turn.native_id, error)
            raise
        return None

    def _request_item_rpc(self, read: _ItemRead, method: str, params: dict) -> None:
        if self._eof:
            raise CodexError("native_connection_lost", "Codex stdio closed during item history")
        if read.rpc_id is None:
            self._request_seq += 1
            read.rpc_id = self._request_seq
            read.write_ref = self._write(
                {"id": read.rpc_id, "method": method, "params": params},
                method, read.turn.binding, read.turn.native_id,
            )
            read.deadline = monotonic() + self._rpc_timeout
        elif monotonic() >= read.deadline and not self._server.completed_receive_pending(read.deadline):
            raise CodexError("native_rpc_timeout", f"No matched Codex response for {method}",
                             native_record_ref=read.write_ref, write_status="written")

    def _advance_steer_history(self):
        read = next(iter(self._steer_reads.values()), None)
        if read is None:
            return
        turn = read.turn
        try:
            scan = self._advance_item_pages(read)
        except CodexError:
            self._steer_reads.pop(turn.native_id, None)
        else:
            if scan is not None:
                self._steer_reads.pop(turn.native_id, None)
                self._observe_steer_items(turn, *scan, terminal=turn.stopped)
        finally:
            if turn.saved_terminal and not self.has_steer_read(turn.native_id) and self._finish_answer_read is not None:
                self._finish_answer_read(turn.binding)

    def _observe_steer_items(self, turn, items, ref, *, terminal=False):
        states = self._steer_states(turn.binding) if self._steer_states is not None else {}
        if not states:
            return states
        by_client = {}
        for item in items.values():
            client_id = item.item.get("clientId")
            if item.item["type"] == "userMessage" and text_id(client_id) and client_id in states:
                by_client[client_id] = item if client_id not in by_client else None
        for item in by_client.values():
            if item is not None:
                self._event("steer_item", "thread/items/list", item.ref, turn.binding, turn.native_id,
                            item_id=item.item["id"], client_user_message_id=item.item["clientId"])
        if terminal:
            self._event("steer_history_checked", "thread/items/list", ref, turn.binding, turn.native_id)
        return self._steer_states(turn.binding)

    def _advance_deferred_item(self, read: _AnswerRead) -> bool:
        turn = read.turn
        method = "thread/items/read"
        item_id = read.deferred.item["id"]
        matched = read.response
        try:
            if matched is None:
                self._request_item_rpc(read, method, {
                    "threadId": self.thread_id, "turnId": turn.native_id, "itemIds": [item_id],
                })
                return False
            raw, ref = matched
            read.response = read.rpc_id = None
            result, _ = self._rpc_result(method, raw, ref)
            read.hydrated = read_persisted_item(result, ref, self.thread_id, turn.native_id, item_id)
        except CodexError as error:
            self._diagnostic(error, method, turn.binding, turn.native_id)
            if matched is None or (
                error.code == "native_rpc_error" and _object(error.raw_error).get("code") not in _ITEM_READ_REQUEST_ERRORS
            ):
                raise
        else:
            if read.hydrated is None or read.hydrated.output_deferred or read.hydrated.text is None:
                self._event("diagnostic", method, ref, turn.binding, turn.native_id,
                            code="native_answer_output_deferred",
                            message="Codex item read did not confirm complete final output")
        read.hydration_done = True
        read.deadline = monotonic() + self._rpc_timeout
        return True

    def _advance_answer(self) -> None:
        read = self._reading_answer
        if read is None:
            due = next((ident for ident, item in self._answer_reads.items() if item.retry_at <= monotonic()), None)
            if due is None:
                return
            read = self._answer_reads[due]
            if self._start_answer_read is not None:
                delay = self._start_answer_read(read.turn.binding, read.ready is None or read.deferred is not None)
                if delay == float("inf"):
                    self._answer_reads.pop(due)
                    return
                if delay > 0:
                    read.retry_at = monotonic() + delay
                    return
            self._reading_answer = self._answer_reads.pop(due)
        try:
            if read.ready is None:
                read.ready = self._advance_item_pages(read)
                if read.ready is None:
                    return
                read.deadline = monotonic() + self._rpc_timeout
            if read.deferred is not None and read.rpc_id is not None and not self._advance_deferred_item(read):
                return
            items, ref = read.ready
            if self._damaged:
                raise CodexError("native_protocol_unsupported", "Codex stdio was damaged during answer verification",
                                 native_record_ref=ref)
            # A partial line can contain conflicting evidence. Give the
            # already-read prefix a bounded window to complete.
            if self._server.receive_pending():
                if monotonic() >= read.deadline:
                    raise CodexError("native_received_prefix_pending", "Codex stdio did not complete the received prefix",
                                     native_record_ref=ref)
                return
            turn = read.turn
            states = self._observe_steer_items(turn, items, ref, terminal=True)
            status = turn.terminal[0]["status"] if turn.terminal else turn.saved_status
            answer = turn.answer.resolve(items, ref, from_start=turn.from_start, hydrated=read.hydrated,
                                         steer_states=states, completed=status == "completed")
            if (deferred := answer.pop("deferred_item", None)) is not None:
                if read.hydrated and deferred.item["id"] != read.hydrated.item["id"]:
                    # A verified blank tail exposed another deferred final.
                    items[read.hydrated.item["id"]] = read.hydrated
                    read.hydrated = None
                    read.hydration_done = False
                if not read.hydration_done:
                    # A live completion can prove the same item before a scheduled retry.
                    read.deferred = deferred
                    self._advance_deferred_item(read)
                    return
                if turn.from_start and not self._eof:
                    turn.deferred_answer = (deferred.item["id"], (items, ref))
            if self._managed_turns:
                readable = [view for view in (answer, answer.get("steer_fallback")) if view and view.get("reason") in {
                    "native_answer_phase_or_text_unknown", "native_final_answer_missing", "native_final_answer_ambiguous",
                }]
                if readable and (unseparated := turn.answer.unseparated(items, from_start=turn.from_start)):
                    for view in readable:
                        view["unseparated_text"] = unseparated
            self._publish_answer(turn, answer)
            self._reading_answer = None
        except CodexError as error:
            self._reading_answer = None
            # The list proves which answer is pending. A failed point read has
            # its own diagnostic and cannot serve as affirmative answer evidence.
            turn = read.turn
            fallback_ref = turn.terminal[2] if turn.terminal is not None else turn.recovery_ref
            ref = read.deferred.ref if read.deferred is not None else error.native_record_ref or fallback_ref
            unsupported = (error.origin == "native_rpc_error"
                           and _object(error.raw_error).get("code") == -32601
                           and read.deferred is None)
            self._publish_answer(read.turn, {
                "reason": error.code, "native_record_ref": ref,
                **({"observation_unrecoverable": True} if unsupported else {}),
            })
            if not self._eof and error.code in _ANSWER_RETRYABLE:
                if read.deferred is None:
                    self._queue_answer(read.turn)
                    retry = self._answer_reads[read.turn.native_id]
                else:
                    # The list scan is complete. Retry just the selected item
                    # with a fresh request ID after the existing backoff.
                    retry = read
                    retry.response = retry.rpc_id = retry.write_ref = None
                    self._answer_reads[read.turn.native_id] = retry
                retry.retry_at = monotonic() + (read.retry_delay if self._start_answer_read is None else 0.5)
                retry.retry_delay = min(30.0, 2 * read.retry_delay)
                retry.deadline = retry.retry_at + self._rpc_timeout
        finally:
            if self._reading_answer is None and self._finish_answer_read is not None:
                self._finish_answer_read(read.turn.binding)

    def _publish_answer(self, turn: _Turn, answer: dict) -> None:
        complete = "text" in answer
        answer_ref = answer.pop("native_record_ref")
        method = answer.pop("method", "thread/items/list")
        if complete or "steer_fallback" in answer or answer.get("answer_conflict") or answer["reason"] != turn.answer_reason:
            if self._managed_turns:
                for view in (answer, answer.get("steer_fallback")):
                    if view is not None:
                        separated = "text" in view
                        view["answer_attribution"] = {
                            "complete": separated or bool(view.get("unseparated_text", "").strip()),
                            "final_separated": separated,
                        }
            self._event("answer", method, answer_ref, turn.binding, turn.native_id,
                        final=complete, **answer)
        turn.answer_published = complete
        turn.answer_reason = answer.get("reason")
        if complete:
            turn.answer = Answer()
            turn.deferred_answer = None

    def _request_identity(self, ident, method, params, turn) -> dict:
        return {
            "connection_id": self.connection_id, "owner_epoch": self.owner_epoch,
            "thread_id": self.thread_id if params.get("threadId") == self.thread_id else None,
            "native_turn_id": turn.native_id if turn else None, "rpc_id": ident, "method": method,
            "item_id": params.get("itemId") if text_id(params.get("itemId")) else None,
            "approval_id": params.get("approvalId") if text_id(params.get("approvalId")) else None,
            "server_name": params.get("serverName") if text_id(params.get("serverName")) else None,
        }

    def _capture_deferred_callback(self, packet: Packet, method, params, binding=None, native_turn_id=None) -> dict:
        # A waiting request has no verified scope yet. Its arrival can be
        # recorded with the restricted fields and a commitment to the received frame.
        malformed = not optional_strings(params, _REJECTED_REQUEST_FIELDS)
        if not malformed and method != FILE:
            try:
                decode_callback(method, params, None)
            except CodexError as error:
                malformed = isinstance(error.__cause__, ValueError)
        return self._capture_received(
            packet, method, binding, native_turn_id, rejected=True, malformed=malformed,
            pending_frame_sha256=fingerprint(_inbound_evidence(method, packet.message)),
        )

    def _capture_verified_callback(self, packet: Packet, callback: Callback, turn: _Turn, arrival_ref, scope_ref) -> dict:
        method = callback.method
        if arrival_ref is None and scope_ref is None:
            return self._capture_received(packet, method, turn.binding, turn.native_id)
        evidence = {
            **self._fields(turn.binding, turn.native_id), "method": method,
            "frame": _inbound_evidence(method, packet.message), "scope_sha256": callback.scope_sha256,
            "direction": "in", "receive_seq": packet.receive_seq,
        }
        if arrival_ref is not None:
            evidence["pending_record_ref"] = arrival_ref
        if scope_ref is not None:
            evidence["scope_native_record_ref"] = scope_ref
        return self._commit_record(evidence)

    def _callback(self, packet: Packet, method, params, turn, *, lookup_scope=True, record_ref=None) -> None:
        frame = packet.message
        ident = frame.get("id")
        valid_id = rpc_id(ident)
        already = self._requests.get(ident) if valid_id else None
        binding = turn.binding if turn else None
        known_turn = turn.native_id if turn else None
        identity = self._request_identity(ident if valid_id else None, method, params, turn)
        file_key = (known_turn, identity["item_id"])
        changes, scope_ref = self._files.get(file_key, (None, None)) if method == FILE else (None, None)
        if (lookup_scope and method == FILE and turn is not None and not turn.stopped
                and identity["item_id"] is not None and valid_id and already is None
                and ident not in self._resolved and ident not in self._rejected and file_key not in self._files):
            ref = record_ref or self._capture_deferred_callback(packet, method, params, binding, known_turn)
            read = self._file_reads.get(known_turn)
            if read is None:
                read = _FileRead(turn, ItemPages(self.thread_id, known_turn))
                self._file_reads[known_turn] = read
            read.requests.append(_DeferredFrame(packet, ref))
            return
        try:
            callback = decode_callback(method, params, changes)
            if not valid_id or turn is None:
                raise CodexError("native_callback_unbound", "The Codex callback has no verified request or turn binding")
        except CodexError as error:
            self._reject_callback(error, packet, identity, binding, known_turn, record_ref=record_ref, already=already)
            return
        ref = self._capture_verified_callback(packet, callback, turn, record_ref, scope_ref)
        if already is not None:
            if already.identity != identity or already.callback.scope_sha256 != callback.scope_sha256:
                self._mark_callback_changed(already)
                self._event("diagnostic", method, ref, binding, known_turn, code="native_callback_id_conflict",
                            message="Codex changed a request or reused an open request ID", request=identity)
            return
        early_close = self._early_resolutions.pop(ident, None)
        if ident in self._rejected or (ident in self._resolved and early_close is None) or turn.stopped:
            return
        request = _Request(turn, callback, identity, ref, scope_ref or ref,
                           attempted=self._reply_attempted(deepcopy(identity)))
        self._requests[ident] = request
        self._publish_callback(request, respondable=self.writable and not (request.attempted or early_close))
        if early_close is not None:
            self._close_request(ident, request, "serverRequest/resolved", early_close, "native_request_resolved")

    def _publish_callback(self, request: _Request, *, respondable: bool) -> None:
        callback = request.callback
        options_missing = callback.method == COMMAND and not any(option["respondable"] for option in callback.options)
        self._event(
            "callback", callback.method, request.record_ref, request.turn.binding, request.turn.native_id,
            request=request.identity, callback_kind=callback.kind,
            blocking=callback.blocking, params=callback.params, options=list(callback.options),
            file_changes=callback.changes, scope_native_record_ref=request.scope_ref,
            scope_sha256=callback.scope_sha256,
            respondable=respondable and not options_missing,
            limitation="native_command_decisions_unavailable" if options_missing else None,
        )

    def _mark_callback_changed(self, request: _Request) -> None:
        if not request.changed:
            request.changed = True
            self._publish_callback(request, respondable=False)

    def _advance_file_scopes(self) -> None:
        read = next(iter(self._file_reads.values()), None)
        if read is None:
            return
        turn = read.turn
        pending = []
        for received in read.requests:
            packet = received.packet
            frame = packet.message
            ident = frame["id"]
            if turn.stopped or ident in self._resolved or ident in self._rejected:
                continue
            params = frame["params"]
            if (turn.native_id, params["itemId"]) in self._files:
                self._callback(packet, FILE, params, turn, lookup_scope=False, record_ref=received.record_ref)
            else:
                pending.append(received)
        read.requests = pending
        if pending:
            try:
                complete = self._advance_item_pages(read)
                if complete is None:
                    return
                self._restore_file_scopes(turn.native_id, complete[0])
            except CodexError:
                pass  # The request will receive the ordinary unbound diagnostic.
            for received in pending:
                packet = received.packet
                self._callback(packet, FILE, packet.message["params"], turn, lookup_scope=False,
                               record_ref=received.record_ref)
        del self._file_reads[turn.native_id]

    def _reject_callback(self, error, packet: Packet, identity, binding, ident, *, record_ref=None, already=None) -> None:
        method, rpc = identity["method"], identity["rpc_id"]
        params = _object(packet.message.get("params"))
        if record_ref is None:
            malformed = (
                not optional_strings(params, _REJECTED_REQUEST_FIELDS)
                or (isinstance(error.__cause__, ValueError) and (method != FILE or not text_id(params.get("itemId"))))
            )
            record_ref = self._capture_received(packet, method, binding, ident, rejected=True, malformed=malformed)
        if already is not None:
            self._mark_callback_changed(already)
        error.native_record_ref = record_ref
        if rpc is not None and rpc in self._rejected:
            return
        mode = None if method.startswith(SENSITIVE_PREFIXES) else params.get("mode")
        event = self._diagnostic(error, method, binding, ident, request=identity, mode=mode if text_id(mode) else None)
        if (rpc is not None and (self._can_reject() or self._resuming)
                and rpc not in self._resolved and rpc not in self._requests):
            self._rejected.add(rpc)
            response = {"id": rpc, "error": {
                "code": -32601 if error.code == "unsupported_native_callback" else -32602,
                "message": str(error),
            }}
            self._error_queue.append((event, response))

    def _reject_unbound_callbacks(self) -> None:
        for ident, frames in self._early.items():
            retained = []
            for received in frames:
                packet = received.packet
                frame = packet.message
                if "id" in frame:
                    self._callback(packet, frame["method"], _object(frame.get("params")), None,
                                   record_ref=received.record_ref)
                else:
                    retained.append(received)
            self._early[ident] = retained

    def _flush_errors(self) -> None:
        if self._flushing_errors:
            return
        if self._resuming and not self.writable:
            return
        self._flushing_errors = True
        try:
            while self._error_queue:
                event, response = self._error_queue.popleft()
                ident = response["id"]
                if not self._can_reject() or self._callback_ended(event, ident):
                    continue
                binding = self._prepare_callback_error(deepcopy(event))
                if binding is None:
                    continue
                self._verify_binding(binding, action=True)
                if (binding.operation_id, binding.turn_id) != (event["operation_id"], event["turn_id"]):
                    raise CodexError("binding_mismatch", "The automatic Codex error action targets another turn")

                def check():
                    if not self._can_reject():
                        raise CodexError("native_writer_unavailable", "Codex is available only for observation")
                    if self._callback_ended(event, ident) or ident in self._requests:
                        raise CodexError("binding_mismatch", "The Codex callback is no longer open for an error reply")

                try:
                    self._write(response, event["method"], binding, event["native_turn_id"], check=check, action=True)
                except CodexError as error:
                    if error.code != "native_receipt_unavailable":
                        self._diagnostic(error, event["method"], binding, event["native_turn_id"],
                                         request=event["request"])
        finally:
            self._flushing_errors = False

    def _callback_ended(self, event: dict, ident: int | str) -> bool:
        turn = self._turns.get(event["native_turn_id"])
        return ident in self._resolved or (turn is not None and turn.stopped)

    def _can_reject(self) -> bool:
        # A newly spawned connection can receive account callbacks during
        # startup, before a thread exists. It cannot be an observer of a writer.
        return self.writable or (self.thread_id is None and not (self._eof or self._damaged))

    def _resolve_request(self, packet: Packet, params) -> None:
        ident = params.get("requestId")
        if not rpc_id(ident):
            return
        request = self._requests.get(ident)
        if request is None:
            ref = self._capture_received(packet, "serverRequest/resolved")
            self._resolved.add(ident)
            if self._recovering or self._prompt is not None:
                self._early_resolutions.setdefault(ident, ref)
            return
        ref = self._capture_received(packet, "serverRequest/resolved", request.turn.binding, request.turn.native_id)
        self._close_request(ident, request, "serverRequest/resolved", ref, "native_request_resolved")

    def _close_request(self, ident, request, method, ref, reason) -> None:
        self._event("callback_resolved", method, ref, request.turn.binding, request.turn.native_id,
                    request=request.identity, reason=reason)
        self._requests.pop(ident)
        self._resolved.add(ident)

    def respond(self, binding: CodexBinding, request: dict, *, option_id: str | None = None,
                action: str = "accept", content=None, scope_sha256: str | None = None) -> None:
        self._verify_binding(binding, operation=True, action=True)
        self._drain()
        ident = request.get("rpc_id")
        current = self._requests.get(ident) if rpc_id(ident) else None
        if current is None or request != current.identity:
            raise CodexError("binding_mismatch", "The Codex request does not match an open request on this connection")
        turn = self._get_turn(binding, current.turn.native_id)
        callback = current.callback

        def check():
            self._require_writer()
            if self._requests.get(ident) is not current or current.attempted or turn.stopped:
                raise CodexError("binding_mismatch", "The original Codex callback has ended or already received a reply")
            if current.changed:
                raise CodexError("permission_changed", "Codex changed this callback after it was recorded")
            if callback.method == FILE:
                live, _ = self._files.get((turn.native_id, callback.params["itemId"]), (None, None))
                if live != callback.changes:
                    raise CodexError("permission_changed", "Codex changed the file scope after the callback")
            if (callback.kind == "permission" or scope_sha256 is not None) and scope_sha256 != callback.scope_sha256:
                raise CodexError("permission_changed", "The Codex reply does not match the reviewed native scope")

        check()
        result = build_reply(callback, option_id=option_id, action=action, content=content)
        try:
            self._write({"id": ident, "result": result}, callback.method, binding, turn.native_id,
                        check=check, action=True, safe={"id": ident, "result": reply_evidence(callback, result)})
        except CodexError as error:
            current.attempted = error.write_status != "not_written"
            raise
        current.attempted = True
