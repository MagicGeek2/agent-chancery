"""Drive one leased Mode B task through the existing native transports."""

from collections import deque
from concurrent.futures import Future
from contextlib import contextmanager, suppress
from copy import deepcopy
from dataclasses import dataclass, replace
from hashlib import sha256
from io import StringIO
import logging
from os.path import basename
from queue import Empty, Full, Queue
import sqlite3
import sys
from threading import Event, Lock, Thread, current_thread
import time
from uuid import UUID, uuid4

from chancery.common import ToolError, fingerprint, is_utf8, rpc_id
from chancery.providers import NATIVE_QUOTA_PROVIDERS
from chancery.native import NativeError, automatic_permission, encode, grok
from chancery.native.process import ProcessExit, native_writer_state, snapshot_writer_processes
from chancery.native.transport import observe_transport_start
from chancery.native.agy import automatic_callback_policy, endpoint_warning, is_unsupported_model_error, usage_limit_warning
from chancery.native.codex.connection import CodexError
from chancery.native.codex.history import text_id
from chancery.native.codex.rollout import read_turn_contexts
from chancery.native.codex.settings import observed_service_tier
from chancery.native.modeb import ACPConnection, CODEX_RECEIVE_BYTES, RECEIVE_BYTES, RECEIVE_ITEMS
from chancery.permissions.modeb import CallbackCapture, ToolUpdate, callback_frame
from chancery.permissions.source import native_callback_envelope, source_text
from chancery.state import StateError, write_busy
from chancery.state.modeb_projection import (
    CODEX_CALLBACK_DIAGNOSTICS, TurnProjection, identity, native_binding, ref_for, select_operation, tool_error, turn_record,
)
from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import (
    AuditCall, ModeBError, NativeBinding, TerminalEvidence, UsageUnit, WriteEvidence, read_turn_config, resolve_ref,
    steer_actions, steer_conflict, steer_state,
)
from chancery.state.modeb_usage import codex_counts, native_counts, pending_usage, queue_dsh_usage
from chancery.state.transcript import acp_public, codex_public
from chancery.text import contains_credentials
from chancery.usage.native import agy_prompt_usage
from chancery.usage.normalization import native_dimensions
from chancery.usage.modeb import grok_prompt_usage
from chancery.usage.pricing import _GPT6_STANDARD_PROMPT

from . import codex_hygiene, delegation_state as ds
from .codex import RECEIVE_DRAIN_TIMEOUT, CodexBinding, CodexDriver, ReceiveStopped, _inbound_evidence
from .codex_projection import CODEX_OBSERVATION_STAGE, ItemEvidence, record_codex_writer_exit

CODEX_ANSWER_POLL_REASONS = ("", "native_rpc_timeout", "native_rpc_error", "native_write_intent_unavailable")
_CONTROL_RECEIPT_TIMEOUT = 2.0


def _steer_rejected(error, native_turn):
    if not isinstance(error, dict) or error.get("code") != -32600:
        return False
    message = error.get("message")
    if message == "no active turn to steer":
        return True
    prefix = f"expected active turn id {native_turn} but found "
    if isinstance(message, str) and message.startswith(prefix):
        actual = message[len(prefix):]
        if text_id(actual) and actual != native_turn and actual == actual.strip() and len(actual.split()) == 1:
            return True
    info = error.get("codexErrorInfo")
    details = info.get("activeTurnNotSteerable") if isinstance(info, dict) else None
    return isinstance(details, dict) and text_id(details.get("turnKind"))


_STORAGE = (OSError, sqlite3.Error, StateError)
_STOP = {"end_turn": "completed", "cancelled": "cancelled", "canceled": "cancelled",
         "max_tokens": "stopped", "max_turn_requests": "stopped", "refusal": "failed"}
_ACP_METHODS = {"session/request_permission", "elicitation/create"}
_ATTACH_METHODS = {"thread/start", "thread/resume", "session/new", "session/load", "session/resume"}
_CONFIGURE_METHODS = {"thread/settings/update", "session/set_config_option", "session/set_mode"}
_WIRE_DIAGNOSTIC_GROUPS = 16
_WIRE_DIAGNOSTIC_INTERVAL = .25
_STOP_WRITER = "stop_original_writer"
_SLOW_NATIVE_NS = 1_000_000_000
_CODEX_PAUSE_METADATA = frozenset((
    "thread/tokenUsage/updated", "account/rateLimits/updated", "account/updated", "account/gatewayOAuth/changed",
    "skills/changed", "app/list/updated", "configWarning", "deprecationNotice", "hook/started", "hook/completed",
    "thread/name/updated",
))


def codex_cancel_action(db, ref):
    return db.execute("""
        SELECT a.action_id,a.phase,a.receipt FROM action a JOIN operation o ON o.id=a.op
        WHERE o.operation_id=? AND a.kind='cancel' ORDER BY a.id DESC LIMIT 1
    """, (ref.operation_id,)).fetchone()


def _close_error(value):
    if not isinstance(value, dict):
        return None
    from chancery.text import contains_credentials

    error = {}
    if type(code := value.get("code")) is int:
        error["code"] = code
    if isinstance(message := value.get("message"), str) and len(message) <= 256 and not contains_credentials(message):
        error["message"] = message
    if isinstance(data := value.get("data"), dict) and data.get("session_still_usable") is True:
        error["data"] = {"session_still_usable": True}
    return error


@dataclass
class _Send:
    ref: object
    kind: str
    scope: str
    audit: object = None
    review: object = None
    armed: object = None
    length: int = 0
    native: NativeBinding | None = None
    fingerprint: str | None = None
    steer_target: tuple[str, str] | None = None
    wire_sha: str | None = None
    message_plan: dict | None = None
    callback_error: str | None = None
    pending_receipt: bool = False
    steer_reply: tuple | None = None
    steer_ack_ref: tuple | None = None


class _CodexModeB(CodexDriver):
    def __init__(self, owner, **options):
        self.owner = owner
        self._pending_frames, self._pending_bytes = 0, 0
        self._late_answer_wakeups = set()
        super().__init__(
            workspace=owner.workspace, connection_id=owner.connection, owner_epoch=owner.epoch,
            prepare_delta_commit=owner.prepare_delta_commit,
            record=owner.codex_record, emit=owner.codex_event, owner_guard=owner.codex_guard,
            prepare_prompt=lambda *_: None, prepare_callback_error=self._prepare_error,
            reply_attempted=owner.codex_reply_attempted, authorize_write=owner.codex_authorize,
            observe_write=owner.codex_write_receipt,
            steer_states=owner.codex_steer_states,
            receive_limits=(RECEIVE_ITEMS, CODEX_RECEIVE_BYTES), managed_turns=True, **options,
        )

    def _pump_until(self, deadline):
        # Return control to the task executor promptly when a receive fault
        # makes the outstanding RPC unusable. Allow an already-written idle
        # archive RPC a brief grace window to read its reply on clean shutdown.
        if self._damaged:
            return False
        if self.owner.stopping.is_set():
            if not self._finishing_archive:
                return False
            deadline = min(deadline, time.monotonic() + 0.5)
        return super()._pump_until(deadline)

    def _call(self, method, params, binding, native_turn_id=None, **kwargs):
        if self._damaged:
            reason = self.owner._local_fault or "native_writer_unavailable"
            raise CodexError(reason, "The original Codex receive stream is damaged")
        rpc = self._request_seq + 1
        try:
            return super()._call(method, params, binding, native_turn_id, **kwargs)
        except CodexError as exc:
            if (method == "turn/steer" and exc.code == "native_rpc_timeout" and exc.write_status == "written"
                    and self._sent_rpcs.get(rpc) == (method, binding, native_turn_id)):
                self._late_steer_rpcs.add(rpc)
            raise

    def _prepare_error(self, event):
        owner = self.owner
        projection = owner._turns.get(event.get("operation_id"))
        request = event.get("request") or {}
        digest = (event.get("native_record_ref") or {}).get("sha256")
        if (projection is None or projection.ref != owner.current or not self.writable or not digest
                or event.get("code") not in ("unsupported_native_callback", "native_callback_unbound")
                or not rpc_id(request.get("rpc_id"))):
            return None
        ref, native = projection.ref, projection.native
        if (native.native_turn_id is None
                or (event.get("turn_id"), event.get("native_turn_id"), event.get("connection_id"), event.get("owner_epoch"))
                != (ref.turn_id, native.native_turn_id, native.connection_id, native.owner_epoch)
                or (request.get("thread_id"), request.get("native_turn_id"), request.get("connection_id"),
                    request.get("owner_epoch"))
                != (native.session_id, native.native_turn_id, native.connection_id, native.owner_epoch)):
            return None
        action = uuid4().hex
        audit = AuditCall(action, native.connection_id, "native_callback_error", ref=ref, rpc=request["rpc_id"],
                          input_sha=digest)
        scope = fingerprint([native.connection_id, request["rpc_id"]])
        owner._sends[action] = _Send(ref, "callback_error", scope, audit=audit, callback_error=event["code"])
        return CodexBinding(ref.task_id, ref.operation_id, ref.turn_id, action, 1)

    def _write(self, frame, method, binding, native_turn_id=None, *, check=None, action=False, safe=None):
        send = self.owner._sends.get(binding.action_id) if action and binding is not None else None
        rejected = send is not None and send.callback_error is not None
        if rejected:
            unsupported = send.callback_error == "unsupported_native_callback"
            frame = {"id": frame["id"], "error": {"code": -32601 if unsupported else -32602,
                     "message": "Unsupported Codex callback" if unsupported else "Invalid Codex callback"}}
        try:
            return super()._write(frame, method, binding, native_turn_id, check=check, action=action, safe=safe)
        finally:
            if rejected:
                self.owner._sends.pop(binding.action_id, None)

    def seal_receive_queue(self):
        self.stop_receiving(time.monotonic() + RECEIVE_DRAIN_TIMEOUT)

    def _ordinary_delta(self, packet):
        # Resuming paused capacity must precede the first new item.
        if self.owner._paused_request is not None:
            return None
        return super()._ordinary_delta(packet)

    def _capture_verified_callback(self, packet, callback, turn, arrival_ref, scope_ref):
        if arrival_ref is not None and (
            (arrival_ref.get("seq"), arrival_ref.get("connection_id"), arrival_ref.get("owner_epoch"))
            != (packet.receive_seq, self.connection_id, self.owner_epoch)
            or arrival_ref.get("pending_frame_sha256") != fingerprint(_inbound_evidence(callback.method, packet.message))
        ):
            raise CodexError("audit_unavailable", "The deferred Codex callback does not match its original arrival")
        ref = super()._capture_verified_callback(packet, callback, turn, arrival_ref, scope_ref)
        return {**ref, "raw": packet.raw}

    def _observe_items(self, binding, native_id, items):
        projection = self.owner._turns.get(binding.operation_id)
        if (projection and projection.ref.turn_id == binding.turn_id
                and projection.native.native_turn_id == native_id and projection.native.session_id == self.thread_id
                and isinstance(items, list) and items):
            ItemEvidence(projection).observe(items)

    def _consume_recovered_turn(self, binding, client_id, selection, history, **options):
        # Rejected scans can contain apparently valid earlier pages.
        if selection is not None and history.fault is None and selection.native_id in history.turns:
            native, _ = history.turns[selection.native_id]
            self._observe_items(binding, selection.native_id, native.get("items"))
        return super()._consume_recovered_turn(binding, client_id, selection, history, **options)

    def _advance_item_pages(self, read):
        result = super()._advance_item_pages(read)
        if result is not None:
            self._observe_items(read.turn.binding, read.turn.native_id, [entry.item for entry in result[0].values()])
        return result

    def _turn_notification(self, method, params, turn, ref):
        if method in ("turn/started", "turn/completed"):
            self._observe_items(turn.binding, turn.native_id, params["turn"].get("items"))
        elif method in ("item/started", "item/completed"):
            self._observe_items(turn.binding, turn.native_id, [params["item"]])
        elif method in ItemEvidence.METHODS and ref:
            projection = self.owner._turns.get(turn.binding.operation_id)
            if (projection and projection.ref.turn_id == turn.binding.turn_id
                    and projection.native.native_turn_id == turn.native_id):
                ItemEvidence(projection).update(ref["seq"], method, params.get("itemId"))

        item = params.get("item")
        if (method in ("item/started", "item/completed") and isinstance(item, dict)
                and item.get("type") == "userMessage"):
            self.owner.codex_steer_item(turn.binding, item.get("clientId"), item.get("id"), ref)
        self.owner.codex_progress(method, params, turn.binding.operation_id, ref)
        result = super()._turn_notification(method, params, turn, ref)
        if (method == "item/completed" and isinstance(item, dict) and item.get("type") == "agentMessage"
                and item.get("phase") == "final_answer" and isinstance(item.get("text"), str)
                and turn.terminal is not None and turn.terminal[0]["status"] == "completed"
                and not turn.answer_published and not self.has_answer_read(turn.native_id)
                and turn.native_id not in self._late_answer_wakeups):
            self._late_answer_wakeups.add(turn.native_id)
            self._queue_answer(turn)
        return result

    def _route(self, packet):
        # Before turn/start is acknowledged, the parent's early claims hold
        # receive packets outside the transport credit queue.
        if not self._early:
            self._pending_frames = self._pending_bytes = 0
        frame = packet.message
        if self.owner._paused_request is not None and not self._preserves_pause(frame):
            if (projection := self.owner._turns.get(self.owner.current.operation_id)) is not None:
                self.owner._resume_for_progress(projection)
        result = super()._route(packet)
        if self._early and not self._operations.get(self.owner.pending_operation):
            self._pending_frames += 1
            self._pending_bytes += packet.size
            if self._pending_frames > RECEIVE_ITEMS or self._pending_bytes > CODEX_RECEIVE_BYTES:
                self._damaged = True
                raise NativeError("Unbound Codex input exceeded the receive budget", origin="native_receive")
        return result

    def _preserves_pause(self, frame):
        if not isinstance(frame, dict) or "id" in frame:
            return False
        method = frame.get("method")
        if not isinstance(method, str):
            return False
        if method in _CODEX_PAUSE_METADATA:
            return True
        if method != "thread/status/changed" or self.thread_id is None:
            return False
        params = frame.get("params")
        if not isinstance(params, dict) or params.get("threadId") != self.thread_id:
            return False
        status = params.get("status")
        if not isinstance(status, dict) or status.get("type") != "active":
            return False
        flags = status.get("activeFlags")
        return isinstance(flags, list) and any(flag in flags for flag in ("waitingOnApproval", "waitingOnUserInput"))

class ModeBController:
    def __init__(self, service, ref, workspace, lease, claim, owner, *, original=None):
        self.service, self.state = service, service.state
        self.task_id, self.provider, self.workspace = ref.task_id, ref.provider, workspace
        self.lease, self.claim, self.epoch = lease, claim, owner.epoch
        self.original = original
        self.connection = uuid4().hex
        self.current = ref
        self.pending_operation = None
        self.native = None
        self._native_observation_lock = Lock()
        self._native_work = {}
        self._sampled_native = {}
        self.stopping = Event()
        self.retire_when_idle = Event()
        self._idle_version = None
        self._quota_checked = None
        self._visibility_checked = None
        self._idle_archive_done = Event()
        self._idle_archive_done.set()
        self.jobs = Queue(maxsize=RECEIVE_ITEMS)
        self._job_gate = Lock()
        self._thread = Thread(target=self._run, name="chancery-mode-b-task", daemon=True)
        self._turns, self._sends = {}, {}
        self._setup_sends = {}
        self._callbacks = {}
        self._callback_bytes = 0
        self._paused_request = None
        self._next_begin = None
        self._start_config = {}
        self._receive_seq = 0
        self._acp_rpc = None
        self._acp_sent = False
        self._discard_grok_session = None
        self._acp_answer = StringIO()
        self._late_close = None
        self._auto_retry = {}
        self._sent_callbacks = {}
        self._prior_tools = set()
        self._cold_close = False
        self._acp_replay_ids = set()
        self._startup_gate = Lock()
        self._startup_control = None
        self._acp_answer_size = 0
        self._answer_start_seq = None
        self._answer_message = None
        self._answer_ambiguous = False
        self._answer_boundary = False
        self._acp_gap = False
        self._pre_updates = deque()
        self._pre_bytes = 0
        self._pre_evidence_lost_tools: set[str] = set()
        self._pre_evidence_lost_unidentified = False
        self._codex_commentary = {}
        self._codex_unmetered = set()
        self._codex_usage_head = None
        self._codex_usage_stats = None
        self._codex_usage_invalid = None
        self._codex_pending_answer = None
        self._local_fault = None
        self._codex_poll_disabled = False
        self._codex_observation = {}
        self._diagnostic_flush_at = None
        self._writer_launch_identity = None
        self._terminal = set()
        self._settings = {}
        self._retry_reviews_at = None
        self._effective_configuration = None
        self.nested_delegation = "allow"
        self.delegation = {}

    def start(self):
        self._thread.start()

    def post(self, function):
        future = Future()
        with self._job_gate:
            if self.stopping.is_set():
                raise ToolError("owner_unavailable", "The original task controller is stopping", task_id=self.task_id)
            try:
                self.jobs.put_nowait((function, future))
            except Full as exc:
                raise ToolError("busy", "The original task controller is backpressured", task_id=self.task_id) from exc
        if isinstance(self.native, _CodexModeB):
            self.native.wake_receiver()
        return future

    def begin_after_admission(self, function):
        self._next_begin = function

    def stop(self):
        with self._job_gate:
            self.stopping.set()
        if isinstance(self.native, ACPConnection):
            self.native.stop()
        elif isinstance(self.native, _CodexModeB):
            if current_thread() is not self._thread:
                self._idle_archive_done.wait(0.5)
            self.native.seal_receive_queue()

    def join_after_stop(self, timeout):
        self._thread.join(timeout)
        if self._thread.is_alive() and isinstance(self.native, _CodexModeB):
            self.native.report_unretained_receives()

    def live(self, ref):
        projection = self._turns.get(ref.operation_id)
        if projection is not None and projection.ref == ref:
            view = projection.live() or {"epoch": self.epoch, "through_seq": 0, "progress": {}}
            if (ref == self.current and self.provider != "codex" and self._acp_answer_size
                    and not self._acp_gap and not self.stopping.is_set() and not self._acp_answer.closed):
                partial = self._acp_answer.getvalue()
                if self.current == ref:
                    view = {**view, "partial_answer": partial, "answer_characters": len(partial)}
            if evidence := projection.progress.get("native_start_evidence"):
                view = {**view, "native_start_evidence": evidence}
            native = self.native
            if ref == self.current and isinstance(native, ACPConnection) and (native.items or native.unframed):
                times = native.receive_times.copy()
                view = {**view, "native_received_seq": native.seq, "native_unframed": bool(native.unframed),
                        "pending_record_count": len(times), "oldest_pending_received_at": times[0] if times else None}
            if ref == self.current and isinstance(native, _CodexModeB):
                frontier = native._server.receive_frontier()
                if frontier is None or any(frontier):
                    view = {**view, "native_projection_pending": True,
                            "pending_record_count": frontier[0] if frontier is not None else None}
            if sampled := self._native_samples(ref):
                view = {**view, "sampled_native": sampled}
            return view
        return None

    @contextmanager
    def _observe_native(self, stage):
        ref, thread = self.current, current_thread()
        if ref.turn_id is None or self.service.native_observer is None:
            yield
            return
        work = ref, thread, time.monotonic_ns()
        with self._native_observation_lock:
            self._native_work[stage] = work
        if wake := self.service.native_observer:
            wake()
        try:
            yield
        finally:
            with self._native_observation_lock:
                if self._native_work.get(stage) == work:
                    del self._native_work[stage]

    def sample_native(self, now):
        deadlines = []
        with self._native_observation_lock:
            for stage, (ref, thread, started) in self._native_work.items():
                if ref != self.current or stage in self._sampled_native:
                    continue
                if now - started < _SLOW_NATIVE_NS:
                    deadlines.append(started + _SLOW_NATIVE_NS)
                    continue
                frame = sys._current_frames().get(thread.ident)
                stack = []
                while frame is not None and len(stack) < 8:
                    stack.append({"file": basename(frame.f_code.co_filename), "line": frame.f_lineno,
                                  "function": frame.f_code.co_name})
                    frame = frame.f_back
                if stack:
                    self._sampled_native[stage] = {"elapsed_ms": (now - started) // 1_000_000,
                                                   "thread": thread.name, "stack": stack}
        return min(deadlines, default=None)

    def _native_samples(self, ref):
        with self._native_observation_lock:
            return self._sampled_native.copy() if ref == self.current else {}

    def _ready_to_retire(self):
        return isinstance(self.native, ACPConnection) or self.retire_when_idle.is_set()

    def _run(self):
        try:
            while not self.stopping.is_set():
                try:
                    function, future = self.jobs.get(timeout=.05 if self.native is None or self._codex_poll_disabled else 0)
                except Empty:
                    # A takeover hook runs in a separate process. Retire the
                    # idle writer after terminal evidence, never interrupt it.
                    if self.provider == "codex" and self.current.operation_id in self._terminal:
                        ready_idle = (not self.stopping.is_set()
                                      and self._codex_pending_answer != self.current.operation_id
                                      and self.original and self.native and not self._codex_poll_disabled
                                      and not self.native.retirement_pending(self.original.native_turn_id))
                        archive_status = None
                        if ready_idle and self._visibility_checked != self.current.operation_id:
                            self._visibility_checked = self.current.operation_id
                            self._idle_archive_done.clear()
                            try:
                                archive_status = codex_hygiene.archive(
                                    self.state, self.task_id, "idle",
                                    driver=self.native, abort=self.stopping.is_set,
                                )
                            finally:
                                self._idle_archive_done.set()
                            if archive_status in ("archived", "outcome_unknown"):
                                self.retire_when_idle.set()
                        if (ready_idle and archive_status != "outcome_unknown"
                                and not self.stopping.is_set() and self.jobs.empty()
                                and not self.native._eof and not self.native._damaged
                                and self._quota_checked != self.current.operation_id):
                            self._quota_checked = self.current.operation_id
                            if quota_service := self.service.settings.get("quota_service"):
                                binding = CodexBinding(self.task_id, self.current.operation_id, self.current.turn_id)
                                quota_service.observe_after_turn(
                                    "codex",
                                    live_probe=lambda route, _key, deadline: self.native.read_rate_limits(
                                        binding, expected_home=route.home, deadline=deadline
                                    ),
                                )
                        version = self.service._change_version()
                        if version != self._idle_version:
                            self._idle_version = version
                            with self.state.read() as db:
                                row = select_operation(db, self.task_id)
                                if ds.saved_plan(row).get("state") == "taken_over":
                                    self.retire_when_idle.set()
                    elif (self.provider in NATIVE_QUOTA_PROVIDERS
                          and not self.stopping.is_set()
                          and self.current.operation_id in self._terminal
                          and self._quota_checked != self.current.operation_id):
                        self._quota_checked = self.current.operation_id
                        if quota_service := self.service.settings.get("quota_service"):
                            quota_service.schedule_post_turn(self.provider)
                    if self._late_close is not None and time.monotonic() >= self._late_close[0]:
                        self.stop()
                        continue
                    if (self._late_close is None
                            and self._ready_to_retire()
                            and self.current.operation_id in self._terminal
                            and self.current.operation_id != self._codex_pending_answer):
                        with self._job_gate:
                            if self.jobs.empty():
                                self.stopping.set()
                        continue
                    if self.native is not None:
                        self._poll()
                    continue
                if future.set_running_or_notify_cancel():
                    try:
                        future.set_result(function())
                    except Exception as exc:
                        future.set_exception(tool_error(exc) if isinstance(exc, ModeBError) else exc)
                        if isinstance(exc, _STORAGE) and not isinstance(exc, ModeBError):
                            raise
                if self._next_begin is not None:
                    begin, self._next_begin = self._next_begin, None
                    begin()
                elif self.original is not None and self.native is None:
                    with self._job_gate:
                        if self.jobs.empty():
                            self.stopping.set()
        except ReceiveStopped:
            if not self.stopping.is_set():
                self._fault("native_receive_stopped")
        except (*_STORAGE, NativeError, ToolError, ValueError) as exc:
            self._fault(getattr(exc, "code", None) or getattr(exc, "origin", None) or "native_observation_failed")
        finally:
            try:
                self.stop()
                with suppress(*_STORAGE, NativeError, ReceiveStopped):
                    if isinstance(self.native, ACPConnection) and self._local_fault is None:
                        self.native.drain()
                    elif isinstance(self.native, _CodexModeB):
                        self.native.retain_queued_receives()
                with suppress(*_STORAGE, NativeError, ReceiveStopped):
                    if self.native is not None:
                        shutdown = self.native.shutdown()
                        if isinstance(self.native, ACPConnection) and self._acp_sent:
                            self._finish_acp_shutdown(shutdown)
                        elif self._discard_grok_session:
                            # Delete only after shutdown, while still holding the original lease.
                            deleted = False
                            with suppress(ToolError):
                                deleted = bool(self._delete_grok_session(self._discard_grok_session, startup=True))
                            if deleted:
                                with suppress(*_STORAGE):
                                    self._record_startup_native_session(self._discard_grok_session, "confirmed")
                        if self.current.operation_id in self._turns:
                            self._record_retirement(shutdown)
                with suppress(*_STORAGE, ValueError):
                    self._flush_codex_observation(force=True)
                if (pending := self._codex_pending_answer) is not None:
                    with suppress(*_STORAGE, ValueError):
                        self._finish_codex_answer(self._turns[pending],
                                                  reason=self._local_fault or "native_observation_stopped")
            finally:
                try:
                    self.lease.close()
                finally:
                    try:
                        self.claim.close()
                    finally:
                        try:
                            self.service.released(self)
                        finally:
                            try:
                                self._acp_answer.close()
                            finally:
                                while not self.jobs.empty():
                                    _, future = self.jobs.get_nowait()
                                    if not future.done():
                                        future.set_exception(ToolError("owner_unavailable", "Original controller stopped"))

    @staticmethod
    def stderr_counters(transport):
        stderr = transport.stderr_snapshot(include_tail=False)
        return {key: stderr[key] for key in ("eof", "max_bytes", "bytes_received", "bytes_dropped", "tail_start_byte")}

    def _record_retirement(self, shutdown):
        """Publish bounded cleanup facts while the original writer is still fenced."""
        from chancery.state.modeb_schema import dump_json, load_json

        ref = self.current
        projection = self._turns[ref.operation_id]
        transport = self.native.transport if isinstance(self.native, ACPConnection) else self.native._server.transport
        group_gone = transport.original_writer_exited()
        released = group_gone and shutdown.get("resources_released") is True
        cleanup = {key: shutdown.get(key) for key in (
            "transport_open", "process_exited", "process_exit_code", "stdout_eof",
            "stdout_reader_alive", "stderr_reader_alive", "controller_terminated",
        )}
        cleanup.update(process_group_exited=group_gone, resources_released=released)
        proof = {"owner_epoch": self.epoch, "state": "closed" if released else "unconfirmed",
                 "observed_us": time.time_ns() // 1000, "cleanup": cleanup,
                 "evidence": {"binding": identity(ref), "source_ref": f"attachment:{projection.native.connection_id}"}}
        if self.provider in ("codex", "agy"):
            proof["stderr"] = self.stderr_counters(transport)
        with self.state.write(task=ref, epoch=self.epoch) as tx:
            self.lease.verify()
            row = tx._resolve(ref, turn=True)
            tx._validate_binding(row, projection.native)
            facts = load_json(tx._db.execute("SELECT facts FROM operation WHERE id=?", (row["op_pk"],)).fetchone()[0])
            if "retirement" not in facts:
                facts["retirement"] = proof
                tx._db.execute("UPDATE operation SET facts=? WHERE id=?", (dump_json(facts), row["op_pk"]))
                tx._touch_ref(row)

    def _finish_acp_shutdown(self, shutdown):
        projection = self._turns[self.current.operation_id]
        with self.state.read() as db:
            original = native_binding(turn_record(db, projection.ref))
        exited = (
            original.writer_process_identity is not None
            and original.writer_process_identity == projection.native.writer_process_identity
            and self._local_fault in (None, "native_connection_lost")
            and shutdown.get("controller_terminated") is False
            and self.native.transport.original_writer_exited()
            and native_writer_state(original.writer_process_identity) is ProcessExit.EXITED
        )
        if (original.writer_process_identity is None
                and replace(projection.native, writer_process_identity=None) == original):
            projection.native = original
        evidence = TerminalEvidence("interrupted", projection.native, {
            "source": "process", "event": "original_native_process_exit", "native_state": "interrupted",
            "reason": "original_native_process_exited", "source_ref": {"connection_id": self.connection},
        }) if exited else None

        def notify_observation_end(tx, _summary):
            self.state.notification_store.publish_event(
                tx, projection.ref, "observation_ended", f"local:{self.epoch}", {
                    "state": "unknown", "write_status": "written",
                    "source_ref": {"reason": self._local_fault or "observation_unavailable"},
                },
            )

        # An EOF on just one pipe is not a terminal. Preserve the observed
        # fragment even if there is no proof that the writer group exited.
        projection.barrier(phase="interrupted", reason=self._local_fault, terminal=evidence,
                           outcome="unknown" if exited else None,
                           answer=None if self._acp_gap else self._acp_answer.getvalue() or None, final=False,
                           answer_reason="partial_native_reply", answer_start_seq=self._answer_start_seq,
                           command=None if exited else notify_observation_end)

    def _poll(self):
        if isinstance(self.native, _CodexModeB):
            if not self._codex_poll_disabled:
                try:
                    self.native.poll(.05, interrupt=lambda: self.stopping.is_set() or not self.jobs.empty())
                except NativeError as exc:
                    self._disable_codex_poll(exc)
                if self.native._eof:
                    self._codex_poll_disabled = True
                    if self.current.operation_id not in self._terminal:
                        self._fault("native_connection_lost")
                if self._codex_poll_disabled or not self.native.writable:
                    self.retire_when_idle.set()
            # A closed stdout can leave a live writer. Keep its local
            # cancellation witness until the original group actually exits.
            if self.native._eof and self.native._server.transport.original_writer_exited():
                self.stop()
            if self._codex_poll_disabled and (pending := self._codex_pending_answer) is not None:
                self._finish_codex_answer(self._turns[pending], reason=self._local_fault or "native_connection_lost")
            self._flush_codex_observation()
        else:
            self.native.poll(.05)
            if self._retry_reviews_at is not None and time.monotonic() >= self._retry_reviews_at:
                self._retry_reviews_at = None
                for capture, review in tuple(self._callbacks.values()):
                    if (review is None and capture.evidence_complete and capture.ref == self.current
                            and capture.ref.operation_id not in self._terminal):
                        self._record_callback(self._turns[capture.ref.operation_id], capture, update=True)
        if (projection := self._turns.get(self.current.operation_id)) is not None:
            if self._paused_request is not None and isinstance(self.native, ACPConnection):
                with self.native.condition:
                    partial = self.native.unframed and not self.native.frames
                if partial:
                    self._resume_for_progress(projection)
            projection.publish_live()

    def _disable_codex_poll(self, error):
        self.native._damaged = True
        self._codex_poll_disabled = True
        self._fault(getattr(error, "code", None) or error.origin)

    def _fault(self, reason):
        if self._local_fault is not None and (reason != "native_frame_overflow" or reason == self._local_fault):
            return
        self._local_fault = reason
        # A disconnect invalidates the live pause even if publication is busy.
        # The durable discount also requires this owner's live claim.
        paused, self._paused_request = self._paused_request, None
        projection = self._turns.get(self.current.operation_id)
        if projection is not None and self.current.operation_id not in self._terminal:
            with suppress(*_STORAGE, ValueError):
                self._stage_codex_observation(projection)
                command = None
                if paused is not None:
                    command = lambda tx, _: tx.resume_capacity(projection.ref, lease=self.lease, reason=reason)
                partial = None
                if self.provider != "codex" and not self._acp_gap:
                    partial = self._acp_answer.getvalue() or None
                projection.barrier(phase="interrupted", reason=reason, outcome="unknown", command=command,
                                   answer=partial, answer_reason="partial_native_reply" if partial else None,
                                   answer_start_seq=self._answer_start_seq if partial else None)
        self.service.changed()

    @contextmanager
    def codex_guard(self, _binding):
        self.verify_owner()
        if (self.native.connection_id, self.native.owner_epoch) != (self.connection, self.epoch):
            raise ToolError("binding_mismatch", "The original Codex writer connection changed")
        yield

    def verify_owner(self):
        if self.stopping.is_set():
            raise ToolError("owner_unavailable", "The original native controller stopped")
        self._verify_lease()

    def _verify_lease(self):
        self.lease.verify()
        with self.state.read() as db:
            row = db.execute("SELECT owner_epoch,owner_id FROM task WHERE task_id=?", (self.task_id,)).fetchone()
            if row is None or (row["owner_epoch"], row["owner_id"]) != (self.epoch, self.lease.owner_id):
                raise ToolError("stale", "The original native owner changed")

    def _launch_guard(self):
        return self.service.native_access(self.current, self._settings)

    def _first_write_guard(self, method):
        from contextlib import nullcontext

        if method == "session/close" and self._cold_close:
            return self.service.native_access(self.current, self._settings, closing=True)
        if method in ("session/cancel", "session/close"):
            return nullcontext()
        return self._launch_guard()

    def _closing_native(self, send):
        return send.kind == "close" or self._cold_close and send.kind == "attach"

    def _verify_prompt_binding(self, tx, sel_data):
        from chancery.agents import provider_bindings
        from chancery.policy.overrides import admission_view
        from chancery.policy.store import load_policy_snapshot

        snap_doc = admission_view(load_policy_snapshot(self.state.root, tx._db), tx._db).document
        arm_snap = provider_bindings.probe_live_cc_switch(tx._db, force_refresh=True)
        live_bind = provider_bindings.resolve_provider_binding(
            tx._db, snap_doc, self.provider,
            route_id=sel_data.get("route_id"),
            cc_snapshot=arm_snap,
            env=self.service.settings.get("env"),
        )
        drift = provider_bindings.verify_binding_identity(
            sel_data.get("billing"), live_bind, stamped_ch=sel_data.get("api_channel"),
        )
        if drift:
            code, reason = drift
            raise ToolError(code, "Billing identity changed before prompt send.",
                            provider=self.provider, reason=reason)

    def _arm(self, send, raw, method=None, rpc=None):
        if send.kind == "prompt" and isinstance(self.native, ACPConnection):
            self.native.adapter.verify_configuration()
        if send.kind in ("prompt", "reply", "steer"):
            self.service.check_effective(self.provider, self._settings, self._effective_configuration,
                                         delegation=self.delegation if send.kind == "prompt" else None)
        wire_sha = sha256(raw).hexdigest()
        if send.armed is not None:
            if send.wire_sha != wire_sha:
                raise ToolError("conflict", "The armed send bytes changed before the first write")
            with self.state.write(task=send.ref, epoch=self.epoch) as tx:
                if not self._closing_native(send):
                    row = select_operation(tx._db, self.task_id)
                    ds.require_attached(row)
                    if send.kind == "prompt":
                        self._verify_prompt_binding(tx, load_json(row["selection"]))
                tx.recheck_armed(send.armed, lease=self.lease)
            return
        intent = {"payload_sha256": wire_sha}
        if method is not None:
            intent["command"] = method
        if rpc is not None:
            intent["native_rpc_id"] = rpc
        if send.steer_target is not None:
            intent["expected_native_turn"], intent["client_user_message_id"] = send.steer_target
        if send.kind == "prompt" and send.ref.provider != "codex":
            from chancery.permissions.source import no_duplicate_json
            from chancery.usage.source import token_text

            prompt = token_text(no_duplicate_json(raw.decode("utf-8"))["params"]["prompt"])
            intent["parameters"] = {"prompt_text_sha256": sha256(prompt.encode("utf-8")).hexdigest()}
        target = send.ref
        native = replace(send.native, prompt_rpc_id=rpc) if send.native is not None else None
        with self.service.admission_write(task=target, epoch=self.epoch, control=True) as tx:
            row = select_operation(tx._db, self.task_id)
            if not self._closing_native(send):
                ds.require_attached(row)
            if send.callback_error is not None and (
                row["operation_id"] != target.operation_id or row["turn_id"] != target.turn_id
                or row["terminal_kind"] is not None or not row["active"]
            ):
                raise ToolError("binding_mismatch", "The original Codex callback turn is no longer active")
            if send.kind == "close" and not ds.session_link(row).close_effect()["archive_native_session"]:
                raise ToolError("delegation_inactive", "Native close is forbidden for user sessions.")
            if native is not None or send.kind == "prompt":
                sel_data = load_json(row["selection"]) if row["selection"] else {}
            if send.kind == "prompt":
                self._verify_prompt_binding(tx, sel_data)
            if native is not None:
                config = self._start_config
                stamped_billing = sel_data.get("billing") if isinstance(sel_data.get("billing"), dict) else None
                stamped_ch = sel_data.get("api_channel") if isinstance(sel_data.get("api_channel"), dict) else None
                if (stamped_billing is not None and stamped_billing.get("mode")) or (
                    stamped_ch is not None and stamped_ch.get("tag")
                ):
                    native_section = dict(config.get("native") or {})
                    if stamped_billing is not None and stamped_billing.get("mode"):
                        native_section["billing"] = stamped_billing
                    if stamped_ch is not None and stamped_ch.get("tag"):
                        native_section["api_channel"] = stamped_ch
                    config = {**config, "native": native_section}
                if observation := self.native.service_tier_observation:
                    value, source, ref = observation
                    config = self._codex_tier_config(config, target, value, source, receive_seq=ref.get("seq"))
                target = tx.bind_turn(target, native, config, lease=self.lease)
            call = self.service.action_audit(tx, send.audit, target)
            if send.review is not None:
                action = tx.begin_reply(send.review, raw, lease=self.lease, invocation_id=call)
            else:
                action = tx.begin_action(target, send.kind, send.scope, send.fingerprint or intent["payload_sha256"],
                                         lease=self.lease, intent=intent, invocation_id=call)
            retry = action.attempt + 1 if send.kind == "reply" and action.phase == "not_sent" else None
            armed = tx.arm(action, lease=self.lease, attempt=retry)
            if not armed.may_send:
                raise ToolError("send_unconfirmed" if action.phase in ("attempting", "unknown") else "action_already_recorded",
                                "This action already has a durable attempt", action_id=action.action_id)
            if send.kind == "close":
                ds.record_close(tx, row)
        send.ref, send.armed, send.length, send.wire_sha = target, armed.action, len(raw), wire_sha
        if send.kind in ("reply", "cancel", "close", "steer"):
            self._paused_request = None
        if native is not None:
            self._track_turn(target, native)

    def _write_receipt(self, send, status, *, rpc=None, reason="native_transport"):
        if send is None or send.armed is None:
            return None
        phase = {"written": "sent", "not_written": "not_sent", "unknown": "unknown"}[status]
        evidence = WriteEvidence(phase, send.length if phase == "sent" else 0 if phase == "not_sent" else None,
                                 reason, native_id=rpc, zero_effect=phase == "not_sent")
        timeout = (_CONTROL_RECEIPT_TIMEOUT if self.provider == "codex" and send.kind in ("reply", "cancel", "steer")
                   else 5.0)
        with self.state.write(task=send.ref, epoch=self.epoch, timeout=timeout) as tx:
            if reason == "native_prompt_terminal_received":
                basis = turn_record(tx._db, send.ref)["terminal_basis"]
                evidence = replace(evidence, source_sha256=load_json(basis).get("sha256"))
            send.armed = tx.record_write(send.armed, evidence, lease=self.lease)
            if phase == "sent" and send.kind == "prompt" and self.provider == "dsh":
                queue_dsh_usage(tx, send.ref, self._turns[send.ref.operation_id].usage_stream, time.time_ns() // 1000)
            if phase == "sent" and send.kind == "cancel" and self.provider == "codex":
                send.armed = tx.confirm_codex_cancel(send.ref, lease=self.lease) or send.armed
            if phase == "sent" and send.steer_reply is not None:
                native = self._turns[send.ref.operation_id].native
                send.armed = tx.confirm_codex_steer_reply(send.ref, native, *send.steer_reply, lease=self.lease) or send.armed
            if send.callback_error is not None:
                tx.publish_call_audit(send.audit.invocation_id, {
                    "v": 1, "stage": "native_callback_error", "code": send.callback_error,
                    "action_id": send.armed.action_id, "operation_delivery": {"write_status": status},
                })
            if phase == "sent" and send.message_plan:
                ds.acknowledge_message(tx, send.ref, send.message_plan)
            if send.kind == "prompt" and phase == "not_sent":
                tx.release_capacity(send.ref, basis="not_sent")
                tx.record_outcome(send.ref, "failed", {"source": "transport", "reason": reason})
        return send.armed

    @staticmethod
    def _deferred_codex_receipt(send, error):
        if error.code == "audit_unavailable" and send.armed is None:
            return ToolError(error.code, str(error), reason="state_write_busy", **identity(send.ref))
        if error.code != "native_receipt_unavailable" or send.armed is None:
            return error
        send.pending_receipt = True
        return ToolError("delivery_unknown", "The original native action is waiting for its write receipt",
                         may_have_sent=error.write_status != "not_written", reason="action_receipt_pending",
                         action_id=send.armed.action_id, **identity(send.ref))

    def _send_acp(self, send, raw, *, method=None, rpc=None):
        try:
            self.native.send(raw, authorize=lambda: self._arm(send, raw, method, rpc))
        except NativeError as exc:
            self._write_receipt(send, exc.write_status if exc.write_status in ("not_written", "unknown") else "unknown")
            raise
        except (ModeBError, ToolError) as exc:
            # Qualification can fail again after a zero-byte pipe attempt.
            reason = ("native_prompt_terminal_received" if send.kind == "cancel"
                      and send.ref.operation_id in self._terminal else exc.code)
            self._write_receipt(send, "not_written", reason=reason)
            raise
        self._write_receipt(send, "written", rpc=rpc)

    def _acp_setup_send(self, method, rpc, raw):
        kind = self._setup_kind(method)
        if kind is None:
            self.native.send(raw)
        else:
            scope = f"{self.connection}:{method}:{rpc}"
            self._send_acp(_Send(self.current, kind, scope), raw, method=method, rpc=rpc)

    @staticmethod
    def _setup_kind(method):
        if method in _ATTACH_METHODS:
            return "attach"
        if method in _CONFIGURE_METHODS:
            return "configure"
        return None

    def _not_sent(self, ref, reason, audit, error):
        # Startup failed before a prompt send was armed. This proof is scoped
        # to the admitted operation and does not imply the session never opened.
        efforts = getattr(error, "available_efforts", None)
        effort_reason = getattr(error, "available_efforts_reason", None)
        if reason == "native_settings_mismatch" and self.provider == "codex":
            from chancery.agents.catalog import observation_stale

            lookup = self.service.settings.get("codex_catalog_lookup")
            route = self.service._route(self.provider)
            if lookup is not None and route is not None:
                with suppress(*_STORAGE, ValueError):
                    observation = lookup(route, workspace=self.workspace)
                    if observation is not None and not observation_stale(observation):
                        efforts = observation.efforts(self._settings.get("model"))
            effort_reason = "native_effort_menu_not_observed_for_model"
        menu = [item for item in (efforts or ())[:32] if isinstance(item, str) and 0 < len(item) <= 64
                and is_utf8(item) and item.isprintable() and not contains_credentials(item)]
        detail = ({"available_efforts": menu} if menu else {"available_efforts_reason": effort_reason}
                  if effort_reason == "native_effort_menu_not_observed_for_model" else {})
        if isinstance(error, CodexError) and (method := getattr(error, "method", None)) in (
            "initialize", "thread/start", "thread/resume", "thread/read", "thread/settings/update", "turn/start",
        ):
            diagnostic = {"code": reason, "method": method}
            if (status := getattr(error, "rpc_write_status", None)) in ("not_written", "written", "unknown"):
                diagnostic.update(write_status_scope="native_rpc", write_status=status)
            native = error.native_record_ref or {}
            if type(native.get("seq")) is int and isinstance(digest := native.get("sha256"), str) and len(digest) == 64:
                diagnostic["native_record_ref"] = {"source": "codex_app_server", "sequence": native["seq"],
                                                   "sha256": digest, "connection_id": self.connection,
                                                   "owner_epoch": self.epoch}
            detail["diagnostic"] = diagnostic
        with self.state.write(task=ref, epoch=self.epoch) as tx:
            call = self.service.action_audit(tx, audit, ref)
            if (tx.fail_unarmed_prompt(ref, reason, lease=self.lease, invocation_id=call, detail=detail)
                    and ref.turn_id and ref.provider != "codex"):
                self._restore_confirmed_settings(tx, ref)

    def _restore_confirmed_settings(self, tx, ref):
        # A preflight readback is not evidence of the settings used by a
        # prompt which never left the machine. Keep the last bound receipt.
        from chancery.state.modeb_schema import dump_json
        from chancery.state.modeb_store import read_turn_config

        row = select_operation(tx._db, ref.task_id, operation_id=ref.operation_id)
        config = read_turn_config(row["config"], row["selection"], ref.operation_id, row["connection_id"])
        prior = tx._db.execute("""
            SELECT b.config,o.selection,o.operation_id,b.connection_id FROM turn b
            JOIN operation o ON o.id=b.op JOIN action a ON a.op=o.id AND a.kind='prompt'
            JOIN task t ON t.id=o.task
            WHERE t.task_id=? AND b.native_scope=? AND b.turn_id<>? AND a.phase IN ('sent','confirmed')
            ORDER BY b.prompt_seq DESC LIMIT 1
        """, (ref.task_id, row["session_scope"], ref.turn_id)).fetchone()
        config.pop("effective", None)
        if prior and (baseline := read_turn_config(*prior).get("effective")):
            config["effective"] = baseline
        tx._db.execute("UPDATE turn SET config=? WHERE turn_id=?", (dump_json(config), ref.turn_id))

    def _config_evidence(self, operation, fields, source):
        observed_us = time.time_ns() // 1000
        return {name: {"value": value, "level": "server_reported", "source": source,
                       "observed_us": observed_us,
                       "native_ref": {"operation_id": operation, "connection_id": self.connection}}
                for name, value in fields.items() if value is not None}

    def _codex_tier_config(self, config, ref, value, source, *, section="thread_settings",
                           receive_seq=None, rollout_line=None):
        evidence = self._config_evidence(ref.operation_id, {"service_tier": value}, source)
        fact = evidence["service_tier"]
        if receive_seq is not None:
            fact["receive_seq"] = receive_seq
        if rollout_line is not None:
            fact["rollout_line"] = rollout_line
        return {**config, section: {**config[section], **evidence}}

    def _turn_config(self, projection):
        with self.state.read() as db:
            row = turn_record(db, projection.ref)
            return read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])

    def _rollout_tier_config(self, projection):
        config = self._turn_config(projection)
        native = projection.native
        contexts = read_turn_contexts(
            native.home, self.native._rollout_path, native.session_id, native.native_turn_id,
        )
        effective = config["effective"]
        changed = effective.pop("service_tier", None) is not None
        if contexts and contexts[0].service_tier is not None and all(
            context.service_tier == contexts[0].service_tier for context in contexts
        ):
            config = self._codex_tier_config(config, projection.ref, contexts[0].service_tier,
                                             "turn_context", section="effective", rollout_line=contexts[0].line)
            effective = config["effective"]
            changed = True
        if not any(context.model is not None or context.effort is not None for context in contexts):
            return config if changed else None

        prior_steps = [step for step in effective.get("steps", ()) if step["step_ref"].startswith("reroute:")]
        steps = []
        for context in contexts[:16]:
            step = f"rollout:{context.line}"
            fields = self._config_evidence(projection.ref.operation_id, {
                "model": context.model, "reasoning_effort": context.effort, "service_tier": context.service_tier,
            }, "turn_context")
            for fact in fields.values():
                fact.update(level="native_turn_config", rollout_line=context.line,
                            native_ref={**fact["native_ref"], "step_ref": step})
            if fields:
                steps.append({"step_ref": step, "fields": fields})
        effective["steps"] = [*steps, *prior_steps]
        for key, attribute in (("model", "model"), ("reasoning_effort", "effort")):
            values = {getattr(context, attribute) for context in contexts}
            if key == "model" and effective.get(key, {}).get("reason") == "model_reroute_conflict":
                continue
            if len(values) == 1 and None not in values and not prior_steps:
                fact = next(step["fields"][key] for step in steps if key in step["fields"])
                effective[key] = {**fact, "native_ref": {"operation_id": projection.ref.operation_id,
                                                          "connection_id": native.connection_id}}
            else:
                effective[key] = {"value": None, "level": "unknown", "reason": "native_turn_configuration_varies"}
        if prior_steps:
            effective.pop("service_tier", None)
        return config

    def _bind(self, ref, native, config):
        with self.state.write(task=ref, epoch=self.epoch) as tx:
            ref = tx.bind_turn(ref, native, config, lease=self.lease)
        return self._track_turn(ref, native)

    def _track_turn(self, ref, native):
        native = replace(native, turn_id=ref.turn_id)
        projection = TurnProjection(self.state, ref, native, clock=self.service.clock, changed=self.service.changed,
                                    samples=lambda: self._native_samples(ref))
        self._turns[ref.operation_id] = projection
        with self._native_observation_lock:
            self._sampled_native.clear()
            self.current, self.original = ref, native
        return projection

    def begin(self, ref, prompt, context, selection, audit):
        with self._startup_gate:
            if self._startup_control is not None and self._startup_control[0] == ref:
                self.stop()
                return
        self.current, self.pending_operation = ref, ref.operation_id
        self._codex_observation, self._diagnostic_flush_at = {}, None
        send = _Send(ref, "prompt", "prompt", audit=audit)
        try:
            self._settings = resolved = selection["settings"]["resolved"]
            settings = self.service.native_settings(self.provider, resolved)
            settings.update(worker_task_id=self.task_id, worker_delegation=self.delegation)
            prompt_seq = 1 if self.original is None else self.original.prompt_seq + 1
            send.message_plan = self.delegation
            prompt = ds.render_message(prompt, self.delegation, initial=prompt_seq == 1,
                                       recovered=prompt_seq > 1 and self.native is None)
            if self.provider == "codex":
                self._begin_codex(ref, prompt, context, settings, selection, prompt_seq, send)
            else:
                self._begin_acp(ref, prompt, settings, selection, prompt_seq, send)
        except Exception as exc:
            reason = getattr(exc, "code", None) or getattr(exc, "origin", None) or "native_start_failed"
            if reason in ("delegation_denied", "delegation_not_allowed"):
                reason = exc.details.get("reason", reason)
            if send.armed is None or send.armed.phase == "not_sent":
                if send.armed is None:
                    with suppress(*_STORAGE):
                        self._not_sent(self.current, reason, audit, exc)
                if (self.provider in ("grok", "dsh") and isinstance(self.native, ACPConnection)
                        and self.native.adapter.session_start_method == "session/new"
                        and (sid := self.native.adapter.session_id)):
                    with self._startup_gate:
                        pending_close = self._startup_control == (self.current, "close")
                    if pending_close:
                        with suppress(*_STORAGE, NativeError, ToolError):
                            self._close_startup_session(self.current, sid)
                    already_closed = False
                    with suppress(*_STORAGE), self.state.read() as db:
                        row = select_operation(db, self.task_id, operation_id=self.current.operation_id)
                        already_closed = row["close_phase"] == "confirmed"
                    if not already_closed:
                        with suppress(*_STORAGE):
                            self._record_startup_native_session(sid, "unconfirmed")
                        if self.provider == "grok":
                            self._discard_grok_session = sid
            else:
                self._fault(reason)
                if isinstance(self.native, _CodexModeB):
                    # The prompt may have reached the original process. Keep
                    # the leased controller available to stop it.
                    self.native._damaged = True
                    return
            self.stop()
        finally:
            self.pending_operation = None

    def stop_startup(self, ref, kind, audit):
        # A queued control must not wait behind a blocked session/new RPC.
        # Commit the zero-byte prompt proof while the startup gate is held.
        with self._startup_gate:
            if ref != self.current:
                return None
            if self._startup_control is None:
                with self.service.admission_write(task=ref, epoch=self.epoch, control=True) as tx:
                    call = self.service.action_audit(tx, audit, ref)
                    if not tx.fail_unarmed_prompt(ref, f"startup_{kind}", lease=self.lease, invocation_id=call):
                        return None
                    if kind == "close":
                        tx._close_task(tx._resolve(ref))
                self._startup_control = ref, kind
            _, requested = self._startup_control
            return {**identity(ref), "session_close_requested": requested == "close", "cancel_requested": True,
                    "native_stop_confirmed": False, "native_session_closed": False, "write_status": "not_written",
                    "write_status_scope": "business_action", "acceptance": "prompt_not_sent"}

    def _close_acp(self, send, session, ident):
        try:
            result, witness = self.native.rpc(
                "session/close", {"sessionId": session}, ident=ident, expected_session=session,
                send=lambda raw: self._send_acp(send, raw, method="session/close", rpc=ident),
            )
        except NativeError as exc:
            if send.armed is None or send.armed.phase != "sent":
                raise
            witness = exc.native_record_ref or {}
            receipt = WriteEvidence("sent", send.length, exc.origin, ident, source_sha256=witness.get("sha256"),
                                    native_error=_close_error(exc.raw_error))
        else:
            receipt = WriteEvidence("confirmed", send.length, "session_close_response", ident,
                                    native_confirmed=True, source_sha256=witness["sha256"])
            if self.provider == "grok" and not grok.close_confirmed(result):
                receipt = replace(receipt, phase="sent", basis="native_close_unconfirmed", native_confirmed=False)
        if self.provider == "grok":
            deleted = self._delete_grok_session(session)
            if not deleted and receipt.native_confirmed:
                receipt = replace(receipt, phase="sent", basis="native_close_unconfirmed", native_confirmed=False)
            receipt = replace(receipt, session_cleanup="deleted" if deleted else "unconfirmed")
        return receipt

    def _record_startup_native_session(self, session_id, cleanup):
        from chancery.state.modeb_schema import dump_json, load_json

        with self.state.write(task=self.current, epoch=self.epoch) as tx:
            self._verify_lease()
            row = select_operation(tx._db, self.task_id, operation_id=self.current.operation_id)
            if row["session_scope"] is not None:
                return
            link = ds.session_link(row)
            if (link.origin != "chancery_created" or link.state == "taken_over"
                    or not link.close_effect()["archive_native_session"]):
                return
            facts = load_json(row["facts"])
            facts["startup_native_session"] = {
                "session_id": session_id,
                "connection_id": self.connection,
                "cleanup": cleanup,
            }
            tx._db.execute("UPDATE operation SET facts=? WHERE operation_id=?",
                           (dump_json(facts), self.current.operation_id))
            tx._touch_ref(tx._resolve(self.current))

    def _delete_grok_session(self, session_id, *, startup=False):
        if startup:
            self._verify_lease()
        else:
            self.verify_owner()
        with self.state.read() as db:
            row = select_operation(db, self.task_id)
            if startup and (row["prompt_phase"] != "not_sent" or row["close_phase"] is not None):
                return False
            link = ds.session_link(row)
            if (ref_for(row) != self.current or link.origin != "chancery_created" or link.state == "taken_over"
                    or not link.close_effect()["archive_native_session"]
                    or link.session_id not in (None, session_id)):
                return False
        adapter = self.native.adapter
        if (adapter.session_id != session_id
                or (startup or not link.session_id) and adapter.session_start_method != "session/new"):
            return False
        return grok.delete_session(adapter.argv[0], session_id, origin=link.origin, env=adapter.env)

    def _close_startup_session(self, ref, session_id):
        if (self.provider not in ("grok", "dsh") or not isinstance(self.native, ACPConnection)
                or self.native.closed or not session_id):
            return False
        with self.state.read() as db:
            row = select_operation(db, self.task_id, operation_id=ref.operation_id)
            if row["close_phase"] is not None or not ds.session_link(row).close_effect()["archive_native_session"]:
                return row["close_phase"] == "confirmed"
        close = _Send(ref, "close", "close")
        receipt = self._close_acp(close, session_id, self.native.next_rpc())
        with self.state.write(task=ref, epoch=self.epoch) as tx:
            tx.record_write(close.armed, receipt, lease=self.lease)
        if receipt.native_confirmed:
            with suppress(*_STORAGE):
                self._record_startup_native_session(session_id, "confirmed")
            return True
        return False

    def _on_session(self, session_id, *_):
        if (self.provider in ("grok", "dsh") and self.native is not None
                and self.native.adapter.session_start_method == "session/new"):
            with suppress(*_STORAGE):
                self._record_startup_native_session(session_id, "unconfirmed")
        with self._startup_gate:
            pending = self._startup_control
        if pending is None or pending[0] != self.current:
            return
        ref, kind = pending
        if kind == "close":
            self._close_startup_session(ref, session_id)
        raise ToolError("startup_stopped", "The original prompt was stopped before session initialization")

    def _configure_acp(self, settings):
        self.native.drain()
        with self._launch_guard():
            self.verify_owner()
        return self.native.adapter.configure(self.native.rpc, settings.get("model"), settings.get("reasoning_effort"))

    def _observe_transport(self, transport):
        self._writer_launch_identity = transport.owned_writer_identity()

    def _begin_acp(self, ref, prompt, settings, selection, prompt_seq, send):
        attached = (self.native is not None and self.provider in ("dsh", "agy")
                    and not self.native.closed and self.original is not None
                    and self.native.adapter.session_id == self.original.session_id
                    and self.original.connection_id == self.connection)
        if not attached:
            if self.native is not None:
                self.native.shutdown()
            self.connection = uuid4().hex
        self._acp_sent = False
        self._acp_replay_ids.clear()
        self._prior_tools = set()
        if self.original is not None and self.original.turn_id:
            from chancery.state.modeb_store import read_turn_transcript

            with self.state.read() as db:
                previous = db.execute("""
                    SELECT b.*,o.provider,o.operation_id,b.owner_epoch AS turn_epoch,a.sha AS answer_sha
                    FROM turn b JOIN operation o ON o.id=b.op LEFT JOIN answer_blob a ON a.op=b.op
                    WHERE b.turn_id=? AND b.connection_id=? AND o.task=(SELECT id FROM task WHERE task_id=?)
                """, (self.original.turn_id, self.original.connection_id, self.task_id)).fetchone()
                if previous is not None:
                    for entry in read_turn_transcript(previous).get("entries", ()):
                        if entry.get("message_id"):
                            self._acp_replay_ids.add((self.original.session_id, entry["message_id"]))
                        if entry.get("tool_id"):
                            self._prior_tools.add(entry["tool_id"])
        self._pre_updates.clear()
        self._pre_bytes = 0
        self._pre_evidence_lost_tools.clear()
        self._pre_evidence_lost_unidentified = False
        self._callbacks.clear()
        self._callback_bytes = 0
        self._paused_request = None
        if attached:
            config = self._configure_acp(settings)
        else:
            self.native = ACPConnection(self.provider, self.workspace, settings, self._acp_receive,
                                        self.verify_owner, original=self.original, send_rpc=self._acp_setup_send,
                                        observe_stage=self._observe_native)
            self.native.transport.launch_guard = self._launch_guard
            self.native.write_guard = self._first_write_guard
            self._writer_launch_identity = None
            with observe_transport_start(self._observe_transport):
                config = self.native.open(on_session=self._on_session)
        with self._startup_gate:
            pending = self._startup_control
        if pending is not None and pending[0] == ref:
            if pending[1] == "close" and (sid := self.native.adapter.session_id):
                self._close_startup_session(ref, sid)
            raise ToolError("startup_stopped", "The original prompt was stopped before binding")
        ident = self.native.next_rpc()
        self._acp_rpc = ident
        self._reset_answer()
        self._acp_gap = False
        self.native.transport.witness_writer_group()
        launcher = self._writer_launch_identity or self.native.transport.owned_writer_identity()
        native = NativeBinding(self.native.adapter.home_ref, self.native.adapter.session_id, self.connection,
                               self.epoch, prompt_seq, f"acp-prompt:{self.connection}:{ident}",
                               prompt_rpc_id=ident, basis=self.native.adapter.session_start_method,
                               writer_process_identity=snapshot_writer_processes(launcher))
        self._effective_configuration = config
        self.service.check_effective(self.provider, self._settings, config, delegation=self.delegation)
        effective = {"model": config.get("effective_model"), "reasoning_effort": config.get("effective_reasoning_effort"),
                     "mode": config.get("mode"), "permission_policy": config.get("permission_policy")}
        if self.provider == "grok":
            effective["permission_mode"] = config["permission_mode"]
        evidence = self._config_evidence(ref.operation_id, effective, "acp_config_readback")
        if self.provider == "grok":
            evidence["permission_mode"]["source"] = "grok_cli_arguments"
        option_ids = {"model", "reasoning_effort", "thought_level", "mode"}
        metadata = {"name": None, "version": None}
        if isinstance(agent := config.get("agent_info"), dict):
            metadata.update({key: value for key in metadata if isinstance(value := agent.get(key), str)
                             and len(value) <= 128 and value.isprintable() and not contains_credentials(value)})
        capabilities = self.native.adapter.capabilities
        menu = [{"id": option_id, "currentValue": value} for item in config.get("config_options", ())
                if isinstance(item, dict) and isinstance(option_id := item.get("id"), str) and option_id in option_ids
                and isinstance(value := item.get("currentValue"), str) and len(value) <= 256
                and value.isprintable() and not contains_credentials(value)][:8]
        observed = {"agent_info": metadata,
                    "capabilities": {key: capabilities[key] for key in ("loadSession", "resumeSession")
                                     if type(capabilities.get(key)) is bool},
                    "config_options": menu}
        if config.get("model_execution") == "not_verified_by_configuration":
            observed["model_execution"] = config["model_execution"]
        self._bind(ref, native, {"requested": selection["settings"], "thread_settings": {
            key: evidence[key] for key in effective if key in evidence
        }, "effective": evidence, "native": observed})
        send.ref = self.current
        self.native.adapter.verify_configuration()
        msg = self.native.message("session/prompt", {
            "sessionId": native.session_id, "prompt": [{"type": "text", "text": prompt}],
        }, ident)
        self._send_acp(send, encode(msg), method="session/prompt", rpc=ident)
        self._acp_sent = True

    def _verify_codex_settings(self, binding):
        with self._launch_guard():
            self.verify_owner()
        return self.native.verify_settings(binding, self._settings, lambda *_: None)

    def _begin_codex(self, ref, prompt, context, settings, selection, prompt_seq, send):
        binding = CodexBinding(self.task_id, ref.operation_id, uuid4().hex, uuid4().hex, 1)

        def restore():
            return codex_hygiene.restore(self.state, ref, self.original, self.native, binding)

        if self.native is None:
            self.native = _CodexModeB(
                self, binary=settings.get("codex_binary") or "codex", home=settings.get("codex_home"),
                rpc_timeout=settings.get("native_rpc_timeout", 30.0), permissions=settings["permissions"],
                nested_delegation=self.nested_delegation, worker_task_id=self.task_id, worker_delegation=self.delegation,
            )
            self.native._server.transport.launch_guard = self._launch_guard
            self._writer_launch_identity = None
            with observe_transport_start(self._observe_transport):
                self.native.open(binding, thread_id=self.original.session_id if self.original else None,
                                 resume=self.original is not None, before_resume=restore,
                                 service_tier=self._settings.get("service_tier"))
            self.native._server.transport.witness_writer_group()
        else:
            self.native.check_permission_selection(settings["permissions"])
            if restore() or not self.native._writer:
                self.native.resume(binding, service_tier=self._settings.get("service_tier"))
        if self.original is not None and self.original.session_id != self.native.thread_id:
            raise ToolError("binding_mismatch", "Codex resumed a different thread")
        session = str(UUID(self.native.thread_id))
        home = self.native._codex_home or settings.get("codex_home")
        if not home or self.original is not None and self.original.home != home:
            raise ToolError("binding_mismatch", "Codex home was not confirmed for the original thread")
        client_id = str(uuid4())
        launcher = self._writer_launch_identity or self.native._server.transport.owned_writer_identity()
        native = NativeBinding(home, session, self.connection, self.epoch, prompt_seq,
                               client_user_message_id=client_id, basis="codex_start_binding", turn_id=binding.turn_id,
                               writer_process_identity=snapshot_writer_processes(launcher))
        effective = self._verify_codex_settings(binding)
        self._effective_configuration = {
            "effective_model": effective.get("model"), "effective_reasoning_effort": effective.get("reasoning_effort"),
        }
        self.service.check_effective("codex", self._settings, self._effective_configuration, delegation=self.delegation)
        self._start_config = {"requested": selection["settings"],
                              "thread_settings": self._config_evidence(ref.operation_id, effective, "codex_thread"),
                              "effective": self._config_evidence(ref.operation_id, effective, "codex_settings_readback")}
        creation = getattr(self, "_thread_creation", None)
        if creation and creation[0] == ref.operation_id:
            self._start_config["native"] = {"thread_creation": creation[1]}
        send.native = native
        self._sends[binding.action_id] = send
        try:
            turn_id = self.native.start_turn(binding, client_id, prompt, context=context, **effective)
            projection = self._turns.get(ref.operation_id)
            if (turn_id is not None and projection is not None and projection.native.native_turn_id == turn_id
                    and ref.operation_id not in self._terminal and self.native.writable):
                contexts = read_turn_contexts(home, self.native._rollout_path, session, turn_id, startup_probe=True)
                if contexts and (contexts[0].model is not None or contexts[0].effort is not None):
                    self.native.read_turn_configuration(binding, turn_id)
        except CodexError as exc:
            if exc.code != "native_receipt_unavailable" or send.armed is None:
                raise
            # The existing driver retries the original receipt, using the
            # same action and native write evidence retained here.
            send.pending_receipt = True
        finally:
            if not send.pending_receipt:
                self._sends.pop(binding.action_id, None)

    def prepare_delta_commit(self, frames):
        # The source of truth is the bound original history. Publish progress
        # at the next barrier without writing a second, unbounded event log.
        refs = [{"seq": frame["receive_seq"]} for frame in frames]

        def accept():
            self._receive_seq = max(self._receive_seq, refs[-1]["seq"])
            return refs

        return accept

    def codex_record(self, evidence):
        self._receive_seq = max(self._receive_seq, evidence.get("receive_seq", 0))
        result = {"seq": evidence.get("receive_seq", self._receive_seq)}
        frame = evidence.get("frame")
        if evidence.get("method") not in ("item/agentMessage/delta", None) and evidence.get("direction") == "in":
            result["sha256"] = sha256(source_text(frame).encode("utf-8")).hexdigest()
            result["method"] = evidence["method"]
            if evidence["method"] == "turn/steer" and (send := self._sends.get(evidence.get("action_id"))) is not None:
                send.steer_ack_ref = frame["id"], result["sha256"]
            if "pending_frame_sha256" in evidence:
                result.update(pending_frame_sha256=evidence["pending_frame_sha256"],
                              connection_id=evidence["connection_id"], owner_epoch=evidence["owner_epoch"])
            if evidence["method"] == "thread/tokenUsage/updated":
                result["observed_us"] = time.time_ns() // 1000
        return result

    def codex_authorize(self, frame, method, binding, is_action):
        if is_action and binding is not None and (send := self._sends.get(binding.action_id)) is not None:
            self._arm(send, encode(frame), method, frame.get("id"))
        elif is_action:
            raise ToolError("binding_mismatch", "The Codex action has no original armed scope")
        elif (kind := self._setup_kind(method)) is not None:
            key = method, frame["id"]
            send = self._setup_sends.setdefault(key, _Send(self.current, kind, f"{method}:{frame['id']}"))
            self._arm(send, encode(frame), method, frame["id"])

    def codex_write_receipt(self, method, rpc, status):
        if (send := self._setup_sends.pop((method, rpc), None)) is not None:
            self._write_receipt(send, status, rpc=rpc)

    def codex_reply_attempted(self, identity_):
        return any(item.frame["id"] == identity_["rpc_id"] and item.reply_pending
                   for item, _ in self._callbacks.values())

    def codex_steer_states(self, binding):
        with self.state.read() as db:
            return {row["client_id"]: "conflict" if steer_conflict(row) else steer_state(row)
                    for row in steer_actions(db, binding.turn_id)}

    def codex_steer_item(self, binding, client_id, item_id, native_ref):
        if not text_id(client_id) or not text_id(item_id) or not native_ref or not native_ref.get("sha256"):
            return
        projection = self._turns.get(binding.operation_id)
        if projection is None or projection.ref.turn_id != binding.turn_id:
            return
        if self.codex_steer_states(binding).get(client_id) not in ("accepted", "send_unknown", "rejected"):
            return
        with self.state.write(task=projection.ref, epoch=self.epoch) as tx:
            action = tx.record_steer_item(projection.ref, projection.native, client_id, item_id, native_ref["sha256"],
                                          lease=self.lease)
        if action is not None:
            for send in self._sends.values():
                if send.armed is not None and send.armed.action_id == action.action_id:
                    send.armed = action

    def _codex_source(self, projection):
        from chancery.usage.modeb import source_alias

        alias = source_alias("codex", projection.native.home)
        sources = self.service.modeb_projection.sources
        try:
            sources.register("codex", alias, projection.native.home)
        except ValueError:
            return
        source = sources.codex_rollout(alias, self.native._rollout_path, projection.ref, projection.native,
                                      1, projection.summary.through_seq)
        if source is not None:
            projection.summary.set_source(source)

    def _codex_diagnostic(self, event):
        code = event["code"]
        expected_turn = self.current.turn_id
        if (code not in CODEX_CALLBACK_DIAGNOSTICS
                and (event.get("operation_id") != self.current.operation_id
                     or expected_turn is not None and event.get("turn_id") not in (None, expected_turn))):
            return
        if code in CODEX_CALLBACK_DIAGNOSTICS and not self._record_rejected_callback(event):
            return
        if code == "native_callback_id_conflict":
            projection = self._turns.get(self.current.operation_id)
            if (projection is not None and event.get("turn_id") == projection.ref.turn_id
                    and event.get("connection_id") == projection.native.connection_id):
                self._callback_conflict(projection, code, event["method"], event.get("native_record_ref"))
        if event.get("method") == "thread/tokenUsage/updated" and code in (
            "native_usage_invalid", "native_payload_unrecognized",
        ):
            self._codex_usage_invalid = self.current.operation_id, self._receive_seq
        if code == "native_frame_overflow" and (overflow := event.get("overflow")):
            if "overflow" in self._codex_observation:
                return
            self._codex_observation["overflow"] = {
                key: overflow[key] for key in ("bytes_received", "limit_bytes", "complete", "sha256")
            }
        elif (code == "native_payload_unrecognized" and event.get("payload_issue")
              or code in ("unsupported_native_callback", "native_callback_unbound", "native_turn_settings_read_failed")):
            wire = self._codex_observation.setdefault("wire", {"groups": [], "omitted": 0})
            method = event["method"]
            details = {"code": code, **(event.get("payload_issue") or {})}
            if isinstance(method, str) and len(method) <= 128 and not contains_credentials(method):
                details["method"] = method
            if "affects_execution" in event:
                details["affects_execution"] = event["affects_execution"]
            if event.get("write_status_scope") == "native_rpc" and event.get("write_status") in (
                    "written", "not_written", "unknown",
            ):
                details.update(write_status_scope="native_rpc", write_status=event["write_status"])
            group = next((group for group in wire["groups"] if all(group.get(k) == v for k, v in details.items())), None)
            if group is not None:
                group["count"] = min(group["count"] + 1, 2**31 - 1)
            elif len(wire["groups"]) < _WIRE_DIAGNOSTIC_GROUPS:
                wire["groups"].append({**details, "count": 1})
            else:
                wire["omitted"] = min(wire["omitted"] + 1, 2**31 - 1)
        else:
            return
        if self._diagnostic_flush_at is None:
            self._diagnostic_flush_at = time.monotonic() + _WIRE_DIAGNOSTIC_INTERVAL

    def _record_rejected_callback(self, event):
        projection = self._turns.get(self.current.operation_id)
        source = event.get("native_record_ref") or {}
        sequence = source.get("seq")
        if (projection is None or type(sequence) is not int or sequence < 1 or not source.get("sha256")
                or projection.native.native_turn_id is None
                or event.get("task_id") != projection.ref.task_id):
            return False
        native, ref = projection.native, projection.ref
        request = event.get("request") or {}
        scope = native.connection_id, native.owner_epoch
        if ((event.get("connection_id"), event.get("owner_epoch")) != scope
                or (request.get("connection_id"), request.get("owner_epoch")) != scope):
            return False
        observed = event.get("operation_id"), event.get("turn_id"), event.get("native_turn_id")
        bound = observed == (ref.operation_id, ref.turn_id, native.native_turn_id) and (
            request.get("thread_id"), request.get("native_turn_id")) == (native.session_id, native.native_turn_id)
        if not bound and (observed != (None, None, None) or request.get("native_turn_id") is not None):
            return False
        method = event.get("method")
        method = method if isinstance(method, str) and len(method) <= 128 and not contains_credentials(method) else None
        rpc = request.get("rpc_id")
        if isinstance(rpc, str) and (len(rpc) > 128 or contains_credentials(rpc)):
            rpc = None
        diagnostic = {
            "code": event["code"], "origin": event["code"],
            "operation_id": ref.operation_id, "turn_id": ref.turn_id,
            "request_scope": "original_turn" if bound else "connection_only",
            "request": {"method": method, "rpc_id": rpc,
                        "thread_id": native.session_id if request.get("thread_id") == native.session_id else None,
                        "native_turn_id": native.native_turn_id if bound else None,
                        "connection_id": native.connection_id, "owner_epoch": native.owner_epoch},
            "native_record_ref": {"source": "codex_app_server", "sequence": sequence, "sha256": source["sha256"],
                                  "connection_id": native.connection_id, "owner_epoch": native.owner_epoch,
                                  "native_turn_id": native.native_turn_id if bound else None},
        }
        projection.summary.advance(sequence)
        projection.progress.setdefault("stage", {})["rejected_callback"] = diagnostic
        return True

    def _stage_codex_observation(self, projection):
        if projection.ref == self.current and self._diagnostic_flush_at is not None:
            projection.progress.setdefault("stage", {}).setdefault(CODEX_OBSERVATION_STAGE, {}).update(
                deepcopy(self._codex_observation))
            self._diagnostic_flush_at = None
            return True
        return False

    def _flush_codex_observation(self, *, force=False):
        if (self._diagnostic_flush_at is not None and (force or time.monotonic() >= self._diagnostic_flush_at)
                and (projection := self._turns.get(self.current.operation_id)) is not None
                and self._stage_codex_observation(projection)):
            try:
                projection.barrier()
            except (sqlite3.OperationalError, ModeBError) as exc:
                if force or not (write_busy(exc) or isinstance(exc, ModeBError) and exc.code == "busy"):
                    raise
                # A diagnostic checkpoint can wait for the next poll or semantic
                # barrier. Keep observing this turn on the original connection.
                self._diagnostic_flush_at = time.monotonic() + _WIRE_DIAGNOSTIC_INTERVAL

    def codex_event(self, event):
        operation = event.get("operation_id")
        projection = self._turns.get(operation)
        kind = event["kind"]
        native_ref = event.get("native_record_ref") or {}
        seq = native_ref.get("seq") or self._receive_seq
        if kind == "write_receipt":
            action = event.get("action_id")
            send = self._sends.get(action)
            self._write_receipt(send, event["write_status"],
                                rpc=event.get("rpc_id"), reason=event.get("code") or "native_transport")
            if send is not None and send.pending_receipt:
                self._sends.pop(action, None)
                if send.kind == "prompt" and event["write_status"] == "not_written":
                    self.stop()
            return
        if event.get("connection_id") != self.connection or event.get("owner_epoch") != self.epoch:
            return
        if kind == "thread_bound" and event.get("new_thread") and operation == self.current.operation_id:
            self._thread_creation = (operation, {"source": event.get("source"), "program": event["program"]})
            return
        if kind == "diagnostic":
            self._codex_diagnostic(event)
            if (event["code"] == "native_turn_settings_read_failed" and projection is not None
                    and projection.ref == self.current and projection.native.native_turn_id == event.get("native_turn_id")):
                config = self._turn_config(projection)
                config.setdefault("thread_settings", {}).update({
                    key: {"value": None, "level": "unknown", "reason": "native_thread_settings_unavailable"}
                    for key in ("model", "reasoning_effort")
                })
                projection.barrier(config=config)
            return
        if kind == "observation_ended" and operation == self.current.operation_id:
            self._fault(event["reason"])
            return
        if projection is None or event.get("connection_id") != projection.native.connection_id:
            return
        if kind == "turn_bound":
            native = replace(projection.native, native_turn_id=event["native_turn_id"])
            with self.state.write(task=projection.ref) as tx:
                tx.bind_turn(projection.ref, native, self._start_config)
            projection.native = native
            if self.current == projection.ref:
                self.original = native
            return
        if projection.native.native_turn_id != event.get("native_turn_id"):
            return
        if seq:
            projection.summary.advance(seq)
        if kind == "late_steer_reply" and native_ref.get("sha256"):
            native = projection.native
            rejected = event.get("code") == "native_rpc_error" and _steer_rejected(event.get("raw_error"), native.native_turn_id)
            accepted = (event.get("result") or {}).get("turnId") == native.native_turn_id
            if accepted or rejected:
                proof = event["rpc_id"], "steer_accepted" if accepted else "steer_rejected", native_ref["sha256"]
                if (send := self._sends.get(event["action_id"])) is not None and send.pending_receipt:
                    send.steer_reply = proof
                else:
                    with self.state.write(task=projection.ref, epoch=self.epoch) as tx:
                        tx.confirm_codex_steer_reply(projection.ref, native, *proof, lease=self.lease)
        elif kind == "native_start" and native_ref.get("sha256") and "native_start_evidence" not in projection.progress:
            projection.progress["native_start_evidence"] = {
                "kind": event["method"], "started_at": event.get("started_at"),
                "native_record_ref": {"source": "codex_app_server", "sequence": seq, "sha256": native_ref["sha256"],
                                      "connection_id": projection.native.connection_id,
                                      "owner_epoch": projection.native.owner_epoch,
                                      "native_turn_id": projection.native.native_turn_id},
            }
            projection.receive(seq, activity="model", publish=False, checkpoint_activity=False)
            projection.barrier(phase="running")
        elif kind == "model_rerouted":
            config = self._turn_config(projection)
            current = config["effective"].get("model", {})
            change = event["reroute"]
            if current.get("value") == change["fromModel"] and current.get("level") == "server_reported":
                actual = change["toModel"]
                fact = self._config_evidence(operation, {"model": actual}, event["method"])["model"]
            else:
                # A gap in the chain cannot be filled from the launch settings.
                actual = None
                fact = {"value": None, "level": "unknown", "reason": "model_reroute_conflict"}
            config["effective"]["model"] = {**fact, "receive_seq": seq}
            if actual is not None and self.native._rollout_path:
                step = f"reroute:{seq}"
                step_fact = {**fact, "receive_seq": seq, "native_ref": {**fact["native_ref"], "step_ref": step}}
                steps = config["effective"].setdefault("steps", [])
                if len(steps) < 16:
                    steps.append({"step_ref": step, "fields": {"model": step_fact}})
            projection.barrier(config=config)
            projection.model = actual
            if self.current == projection.ref:
                self._effective_configuration["effective_model"] = actual
        elif kind == "configuration" and event["method"] == "thread/settings/updated" and "thread_settings" in event:
            if (tier := observed_service_tier(event["config"])) is not None:
                config = self._codex_tier_config(self._turn_config(projection), projection.ref, tier,
                                                  event["method"], receive_seq=seq)
                projection.barrier(config=config)
        elif kind == "turn_settings_read":
            config = self._turn_config(projection)
            evidence = self._config_evidence(operation, event["settings"], event["method"])
            config.setdefault("thread_settings", {}).update(evidence)
            projection.barrier(config=config)
        elif kind == "terminal":
            self._finish_codex_usage(projection, seq, event["method"])
            self._codex_source(projection)
            self._stage_codex_observation(projection)
            basis = {"source": "codex", "event": event["method"], "sequence": seq,
                     "native_state": event["stop_reason"]}
            if native_ref.get("sha256"):
                basis["sha256"] = native_ref["sha256"]
            state = event["state"]
            pending = state == "completed" and event.get("final") is not True
            outcome = None if pending else "succeeded" if state == "completed" else "failed"
            command = (lambda tx, _: tx.confirm_codex_cancel(projection.ref, lease=self.lease)) if state == "cancelled" else None
            projection.barrier(phase=state, terminal=TerminalEvidence(state, projection.native, basis),
                               outcome=outcome, defer_completion=pending, config=self._rollout_tier_config(projection),
                               command=command)
            if pending:
                self._codex_pending_answer = operation
            self._terminal.add(operation)
            self._forget_turn_callbacks(projection.ref)
        elif kind == "answer":
            final = event.get("final") is True
            text = event.get("text") if final else event.get("unseparated_text")
            reason = event.get("reason")
            pending = self._codex_pending_answer == operation
            if native_ref.get("sha256"):
                stage = projection.progress.setdefault("stage", {})
                stage["native_answer"] = {"method": event["method"], "seq": seq, "sha256": native_ref["sha256"],
                                          "connection_id": self.connection, "owner_epoch": self.epoch,
                                          **({"reason": reason} if reason else {})}
                if final and event.get("earlier_final_answers"):
                    stage["native_answer"]["earlier_final_answers"] = event["earlier_final_answers"]
            self._stage_codex_observation(projection)
            if (pending and not final and (reason or "") in CODEX_ANSWER_POLL_REASONS
                    and not event.get("observation_unrecoverable")):
                # The driver has another history read to make on this connection.
                if reason:
                    projection.barrier(command=lambda tx, _: tx.note_codex_answer_observation(projection.ref, reason))
                elif native_ref.get("sha256"):
                    projection.barrier()
                return
            self._codex_source(projection)
            config = self._rollout_tier_config(projection)
            if pending:
                self._finish_codex_answer(projection, text, final=final,
                                          reason=None if final else reason or "native_answer_unverified", config=config)
            else:
                projection.barrier(answer=text, final=final, answer_reason=reason,
                                   reason=reason if text is None else None, config=config)
        elif kind == "usage":
            self._codex_usage(projection, seq, event, native_ref)
        elif kind == "steer_item":
            self.codex_steer_item(projection.ref, event["client_user_message_id"], event["item_id"], native_ref)
        elif kind == "callback" and isinstance(native_ref.get("raw"), bytes):
            self._codex_callback(projection, seq, event, native_ref["raw"])
        elif kind == "callback_resolved":
            if event["reason"] != "turn_terminal":
                self._finish_callback(projection, event["request"]["rpc_id"], event["reason"],
                                      source_sha256=native_ref.get("sha256"))

    def _finish_codex_answer(self, projection, text=None, *, final=False, reason=None, config=None):
        def finish(tx, _summary):
            tx.finish_codex_answer(projection.ref, reason=reason)

        projection.barrier(phase="completed", answer=text, final=final, answer_reason=reason,
                           reason=reason, command=None if final else finish, config=config)
        self._codex_pending_answer = None

    @staticmethod
    def _codex_step_valid(step_delta: dict[str, int], last: dict[str, int]) -> tuple[bool, str | None]:
        if any(value < 0 for value in step_delta.values()):
            return False, "usage_counter_regression"
        if (step_delta["total_tokens"] != step_delta["input_tokens"] + step_delta["output_tokens"]
                or step_delta["cached_input_tokens"] + step_delta["cache_write_input_tokens"] > step_delta["input_tokens"]
                or step_delta["reasoning_tokens"] > step_delta["output_tokens"]):
            return False, "usage_delta_inconsistent"
        if any(step_delta[part] < last[part] for part in step_delta):
            return False, "usage_delta_smaller_than_last"
        return True, None

    def _codex_usage(self, projection, seq, event, native_ref):
        ref = projection.ref
        settled = ref.operation_id in self._terminal and ref.operation_id != self._codex_pending_answer
        total = codex_counts(event["total"])
        last = codex_counts(event["last"])
        prior = self._codex_usage_head
        same_turn_in_memory = prior is not None and prior.ref == ref
        turn_unit_key = f"unit:{ref.turn_id}"
        same_turn_proven = False
        frontier_parts = None
        if same_turn_in_memory:
            same_turn_proven = True
            frontier_parts = prior.counts
            if not settled and total != frontier_parts:
                step_delta = {part: total[part] - frontier_parts.get(part, 0) for part in total}
                valid, _ = self._codex_step_valid(step_delta, last)
                if not valid:
                    self._codex_usage_invalid = (ref.operation_id, seq)
                    return
        elif projection.native.prompt_seq > 1 and event["total"] != event["last"]:
            with self.state.read() as db:
                baseline = db.execute(
                    "SELECT parts,basis FROM usage_ledger WHERE stream=? AND unit_key='frontier:cumulative:session'",
                    (projection.usage_stream,),
                ).fetchone()
            before = None
            if baseline is not None:
                origin = load_json(baseline["basis"])
                frontier_parts = load_json(baseline["parts"])
                if origin.get("unit") == turn_unit_key:
                    same_turn_proven = True
                    before = origin.get("previous")
                else:
                    before = frontier_parts
            if same_turn_proven:
                if settled:
                    return
                invalid_reason = None
                if frontier_parts is None or (
                    isinstance(before, dict) and any(total[part] < before.get(part, 0) for part in total)
                ):
                    invalid_reason = "usage_counter_regression"
                elif total != frontier_parts:
                    step_delta = {part: total[part] - frontier_parts.get(part, 0) for part in total}
                    valid, bad_reason = self._codex_step_valid(step_delta, last)
                    if not valid:
                        invalid_reason = bad_reason
                if invalid_reason is not None:
                    self._codex_usage_invalid = (ref.operation_id, seq)
                    if ref not in self._codex_unmetered:
                        self._codex_unmetered.add(ref)
                        unknown = pending_usage(
                            ref, projection.usage_stream, revision=seq, state="unknown", reason=invalid_reason,
                        )
                        projection.observe_usage(unknown)
                    return
            elif before != {part: value - last[part] for part, value in total.items()}:
                if ref not in self._codex_unmetered:
                    self._codex_unmetered.add(ref)
                    reason = ("previous_cumulative_frontier_missing" if before is None
                              else "usage_cross_turn_delta_unattributed")
                    unknown = pending_usage(ref, projection.usage_stream, revision=seq, state="unknown",
                                            reason=reason)
                    projection.observe_usage(unknown)
                    if settled:
                        projection.barrier()
                return
        self._codex_unmetered.discard(ref)
        if settled:
            # A late replay cannot replace the snapshot selected at the
            # original live terminal barrier.
            return
        stats = self._codex_usage_stats
        req_in = last.get("input_tokens")
        valid_req_in = type(req_in) is int and req_in >= 0
        if stats is None or stats["turn_id"] != ref.turn_id:
            if event["total"] == event["last"] or (projection.native.prompt_seq > 1 and not same_turn_proven):
                stats = {
                    "turn_id": ref.turn_id,
                    "last_total": dict(total),
                    "request_count": 1,
                    "all_steps_observed": valid_req_in,
                    "max_in": req_in if valid_req_in else None,
                    "min_in": req_in if valid_req_in else None,
                }
            else:
                stats = {
                    "turn_id": ref.turn_id,
                    "last_total": dict(total),
                    "request_count": None,
                    "all_steps_observed": False,
                    "max_in": None,
                    "min_in": None,
                }
            self._codex_usage_stats = stats
        else:
            prev_total = stats["last_total"]
            if total == prev_total:
                pass
            elif any(total[part] < prev_total[part] for part in total):
                stats["all_steps_observed"] = False
                stats["request_count"] = None
            else:
                step_delta = {part: total[part] - prev_total[part] for part in total}
                if stats["all_steps_observed"] and step_delta == last and valid_req_in:
                    stats["request_count"] += 1
                    stats["max_in"] = req_in if stats["max_in"] is None else max(stats["max_in"], req_in)
                    stats["min_in"] = req_in if stats["min_in"] is None else min(stats["min_in"], req_in)
                else:
                    stats["all_steps_observed"] = False
                    stats["request_count"] = None
                stats["last_total"] = dict(total)
        evidence = {"source_id": projection.native.session_id, "source_status": "native_observed",
                    "provider": "codex", "time_basis": "codex_event_observed",
                    "reason": "usage_final_snapshot_unconfirmed"}
        dims = {}
        if stats["all_steps_observed"] and stats["request_count"] is not None:
            dims["request_count"] = stats["request_count"]
            if stats["request_count"] == 1:
                dims["request_level"] = True
            if stats["max_in"] is not None and stats["min_in"] is not None:
                dims["max_request_input_tokens"] = stats["max_in"]
                dims["min_request_input_tokens"] = stats["min_in"]
                if stats["max_in"] <= _GPT6_STANDARD_PROMPT:
                    dims["request_bracket"] = "standard"
                elif stats["min_in"] > _GPT6_STANDARD_PROMPT:
                    dims["request_bracket"] = "long_context"
                else:
                    dims["request_bracket"] = "mixed"
        if dims:
            evidence["billing_dimensions"] = dims
        if native_ref.get("sha256"):
            commits = prior.basis.get("source_ref", {}).get("updates", []) if prior and prior.ref == ref else []
            update = {"sequence": seq, "sha256": native_ref["sha256"]}
            evidence["source_ref"] = {
                "thread_id": projection.native.session_id, "native_turn_id": projection.native.native_turn_id,
                "updates": [*commits[-63:], update],
            }
        unit = UsageUnit(
            projection.usage_stream, ref.turn_id, "unit", "codex_token_usage", "partial", seq,
            total, evidence, ref=ref, cumulative_key="session",
            native_us=native_ref.get("observed_us"), model=projection.model,
        )
        projection.observe_usage(unit)
        self._codex_usage_head = unit

    def _finish_codex_usage(self, projection, seq, method):
        unit = self._codex_usage_head
        if unit is None or unit.ref != projection.ref:
            return
        self._codex_usage_head = None
        self._codex_usage_stats = None
        invalid = self._codex_usage_invalid
        reason = ("usage_history_missing_final_snapshot" if method != "turn/completed" else
                  "usage_final_snapshot_unconfirmed" if (unit.revision >= seq or self._local_fault
                      or invalid and invalid[0] == unit.ref.operation_id and invalid[1] >= unit.revision) else None)
        basis = {**unit.basis, "reason": reason} if reason else {
            key: value for key, value in unit.basis.items() if key != "reason"
        }
        projection.observe_usage(replace(unit, state="partial" if reason else "settled",
                                         revision=max(seq, unit.revision + 1), basis=basis))

    def codex_progress(self, method, params, operation, native_ref):
        projection = self._turns.get(operation)
        if projection is None or not native_ref or not native_ref.get("seq"):
            return
        seq = native_ref["seq"]
        projection.summary.advance(seq)
        if operation in self._terminal:
            return
        item = params.get("item")
        item_id = item.get("id") if isinstance(item, dict) else params.get("itemId")
        item_id = item_id if isinstance(item_id, str) else None
        key = (operation, item_id)
        if method == "item/started" and isinstance(item, dict) and item.get("type") == "agentMessage":
            if item.get("phase") == "commentary" and isinstance(item_id, str) and len(self._codex_commentary) < 128:
                self._codex_commentary[key] = ""
        if method == "item/agentMessage/delta" and key in self._codex_commentary:
            from chancery.text import contains_credentials

            previous = self._codex_commentary[key]
            delta = params.get("delta")
            if isinstance(delta, str) and previous is not None:
                merged = previous + delta
                fragment = merged[:160]
                if contains_credentials(merged):
                    self._codex_commentary[key] = None
                    fragment = None
                else:
                    self._codex_commentary[key] = fragment
                projection.progress["preview"] = fragment
                projection.receive(seq, activity="model", checkpoint_activity=False)
            return
        if method == "item/completed":
            self._codex_commentary.pop(key, None)
        event = codex_public({"method": method, "params": params})
        model = (method in ("item/agentMessage/delta", "item/reasoning/textDelta", "item/reasoning/summaryTextDelta")
                 or isinstance(item, dict) and item.get("type") in ("agentMessage", "reasoning"))
        # Model fragments ride the next semantic barrier, as do tool ends
        # recorded by the barrier below. Only tool starts need a checkpoint.
        checkpoint = method == "item/started" and event is not None and event["kind"] == "tool"
        if projection.receive(seq, event, activity="model" if model else "other" if event else None,
                              publish=event is not None, checkpoint_activity=checkpoint):
            if method == "item/started" and event["kind"] == "tool":
                self._resume_for_progress(projection)
            if event["kind"] == "tool" and method == "item/completed":
                projection.barrier()

    def _finish_callback(self, projection, rpc_id_, reason, *, retain=False, source_sha256=None):
        saved = next(((item, review) for item, review in self._callbacks.values()
                        if item.ref == projection.ref and type(item.frame["id"]) is type(rpc_id_)
                        and item.frame["id"] == rpc_id_), None)
        if saved is None:
            return
        capture, review = saved
        projection.barrier(command=lambda tx, _: tx.resolve_interaction(
            projection.ref, capture.request_id, review.generation if review is not None else 1,
            state="resolved" if reason == "native_request_resolved" else "unobservable",
            reason=reason, lease=self.lease, source_sha256=source_sha256))
        if self._paused_request == capture.request_id:
            self._paused_request = None
        if not retain:
            self._forget_callback(capture.request_id)

    def _callback_conflict(self, projection, code, method, native_ref):
        source = {"method": method, **{key: native_ref[key] for key in ("seq", "sha256")
                                     if native_ref and key in native_ref}}
        stage = projection.progress.setdefault("stage", {})
        evidence = {"code": code, **source}
        if stage.get("callback_conflict") == evidence:
            return
        stage["callback_conflict"] = evidence
        projection.barrier(command=lambda tx, _: self.state.notification_store.publish_event(
            tx, projection.ref, "diagnostic", f"{code}:{method}:{source.get('sha256', 'unknown')}",
            {"state": "running", "reason": code, "source_ref": source},
        ))

    def _forget_callback(self, key):
        capture, _ = self._callbacks.pop(key)
        self._callback_bytes -= len(capture.raw) + sum(len(item.raw) for item in capture.updates)

    def _forget_turn_callbacks(self, ref):
        for key, (capture, _) in tuple(self._callbacks.items()):
            if capture.ref == ref:
                self._forget_callback(key)
        if self._paused_request not in self._callbacks:
            self._paused_request = None

    def _resume_for_progress(self, projection):
        if self._paused_request is None:
            return
        projection.barrier(phase="running", command=lambda tx, _: tx.resume_capacity(
            projection.ref, lease=self.lease, reason="native_execution_observed"))
        self._paused_request = None

    def _codex_callback(self, projection, seq, event, raw):
        from chancery.native.codex.callbacks import decode_callback

        frame = callback_frame(raw)
        request = event["request"]
        method = frame["method"]
        if (method != event["method"] or type(frame["id"]) is not type(request["rpc_id"])
                or frame["id"] != request["rpc_id"]
                or frame["params"].get("threadId") != projection.native.session_id
                or frame["params"].get("turnId") != projection.native.native_turn_id
                or sha256(source_text(_inbound_evidence(method, frame)).encode()).hexdigest()
                != event["native_record_ref"].get("sha256")):
            return
        callback = decode_callback(frame["method"], frame["params"], event.get("file_changes"))
        if callback.scope_sha256 != event["scope_sha256"]:
            return
        source = event.get("scope_native_record_ref") or {}
        scope_ref = None
        if callback.changes is not None and source.get("sha256"):
            scope_ref = {"source": "codex_app_server", "sequence": source["seq"], "sha256": source["sha256"],
                         "method": source["method"], "connection_id": projection.native.connection_id,
                         "owner_epoch": projection.native.owner_epoch, "native_turn_id": projection.native.native_turn_id}
        capture = CallbackCapture(projection.ref, projection.native, seq, raw, frame, self.workspace,
                                  kind=callback.kind, evidence_complete=native_callback_envelope(frame, "codex")
                                  and event.get("respondable") is True,
                                  codex=callback, file_changes=event.get("file_changes"), scope_native_record_ref=scope_ref)
        if capture.request_id in self._callbacks and not capture.evidence_complete:
            self._finish_callback(projection, frame["id"], "native_callback_scope_unavailable")
            return
        self._record_callback(projection, capture)

    def _reset_answer(self):
        self._acp_answer.seek(0)
        self._acp_answer.truncate()
        self._acp_answer_size = 0
        self._answer_start_seq = None
        self._answer_message = None
        self._answer_ambiguous = False
        self._answer_boundary = False

    @staticmethod
    def _acp_started(projection, seq, raw, kind):
        if "native_start_evidence" not in projection.progress:
            projection.progress["native_start_evidence"] = {
                "kind": kind,
                "native_record_ref": {"source": "acp", "sequence": seq, "sha256": sha256(raw).hexdigest(),
                                      "connection_id": projection.native.connection_id,
                                      "owner_epoch": projection.native.owner_epoch},
            }

    def _acp_receive(self, seq, raw, frame):
        projection = self._turns.get(self.current.operation_id)
        params = frame.get("params")
        method = frame.get("method")
        if self._late_close is not None and method is None:
            _, rpc, session, send = self._late_close
            result = frame.get("result")
            if (type(frame.get("id")) is int and frame["id"] == rpc and "error" not in frame
                    and isinstance(result, dict) and result.get("sessionId", session) == session):
                receipt = WriteEvidence("confirmed", send.length, "session_close_response", rpc,
                                        native_confirmed=True, source_sha256=sha256(raw).hexdigest())
                with self.state.write(task=send.ref, epoch=self.epoch) as tx:
                    tx.record_write(send.armed, receipt, lease=self.lease)
                self._late_close = None
                self.stop()
                return
        if method == "session/update":
            self.native.adapter.observe_configuration(frame, {"seq": seq})
            if isinstance(params, dict) and isinstance(update := params.get("update"), dict):
                if (not self._acp_sent and self.original is not None
                        and params.get("sessionId") == self.original.session_id
                        and isinstance(tool := update.get("toolCallId"), str) and tool):
                    if len(tool) > 512 or (tool not in self._prior_tools and len(self._prior_tools) >= 1024):
                        raise ToolError("binding_mismatch", "ACP history exceeds the tool identity budget")
                    self._prior_tools.add(tool)
                message = update.get("messageId")
                if (self.provider == "kimi" and projection and not self._acp_sent and not message
                        and projection.ref.operation_id not in self._terminal
                        and params.get("sessionId") == projection.native.session_id
                        and update.get("sessionUpdate") == "agent_message_chunk"
                        and "unassigned" not in projection.progress):
                    projection.progress["unassigned"] = {
                        "sequence": seq, "sha256": sha256(raw).hexdigest(), "connection_id": self.connection,
                    }
                    projection.summary.advance(seq)
                    projection.barrier()
                    return
                if (isinstance(message, str) and message
                        and update.get("sessionUpdate") == "agent_message_chunk"
                        and isinstance(params.get("sessionId"), str)):
                    replay_key = params["sessionId"], message
                    if not self._acp_sent:
                        if len(message) > 512 or (replay_key not in self._acp_replay_ids and len(self._acp_replay_ids) >= 1024):
                            raise ToolError("binding_mismatch", "ACP history exceeds the replay identity budget")
                        self._acp_replay_ids.add(replay_key)
                    elif replay_key in self._acp_replay_ids:
                        return
        if (projection is None or not self._acp_sent
                or projection.native.connection_id != self.connection):
            return
        native = projection.native
        if not method:
            if type(frame.get("id")) is int and frame["id"] == self._acp_rpc:
                self._acp_terminal(projection, seq, raw, frame)
            return
        if not isinstance(params, dict) or params.get("sessionId") != native.session_id:
            return
        if method == "session/update" and "id" not in frame:
            update = params.get("update")
            if isinstance(update, dict):
                self._acp_update(projection, seq, raw, update)
        elif method in _ACP_METHODS and rpc_id(frame.get("id")) and self.current.operation_id not in self._terminal:
            saved = next((item for item, _ in self._callbacks.values() if item.ref == projection.ref
                          and type(item.frame["id"]) is type(frame["id"]) and item.frame["id"] == frame["id"]), None)
            if saved is not None:
                if raw == saved.raw and (retry := self._auto_retry.pop(saved.request_id, None)) is not None:
                    self._automatic_reply(saved, *retry, retry=False)
                elif raw != saved.raw and saved.evidence_complete:
                    saved.evidence_complete = False
                    self._finish_callback(projection, frame["id"], "native_callback_conflict", retain=True)
                    self._callback_conflict(projection, "native_callback_conflict", method,
                                            {"seq": seq, "sha256": sha256(raw).hexdigest()})
                return
            capture = self._capture_acp(projection, seq, raw)
            if capture is not None:
                self._acp_started(projection, seq, raw, method)
                self._reset_answer()
                self._record_callback(projection, capture)

    def _append_answer(self, seq, fragment):
        size = len(fragment.encode("utf-8"))
        # The pipe is bounded independently from the selected answer body.
        # If this independent live witness exceeds its budget, fail attribution.
        if self._acp_answer_size + size > 8 * RECEIVE_BYTES:
            self._acp_gap = True
            return
        if self._answer_start_seq is None:
            self._answer_start_seq = seq
        self._acp_answer.write(fragment)
        self._acp_answer_size += size

    def _acp_update(self, projection, seq, raw, update):
        if projection.ref.operation_id in self._terminal:
            # ACP usage_update is context length. A late untagged update
            # cannot qualify billable usage or supply an original final.
            return
        if self.provider == "dsh" and update.get("sessionUpdate") == "usage_update":
            used, size = update.get("used"), update.get("size")
            # The receive path has already checked the original session and connection.
            # A context snapshot may contribute to progress after the native turn starts.
            if ("native_start_evidence" in projection.progress and seq > projection.summary.through_seq
                    and type(used) is int and type(size) is int and size > 0 and 0 <= used <= size < 2**63):
                projection.summary.advance(seq)
                projection.progress["stage"] = {**projection.progress.get("stage", {}),
                                                "context_usage": {"used": used, "size": size}}
                projection.publish_live()
            return
        if (update.get("sessionUpdate") == "tool_call_update"
                and update.get("toolCallId") in getattr(self, "_prior_tools", ())):
            return
        event = acp_public(update)
        if (event and event["kind"] in ("message", "tool", "plan")
                and (event["kind"] != "message" or event["text"])):
            self._acp_started(projection, seq, raw, update["sessionUpdate"])
        model = update.get("sessionUpdate") in ("agent_thought_chunk", "agent_message_chunk")
        projection.receive(seq, event, activity="model" if model else "other" if event else None)
        if event is None:
            if update.get("sessionUpdate") in ("tool_call", "tool_call_update"):
                self._lost_pre_update(ToolUpdate(seq, raw, update), projection=projection)
            return
        if event["kind"] == "message":
            self._resume_for_progress(projection)
            message = event.get("message_id")
            if self._answer_start_seq is not None and (self._answer_boundary or message != self._answer_message):
                self._answer_ambiguous = True
            self._answer_message = message
            self._answer_boundary = False
            self._append_answer(seq, event["text"])
        elif event["kind"] == "tool":
            # Retain all original visible text. A new message across a
            # tool boundary does not identify a unique final response.
            self._answer_boundary = True
            if event["state"] == "completed":
                tool_id = update.get("toolCallId")
                matching = [item for item, _ in self._callbacks.values()
                            if item.ref == projection.ref and item.tool_id == tool_id]
                if len(matching) == 1 and (sent := self._sent_callbacks.pop(matching[0].request_id, None)):
                    proof = WriteEvidence("confirmed", sent.length, "native_tool_completed", matching[0].frame["id"],
                                          native_confirmed=True, source_sha256=sha256(raw).hexdigest())
                    with self.state.write(task=sent.ref, epoch=self.epoch) as tx:
                        tx.record_write(sent.armed, proof, lease=self.lease)
            self._retain_update(projection, ToolUpdate(seq, raw, update))
            if event["state"] in ("completed", "failed", "declined"):
                projection.barrier()

    def _acp_terminal(self, projection, seq, raw, frame):
        if projection.ref.operation_id in self._terminal:
            return
        result, error = frame.get("result"), frame.get("error")
        native = projection.native
        if isinstance(result, dict) and error is None:
            if result.get("sessionId", native.session_id) != native.session_id:
                return
            stop = result.get("stopReason")
            state = _STOP.get(stop, "stopped") if isinstance(stop, str) and stop else None
        elif isinstance(error, dict) and result is None:
            if isinstance(error.get("data"), dict) and error["data"].get("sessionId", native.session_id) != native.session_id:
                return
            stop, state = "native_rpc_error", "failed"
        else:
            return
        if state is None:
            return
        projection.summary.advance(seq)
        basis = {"source": "acp", "sequence": seq, "event": "session/prompt", "native_state": stop,
                 "source_ref": {"connection_id": native.connection_id, "owner_epoch": native.owner_epoch},
                 "sha256": sha256(raw).hexdigest()}
        counts, source = None, "acp_prompt_usage"
        evidence = {"provider": self.provider, "source_sha256": basis["sha256"]}
        model = projection.model
        native_us = None
        if self.provider == "grok" and isinstance(result, dict):
            if usage := grok_prompt_usage(result):
                counts, reported, dimensions = usage
                source, model = "grok-acp", reported or model
                native_us = time.time_ns() // 1000
                evidence.update(billing_dimensions=dimensions, time_basis="acp_prompt_received")
        elif self.provider == "agy" and isinstance(result, dict):
            counts = agy_prompt_usage(result)
            native_us = time.time_ns() // 1000
            evidence["time_basis"] = "acp_prompt_received"
            if isinstance(result.get("usage"), dict):
                evidence["billing_dimensions"] = native_dimensions(result["usage"])
        if counts:
            projection.observe_usage(UsageUnit(
                projection.usage_stream, projection.ref.turn_id, "unit", source,
                "settled" if counts["total_tokens"] is not None else "partial", seq,
                native_counts(counts), evidence, ref=projection.ref, model=model, native_us=native_us,
            ))
        answer = self._acp_answer.getvalue()
        blank_answer = bool(answer) and not answer.strip()
        unresolved = any(capture.ref == projection.ref and not capture.reply_pending
                         for capture, _ in self._callbacks.values())
        warning = self.provider == "agy" and isinstance(result, dict) and endpoint_warning([answer], result)
        limit = self.provider == "agy" and isinstance(result, dict) and usage_limit_warning([answer], result)
        if limit:
            state = "failed"
            basis["reason"] = limit["reason"]
            # Mode B restricts terminal and outcome keys. Keep the duration
            # with the original ACP source evidence in both records.
            if "resets_in" in limit:
                basis["source_ref"]["resets_in"] = limit["resets_in"]
        elif isinstance(error, dict) and self.provider == "agy" and is_unsupported_model_error(error):
            basis["reason"] = "endpoint_unsupported_model"
        elif warning:
            basis["reason"] = "endpoint_warning_unverified"
        elif state == "completed" and blank_answer:
            basis["reason"] = "native_final_answer_blank"
        elif state == "completed" and not answer:
            basis["reason"] = "native_final_message_marker_unavailable"
        readable = bool(answer and not self._acp_gap and not unresolved and (not warning or limit)
                        and "unassigned" not in projection.progress)
        ambiguous = bool(answer) and (self._answer_ambiguous or self._answer_boundary)
        final = readable and not blank_answer and not ambiguous and state == "completed"
        answer_reason = (None if final else "native_final_answer_blank" if blank_answer else
                         "native_reply_not_observed_after_activity" if self._answer_boundary else
                         "multiple_native_messages" if ambiguous else "partial_native_reply")
        if state == "completed" and not final:
            basis.setdefault("reason", answer_reason)
        outcome = ("failed" if limit else "succeeded" if final else "unknown" if state == "completed" or ambiguous or
                   state == "stopped" and stop not in _STOP else "failed")
        if limit:
            answer_reason = limit["reason"]
        projection.barrier(phase=state, terminal=TerminalEvidence(state, native, basis), outcome=outcome,
                           answer=answer if readable else None, final=final, answer_reason=answer_reason,
                           answer_start_seq=self._answer_start_seq)
        self._terminal.add(projection.ref.operation_id)
        if basis.get("reason") == "endpoint_unsupported_model" and getattr(self, "_program", None):
            if cache := self.service.settings.get("agent_observations"):
                cache.record_unsupported_combination(self._program, self._settings.get("model"),
                                                     self._settings.get("reasoning_effort"))
        self._forget_turn_callbacks(projection.ref)
        self._reset_answer()
        self._acp_sent = False

    @staticmethod
    def _tool_loss_key(tool_id):
        return sha256(tool_id.encode("utf-8")).digest()[:16]

    def _mark_unidentified_pre_loss(self, projection=None):
        self._pre_evidence_lost_unidentified = True
        for capture, _ in self._callbacks.values():
            if capture.method == "session/request_permission" and (projection is None or capture.ref == projection.ref):
                capture.evidence_complete = False

    def _lost_pre_update(self, update, *, projection=None):
        tool = update.data.get("toolCallId")
        if not isinstance(tool, str) or not tool.strip():
            self._mark_unidentified_pre_loss(projection)
            return
        key = self._tool_loss_key(tool)
        if key not in self._pre_evidence_lost_tools:
            if len(self._pre_evidence_lost_tools) >= 4096:
                self._mark_unidentified_pre_loss(projection)
            else:
                self._pre_evidence_lost_tools.add(key)

    def _evict_pre_update(self, projection=None):
        # Prefer the oldest evidence for a finished tool, including its start frame.
        finished = {tool for item in self._pre_updates
                    if item.data.get("status") in ("completed", "failed", "cancelled", "declined")
                    and isinstance(tool := item.data.get("toolCallId"), str) and tool.strip()}
        index = next((i for i, item in enumerate(self._pre_updates)
                      if isinstance(tool := item.data.get("toolCallId"), str) and tool in finished), 0)
        evicted = self._pre_updates[index]
        del self._pre_updates[index]
        self._pre_bytes -= len(evicted.raw)
        self._lost_pre_update(evicted, projection=projection)

    def _retain_update(self, projection, update):
        matching = [(capture, review) for capture, review in self._callbacks.values()
                    if capture.ref == projection.ref and capture.method == "session/request_permission"
                    and capture.tool_id == update.data.get("toolCallId")
                    and not capture.reply_pending]
        if matching:
            for capture, prior in matching:
                if not capture.evidence_complete:
                    continue
                if self._callback_bytes + len(update.raw) > RECEIVE_BYTES or (
                    len(capture.updates) + 2 > RECEIVE_ITEMS
                ):
                    capture.evidence_complete = False
                    if prior is not None:
                        # Qualify the new frontier even when its revised
                        # scope is too big to keep in the live review.
                        def invalidate(tx, _summary):
                            if len(update.raw) <= RECEIVE_BYTES:
                                tx.record_interaction(
                                    projection.ref, part="update", body=update.raw, seq=update.seq,
                                    generation=prior.generation, conn=projection.native.connection_id,
                                    request_id=prior.request_id, part_key=f"receive:{update.seq}",
                                    binding={"kind": capture.kind, "tool_call_id": capture.tool_id},
                                )
                            tx.resolve_interaction(projection.ref, prior.request_id, prior.generation,
                                                   state="unobservable", reason="native_callback_scope_unavailable",
                                                   lease=self.lease)

                        projection.barrier(command=invalidate)
                        if self._paused_request == prior.request_id:
                            self._paused_request = None
                    continue
                capture.updates.append(update)
                self._callback_bytes += len(update.raw)
                self._record_callback(projection, capture, update=True)
            return
        if len(update.raw) > RECEIVE_BYTES:
            self._lost_pre_update(update, projection=projection)
            return
        if self.provider == "kimi" and self._pre_updates and self._extends_bash_display(self._pre_updates[-1], update):
            self._pre_bytes -= len(self._pre_updates.pop().raw)
        while self._pre_updates and (self._pre_bytes + len(update.raw) > RECEIVE_BYTES
                                     or len(self._pre_updates) >= RECEIVE_ITEMS):
            self._evict_pre_update(projection)
        self._pre_updates.append(update)
        self._pre_bytes += len(update.raw)

    @staticmethod
    def _extends_bash_display(previous, update):
        # A strict cumulative display replaces only its adjacent prefix for
        # the same tool. Keep the standalone tool/start and any changed scope.
        from chancery.permissions.review import _one_text

        old, new = previous.data, update.data
        allowed = {"sessionUpdate", "toolCallId", "title", "kind", "status", "content"}
        if (old.get("sessionUpdate") != "tool_call_update" or new.get("sessionUpdate") != "tool_call_update"
                or set(old) != set(new) or set(old) - allowed
                or old.get("title", "Bash") != "Bash" or old.get("kind", "execute") != "execute"
                or not old.get("toolCallId")
                or any(old[key] != new[key] for key in old.keys() - {"content"})):
            return False
        before, after = _one_text(old.get("content")), _one_text(new.get("content"))
        return before is not None and after is not None and after.startswith(before)

    def _capture_acp(self, projection, seq, raw):
        frame = callback_frame(raw)
        tool = frame["params"].get("toolCall")
        method = frame["method"]
        if method == "session/request_permission" and (not isinstance(tool, dict)
                or not isinstance(tool.get("toolCallId"), str) or not tool["toolCallId"]):
            raise ValueError("Native permission has no original tool identity")
        kind = "question" if method == "elicitation/create" or (
            self.provider == "kimi" and tool.get("title") == "AskUserQuestion") else "permission"
        capture = CallbackCapture(projection.ref, projection.native, seq, raw, frame, self.workspace,
                                  kind=kind, evidence_complete=native_callback_envelope(frame, self.provider))
        if method == "session/request_permission":
            if (self._pre_evidence_lost_unidentified
                    or self._tool_loss_key(capture.tool_id) in self._pre_evidence_lost_tools):
                capture.evidence_complete = False
            capture.updates = [item for item in self._pre_updates if item.data.get("toolCallId") == capture.tool_id]
            for item in capture.updates:
                self._pre_updates.remove(item)
                self._pre_bytes -= len(item.raw)
        if sum(len(item.raw) for item in capture.updates) + len(raw) + self._callback_bytes > RECEIVE_BYTES:
            capture.evidence_complete = False
            capture.updates = []
        return capture

    def _automatic_permission_policy(self, capture):
        mode = self.native.adapter.permission
        if self.provider == "dsh":
            return mode
        if self.provider == "agy" and mode != "native":
            return automatic_callback_policy(capture.params, self.workspace)[0] if mode == "auto-approve" else "reject"
        return None

    def _record_callback(self, projection, capture, *, update=False):
        if len(self._callbacks) >= RECEIVE_ITEMS and capture.request_id not in self._callbacks:
            raise ValueError("Original native callbacks exceeded the pending request limit")
        if not update and capture.request_id in self._callbacks:
            old, _ = self._callbacks[capture.request_id]
            if old.raw == capture.raw:
                return
            old.evidence_complete = False
            if not old.reply_pending:
                projection.barrier(command=lambda tx, _: tx.resume_capacity(
                    projection.ref, lease=self.lease, reason="native_callback_conflict"))
            raise ValueError("Native callback replay disagrees with its original bytes")

        occupied = len(capture.raw) + sum(len(item.raw) for item in capture.updates)
        retain_live = update or self._callback_bytes + occupied <= RECEIVE_BYTES
        if not retain_live:
            capture.evidence_complete = False
        automatic = None
        can_block = capture.evidence_complete and not self.stopping.is_set()
        if capture.codex is not None:
            can_block = can_block and self.native.blocking_callback_live(projection.native.native_turn_id,
                                                                        capture.frame["id"])
        elif capture.kind == "permission":
            automatic = self._automatic_permission_policy(capture)
        pause = False

        def record(tx, summary):
            nonlocal pause
            review = capture.record(tx)
            if review is not None:
                summary.add(capture.seq if not update else review.latest_frontier,
                            {"kind": "permission", "request_id": capture.request_id, "sha256": review.source_sha})
            else:
                summary.end_message()
            if (not update and review is not None and can_block and automatic is None and self._paused_request is None
                    and not self._has_pending_control(tx, projection)):
                pause = tx.pause_capacity(projection.ref, capture.request_id, review.generation,
                                          lease=self.lease, kind=capture.kind)
            generation = review.generation if review is not None else 1
            revision = f"{capture.request_id}:{generation}"
            if update and review is not None:
                revision += f":{review.source_sha}"
            if automatic is None:
                self.state.notification_store.publish_event(tx, projection.ref, "needs_interaction", revision,
                                                            {"request_id": capture.request_id, "generation": generation})
            return review

        projection.summary.advance(capture.seq)
        review = projection.barrier(phase="waiting_for_user" if capture.kind == "question" else "waiting_for_approval",
                                    command=record)
        if retain_live:
            self._callbacks[capture.request_id] = capture, review
            if review is None and capture.evidence_complete and capture.codex is None:
                self._retry_reviews_at = time.monotonic() + .25
            if not update:
                self._callback_bytes += occupied
        if pause:
            self._paused_request = capture.request_id
        if not update and review is not None and capture.evidence_complete and automatic is not None:
            result, diagnostic = automatic_permission(capture.params, automatic)
            # One-shot allow uses the same native evidence check as a user reply.
            selected = result["outcome"].get("optionId")
            if diagnostic is not None and self.provider == "dsh":
                # Never invent an approval option. Bind cancellation to the same
                # request and verify its frontier again at the write barrier.
                self.respond(capture.request_id, _cancel_review=review)
                self._fault("native_permission_option_unavailable")
            elif diagnostic is None and selected is not None:
                self._automatic_reply(capture, review, selected, retry=True)

    def _automatic_reply(self, capture, review, selected, *, retry):
        try:
            self.respond(capture.request_id, _automatic_review=review,
                         option_id=selected, review_sha256=review.review_sha,
                         source_snapshot_sha256=review.source_sha)
        except NativeError as exc:
            if retry and self.provider == "dsh" and exc.write_status == "not_written" and not capture.reply_pending:
                self._auto_retry[capture.request_id] = review, selected
                return
            raise
        except ToolError:
            pass

    def _has_pending_control(self, tx, projection):
        if self.provider == "codex" and any(capture.reply_pending for capture, _ in self._callbacks.values()):
            return True
        return tx._db.execute("""
            SELECT 1 FROM action a JOIN operation o ON o.id=a.op WHERE o.operation_id=? AND (
                a.phase IN ('intent','attempting','unknown') AND a.kind IN ('reply','cancel','close','steer')
                OR a.phase='sent' AND a.kind IN ('cancel','close','steer')
            ) LIMIT 1
        """, (projection.ref.operation_id,)).fetchone() is not None

    def respond(self, request_id, audit=None, *, _cancel_review=None, _automatic_review=None, **args):
        if isinstance(self.native, ACPConnection):
            self.native.drain()
        elif isinstance(self.native, _CodexModeB):
            self.native.drain_received()
        saved = self._callbacks.get(request_id)
        if saved is None or saved[0].ref != self.current or self.current.operation_id in self._terminal:
            raise ToolError("binding_mismatch", "The original callback is no longer active", request_id=request_id)
        capture, review = saved
        if _automatic_review is not None:
            policy = self._automatic_permission_policy(capture)
            result, diagnostic = automatic_permission(capture.params, policy)
            if (self.provider not in ("dsh", "agy") or not capture.evidence_complete or review != _automatic_review
                    or diagnostic or result["outcome"].get("optionId") != args.get("option_id")):
                raise ToolError("permission_changed", "Original automatic permission changed before reply")
        elif _cancel_review is None:
            result = capture.reply(review, **args)
        else:
            if self.provider != "dsh" or review != _cancel_review or not capture.evidence_complete:
                raise ToolError("permission_changed", "Original DSH permission changed before cancellation")
            result = {"outcome": {"outcome": "cancelled"}}
        if capture.reply_pending:
            raise ToolError("action_already_recorded", "The original callback already has a reply attempt",
                            request_id=request_id)
        send = _Send(capture.ref, "reply", request_id, audit=audit, review=review)
        try:
            if isinstance(self.native, _CodexModeB):
                native_request = next((req.identity for req in self.native._requests.values()
                                       if req.identity["rpc_id"] == capture.frame["id"]), None)
                if native_request is None:
                    raise ToolError("binding_mismatch", "The original Codex callback is no longer open")
                binding = CodexBinding(self.task_id, capture.ref.operation_id, capture.ref.turn_id, uuid4().hex, 1)
                self._sends[binding.action_id] = send
                try:
                    self.native.respond(binding, native_request, option_id=args.get("option_id"),
                                        action=args.get("action", "accept"), content=args.get("content"),
                                        scope_sha256=capture.codex.scope_sha256)
                except CodexError as exc:
                    raise self._deferred_codex_receipt(send, exc)
                finally:
                    if not send.pending_receipt:
                        self._sends.pop(binding.action_id, None)
            else:
                try:
                    self._send_acp(send, encode({"jsonrpc": "2.0", "id": capture.frame["id"], "result": result}))
                except NativeError:
                    if send.armed is None or send.armed.phase != "unknown":
                        raise
                except (ToolError, ModeBError) as exc:
                    if send.armed is None:
                        if capture.kind == "permission" and exc.code == "stale":
                            raise ToolError("permission_changed", str(exc), **identity(capture.ref),
                                            request_id=request_id, write_status="not_written") from exc
                        raise
                    code = exc.code if isinstance(exc, ToolError) or audit is None else (
                        "permission_changed" if capture.kind == "permission" else "binding_mismatch")
                    raise ToolError(code, str(exc), **identity(capture.ref), request_id=request_id,
                                    action_id=send.armed.action_id, write_status="not_written",
                                    delivery={"state": send.armed.phase, "attempt_no": send.armed.attempt}) from exc
        finally:
            if send.armed is not None:
                capture.reply_pending = send.armed.phase != "not_sent"
                if self.provider != "codex" and send.armed.phase == "sent":
                    self._sent_callbacks[request_id] = send
                if self._paused_request == request_id:
                    self._paused_request = None
        projection = self._turns[capture.ref.operation_id]
        projection.barrier(phase="running")
        if self.provider == "dsh" and send.armed.phase == "unknown":
            self._fault("native_callback_send_unknown")
            self.stop()
        return {**identity(capture.ref), "request_id": request_id, "action_id": send.armed.action_id,
                "write_status": "unknown" if send.armed.phase == "unknown" else "written",
                "write_status_scope": "business_action", "delivery": {"state": send.armed.phase,
                                                                       "attempt_no": send.armed.attempt}}

    def steer(self, ref, key, digest, instruction, audit):
        with self.state.read() as db:
            saved = self.service.steer_receipt(db, ref.task_id, key, digest, replayed=True)
            row = select_operation(db, ref.task_id)
            ds.require_attached(row)
            plan = ds.saved_plan(row)
        if saved is not None:
            return saved
        if (ref != self.current or not isinstance(self.native, _CodexModeB) or self.original is None
                or not isinstance(native_turn := self.original.native_turn_id, str)):
            raise ToolError("turn_not_active", "No active Codex writer is verified for this turn")
        self.native.drain_received()
        client_id = uuid4().hex
        action_ref = uuid4().hex
        binding = CodexBinding(ref.task_id, ref.operation_id, ref.turn_id, action_ref, 1, steer_id=action_ref)
        send = _Send(ref, "steer", key, audit=audit, fingerprint=digest, steer_target=(native_turn, client_id))
        send.message_plan = plan
        instruction = ds.render_message(instruction, plan)
        self._sends[action_ref] = send
        basis = None
        try:
            result = self.native.steer(binding, native_turn, client_id, instruction)
            if result.get("turnId") == native_turn:
                basis = "steer_accepted"
        except CodexError as exc:
            if send.armed is None:
                raise
            if exc.code == "native_receipt_unavailable":
                raise self._deferred_codex_receipt(send, exc)
            if exc.code == "native_rpc_error" and _steer_rejected(exc.raw_error, native_turn):
                basis = "steer_rejected"
        finally:
            if not send.pending_receipt:
                self._sends.pop(action_ref, None)
        if basis is not None and send.armed is not None and send.steer_ack_ref:
            rpc, ack_sha = send.steer_ack_ref
            with self.state.write(task=ref, epoch=self.epoch) as tx:
                tx.confirm_codex_steer_reply(ref, self.original, rpc, basis, ack_sha, lease=self.lease)
        with self.state.read() as db:
            receipt = self.service.steer_receipt(db, ref.task_id, key, digest, replayed=False)
        if receipt["state"] == "send_unknown":
            self.native.queue_steer_history(native_turn)
        return receipt

    def cancel_codex(self, ref, audit):
        self.verify_owner()
        projection = self._turns.get(ref.operation_id)
        if (projection is None or projection.ref != self.current or ref.task_id != self.task_id
                or ref.turn_id not in (None, projection.ref.turn_id)
                or not isinstance(self.native, _CodexModeB) or projection.native != self.original
                or (projection.native.connection_id, projection.native.owner_epoch) != (self.connection, self.epoch)):
            raise ToolError("binding_mismatch", "There is no original Codex writer for this prompt", **identity(ref))
        ref = projection.ref
        if not self._codex_poll_disabled:
            try:
                self.native.drain_received()
            except NativeError as exc:
                self._disable_codex_poll(exc)
        if ref.operation_id in self._terminal:
            return True
        if self.native.writable and self.original.native_turn_id is not None:
            with self.state.read() as db:
                previous = codex_cancel_action(db, ref)
            if previous is not None:
                return True
            try:
                self.control("cancel", audit)
                return False
            except CodexError as exc:
                if ref.operation_id in self._terminal:
                    return False
                if self.native.writable and exc.code != "native_received_prefix_pending":
                    raise
        return self._stop_codex_writer(projection, audit)

    def _stop_codex_writer(self, projection, audit):
        ref = projection.ref
        with self.state.write(task=ref, epoch=self.epoch) as tx:
            ds.require_attached(select_operation(tx._db, ref.task_id))
            call = self.service.action_audit(tx, audit, ref)
            action = tx.begin_action(ref, "cancel", _STOP_WRITER, fingerprint(identity(ref) | {"command": _STOP_WRITER}),
                                     lease=self.lease, intent={"command": _STOP_WRITER}, invocation_id=call)
            attempt = action.attempt + 1 if action.phase == "not_sent" else None
            armed = tx.arm(action, lease=self.lease, attempt=attempt)
            action = armed.action
        native = self.native
        transport = native._server.transport
        native._damaged = True
        # Release receive backpressure so the reader can still witness EOF.
        native._server.stop_receiving()
        sent = armed.may_send and transport.signal_original_writer()
        deadline = time.monotonic() + (1.0 if sent else 0)
        while not (exited := transport.original_writer_exited()) and time.monotonic() < deadline:
            if self._codex_poll_disabled or native._eof:
                time.sleep(.01)
            else:
                try:
                    native._pump(.01)
                except NativeError as exc:
                    self._disable_codex_poll(exc)
        if exited and not self._codex_poll_disabled:
            try:
                native.drain_received()
            except NativeError as exc:
                self._disable_codex_poll(exc)
        if ref.operation_id in self._terminal or exited:
            basis = "original_native_process_exit" if exited else "native_terminal"
            self._stage_codex_observation(projection)

            def settle(tx, _summary):
                tx.record_write(action, WriteEvidence("confirmed", None, basis, native_confirmed=True), lease=self.lease)
                if ref.operation_id not in self._terminal:
                    record_codex_writer_exit(tx, ref, projection.native, {
                        "source": "process", "event": basis, "native_state": "interrupted",
                        "reason": self._local_fault or "native_writer_unavailable",
                        "source_ref": {"connection_id": self.connection, "action_id": action.action_id},
                    })
                    if not tx.has_turn_usage(ref):
                        tx.apply_usage(pending_usage(ref, projection.usage_stream, state="unknown",
                                                     reason="native_usage_unavailable"))

            if ref.operation_id in self._terminal:
                projection.barrier(command=settle)
            else:
                projection.barrier(phase="cancelled", reason=self._local_fault, command=settle)
                self._terminal.add(ref.operation_id)
                self._forget_turn_callbacks(ref)
            if exited:
                self.retire_when_idle.set()
                if self._codex_pending_answer != ref.operation_id:
                    self.stop()
        elif armed.may_send:
            evidence = WriteEvidence("unknown" if sent else "not_sent", None if sent else 0,
                                     "native_process_exit_unverified" if sent else "native_writer_identity_unverified",
                                     zero_effect=not sent)
            with self.state.write(task=ref, epoch=self.epoch) as tx:
                tx.record_write(action, evidence, lease=self.lease)
        return not armed.may_send

    def _flush_dsh_usage_before_close(self):
        """Best-effort synchronous DSH native log collection before session/close archives the session."""
        from chancery.usage.modeb import collect_original

        logger = logging.getLogger(__name__)
        try:
            with self.state.read() as db:
                due = db.execute("""
                    SELECT t.task_id, o.operation_id, o.provider, b.turn_id, l.stream
                    FROM usage_ledger l
                    JOIN operation o ON o.id = l.op
                    JOIN turn b ON b.op = o.id
                    JOIN task t ON t.id = o.task
                    WHERE t.task_id = ? AND o.provider = 'dsh'
                      AND l.kind = 'scan' AND l.state IN ('pending', 'partial')
                      AND l.next_due_us IS NOT NULL
                    ORDER BY l.id
                """, (self.task_id,)).fetchall()
        except Exception:
            logger.debug("Pre-close DSH usage query failed for %s", self.task_id, exc_info=True)
            return
        now_us = time.time_ns() // 1000
        for row in due:
            try:
                lease = None
                for attempt in range(10):
                    lease = self.state.leases.try_acquire("host", f"usage:{row['stream']}")
                    if lease is not None or attempt == 9:
                        break
                    time.sleep(0.05)
                if lease is None:
                    logger.debug("Pre-close DSH usage flush skipped due to lease contention on %s", row["stream"])
                    continue
                with lease:
                    collect_original(self.state, row, now_us=now_us)
            except Exception:
                logger.debug("Pre-close DSH usage flush failed for %s", row["operation_id"], exc_info=True)
                continue

    def control(self, kind, audit=None):
        ref = self.current
        if kind == "cancel" and ref.operation_id in self._terminal:
            raise ToolError("task_not_active", "The original turn is no longer active", task_id=self.task_id)
        send = _Send(ref, kind, kind, audit=audit)
        if kind == "close":
            with self.state.read() as db:
                row = select_operation(db, self.task_id)
                if ref_for(row) != ref:
                    raise ToolError("binding_mismatch", "Close no longer targets the original operation")
                if replay := self.service.close_replay(db, row, audit):
                    if self.native is None:
                        self.stop()
                    return replay
                effect = ds.session_link(row).close_effect()
            if not effect["archive_native_session"]:
                return self.service._close_local(self.task_id, audit)
        if kind == "close" and self.provider not in ("dsh", "grok"):
            raise ToolError("unsupported_provider", "This Provider does not expose a native session close")
        if self.native is None and kind == "close" and self.original is not None:
            settings = self.service.native_settings(self.provider, self._settings)
            settings.update(worker_task_id=self.task_id, worker_delegation=self.delegation)
            self.native = ACPConnection(self.provider, self.workspace, settings, self._acp_receive, self.verify_owner,
                                        original=self.original, send_rpc=self._acp_setup_send)
            self._cold_close = True
            self.native.transport.launch_guard = self._launch_guard
            self.native.write_guard = self._first_write_guard
            self.native.open(configure=False)
        if self.native is None or (ref.turn_id is None and kind != "close"):
            raise ToolError("owner_unavailable", "There is no live original native connection")
        if kind == "close":
            if self.provider == "dsh":
                self._flush_dsh_usage_before_close()
            ident = self.native.next_rpc()
            session = self.original.session_id
            receipt = self._close_acp(send, session, ident)
            with self.state.write(task=ref, epoch=self.epoch) as tx:
                send.armed = tx.record_write(send.armed, receipt, lease=self.lease)
                in_flight = resolve_ref(tx._db, ref).active
            confirmed = send.armed.phase == "confirmed"
            if receipt.basis == "native_rpc_timeout":
                if self.provider == "grok":
                    # Disk cleanup was already attempted. Retire the writer even
                    # if the prompt never returns, keeping the close unconfirmed.
                    self.stop()
                else:
                    self._late_close = time.monotonic() + 5, ident, session, send
            elif confirmed or not in_flight:
                self.stop()
            return {**identity(ref), "action_id": send.armed.action_id, "write_status": "written",
                    "write_status_scope": "business_action", "native_session_closed": confirmed,
                    **({"session_cleanup": receipt.session_cleanup} if receipt.session_cleanup else {}),
                    "close_effect": effect, "task_closed": True, "native_close": "closed" if confirmed else "unconfirmed",
                    "delivery": {"state": send.armed.phase, "attempt_no": send.armed.attempt}, "replayed": False}
        elif isinstance(self.native, _CodexModeB):
            binding = CodexBinding(self.task_id, ref.operation_id, ref.turn_id, uuid4().hex, 1)
            self._sends[binding.action_id] = send
            try:
                self.native.interrupt(binding, self.original.native_turn_id)
            except CodexError as exc:
                raise self._deferred_codex_receipt(send, exc)
            finally:
                if not send.pending_receipt:
                    self._sends.pop(binding.action_id, None)
        else:
            try:
                self._send_acp(send, encode(self.native.message("session/cancel", {"sessionId": self.original.session_id})))
            except (ModeBError, ToolError):
                if send.armed is None or send.armed.phase != "not_sent" or ref.operation_id not in self._terminal:
                    raise
                return {**identity(ref), "action_id": send.armed.action_id, "write_status": "not_written",
                        "write_status_scope": "business_action", "native_session_closed": False,
                        "cancel_requested": False, "native_stop_confirmed": False,
                        "delivery": {"state": send.armed.phase, "attempt_no": send.armed.attempt}}
        return {**identity(ref), "action_id": send.armed.action_id, "write_status": "written",
                "write_status_scope": "business_action", "native_session_closed": False,
                "cancel_requested": True, "native_stop_confirmed": False}
