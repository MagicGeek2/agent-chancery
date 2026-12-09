"""Drive one leased Mode B task through the existing native transports."""

from collections import deque
from concurrent.futures import Future
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from hashlib import sha256
from io import StringIO
from queue import Empty, Full, Queue
import sqlite3
from threading import Event, Lock, Thread
import time
from uuid import UUID, uuid4

from chancery.common import ToolError, rpc_id
from chancery.native import NativeError, encode
from chancery.native.agy import is_unsupported_model_error
from chancery.native.codex.connection import CodexError
from chancery.native.codex.history import text_id
from chancery.native.modeb import ACPConnection, RECEIVE_BYTES, RECEIVE_ITEMS
from chancery.permissions.modeb import CallbackCapture, ToolUpdate, callback_frame
from chancery.permissions.source import native_callback_envelope, source_text
from chancery.state import StateError
from chancery.state.modeb_projection import TurnProjection, identity, tool_error
from chancery.state.modeb_store import (
    ModeBError, NativeBinding, TerminalEvidence, UsageUnit, WriteEvidence, steer_actions, steer_state,
)
from chancery.state.modeb_usage import codex_counts, native_counts, pending_usage
from chancery.state.transcript import acp_public, codex_public
from chancery.usage.native import agy_prompt_usage

from .codex import CodexBinding, CodexDriver, ReceiveStopped
from .records import CODEX_ANSWER_POLL_REASONS


_STORAGE = (OSError, sqlite3.Error, StateError)
_STOP = {"end_turn": "completed", "cancelled": "cancelled", "canceled": "cancelled",
         "max_tokens": "stopped", "max_turn_requests": "stopped", "refusal": "failed"}
_ACP_METHODS = {"session/request_permission", "elicitation/create"}
_ATTACH_METHODS = {"thread/start", "thread/resume", "session/new", "session/load", "session/resume"}
_CONFIGURE_METHODS = {"thread/settings/update", "session/set_config_option", "session/set_mode"}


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


class _CodexModeB(CodexDriver):
    def __init__(self, owner, **options):
        self.owner = owner
        self._pending_frames, self._pending_bytes = 0, 0
        super().__init__(
            workspace=owner.workspace, connection_id=owner.connection, owner_epoch=owner.epoch,
            record=owner.codex_record, emit=owner.codex_event, owner_guard=owner.codex_guard,
            prepare_prompt=lambda *_: None, prepare_callback_error=self._prepare_error,
            reply_attempted=owner.codex_reply_attempted, authorize_write=owner.codex_authorize,
            observe_write=owner.codex_write_receipt,
            steer_states=owner.codex_steer_states,
            receive_limits=(RECEIVE_ITEMS, RECEIVE_BYTES), managed_turns=True, **options,
        )

    def _prepare_error(self, _event):
        # An unbound callback cannot acquire a reply authorization.
        return None

    def _capture_verified_callback(self, packet, callback, turn, arrival_ref, scope_ref):
        ref = super()._capture_verified_callback(packet, callback, turn, arrival_ref, scope_ref)
        return {**ref, "raw": packet.raw}

    def _turn_notification(self, method, params, turn, ref):
        item = params.get("item")
        if (method in ("item/started", "item/completed") and isinstance(item, dict)
                and item.get("type") == "userMessage"):
            self.owner.codex_steer_item(turn.binding, item.get("clientId"), item.get("id"), ref)
        self.owner.codex_progress(method, params, turn.binding.operation_id, ref)
        return super()._turn_notification(method, params, turn, ref)

    def _route(self, packet):
        # Before turn/start is acknowledged, the parent's early claims hold
        # receive packets outside the transport credit queue.
        if not self._early:
            self._pending_frames = self._pending_bytes = 0
        result = super()._route(packet)
        if self._early and not self._operations.get(self.owner.pending_operation):
            self._pending_frames += 1
            self._pending_bytes += packet.size
            if self._pending_frames > RECEIVE_ITEMS or self._pending_bytes > RECEIVE_BYTES:
                self._damaged = True
                raise NativeError("Unbound Codex input exceeded the receive budget", origin="native_receive")
        return result

    def _receive_diagnostic(self, code, sequences, **details):
        if details.get("disposition") or code == "native_receive_persistence_busy":
            self._receive_gap = True
        if details.get("disposition"):
            for seq in sequences:
                self._server.finish_receive(seq)

    def _flush_ignored_receives(self, *, force=False):
        for seq in self._ignored_receives:
            self._server.finish_receive(seq)
        self._ignored_receives.clear()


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
        self.stopping = Event()
        self.retire_when_idle = Event()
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
        self._acp_answer = StringIO()
        self._acp_answer_size = 0
        self._answer_start_seq = None
        self._acp_gap = False
        self._pre_updates = deque()
        self._pre_bytes = 0
        self._pre_evidence_lost = False
        self._codex_commentary = {}
        self._codex_unmetered = set()
        self._codex_pending_answer = None
        self._local_fault = None
        self._terminal = set()
        self._settings = {}
        self._effective_configuration = None
        self.nested_delegation = "allow"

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
            self.native.stop_receiving(time.monotonic() + 1)
            self.native.wake_receiver()

    def join_after_stop(self, timeout):
        self._thread.join(timeout)

    def live(self, ref):
        projection = self._turns.get(ref.operation_id)
        if projection is not None and projection.ref == ref:
            return projection.live() or {"epoch": self.epoch, "through_seq": 0, "progress": {}}
        return None

    def _run(self):
        try:
            while not self.stopping.is_set():
                try:
                    function, future = self.jobs.get(timeout=.05 if self.native is None else 0)
                except Empty:
                    if ((isinstance(self.native, ACPConnection) or self.retire_when_idle.is_set())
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
            with self._job_gate:
                self.stopping.set()
            with suppress(*_STORAGE, NativeError, ReceiveStopped):
                if self.native is not None:
                    self.native.shutdown()
            if (pending := self._codex_pending_answer) is not None:
                with suppress(*_STORAGE, ValueError):
                    self._finish_codex_answer(self._turns[pending],
                                              reason=self._local_fault or "native_observation_stopped")
            try:
                self.lease.close()
            finally:
                try:
                    self.claim.close()
                finally:
                    self.service.released(self)
                    self._acp_answer.close()
                    while not self.jobs.empty():
                        _, future = self.jobs.get_nowait()
                        if not future.done():
                            future.set_exception(ToolError("owner_unavailable", "Original controller stopped"))

    def _poll(self):
        if isinstance(self.native, _CodexModeB):
            self.native.poll(.05, interrupt=lambda: self.stopping.is_set() or not self.jobs.empty())
            if self.native._eof:
                raise NativeError("Original Codex connection was closed", origin="native_connection_lost")
        else:
            self.native.poll(.05)
        if (projection := self._turns.get(self.current.operation_id)) is not None:
            projection.publish_live()

    def _fault(self, reason):
        if self._local_fault is not None:
            return
        self._local_fault = reason
        projection = self._turns.get(self.current.operation_id)
        if projection is not None and self.current.operation_id not in self._terminal:
            with suppress(*_STORAGE, ValueError):
                projection.barrier(phase="interrupted", reason=reason, outcome="unknown")
        self.service.changed()

    @contextmanager
    def codex_guard(self, _binding):
        self.verify_owner()
        yield

    def verify_owner(self):
        if self.stopping.is_set():
            raise ToolError("owner_unavailable", "The original native controller stopped")
        self.lease.verify()
        with self.state.read() as db:
            row = db.execute("SELECT owner_epoch,owner_id FROM task WHERE task_id=?", (self.task_id,)).fetchone()
            if row is None or (row["owner_epoch"], row["owner_id"]) != (self.epoch, self.lease.owner_id):
                raise ToolError("stale", "The original native owner changed")

    def _arm(self, send, raw, method=None, rpc=None):
        if send.kind in ("prompt", "reply", "steer"):
            self.service.check_effective(self.provider, self._settings, self._effective_configuration)
        wire_sha = sha256(raw).hexdigest()
        if send.armed is not None:
            if send.wire_sha != wire_sha:
                raise ToolError("conflict", "The armed send bytes changed before the first write")
            with self.state.write(task=send.ref, epoch=self.epoch) as tx:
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
        with self.state.write(task=target, epoch=self.epoch) as tx:
            if native is not None:
                target = tx.bind_turn(target, native, self._start_config, lease=self.lease)
            call = self.service.action_audit(tx, send.audit, target)
            if send.review is not None:
                action = tx.begin_reply(send.review, raw, lease=self.lease, invocation_id=call)
            else:
                action = tx.begin_action(target, send.kind, send.scope, send.fingerprint or intent["payload_sha256"],
                                         lease=self.lease, intent=intent, invocation_id=call)
            armed = tx.arm(action, lease=self.lease)
            if not armed.may_send:
                raise ToolError("send_unconfirmed" if action.phase in ("attempting", "unknown") else "action_already_recorded",
                                "This action already has a durable attempt", action_id=action.action_id)
        send.ref, send.armed, send.length, send.wire_sha = target, armed.action, len(raw), wire_sha
        if native is not None:
            self._track_turn(target, native)

    def _write_receipt(self, send, status, *, rpc=None, reason="native_transport"):
        if send is None or send.armed is None:
            return None
        phase = {"written": "sent", "not_written": "not_sent", "unknown": "unknown"}[status]
        evidence = WriteEvidence(phase, send.length if phase == "sent" else 0 if phase == "not_sent" else None,
                                 reason, native_id=rpc, zero_effect=phase == "not_sent")
        with self.state.write(task=send.ref, epoch=self.epoch) as tx:
            send.armed = tx.record_write(send.armed, evidence, lease=self.lease)
            if send.kind == "prompt" and phase == "not_sent":
                tx.release_capacity(send.ref, basis="not_sent")
                tx.record_outcome(send.ref, "failed", {"source": "transport", "reason": reason})
        return send.armed

    def _send_acp(self, send, raw, *, method=None, rpc=None):
        try:
            self.native.send(raw, authorize=lambda: self._arm(send, raw, method, rpc))
        except NativeError as exc:
            self._write_receipt(send, exc.write_status if exc.write_status in ("not_written", "unknown") else "unknown")
            raise
        except (ModeBError, ToolError) as exc:
            # Qualification can fail again after a zero-byte pipe attempt.
            self._write_receipt(send, "not_written", reason=exc.code)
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

    def _not_sent(self, ref, reason, audit):
        # Startup failed before a prompt send was armed. This proof is scoped
        # to the admitted operation and does not imply the session never opened.
        with self.state.write(task=ref, epoch=self.epoch) as tx:
            call = self.service.action_audit(tx, audit, ref)
            tx.fail_unarmed_prompt(ref, reason, lease=self.lease, invocation_id=call)

    def _config_evidence(self, operation, fields, source):
        observed_us = time.time_ns() // 1000
        return {name: {"value": value, "level": "server_reported", "source": source,
                       "observed_us": observed_us,
                       "native_ref": {"operation_id": operation, "connection_id": self.connection}}
                for name, value in fields.items() if value is not None}

    def _bind(self, ref, native, config):
        with self.state.write(task=ref, epoch=self.epoch) as tx:
            ref = tx.bind_turn(ref, native, config, lease=self.lease)
        return self._track_turn(ref, native)

    def _track_turn(self, ref, native):
        native = replace(native, turn_id=ref.turn_id)
        projection = TurnProjection(self.state, ref, native, clock=self.service.clock, changed=self.service.changed)
        self._turns[ref.operation_id] = projection
        self.current, self.original = ref, native
        return projection

    def begin(self, ref, prompt, context, selection, audit):
        self.current, self.pending_operation = ref, ref.operation_id
        send = _Send(ref, "prompt", "prompt", audit=audit)
        try:
            self._settings = resolved = selection["settings"]["resolved"]
            settings = self.service.native_settings(self.provider, resolved)
            prompt_seq = 1 if self.original is None else self.original.prompt_seq + 1
            if self.provider == "codex":
                self._begin_codex(ref, prompt, context, settings, selection, prompt_seq, send)
            else:
                self._begin_acp(ref, prompt, settings, selection, prompt_seq, send)
        except Exception as exc:
            reason = getattr(exc, "code", None) or getattr(exc, "origin", None) or "native_start_failed"
            if send.armed is None:
                with suppress(*_STORAGE):
                    self._not_sent(self.current, reason, audit)
            elif send.armed.phase != "not_sent":
                self._fault(reason)
            self.stop()
        finally:
            self.pending_operation = None

    def _begin_acp(self, ref, prompt, settings, selection, prompt_seq, send):
        # A fresh ACP receive window on followup cannot attribute delayed
        # untagged chunks from the superseded prompt to the new turn.
        if self.native is not None:
            self.native.shutdown()
        self.connection = uuid4().hex
        self._acp_sent = False
        self._pre_updates.clear()
        self._pre_bytes = 0
        self._pre_evidence_lost = False
        self._callbacks.clear()
        self._callback_bytes = 0
        self._paused_request = None
        self.native = ACPConnection(self.provider, self.workspace, settings, self._acp_receive,
                                    self.verify_owner, original=self.original, send_rpc=self._acp_setup_send)
        config = self.native.open()
        ident = self.native.next_rpc()
        self._acp_rpc = ident
        self._reset_answer()
        self._acp_gap = False
        native = NativeBinding(self.native.adapter.home_ref, self.native.adapter.session_id, self.connection,
                               self.epoch, prompt_seq, f"acp-prompt:{self.connection}:{ident}",
                               prompt_rpc_id=ident, basis=self.native.adapter.session_start_method)
        self._effective_configuration = config
        self.service.check_effective(self.provider, self._settings, config)
        effective = {"model": config.get("effective_model"), "reasoning_effort": config.get("effective_reasoning_effort"),
                     "mode": config.get("mode"), "permission_policy": config.get("permission_policy")}
        self._bind(ref, native, {"requested": selection["settings"],
                                 "effective": self._config_evidence(ref.operation_id, effective, "acp_config_readback")})
        send.ref = self.current
        self.native.adapter.verify_configuration()
        msg = self.native.message("session/prompt", {
            "sessionId": native.session_id, "prompt": [{"type": "text", "text": prompt}],
        }, ident)
        self._send_acp(send, encode(msg), method="session/prompt", rpc=ident)
        self._acp_sent = True

    def _begin_codex(self, ref, prompt, context, settings, selection, prompt_seq, send):
        binding = CodexBinding(self.task_id, ref.operation_id, uuid4().hex, uuid4().hex, 1)
        if self.native is None:
            self.native = _CodexModeB(
                self, binary=settings.get("codex_binary") or "codex", home=settings.get("codex_home"),
                rpc_timeout=settings.get("native_rpc_timeout", 30.0), permissions=settings["permissions"],
                nested_delegation=self.nested_delegation,
            )
            self.native.open(binding, thread_id=self.original.session_id if self.original else None,
                             resume=self.original is not None, service_tier=self._settings.get("service_tier"))
        else:
            self.native.check_permission_selection(settings["permissions"])
        if self.original is not None and self.original.session_id != self.native.thread_id:
            raise ToolError("binding_mismatch", "Codex resumed a different thread")
        session = str(UUID(self.native.thread_id))
        home = self.native._codex_home or settings.get("codex_home")
        if not home or self.original is not None and self.original.home != home:
            raise ToolError("binding_mismatch", "Codex home was not confirmed for the original thread")
        client_id = str(uuid4())
        native = NativeBinding(home, session, self.connection, self.epoch, prompt_seq,
                               client_user_message_id=client_id, basis="codex_start_binding", turn_id=binding.turn_id)
        effective = self.native.verify_settings(binding, self._settings, lambda *_: None)
        self._effective_configuration = {
            "effective_model": effective.get("model"), "effective_reasoning_effort": effective.get("reasoning_effort"),
        }
        self.service.check_effective("codex", self._settings, self._effective_configuration)
        self._start_config = {"requested": selection["settings"],
                              "thread_settings": self._config_evidence(ref.operation_id, effective, "codex_thread"),
                              "effective": self._config_evidence(ref.operation_id, effective, "codex_settings_readback")}
        send.native = native
        self._sends[binding.action_id] = send
        try:
            self.native.start_turn(binding, client_id, prompt, context=context, **effective)
        finally:
            self._sends.pop(binding.action_id, None)

    def codex_record(self, evidence):
        self._receive_seq = max(self._receive_seq, evidence.get("receive_seq", 0))
        result = {"seq": evidence.get("receive_seq", self._receive_seq)}
        frame = evidence.get("frame")
        if evidence.get("method") not in ("item/agentMessage/delta", None) and evidence.get("direction") == "in":
            result["sha256"] = sha256(source_text(frame).encode("utf-8")).hexdigest()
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
            return {row["client_id"]: steer_state(row) for row in steer_actions(db, binding.turn_id)}

    def codex_steer_item(self, binding, client_id, item_id, native_ref):
        if not text_id(client_id) or not text_id(item_id) or not native_ref or not native_ref.get("sha256"):
            return
        projection = self._turns.get(binding.operation_id)
        if projection is None or projection.ref.turn_id != binding.turn_id:
            return
        if self.codex_steer_states(binding).get(client_id) not in ("accepted", "send_unknown"):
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

    def codex_event(self, event):
        operation = event.get("operation_id")
        projection = self._turns.get(operation)
        kind = event["kind"]
        native_ref = event.get("native_record_ref") or {}
        seq = native_ref.get("seq") or self._receive_seq
        if kind == "write_receipt":
            self._write_receipt(self._sends.get(event.get("action_id")), event["write_status"],
                                rpc=event.get("rpc_id"), reason=event.get("code") or "native_transport")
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
        if kind == "terminal":
            self._codex_source(projection)
            basis = {"source": "codex", "event": event["method"], "sequence": seq,
                     "native_state": event["stop_reason"]}
            if native_ref.get("sha256"):
                basis["sha256"] = native_ref["sha256"]
            state = event["state"]
            pending = state == "completed" and event.get("final") is not True
            outcome = None if pending else "succeeded" if state == "completed" else "failed"
            projection.barrier(phase=state, terminal=TerminalEvidence(state, projection.native, basis),
                               outcome=outcome, defer_completion=pending)
            if pending:
                self._codex_pending_answer = operation
            self._terminal.add(operation)
            self._forget_turn_callbacks(projection.ref)
        elif kind == "answer":
            final = event.get("final") is True
            text = event.get("text") if final else event.get("unseparated_text")
            reason = event.get("reason")
            pending = self._codex_pending_answer == operation
            if (pending and not final and (reason or "") in CODEX_ANSWER_POLL_REASONS
                    and not event.get("observation_unrecoverable")):
                # The driver has another history read to make on this connection.
                return
            self._codex_source(projection)
            if pending:
                self._finish_codex_answer(projection, text, final=final,
                                          reason=None if final else reason or "native_answer_unverified")
            else:
                projection.barrier(answer=text, final=final, answer_reason=reason,
                                   reason=reason if text is None else None)
        elif kind == "usage":
            self._codex_usage(projection, seq, event, native_ref)
        elif kind == "steer_item":
            self.codex_steer_item(projection.ref, event["client_user_message_id"], event["item_id"], native_ref)
        elif kind == "callback" and isinstance(native_ref.get("raw"), bytes):
            self._codex_callback(projection, seq, event, native_ref["raw"])
        elif kind == "callback_resolved":
            if event["reason"] != "turn_terminal":
                self._finish_callback(projection, event["request"]["rpc_id"], event["reason"])
        elif kind == "observation_ended":
            self._fault(event["reason"])

    def _finish_codex_answer(self, projection, text=None, *, final=False, reason=None):
        def finish(tx, _summary):
            tx.finish_codex_answer(projection.ref, reason=reason)

        projection.barrier(phase="completed", answer=text, final=final, answer_reason=reason,
                           reason=reason, command=None if final else finish)
        self._codex_pending_answer = None

    def _codex_usage(self, projection, seq, event, native_ref):
        ref = projection.ref
        settled = ref.operation_id in self._terminal and ref.operation_id != self._codex_pending_answer
        if projection.native.prompt_seq > 1 and event["total"] != event["last"]:
            with self.state.read() as db:
                baseline = db.execute("SELECT 1 FROM usage_ledger WHERE stream=? AND unit_key='frontier:cumulative:session'",
                                      (projection.usage_stream,)).fetchone()
            if baseline is None:
                if ref not in self._codex_unmetered:
                    self._codex_unmetered.add(ref)
                    unknown = pending_usage(ref, projection.usage_stream, revision=seq, state="unknown",
                                            reason="previous_cumulative_frontier_missing")
                    projection.observe_usage(unknown)
                    if settled:
                        projection.barrier()
                return
        self._codex_unmetered.discard(ref)
        unit = UsageUnit(
            projection.usage_stream, ref.turn_id, "unit", "codex_token_usage", "settled", seq,
            codex_counts(event["total"]),
            {"source_id": projection.native.session_id, "source_status": "native_observed",
             "source_sha256": native_ref.get("sha256"), "provider": "codex", "time_basis": "codex_event_observed"},
            ref=ref, cumulative_key="session", native_us=native_ref.get("observed_us"), model=projection.model,
        )
        projection.observe_usage(unit)
        if settled:
            projection.barrier()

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
                projection.publish_live()
            return
        if method == "item/completed":
            self._codex_commentary.pop(key, None)
        event = codex_public({"method": method, "params": params})
        if event is not None and projection.receive(seq, event):
            if method == "item/started" and event["kind"] == "tool":
                self._resume_for_progress(projection)
            if event["kind"] == "tool" and method == "item/completed":
                projection.barrier()

    def _finish_callback(self, projection, rpc_id_, reason):
        saved = next(((item, review) for item, review in self._callbacks.values()
                        if item.ref == projection.ref and type(item.frame["id"]) is type(rpc_id_)
                        and item.frame["id"] == rpc_id_), None)
        if saved is None:
            return
        capture, review = saved
        projection.barrier(command=lambda tx, _: tx.resolve_interaction(
            projection.ref, capture.request_id, review.generation if review is not None else 1,
            state="resolved" if reason == "native_request_resolved" else "unobservable",
            reason=reason, lease=self.lease))
        if self._paused_request == capture.request_id:
            self._paused_request = None
        self._forget_callback(capture.request_id)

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
        callback = decode_callback(frame["method"], frame["params"], event.get("file_changes"))
        capture = CallbackCapture(projection.ref, projection.native, seq, raw, frame, self.workspace,
                                  kind=callback.kind, evidence_complete=native_callback_envelope(frame, "codex")
                                  and event.get("respondable") is True,
                                  codex=callback, file_changes=event.get("file_changes"))
        if capture.request_id in self._callbacks and not capture.evidence_complete:
            self._finish_callback(projection, frame["id"], "native_callback_scope_unavailable")
            return
        self._record_callback(projection, capture)

    def _reset_answer(self):
        self._acp_answer.seek(0)
        self._acp_answer.truncate()
        self._acp_answer_size = 0
        self._answer_start_seq = None

    def _acp_receive(self, seq, raw, frame):
        projection = self._turns.get(self.current.operation_id)
        params = frame.get("params")
        method = frame.get("method")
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
                self.native.adapter.observe_configuration(frame, {"seq": seq})
                self._acp_update(projection, seq, raw, update)
        elif method in _ACP_METHODS and rpc_id(frame.get("id")) and self.current.operation_id not in self._terminal:
            capture = self._capture_acp(projection, seq, raw)
            if capture is not None:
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
        event = acp_public(update)
        projection.receive(seq, event)
        if event is None:
            return
        if event["kind"] == "message":
            self._resume_for_progress(projection)
            self._append_answer(seq, event["text"])
        elif event["kind"] == "tool":
            self._reset_answer()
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
            state = _STOP.get(stop) if isinstance(stop, str) else None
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
                 "sha256": sha256(raw).hexdigest()}
        counts = agy_prompt_usage(result) if isinstance(result, dict) else None
        if counts:
            projection.observe_usage(UsageUnit(
                projection.usage_stream, projection.ref.turn_id, "unit", "acp_prompt_usage",
                "settled" if counts["total_tokens"] is not None else "partial", seq,
                native_counts(counts), {"provider": self.provider, "source_sha256": basis["sha256"]},
                ref=projection.ref, model=projection.model or self._settings.get("model"),
            ))
        answer = self._acp_answer.getvalue()
        unresolved = any(capture.ref == projection.ref and not capture.reply_pending
                         for capture, _ in self._callbacks.values())
        endpoint_warning = self.provider == "agy" and answer.lstrip().startswith("⚠ agent executor error:")
        if isinstance(error, dict) and self.provider == "agy" and is_unsupported_model_error(error):
            basis["reason"] = "endpoint_unsupported_model"
        clean = bool(answer.strip() and not self._acp_gap and not unresolved and not endpoint_warning)
        final = clean and state == "completed"
        outcome = "succeeded" if final else "unknown" if state == "completed" else "failed"
        projection.barrier(phase=state, terminal=TerminalEvidence(state, native, basis), outcome=outcome,
                           answer=answer if clean else None, final=final,
                           answer_reason=None if final else "partial_native_reply",
                           answer_start_seq=self._answer_start_seq)
        self._terminal.add(projection.ref.operation_id)
        self._forget_turn_callbacks(projection.ref)
        self._reset_answer()
        self._acp_sent = False

    def _retain_update(self, projection, update):
        matching = [(capture, review) for capture, review in self._callbacks.values()
                    if capture.ref == projection.ref and capture.tool_id == update.data.get("toolCallId")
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
            self._pre_evidence_lost = True
            return
        while self._pre_updates and (self._pre_bytes + len(update.raw) > RECEIVE_BYTES
                                     or len(self._pre_updates) >= RECEIVE_ITEMS):
            self._pre_bytes -= len(self._pre_updates.popleft().raw)
            self._pre_evidence_lost = True
        self._pre_updates.append(update)
        self._pre_bytes += len(update.raw)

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
                                  kind=kind, evidence_complete=not self._pre_evidence_lost
                                  and native_callback_envelope(frame, self.provider))
        if method == "session/request_permission":
            capture.updates = [item for item in self._pre_updates if item.data.get("toolCallId") == capture.tool_id]
            for item in capture.updates:
                self._pre_updates.remove(item)
                self._pre_bytes -= len(item.raw)
        if sum(len(item.raw) for item in capture.updates) + len(raw) + self._callback_bytes > RECEIVE_BYTES:
            capture.evidence_complete = False
            capture.updates = []
        return capture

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
        pause = False

        def record(tx, summary):
            nonlocal pause
            review = capture.record(tx)
            if review is not None:
                summary.add(capture.seq if not update else review.latest_frontier,
                            {"kind": "permission", "request_id": capture.request_id, "sha256": review.source_sha})
            else:
                summary.end_message()
            if (not update and review is not None and capture.evidence_complete
                    and self.provider != "dsh" and self._paused_request is None):
                pause = tx.pause_capacity(projection.ref, capture.request_id, review.generation,
                                          lease=self.lease, kind=capture.kind)
            generation = review.generation if review is not None else 1
            revision = f"{capture.request_id}:{generation}"
            if update and review is not None:
                revision += f":{review.source_sha}"
            self.state.notification_store.publish_event(tx, projection.ref, "needs_interaction", revision,
                                                        {"request_id": capture.request_id, "generation": generation})
            return review

        projection.summary.advance(capture.seq)
        review = projection.barrier(phase="waiting_for_user" if capture.kind == "question" else "waiting_for_approval",
                                    command=record)
        if retain_live:
            self._callbacks[capture.request_id] = capture, review
            if not update:
                self._callback_bytes += occupied
        if pause:
            self._paused_request = capture.request_id
        if (not update and review is not None and capture.evidence_complete and capture.kind == "permission"
                and isinstance(self.native, ACPConnection) and self.provider == "dsh"):
            from chancery.native import automatic_permission

            result, diagnostic = automatic_permission(capture.params, self.native.adapter.permission)
            # One-shot allow uses the same native evidence check as a user reply.
            selected = result["outcome"].get("optionId")
            if diagnostic is None and selected is not None:
                try:
                    self.respond(capture.request_id, option_id=selected, review_sha256=review.review_sha,
                                 source_snapshot_sha256=review.source_sha)
                except ToolError:
                    pass

    def respond(self, request_id, audit=None, **args):
        if isinstance(self.native, ACPConnection):
            self.native.drain()
        elif isinstance(self.native, _CodexModeB):
            self.native.drain_received()
        saved = self._callbacks.get(request_id)
        if saved is None or saved[0].ref != self.current or self.current.operation_id in self._terminal:
            raise ToolError("binding_mismatch", "The original callback is no longer active", request_id=request_id)
        capture, review = saved
        result = capture.reply(review, **args)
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
                finally:
                    self._sends.pop(binding.action_id, None)
            else:
                self._send_acp(send, encode({"jsonrpc": "2.0", "id": capture.frame["id"], "result": result}))
        finally:
            if send.armed is not None:
                capture.reply_pending = send.armed.phase != "not_sent"
                if self._paused_request == request_id:
                    self._paused_request = None
        projection = self._turns[capture.ref.operation_id]
        projection.barrier(phase="running")
        return {**identity(capture.ref), "request_id": request_id, "action_id": send.armed.action_id,
                "write_status": "written", "write_status_scope": "business_action", "delivery": {"state": send.armed.phase}}

    def steer(self, ref, key, digest, instruction, audit):
        with self.state.read() as db:
            saved = self.service.steer_receipt(db, ref.task_id, key, digest, replayed=True)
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
        self._sends[action_ref] = send
        basis = None
        try:
            result = self.native.steer(binding, native_turn, client_id, instruction)
            if result.get("turnId") == native_turn:
                basis = "steer_accepted"
        except CodexError as exc:
            if send.armed is None:
                raise
            if exc.code == "native_rpc_error":
                basis = "steer_rejected"
        finally:
            self._sends.pop(action_ref, None)
        if basis is not None and send.armed is not None and send.armed.phase == "sent":
            with self.state.write(task=ref, epoch=self.epoch) as tx:
                tx.record_write(send.armed, WriteEvidence("confirmed", send.length, basis, native_turn,
                                                         native_confirmed=True), lease=self.lease)
        with self.state.read() as db:
            receipt = self.service.steer_receipt(db, ref.task_id, key, digest, replayed=False)
        if receipt["state"] == "send_unknown":
            self.native.queue_steer_history(native_turn)
        return receipt

    def control(self, kind, audit=None):
        ref = self.current
        if kind == "cancel" and ref.operation_id in self._terminal:
            raise ToolError("task_not_active", "The original turn is no longer active", task_id=self.task_id)
        send = _Send(ref, kind, kind, audit=audit)
        if kind == "close" and self.provider != "dsh":
            raise ToolError("unsupported_provider", "This Provider does not expose a native session close")
        if self.native is None and kind == "close" and self.original is not None:
            settings = self.service.native_settings(self.provider, self._settings)
            self.native = ACPConnection(self.provider, self.workspace, settings, self._acp_receive, self.verify_owner,
                                        original=self.original, send_rpc=self._acp_setup_send)
            self.native.open(configure=False)
        if self.native is None or ref.turn_id is None:
            raise ToolError("owner_unavailable", "There is no live original native connection")
        if kind == "close":
            ident = self.native.next_rpc()
            result, _ = self.native.rpc("session/close", {"sessionId": self.original.session_id}, ident=ident,
                                        send=lambda raw: self._send_acp(send, raw, method="session/close", rpc=ident))
            if result.get("sessionId", self.original.session_id) != self.original.session_id:
                raise ToolError("binding_mismatch", "Native close confirmation belongs to another session")
            with self.state.write(task=ref, epoch=self.epoch) as tx:
                send.armed = tx.record_write(send.armed, WriteEvidence(
                    "confirmed", send.length, "session_close_response", ident, native_confirmed=True,
                ), lease=self.lease)
            self.stop()
        elif isinstance(self.native, _CodexModeB):
            binding = CodexBinding(self.task_id, ref.operation_id, ref.turn_id, uuid4().hex, 1)
            self._sends[binding.action_id] = send
            try:
                self.native.interrupt(binding, self.original.native_turn_id)
            finally:
                self._sends.pop(binding.action_id, None)
        else:
            self._send_acp(send, encode(self.native.message("session/cancel", {"sessionId": self.original.session_id})))
        return {**identity(ref), "action_id": send.armed.action_id, "write_status": "written",
                "write_status_scope": "business_action", "native_session_closed": kind == "close",
                **({"task_closed": True, "native_close": "closed", "replayed": False} if kind == "close" else {})}
