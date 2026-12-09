"""Own a Codex task and bridge app-server to the durable event projection."""

from collections import deque
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import asdict, is_dataclass
from functools import partial
import json
import os
import sqlite3
import sys
from threading import Event
from threading import Condition, Lock, Thread
from time import monotonic
from weakref import ref

from chancery import codex_permissions
from chancery.agents.routes import native_route, program_file_identity
from chancery.codex_permissions import check_task_permissions
from chancery.common import ToolError, dumps, rpc_id, utc_now
from chancery.native import NativeError
from chancery.native.codex import CodexError
from chancery.native.codex.callbacks import build_reply, decode_callback
from chancery.native.codex.resources import CodexProcessTree
from chancery.native.process import ProcessExit, snapshot_writer_processes
from chancery.native.transport import observe_transport_start
from chancery.state import StateError, codex_observation, write_busy
from chancery.state.codex_extension import VERSION as CODEX_EVIDENCE_VERSION
from chancery.state.codex_payload import SHARD_BYTES, record_ref, stage_body, verify_staged_body
from chancery.state.policy_file import policy_lock
from chancery.state.v026 import EvidenceStore, OperationRef, SettingsPlan
from chancery.state.v026_scheduling import clear_pause
from chancery.state.write_batches import WriteBudget
from . import codex_steering
from .codex import (
    RECEIVE_DRAIN_TIMEOUT, CodexBinding, CodexDriver, ReceiveStopped, ReceiveWriteBusy, receive_write_busy,
)
from .codex_evidence import (
    binding_batch, item_binding_scope, pending_item_bindings, prepare_item_bindings, prepare_pending_item_bindings,
)
from .codex_projection import (
    blocking_request, codex_event, codex_reply_attempted, codex_request_key, configuration_binding, initialize_configuration,
    needs_effort_receipt, prepare_codex_event, prepare_usage_settlement, project_managed_codex_event, publish_progress,
    recorded_callback_scope,
)
from .controller import ControllerRetired, _TaskWorker
from .process_recovery import (
    OTHER_TURN_ACTIVITY, PROCESS_ALIVE, PROCESS_EXIT_RECHECK, original_process, record_process_exit, retain_capacity,
)
from .records import (
    CODEX_ANSWER_POLL_REASONS, EMPTY_SHA, action_binding, add_action, by_action, by_scope,
    finish_observation, has_steer_storage, new_id, operation_row, owner_check, pending_codex_answers, prompt_action,
    set_outcome, task_row, transition_action, turn_row, unconfirmed_codex_turns, update_task_head,
)
from .recovery import record_native_recovery_failure
from .retirement import record_codex_resources
from .scheduling import InteractionPause

CODEX_OBSERVATION_RETRY_DELAY = 0.5
CODEX_OBSERVATION_RETRY_MAX = 30.0
_RECEIVE_WRITE_ATTEMPT = 0.25
_COLD_IDLE_GRACE = 0.15
_TAKEOVER_BATCH = 64
_PAUSE_METADATA_NOTICES = (
    "thread/tokenUsage/updated", "account/rateLimits/updated", "account/updated", "account/gatewayOAuth/changed",
    "skills/changed", "app/list/updated", "configWarning", "deprecationNotice",
    "hook/started", "hook/completed", "thread/name/updated",
)


class CodexController(_TaskWorker):
    """Own a Codex task and bridge the native driver to the durable event projection."""

    def __init__(self, service, task_id, guard, epoch=None, *, defer_takeover_observation=False,
                 evidence_store: EvidenceStore | None = None):
        self.service, self.state, self.task_id = service, service.state, task_id
        self._sql_templates = self.state.codex_evidence_version == CODEX_EVIDENCE_VERSION
        with self.state.read() as db:
            self.steering_available = has_steer_storage(db)
        self.guard, self.epoch = guard, epoch
        self.evidence_store = evidence_store
        self.condition = Condition()
        self.inbox = deque()
        self._event_gate = Lock()
        self.thread = Thread(target=self._run, name=f"chancery-codex-{task_id[:8]}", daemon=True)
        self.connection = None
        self.session_key = None
        self.transport = None
        self.driver = None
        self._catalog_program_identity = None
        self._recorded_callback = None
        self._outbound_operation = None
        self._native_projection_pending = False
        self._receive_observation_reported = None
        self._receive_observation_pending = False
        self._failed_projections = set()
        self.read_only = False
        self.observed_read_only = False
        self.eof = False
        self.connection_loss = None
        self.answer_reads = set()
        self._retrying_answers = set()
        self._answer_wake = Event()
        self._answer_check_at = float("inf")
        self._answer_retries = {}
        self._answer_probe_claims = set()
        self._answer_probes_in_flight = set()
        self._defer_takeover_observation = defer_takeover_observation
        self._took_over = epoch is None
        self._takeover_retry_reason = None
        self._recovered_terminal_due = None
        self._observation_queued = False
        self._observe_after_takeover = set()
        self._observation_slot = None
        self._observation_binding = None
        self._observation_after = 0.0
        self._observation_delay = CODEX_OBSERVATION_RETRY_DELAY
        self.stopping = False
        self._receive_stop_deadline = None
        self._receiving_driver = None
        self._stopping_driver = None
        self._terminal_for_retirement = None
        self._retirement = None
        self._retirement_source = None
        self._release_scope = None
        self._pending_resource_head = None
        self._process_tree = None
        self._writer_process_identity = None
        self._last_resources = None
        self.pause = InteractionPause(self)

    def stop(self):
        with self.condition:
            self.stopping = True
            if self._receive_stop_deadline is None:
                # Reserve the rest of the service's join window for cleanup.
                self._receive_stop_deadline = monotonic() + RECEIVE_DRAIN_TIMEOUT
            driver = self.driver
            if driver is None and self._receiving_driver is not None:
                driver = self._receiving_driver()
            if driver is not None:
                # A paused reader may already have poll-ready bytes while
                # waiting on the scheduling database. Number them before sealing.
                with self.pause.condition:
                    drain_stdout = self.pause.enabled and (
                        self.pause.published or self.pause.candidate is not None or driver.active_turn is not None
                    )
                driver.stop_receiving(self._receive_stop_deadline, drain_stdout=drain_stdout)
                self._stopping_driver = driver
            self.condition.notify_all()

    def join_after_stop(self, timeout):
        super().join_after_stop(timeout)
        if self._stopping_driver is not None:
            self._stopping_driver.report_unretained_receives()

    def sample_native(self, now):
        pass

    def schedule_observation(self, turn_id):
        with self.condition:
            if self.stopping:
                return False
            startup = getattr(self, "recovery", None)
            if startup is not None and not startup.done():
                first = not self._observe_after_takeover
                self._observe_after_takeover.add(turn_id)
                if first:
                    self.post(self._observe_after_recovery)
                return True
        if self.wake_pending_answers():
            if self.steering_available:
                self.post(lambda: self._observe_steers(turn_id))
        else:
            self._queue_observation((turn_id,), written_only=True)
        return not self.stopping

    def _observe_after_recovery(self):
        with self.condition:
            turns = tuple(self._observe_after_takeover)
            self._observe_after_takeover.clear()
        if self.wake_pending_answers():
            for turn_id in turns:
                self._observe_steers(turn_id)
        else:
            self._queue_observation(turns, written_only=True)

    def _pending_steers(self, db, turn_id=None):
        if self.steering_available:
            return codex_steering.pending_turns(db, self.task_id, turn_id)
        return []

    def _observe_steers(self, turn_id):
        with self.state.read() as db:
            turns = self._pending_steers(db, turn_id)
        for turn in turns:
            if self.driver is not None and self.session_key is not None and not self.eof:
                if turn["terminal_kind"] is not None or not self.driver.queue_steer_history(turn["native_turn_id"]):
                    self._recover_original(turn)

    def post(self, fn):
        future = super().post(fn)
        if (driver := self.driver) is not None:
            driver.wake_receiver()
        return future

    def wake_pending_answers(self):
        if self.driver is None or self.session_key is None or self.eof or self.stopping:
            return False
        self._answer_wake.set()
        if (driver := self.driver) is not None:
            driver.wake_receiver()
        return True

    def schedule_takeover_observation(self):
        if not self._defer_takeover_observation:
            return

        def submit():
            with self.condition:
                self._defer_takeover_observation = False
            self._queue_observation(None, written_only=False)

        # Decide whether an observer is needed after any admitted begin runs.
        # A pending resume must not occupy a shared observation slot.
        self.post(submit)

    def _queue_observation(self, turns, *, written_only):
        if turns == () or self.service.stopped.is_set():
            return
        with self.condition:
            startup = getattr(self, "recovery", None)
            if (self.stopping or self._defer_takeover_observation or self.driver is not None
                    or self.connection is not None or self._observation_queued
                    or self._observation_slot is not None
                    or written_only and startup is not None and not startup.done()):
                return
            self._observation_queued = True
        self.service.codex_observations.submit(
            self._observation_after, partial(self._grant_observation, turns, written_only),
        )

    def _grant_observation(self, turns, written_only, slot):
        def release_if_stopped(future):
            if future.cancelled() or isinstance(future.exception(), ControllerRetired):
                self.service.codex_observations.release(slot)

        self.post(partial(self._observe_again, turns, written_only, slot)).add_done_callback(release_if_stopped)

    def live_projection(self, *, details=False):
        connection = self.connection
        if connection is None or self.eof or self.stopping:
            return None
        return {"observation": "live", "connection_id": connection, "owner_epoch": self.epoch}

    def _run_driver(self, run, *args, **kwargs):
        driver = self.driver
        if driver is not None:
            # The old driver can outlive its attachment during replacement.
            self._receiving_driver = ref(driver)
        if self._receive_stop_deadline is not None:
            if driver is not None:
                driver.stop_receiving(self._receive_stop_deadline)
            raise ReceiveStopped
        result = run(*args, **kwargs)
        if driver is not None:
            self._record_receive_observation(driver)
        # A single driver step may store several inputs before applying their effects.
        if self._native_projection_pending and not self._failed_projections:
            try:
                with self._event_write() as db:
                    self._owned(db)
                    publish_progress(db, self.task_id)
                    db.execute("UPDATE codex_task SET consumed_seq=durable_seq,revision=revision+1 WHERE task_id=?",
                               (self.task_id,))
            except (sqlite3.OperationalError, ReceiveWriteBusy) as error:
                if not receive_write_busy(error):
                    raise
            else:
                self._native_projection_pending = False
                self.service.changed()
        if driver is not None and self.pause.enabled:
            self._refresh_pause(driver)
        return result

    def _refresh_pause(self, driver):
        def observable():
            return (driver is self.driver and self.transport is not None and driver.writable
                    and not (self.stopping or self.eof or self.read_only or self.service.stopped.is_set()
                             or self._native_projection_pending or self._failed_projections or driver.receive_pending()))

        def select_request(db, turn):
            rpc = self.pause.candidate
            if driver.blocking_callback_live(turn["native_turn_id"], rpc):
                return blocking_request(db, turn, self.connection, rpc)

        self.pause.refresh(getattr(driver._server, "_condition", self.condition), observable, select_request)

    def _record_receive_observation(self, driver):
        if (driver.connection_id, driver.owner_epoch) != (self.connection, self.epoch):
            return
        snapshot = driver.receive_observation()
        incomplete = snapshot["state"] == "incomplete"
        if snapshot == self._receive_observation_reported or not incomplete and self._receive_observation_reported is None:
            self._receive_observation_pending = False
            return
        if incomplete:
            event = {**self._binding(None), "kind": "receive_observation_incomplete",
                     "code": "native_receive_observation_incomplete", **snapshot}
            prepared = prepare_codex_event(event)
        try:
            with self._event_write() as db:
                task = self._owned(db)
                self.guard.verify()
                if incomplete:
                    codex_event(db, task, event, prepared=prepared)
                update_task_head(db, self.task_id, receive_observation=snapshot)
        except (sqlite3.OperationalError, ReceiveWriteBusy) as error:
            if not receive_write_busy(error):
                raise
            self._receive_observation_pending = True
        else:
            self._receive_observation_pending = False
            self._receive_observation_reported = snapshot
            self.service.changed()

    def _run(self):
        try:
            while True:
                with self.condition:
                    if self.driver is None:
                        idle_timeout = (_COLD_IDLE_GRACE if self._took_over and self.evidence_store is not None
                                        and not self._observation_queued and not self._defer_takeover_observation
                                        else None)
                        if not self.condition.wait_for(lambda: self.stopping or self.inbox, idle_timeout):
                            self.stopping = True
                    if self.stopping:
                        pending = list(self.inbox)
                        self.inbox.clear()
                        for _, future in pending:
                            future.set_exception(ControllerRetired(self.task_id))
                        break
                    work = self.inbox.popleft() if self.inbox else None
                try:
                    if work is None:
                        self._poll()
                    else:
                        fn, future = work
                        try:
                            future.set_result(fn())
                        except Exception as exc:
                            future.set_exception(exc)
                    self._retire_after_terminal()
                except ReceiveStopped:
                    continue
            if self.driver is not None:
                self.driver.retain_queued_receives()
        finally:
            try:
                self._release()
            finally:
                try:
                    self.service.released(self)
                finally:
                    self.service.release_finished(self)
                    if self.evidence_store is not None:
                        self.service.schedule_codex_answer_recovery(self.task_id)

    def _owned(self, db):
        return owner_check(db, self.task_id, self.service.instance_id, self.epoch)

    def _bind_connection(self):
        if self.connection is not None:
            return
        connection = new_id()
        with self._storage_write() as db:
            self.guard.verify()
            self._owned(db)
            db.execute("INSERT INTO codex_connection VALUES(?,?,?,?)", (connection, self.task_id, self.epoch, utc_now()))
            update_task_head(db, self.task_id, pid=None, process_started=None, process_exited=None,
                             process_exit_code=None, transport_open=None, resources_released=None, stdout_eof=None,
                             stderr=None, process_tree_exit=None, codex_child_processes=None,
                             codex_child_processes_ref=None, writer_process_identity=None, receive_observation=None)
        self.eof = False
        self.connection_loss = None
        self.observed_read_only = False
        self._last_resources = None
        self._receive_observation_reported = None
        self._receive_observation_pending = False
        self.connection = connection

    def _binding(self, op, turn=None, action=None):
        return {"provider": "codex", "task_id": self.task_id, "operation_id": op,
                "turn_id": turn["turn_id"] if turn is not None else None,
                "connection_id": self.connection, "owner_epoch": self.epoch,
                **({"action_id": action["action_id"], "attempt_no": action["attempt_no"]} if action is not None else {})}

    def _driver_binding(self, binding):
        return CodexBinding(**{key: binding.get(key) for key in (
            "task_id", "operation_id", "turn_id", "action_id", "attempt_no", "steer_id",
        )})

    def _driver_event(self, event):
        event = asdict(event) if is_dataclass(event) else dict(event)
        binding = event.pop("binding", None)
        if binding is not None:
            event = (asdict(binding) if is_dataclass(binding) else dict(binding)) | event
        return self._binding(None) | event

    def _record_envelope(self, evidence):
        event = self._driver_event(evidence)
        envelope = {key: event[key] for key in self._binding(None) if key in event}
        for key in ("action_id", "attempt_no"):
            if event.get(key) is not None:
                envelope[key] = event[key]
        return {**envelope, "kind": "native_record", "raw": event}

    def record(self, evidence):
        envelope = self._record_envelope(evidence)
        ref = self.emit(envelope)
        if ref is None:
            scope = {key: value for key, value in envelope.items() if key not in {"kind", "raw"}}
            raise ToolError("audit_unavailable", "Could not commit the bound Codex record", **scope)
        event = envelope["raw"]
        self._recorded_callback = recorded_callback_scope(event)
        if event.get("direction") == "out":
            self._outbound_operation = event["operation_id"]
        return ref

    def prepare_delta_commit(self, evidence):
        """Prepare an ordered receive prefix once, then retry only its transaction."""
        events = [self._record_envelope(raw) for raw in evidence]
        prepared = [prepare_codex_event(event, sql_templates=self._sql_templates) for event in events]
        bodies = {body.digest: body for item in prepared if item.payload.page is not None
                  for body in item.payload.page.contents() if body is not None}
        connection = self.connection
        verified = False

        def commit():
            nonlocal verified
            if bodies and not verified:
                with self.state.read() as db:
                    for body in bodies.values():
                        verify_staged_body(db, body)
                verified = True
            with self._event_write() as db:
                task = self._owned(db)
                self.guard.verify()
                refs = []
                inserted = False
                for event, payload in zip(events, prepared, strict=True):
                    if connection is None or self.connection != connection or event["connection_id"] != connection:
                        raise ToolError("binding_mismatch", "Codex receive batch changed connections")
                    ref, new = self._write_event(db, task, event, None, None, None, prepared=payload)
                    if ref is None:
                        raise ToolError("audit_unavailable", "Could not commit the bound Codex receive batch")
                    refs.append(ref)
                    inserted |= new
            if inserted:
                self._invalidate_pause_candidate(events[-1]["raw"]["frame"])
                self._after_received_record(events[-1]["raw"])
                self.service.changed()
            self._recorded_callback = None
            return refs

        return commit

    def _after_received_record(self, raw):
        self._native_projection_pending = True
        if self.driver is not None and (native_id := codex_observation.notification_turn(raw)) is not None:
            self.driver.wake_queued_answer(native_id)
            self._answer_wake.set()

    def _invalidate_pause_candidate(self, frame):
        # Observe before routing, including notifications that are only
        # counted in a diagnostic and never produce a native_record event.
        if self.pause.enabled and not self._preserves_pause(frame):
            with self.pause.condition:
                self.pause.candidate = None

    def _preserves_pause(self, frame):
        if not isinstance(frame, dict) or "id" in frame:
            return False
        method = frame.get("method")
        if method in _PAUSE_METADATA_NOTICES:
            return True
        if method != "thread/status/changed" or self.driver is None or self.driver.thread_id is None:
            return False
        params = frame.get("params")
        if not isinstance(params, dict) or params.get("threadId") != self.driver.thread_id:
            return False
        status = params.get("status")
        if not isinstance(status, dict) or status.get("type") != "active":
            return False
        flags = status.get("activeFlags")
        return isinstance(flags, list) and any(flag in flags for flag in ("waitingOnApproval", "waitingOnUserInput"))

    @contextmanager
    def _event_write(self):
        deadline = monotonic() + _RECEIVE_WRITE_ATTEMPT
        if self._receive_stop_deadline is not None:
            deadline = min(deadline, self._receive_stop_deadline)
        if not self._event_gate.acquire(timeout=max(0, deadline - monotonic())):
            raise ReceiveWriteBusy
        try:
            with self.state.write(timeout=max(0, deadline - monotonic())) as db:
                yield db
        finally:
            self._event_gate.release()

    def _retry_storage(self, persist):
        # Resume the same persistence step. Re-running a driver step could
        # lose the frame it took off the wire or repeat a native write.
        while True:
            try:
                return persist()
            except (sqlite3.OperationalError, ReceiveWriteBusy) as error:
                if not receive_write_busy(error):
                    raise
                with self.condition:
                    if self.condition.wait_for(lambda: self.stopping, timeout=0.05):
                        raise ReceiveStopped from error

    @contextmanager
    def _storage_write(self, open_write=None):
        if open_write is None:
            open_write = partial(self.state.write, timeout=_RECEIVE_WRITE_ATTEMPT)
        with ExitStack() as stack:
            # Only retry entry. The caller may already have changed local state
            # or crossed a native first-byte guard after the context yields.
            yield self._retry_storage(lambda: stack.enter_context(open_write()))

    def emit(self, event):
        event = self._driver_event(event)
        if self.connection is None or event.get("connection_id") != self.connection:
            return None
        tracker = self.transport.process_tracker if self.transport is not None else None
        if tracker is not None and event["kind"] == "initialized":
            tracker.observe()
        tree = None
        if self._process_tree is not None and event["kind"] in {"thread_bound", "turn_settings_read"}:
            self._process_tree.sample()
            tree = self._process_tree.report()
        source = event.get("native_record_ref")
        application = (event["kind"], source["event_id"]) if source and "event_id" in source else None
        raw = event.get("raw") or {}
        receive = event["kind"] == "native_record" and "receive_seq" in raw and "pending_record_ref" not in raw
        try:
            # The driver already retries numbered receives and owns their
            # shutdown drain deadline. Keep derived facts in this same step.
            ref, inserted = self._commit_event(event, tree, receive=receive)
        except Exception:
            if application is not None:
                self._failed_projections.add(application)
            raise
        self._failed_projections.discard(application)
        if ref is not None:
            if inserted and self.pause.enabled and not self.stopping and event["kind"] == "callback":
                request = event["request"]
                with self.pause.condition:
                    self.pause.candidate = request["rpc_id"] if event["blocking"] and event["respondable"] else None
            if inserted and self.pause.enabled and (
                event["kind"] == "callback_resolved"
                or event["kind"] == "diagnostic" and event.get("affects_execution") is not False
            ):
                self._invalidate_pause_candidate(None)
            if inserted and self.evidence_store is not None and event["kind"] == "terminal":
                if self.read_only:
                    self.answer_reads.add(event["operation_id"])
                else:
                    self._terminal_for_retirement = event
            if inserted and event["kind"] == "native_record" and event["raw"]["direction"] == "in":
                self._after_received_record(raw)
            if event["kind"] in {"thread_bound", "thread_observed"}:
                self.read_only = event["kind"] == "thread_observed"
                self.observed_read_only = self.read_only
                self.session_key = event["thread_id"]
                if not self.read_only:
                    self._release_observation_slot()
            if event["kind"] in {"thread_bound", "thread_observed", "terminal", "answer"}:
                self._answer_wake.set()
            if event["kind"] == "answer":
                op, reason = event["operation_id"], event.get("reason")
                if event.get("final") is not True and self.evidence_store is None:
                    self._defer_answer_lookup(op)
                if event.get("final") is True or reason not in CODEX_ANSWER_POLL_REASONS:
                    self.answer_reads.discard(op)
                    self._retrying_answers.discard(op)
                    if event.get("final") is True:
                        self._observation_delay = CODEX_OBSERVATION_RETRY_DELAY
                elif reason:
                    self._retrying_answers.add(op)
            if event["kind"] == "observation_ended" and event.get("reason") in {
                "native_connection_lost", "native_frame_overflow", "native_protocol_unsupported",
            } and not event.get("answer_read"):
                self.eof = True
                self.connection_loss = event["reason"]
            self.service.changed()
        return ref

    def _commit_event(self, event, tree, *, receive):
        scope = item_binding_scope(event)
        settles_usage = self.evidence_store is not None and event["kind"] in {"terminal", "usage"}
        kind = event["kind"]
        observer = self.read_only and event.get("turn_id") in self._answer_probes_in_flight
        if kind in {"history_page_consumed", "history_scan"} or observer and kind != "native_record":
            with self.state.read() as db:
                prepared = prepare_codex_event(event, observer=observer, read_ref=partial(record_ref, db),
                                               sql_templates=self._sql_templates)
        else:
            prepared = prepare_codex_event(event, observer=observer, sql_templates=self._sql_templates)
        page = prepared.payload.page if prepared is not None else None
        revision = plan = settlement = None

        def persist():
            nonlocal revision, plan, settlement
            if page is not None:
                contents = [content for content in page.contents() if content is not None]
                if contents:
                    with self.state.read() as db:
                        staging = [content for content in contents
                                   if verify_staged_body(db, content) is None and len(content.encoded) > SHARD_BYTES]
                    for content in staging:
                        ready = False
                        while not ready:
                            with self._event_write() as db:
                                self._owned(db)
                                self.guard.verify()
                                _, ready = stage_body(db, content)
                        with self.state.read() as db:
                            verify_staged_body(db, content)
            while True:
                if revision is None and (scope is not None or settles_usage):
                    with self.state.read() as db:
                        task = self._owned(db)
                        revision = task["revision"]
                        if scope is not None:
                            plan = prepare_item_bindings(db, task, event, scope)
                        if settles_usage:
                            settlement = prepare_usage_settlement(db, event)
                # Check and consume incoming facts in the same order as first-byte guards.
                with self._event_write() as db:
                    task = self._owned(db)
                    self.guard.verify()
                    if revision is not None and revision != task["revision"]:
                        revision = plan = settlement = None
                        continue
                    result = self._write_event(db, task, event, tree, plan, settlement, prepared=prepared)
                    ends_pause = result[1] and self.pause.observation_finished(db, task)
                if ends_pause:
                    self.pause.reset()
                return result

        ref, inserted = persist() if receive else self._retry_storage(persist)
        if ref is not None and plan is not None and plan.defer:
            try:
                self._finish_item_bindings()
            except ReceiveStopped:
                if not receive:
                    raise
                # The numbered raw frame already committed. Let the receive
                # drain acknowledge it and leave the index for the next owner.
        return ref, inserted

    def _write_event(self, db, task, event, tree, plan, settlement, *, prepared=None):
        if needs_effort_receipt(event):
            event = event | self._model_effort_alternatives(db, task, event["operation_id"])
        ref = codex_event(db, task, event, item_bindings=plan, prepared=prepared)
        inserted = ref is not None and ref["event_id"] > (task["durable_seq"] or 0)
        if inserted and self.evidence_store is not None:
            project_managed_codex_event(db, self.evidence_store, self.state.state_root_id, event, ref, settlement=settlement)
        if inserted and tree is not None:
            update_task_head(db, self.task_id, **tree)
        if inserted and event["kind"] == "initialized" and self.transport is not None:
            update_task_head(db, self.task_id, pid=self.transport.pid, process_started=True,
                             writer_process_identity=self._writer_process_identity)
        return ref, inserted

    def _read_pending_item_bindings(self):
        with self.state.read() as db:
            task = self._owned(db)
            if pending := pending_item_bindings(task):
                trigger, links = prepare_pending_item_bindings(db, task, pending)
                return task["revision"], pending, trigger, links
        return None

    def _finish_item_bindings(self):
        while not self.stopping:
            prepared = self._retry_storage(self._read_pending_item_bindings)
            if prepared is None:
                return
            revision, pending, trigger, links = prepared
            start = 0
            while not self.stopping:
                written = self._retry_storage(partial(
                    self._write_item_binding_batch, revision, pending, trigger, links, start,
                ))
                if written is None:
                    # A concurrent repair changed the proof. Replan against the
                    # committed, still unpublished links and the new revision.
                    break
                revision, count = written
                start += count
                if start == len(links):
                    return
        raise ReceiveStopped

    def _write_item_binding_batch(self, revision, pending, trigger, links, start):
        with self._event_write() as db:
            budget = WriteBudget()
            self.guard.verify()
            task = self._owned(db)
            if task["revision"] != revision:
                return None
            indexed = binding_batch(db, trigger, links, start, budget)
            frontier = indexed[-1] if indexed else task["durable_seq"]
            complete = start + len(indexed) == len(links)
            (revision,) = db.execute("""
                UPDATE codex_task SET received_seq=?,durable_seq=?,revision=revision+?,
                    consumed_seq=CASE WHEN ? THEN ? ELSE consumed_seq END,
                    head_json=CASE WHEN ? THEN json_remove(head_json,'$.pending_item_bindings') ELSE head_json END
                WHERE task_id=? RETURNING revision
            """, (frontier, frontier, max(1, len(indexed)), complete and pending["publish_frontier"], frontier,
                  complete, self.task_id)).fetchone()
        return revision, len(indexed)

    def _native_action(self, op):
        return self.service.native_action(self, op) if self.evidence_store is not None else nullcontext()

    def _start_transport(self, start, op, path):
        with self._native_action(op):
            identity = program_file_identity(path) if os.path.isabs(path) else None
            start()
            self._catalog_program_identity = identity if identity is not None and program_file_identity(path) == identity else None

    def _write_driver_frame(self, write, frame, *, first_write_guard=None):
        # CodexDriver supplies its own owner guard for action and settings
        # RPCs. Handshake and history RPCs also need the original operation's
        # policy, using the outbound binding just persisted by record().
        if first_write_guard is None:
            first_write_guard = partial(self._native_action, self._outbound_operation)
        write(frame, first_write_guard=first_write_guard)

    @contextmanager
    def owner_guard(self, binding, *, connection, epoch):
        """Fence a first byte against owner, connection, operation and request changes."""
        binding = self._driver_event(binding)
        with self._storage_write(partial(self._first_byte_guard, binding, connection, epoch)):
            yield

    @contextmanager
    def _first_byte_guard(self, binding, connection, epoch):
        steer_id = binding.get("steer_id")
        policy = (policy_lock(self.state.root) if steer_id and self.evidence_store is None
                  else self._native_action(binding["operation_id"]))
        with self._event_gate, policy:
            self.guard.verify()
            with self.state.write(timeout=_RECEIVE_WRITE_ATTEMPT) as db:
                task = self._owned(db)
                if (self.stopping or self.eof or connection != self.connection or epoch != self.epoch
                        or binding.get("task_id") != self.task_id
                        or json.loads(task["head_json"])["lock_identity"] != self.guard.identity):
                    raise ToolError("recovery_unavailable", "The original Codex writer could not be verified", task_id=self.task_id)
                if action_id := binding.get("action_id"):
                    if self.read_only:
                        raise ToolError("native_owner_conflict", "A Codex observation connection cannot write actions")
                    self._guard_action(db, task, binding, action_id)
                if steer_id:
                    self._guard_steer(db, task, binding, steer_id)
            yield

    def _guard_steer(self, db, task, binding, steer_id):
        row = db.execute("SELECT * FROM v025_steer WHERE steer_id=?", (steer_id,)).fetchone()
        turn = turn_row(db, binding["operation_id"], "codex")
        if row is None or turn is None or turn["terminal_kind"] is not None or self.read_only or (
            row["task_id"], row["operation_id"], row["turn_id"], row["native_turn_id"],
            row["connection_id"], row["owner_epoch"], row["state"]
        ) != (self.task_id, task["active_operation_id"], turn["turn_id"], turn["native_turn_id"],
              self.connection, self.epoch, "send_unknown"):
            raise codex_steering.not_active(self.task_id, turn)
        if not any(proof["kind"] == "write_intent" for proof in json.loads(row["evidence_json"])):
            raise ToolError("audit_unavailable", "The original Codex steering write intent could not be verified")
        self.service._check_steer_permissions(db, task, turn["operation_id"])

    def _guard_action(self, db, task, binding, action_id):
        action = by_action(db, action_id, "codex")
        op, local_turn = binding["operation_id"], binding["turn_id"]
        turn = turn_row(db, op, "codex")
        if (action is None or action["task_id"] != self.task_id or action_binding(action) != (op, local_turn)
                or action["attempt_no"] != binding["attempt_no"] or action["phase"] != "attempting"):
            raise ToolError("binding_mismatch", "Codex action is no longer bound to the original active turn", **binding)
        target = json.loads(action["target_json"])
        if target["connection_id"] != self.connection or (
            action["kind"] != "callback_error" and (turn is None or target["thread_id"] != turn["thread_id"])
        ):
            raise ToolError("binding_mismatch", "The Codex action belongs to a different connection or thread", **binding)
        if action["kind"] == "callback_error":
            return
        if task["active_operation_id"] != op or turn["terminal_kind"] is not None:
            raise ToolError("binding_mismatch", "The original Codex turn is no longer active", **binding)
        if action["kind"] == "prompt":
            if self.evidence_store is None:
                check_task_permissions(self.service.settings, task)
            else:
                codex_permissions.check_permission_mismatch(task)
            if (turn["thread_id"] != self.session_key or turn["client_user_message_id"] != target["client_user_message_id"]
                    or turn["prompt_rpc_json"] is None):
                raise ToolError("binding_mismatch", "Codex prompt lacks the original durable native send binding", **binding)
        if action["kind"] == "reply":
            request = db.execute("SELECT * FROM codex_interaction WHERE request_id=?", (action["request_id"],)).fetchone()
            if (request is None or request["state"] != "pending" or request["connection_id"] != self.connection
                    or request["generation"] != target["generation"]):
                raise ToolError("binding_mismatch", "Original Codex request has changed or closed", **binding)

    def prepare_prompt(self, binding, thread_id, client_user_message_id):
        binding = self._driver_event(binding)
        op = binding["operation_id"]
        writer = snapshot_writer_processes(self._writer_process_identity)
        with self._storage_write(self._event_write) as db:
            task = self._owned(db)
            self.guard.verify()
            action = prompt_action(db, op, "codex")
            turn = turn_row(db, op, "codex")
            if (task["active_operation_id"] != op or action is None or action["phase"] != "intent"
                    or action["action_id"] != binding["action_id"] or action["attempt_no"] + 1 != binding["attempt_no"]
                    or turn is None or turn["turn_id"] != binding["turn_id"]
                    or (turn["thread_id"], turn["client_user_message_id"]) != (thread_id, client_user_message_id)
                    or self.read_only or self.eof or self.stopping):
                raise ToolError("binding_mismatch", "Codex cannot send this original operation", **binding)
            if writer is not None:
                native = json.loads(turn["native_binding_json"])
                native["writer_process_identity"] = writer
                db.execute("UPDATE codex_task_turn SET native_binding_json=? WHERE turn_id=?",
                           (dumps(native), turn["turn_id"]))
            self._arm(db, action, turn, client_user_message_id=client_user_message_id)
            set_outcome(db, op, provider="codex", state="running")
        self.service.changed()

    def prepare_callback_error(self, event):
        event = self._driver_event(event)
        request = event.get("request") or {}
        ident = request.get("rpc_id")
        if not rpc_id(ident) or self.read_only or self.eof:
            return None
        with self._storage_write(self._event_write) as db:
            task = self._owned(db)
            self.guard.verify()
            op = event["operation_id"]
            if op is not None and task["current_operation_id"] != op:
                return None
            turn = turn_row(db, op, "codex") if event["turn_id"] is not None else None
            if event["turn_id"] is not None and (turn is None or turn["turn_id"] != event["turn_id"]):
                return None
            scope = f"callback_error:{self.connection}:{dumps(ident)}"
            if by_scope(db, scope, "codex") is not None:
                return None
            target = {"connection_id": self.connection, "owner_epoch": self.epoch, "native_request_id": ident,
                      "method": event.get("method")}
            action = add_action(db, task, op, event["turn_id"], "callback_error", scope, target)
            action = transition_action(db, action, "attempting", provider="codex")
            if op is not None:
                clear_pause(db, "codex", self.task_id, "automatic_reply", operation_id=op)
        if op is not None:
            self.pause.reset()
        return self._driver_binding(self._binding(op, turn, action))

    def reply_attempted(self, request):
        recorded, self._recorded_callback = self._recorded_callback, None
        if (recorded is None or (request.get("connection_id"), request.get("owner_epoch")) != (self.connection, self.epoch)
                or recorded[:3] != (self.connection, self.epoch, codex_request_key(request))):
            return False
        with self.state.read() as db:
            return codex_reply_attempted(db, self.task_id, request, recorded[3])

    def _poll(self):
        try:
            if self._answer_wake.is_set() or self.service.clock() >= self._answer_check_at:
                self._recover_pending_answers()
            delays = [0 if self.eof else self._answer_check_at - self.service.clock()]
            if self._recovered_terminal_due is not None:
                remaining = self._recovered_terminal_due - monotonic()
                # After the drain window, other work can still defer reader retirement.
                if remaining > 0 or not (self._native_projection_pending or self.answer_reads
                                         or self.driver.observing_steers()):
                    delays.append(remaining)
            if (self._native_projection_pending or self._receive_observation_pending
                    or self.pause.candidate is not None and not self.pause.published):
                delays.append(0.05)
            delay = min(delays)
            self._run_driver(self.driver.poll, None if delay == float("inf") else max(0.0, delay),
                             interrupt=lambda: self.stopping or self.inbox or self._answer_wake.is_set())
        except ReceiveStopped:
            return
        except (OSError, NativeError, ToolError, RuntimeError) as exc:
            with self.state.read() as db:
                task = self._owned(db)
                op = task["active_operation_id"]
                turn = turn_row(db, op, "codex") if op else None
            if op is not None:
                self._failure(self._binding(op, turn), exc, may_have_sent=turn is not None)
            self.eof = True
            self.connection_loss = getattr(exc, "code", None) or "native_connection_lost"
        if self.eof:
            reason = self.connection_loss
            reopen = not self.read_only and reason == "native_connection_lost" and not self.stopping
            pending = self._close_lost_connection()
            if reopen:
                with self.state.read() as db:
                    unconfirmed = unconfirmed_codex_turns(db, self.task_id, written_only=True)
                    steers = self._pending_steers(db)
                self._recover_originals([*unconfirmed, *pending, *steers])
        elif self.read_only:
            if (self._observation_slot is not None and self.answer_reads
                    and self.driver.recovered_turn is None
                    and self.answer_reads <= self._retrying_answers
                    and self.service.codex_observations.waiting_for_slot()):
                self._yield_retrying_observation()
            else:
                self._retire_reader_if_done()

    def takeover(self):
        self.guard.verify()
        originals = []
        # Background recovery releases a busy claim to retry from its queue.
        claim_write = self.state.write if self.background_recovery else self._storage_write
        with claim_write() as db:
            task = task_row(db, self.task_id)
            if json.loads(task["head_json"])["lock_identity"] != self.guard.identity:
                raise ToolError("recovery_unavailable", "Original Codex task lock does not match its saved identity", task_id=self.task_id)
            self.epoch = task["owner_epoch"] + 1
            db.execute("UPDATE codex_task SET owner_id=?,owner_epoch=?,revision=revision+1 WHERE task_id=?",
                       (self.service.instance_id, self.epoch, self.task_id))
            if self.guard.claim_id is not None:
                update_task_head(db, self.task_id, recovery_owner_epoch=self.epoch)
            op = task["active_operation_id"] or task["current_operation_id"]
            prompt = prompt_action(db, op, "codex")
            if prompt["phase"] == "intent":
                finish_observation(db, op, "interrupted", "original_owner_exited", provider="codex")
            binding_projection_pending = pending_item_bindings(task) is not None
        self.pause.reset()
        self._recover_takeover_records(claim_write)
        if not self._defer_takeover_observation:
            with self.state.read() as db:
                if prompt["phase"] != "intent":
                    originals = unconfirmed_codex_turns(db, self.task_id)
                originals += pending_codex_answers(db, self.task_id) + self._pending_steers(db)
        if binding_projection_pending:
            self._finish_item_bindings()
        self.service.changed()
        self._recover_originals(originals)
        if (self.background_recovery and self._takeover_retry_reason
                and (self.driver is None or self.driver.recovered_turn is None)):
            raise ToolError("recovery_unavailable", "Codex history is temporarily unavailable",
                            task_id=self.task_id, reason=self._takeover_retry_reason)

    def _recover_takeover_records(self, claim_write):
        with self.state.read() as db:
            task = self._owned(db)
            steers = codex_steering.recover_unwritten(db, self.task_id, self.epoch) if self.steering_available else []
            requests = [row[0] for row in db.execute("""
                SELECT request_id FROM codex_interaction WHERE task_id=? AND state='pending'
            """, (self.task_id,))]
            process, status = None, ProcessExit.UNKNOWN
            op = task["current_operation_id"]
            if self.evidence_store is not None and task["active_operation_id"] is None:
                outcome = json.loads(operation_row(db, op, "codex")["outcome_json"])
                if outcome["state"] == "failed" or outcome.get("capacity_hold_reason") in PROCESS_EXIT_RECHECK:
                    process, status = original_process(turn_row(db, op, "codex"), self.epoch)
        for start in range(0, len(steers), _TAKEOVER_BATCH):
            with claim_write() as db:
                self._owned(db)
                self.guard.verify()
                codex_steering.save_unwritten_batch(db, self.epoch, steers[start:start+_TAKEOVER_BATCH])
        for start in range(0, len(requests), _TAKEOVER_BATCH):
            with claim_write() as db:
                self._owned(db)
                self.guard.verify()
                db.executemany("UPDATE codex_interaction SET state='unobservable' WHERE request_id=? AND state='pending'",
                               ((ident,) for ident in requests[start:start+_TAKEOVER_BATCH]))
        if status is ProcessExit.EXITED:
            with claim_write() as db:
                task = self._owned(db)
                record_process_exit(db, self.state, task, turn_row(db, op, "codex"), process)

    def _observe_again(self, turn_ids, written_only, slot):
        handed_off = False
        remaining = ()
        try:
            if self.stopping or self.service.stopped.is_set() or self.driver is not None:
                return
            if self.service.clock() < self._observation_after:
                remaining = turn_ids
            else:
                with self.state.read() as db:
                    task = self._owned(db)
                    if self.evidence_store is not None and self.service._local_close(db, task):
                        return
                    originals = unconfirmed_codex_turns(db, self.task_id, written_only=written_only)
                    originals += pending_codex_answers(db, self.task_id) + self._pending_steers(db)
                saved = {turn["turn_id"]: turn for turn in originals}
                if turn_ids is None:
                    eligible = list(saved.values())
                else:
                    eligible = [saved[turn_id] for turn_id in turn_ids if turn_id in saved]
                if eligible:
                    handed_off = True
                    remaining = self._read_originals(eligible, slot, queued=True)
        finally:
            if not handed_off:
                self.service.codex_observations.release(slot)
                with self.condition:
                    self._observation_queued = False
        self._queue_observation(remaining, written_only=written_only)

    def _recover_originals(self, turns):
        if not turns or self.stopping or self.service.stopped.is_set():
            return
        turns = list({turn["turn_id"]: turn for turn in turns}.values())
        if self.evidence_store is not None:
            self._record_answer_expirations()
        if slot := self.service.codex_observations.reserve(self._observation_after):
            turn_ids = self._read_originals(turns, slot)
        else:
            turn_ids = tuple(turn["turn_id"] for turn in turns)
        self._queue_observation(turn_ids, written_only=False)

    def _record_answer_expirations(self):
        now = codex_observation.time()
        with self.state.read() as db:
            expired = [turn for turn in pending_codex_answers(db, self.task_id)
                       if codex_observation.expiry_due(db, turn, now)]
        for turn in expired:
            with self._storage_write() as db:
                self._owned(db)
                self.guard.verify()
                _, ended = codex_observation.begin_probe(db, turn, now, self.epoch)
            if ended:
                self.service.changed()

    def _read_originals(self, turns, slot, *, queued=False):
        with self.condition:
            self._observation_slot = slot
            if queued:
                self._observation_queued = False
        try:
            for index, turn in enumerate(turns):
                if self.stopping or self.service.stopped.is_set() or (self.eof and self.driver is not None):
                    break
                self._recover_original(turn)
                if self.driver is None:
                    return tuple(saved["turn_id"] for saved in turns[index + 1:])
            if self.driver is not None:
                # The trigger can name a single turn. Once attached, the reader
                # can pick up the task's other unfinished answers as well.
                self._recover_pending_answers(excluding={turn["operation_id"] for turn in turns})
                if self.eof:
                    self._close_lost_connection()
                else:
                    self._retire_reader_if_done()
            return ()
        except BaseException:
            self._close_driver()
            raise
        finally:
            if self.driver is None:
                self._release_observation_slot()

    def _defer_answer_lookup(self, op):
        _, delay = self._answer_retries.get(op, (0, CODEX_OBSERVATION_RETRY_DELAY))
        self._answer_retries[op] = (self.service.clock() + delay, min(2 * delay, CODEX_OBSERVATION_RETRY_MAX))

    def _reserve_answer_probe(self, turn_id):
        public = self.service.codex_answer_requested(self.task_id, turn_id)
        with self.state.read() as db:
            pending = pending_codex_answers(db, self.task_id, turn_id=turn_id)
            if not pending:
                return float("inf")
            delay = codex_observation.delay_until_due(db, pending[0], codex_observation.time(), public=public)
        if delay > 0:
            return delay
        if public:
            self.service.codex_answer_requested(self.task_id, turn_id, consume=True)
        with self._storage_write() as db:
            self._owned(db)
            self.guard.verify()
            pending = pending_codex_answers(db, self.task_id, turn_id=turn_id)
            if not pending:
                return float("inf")
            delay, ended = codex_observation.begin_probe(db, pending[0], codex_observation.time(), self.epoch,
                                                        public=public)
        if ended:
            self.service.changed()
        if delay == 0:
            self._answer_probes_in_flight.add(turn_id)
        return delay

    def _start_answer_read(self, binding, needs_rpc):
        turn_id = binding.turn_id
        try:
            with self._native_action(binding.operation_id):
                pass
        except ToolError as exc:
            if not getattr(exc, "native_access_blocked", False):
                raise
            self._answer_probe_claims.discard(turn_id)
            self._finish_answer_probe(turn_id)
            delay = float("inf")
        else:
            if turn_id in self._answer_probe_claims:
                self._answer_probe_claims.remove(turn_id)
                return 0.0
            delay = self._reserve_answer_probe(turn_id) if needs_rpc else 0.0
        if delay == float("inf"):
            self.answer_reads.discard(binding.operation_id)
            self._retrying_answers.discard(binding.operation_id)
        return delay

    def _finish_answer_probe(self, turn_id):
        if turn_id not in self._answer_probes_in_flight:
            return
        with self._storage_write() as db:
            self._owned(db)
            codex_observation.finish_probe(db, self.task_id, turn_id, self.epoch, codex_observation.time())
        self._answer_probes_in_flight.remove(turn_id)
        self._answer_wake.set()

    def _finish_answer_read(self, binding):
        self._finish_answer_probe(binding.turn_id)

    def _recover_pending_answers(self, *, excluding=()):
        self._answer_wake.clear()
        if self.session_key is None or self.eof or self.stopping or self.service.stopped.is_set():
            return
        try:
            with self.state.read() as db:
                if self.evidence_store is not None and self.service._local_close(db, self._owned(db)):
                    self._answer_check_at = float("inf")
                    return
                pending = pending_codex_answers(db, self.task_id)
                if self.evidence_store is not None:
                    now = codex_observation.time()
                    delays = {turn["operation_id"]: codex_observation.delay_until_due(
                        db, turn, now, public=self.service.codex_answer_requested(self.task_id, turn["turn_id"]),
                    ) for turn in pending}
        except (OSError, sqlite3.Error, StateError):
            self._answer_check_at = self.service.clock() + CODEX_OBSERVATION_RETRY_DELAY
            return
        eligible = {turn["operation_id"] for turn in pending}
        self._answer_retries = {op: retry for op, retry in self._answer_retries.items() if op in eligible}
        next_check = float("inf")
        for turn in pending:
            if self.eof or self.stopping or self.service.stopped.is_set():
                break
            op = turn["operation_id"]
            now = self.service.clock()
            if self.driver.has_answer_read(turn["native_turn_id"]):
                if self.evidence_store is not None and delays[op] == 0:
                    self.driver.wake_queued_answer(turn["native_turn_id"])
                next_check = min(next_check, now + CODEX_OBSERVATION_RETRY_DELAY)
                continue
            if op in excluding:
                # A native item read may finish without emitting a repeated
                # diagnostic. Recheck its ownership even without a wakeup.
                next_check = min(next_check, now + CODEX_OBSERVATION_RETRY_DELAY)
                continue
            due = (now + delays[op] if self.evidence_store is not None
                   else self._answer_retries.get(op, (0,))[0])
            if due <= now:
                try:
                    self._recover_original(turn)
                except (OSError, sqlite3.Error, StateError, ToolError):
                    # Failure to record this attempt leaves the same durable
                    # duty and does not fail a different active operation.
                    if self.evidence_store is None and self._answer_retries.get(op, (0,))[0] <= self.service.clock():
                        self._defer_answer_lookup(op)
                due = self._answer_retries.get(op, (now + CODEX_OBSERVATION_RETRY_DELAY,))[0]
            next_check = min(next_check, due)
        self._answer_check_at = next_check

    def _recover_original(self, saved):
        op = saved["operation_id"]
        try:
            with self._native_action(op):
                pass
        except ToolError as exc:
            if not getattr(exc, "native_access_blocked", False):
                raise
            return
        turn_id = saved["turn_id"]
        saved_terminal = self.evidence_store is not None and saved["terminal_kind"] is not None
        answer_pending = saved["terminal_kind"] is not None
        steer_pending = False
        if saved_terminal:
            native_id = saved["native_turn_id"]
            if self.driver is not None and (self.driver.has_answer_read(native_id) or self.driver.has_steer_read(native_id)):
                return
            with self.state.read() as db:
                answer_pending = bool(pending_codex_answers(db, self.task_id, turn_id=turn_id))
                steer_pending = bool(self._pending_steers(db, turn_id))
                if not answer_pending and (
                    not steer_pending or codex_observation.steer_delay(db, saved, codex_observation.time()) > 0
                ):
                    return
            if answer_pending:
                if self._reserve_answer_probe(turn_id) > 0:
                    return
                self._answer_probe_claims.add(turn_id)
            else:
                with self._storage_write() as db:
                    self._owned(db)
                    self.guard.verify()
                    if codex_observation.begin_steer_probe(db, saved, codex_observation.time(), self.epoch) > 0:
                        return
                self._answer_probes_in_flight.add(turn_id)
        identity, status = (None, ProcessExit.UNKNOWN) if saved_terminal else original_process(saved, self.epoch)
        self._bind_connection()
        binding = self._binding(op, saved)
        old_epoch = json.loads(saved["native_binding_json"]).get("owner_epoch")
        owner_exited = self._took_over and type(old_epoch) is int and old_epoch < self.epoch
        recovered = None
        failure = None
        try:
            self._open_driver(binding, saved["thread_id"], read_only=True)
            recovered = self._run_driver(self.driver.recover_turn, self._driver_binding(binding),
                                         saved["client_user_message_id"], native_turn_id=saved["native_turn_id"],
                                         answer_pending=answer_pending, saved_terminal=saved_terminal,
                                         owner_exited=owner_exited)
            failure = self.driver.recovery_error
            if recovered and self.evidence_store is not None:
                self.driver.capture_turn_contexts(self._driver_binding(binding), recovered)
            if recovered and self.steering_available and not (saved_terminal and answer_pending):
                if not saved_terminal:
                    with self.state.read() as db:
                        steer_pending = bool(self._pending_steers(db, turn_id))
                if steer_pending:
                    self.driver.queue_steer_history(recovered)
        except (OSError, NativeError, ToolError, RuntimeError) as exc:
            failure = exc
            if answer_pending:
                unsupported = (isinstance(exc, CodexError) and isinstance(exc.raw_error, dict)
                               and exc.raw_error.get("code") == -32601)
                self._end_answer_observation(saved, getattr(exc, "code", None) or "native_history_unavailable",
                                             getattr(exc, "native_record_ref", None), unrecoverable=unsupported)
            elif not saved_terminal:
                self._failure(binding, exc, may_have_sent=True)
        finally:
            if self.driver is None or not (self.driver.has_answer_read(saved["native_turn_id"])
                                           or saved_terminal and self.driver.has_steer_read(saved["native_turn_id"])):
                self._answer_probe_claims.discard(turn_id)
                self._finish_answer_probe(turn_id)
            if self.evidence_store is None and saved["terminal_kind"] is not None:
                self._defer_answer_lookup(op)
        if saved_terminal:
            if self.driver is not None and self.driver.has_answer_read(saved["native_turn_id"]):
                self.answer_reads.add(op)
            if self.session_key is None:
                self._close_driver()
            return
        with self._storage_write() as db:
            task = self._owned(db)
            turn = turn_row(db, op, "codex")
            if turn["terminal_kind"] is None and not self._observing_recovered_turn(turn):
                if turn["native_turn_id"] is None:
                    set_outcome(db, op, provider="codex", native_prompt_send_unknown=True)
                if owner_exited and failure is not None and self.evidence_store is not None:
                    code = getattr(failure, "code", getattr(failure, "origin", "native_recovery_unverified"))
                    source = getattr(failure, "native_record_ref", None)
                    if record_native_recovery_failure(
                        db, self.state, task, op, turn, code=code, origin=getattr(failure, "origin", code),
                        raw_error=getattr(failure, "raw_error", None), source=source,
                        source_ref=f"codex_evidence:{source['event_id']}" if source is not None else None,
                    ):
                        self._takeover_retry_reason = code
                else:
                    reason = PROCESS_ALIVE if status is ProcessExit.ALIVE else "original_owner_exited"
                    finish_observation(db, op, "unknown", reason, provider="codex",
                                       supersede_unknown=status is ProcessExit.ALIVE)
                if owner_exited and self.evidence_store is not None:
                    # A notLoaded thread and its inProgress history entry can
                    # identify the turn for cancel without proving it is live.
                    other_active = self.driver is not None and self.driver.recovery_other_turn_active
                    if status is ProcessExit.EXITED and record_process_exit(db, self.state, task, turn, identity):
                        self._takeover_retry_reason = None
                    elif other_active:
                        set_outcome(db, op, provider="codex", capacity_hold_reason=OTHER_TURN_ACTIVITY)
                    else:
                        retain_capacity(db, task, op, identity, status)
            observed_terminal = recovered is not None and db.execute("""
                SELECT 1 FROM codex_evidence WHERE turn_id=? AND connection_id=? AND kind='terminal' LIMIT 1
                """, (turn["turn_id"], self.connection)).fetchone() is not None
            ends_pause = self.pause.observation_finished(db, task)
        if ends_pause:
            self.pause.reset()
        if observed_terminal:
            self.answer_reads.add(op)
        elif turn["terminal_kind"] is not None and recovered is not None and not self.eof:
            self._end_answer_observation(turn, "native_history_terminal_unconfirmed")
        if self.session_key is None:
            self._close_driver()
        self.service.changed()

    def _end_answer_observation(self, turn, reason, ref=None, *, unrecoverable=False):
        self.emit({**self._binding(turn["operation_id"], turn), "kind": "observation_ended",
                   "thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"],
                   "answer_read": True, "reason": reason, "native_record_ref": ref,
                   **({"observation_unrecoverable": True} if unrecoverable else {})})

    def _close_lost_connection(self):
        with self.state.read() as db:
            pending = pending_codex_answers(db, self.task_id)
        for turn in pending:
            attribution = json.loads(turn["outcome_json"]).get("answer_attribution") or {}
            if attribution.get("reason", "") in (*CODEX_ANSWER_POLL_REASONS, "native_received_prefix_pending"):
                self._end_answer_observation(turn, self.connection_loss)
        self._close_driver()
        return pending

    def _retire_reader_if_done(self):
        driver = self.driver
        if driver is None or driver.active_turn is not None:
            self._recovered_terminal_due = None
            return
        if self._native_projection_pending:
            return
        native_id = driver.recovered_turn
        if native_id is not None:
            now = monotonic()
            if self._recovered_terminal_due is None:
                # The thread can announce idle before the original turn's terminal frame.
                self._recovered_terminal_due = now + RECEIVE_DRAIN_TIMEOUT
            if now < self._recovered_terminal_due:
                return
        if self.answer_reads or driver.observing_steers():
            return
        refresh = ()
        if native_id is not None:
            with self._storage_write() as db:
                task = self._owned(db)
                if op := task["active_operation_id"]:
                    turn = turn_row(db, op, "codex")
                    if self._observing_recovered_turn(turn):
                        finish_observation(db, op, "unknown", "native_terminal_missing_after_idle", provider="codex")
                        refresh = (turn["turn_id"],)
        self._close_driver()
        self._queue_observation(refresh, written_only=True)
        self.service.changed()

    def _observing_recovered_turn(self, turn, *, require_active=False):
        if (turn is None or self.driver is None or self.eof or turn["terminal_kind"] is not None
                or turn["native_turn_id"] is None or self.session_key != turn["thread_id"]):
            return False
        native_id = self.driver.active_turn if require_active else self.driver.recovered_turn
        if native_id != turn["native_turn_id"]:
            return False
        proof = json.loads(turn["outcome_json"]).get("recovered_active") or {}
        return (proof.get("connection_id"), proof.get("owner_epoch")) == (self.connection, self.epoch)

    def _retire_after_terminal(self):
        event = self._terminal_for_retirement
        if event is None or self.stopping or self._failed_projections or self._native_projection_pending:
            return
        self._terminal_for_retirement = None
        operation = OperationRef("codex", self.task_id, event["operation_id"])
        terminal_ref = event["native_record_ref"]
        binding = self._driver_binding(event)
        native_id = event["native_turn_id"]
        self.guard.verify()
        with self.state.read() as db:
            task = self._owned(db)
            turn = turn_row(db, operation.operation_id, "codex")
            if turn is None or turn["terminal_seq"] != terminal_ref["event_id"]:
                return
            active = task["active_operation_id"] is not None
            if not active:
                facts = configuration_binding(self.state.state_root_id, operation, event, turn)
                evidence = {"binding": facts, "observed_at": utc_now(),
                            "source_ref": f"codex_evidence:{terminal_ref['event_id']}"}
                self._retirement = (operation, evidence, binding, native_id)
                self._retirement_source = terminal_ref
        if not active:
            try:
                with self.state.write(timeout=_RECEIVE_WRITE_ATTEMPT) as db:
                    self._owned(db)
                    self.evidence_store.record_retirement(db, operation, {
                        "owner_epoch": self.epoch, "state": "waiting", "write_released_at": None, "evidence": evidence,
                    })
            except (sqlite3.Error, StateError, ToolError, ValueError) as exc:
                self.service.retirements.report(exc, self.task_id)
        driver = self.driver
        if active:
            if driver is not None:
                driver.capture_turn_contexts(binding, native_id)
            return
        try:
            if driver is not None and not self.eof:
                deadline = monotonic() + RECEIVE_DRAIN_TIMEOUT
                # An admitted read of an older turn can share this writer's
                # connection. Drain it within the same retirement window.
                while ((driver.retirement_pending(native_id) or self._answer_probes_in_flight)
                       and (remaining := deadline - monotonic()) > 0):
                    self._run_driver(driver.poll, remaining)
        finally:
            self.stop()

    def _yield_retrying_observation(self):
        # Keep the original failure evidence and let a ready task use the slot
        # instead of retaining it indefinitely across the driver's retries.
        with self.state.read() as db:
            turns = tuple(turn["turn_id"] for turn in pending_codex_answers(db, self.task_id)
                          if turn["operation_id"] in self.answer_reads)
        self._close_driver()
        self._queue_observation(turns, written_only=True)
        self.service.changed()

    def _open_driver(self, binding, thread_id, *, read_only, permissions=None, **thread_settings):
        if self.driver is not None:
            return
        with self.state.read() as db:
            task = self._owned(db)
        startup = json.loads(task["startup_json"])
        if permissions is None:
            permissions = startup.get("permissions")
        settings = self.service.settings
        route = settings.get("agent_routes", {}).get("codex")
        self.read_only = True
        if read_only:
            self._observation_binding = binding.copy()
        self.driver = CodexDriver(
            workspace=task["workspace"], binary=settings.get("codex_binary") or "codex",
            home=route.home if route is not None else settings.get("codex_home"),
            connection_id=self.connection, owner_epoch=self.epoch,
            record=self.record, emit=self.emit, prepare_prompt=self.prepare_prompt,
            prepare_delta_commit=self.prepare_delta_commit,
            owner_guard=partial(self.owner_guard, connection=self.connection, epoch=self.epoch),
            prepare_callback_error=self.prepare_callback_error, reply_attempted=self.reply_attempted,
            permissions=permissions, nested_delegation=startup.get("nested_delegation", "allow"),
            steer_states=self._steer_states if self.steering_available else None,
            managed_turns=self.evidence_store is not None,
            start_answer_read=self._start_answer_read if self.evidence_store is not None else None,
            finish_answer_read=self._finish_answer_read if self.evidence_store is not None else None,
            observe_receive=self._invalidate_pause_candidate,
        )
        server = self.driver._server
        if (condition := getattr(server, "_condition", None)) is not None:
            self.pause.condition = condition
            server.receive_guard = self.pause.receive
        argv = getattr(server.transport, "argv", None)
        program_path = argv[0] if argv else self.driver.program["path"]
        server.transport.start = partial(self._start_transport, server.transport.start,
                                         binding["operation_id"], program_path)
        if self.evidence_store is not None:
            server.write = partial(self._write_driver_frame, server.write)
        with observe_transport_start(self._observe_transport):
            self._run_driver(self.driver.open, self._driver_binding(binding), thread_id=thread_id,
                             resume=thread_id is not None and not read_only, **thread_settings)
        if self.session_key is None:
            raise ToolError("native_protocol_unsupported", "Codex did not confirm the original native thread", **binding)

    def _observe_transport(self, transport):
        self.transport = transport
        if self.evidence_store is not None:
            self._process_tree = CodexProcessTree(transport.pid)
            self._writer_process_identity = transport.owned_writer_identity()
        if self._observation_slot is not None:
            self.service.codex_observations.started(self._observation_slot)
            transport.track_observation_processes()

    def _native_route(self):
        transport = self.transport
        if transport is None:
            return None
        user_home = transport.env.get("HOME") or os.path.expanduser("~")
        configured = transport.env.get("CODEX_HOME") or os.path.join(user_home, ".codex")
        return native_route("codex", transport.argv[0], os.path.join(transport.cwd, os.path.expanduser(configured)))

    def needs_native_launch(self):
        return self.driver is None or self.eof or (self.read_only and self.driver.resume_attempted)

    def begin(self, op, audit, *, settings_plan: SettingsPlan | None = None):
        with self.state.read() as db:
            task = self._owned(db)
            original_prompt = prompt_action(db, op, "codex")
            if task["active_operation_id"] != op or original_prompt["phase"] != "intent":
                return
            native_thread = json.loads(task["head_json"]).get("thread_id")
        if self.driver is not None and self.needs_native_launch():
            self._close_driver(defer_observation_check=True)
        resuming = native_thread is not None and (self.driver is None or self.read_only)
        self._bind_connection()
        binding = self._binding(op)
        try:
            with self._native_action(op):
                pass
            if (self.evidence_store is None) != (settings_plan is None):
                raise ToolError("native_settings_unavailable", "Codex needs the admitted settings and evidence store")
            permissions = None
            thread_settings = {}
            if settings_plan is not None:
                resolved = settings_plan["resolved"]
                permissions = {key.removeprefix("permissions."): value for key, value in resolved.items()
                               if key in {"permissions.sandbox", "permissions.approval_policy"} and value != "native"}
                if (service_tier := resolved.get("service_tier")) is not None:
                    thread_settings = {"service_tier": service_tier, "record_setting_effect": partial(
                        self._record_open_service_tier, op, original_prompt["action_id"],
                    )}
            if self.driver is None:
                self._open_driver(binding, native_thread, read_only=False, permissions=permissions, **thread_settings)
            else:
                if permissions is not None:
                    self.driver.check_permission_selection(permissions)
                if self.read_only:
                    self._run_driver(self.driver.resume, self._driver_binding(binding), **thread_settings)
            if self.read_only:
                raise ToolError("native_writer_unavailable", "Codex has not confirmed native write access", **binding)
            route = self._native_route()
            route_ref = {"entry_id": route.entry_id, "path": route.path} if route is not None else None
            with self._storage_write() as db:
                task = self._owned(db)
                prompt = prompt_action(db, op, "codex")
                if task["active_operation_id"] != op or prompt["phase"] != "intent":
                    return
                operation = operation_row(db, op, "codex")
                configuration = json.loads(task["head_json"]).get("configuration", {})
                turn = db.execute("""
                    INSERT INTO codex_task_turn(turn_id,task_id,operation_id,thread_id,client_user_message_id,connection_id,
                      session_prompt_seq,native_binding_json,outcome_json,answer_characters,answer_sha256)
                    VALUES(?,?,?,?,?,?,(SELECT coalesce(max(session_prompt_seq),0)+1 FROM codex_task_turn WHERE task_id=?),
                      ?,?,0,?) RETURNING *
                    """, (new_id(), self.task_id, op, self.session_key, new_id(), self.connection, self.task_id,
                          dumps({"owner_epoch": self.epoch, "agent_route": route_ref, "program": self.driver.program,
                                 "program_identity": self._catalog_program_identity,
                                 "configuration_head": {"configuration": configuration}}),
                          dumps({"started_at": utc_now()}), EMPTY_SHA)).fetchone()
                if settings_plan is not None:
                    operation_ref = OperationRef("codex", self.task_id, op)
                    scope = configuration_binding(self.state.state_root_id, operation_ref, binding, turn)
                    initialize_configuration(db, self.evidence_store, operation_ref, scope, settings_plan,
                                             operation["accepted_at"])
            binding = self._binding(op, turn, prompt) | {"attempt_no": prompt["attempt_no"] + 1}
            audit.bind(turn_id=turn["turn_id"], action_id=prompt["action_id"])
            self.service.changed()
            startup = json.loads(task["startup_json"])
            settings = {key: startup[key] for key in ("model", "reasoning_effort") if key in startup}
            if settings_plan is not None:
                settings = self._run_driver(self.driver.verify_settings, self._driver_binding(binding),
                                            settings_plan["resolved"], partial(self._setting_effects, binding, scope))
                with self._storage_write() as db:
                    self._owned(db)
                    initialize_configuration(db, self.evidence_store, operation_ref, scope, settings_plan, utc_now(),
                                             native_defaults=settings)
            if context := operation["prompt_context"]:
                settings["context"] = context
            if version := self.driver.program["version"]:
                audit.record_native_version(version)
            with audit.measure("native_write"):
                native_id = self._run_driver(self.driver.start_turn, self._driver_binding(binding),
                                             turn["client_user_message_id"], operation["prompt_text"], **settings)
            if native_id is not None:
                self.service.settings["codex_catalog_workspace"] = task["workspace"]
            if settings_plan is not None and native_id is not None:
                try:
                    self._run_driver(self.driver.read_turn_configuration, self._driver_binding(binding), native_id)
                except CodexError:
                    # The prompt is already bound. Keep the missing setting as
                    # unknown and retain the independently captured RPC evidence.
                    pass
        except (OSError, NativeError, ToolError, RuntimeError) as exc:
            code = getattr(exc, "code", None)
            if code == "native_receipt_unavailable":
                self._remember_uncaptured_write(binding, exc, audit)
            elif not (code == "native_owner_conflict" and getattr(exc, "origin", None) == "native_rpc_error"):
                # A native resume conflict already settled this unsent operation with its original RPC evidence.
                self._failure(binding, exc, may_have_sent="action_id" in binding)
        finally:
            driver = self.driver
            if driver is not None and driver.receiving_stopped and not self.stopping:
                # A failed handshake already closed the transport. Detach it
                # after the failed operation has been recorded on that connection.
                self._close_driver(defer_observation_check=True)
                self.service.changed()
            elif resuming and driver is not None and driver.writable:
                self._recover_pending_answers(excluding={op})

    def _record_open_service_tier(self, op, action_id, method, value, state, source):
        binding = self._binding(op) | {"action_id": f"{action_id}/{method}/{self.connection}"}
        operation = OperationRef("codex", self.task_id, op)
        scope = configuration_binding(self.state.state_root_id, operation, binding)
        if self.session_key is not None:
            scope["native_session_id"] = self.session_key
        self._setting_effects(binding, scope, {"service_tier": value}, {"service_tier": state}, source)

    def _setting_effects(self, binding, scope, values, states, source):
        operation = OperationRef("codex", self.task_id, binding["operation_id"])
        with self._storage_write(self._event_write) as db:
            self.guard.verify()
            task = self._owned(db)
            if task["active_operation_id"] != operation.operation_id:
                raise ToolError("binding_mismatch", "Codex settings no longer belong to the active operation")
            evidence = {"binding": scope, "observed_at": utc_now(),
                        "source_ref": f"codex_evidence:{source['event_id']}" if source else None}
            for field, value in values.items():
                self.evidence_store.record_setting_effect(db, operation, {
                    "action_id": f"{binding['action_id']}/{field}", "field": field, "value": value,
                    "state": states[field], "evidence": evidence,
                })

    def _arm(self, db, action, turn, **facts):
        target = json.loads(action["target_json"]) | {"thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"],
                   "connection_id": self.connection, "owner_epoch": self.epoch, **facts}
        db.execute("UPDATE codex_action SET turn_id=?,target_json=? WHERE action_id=?",
                   (turn["turn_id"], dumps(target), action["action_id"]))
        return transition_action(db, action, "attempting", provider="codex")

    def _steer_states(self, binding):
        with self.state.read() as db:
            return codex_steering.states(db, self.task_id, binding.turn_id)

    def steer(self, audit, key, fingerprint, instruction, op):
        if self.driver is not None and self.driver.writable and not self.stopping:
            try:
                self._run_driver(self.driver.drain_received)
            except (NativeError, ReceiveStopped) as exc:
                raise codex_steering.not_active(self.task_id, None) from exc
        with policy_lock(self.state.root), self.service._admission(audit) as db:
            if original := codex_steering.lookup(db, key, fingerprint):
                return codex_steering.receipt(original, True)
            task = self._owned(db)
            turn = turn_row(db, op, "codex")
            if task["current_operation_id"] != op:
                raise codex_steering.not_active(self.task_id, turn, operation_id=op)
            self.service._check_steer_permissions(db, task, op)
            if (turn is None or turn["native_turn_id"] is None or turn["terminal_kind"] is not None
                    or task["active_operation_id"] != op or self.read_only or self.eof or self.driver is None
                    or self.connection != turn["connection_id"] or self.session_key != turn["thread_id"]):
                raise codex_steering.not_active(self.task_id, turn, operation_id=op)
            binding = self._binding(op, turn)
            try:
                self.driver.check_steer(self._driver_binding(binding), turn["native_turn_id"])
            except NativeError as exc:
                if getattr(exc, "code", "") == "permission_not_applied":
                    raise ToolError("permission_not_applied", str(exc), task_id=self.task_id,
                                    operation_id=op, turn_id=turn["turn_id"]) from exc
                raise codex_steering.not_active(self.task_id, turn) from exc
            row = codex_steering.admit(db, turn, key, fingerprint, instruction,
                                       connection=self.connection, epoch=self.epoch)
            clear_pause(db, "codex", self.task_id, "steer", operation_id=op)
            audit.admit(db, **binding)
        self.pause.reset()
        self.service.changed()
        binding["steer_id"] = row["steer_id"]
        failure = None
        try:
            with audit.measure("native_write"):
                self._run_driver(self.driver.steer, self._driver_binding(binding), turn["native_turn_id"],
                                 row["client_user_message_id"], instruction)
        except (NativeError, ToolError, ReceiveStopped) as exc:
            failure = exc
        with self._storage_write() as db:
            latest = codex_steering.lookup(db, key, fingerprint)
            if failure is not None and getattr(failure, "write_status", None) == "not_written":
                codex_steering.save(db, latest, {"kind": "local_not_written", "code": getattr(failure, "code", None)},
                                    "not_written")
                latest = codex_steering.lookup(db, key, fingerprint)
        self.service.changed()
        if latest["state"] == "send_unknown":
            self.driver.queue_steer_history(turn["native_turn_id"])
        return codex_steering.receipt(latest, False)

    def _prepare_recovered_cancel(self, op, audit):
        with self.state.read() as db:
            task = self._owned(db)
            turn = turn_row(db, op, "codex")
            action = by_scope(db, f"cancel:{op}", "codex")
        if (task["current_operation_id"] != op or turn is None or turn["terminal_kind"] is not None
                or action is not None and action["phase"] != "not_sent"):
            return
        observed = self._observing_recovered_turn(turn, require_active=True)
        if not observed and self._observing_recovered_turn(turn):
            raise ToolError("recovery_unavailable", "The original Codex turn is awaiting terminal evidence",
                            task_id=self.task_id, operation_id=op, reason="native_terminal_pending")
        outcome = json.loads(turn["outcome_json"])
        if not observed and not (outcome.get("recovery_candidate") or outcome.get("recovered_active")):
            return
        if observed and not self.read_only:
            return

        # An unloaded reader can identify the original round in history. Only
        # a freshly acquired native writer can establish whether it can interrupt it.
        reopen = self.needs_native_launch()
        try:
            with audit.measure("native_recovery"):
                if reopen:
                    self._close_driver()
                    self._bind_connection()
                    self._open_driver(self._binding(op, turn), turn["thread_id"], read_only=False)
                elif self.read_only:
                    self._run_driver(self.driver.resume, self._driver_binding(self._binding(op, turn)))
                if reopen or not observed:
                    self._recover_original(turn)
                    with self.state.read() as db:
                        current = turn_row(db, op, "codex")
                    if current["terminal_kind"] is None and not self._observing_recovered_turn(current, require_active=True):
                        raise ToolError("recovery_unavailable", "The original active Codex turn could not be verified",
                                        task_id=self.task_id, operation_id=op, reason="native_turn_activity_unverified")
        except NativeError as exc:
            if reopen or not observed:
                self._close_driver()
            raise ToolError(getattr(exc, "code", "recovery_unavailable"), "Could not resume the original Codex thread for cancel",
                            task_id=self.task_id, operation_id=op, reason=exc.origin) from exc
        except ToolError:
            if reopen or not observed:
                self._close_driver()
            raise

    def cancel(self, op, audit):
        if self._took_over:
            self._prepare_recovered_cancel(op, audit)
        with self.service._admission(audit) as db:
            task = self._owned(db)
            turn = turn_row(db, op, "codex")
            action = by_scope(db, f"cancel:{op}", "codex")
            if (task["active_operation_id"] != op or turn is not None and turn["terminal_kind"] is not None
                    or action is not None and action["phase"] != "not_sent"):
                return self.service._control_reply(db, task, op, action, action is not None, audit)
            prompt = prompt_action(db, op, "codex")
            if prompt["phase"] == "intent":
                action = add_action(db, task, op, None, "cancel", f"cancel:{op}", {"owner_epoch": self.epoch}, audit)
                audit.admit(db, provider="codex", task_id=self.task_id, operation_id=op, action_id=action["action_id"])
                action = transition_action(db, action, "not_sent", provider="codex", write_status="not_written")
                finish_observation(db, op, "interrupted", "cancel_before_send", provider="codex")
                return self.service._control_reply(db, task_row(db, self.task_id), op, action, False, audit)
            if (turn is None or turn["native_turn_id"] is None
                    or turn["connection_id"] != self.connection and not self._observing_recovered_turn(turn, require_active=True)
                    or self.driver is None or self.eof or self.read_only):
                raise ToolError("binding_mismatch", "The original Codex turn has no writable native binding",
                                task_id=self.task_id, operation_id=op, turn_id=turn["turn_id"] if turn else None)
            if action is None:
                action = add_action(db, task, op, turn["turn_id"], "cancel", f"cancel:{op}", {}, audit)
            action = self._arm(db, action, turn)
            clear_pause(db, "codex", self.task_id, "cancel", operation_id=op)
            audit.admit(db, provider="codex", task_id=self.task_id, operation_id=op, turn_id=turn["turn_id"],
                        action_id=action["action_id"])
            set_outcome(db, op, provider="codex", state="stopping")
        self.pause.reset()
        binding = self._binding(op, turn, action) | {"thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"]}
        self._send_control(binding, partial(self.driver.interrupt, native_turn_id=turn["native_turn_id"]), audit)
        return self._control_result(op, action, audit)

    def respond(self, arguments, audit):
        request_id = arguments["request_id"]
        with self.state.read() as db:
            task = self._owned(db)
            op = task["current_operation_id"]
            turn = turn_row(db, op, "codex")
            request = db.execute("SELECT * FROM codex_interaction WHERE task_id=? AND request_id=?",
                                 (self.task_id, request_id)).fetchone()
            if (request is None or request["operation_id"] != op or task["active_operation_id"] != op
                    or request["connection_id"] != self.connection
                    or turn is None or turn["terminal_kind"] is not None
                    or self.driver is None or self.eof or self.read_only):
                raise ToolError("binding_mismatch", "The original Codex request is closed or unavailable",
                                task_id=self.task_id, request_id=request_id)
            review = json.loads(request["review_json"])
            state = request["state"]
            if state == "conflict" or (state == "unrespondable" and review.get("withdrawal_ref")):
                raise ToolError("permission_changed", "The original Codex request scope has changed",
                                task_id=self.task_id, request_id=request_id)
            if state not in {"pending", "reply_written", "reply_unknown"}:
                raise ToolError("binding_mismatch", "The original Codex request is closed or unavailable",
                                task_id=self.task_id, request_id=request_id)
            scope = f"reply:{op}:{request_id}"
            action = by_scope(db, scope, "codex")
            want = arguments.get("review_sha256")
            if want is not None and want != review["review_sha256"]:
                raise ToolError("permission_changed", "The original Codex request scope has changed",
                                task_id=self.task_id, request_id=request_id)
            if action is not None and action["phase"] != "not_sent":
                if json.loads(action["target_json"]).get("input_sha256") != audit.input_sha256:
                    raise ToolError("permission_changed", "An answer is already bound to this Codex request",
                                    task_id=self.task_id, request_id=request_id)
                return {**self.service._control_reply(db, task, op, action, True, audit), "request_id": request_id}
        decision = {key: arguments[key] for key in ("option_id", "action", "content") if key in arguments}
        try:
            callback = decode_callback(request["method"], review["params"], review.get("file_changes"))
            build_reply(callback, option_id=decision.get("option_id"), action=decision.get("action", "accept"),
                        content=decision.get("content"))
        except CodexError as exc:
            raise ToolError(exc.code, str(exc), task_id=self.task_id, request_id=request_id) from exc

        original = review["request"]
        with self.service._admission(audit) as db:
            task = self._owned(db)
            current = db.execute("SELECT state,generation,review_json FROM codex_interaction WHERE request_id=?",
                                 (request_id,)).fetchone()
            if (op != task["current_operation_id"] or op != task["active_operation_id"]
                    or self.eof or self.stopping or self.read_only):
                raise ToolError("binding_mismatch", "The original Codex request is closed or unavailable",
                                task_id=self.task_id, request_id=request_id)
            if current is None or tuple(current) != (request["state"], request["generation"], request["review_json"]):
                raise ToolError("permission_changed", "The original Codex request scope has changed",
                                task_id=self.task_id, request_id=request_id)
            if action is None:
                action = add_action(db, task, op, turn["turn_id"], "reply", scope, {}, audit, request_id=request_id)
            action = self._arm(db, action, turn, generation=request["generation"], input_sha256=audit.input_sha256)
            clear_pause(db, "codex", self.task_id, "respond", operation_id=op, record=True)
            audit.admit(db, provider="codex", task_id=self.task_id, operation_id=op, turn_id=turn["turn_id"],
                        action_id=action["action_id"])
        self.pause.reset()
        binding = self._binding(op, turn, action) | {"thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"]}
        self._send_control(binding, partial(self.driver.respond, request=original, scope_sha256=review["scope_sha256"],
                                            **decision), audit)
        return {**self._control_result(op, action, audit), "request_id": request_id}

    def _send_control(self, binding, send, audit):
        try:
            with audit.measure("native_write"):
                self._run_driver(send, self._driver_binding(binding))
        except (NativeError, ToolError, RuntimeError, OSError) as exc:
            if getattr(exc, "code", None) == "native_receipt_unavailable":
                self._remember_uncaptured_write(binding, exc, audit)
                return
            status = getattr(exc, "write_status", None)
            if status is None:
                status = "not_written" if isinstance(exc, ToolError) and not exc.may_have_sent else "unknown"
            self.emit({**binding, "kind": "write_receipt", "evidence_kind": "transport_receipt", "write_status": status})
            if isinstance(exc, ToolError):
                raise
            if code := getattr(exc, "code", None):
                raise ToolError(code, str(exc), may_have_sent=status != "not_written", **binding) from exc

    def _remember_uncaptured_write(self, binding, error, audit):
        status = getattr(error, "write_status", "unknown")
        with self.state.read() as db:
            action = by_action(db, binding.get("action_id"), "codex")
        if action is not None and action["attempt_no"] == binding.get("attempt_no"):
            self.service.retain_write(action, status)
            audit.record_error("native_receipt", "audit_unavailable", str(error), action_id=action["action_id"])
        self.service.changed()

    def _control_result(self, op, action, audit):
        with self.state.read() as db:
            return self.service._control_reply(db, task_row(db, self.task_id), op,
                                               by_action(db, action["action_id"], "codex"), False, audit)

    def _model_effort_alternatives(self, db, task, operation_id):
        from chancery.agents.catalog import observation_stale

        selected = db.execute("""
            SELECT coalesce(json_extract(c.requested_json,'$.model.value'),
                            json_extract(a.selection_json,'$.settings.resolved.model'))
            FROM v026_operation a LEFT JOIN v026_turn_configuration c USING(provider,task_id,operation_id)
            WHERE a.provider='codex' AND a.task_id=? AND a.operation_id=?
        """, (self.task_id, operation_id)).fetchone()
        lookup = self.service.settings.get("codex_catalog_lookup")
        route = self.service.settings.get("agent_routes", {}).get("codex")
        observed = (lookup(route, workspace=task["workspace"],
                           program=(self.driver.program["path"], self._catalog_program_identity))
                    if lookup is not None and route is not None and self.driver is not None else None)
        efforts = observed.efforts(selected[0]) if selected and observed is not None and not observation_stale(observed) else None
        return ({"available_efforts": list(efforts)} if efforts is not None else
                {"available_efforts_reason": "native_effort_menu_not_observed_for_model"})

    def _failure(self, binding, error, *, may_have_sent):
        op = binding["operation_id"]
        with self.state.read() as db:
            prompt = prompt_action(db, op, "codex")
            turn = turn_row(db, op, "codex")
        status = "not_written"
        if prompt["phase"] not in {"not_sent", "intent"}:
            status = json.loads(prompt["receipt_json"] or "{}").get("write_status", "unknown")
            if status == "unknown" and turn is not None and turn["prompt_rpc_json"] is None:
                # Business bytes require the typed outbound intent, even if a query RPC failed.
                status = "not_written"
        code = getattr(error, "code", getattr(error, "origin", "native_connection_lost"))
        diagnosis = {"code": code, "message": str(error)}
        if method := getattr(error, "method", None):
            diagnosis["method"] = method
        if raw_error := getattr(error, "raw_error", None):
            diagnosis["raw_error"] = raw_error
        service_tier = getattr(error, "service_tier", False)
        model_mismatch = code == "native_settings_mismatch" and not service_tier
        if status == "not_written" and (model_mismatch or getattr(error, "model_settings_rejected", False)):
            with self.state.read() as db:
                diagnosis.update(self._model_effort_alternatives(db, task_row(db, self.task_id), op))
        if "action_id" in binding and prompt["phase"] != "intent":
            receipt_diagnosis = {**diagnosis, "method": "turn/start"} if status == "not_written" else {}
            if receipt_diagnosis and service_tier:
                receipt_diagnosis["settings_dimension"] = "service_tier"
            self.emit({**binding, "kind": "write_receipt", "evidence_kind": "transport_receipt",
                       "write_status": status, **receipt_diagnosis})
        evidence = {key: binding[key] for key in ("provider", "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch")}
        rpc_write = getattr(error, "rpc_write_status", None)
        if rpc_write is not None:
            diagnosis.update(write_status=rpc_write, write_status_scope="native_rpc")
        self.emit({**evidence, **diagnosis, "kind": "observation_ended",
                   "native_record_ref": getattr(error, "native_record_ref", None),
                   "native_prompt_send_unknown": may_have_sent and status != "not_written"
                   and (turn is None or turn["native_turn_id"] is None), "not_sent": status == "not_written"})

    def _close_driver(self, *, defer_observation_check=False):
        self.pause.disconnect(reason="eof" if self.eof else "disconnect")
        driver, self.driver = self.driver, None
        tree, self._process_tree = self._process_tree, None
        self._writer_process_identity = None
        resources = None
        try:
            if driver is not None:
                try:
                    if self.read_only and self.transport is not None and self._observation_slot is not None:
                        self.transport.stop_writes(observation=True)
                        if not defer_observation_check and self.transport.process_tracker is not None:
                            self.transport.process_tracker.observe_retiring()
                finally:
                    if tree is not None:
                        tree.sample()
                    resources = driver.shutdown() or {}
                if tree is not None:
                    resources.update(tree.wait_for_exit(RECEIVE_DRAIN_TIMEOUT))
                self._last_resources = resources
                if self._retirement is not None:
                    _, _, binding, native_id = self._retirement
                    driver.capture_turn_contexts(binding, native_id)
        finally:
            self._release_observation_slot(closed=True, defer_check=defer_observation_check)
            if driver is not None and self.read_only:
                self._observation_after = self.service.clock() + self._observation_delay
                self._observation_delay = min(CODEX_OBSERVATION_RETRY_MAX, 2 * self._observation_delay)
            self.transport = None
            self._observation_binding = None
            self._recorded_callback = None
            self.session_key = None
            self.connection = None
            self.answer_reads.clear()
            self._retrying_answers.clear()
            self._answer_retries.clear()
            self._answer_check_at = float("inf")
            self._recovered_terminal_due = None
            self._answer_wake.clear()
            self._native_projection_pending = False
            self._failed_projections.clear()
        self._answer_probe_claims.clear()
        for turn_id in tuple(self._answer_probes_in_flight):
            self._finish_answer_probe(turn_id)
        if resources is not None:
            # Readers can schedule another generation once the released
            # transport is visible in the durable resource snapshot.
            fields = {key: resources[key] for key in ("pid", "process_started", "process_exited", "process_exit_code",
                                                    "transport_open", "resources_released", "stdout_eof",
                                                    "process_tree_exit", "codex_child_processes",
                                                    "receive_observation") if key in resources}
            if (stderr := resources.get("stderr")) is not None:
                fields["stderr"] = {**stderr, "tail": "", "observation": "retained"}
                if "receive_observation" in resources:
                    fields["stderr"]["receive_observation"] = resources["receive_observation"]
            if self.stopping and self._retirement is not None:
                # Publish the final snapshot together with retirement. Neither
                # the task lock nor its receipt depends on the SQLite writer.
                self._pending_resource_head = {key: value for key, value in fields.items()
                                               if key != "codex_child_processes"}
            else:
                write = self.state.write if self.stopping else self._storage_write
                with write() as db:
                    self._owned(db)
                    update_task_head(db, self.task_id, **fields)

    def _release_observation_slot(self, *, closed=False, defer_check=False):
        slot, self._observation_slot = self._observation_slot, None
        if slot is None:
            return
        if closed and self.read_only and self.transport is not None and self._observation_binding is not None:
            inspect = (self.transport.deferred_observation_exit() if defer_check else self.transport.observation_exit)
            self.service.codex_observations.release(
                slot, inspect=inspect,
                diagnose=partial(self._record_observation_exit, self._observation_binding),
            )
        else:
            self.service.codex_observations.release(slot)

    def _record_observation_exit(self, binding, state, processes, seconds):
        alive = state is ProcessExit.ALIVE
        kind = "observation_cleanup_incomplete" if alive else "observation_slot_released"
        diagnostic = {
            "code": "native_observation_cleanup_incomplete" if alive else "native_observation_exit_unverified",
            "connection_id": binding["connection_id"], "owner_epoch": binding["owner_epoch"],
            "operation_id": binding["operation_id"], "turn_id": binding["turn_id"],
            **({"process_exited": False if any(p["exit_state"] == "alive" for p in processes) else None,
                "slot_retained": True, "processes": processes} if alive
               else {"process_exited": None, "quarantine_seconds": seconds}),
            "recorded_at": utc_now(),
        }
        try:
            with self._event_gate, self.state.write() as db:
                task = self._owned(db)
                self.guard.verify()
                ref = codex_event(db, task, {**binding, "kind": kind, **diagnostic})
                if ref is not None:
                    update_task_head(db, self.task_id, observation_slot_diagnostic={**diagnostic, "native_record_ref": ref})
                    self.service.changed()
                    return
        except (ToolError, StateError, sqlite3.Error, OSError):
            pass
        # Keep the scheduler live if the root can no longer accept the diagnosis.
        try:
            print(dumps({"task_id": self.task_id, **diagnostic}), file=sys.stderr)
        except (OSError, ValueError):
            pass

    def _release(self):
        try:
            self._close_driver()
        finally:
            if self.epoch is not None:
                self._release_owner()

    def _release_owner(self):
        with self.state.read() as db:
            task = self._owned(db)
            self._release_scope = self._retirement_scope(db, task)
            active = task["active_operation_id"] is not None
        if not active and self._release_scope is not None:
            return
        try:
            with self.state.write(timeout=_RECEIVE_WRITE_ATTEMPT) as db:
                self._clear_released_owner(db, self._owned(db))
        except sqlite3.Error as exc:
            if not write_busy(exc):
                raise
            # This is local observation cleanup. A retirement receipt itself
            # replays resource facts only, even when the writer has changed.
            self.service.deferred_writes.submit(("owner_observation", self.task_id, self.epoch), self._save_owner_exit)

    def _save_owner_exit(self):
        with self.state.write(timeout=_RECEIVE_WRITE_ATTEMPT) as db:
            task = task_row(db, self.task_id)
            if (task["owner_id"], task["owner_epoch"]) == (self.service.instance_id, self.epoch):
                self._clear_released_owner(db, task)

    def _retirement_scope(self, db, task):
        if self._retirement is not None:
            return self._retirement[:2]
        if self._took_over and self.evidence_store is not None:
            op = task["current_operation_id"]
            operation = OperationRef("codex", self.task_id, op)
            binding = configuration_binding(self.state.state_root_id, operation, {"owner_epoch": self.epoch},
                                            turn_row(db, op, "codex"))
            return operation, {"binding": binding}

    def _clear_released_owner(self, db, task):
        if op := task["active_operation_id"]:
            turn = turn_row(db, op, "codex")
            prompt = prompt_action(db, op, "codex")
            if turn is not None and turn["native_turn_id"] is None and prompt["phase"] not in {"intent", "not_sent"}:
                set_outcome(db, op, provider="codex", native_prompt_send_unknown=True)
                if self.evidence_store is not None:
                    self.evidence_store.mark_send_unknown(db, OperationRef("codex", self.task_id, op))
            finish_observation(db, op, "interrupted", "controller_stopped", provider="codex")
        db.execute("""
            UPDATE codex_task SET owner_id=NULL,revision=revision+1
            WHERE task_id=? AND owner_id=? AND owner_epoch=?
        """, (self.task_id, self.service.instance_id, self.epoch))

    def retirement_scope(self):
        if self._release_scope is None:
            return None
        _, evidence = self._release_scope
        resources = {key: self._last_resources[key] for key in (
            "transport_open", "process_tree_exit", "resources_released", "codex_child_processes",
        ) if key in (self._last_resources or {})}
        if self._pending_resource_head is not None:
            resources["head"] = self._pending_resource_head
        return {"evidence": {**evidence, "observed_at": utc_now()}, "resources": resources,
                "source": self._retirement_source}

    def finish_released_retirement(self, released_at):
        directory_fd, receipt = self.retirement_receipt
        self.service.retirements.apply(directory_fd, receipt, store=self.evidence_store,
                                       record_codex=lambda db, task, _: self._finish_retirement(db, task, released_at))

    def _finish_retirement(self, db, task, released_at):
        _, receipt = self.retirement_receipt
        return record_codex_resources(db, task, receipt, event=codex_event)
