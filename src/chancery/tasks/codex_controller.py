"""Own a Codex task and bridge app-server to the durable event projection."""

from collections import deque
from contextlib import contextmanager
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

from chancery.agents.probe import record_app_server_launch
from chancery.agents.routes import native_route, program_file_identity, resolve_codex_app_server
from chancery.codex_permissions import check_task_permissions
from chancery.common import ToolError, dumps, rpc_id, utc_now
from chancery.native import NativeError
from chancery.native.codex import CodexError
from chancery.native.codex.connection import child_environment
from chancery.native.process import ProcessExit
from chancery.native.transport import observe_transport_start
from chancery.state import StateError
from . import codex_steering
from .codex import (
    RECEIVE_DRAIN_TIMEOUT, CodexBinding, CodexDriver, ReceiveStopped, ReceiveWriteBusy, receive_write_busy,
)
from .codex_projection import codex_event, codex_reply_attempted, codex_request_key, publish_progress, recorded_callback_scope
from .controller import ControllerRetired, _TaskWorker
from .records import (
    CODEX_ANSWER_POLL_REASONS, EMPTY_SHA, action_binding, add_action, by_action, by_scope,
    finish_observation, has_steer_storage, new_id, operation_row, owner_check, pending_codex_answers, prompt_action,
    set_outcome, task_row, transition_action, turn_row, unconfirmed_codex_turns, update_task_head,
)

CODEX_OBSERVATION_RETRY_DELAY = 0.5
CODEX_OBSERVATION_RETRY_MAX = 30.0
_RECEIVE_WRITE_ATTEMPT = 0.25


class CodexController(_TaskWorker):
    """Own a Codex task and bridge the native driver to the durable event projection."""

    def __init__(self, service, task_id, guard, epoch=None, *, defer_takeover_observation=False):
        self.service, self.state, self.task_id = service, service.state, task_id
        with self.state.read() as db:
            self.steering_available = has_steer_storage(db)
        self.guard, self.epoch = guard, epoch
        self.condition = Condition()
        self.inbox = deque()
        self._event_gate = Lock()
        self.thread = Thread(target=self._run, name=f"chancery-codex-{task_id[:8]}", daemon=True)
        self.connection = None
        self.session_key = None
        self.transport = None
        self.driver = None
        self._app_server_file_identity = None
        self._recorded_callback = None
        self._native_projection_pending = False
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
        self._defer_takeover_observation = defer_takeover_observation
        self._observation_queued = False
        self._observation_slot = None
        self._observation_binding = None
        self._observation_after = 0.0
        self._observation_delay = CODEX_OBSERVATION_RETRY_DELAY
        self.stopping = False
        self._receive_stop_deadline = None
        self._receiving_driver = None
        self._stopping_driver = None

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
                driver.stop_receiving(self._receive_stop_deadline)
                self._stopping_driver = driver
            self.condition.notify_all()

    def join_after_stop(self, timeout):
        super().join_after_stop(timeout)
        if self._stopping_driver is not None:
            self._stopping_driver.report_unretained_receives()

    def sample_native(self, now):
        pass

    def schedule_observation(self, turn_id):
        if self.wake_pending_answers():
            if self.steering_available:
                self.post(lambda: self._observe_steers(turn_id))
            return
        self._queue_observation((turn_id,), written_only=True)

    def _pending_steers(self, db, turn_id=None):
        if self.steering_available:
            return codex_steering.pending_turns(db, self.task_id, turn_id)
        return []

    def _observe_steers(self, turn_id):
        with self.state.read() as db:
            turns = self._pending_steers(db, turn_id)
        for turn in turns:
            if self.driver is not None and self.session_key is not None and not self.eof:
                if not self.driver.queue_steer_history(turn["native_turn_id"]):
                    self._recover_original(turn)

    def wake_pending_answers(self):
        if self.driver is None or self.session_key is None or self.eof or self.stopping:
            return False
        self._answer_wake.set()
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
        # A single driver step may store several inputs before applying their effects.
        if self._native_projection_pending and not self._failed_projections:
            try:
                with self._event_write(receive=True) as db:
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
        return result

    def _run(self):
        try:
            while True:
                with self.condition:
                    if self.driver is None:
                        self.condition.wait_for(lambda: self.stopping or self.inbox)
                    if self.stopping:
                        pending = list(self.inbox)
                        self.inbox.clear()
                        for _, future in pending:
                            future.set_exception(ControllerRetired(self.task_id))
                        break
                    work = self.inbox.popleft() if self.inbox else None
                if work is None:
                    self._poll()
                    continue
                fn, future = work
                try:
                    future.set_result(fn())
                except Exception as exc:
                    future.set_exception(exc)
            if self.driver is not None:
                self.driver.retain_queued_receives()
        finally:
            try:
                self._release()
            finally:
                self.service.released(self)

    def _owned(self, db):
        return owner_check(db, self.task_id, self.service.instance_id, self.epoch)

    def _bind_connection(self):
        if self.connection is not None:
            return
        connection = new_id()
        with self.state.write() as db:
            self.guard.verify()
            self._owned(db)
            db.execute("INSERT INTO codex_connection VALUES(?,?,?,?)", (connection, self.task_id, self.epoch, utc_now()))
            update_task_head(db, self.task_id, pid=None, process_started=None, process_exited=None,
                             process_exit_code=None, transport_open=None, resources_released=None, stdout_eof=None,
                             stderr=None)
        self.eof = False
        self.connection_loss = None
        self.observed_read_only = False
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

    def record(self, evidence):
        event = self._driver_event(evidence)
        envelope = {key: event[key] for key in self._binding(None) if key in event}
        for key in ("action_id", "attempt_no"):
            if event.get(key) is not None:
                envelope[key] = event[key]
        ref = self.emit({**envelope, "kind": "native_record", "raw": event})
        if ref is None:
            raise ToolError("audit_unavailable", "Could not commit the bound Codex record", **envelope)
        self._recorded_callback = recorded_callback_scope(event)
        return ref

    @contextmanager
    def _event_write(self, *, receive=False):
        if not receive:
            with self._event_gate, self.state.write() as db:
                yield db
            return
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

    def emit(self, event):
        event = self._driver_event(event)
        if self.connection is None or event.get("connection_id") != self.connection:
            return None
        tracker = self.transport.process_tracker if self.transport is not None else None
        if tracker is not None and event["kind"] == "initialized":
            tracker.observe()
        source = event.get("native_record_ref")
        application = (event["kind"], source["event_id"]) if source and "event_id" in source else None
        raw = event.get("raw") or {}
        receive = event["kind"] == "native_record" and "receive_seq" in raw and "pending_record_ref" not in raw
        # Check and consume incoming facts in the same order as first-byte guards.
        try:
            with self._event_write(receive=receive) as db:
                task = self._owned(db)
                self.guard.verify()
                ref = codex_event(db, task, event)
                inserted = ref is not None and ref["event_id"] > (task["durable_seq"] or 0)
                if inserted and event["kind"] == "initialized" and self.transport is not None:
                    update_task_head(db, self.task_id, pid=self.transport.pid, process_started=True)
                    if self._app_server_file_identity is not None and (route := self._native_route()):
                        record_app_server_launch(db, route, event.get("version"), self._app_server_file_identity, utc_now())
        except Exception:
            if application is not None:
                self._failed_projections.add(application)
            raise
        self._failed_projections.discard(application)
        if ref is not None:
            if inserted and event["kind"] == "native_record" and event["raw"]["direction"] == "in":
                self._native_projection_pending = True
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
                if event.get("final") is not True:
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

    @contextmanager
    def owner_guard(self, binding, *, connection, epoch):
        """Fence a first byte against owner, connection, operation and request changes."""
        binding = self._driver_event(binding)
        with self._event_gate:
            self.guard.verify()
            with self.state.write() as db:
                task = self._owned(db)
                if (self.stopping or self.eof or connection != self.connection or epoch != self.epoch
                        or binding.get("task_id") != self.task_id
                        or json.loads(task["head_json"])["lock_identity"] != self.guard.identity):
                    raise ToolError("recovery_unavailable", "The original Codex writer could not be verified", task_id=self.task_id)
                if action_id := binding.get("action_id"):
                    if self.read_only:
                        raise ToolError("native_owner_conflict", "A Codex observation connection cannot write actions")
                    self._guard_action(db, task, binding, action_id)
                if steer_id := binding.get("steer_id"):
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
        check_task_permissions(self.service.settings, task)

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
            check_task_permissions(self.service.settings, task)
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
        with self._event_gate, self.state.write() as db:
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
            self._arm(db, action, turn, client_user_message_id=client_user_message_id)
            set_outcome(db, op, provider="codex", state="running")
        self.service.changed()

    def prepare_callback_error(self, event):
        event = self._driver_event(event)
        request = event.get("request") or {}
        ident = request.get("rpc_id")
        if not rpc_id(ident) or self.read_only or self.eof:
            return None
        with self._event_gate, self.state.write() as db:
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
            self._run_driver(self.driver.poll, .05)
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
                    and self.answer_reads <= self._retrying_answers
                    and self.service.codex_observations.waiting_for_slot()):
                self._yield_retrying_observation()
            else:
                self._retire_reader_if_done()

    def takeover(self):
        self.guard.verify()
        originals = []
        with self.state.write() as db:
            task = task_row(db, self.task_id)
            if json.loads(task["head_json"])["lock_identity"] != self.guard.identity:
                raise ToolError("recovery_unavailable", "Original Codex task lock does not match its saved identity", task_id=self.task_id)
            self.epoch = task["owner_epoch"] + 1
            db.execute("UPDATE codex_task SET owner_id=?,owner_epoch=?,revision=revision+1 WHERE task_id=?",
                       (self.service.instance_id, self.epoch, self.task_id))
            if self.steering_available:
                codex_steering.recover_unwritten(db, self.task_id, self.epoch)
            db.execute("UPDATE codex_interaction SET state='unobservable' WHERE task_id=? AND state='pending'",
                       (self.task_id,))
            op = task["active_operation_id"] or task["current_operation_id"]
            prompt = prompt_action(db, op, "codex")
            if prompt["phase"] == "intent":
                finish_observation(db, op, "interrupted", "original_owner_exited", provider="codex")
            elif not self._defer_takeover_observation:
                originals = unconfirmed_codex_turns(db, self.task_id)
            if not self._defer_takeover_observation:
                originals += pending_codex_answers(db, self.task_id) + self._pending_steers(db)
        self.service.changed()
        self._recover_originals(originals)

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
                    self._owned(db)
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
        if slot := self.service.codex_observations.reserve(self._observation_after):
            turn_ids = self._read_originals(turns, slot)
        else:
            turn_ids = tuple(turn["turn_id"] for turn in turns)
        self._queue_observation(turn_ids, written_only=False)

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

    def _recover_pending_answers(self, *, excluding=()):
        if self.session_key is None or self.eof or self.stopping or self.service.stopped.is_set():
            return
        self._answer_wake.clear()
        try:
            with self.state.read() as db:
                pending = pending_codex_answers(db, self.task_id)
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
            if op in excluding or self.driver.has_answer_read(turn["native_turn_id"]):
                # A native item read may finish without emitting a repeated
                # diagnostic. Recheck its ownership even without a wakeup.
                next_check = min(next_check, now + CODEX_OBSERVATION_RETRY_DELAY)
                continue
            due, _ = self._answer_retries.get(op, (0, CODEX_OBSERVATION_RETRY_DELAY))
            if due <= now:
                try:
                    self._recover_original(turn)
                except (OSError, sqlite3.Error, StateError, ToolError):
                    # Failure to record this attempt leaves the same durable
                    # duty and does not fail a different active operation.
                    if self._answer_retries.get(op, (0,))[0] <= self.service.clock():
                        self._defer_answer_lookup(op)
                due = self._answer_retries.get(op, (now + CODEX_OBSERVATION_RETRY_DELAY,))[0]
            next_check = min(next_check, due)
        self._answer_check_at = next_check

    def _recover_original(self, saved):
        op = saved["operation_id"]
        self._bind_connection()
        binding = self._binding(op, saved)
        recovered = None
        try:
            self._open_driver(binding, saved["thread_id"], read_only=True)
            recovered = self._run_driver(self.driver.recover_turn, self._driver_binding(binding),
                                         saved["client_user_message_id"], native_turn_id=saved["native_turn_id"],
                                         answer_pending=saved["terminal_kind"] is not None)
            if recovered and self.steering_available:
                with self.state.read() as db:
                    pending_steer = bool(self._pending_steers(db, saved["turn_id"]))
                if pending_steer:
                    self.driver.queue_steer_history(recovered)
        except (OSError, NativeError, ToolError, RuntimeError) as exc:
            if saved["terminal_kind"] is not None:
                self._end_answer_observation(saved, getattr(exc, "code", None) or "native_history_unavailable",
                                             getattr(exc, "native_record_ref", None))
            else:
                self._failure(binding, exc, may_have_sent=True)
        finally:
            if saved["terminal_kind"] is not None:
                self._defer_answer_lookup(op)
        with self.state.write() as db:
            self._owned(db)
            turn = turn_row(db, op, "codex")
            if turn["terminal_kind"] is None:
                if turn["native_turn_id"] is None:
                    set_outcome(db, op, provider="codex", native_prompt_send_unknown=True)
                finish_observation(db, op, "unknown", "original_owner_exited", provider="codex")
            observed_terminal = recovered is not None and db.execute("""
                SELECT 1 FROM codex_evidence WHERE turn_id=? AND connection_id=? AND kind='terminal' LIMIT 1
                """, (turn["turn_id"], self.connection)).fetchone() is not None
        if observed_terminal:
            self.answer_reads.add(op)
        elif turn["terminal_kind"] is not None and recovered is not None and not self.eof:
            self._end_answer_observation(turn, "native_history_terminal_unconfirmed")
        if self.session_key is None:
            self._close_driver()
        self.service.changed()

    def _end_answer_observation(self, turn, reason, ref=None):
        self.emit({**self._binding(turn["operation_id"], turn), "kind": "observation_ended",
                   "thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"],
                   "answer_read": True, "reason": reason, "native_record_ref": ref})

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
        if not self.answer_reads and not (self.driver is not None and self.driver.observing_steers()):
            self._close_driver()
            self.service.changed()

    def _yield_retrying_observation(self):
        # Keep the original failure evidence and let a ready task use the slot
        # instead of retaining it indefinitely across the driver's retries.
        with self.state.read() as db:
            turns = tuple(turn["turn_id"] for turn in pending_codex_answers(db, self.task_id)
                          if turn["operation_id"] in self.answer_reads)
        self._close_driver()
        self._queue_observation(turns, written_only=True)
        self.service.changed()

    def _open_driver(self, binding, thread_id, *, read_only):
        if self.driver is not None:
            return
        with self.state.read() as db:
            task = self._owned(db)
        env = child_environment(self.service.settings.get("codex_home"))
        app_server = resolve_codex_app_server(env=env, cwd=task["workspace"])
        for standalone in (None,) if app_server is None else (app_server, None):
            self.read_only = True
            if read_only:
                self._observation_binding = binding.copy()
            self._app_server_file_identity = program_file_identity(standalone) if standalone is not None else None
            self.driver = CodexDriver(
                workspace=task["workspace"], binary=self.service.settings.get("codex_binary") or "codex",
                env=env, connection_id=self.connection, owner_epoch=self.epoch, app_server_binary=standalone,
                record=self.record, emit=self.emit, prepare_prompt=self.prepare_prompt,
                owner_guard=partial(self.owner_guard, connection=self.connection, epoch=self.epoch),
                prepare_callback_error=self.prepare_callback_error, reply_attempted=self.reply_attempted,
                permissions=json.loads(task["startup_json"]).get("permissions"),
                steer_states=self._steer_states if self.steering_available else None,
            )
            try:
                with observe_transport_start(self._observe_transport):
                    self._run_driver(self.driver.open, self._driver_binding(binding), thread_id=thread_id,
                                     resume=thread_id is not None and not read_only)
            except CodexError as error:
                if not self.driver.can_fallback(error):
                    raise
                self.emit({
                    **binding, "kind": "app_server_fallback", "native_record_ref": error.native_record_ref,
                    "sidebar_warning": {
                        "code": "codex_app_server_fallback", "reason": error.code,
                        "message": "The standalone app-server failed before sending a thread request. "
                                   "This Codex thread may appear in the App sidebar because the CLI app-server was selected.",
                    },
                })
                self._close_driver(replacing_unattached=True)
                self._bind_connection()
                binding["connection_id"] = self.connection
            else:
                break
        if self.session_key is None:
            raise ToolError("native_protocol_unsupported", "Codex did not confirm the original native thread", **binding)

    def _observe_transport(self, transport):
        self.transport = transport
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

    def begin(self, op, audit):
        with self.state.read() as db:
            task = self._owned(db)
            if task["active_operation_id"] != op or prompt_action(db, op, "codex")["phase"] != "intent":
                return
            native_thread = json.loads(task["head_json"]).get("thread_id")
        if self.driver is not None and self.needs_native_launch():
            self._close_driver(defer_observation_check=True)
        resuming = native_thread is not None and (self.driver is None or self.read_only)
        self._bind_connection()
        binding = self._binding(op)
        try:
            if self.driver is None:
                self._open_driver(binding, native_thread, read_only=False)
            elif self.read_only:
                self._run_driver(self.driver.resume, self._driver_binding(binding))
            if self.read_only:
                raise ToolError("native_writer_unavailable", "Codex has not confirmed native write access", **binding)
            route = self._native_route()
            route_ref = {"entry_id": route.entry_id, "path": route.path} if route is not None else None
            with self.state.write() as db:
                task = self._owned(db)
                prompt = prompt_action(db, op, "codex")
                if task["active_operation_id"] != op or prompt["phase"] != "intent":
                    return
                operation = operation_row(db, op, "codex")
                turn = db.execute("""
                    INSERT INTO codex_task_turn(turn_id,task_id,operation_id,thread_id,client_user_message_id,connection_id,
                      session_prompt_seq,native_binding_json,outcome_json,answer_characters,answer_sha256)
                    VALUES(?,?,?,?,?,?,(SELECT coalesce(max(session_prompt_seq),0)+1 FROM codex_task_turn WHERE task_id=?),
                      ?,?,0,?) RETURNING *
                    """, (new_id(), self.task_id, op, self.session_key, new_id(), self.connection, self.task_id,
                          dumps({"owner_epoch": self.epoch, "agent_route": route_ref, "program": self.driver.program}),
                          dumps({"started_at": utc_now()}), EMPTY_SHA)).fetchone()
            binding = self._binding(op, turn, prompt) | {"attempt_no": prompt["attempt_no"] + 1}
            audit.bind(turn_id=turn["turn_id"], action_id=prompt["action_id"])
            self.service.changed()
            startup = json.loads(task["startup_json"])
            settings = {key: startup[key] for key in ("model", "reasoning_effort") if key in startup}
            if context := operation["prompt_context"]:
                settings["context"] = context
            if version := self.driver.program["version"]:
                audit.record_native_version(version)
            with audit.measure("native_write"):
                self._run_driver(self.driver.start_turn, self._driver_binding(binding), turn["client_user_message_id"],
                                 operation["prompt_text"], **settings)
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

    def _arm(self, db, action, turn, **facts):
        target = json.loads(action["target_json"]) | {"thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"],
                   "connection_id": self.connection, "owner_epoch": self.epoch, **facts}
        db.execute("UPDATE codex_action SET turn_id=?,target_json=? WHERE action_id=?",
                   (turn["turn_id"], dumps(target), action["action_id"]))
        return transition_action(db, action, "attempting", provider="codex")

    def _steer_states(self, binding):
        with self.state.read() as db:
            return codex_steering.states(db, self.task_id, binding.turn_id)

    def steer(self, audit, key, fingerprint, instruction):
        if self.driver is not None and self.driver.writable and not self.stopping:
            try:
                self._run_driver(self.driver.drain_received)
            except (NativeError, ReceiveStopped) as exc:
                raise codex_steering.not_active(self.task_id, None) from exc
        with self.service._admission(audit) as db:
            if original := codex_steering.lookup(db, key, fingerprint):
                return codex_steering.receipt(original, True)
            task = self._owned(db)
            check_task_permissions(self.service.settings, task)
            op = task["current_operation_id"]
            turn = turn_row(db, op, "codex")
            if (turn is None or turn["native_turn_id"] is None or turn["terminal_kind"] is not None
                    or task["active_operation_id"] != op or self.read_only or self.eof or self.driver is None
                    or self.connection != turn["connection_id"] or self.session_key != turn["thread_id"]):
                raise codex_steering.not_active(self.task_id, turn)
            binding = self._binding(op, turn)
            try:
                self.driver.check_steer(self._driver_binding(binding), turn["native_turn_id"])
            except NativeError as exc:
                if getattr(exc, "code", "") == "permission_not_applied":
                    raise ToolError("permission_not_applied", str(exc), task_id=self.task_id) from exc
                raise codex_steering.not_active(self.task_id, turn) from exc
            row = codex_steering.admit(db, turn, key, fingerprint, instruction,
                                       connection=self.connection, epoch=self.epoch)
            audit.admit(db, **binding)
        self.service.changed()
        binding["steer_id"] = row["steer_id"]
        failure = None
        try:
            with audit.measure("native_write"):
                self._run_driver(self.driver.steer, self._driver_binding(binding), turn["native_turn_id"],
                                 row["client_user_message_id"], instruction)
        except (NativeError, ToolError, ReceiveStopped) as exc:
            failure = exc
        with self.state.write() as db:
            latest = codex_steering.lookup(db, key, fingerprint)
            if failure is not None and getattr(failure, "write_status", None) == "not_written":
                codex_steering.save(db, latest, {"kind": "local_not_written", "code": getattr(failure, "code", None)},
                                    "not_written")
                latest = codex_steering.lookup(db, key, fingerprint)
        self.service.changed()
        if latest["state"] == "send_unknown":
            self.driver.queue_steer_history(turn["native_turn_id"])
        return codex_steering.receipt(latest, False)

    def cancel(self, op, audit):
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
            if (turn is None or turn["native_turn_id"] is None or turn["connection_id"] != self.connection
                    or self.driver is None or self.eof or self.read_only):
                raise ToolError("binding_mismatch", "The original Codex turn has no writable native binding",
                                task_id=self.task_id, operation_id=op, turn_id=turn["turn_id"] if turn else None)
            if action is None:
                action = add_action(db, task, op, turn["turn_id"], "cancel", f"cancel:{op}", {}, audit)
            action = self._arm(db, action, turn)
            audit.admit(db, provider="codex", task_id=self.task_id, operation_id=op, turn_id=turn["turn_id"],
                        action_id=action["action_id"])
            set_outcome(db, op, provider="codex", state="stopping")
        binding = self._binding(op, turn, action) | {"thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"]}
        self._send_control(binding, partial(self.driver.interrupt, native_turn_id=turn["native_turn_id"]), audit)
        return self._control_result(op, action, audit)

    def respond(self, arguments, audit):
        request_id = arguments["request_id"]
        with self.service._admission(audit) as db:
            task = self._owned(db)
            op = task["current_operation_id"]
            turn = turn_row(db, op, "codex")
            request = db.execute("SELECT * FROM codex_interaction WHERE task_id=? AND request_id=?",
                                 (self.task_id, request_id)).fetchone()
            if (request is None or request["operation_id"] != op or task["active_operation_id"] != op
                    or request["connection_id"] != self.connection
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
            original = review["request"]
            if action is None:
                action = add_action(db, task, op, turn["turn_id"], "reply", scope, {}, audit, request_id=request_id)
            action = self._arm(db, action, turn, generation=request["generation"], input_sha256=audit.input_sha256)
            audit.admit(db, provider="codex", task_id=self.task_id, operation_id=op, turn_id=turn["turn_id"],
                        action_id=action["action_id"])
        binding = self._binding(op, turn, action) | {"thread_id": turn["thread_id"], "native_turn_id": turn["native_turn_id"]}
        decision = {key: arguments[key] for key in ("option_id", "action", "content") if key in arguments}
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
        if "action_id" in binding and prompt["phase"] != "intent":
            self.emit({**binding, "kind": "write_receipt", "evidence_kind": "transport_receipt", "write_status": status})
        evidence = {key: binding[key] for key in ("provider", "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch")}
        self.emit({**evidence, "kind": "observation_ended", "code": code, "message": str(error),
                   "native_record_ref": getattr(error, "native_record_ref", None),
                   "native_prompt_send_unknown": may_have_sent and status != "not_written"
                   and (turn is None or turn["native_turn_id"] is None), "not_sent": status == "not_written"})

    def _close_driver(self, *, defer_observation_check=False, replacing_unattached=False):
        driver, self.driver = self.driver, None
        resources = None
        try:
            if driver is not None:
                try:
                    if self.read_only and self.transport is not None and self._observation_slot is not None:
                        self.transport.stop_writes(observation=True)
                        if not defer_observation_check and self.transport.process_tracker is not None:
                            self.transport.process_tracker.observe_retiring()
                finally:
                    resources = driver.shutdown() or {}
        finally:
            if not replacing_unattached:
                self._release_observation_slot(closed=True, defer_check=defer_observation_check)
            if driver is not None and self.read_only and not replacing_unattached:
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
            self._answer_wake.clear()
            self._native_projection_pending = False
            self._failed_projections.clear()
        if resources is not None:
            # Readers can schedule another generation once the released
            # transport is visible in the durable resource snapshot.
            fields = {key: resources[key] for key in ("pid", "process_started", "process_exited", "process_exit_code",
                                                    "transport_open", "resources_released", "stdout_eof") if key in resources}
            if (stderr := resources.get("stderr")) is not None:
                fields["stderr"] = {**stderr, "tail": "", "observation": "retained"}
            with self.state.write() as db:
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
                with self.state.write() as db:
                    task = self._owned(db)
                    if op := task["active_operation_id"]:
                        turn = turn_row(db, op, "codex")
                        prompt = prompt_action(db, op, "codex")
                        if turn is not None and turn["native_turn_id"] is None and prompt["phase"] not in {"intent", "not_sent"}:
                            set_outcome(db, op, provider="codex", native_prompt_send_unknown=True)
                        finish_observation(db, op, "interrupted", "controller_stopped", provider="codex")
                    db.execute("UPDATE codex_task SET owner_id=NULL,revision=revision+1 WHERE task_id=?", (self.task_id,))
