"""One owner and one send/project sequence for an attached task."""

from collections import deque
from concurrent.futures import Future
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass
from functools import partial
import json
import os
import sqlite3
import sys
from threading import Condition, Thread
import time
import traceback

from chancery.agents.routes import program_file_identity, route_reference
from chancery.common import ToolError, dumps, rpc_id, utc_now
from chancery.native import Adapter, NativeError, Transport, automatic_permission, encode
from chancery.native.agy import automatic_callback_policy, is_authentication_required
from chancery.native.process import ProcessExit, process_group_absent, process_group_has_exited, snapshot_writer_processes
from chancery.native.transport import observe_transport_start
from chancery.permissions.projection import publish_reviews
from chancery.state import StateError, write_busy
from chancery.state.journal import Journal, JournalCorrupt
from chancery.state.v026 import OperationRef
from chancery.state.v026_scheduling import clear_pause
from .acp_configuration import OPTION_FIELDS, turn_configuration
from .projection import BLOCKING_ACP_METHODS, Projection, blocking_request
from .process_recovery import (
    PROCESS_ALIVE, original_process, record_process_exit, retain_capacity, writer_needs_exit_census,
)
from .recovery import NATIVE_RECOVERY_UNAVAILABLE, record_native_recovery_failure
from .records import (
    ACP_RECOVERY_REASONS, EMPTY_SHA, action_binding, add_action, answer_facts, attachments, business_outcome,
    by_action, by_scope, delivery, finish_observation, new_id,
    operation_row, owner_check, prompt_action, set_outcome, task_row, transition_action, turn_row, update_task_head,
)
from .scheduling import InteractionPause

CLOSE_RESPONSE_SECONDS = 20
NATIVE_QUEUE_LIMIT_COUNT = 512
NATIVE_QUEUE_LIMIT_BYTES = 32 * 1024 * 1024
NATIVE_SLOW_NS = 1_000_000_000
_BATCH_FRAMES = 64
_BATCH_BYTES = 512 * 1024
_WRITE_ATTEMPT = 0.25
_RPC_RESPONSE_SECONDS = 30


@dataclass
class Frame:
    connection: str
    raw: bytes | None
    message: dict | None
    received_at: str
    received_ns: int
    completed_ns: int
    prompt: tuple | None
    previous_prompt: tuple | None
    previous_terminal: tuple | None
    initialization: str | None
    rpc: tuple | None
    prompt_written: bool
    overflow: dict | None = None


def _take_frame_batch(queue):
    first = queue.popleft()
    batch, size = [first], len(first.raw or b"")
    while len(batch) < _BATCH_FRAMES and queue and isinstance(queue[0], Frame):
        next_size = len(queue[0].raw or b"")
        if size + next_size > _BATCH_BYTES:
            break
        batch.append(queue.popleft())
        size += next_size
    return batch


class PersistenceFailed(RuntimeError):
    def __init__(self, message, member=None):
        super().__init__(message)
        self.member = member


class StartupSuppressed(Exception):
    pass


class ControllerRetired(ToolError):
    def __init__(self, task_id):
        super().__init__("recovery_unavailable", "Task controller is stopping", task_id=task_id)


class _TaskWorker:
    background_recovery = False

    def start(self, first):
        work = self.post(first)
        self.thread.start()
        return work

    def post(self, fn):
        future = Future()
        with self.condition:
            if self.stopping:
                future.set_exception(ControllerRetired(self.task_id))
            else:
                self.inbox.append((fn, future))
                self.condition.notify()
        return future

    def join_after_stop(self, timeout):
        self.thread.join(timeout)


class Controller(_TaskWorker):
    def __init__(self, service, task_id, guard, epoch=None):
        self.service, self.state, self.task_id = service, service.state, task_id
        self.guard, self.epoch = guard, epoch
        self.inbox = deque()
        self.condition = Condition()
        self.pending = deque()
        self.pending_bytes = 0
        self.peak_pending_count = self.peak_pending_bytes = 0
        self.backpressure_count = self.backpressure_waiters = 0
        self.dropped_during_shutdown = 0
        self.receive_aborted = False
        self.unnumbered = 0
        self.unframed_bytes = 0  # Native bytes read but not yet queued as frames.
        self._complete_lines = self._last_read_ns = 0
        self.seq = self.durable = self.consumed = 0
        self.last_projection_timing = None
        self.native_activity = None
        self.slow_native = {}
        self.unsaved_native_stalls = False
        self.connection = self.session = self.session_key = self.session_basis = None
        self.provider = None
        self.transport = None
        self.adapter = None
        self.agent_route = None
        self.agent_route_identity = None
        self.process_group = None
        self.prepared_configuration = None
        self.retirement = None
        self.recovery_attachment = False
        self.evidence_store = getattr(service, "evidence_store", getattr(self.state, "evidence_store", None))
        self.eof = False
        self.unusable = False
        self.stopping = False
        self.initializing = None
        self.intercept_startup = False
        self.current_prompt = None
        self.written_prompt = None
        self.previous_prompt = None
        self.previous_terminal = None
        self.startup_message_ids = set()
        self.counter = 0
        self.rpcs = {}
        self.responses = {}
        self.close_deadline = None
        self.close_observation = None
        self.close_intent = None
        self.close_audit = None
        self.integrity_error = None
        self.deferred = deque()
        self.projection = Projection(self.evidence_store, getattr(self.state, "state_root_id", None))
        self.permission_reviews_pending = set()
        self.permission_review_retry_at = 0
        self.pause = InteractionPause(self)
        self.journal = Journal(self.state, task_id)
        self.thread = Thread(target=self._run, name=f"chancery-task-{task_id[:8]}", daemon=True)

    def stop(self):
        with self.condition:
            self.stopping = True
            self.condition.notify_all()
        if self.transport is not None:
            self.transport.stop_writes()

    def live_projection(self, *, details=False):
        with self.condition:
            if self.connection is None or self.eof:
                return None
            metrics = {
                "observation": "live", "connection_id": self.connection, "owner_epoch": self.epoch,
                "received_seq": self.seq + self.unnumbered, "durable_seq": self.durable,
                "consumed_seq": self.consumed, "pending_record_count": len(self.pending),
                "oldest_pending_received_at": self.pending[0][0] if self.pending else None,
                "native_queue": {
                    "count": len(self.pending), "bytes": self.pending_bytes,
                    "peak_count": self.peak_pending_count, "peak_bytes": self.peak_pending_bytes,
                    "limit_count": NATIVE_QUEUE_LIMIT_COUNT, "limit_bytes": NATIVE_QUEUE_LIMIT_BYTES,
                    "backpressure_count": self.backpressure_count,
                },
            }
            if details and self.last_projection_timing is not None:
                metrics["last_timing"] = self.last_projection_timing
            if details and self.slow_native:
                metrics["slow_native"] = self.slow_native.copy()
            return metrics

    @contextmanager
    def _native_phase(self, stage, through):
        with self.condition:
            self.native_activity = stage, through, time.monotonic_ns()
        if observer := getattr(self.service, "native_observer", None):
            observer()
        try:
            yield
        finally:
            self.sample_native(time.monotonic_ns())
            with self.condition:
                self.native_activity = None

    def sample_native(self, now):
        with self.condition:
            activity = self.native_activity
            if activity is None:
                return
            stage, through, started = activity
            if self.slow_native.get(stage, {}).get("through_seq") == through:
                return
            if now < started + NATIVE_SLOW_NS:
                return started + NATIVE_SLOW_NS
        frame = sys._current_frames().get(self.thread.ident)
        if frame is None:
            return
        stack = [{"file": os.path.basename(item.filename), "line": item.lineno, "function": item.name}
                 for item in traceback.extract_stack(frame, limit=16)]
        with self.condition:
            if activity == self.native_activity and self.slow_native.get(stage, {}).get("through_seq") != through:
                self.slow_native[stage] = {"through_seq": through, "thread": self.thread.name, "stack": stack,
                                           "elapsed_ms": round((now - started) / 1e6, 3)}
                self.unsaved_native_stalls = True

    def _save_native_stalls(self):
        if not self.unsaved_native_stalls:
            return
        try:
            with self._owned_write(wait=False) as (db, task):
                previous = json.loads(task["head_json"]).get("slow_native", {})
                update_task_head(db, self.task_id, slow_native=previous | self.slow_native)
        except (StateError, OSError, sqlite3.Error, ToolError):
            return
        self.unsaved_native_stalls = False

    def _receive_context(self):
        return (utc_now(), time.monotonic_ns(), self.current_prompt, self.previous_prompt,
                self.previous_terminal, self.initializing, self.written_prompt)

    def _read_native_stdout(self, fd, size):
        # Freeze the prompt window when the bytes are read, ahead of decoding or queue backpressure.
        def read():
            block = os.read(fd, size)
            self.unframed_bytes += len(block)
            context = self._receive_context()
            self._complete_lines = block.count(b"\n")
            self._last_read_ns = context[1]
            return block, context
        return self.pause.receive(self.condition, read)

    def _refresh_pause(self):
        def observable():
            return (self.provider in ("kimi", "agy") and self.session is not None and self.transport is not None
                    and not (self.eof or self.stopping or self.unusable or self.recovery_attachment or self.close_intent
                             or self.service.stopped.is_set())
                    and self.current_prompt is not None and self._caught_up(include_unframed=True))

        self.pause.refresh(self.condition, observable, lambda db, turn: (
            blocking_request(db, turn, self.pause.candidate)
            if self.current_prompt[:2] == (turn["operation_id"], turn["turn_id"]) else None
        ))

    def _receive(self, connection, raw, message, *, context=None, first_context=None, overflow=None):
        with self.condition:
            if connection != self.connection:
                return
            received_at, received_ns, prompt, previous, previous_terminal, initializing, written = (
                first_context or context or self._receive_context()
            )
            completed_ns = context[1] if context is not None else received_ns
            after_prompt_write = bool(first_context and prompt and written == prompt)
            tracked = None
            if message is not None and "method" not in message and rpc_id(message.get("id")):
                tracked = self.rpcs.get(dumps(message["id"]))
            frame = Frame(connection, raw, message, received_at, received_ns, completed_ns, prompt, previous,
                          previous_terminal, initializing, tracked, after_prompt_write, overflow)
            size = len(raw or b"")
            if raw is not None and self.receive_aborted:
                self.dropped_during_shutdown += 1
                return
            if raw is not None and not self._queue_space(size):
                self.backpressure_count += 1
                self.backpressure_waiters += 1
                try:
                    self.condition.wait_for(lambda: self.receive_aborted or self._queue_space(size))
                    if self.receive_aborted:
                        self.dropped_during_shutdown += 1
                        return
                finally:
                    self.backpressure_waiters -= 1
            self.inbox.append(frame)
            if raw is not None:
                if context is not None:
                    self.unframed_bytes -= overflow["bytes_received"] if overflow is not None else size
                    if (overflow["complete"] if overflow is not None else raw.endswith(b"\n")):
                        self._complete_lines -= 1
                self.unnumbered += 1
                self.pending.append((received_at, size))
                self.pending_bytes += size
                self.peak_pending_count = max(self.peak_pending_count, len(self.pending))
                self.peak_pending_bytes = max(self.peak_pending_bytes, self.pending_bytes)
            self.condition.notify()
        self.service.changed()

    def _queue_space(self, size):
        return len(self.pending) < NATIVE_QUEUE_LIMIT_COUNT and self.pending_bytes+size <= NATIVE_QUEUE_LIMIT_BYTES

    def _take(self, timeout, *, frames_only=False):
        with self.condition:
            if not self.inbox and not self.stopping and not frames_only:
                self.condition.wait_for(lambda: self.inbox or self.stopping, timeout)
            if not self.inbox:
                return None
            if frames_only:
                batch = deque(item for item in self.inbox if isinstance(item, Frame))
                self.inbox = deque(item for item in self.inbox if not isinstance(item, Frame))
                return batch or None
            if not isinstance(self.inbox[0], Frame):
                return self.inbox.popleft()
            return _take_frame_batch(self.inbox)

    def _step(self, timeout):
        item = self._take(timeout)
        if item is None:
            if self.deferred:
                self._resume_projection()
                self._answer_automatic_permissions()
            self._publish_permission_reviews()
            if self.pause.enabled:
                self._refresh_pause()
            return False
        if isinstance(item, list):
            self._ingest(item)
            self._answer_automatic_permissions()
            if self.pause.enabled:
                self._refresh_pause()
            return True
        fn, future = item
        try:
            if self.stopping or self.service.stopped.is_set():
                raise ControllerRetired(self.task_id)
            future.set_result(fn())
        except Exception as exc:
            future.set_exception(exc)
            if isinstance(exc, (PersistenceFailed, JournalCorrupt)):
                raise
        return True

    def _run(self):
        failure = None
        try:
            while not self.stopping and not self.eof and not self.unusable:
                if self.close_deadline is not None and time.monotonic() >= self.close_deadline:
                    break
                self._expire_close_observation()
                now = time.monotonic()
                deadlines = [self.close_deadline] if self.close_deadline is not None else []
                if self.close_observation is not None:
                    deadlines.append(self.close_observation[0] / 1e9)
                if self.permission_reviews_pending:
                    deadlines.append(self.permission_review_retry_at)
                if (self.transport is None or self.recovery_attachment and self.current_prompt is None
                        or self.deferred or self.pause.candidate is not None and not self.pause.published):
                    deadlines.append(now + 0.15)
                alive = self._step(max(0, min(deadlines) - now) if deadlines else None)
                if self._ready_to_retire():
                    break
                if not alive and (self.transport is None or self.recovery_attachment and self.current_prompt is None):
                    break
        except (PersistenceFailed, JournalCorrupt) as exc:
            failure = exc
        finally:
            self.stop()
            try:
                self._cleanup(failure)
            finally:
                with self.condition:
                    for item in self.inbox:
                        if not isinstance(item, Frame):
                            item[1].set_exception(ControllerRetired(self.task_id))
                    self.inbox.clear()
                try:
                    self.service.released(self)
                finally:
                    self.service.release_finished(self)

    def _ready_to_retire(self):
        if self.evidence_store is None or self.current_prompt is None or self.initializing or self.close_intent:
            return False
        operation, _, _ = self.current_prompt
        with self.state.read() as db:
            task = self._owned(db)
            turn = turn_row(db, operation)
            return task["active_operation_id"] is None and turn is not None and turn["terminal_kind"] is not None

    def _operation_binding(self, op):
        binding = {"state_root_id": self.state.state_root_id, "provider": self.provider, "task_id": self.task_id,
                   "operation_id": op, "owner_epoch": self.epoch}
        if self.connection is not None:
            binding["connection_id"] = self.connection
        if self.session is not None:
            binding["native_session_id"] = self.session
        return binding

    @staticmethod
    def _source_ref(ref):
        return f"{ref['file_rel']}:{ref['seq']}" if ref else None

    def _settings_plan(self, op):
        if self.evidence_store is None:
            return None
        with self.state.read() as db:
            row = db.execute("""
                SELECT selection_json FROM v026_operation
                WHERE provider=(SELECT provider FROM task WHERE task_id=:task_id)
                  AND task_id=:task_id AND operation_id=:operation_id
            """, {"task_id": self.task_id, "operation_id": op}).fetchone()
        if row is None or row["selection_json"] is None:
            raise NativeError("The accepted ACP operation has no settings selection",
                              origin="local_configuration_unavailable", write_status="not_written")
        return json.loads(row["selection_json"])["settings"]

    def _configuration_rpc(self, op, method, params):
        if method not in {"session/set_config_option", "session/set_mode"} or self.evidence_store is None:
            return self._rpc(op, method, params)
        operation = OperationRef(self.provider, self.task_id, op)
        binding = self._operation_binding(op)
        config_id, value = ("mode", params["modeId"]) if method == "session/set_mode" else (
            params["configId"], params["value"],
        )
        effect = {"action_id": new_id(), "field": OPTION_FIELDS[config_id], "value": value}

        def persist(state, ref=None):
            record = {**effect, "state": state, "evidence": {
                "binding": binding, "observed_at": utc_now(), "source_ref": self._source_ref(ref),
            }}
            with self._owned_write() as (db, _):
                self.evidence_store.record_setting_effect(db, operation, record)

        persist("attempting")
        before_mode = self.adapter.mode_update if method == "session/set_mode" else None
        try:
            result, ref = self._rpc(op, method, params)
        except NativeError as exc:
            persist("not_applied" if exc.write_status == "not_written" else "unconfirmed", exc.native_record_ref)
            raise
        options = result.get("configOptions")
        matching = [option.get("currentValue") for option in options
                    if isinstance(option, dict) and option.get("id") == config_id] if isinstance(options, list) else []
        evidence = ref
        if (method == "session/set_mode" and not matching and self.adapter.mode_update is not None
                and self.adapter.mode_update is not before_mode):
            observed, evidence = self.adapter.mode_update
            matching = [observed]
        persist("applied" if matching == [value] else "unconfirmed", evidence)
        return result, ref

    def _owned(self, db):
        return owner_check(db, self.task_id, self.service.instance_id, self.epoch)

    def _retry_storage(self, error):
        if not write_busy(error):
            return False
        with self.condition:
            return not self.condition.wait_for(
                lambda: self.stopping or self.service.stopped.is_set(), timeout=0.05,
            )

    @contextmanager
    def _storage_write(self, *, wait=True):
        timeout = None if self.stopping else _WRITE_ATTEMPT
        with ExitStack() as scope:
            while True:
                try:
                    db = scope.enter_context(self.state.write(timeout=timeout))
                    break
                except sqlite3.OperationalError as exc:
                    if not wait or not self._retry_storage(exc):
                        raise
            yield db

    @contextmanager
    def _owned_write(self, *, wait=True):
        with self._storage_write(wait=wait) as db:
            yield db, self._owned(db)

    def _verify_owner_for_io(self):
        while True:
            try:
                self.guard.verify()
                with self.state.read() as db:
                    task = self._owned(db)
                    if json.loads(task["head_json"]).get("lock_identity") != self.guard.identity:
                        raise StateError("Task lock identity differs from the owner record")
                return
            except (OSError, StateError, sqlite3.Error, ToolError) as exc:
                if not self._retry_storage(exc):
                    raise PersistenceFailed("Task ownership could not be verified before native I/O") from exc

    @contextmanager
    def _native_action(self, op, *, closing_action=None):
        if self.evidence_store is None:
            yield
            return
        try:
            with self.service.native_action(self, op, closing_action=closing_action):
                yield
        except ToolError as exc:
            if not getattr(exc, "native_access_blocked", False):
                raise
            error = NativeError(str(exc), origin=exc.details.get("reason", exc.code), write_status="not_written")
            error.native_access_blocked = True
            raise error from exc

    def _record(self, direction, origin, op, turn, raw=None, message=None, **fields):
        with self.condition:
            self.seq += 1
            seq = self.seq
            if direction == "in":
                self.unnumbered -= 1
        stamp = fields.pop("received_at", None) or utc_now()
        return {
            "seq": seq, "connection_id": self.connection, "operation_id": op, "turn_id": turn,
            "direction": direction, "origin": origin, "time_utc": stamp, "raw": raw,
            "well_formed": message is not None, "_message": message, **fields,
        }

    def _persist(self, records, *, retain_on_projection_error=False):
        member = None
        started = time.monotonic_ns()
        try:
            self._verify_owner_for_io()
            with self._native_phase("native_journal", records[-1]["seq"]):
                member = self.journal.append([
                    {k: v for k, v in row.items() if k not in ("_message", "_completed_ns")} for row in records
                ])
            synced = time.monotonic_ns()
            with self.condition:
                self.durable = records[-1]["seq"]
            if self.deferred and retain_on_projection_error:
                self.deferred.append((member, records))
                return None
            self._publish_member(member, records,
                                 wait=not retain_on_projection_error and records[0]["origin"] != "write_receipt")
            with self.condition:
                self.last_projection_timing = {
                    "through_seq": records[-1]["seq"],
                    "records": len(records),
                    "max_queue_ms": max(record.get("queue_ms", 0) for record in records),
                    "journal_ms": round((synced-started) / 1e6, 3),
                    "projection_ms": round((time.monotonic_ns()-synced) / 1e6, 3),
                }
            return member
        except (OSError, sqlite3.Error, JournalCorrupt) as exc:
            if member is not None and retain_on_projection_error:
                self.deferred.append((member, records))
                return None
            raise PersistenceFailed(str(exc), member) from exc
        finally:
            self._save_native_stalls()

    def _publish_member(self, member, records, *, wait):
        # The journal append and any native write have already been assigned a
        # sequence. Retry only the rolled-back SQLite projection of that member.
        while True:
            try:
                self._publish(member, records)
                return
            except (OSError, sqlite3.Error, JournalCorrupt) as exc:
                if not wait or not self._retry_storage(exc):
                    raise

    def _retry_receipts(self, *, wait=False):
        while self.deferred:
            member, records = self.deferred[0]
            try:
                self._publish_member(member, records, wait=wait)
            except (OSError, sqlite3.Error, JournalCorrupt) as exc:
                raise PersistenceFailed(str(exc), member) from exc
            self.deferred.popleft()
            if records[0]["direction"] == "in":
                self._ingested(member, records)

    def _resume_projection(self):
        try:
            self._retry_receipts()
        except PersistenceFailed:
            return

    def _publish(self, member, records):
        through = records[-1]["seq"]
        observation_ended = False
        with self._native_phase("projection", through):
            self.projection.prepare_answers(self.state, records)
            applying = False
            try:
                with self._owned_write(wait=False) as (db, task):
                    member.install(db)
                    applying = True
                    usage = self.projection.apply(db, member, records, task=task)
                    db.execute(
                        "UPDATE task SET received_seq=?,durable_seq=?,consumed_seq=?,revision=revision+1 WHERE task_id=?",
                        (through, through, through, self.task_id),
                    )
                    observation_ended = self.pause.observation_finished(db, task)
            except (OSError, sqlite3.Error, JournalCorrupt):
                # A lock timeout before applying the member leaves the read
                # prefix valid. Only a rolled-back reducer can change it.
                if applying:
                    self.projection = Projection(self.evidence_store, getattr(self.state, "state_root_id", None))
                raise
        with self.condition:
            self.consumed = through
            if observation_ended:
                self.pause.reset()
        if usage:
            self.service.usage_wake.set()
        self._save_native_stalls()
        self.permission_reviews_pending.update(self.projection.permission_dirty)
        self._publish_permission_reviews()
        self.service.changed()

    def _publish_permission_reviews(self):
        if self.permission_reviews_pending and time.monotonic() >= self.permission_review_retry_at:
            changed = False
            try:
                self.permission_reviews_pending, changed = publish_reviews(self, self.permission_reviews_pending)
            except sqlite3.Error:
                # The native prefix is already committed. Leave incomplete
                # reviews unpublished so approval cannot use an older scope.
                pass
            self.permission_review_retry_at = time.monotonic() + 0.25 if self.permission_reviews_pending else 0
            if changed:
                self.service.changed()

    def takeover(self):
        try:
            self.guard.verify()
            # The background recovery queue already retries a failed claim.
            # A foreground call can keep waiting on this same claim.
            claim_write = self.state.write if self.background_recovery else self._storage_write
            with claim_write() as db:
                task = task_row(db, self.task_id)
                if json.loads(task["head_json"]).get("lock_identity") != self.guard.identity:
                    raise StateError("Task lock does not match the recorded owner")
                self.epoch = task["owner_epoch"] + 1
                db.execute("UPDATE task SET owner_id=?,owner_epoch=?,revision=revision+1 WHERE task_id=?",
                           (self.service.instance_id, self.epoch, self.task_id))
                if self.guard.claim_id is not None:
                    update_task_head(db, self.task_id, recovery_owner_epoch=self.epoch)
            self.pause.reset()
            def remember_truncate(plan):
                self._verify_owner_for_io()
                with self._owned_write() as (db, _):
                    update_task_head(db, self.task_id, pending_truncate=plan)

            pending_truncate = json.loads(task["head_json"]).get("pending_truncate")
            members, bad_tail = self.journal.recover(record_truncate=remember_truncate,
                                                     pending_truncate=pending_truncate)
            for member, records in members:
                self._publish_member(member, records, wait=True)
            with self.state.read() as db:
                # The task guard excludes another native journal writer.
                # Scan the recovered RPC history without holding SQLite's writer.
                self.counter = db.execute(
                    "SELECT coalesce(max(CAST(rpc_id_json AS INTEGER)),0) FROM native_event "
                    "WHERE task_id=? AND direction='out' AND json_type(rpc_id_json)='integer'", (self.task_id,),
                ).fetchone()[0]
                unpublished = db.execute(
                    "SELECT request_id FROM interaction WHERE state='pending' "
                    "AND turn_id=(SELECT t.turn_id FROM turn t JOIN task k ON t.operation_id=k.current_operation_id "
                    "WHERE k.task_id=?) AND json_extract(review_json,'$.kind')='permission' "
                    "AND (generation IS NOT json_extract(review_json,'$.review_generation') "
                    "OR json_extract(review_json,'$.source_write_pending'))",
                    (self.task_id,),
                )
                self.permission_reviews_pending.update(row["request_id"] for row in unpublished)
                current = self._owned(db)
                current_op = current["active_operation_id"] or current["current_operation_id"]
                original_turn = turn_row(db, current_op)
            identity, status = original_process(original_turn, self.epoch)
            self._publish_permission_reviews()
            recover_prompt = None
            with self._owned_write() as (db, task):
                self.seq = self.durable = self.consumed = task["durable_seq"] or 0
                op = task["active_operation_id"]
                if op is None:
                    current = operation_row(db, task["current_operation_id"])
                    outcome = json.loads(current["outcome_json"])
                    previous_end = (outcome.get("observation_end_basis") or {}).get("local_end") or {}
                    if outcome["state"] == "unknown" and previous_end.get("reason") in ACP_RECOVERY_REASONS:
                        op = current["operation_id"]
                    elif outcome.get("observation_end_basis"):
                        if status is ProcessExit.EXITED:
                            record_process_exit(db, self.state, task, original_turn, identity)
                if op is not None:
                    prompt = prompt_action(db, op)
                    reason = "unfinished_native_member" if bad_tail else "original_owner_exited"
                    write_status = delivery(prompt)["write_status"]
                    turn = turn_row(db, op)
                    settled_exit = (status is ProcessExit.EXITED and writer_needs_exit_census(identity)
                                    and record_process_exit(db, self.state, task, turn, identity))
                    if not settled_exit:
                        if status is ProcessExit.ALIVE:
                            finish_observation(db, op, "unknown", PROCESS_ALIVE, supersede_unknown=True)
                            retain_capacity(db, task, op, identity, status)
                        elif self.evidence_store is not None and not bad_tail and write_status == "written":
                            recover_prompt = op
                        else:
                            state = "unknown" if bad_tail and write_status != "not_written" else "interrupted"
                            finish_observation(db, op, state, reason, supersede_unknown=True)
                            if status is ProcessExit.EXITED:
                                record_process_exit(db, self.state, task, turn, identity)
                            else:
                                retain_capacity(db, task, op, identity, status)
                                self._record_non_delivery(db, op, reason)
                db.execute(
                    "UPDATE action SET phase=CASE phase WHEN 'intent' THEN 'not_sent' ELSE 'unknown' END "
                    "WHERE task_id=? AND kind<>'prompt' AND phase IN ('intent','attempting')",
                    (self.task_id,),
                )
                if bad_tail:
                    update_task_head(db, self.task_id, pending_truncate=None, recovery={
                        "outcome": "unknown", "reason": "unfinished_native_member",
                        "through_seq": self.consumed,
                    })
            if recover_prompt is not None:
                self._recover_written_prompt(recover_prompt)
            if op is not None:
                self.service.usage_wake.set()
        except JournalCorrupt as exc:
            self.integrity_error = str(exc)
            with self._owned_write() as (db, _):
                update_task_head(db, self.task_id, integrity_error=self.integrity_error)
        except (OSError, sqlite3.Error, StateError) as exc:
            raise PersistenceFailed(str(exc)) from exc
        self.service.changed()

    def _recover_written_prompt(self, op):
        with self.state.read() as db:
            task = self._owned(db)
            turn = turn_row(db, op)
            original = attachments(db, self.task_id, bound=True)
        error = None
        try:
            if turn is None or original is None or turn["session_key"] != original["session_key"]:
                raise NativeError("No bound original session can be loaded", origin="native_session_unavailable",
                                  write_status="not_written")
            self.initializing = op
            self._connect(op, configure=False)
        except NativeError as exc:
            error = exc
            self.unusable = True
        finally:
            self.initializing = None

        provider = task["provider"]
        turn_id = turn["turn_id"] if turn is not None else None
        identity, status = original_process(turn, self.epoch)
        if error is not None:
            source = error.native_record_ref
            with self._owned_write() as (db, task):
                retry = record_native_recovery_failure(db, self.state, task, op, turn, code=error.origin,
                                                       origin=error.origin, raw_error=error.raw_error, source=source,
                                                       source_ref=self._source_ref(source))
                if status is ProcessExit.EXITED and record_process_exit(db, self.state, task, turn, identity):
                    retry = False
                else:
                    retain_capacity(db, task, op, identity, status)
            if retry and self.background_recovery:
                raise ToolError("recovery_unavailable", "The original native session is temporarily unavailable",
                                task_id=self.task_id, operation_id=op, reason=NATIVE_RECOVERY_UNAVAILABLE)
            return
        code, source = "native_session_recovered_without_turn_terminal", self.session_basis
        diagnostic = {"origin": "session_recovery", "code": code, "operation_id": op, "turn_id": turn_id,
                      "native_record_ref": source}
        with self._owned_write() as (db, task):
            if status is not ProcessExit.EXITED or not record_process_exit(db, self.state, task, turn, identity):
                finish_observation(db, op, "interrupted", code, diagnostic=diagnostic, supersede_unknown=True)
                retain_capacity(db, task, op, identity, status)
                operation = OperationRef(provider, self.task_id, op)
                self.evidence_store.record_outcome(db, operation, "unknown", {
                    "binding": {**self._operation_binding(op), "provider": provider, "turn_id": turn_id},
                    "observed_at": utc_now(), "source_ref": self._source_ref(source), "reason": code,
                })
            set_outcome(db, op, recovered_session={"session_key": self.session_key, "native_session_id": self.session,
                                                   "native_record_ref": source})
            db.execute("UPDATE interaction SET state='unobservable' WHERE turn_id=? "
                       "AND state IN ('pending','auto_pending','conflict','reply_written','reply_unknown')", (turn_id,))
        self.pause.reset()
        self.recovery_attachment = True

    def _ingest(self, frames):
        records = []
        for frame in frames:
            if frame.raw is None:
                self.eof = True
                continue
            native_bytes = frame.raw
            msg = frame.message
            if native_bytes and self.provider == "agy" and self.adapter is not None:
                for name in ("GEMINI_API_KEY", "GOOGLE_GEMINI_BASE_URL"):
                    secret = self.adapter.env.get(name, "").rstrip("/")
                    if secret:
                        for value in (secret, json.dumps(secret)[1:-1], json.dumps(secret, ensure_ascii=False)[1:-1]):
                            native_bytes = native_bytes.replace(value.encode("utf-8"), b"<redacted>")
                if native_bytes != frame.raw and msg is not None:
                    try:
                        msg = json.loads(native_bytes)
                    except ValueError:
                        msg = None
            if msg is not None and msg.get("jsonrpc") != "2.0":
                msg = None
            op, turn, fields = self._frame_binding(frame, msg)
            origin = "native_frame_overflow" if frame.overflow is not None else "acp"
            if frame.overflow is not None:
                op, turn = frame.prompt[:2] if frame.prompt else (frame.initialization, None)
                fields["overflow"] = frame.overflow
                self.unusable = True
            records.append(self._record("in", origin, op, turn, native_bytes, msg,
                                        received_at=frame.received_at, _completed_ns=frame.completed_ns,
                                        queue_ms=round((time.monotonic_ns()-frame.received_ns) / 1e6, 3), **fields))
        if not records:
            return
        member = self._persist(records, retain_on_projection_error=True)
        if member is not None:
            self._ingested(member, records)
        self._resume_projection()
        self.service.changed()

    def _frame_binding(self, frame, message):
        prompt = frame.prompt
        window = None if prompt is None else {
            "operation_id": prompt[0], "turn_id": prompt[1], "prompt_rpc_id": prompt[2],
            "previous_turn_id": frame.previous_prompt[1] if frame.previous_prompt else None,
        }
        if window is not None and frame.previous_terminal is not None:
            window["previous_terminal_seq"], window["previous_stop_reason"] = frame.previous_terminal
        fields = {"receive_window": window}
        if frame.prompt_written:
            fields["prompt_written_before_receive"] = True
        if message is None:
            return None, None, fields | {"assignment_basis": "unparsed"}
        if "method" not in message and rpc_id(message.get("id")):
            key = dumps(message["id"])
            if frame.rpc is not None:
                op, turn, action = frame.rpc
                return op, turn, fields | {"assignment_basis": "typed_rpc", "track": True, "action_id": action}
            if prompt is not None and dumps(prompt[2]) == key:
                return prompt[0], prompt[1], fields | {"assignment_basis": "typed_rpc"}
            with self.state.read() as db:
                older = db.execute("SELECT operation_id,turn_id FROM turn WHERE connection_id=? AND prompt_rpc_json=?",
                                   (frame.connection, key)).fetchone()
            if older is not None:
                return older["operation_id"], older["turn_id"], fields | {"assignment_basis": "typed_rpc"}
            return None, None, fields | {"assignment_basis": "unmatched_rpc"}
        params = message.get("params")
        update = params.get("update") if isinstance(params, dict) else None
        kind = update.get("sessionUpdate") if isinstance(update, dict) else None
        message_id = update.get("messageId") if isinstance(update, dict) else None
        session = params.get("sessionId") if isinstance(params, dict) else None
        if prompt is None:
            if (self.provider in {"kimi", "agy"} and frame.initialization and kind == "agent_message_chunk"
                    and isinstance(session, str) and rpc_id(message_id)):
                self.startup_message_ids.add((session, message_id))
            return frame.initialization, None, fields | {"assignment_basis": "startup"}
        if self.provider in {"kimi", "agy"} and isinstance(session, str) and rpc_id(message_id) and (
            session, message_id
        ) in self.startup_message_ids:
            if self.provider == "agy":
                return None, None, fields | {"assignment_basis": "startup_replay"}
            fields["startup_replay_message_id"] = True
        overlapping = frame.previous_prompt is not None
        if self.provider in ("kimi", "agy") and overlapping and kind == "usage_update":
            return None, None, fields | {"assignment_basis": "ambiguous_session_update"}
        if kind == "agent_message_chunk" and not rpc_id(update.get("messageId")):
            fields["assignment_limitation"] = "native_message_id_absent"
            if overlapping and params.get("sessionId") == self.session:
                if frame.previous_terminal is None:
                    return None, None, fields | {"assignment_basis": "ambiguous_answer_update"}
                if window["previous_stop_reason"] == "cancelled":
                    fields["assignment_limitation"] = "previous_prompt_cancelled"
        return prompt[0], prompt[1], fields | {"assignment_basis": "native_order"}

    def _ingested(self, member, records):
        with self.condition:
            for _ in records:
                _, size = self.pending.popleft()
                self.pending_bytes -= size
            if self.pause.enabled and not self.stopping:
                for record in records:
                    message = record.get("_message") or {}
                    method = message.get("method")
                    if (record.get("prompt_written_before_receive")
                            and isinstance(method, str) and method in BLOCKING_ACP_METHODS):
                        self.pause.candidate = record["seq"]
                    elif not (method == "session/update"
                              and isinstance(params := message.get("params"), dict)
                              and isinstance(update := params.get("update"), dict)
                              and update.get("sessionUpdate") == "usage_update"):
                        self.pause.candidate = None
            self.condition.notify_all()
        for record in records:
            msg = record["_message"]
            if self.adapter is not None and msg is not None and msg.get("method") == "session/update":
                self.adapter.observe_configuration(msg, member.ref(record))
            if self.provider == "agy" and msg is not None and "method" not in msg and record.get("turn_id"):
                self._observe_agy_terminal(record)
            if msg is not None and record.get("track"):
                key = dumps(msg["id"])
                if record.get("action_id"):
                    with self.state.read() as db:
                        action = by_action(db, record["action_id"])
                        if action is None or action["phase"] != "confirmed":
                            continue
                        self.rpcs.pop(key, None)
                        self.close_observation = None
                        task = task_row(db, self.task_id)
                        head = json.loads(task["head_json"])
                        if head.get("native_session_closed") or self.evidence_store is not None:
                            active = task["active_operation_id"]
                            self.close_deadline = time.monotonic() + (1 if active else 0)
                else:
                    self.responses.setdefault(key, (msg, member.ref(record), record["_completed_ns"]))

    def _next_rpc(self):
        self.counter += 1
        return self.counter

    def _finish_received_rpc_prefix(self, deadline_ns):
        """Project frames received in time, even if publication passed the deadline."""
        received_reply = any(
            row.get("track") and row.get("_completed_ns", deadline_ns + 1) <= deadline_ns
            for _, records in self.deferred for row in records
        )
        with self.condition:
            queued = any(isinstance(frame, Frame) and frame.completed_ns <= deadline_ns for frame in self.inbox)
            decoding = self._complete_lines and self._last_read_ns <= deadline_ns
            if not (queued or decoding or received_reply):
                return False
            if decoding and not (queued or self.deferred):
                self.condition.wait(timeout=0.05)
        self._ingest_prefix(self._take(0, frames_only=True))
        self._retry_receipts(wait=True)
        return True

    def _rpc(self, op, method, params, *, closing_action=None):
        if self.intercept_startup:
            raise StartupSuppressed
        if self.stopping or self.service.stopped.is_set() or self.eof:
            raise NativeError("Native observation stopped before initialization write", write_status="not_written")
        with self._native_action(op, closing_action=closing_action):
            pass
        if method == "session/new":
            with self._owned_write() as (db, _):
                update_task_head(db, self.task_id, session_creation="attempting")
        ident = self._next_rpc()
        key = dumps(ident)
        msg = {"jsonrpc": "2.0", "id": ident, "method": method, "params": params}
        self.rpcs[key] = (op, None, None)
        raw = encode(msg)
        self._persist([self._record("out", "acp", op, None, raw, msg, track=True)])
        try:
            self._verify_owner_for_io()
            self.transport.send(raw, first_write_guard=partial(self._native_action, op,
                                                                 closing_action=closing_action))
            deadline_ns = time.monotonic_ns() + int(_RPC_RESPONSE_SECONDS * 1e9)
            while (key not in self.responses and not self.eof and not self.unusable
                   and not self.stopping and not self.service.stopped.is_set()):
                if self.intercept_startup:
                    raise StartupSuppressed
                remaining = (deadline_ns - time.monotonic_ns()) / 1e9
                if remaining <= 0:
                    if not self._finish_received_rpc_prefix(deadline_ns):
                        break
                else:
                    self._step(min(remaining, 0.1))
            matched = self.responses.pop(key, None)
            if matched is None or matched[2] > deadline_ns:
                raise NativeError(f"No matching native response for {method}", origin="native_initialization",
                                  write_status="written")
            response, ref, _ = matched
            if "error" in response or not isinstance(response.get("result"), dict):
                raise NativeError(f"Native {method} failed", origin="native_initialization_response",
                                  raw_error=response.get("error", response), native_record_ref=ref,
                                  write_status="written")
            return response["result"], ref
        except NativeError as exc:
            if method == "session/new":
                err = exc.raw_error
                data = err.get("data") if isinstance(err, dict) else None
                rejected = (isinstance(err, dict) and err.get("code") in (-32601, -32602)
                            or isinstance(data, dict) and data.get("session_created") is False
                            or self.provider == "agy" and isinstance(err, dict) and is_authentication_required(err))
                if exc.write_status == "not_written" or rejected:
                    with self._owned_write() as (db, _):
                        update_task_head(db, self.task_id, session_creation="not_created")
            raise
        finally:
            self.rpcs.pop(key, None)

    def _connect(self, op, *, configure=True, plan=None, closing_action=None):
        with self.state.read() as db:
            task = self._owned(db)
            prior = attachments(db, self.task_id, bound=True)
            head = json.loads(task["head_json"])
            settings = {**self.service.settings, **json.loads(task["startup_json"])}
        if plan is not None and (permission := plan["resolved"].get("permissions.mode")) is not None:
            field = "permission_policy" if task["provider"] == "dsh" else "permission_mode"
            settings[f"{task['provider']}_{field}"] = permission
        original = prior["native_session_id"] if prior is not None else None
        if closing_action is not None:
            if original is None:
                raise NativeError("The original ACP session is unavailable for close",
                                  origin="native_session_unavailable", write_status="not_written")
            configure = False
        if original:
            configuration = head.get("configuration", {})
            for field in ("effective_model", "effective_reasoning_effort"):
                settings[field] = configuration.get(field)
        saved_kimi_home = prior["home_ref"] if original and task["provider"] == "kimi" else None
        adapter = Adapter(task["provider"], settings, task["workspace"], saved_kimi_home=saved_kimi_home)
        if original and prior["home_ref"] != adapter.home_ref:
            raise NativeError("Native session home does not match the configured connection",
                              origin="local_capability_rejection", write_status="not_written")
        connection = new_id()
        self.connection = connection
        self.provider = task["provider"]
        route_ref = route_reference(adapter.provider, adapter.argv[0], adapter.home_ref)
        self.agent_route = route_ref
        self.agent_route_identity = program_file_identity(route_ref["path"]) if route_ref is not None else None
        self.startup_message_ids.clear()
        self.adapter = adapter
        self.permission_policy = adapter.permission
        with self._owned_write() as (db, _):
            db.execute("INSERT INTO attachment VALUES (?,?,?,?,?,?,?)",
                               (connection, self.task_id, self.epoch, adapter.home_ref, None, utc_now(),
                        dumps({"phase": "initializing"})))
            update_task_head(db, self.task_id, process_started=None, resources_released=False,
                             transport_open=False)
        self.transport = Transport(
            adapter.argv, adapter.workspace, adapter.env,
            lambda raw, msg, contexts=(None, None): self._receive(
                connection, raw, msg, first_context=contexts[0], context=contexts[1],
            ),
            on_overflow=lambda evidence, contexts=(None, None): self._receive(
                connection, b"", None, first_context=contexts[0], context=contexts[1], overflow=evidence,
            ),
            read_stdout=self._read_native_stdout, include_first_context=True,
            retain_stderr=self.provider != "agy",
        )
        self._verify_owner_for_io()
        with self._native_action(op, closing_action=closing_action):
            with observe_transport_start(self._observe_transport if self.evidence_store is not None else None):
                self.transport.start()
        with self._owned_write() as (db, _):
            update_task_head(db, self.task_id, pid=self.transport.pid, process_started=True, transport_open=True,
                             writer_process_identity=self.process_group)

        def bind(native_session_id, log_root_ref, evidence):
            facts = dumps({**evidence, "agent_route": route_ref, "program_identity": self.agent_route_identity})
            with self._owned_write() as (db, _):
                if original:
                    if native_session_id != original:
                        raise NativeError("Recovered native session ID differs from its saved binding")
                    session_key = prior["session_key"]
                else:
                    session_key = new_id()
                    db.execute("INSERT INTO native_session VALUES (?,?,?,?,?,?,?)",
                               (session_key, self.task_id, self.provider, adapter.home_ref,
                                native_session_id, log_root_ref, facts))
                db.execute("UPDATE attachment SET session_key=?,facts_json=? WHERE connection_id=?",
                           (session_key, facts, connection))
                update_task_head(db, self.task_id, session_creation="created")
            self.session, self.session_key = native_session_id, session_key
            self.session_basis = evidence["session_start_basis"]

        config = adapter.open(partial(self._rpc, op, closing_action=closing_action), original, bind, configure=configure)
        with self._native_action(op, closing_action=closing_action):
            pass
        if self.provider == "agy":
            self._observe_agy()
        else:
            self._observe_session_menu()
        if configure:
            with self._owned_write() as (db, _):
                update_task_head(db, self.task_id, configuration=config)

    def _service_received_prefix(self):
        """Consume received native evidence ahead of making a send decision."""
        self._ingest_prefix(self._take(0, frames_only=True))
        self._retry_receipts(wait=True)
        self._publish_permission_reviews()

    def _ingest_prefix(self, prefix):
        while prefix:
            self._ingest(_take_frame_batch(prefix))

    def needs_native_launch(self):
        return self.transport is None

    def begin(self, op, audit):
        self.initializing = op
        self.prepared_configuration = None
        try:
            # Controls accepted before the worker began can stop construction.
            phase = self._prompt_phase(op)
            if phase != "not_sent":
                with self._native_action(op):
                    pass
                plan = self._settings_plan(op)
                if self.needs_native_launch():
                    self._connect(op, configure=plan is None, plan=plan)
                if plan is not None:
                    self._configure_operation(op, plan)
                self._service_received_prefix()
                phase = self._prompt_phase(op)
            if phase == "not_sent":
                self._skip_prompt(op)
                return
            if self.eof or self.unusable or self.stopping or self.service.stopped.is_set():
                raise NativeError("Transport stopped before prompt", write_status="not_written")
            self.adapter.verify_configuration()
            self._prompt(op, audit)
        except StartupSuppressed:
            self._skip_prompt(op)
            self.unusable = True
        except NativeError as exc:
            if exc.origin == "task_closed" and self.close_intent is not None:
                self._skip_prompt(op)
            else:
                self._init_failure(op, exc)
        except sqlite3.Error as exc:
            raise PersistenceFailed(str(exc)) from exc
        finally:
            self.initializing = None
            self.intercept_startup = False
            if self.close_intent is not None and not self.unusable:
                self.drive_close(self.close_intent, self.close_audit)

    def _configure_operation(self, op, plan):
        resolved = plan["resolved"]
        permission = resolved.get("permissions.mode")
        if permission is not None and permission != self.adapter.permission:
            raise NativeError("The active native process has another permission policy",
                              origin="local_configuration_drift", write_status="not_written")
        adapter = self.adapter
        if self.provider == "agy" and adapter.session_start_method in {"session/resume", "session/load"}:
            for field in ("model", "reasoning_effort", "permissions.mode"):
                if field not in resolved or plan["sources"].get(field) not in {"explicit", "prior_confirmed"}:
                    raise NativeError(f"Missing prior confirmed or explicit agy setting: {field}",
                                      origin="local_configuration_unavailable", write_status="not_written")
        if plan.get("normalize_native_model_name") and (requested_model := resolved.get("model")) is not None:
            canonical = adapter.canonical_model_id(requested_model)
            if canonical is not None and canonical != requested_model:
                with self._owned_write() as (db, task):
                    if task["active_operation_id"] != op:
                        raise NativeError("The original operation no longer owns the settings choice",
                                          origin="local_configuration_drift", write_status="not_written")
                    db.execute("""
                        UPDATE v026_operation SET selection_json=json_set(selection_json,'$.settings.resolved.model',?)
                        WHERE provider=? AND task_id=? AND operation_id=?
                    """, (canonical, self.provider, self.task_id, op))
                resolved["model"] = canonical
        configuration = adapter.configure(
            lambda method, params: self._configuration_rpc(op, method, params),
            resolved.get("model"), resolved.get("reasoning_effort"),
            legacy_load=adapter.session_start_method == "session/load", resolved=True,
        )
        checked = {"model": configuration["effective_model"], "reasoning_effort": configuration.get("effective_reasoning_effort")}
        if any(field in resolved and value != resolved[field] for field, value in checked.items()):
            raise NativeError("Native configuration does not match the accepted settings", origin="local_configuration_drift",
                              write_status="not_written")
        if self.provider == "agy":
            self._observe_agy()
        else:
            self._observe_session_menu()
        self.prepared_configuration = (plan, configuration)
        with self._owned_write() as (db, _):
            update_task_head(db, self.task_id, configuration=configuration)

    def _catalog_binding(self):
        cache = self.service.settings.get("agent_observations")
        route = self.service.settings.get("agent_routes", {}).get(self.provider)
        if (cache is not None and route is not None and self.agent_route_identity is not None
                and (route.entry_id, route.path) == (self.agent_route["entry_id"], self.agent_route["path"])):
            return cache, route
        return None, None

    def _observe_session_menu(self):
        cache, route = self._catalog_binding()
        if cache is None:
            return
        from chancery.agents.catalog import ModelCombination, NativeObservation

        current, names, efforts = self.adapter.session_model_menu()
        if not names:
            return
        models = tuple(dict.fromkeys(model for model, _ in names))
        previous = cache.get(route)
        known = set(previous.complete_effort_menus).intersection(models) if previous is not None else set()
        known.discard(current)
        combinations = [item for item in previous.combinations if item.model in known] if previous is not None else []
        if current in models and efforts:
            known.add(current)
            combinations.extend(ModelCombination(current, effort) for effort in efforts)
        combinations.extend(ModelCombination(model) for model in models if model not in known)
        cache.record(self.provider, self.agent_route, NativeObservation(
            utc_now(), combinations=tuple(combinations), complete_effort_menus=frozenset(known),
            catalog_source="acp.configOptions", model_names=names,
        ), launch_identity=self.agent_route_identity)

    def _observe_agy(self, *, authentication="authenticated", availability=None):
        cache, route = self._catalog_binding()
        if cache is None:
            return
        from chancery.agents.catalog import ModelCombination, NativeObservation

        stamp = utc_now()
        if authentication == "auth_required":
            cache.record("agy", self.agent_route, NativeObservation(stamp, auth=authentication),
                         launch_identity=self.agent_route_identity)
            return
        defaults, family, menu, complete_menu = self.adapter.agy_catalog()
        previous = cache.get(route)
        combinations = {(item.model, item.effort): item for item in previous.combinations} if previous else {}
        if menu:
            allowed = {(model, effort) for model, effort, _ in menu}
            combinations = {key: item for key, item in combinations.items() if key[0] != family or key in allowed}
            for model, effort, native_id in menu:
                old = combinations.get((model, effort))
                verified = old.usable if old else None
                if self.prepared_configuration is not None and availability is not None:
                    config = self.prepared_configuration[1]
                    if (model, effort) == (config["effective_model"], config["effective_reasoning_effort"]):
                        verified = availability
                combinations[model, effort] = ModelCombination(model, effort, native_id, verified)
        complete = set(previous.complete_effort_menus) if previous else set()
        if family and complete_menu:
            complete.add(family)
        elif family:
            complete.discard(family)
        observation = NativeObservation(stamp, auth=authentication, combinations=tuple(combinations.values()),
                                        default_model=defaults[0], default_effort=defaults[1],
                                        complete_effort_menus=frozenset(complete), catalog_source="acp.configOptions")
        cache.record("agy", self.agent_route, observation, launch_identity=self.agent_route_identity)

    def _observe_agy_terminal(self, record):
        if self.service.settings.get("agent_observations") is None:
            return
        with self.state.read() as db:
            turn = turn_row(db, record["operation_id"])
            if turn is None or turn["terminal_seq"] != record["seq"]:
                return
            outcome = json.loads(operation_row(db, record["operation_id"])["outcome_json"])
            answer = answer_facts(db, "agy", turn)
            business = business_outcome(db, "agy", self.task_id, record["operation_id"], answer)
        diagnostic = (outcome.get("diagnostic") or {}).get("raw_error") or {}
        if diagnostic.get("reason") == "endpoint_unsupported_model":
            self._observe_agy(availability=False)
        elif business is not None and business["state"] == "succeeded":
            self._observe_agy(availability=True)

    def _prompt_phase(self, op):
        with self.state.read() as db:
            return prompt_action(db, op)["phase"]

    def _skip_prompt(self, op):
        with self._owned_write() as (db, _):
            if self.transport is None or self.intercept_startup:
                facts = {}
                if self.transport is None:
                    facts.update(process_started=False, resources_released=True, transport_open=False)
                elif self.provider == "agy":
                    facts["stderr"] = self.transport.stderr_snapshot(include_tail=False)
                update_task_head(db, self.task_id, session_creation="not_created", **facts)
            close = by_action(db, self.close_intent) if self.close_intent else None
            reason = "session_close_before_send" if close is not None else "cancel_before_send"
            finish_observation(db, op, "interrupted", reason)
            self._record_non_delivery(db, op, reason)
            if close is not None and not self.session:
                transition_action(db, close, "not_sent", write_status="not_written", no_native_session=True)
        self.pause.reset()
        self.service.usage_wake.set()
        self.service.changed()

    def _init_failure(self, op, exc):
        # Keep the lock until process cleanup establishes what resources remain.
        self.unusable = True
        diagnostic = {"origin": exc.origin, "operation_id": op, "turn_id": None, "message": str(exc),
                      "raw_error": exc.raw_error, "native_record_ref": exc.native_record_ref}
        for field in ("available_efforts", "available_efforts_reason"):
            if hasattr(exc, field):
                diagnostic[field] = getattr(exc, field)
        if "available_efforts_reason" in diagnostic:
            cache, route = self._catalog_binding()
            plan = self._settings_plan(op)
            observed = cache.get(route) if cache is not None else None
            if plan is not None and observed is not None and (efforts := observed.efforts(plan["resolved"].get("model"))) is not None:
                diagnostic.pop("available_efforts_reason")
                diagnostic["available_efforts"] = list(efforts)
        if exc.origin == "auth_required":
            diagnostic["code"] = "auth_required"
            self._observe_agy(authentication="auth_required")
        try:
            with self._owned_write() as (db, _):
                turn = turn_row(db, op)
                if turn is not None:
                    diagnostic["turn_id"] = turn["turn_id"]
                if prompt_action(db, op)["phase"] in {"intent", "not_sent"}:
                    state, reason = "failed", "initialization_failed"
                else:
                    state, reason = "unknown", "native_connection_lost"
                finish_observation(db, op, state, reason, diagnostic=diagnostic)
                self._record_non_delivery(db, op, reason)
        except sqlite3.Error as error:
            raise PersistenceFailed(str(error)) from error
        self.pause.reset()
        self.service.usage_wake.set()
        self.service.changed()

    def _observe_transport(self, transport):
        self.process_group = transport.owned_writer_identity()

    def _prompt(self, op, audit):
        ident = self._next_rpc()
        turn_id = new_id()
        previous_terminal = None
        writer = snapshot_writer_processes(self.process_group)
        with self._owned_write() as (db, task):
            prompt = prompt_action(db, op)
            if task["active_operation_id"] != op or prompt["phase"] != "intent":
                raise ToolError("binding_mismatch", "Prompt is no longer the active intent", task_id=self.task_id)
            previous = db.execute("SELECT turn_id,session_prompt_seq FROM turn WHERE session_key=? "
                                  "ORDER BY session_prompt_seq DESC LIMIT 1", (self.session_key,)).fetchone()
            if self.current_prompt is not None:
                last = turn_row(db, self.current_prompt[0])
                if (last is not None and last["turn_id"] == self.current_prompt[1]
                        and last["connection_id"] == self.connection and last["terminal_seq"] is not None):
                    previous_terminal = (last["terminal_seq"], json.loads(last["outcome_json"]).get("stop_reason"))
            text = operation_row(db, op)["prompt_text"]
            message = {"jsonrpc": "2.0", "id": ident, "method": "session/prompt",
                       "params": {"sessionId": self.session, "prompt": [{"type": "text", "text": text}]}}
            raw = encode(message)
            configuration = json.loads(task["head_json"]).get("configuration", {})
            binding = {"owner_epoch": self.epoch, "outbound_seq": self.seq+1,
                       "previous_turn_id": previous["turn_id"] if previous else None,
                       "session_start_basis": self.session_basis,
                       "configuration_head": {"configuration": configuration},
                       "agent_route": self.agent_route, "program_identity": self.agent_route_identity}
            if writer is not None:
                binding["writer_process_identity"] = writer
            if self.provider == "agy":
                binding["permission_mode"] = self.permission_policy
            db.execute("INSERT INTO turn VALUES (?,?,?,?,?,?,?,?,NULL,NULL,NULL,?,?,?)",
                       (turn_id, self.task_id, op, self.session_key, self.connection,
                        previous["session_prompt_seq"]+1 if previous else 1, dumps(ident), dumps(binding),
                        dumps({"started_at": utc_now()}), 0, EMPTY_SHA))
            if self.prepared_configuration is not None:
                plan, configuration = self.prepared_configuration
                evidence_binding = {**self._operation_binding(op), "turn_id": turn_id, "prompt_rpc_id": ident}
                evidence = turn_configuration(plan, configuration, evidence_binding, utc_now())
                self.evidence_store.record_configuration(db, OperationRef(self.provider, self.task_id, op),
                                                         turn_id, evidence)
            action = self._attempt_action(db, prompt, turn_id, ident)
            set_outcome(db, op, state="running")
        self._send_action(action, message, raw, audit, previous_terminal=previous_terminal)

    def _attempt_action(self, db, action, turn, ident, **evidence):
        target = json.loads(action["target_json"])
        target.update(connection_id=self.connection, session_key=self.session_key,
                      native_session_id=self.session, rpc_id=ident, owner_epoch=self.epoch, **evidence)
        if action["kind"] == "close":
            db.execute("UPDATE action SET target_json=?,scope_key=? WHERE action_id=?",
                       (dumps(target), f"close:{self.session_key}:{self.epoch}", action["action_id"]))
        else:
            db.execute("UPDATE action SET target_json=?,turn_id=? WHERE action_id=?",
                       (dumps(target), turn, action["action_id"]))
        return transition_action(db, action, "attempting")

    def _recheck_cancel(self, op):
        self._service_received_prefix()
        with self.state.read() as db:
            turn = turn_row(db, op)
            if turn is not None and turn["terminal_kind"] is not None:
                return {"origin": "native_prompt_terminal_received",
                        "raw_error": {"native_record_ref": json.loads(turn["outcome_json"]).get("terminal_ref")}}
        return None

    @contextmanager
    def _first_write_guard(self, kind, *, permission_frontier=None):
        # The pipe is nonblocking. Guard only the attempt at writing the first
        # byte, never the poll for writable space or a later partial write.
        with self.condition:
            if not self._caught_up(consumed_seq=permission_frontier, include_unframed=permission_frontier is not None):
                raise NativeError(f"New native evidence precedes the {kind} write",
                                  origin="native_received_prefix_pending", write_status="not_written")
            yield

    def _send_prompt(self, raw, prompt, previous_terminal):
        def publish_prompt():
            if self.current_prompt != prompt:
                self.previous_prompt = self.current_prompt
                self.current_prompt = prompt
                self.previous_terminal = previous_terminal

        def mark_written():
            publish_prompt()
            self.written_prompt = prompt

        @contextmanager
        def first_write():
            with self._native_action(prompt[0]), self._first_write_guard("prompt", permission_frontier=frontier):
                if self.provider == "dsh":
                    publish_prompt()
                yield

        prefix_deadline = None
        while True:
            self._service_received_prefix()
            if self.eof or self.unusable or self.stopping or self.service.stopped.is_set():
                raise NativeError("Transport stopped before prompt", write_status="not_written")
            self.adapter.verify_configuration()
            frontier = self.consumed
            try:
                self.transport.send(raw, first_write_guard=first_write, write_gate=self.condition,
                                    on_written=mark_written)
                return
            except NativeError as exc:
                if exc.origin != "native_received_prefix_pending" or self.eof or self.unusable:
                    raise
                if prefix_deadline is None:
                    prefix_deadline = time.monotonic() + self.transport.write_timeout
                remaining = prefix_deadline - time.monotonic()
                if remaining <= 0:
                    raise
                with self.condition:
                    if self.unframed_bytes and not self.pending:
                        self.condition.wait(min(remaining, 0.05))

    def _send_action(self, action, message, raw, audit, *, require_caught_up=False, recheck_permission=False,
                     previous_terminal=None):
        op, turn = action_binding(action)
        action_id = action["action_id"]
        if audit is not None:
            audit.bind(operation_id=op, turn_id=turn, action_id=action_id)
        self._retry_receipts(wait=True)
        self._persist([self._record("out", "acp", op, turn, raw, message, track=True, action_id=action_id)])
        cancelling = action["kind"] == "cancel"
        error = self._recheck_cancel(op) if cancelling else None
        if error or self.stopping or self.service.stopped.is_set() or self.eof or self.transport is None:
            status = "not_written"
        else:
            try:
                self._verify_owner_for_io()
                if require_caught_up and not self._caught_up():
                    status = "not_written"
                    error = {"origin": "native_received_prefix_pending"}
                else:
                    kind = action["kind"]
                    closing = action_id if kind == "close" else None
                    prefix_guard = nullcontext
                    if cancelling or recheck_permission:
                        prefix_guard = partial(self._first_write_guard, kind,
                                               permission_frontier=self.consumed if recheck_permission else None)

                    @contextmanager
                    def first_write():
                        with self._native_action(op, closing_action=closing), prefix_guard():
                            yield

                    with audit.measure("native_write") if audit is not None else nullcontext():
                        if kind == "prompt":
                            self._send_prompt(raw, (op, turn, message["id"]), previous_terminal)
                        else:
                            self.transport.send(raw, first_write_guard=first_write)
                    status = "written"
            except NativeError as exc:
                status = exc.write_status
                error = {"message": str(exc), "origin": exc.origin, "raw_error": exc.raw_error}
                if exc.native_record_ref is not None:
                    error["native_record_ref"] = exc.native_record_ref
                if cancelling and exc.origin == "native_received_prefix_pending":
                    error = self._recheck_cancel(op) or error
        records = [self._record("local", "write_receipt", op, turn, action_id=action_id,
                                attempt_no=action["attempt_no"], write_status=status, error=error)]
        try:
            self._persist(records)
        except PersistenceFailed as exc:
            if audit is not None:
                audit.record_error("native_receipt", "audit_unavailable", str(exc),
                                   operation_id=op, turn_id=turn, action_id=action_id)
            self.service.retain_write(action, status)
            if exc.member is None:
                raise
            self.deferred.append((exc.member, records))
        if status == "unknown" and self.close_intent != action_id:
            self.unusable = True
        return status

    def drive_close(self, action_id, audit=None):
        if self.initializing or self.eof:
            return
        if self.transport is None and self.evidence_store is not None:
            self._resume_for_close(action_id)
        if self.transport is None or self.session is None or self.eof:
            return
        self._service_received_prefix()
        with self._owned_write() as (db, task):
            action = by_action(db, action_id)
            if action is None or action["phase"] != "intent":
                return
            op, turn = action_binding(action)
            if op != task["current_operation_id"]:
                return
            ident = self._next_rpc()
            action = self._attempt_action(db, action, turn, ident)
        self.rpcs[dumps(ident)] = (op, turn, action_id)
        message = {"jsonrpc": "2.0", "id": ident, "method": "session/close", "params": {"sessionId": self.session}}
        if self._send_action(action, message, encode(message), audit) != "not_written":
            deadline_ns = time.monotonic_ns() + CLOSE_RESPONSE_SECONDS * 1_000_000_000
            self.close_observation = (deadline_ns, action_id, op, turn, action["attempt_no"])
        elif self.evidence_store is not None:
            self._native_close_unconfirmed(action_id, "close_request_not_written")

    def _resume_for_close(self, action_id):
        with self.state.read() as db:
            task = self._owned(db)
            action = by_action(db, action_id)
            if action is None or action["phase"] != "intent" or action["operation_id"] != task["current_operation_id"]:
                return
            original = attachments(db, self.task_id, bound=True)
        if original is None:
            self._native_close_unconfirmed(action_id, "native_session_unavailable")
            return
        self.initializing = action["operation_id"]
        try:
            self._connect(action["operation_id"], configure=False, closing_action=action_id)
        except NativeError as exc:
            self._native_close_unconfirmed(action_id, exc.origin, exc.native_record_ref)
        finally:
            self.initializing = None

    def _native_close_unconfirmed(self, action_id, reason, ref=None):
        with self._owned_write() as (db, task):
            action = by_action(db, action_id)
            if action is None or action["phase"] not in ("intent", "not_sent"):
                return
            operation = OperationRef(task["provider"], self.task_id, action["operation_id"])
            if action["phase"] == "intent":
                transition_action(db, action, "not_sent", write_status="not_written")
            self.evidence_store.record_close(db, operation, "unconfirmed", {
                "binding": {**self._operation_binding(operation.operation_id), "provider": task["provider"]},
                "observed_at": utc_now(), "source_ref": self._source_ref(ref), "reason": reason,
            })
        self.pause.reset()
        self.close_deadline = time.monotonic()
        self.service.changed()

    def _expire_close_observation(self):
        observation = self.close_observation
        if observation is None or time.monotonic_ns() < observation[0]:
            return
        while self._finish_received_rpc_prefix(observation[0]):
            if self.close_observation != observation or self.eof:
                return
        _, action_id, op, turn, attempt_no = observation
        self.close_observation = None
        self._persist([self._record("local", "close_response_timeout", op, turn,
                                   action_id=action_id, attempt_no=attempt_no)], retain_on_projection_error=True)
        if self.evidence_store is not None:
            self.close_deadline = time.monotonic()

    def send_cancel(self, action, audit):
        message = {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": self.session}}
        self._send_action(action, message, encode(message), audit)

    def _caught_up(self, *, consumed_seq=None, include_unframed=False):
        with self.condition:
            return (not self.pending and not self.deferred and not self.backpressure_waiters and not self.eof
                    and (not include_unframed or not self.unframed_bytes)
                    and (consumed_seq is None or consumed_seq == self.consumed))

    def _answer_automatic_permissions(self):
        if (not self.current_prompt or self.provider not in ("dsh", "agy") or self.stopping
                or self.service.stopped.is_set() or not self._caught_up()):
            return
        op, turn, _ = self.current_prompt
        with self.state.read() as db:
            task = self._owned(db)
            pending = db.execute("SELECT * FROM interaction WHERE turn_id=? AND state='auto_pending'",
                                 (turn,)).fetchall()
        if not pending:
            return
        try:
            with self._native_action(op):
                pass
        except NativeError as exc:
            if getattr(exc, "native_access_blocked", False):
                return
            raise
        for request in pending:
            params = json.loads(request["review_json"])["params"]
            policy, basis = self.permission_policy, None
            if self.provider == "agy":
                if policy == "auto-approve":
                    policy, basis = automatic_callback_policy(params, task["workspace"])
                else:
                    policy, basis = "reject", "unexpected_callback_in_skip_mode"
            result, error = automatic_permission(params, policy)
            with self._owned_write() as (db, task):
                scope = f"reply:{op}:{request['request_id']}"
                action = by_scope(db, scope)
                if task["active_operation_id"] != op or action is not None and action["phase"] != "not_sent":
                    continue
                ident = json.loads(request["native_rpc_json"])
                if action is None:
                    target = {"automatic_policy_error": error}
                    if basis is not None:
                        target["automatic_policy"] = {"choice": policy, "basis": basis}
                    action = add_action(db, task, op, turn, "reply", scope, target,
                                        request_id=request["request_id"])
                action = self._attempt_action(db, action, turn, ident)
                clear_pause(db, task["provider"], self.task_id, "automatic_reply", operation_id=op)
            self.pause.reset()
            message = {"jsonrpc": "2.0", "id": ident, "result": result}
            written = self._send_action(action, message, encode(message), None, require_caught_up=True)
            if error is not None and written == "written":
                self.unusable = True
                break

    def _abort_receives(self):
        with self.condition:
            self.receive_aborted = True
            self.condition.notify_all()

    def _shutdown_and_drain(self, failure):
        if self.transport is None:
            return None, failure
        if failure is not None:
            self._abort_receives()
            return self.transport.shutdown(timeout=1.5), failure

        stopped = Future()

        def shutdown():
            try:
                stopped.set_result(self.transport.shutdown(timeout=1.5))
            except Exception as exc:
                stopped.set_exception(exc)
            finally:
                with self.condition:
                    self.condition.notify_all()

        worker = Thread(target=shutdown, name="chancery-acp-shutdown")
        worker.start()
        try:
            while True:
                with self.condition:
                    self.condition.wait_for(
                        lambda: stopped.done() or any(isinstance(item, Frame) for item in self.inbox),
                        timeout=0.05 if self.deferred else None,
                    )
                    frames = self._take(0, frames_only=True)
                if frames:
                    self._ingest_prefix(frames)
                elif stopped.done():
                    break
                elif self.deferred:
                    self._resume_projection()
        except (PersistenceFailed, JournalCorrupt) as exc:
            failure = exc
        finally:
            self._abort_receives()
            worker.join()
        return stopped.result(), failure

    def _cleanup(self, failure):
        try:
            self.pause.disconnect(reason="eof" if self.eof else "disconnect")
            self._begin_retirement()
        except (sqlite3.Error, ToolError, StateError, ValueError):
            pass
        resource, failure = self._shutdown_and_drain(failure)
        if resource is not None and self.evidence_store is not None:
            group_exited = (process_group_has_exited(self.process_group) if self.process_group is not None
                            else self.transport.pid is None
                            or resource["process_exited"] and process_group_absent(self.transport.pid))
            resource["process_group_exited"] = group_exited
            resource["resources_released"] = resource["resources_released"] and group_exited
        if resource is not None and self.provider == "agy":
            resource["stderr"].pop("tail", None)
        if failure is None:
            try:
                while self._step(0):
                    pass
                self._retry_receipts()
            except PersistenceFailed:
                failure = True
        if resource is not None:
            resource["native_receive_drain_complete"] = (
                failure is None and not resource["stdout_reader_alive"] and not resource["stdout_capture_error"]
                and not self.pending and not self.unframed_bytes and not self.dropped_during_shutdown
            )
            if self.retirement is not None:
                self.retirement["resource"] = {key: resource[key] for key in (
                    "pid", "transport_open", "process_started", "process_exited", "process_exit_code",
                    "process_group_exited", "resources_released", "stdout_reader_alive", "stderr_reader_alive",
                    "native_receive_drain_complete",
                )}
        if self.epoch is None or failure:
            return
        try:
            retired_turn = self.retirement is not None and not self.retirement["active"]
            with self.state.write(timeout=_WRITE_ATTEMPT if retired_turn else None) as db:
                task = self._owned(db)
                if resource is not None:
                    resource["native_queue_shutdown_dropped"] = self.dropped_during_shutdown
                    resource["native_queue_peak"] = {
                        "count": self.peak_pending_count, "bytes": self.peak_pending_bytes,
                        "backpressure_count": self.backpressure_count,
                    }
                    update_task_head(db, self.task_id, **resource)
                close = by_action(db, self.close_intent) if self.close_intent else None
                facts = json.loads(task["head_json"])
                if close is not None and close["phase"] == "intent" and self.session is None and (
                    facts.get("session_creation") in {"not_started", "not_created"}
                ):
                    transition_action(db, close, "not_sent", write_status="not_written", no_native_session=True)
                active = task["active_operation_id"]
                if active and not self.integrity_error:
                    outcome = json.loads(operation_row(db, active)["outcome_json"])
                    diagnostic = outcome.get("diagnostic")
                    state = ("failed" if diagnostic and prompt_action(db, active)["phase"] in {"intent","not_sent"}
                             else "interrupted" if self.service.stopped.is_set() or self.close_deadline is not None
                             else "unknown")
                    reason = ("initialization_failed" if state == "failed"
                              else "controller_stopped" if state == "interrupted" else "native_connection_lost")
                    finish_observation(db, active, state, reason)
                    self._record_non_delivery(db, active, reason)
                db.execute("UPDATE task SET owner_id=NULL,revision=revision+1 WHERE task_id=?", (self.task_id,))
            if active:
                self.service.usage_wake.set()
        except (sqlite3.Error, ToolError):
            # A later owner replays the durable prefix under its own epoch.
            pass

    def _begin_retirement(self):
        if self.evidence_store is None or self.transport is None or self.epoch is None:
            return
        with self.state.read() as db:
            task = self._owned(db)
            op = task["current_operation_id"]
            operation = OperationRef(task["provider"], self.task_id, op)
            binding = self._operation_binding(op)
            turn = turn_row(db, op)
            source = None
            if turn is not None and turn["connection_id"] == self.connection:
                binding.update(turn_id=turn["turn_id"], prompt_rpc_id=json.loads(turn["prompt_rpc_json"]))
                if terminal := db.execute("""
                    SELECT e.seq, m.file_rel, m.sha256 FROM native_event e
                    JOIN native_member m ON (m.task_id,m.first_seq)=(e.task_id,e.member_first_seq)
                    WHERE e.task_id=? AND e.seq=? AND e.connection_id=? AND e.operation_id=? AND e.turn_id=?
                """, (self.task_id, turn["terminal_seq"], self.connection, op, turn["turn_id"])).fetchone():
                    source = dict(terminal)
            start = {
                "owner_epoch": self.epoch, "state": "waiting", "write_released_at": None,
                "evidence": {"binding": binding, "observed_at": utc_now(), "source_ref": None},
            }
        self.retirement = {"operation": operation, "receipt": start, "source": source,
                           "active": task["active_operation_id"] is not None}
        try:
            with self.state.write(timeout=_WRITE_ATTEMPT) as db:
                self._owned(db)
                self.evidence_store.record_retirement(db, operation, start)
        except sqlite3.Error as exc:
            if not write_busy(exc):
                raise

    def retirement_scope(self):
        if self.retirement is not None:
            return {"evidence": self.retirement["receipt"]["evidence"], "resources": self.retirement.get("resource", {}),
                    "source": self.retirement["source"]}

    def finish_released_retirement(self, released_at):
        self._finish_retirement(released_at)

    def _finish_retirement(self, released_at):
        directory_fd, receipt = self.retirement_receipt
        self.service.retirements.apply(directory_fd, receipt, store=self.evidence_store)

    def _record_non_delivery(self, db, op, reason):
        if self.evidence_store is None:
            return
        operation = operation_row(db, op)
        reference = OperationRef(operation["provider"], self.task_id, op)
        action = prompt_action(db, op)
        if action["phase"] == "not_sent":
            evidence = {
                "binding": {**self._operation_binding(op), "provider": operation["provider"]},
                "observed_at": utc_now(), "source_ref": None, "reason": reason,
            }
            self.evidence_store.record_not_sent(db, reference, evidence)
        elif action["phase"] in ("attempting", "unknown"):
            self.evidence_store.mark_send_unknown(db, reference)
