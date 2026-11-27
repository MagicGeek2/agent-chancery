"""One owner and one send/project sequence for an attached task."""

from collections import deque
from concurrent.futures import Future
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from functools import partial
import json
import os
import sqlite3
import sys
from threading import Condition, Thread
import time
import traceback

from chancery.agents.routes import route_reference
from chancery.common import ToolError, dumps, rpc_id, utc_now
from chancery.native import Adapter, NativeError, Transport, automatic_permission, encode
from chancery.permissions.projection import publish_reviews
from chancery.state import StateError
from chancery.state.journal import Journal, JournalCorrupt
from .projection import Projection
from .records import (
    EMPTY_SHA, action_binding, add_action, attachments, by_action, by_scope, finish_observation, new_id,
    operation_row, owner_check, prompt_action, set_outcome, task_row, transition_action, turn_row, update_task_head,
)

CLOSE_RESPONSE_SECONDS = 20
NATIVE_QUEUE_LIMIT_COUNT = 512
NATIVE_QUEUE_LIMIT_BYTES = 32 * 1024 * 1024
NATIVE_SLOW_NS = 1_000_000_000


@dataclass
class Frame:
    connection: str
    raw: bytes | None
    message: dict | None
    received_at: str
    received_ns: int
    prompt: tuple | None
    previous_prompt: tuple | None
    previous_terminal: tuple | None
    initialization: str | None
    rpc: tuple | None
    prompt_written: bool
    overflow: dict | None = None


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
        self.unnumbered = 0
        self.unframed_bytes = 0  # Native bytes read but not yet queued as frames.
        self.seq = self.durable = self.consumed = 0
        self.last_projection_timing = None
        self.native_activity = None
        self.slow_native = {}
        self.unsaved_native_stalls = False
        self.connection = self.session = self.session_key = self.session_basis = None
        self.transport = None
        self.eof = False
        self.unusable = False
        self.stopping = False
        self.initializing = None
        self.intercept_startup = False
        self.current_prompt = None
        self.written_prompt = None
        self.previous_prompt = None
        self.previous_terminal = None
        self.kimi_replayed_messages = set()
        self.counter = 0
        self.rpcs = {}
        self.responses = {}
        self.close_deadline = None
        self.close_observation = None
        self.close_intent = None
        self.close_audit = None
        self.integrity_error = None
        self.deferred = deque()
        self.projection = Projection()
        self.permission_reviews_pending = set()
        self.permission_review_retry_at = 0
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
            if now - started < NATIVE_SLOW_NS or self.slow_native.get(stage, {}).get("through_seq") == through:
                return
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
            with self._owned_write() as (db, task):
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
        with self.condition:
            block = os.read(fd, size)
            self.unframed_bytes += len(block)
            return block, self._receive_context()

    def _receive(self, connection, raw, message, *, context=None, first_context=None, overflow=None):
        with self.condition:
            if connection != self.connection:
                return
            received_at, received_ns, prompt, previous, previous_terminal, initializing, written = (
                first_context or context or self._receive_context()
            )
            after_prompt_write = bool(first_context and prompt and written == prompt)
            tracked = None
            if message is not None and "method" not in message and rpc_id(message.get("id")):
                tracked = self.rpcs.get(dumps(message["id"]))
            frame = Frame(connection, raw, message, received_at, received_ns, prompt, previous,
                          previous_terminal, initializing, tracked, after_prompt_write, overflow)
            size = len(raw or b"")
            if raw is not None and not self._queue_space(size):
                self.backpressure_count += 1
                self.backpressure_waiters += 1
                try:
                    self.condition.wait_for(lambda: self.stopping or self._queue_space(size))
                    if not self._queue_space(size):
                        self.dropped_during_shutdown += 1
                        return
                finally:
                    self.backpressure_waiters -= 1
            self.inbox.append(frame)
            if raw is not None:
                if context is not None:
                    self.unframed_bytes -= overflow["bytes_received"] if overflow is not None else size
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
                batch = [item for item in self.inbox if isinstance(item, Frame)]
                self.inbox = deque(item for item in self.inbox if not isinstance(item, Frame))
                return batch or None
            item = self.inbox.popleft()
            if not isinstance(item, Frame):
                return item
            batch = [item]
            size = len(item.raw or b"")
            while (len(batch) < 64 and size < 512 * 1024
                   and self.inbox and isinstance(self.inbox[0], Frame)):
                more = self.inbox.popleft()
                batch.append(more)
                size += len(more.raw or b"")
            return batch

    def _step(self, timeout):
        item = self._take(timeout)
        if item is None:
            if self.deferred:
                self._resume_projection()
                self._answer_dsh_permissions()
            self._publish_permission_reviews()
            return False
        if isinstance(item, list):
            self._ingest(item)
            self._answer_dsh_permissions()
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
                alive = self._step(0.15)
                if not alive and self.transport is None:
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
                self.service.released(self)

    def _owned(self, db):
        return owner_check(db, self.task_id, self.service.instance_id, self.epoch)

    @contextmanager
    def _owned_write(self):
        with self.state.write() as db:
            yield db, self._owned(db)

    def _verify_owner_for_io(self):
        try:
            self.guard.verify()
            with self.state.read() as db:
                task = self._owned(db)
                if json.loads(task["head_json"]).get("lock_identity") != self.guard.identity:
                    raise StateError("Task lock identity differs from the owner record")
        except (OSError, StateError, sqlite3.Error, ToolError) as exc:
            raise PersistenceFailed("Task ownership could not be verified before native I/O") from exc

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
                member = self.journal.append([{k: v for k, v in row.items() if k != "_message"} for row in records])
            synced = time.monotonic_ns()
            with self.condition:
                self.durable = records[-1]["seq"]
            if self.deferred and retain_on_projection_error:
                self.deferred.append((member, records))
                return None
            self._publish(member, records)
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
            self.projection = Projection()
            if member is not None and retain_on_projection_error:
                self.deferred.append((member, records))
                return None
            raise PersistenceFailed(str(exc), member) from exc
        finally:
            self._save_native_stalls()

    def _retry_receipts(self):
        while self.deferred:
            member, records = self.deferred[0]
            try:
                self._publish(member, records)
            except (OSError, sqlite3.Error, JournalCorrupt) as exc:
                self.projection = Projection()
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
        with self._native_phase("projection", through), self._owned_write() as (db, task):
            member.install(db)
            usage = self.projection.apply(db, member, records, task=task)
            db.execute(
                "UPDATE task SET received_seq=?,durable_seq=?,consumed_seq=?,revision=revision+1 WHERE task_id=?",
                (through, through, through, self.task_id),
            )
        with self.condition:
            self.consumed = through
        self._save_native_stalls()
        self.permission_reviews_pending.update(self.projection.permission_dirty)
        self._publish_permission_reviews()
        if usage:
            self.service.usage_wake.set()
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
            with self.state.write() as db:
                task = task_row(db, self.task_id)
                if json.loads(task["head_json"]).get("lock_identity") != self.guard.identity:
                    raise StateError("Task lock does not match the recorded owner")
                self.epoch = task["owner_epoch"] + 1
                db.execute("UPDATE task SET owner_id=?,owner_epoch=?,revision=revision+1 WHERE task_id=?",
                           (self.service.instance_id, self.epoch, self.task_id))
            def remember_truncate(plan):
                self._verify_owner_for_io()
                with self._owned_write() as (db, _):
                    update_task_head(db, self.task_id, pending_truncate=plan)

            pending_truncate = json.loads(task["head_json"]).get("pending_truncate")
            members, bad_tail = self.journal.recover(record_truncate=remember_truncate,
                                                     pending_truncate=pending_truncate)
            for member, records in members:
                self._publish(member, records)
            with self.state.read() as db:
                unpublished = db.execute(
                    "SELECT request_id FROM interaction WHERE state='pending' "
                    "AND turn_id=(SELECT t.turn_id FROM turn t JOIN task k ON t.operation_id=k.current_operation_id "
                    "WHERE k.task_id=?) AND json_extract(review_json,'$.kind')='permission' "
                    "AND (generation IS NOT json_extract(review_json,'$.review_generation') "
                    "OR json_extract(review_json,'$.source_write_pending'))",
                    (self.task_id,),
                )
                self.permission_reviews_pending.update(row["request_id"] for row in unpublished)
            self._publish_permission_reviews()
            with self._owned_write() as (db, task):
                self.seq = self.durable = self.consumed = task["durable_seq"] or 0
                op = task["active_operation_id"]
                if op is not None:
                    prompt = prompt_action(db, op)
                    reason = "unfinished_native_member" if bad_tail else "original_owner_exited"
                    uncertain = prompt["phase"] not in {"intent", "not_sent"}
                    finish_observation(db, op, "unknown" if uncertain else "interrupted", reason)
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
                self.counter = db.execute(
                    "SELECT coalesce(max(CAST(rpc_id_json AS INTEGER)),0) FROM native_event "
                    "WHERE task_id=? AND direction='out' AND json_type(rpc_id_json)='integer'", (self.task_id,),
                ).fetchone()[0]
            if op is not None:
                self.service.usage_wake.set()
        except JournalCorrupt as exc:
            self.integrity_error = str(exc)
            with self._owned_write() as (db, _):
                update_task_head(db, self.task_id, integrity_error=self.integrity_error)
        except (OSError, sqlite3.Error, StateError) as exc:
            raise PersistenceFailed(str(exc)) from exc
        self.service.changed()

    def _ingest(self, frames):
        records = []
        for frame in frames:
            if frame.raw is None:
                self.eof = True
                continue
            msg = frame.message
            if msg is not None and msg.get("jsonrpc") != "2.0":
                msg = None
            op, turn, fields = self._frame_binding(frame, msg)
            origin = "native_frame_overflow" if frame.overflow is not None else "acp"
            if frame.overflow is not None:
                op, turn = frame.prompt[:2] if frame.prompt else (frame.initialization, None)
                fields["overflow"] = frame.overflow
                self.unusable = True
            records.append(self._record("in", origin, op, turn, frame.raw, msg,
                                        received_at=frame.received_at,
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
            if (self.provider == "kimi" and frame.initialization and kind == "agent_message_chunk"
                    and isinstance(session, str) and rpc_id(message_id)):
                self.kimi_replayed_messages.add((session, message_id))
            return frame.initialization, None, fields | {"assignment_basis": "startup"}
        if self.provider == "kimi" and isinstance(session, str) and rpc_id(message_id) and (
            session, message_id
        ) in self.kimi_replayed_messages:
            fields["startup_replay_message_id"] = True
        overlapping = self.provider == "kimi" and frame.previous_prompt is not None
        if overlapping and kind == "usage_update":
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
            self.condition.notify_all()
        for record in records:
            msg = record["_message"]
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
                        if head.get("native_session_closed"):
                            active = task["active_operation_id"]
                            self.close_deadline = time.monotonic() + (1 if active else 0)
                else:
                    self.responses.setdefault(key, (msg, member.ref(record)))

    def _next_rpc(self):
        self.counter += 1
        return self.counter

    def _rpc(self, op, method, params):
        if self.intercept_startup:
            raise StartupSuppressed
        if self.stopping or self.service.stopped.is_set() or self.eof:
            raise NativeError("Native observation stopped before initialization write", write_status="not_written")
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
            self.transport.send(raw)
            deadline = time.monotonic() + 30
            while (key not in self.responses and not self.eof and not self.unusable
                   and not self.stopping and not self.service.stopped.is_set()):
                if self.intercept_startup:
                    raise StartupSuppressed
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._step(min(remaining, 0.1))
            matched = self.responses.pop(key, None)
            if matched is None:
                raise NativeError(f"No matching native response for {method}", origin="native_initialization",
                                  write_status="written")
            response, ref = matched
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
                            or isinstance(data, dict) and data.get("session_created") is False)
                if exc.write_status == "not_written" or rejected:
                    with self._owned_write() as (db, _):
                        update_task_head(db, self.task_id, session_creation="not_created")
            raise
        finally:
            self.rpcs.pop(key, None)

    def _connect(self, op):
        with self.state.read() as db:
            task = self._owned(db)
            prior = attachments(db, self.task_id, bound=True)
            head = json.loads(task["head_json"])
            settings = {**self.service.settings, **json.loads(task["startup_json"])}
        original = prior["native_session_id"] if prior is not None else None
        if original:
            settings["effective_model"] = head.get("configuration", {}).get("effective_model")
        saved_kimi_home = prior["home_ref"] if original and task["provider"] == "kimi" else None
        adapter = Adapter(task["provider"], settings, task["workspace"], saved_kimi_home=saved_kimi_home)
        if original and prior["home_ref"] != adapter.home_ref:
            raise NativeError("Native session home does not match the configured connection",
                              origin="local_capability_rejection", write_status="not_written")
        connection = new_id()
        self.connection = connection
        self.provider = task["provider"]
        route_ref = route_reference(adapter.provider, adapter.argv[0], adapter.home_ref)
        self.kimi_replayed_messages.clear()
        self.permission_policy = settings.get("dsh_permission_policy", "auto-approve")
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
            on_overflow=lambda evidence, context=None: self._receive(connection, b"", None, context=context, overflow=evidence),
            read_stdout=self._read_native_stdout, include_first_context=True,
        )
        self._verify_owner_for_io()
        self.transport.start()
        with self._owned_write() as (db, _):
            update_task_head(db, self.task_id, pid=self.transport.pid, process_started=True, transport_open=True)

        def bind(native_session_id, log_root_ref, evidence):
            facts = dumps({**evidence, "agent_route": route_ref})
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

        config = adapter.open(lambda m, p: self._rpc(op, m, p), original, bind)
        with self._owned_write() as (db, _):
            update_task_head(db, self.task_id, configuration=config)

    def _service_received_prefix(self):
        """Consume received native evidence ahead of making a send decision."""
        prefix = self._take(0, frames_only=True)
        if prefix:
            for offset in range(0, len(prefix), 64):
                self._ingest(prefix[offset:offset+64])
        self._retry_receipts()
        self._publish_permission_reviews()

    def needs_native_launch(self):
        return self.transport is None

    def begin(self, op, audit):
        self.initializing = op
        try:
            # Controls accepted before the worker began can stop construction.
            phase = self._prompt_phase(op)
            if phase != "not_sent":
                if self.needs_native_launch():
                    self._connect(op)
                self._service_received_prefix()
                phase = self._prompt_phase(op)
            if phase == "not_sent":
                self._skip_prompt(op)
                return
            if self.eof or self.stopping or self.service.stopped.is_set():
                raise NativeError("Transport stopped before prompt", write_status="not_written")
            self._prompt(op, audit)
        except StartupSuppressed:
            self._skip_prompt(op, release=True)
            self.unusable = True
        except NativeError as exc:
            self._init_failure(op, exc)
        except sqlite3.Error as exc:
            raise PersistenceFailed(str(exc)) from exc
        finally:
            self.initializing = None
            self.intercept_startup = False
            if self.close_intent is not None and not self.unusable:
                self.drive_close(self.close_intent, self.close_audit)

    def _prompt_phase(self, op):
        with self.state.read() as db:
            return prompt_action(db, op)["phase"]

    def _skip_prompt(self, op, *, release=False):
        resource = self.transport.shutdown(timeout=1.5) if release and self.transport is not None else None
        with self._owned_write() as (db, _):
            if resource is not None:
                update_task_head(db, self.task_id, **resource)
            if self.transport is None or self.intercept_startup:
                update_task_head(db, self.task_id, session_creation="not_created",
                                 **({"process_started": False, "resources_released": True,
                                     "transport_open": False} if self.transport is None else {}))
            close = by_action(db, self.close_intent) if self.close_intent else None
            reason = "session_close_before_send" if close is not None else "cancel_before_send"
            finish_observation(db, op, "interrupted", reason)
            if close is not None and not self.session:
                transition_action(db, close, "not_sent", write_status="not_written", no_native_session=True)
        self.service.usage_wake.set()
        self.service.changed()

    def _init_failure(self, op, exc):
        # Keep the lock until process cleanup establishes what resources remain.
        self.unusable = True
        diagnostic = {"origin": exc.origin, "operation_id": op, "turn_id": None, "message": str(exc),
                      "raw_error": exc.raw_error, "native_record_ref": exc.native_record_ref}
        try:
            with self._owned_write() as (db, _):
                turn = turn_row(db, op)
                if turn is not None:
                    diagnostic["turn_id"] = turn["turn_id"]
                set_outcome(db, op, diagnostic=diagnostic)
        except sqlite3.Error as error:
            raise PersistenceFailed(str(error)) from error

    def _prompt(self, op, audit):
        ident = self._next_rpc()
        turn_id = new_id()
        previous_terminal = None
        with self._owned_write() as (db, task):
            prompt = prompt_action(db, op)
            if task["active_operation_id"] != op or prompt["phase"] != "intent":
                raise ToolError("binding_mismatch", "Prompt is no longer the active intent", task_id=self.task_id)
            previous = db.execute("SELECT turn_id,session_prompt_seq FROM turn WHERE session_key=? "
                                  "ORDER BY session_prompt_seq DESC LIMIT 1", (self.session_key,)).fetchone()
            if self.provider == "kimi" and self.current_prompt is not None:
                last = turn_row(db, self.current_prompt[0])
                if (last is not None and last["turn_id"] == self.current_prompt[1]
                        and last["connection_id"] == self.connection and last["terminal_seq"] is not None):
                    previous_terminal = (last["terminal_seq"], json.loads(last["outcome_json"]).get("stop_reason"))
            text = operation_row(db, op)["prompt_text"]
            message = {"jsonrpc": "2.0", "id": ident, "method": "session/prompt",
                       "params": {"sessionId": self.session, "prompt": [{"type": "text", "text": text}]}}
            raw = encode(message)
            binding = {"owner_epoch": self.epoch, "outbound_seq": self.seq+1,
                       "previous_turn_id": previous["turn_id"] if previous else None,
                       "session_start_basis": self.session_basis}
            db.execute("INSERT INTO turn VALUES (?,?,?,?,?,?,?,?,NULL,NULL,NULL,?,?,?)",
                       (turn_id, self.task_id, op, self.session_key, self.connection,
                        previous["session_prompt_seq"]+1 if previous else 1, dumps(ident), dumps(binding),
                        dumps({"started_at": utc_now()}), 0, EMPTY_SHA))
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
                        "raw_error": {"native_record_ref": json.loads(turn["outcome_json"])["terminal_ref"]}}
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

    def _send_action(self, action, message, raw, audit, *, require_caught_up=False, recheck_permission=False,
                     previous_terminal=None):
        op, turn = action_binding(action)
        action_id = action["action_id"]
        if audit is not None:
            audit.bind(operation_id=op, turn_id=turn, action_id=action_id)
        self._retry_receipts()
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
                    options = {}
                    if cancelling or recheck_permission:
                        options["first_write_guard"] = partial(
                            self._first_write_guard, action["kind"],
                            permission_frontier=self.consumed if recheck_permission else None,
                        )
                    if action["kind"] == "prompt":
                        def publish_prompt():
                            self.previous_prompt = self.current_prompt
                            self.current_prompt = (op, turn, message["id"])
                            self.previous_terminal = previous_terminal

                        def mark_written():
                            if self.provider == "kimi":
                                publish_prompt()
                            self.written_prompt = self.current_prompt

                        if self.provider == "dsh":
                            with self.condition:
                                publish_prompt()
                        options = {"write_gate": self.condition, "on_written": mark_written}
                    with audit.measure("native_write") if audit is not None else nullcontext():
                        self.transport.send(raw, **options)
                    status = "written"
            except NativeError as exc:
                status = exc.write_status
                error = {"message": str(exc), "origin": exc.origin, "raw_error": exc.raw_error}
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
        if self.initializing or self.transport is None or self.session is None or self.eof:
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
            self.close_observation = (time.monotonic()+CLOSE_RESPONSE_SECONDS, action_id, op, turn, action["attempt_no"])

    def _expire_close_observation(self):
        observation = self.close_observation
        if observation is None or time.monotonic() < observation[0]:
            return
        _, action_id, op, turn, attempt_no = observation
        self.close_observation = None
        self._persist([self._record("local", "close_response_timeout", op, turn,
                                   action_id=action_id, attempt_no=attempt_no)], retain_on_projection_error=True)

    def send_cancel(self, action, audit):
        message = {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": self.session}}
        self._send_action(action, message, encode(message), audit)

    def _caught_up(self, *, consumed_seq=None, include_unframed=False):
        with self.condition:
            return (not self.pending and not self.deferred and not self.backpressure_waiters and not self.eof
                    and (not include_unframed or not self.unframed_bytes)
                    and (consumed_seq is None or consumed_seq == self.consumed))

    def _answer_dsh_permissions(self):
        if (not self.current_prompt or self.provider != "dsh" or self.stopping
                or self.service.stopped.is_set() or not self._caught_up()):
            return
        op, turn, _ = self.current_prompt
        with self.state.read() as db:
            pending = db.execute("SELECT * FROM interaction WHERE turn_id=? AND state='auto_pending'",
                                 (turn,)).fetchall()
        for request in pending:
            result, error = automatic_permission(json.loads(request["review_json"])["params"], self.permission_policy)
            with self._owned_write() as (db, task):
                scope = f"reply:{op}:{request['request_id']}"
                action = by_scope(db, scope)
                if task["active_operation_id"] != op or action is not None and action["phase"] != "not_sent":
                    continue
                ident = json.loads(request["native_rpc_json"])
                if action is None:
                    action = add_action(db, task, op, turn, "reply", scope, {"automatic_policy_error": error},
                                        request_id=request["request_id"])
                action = self._attempt_action(db, action, turn, ident)
            message = {"jsonrpc": "2.0", "id": ident, "result": result}
            written = self._send_action(action, message, encode(message), None, require_caught_up=True)
            if error is not None and written == "written":
                self.unusable = True
                break

    def _cleanup(self, failure):
        resource = self.transport.shutdown(timeout=1.5) if self.transport is not None else None
        if failure is None:
            try:
                while self._step(0):
                    pass
                self._retry_receipts()
            except PersistenceFailed:
                failure = True
        if self.epoch is None or failure:
            return
        try:
            with self._owned_write() as (db, task):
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
                db.execute("UPDATE task SET owner_id=NULL,revision=revision+1 WHERE task_id=?", (self.task_id,))
            if active:
                self.service.usage_wake.set()
        except (sqlite3.Error, ToolError):
            # A later owner replays the durable prefix under its own epoch.
            pass
