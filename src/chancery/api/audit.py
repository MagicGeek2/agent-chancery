"""Record admission with the action and publish observations after stdout."""

from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass
import json
import math
import os
from queue import Queue
import sqlite3
from threading import Condition, Event, Lock, Thread
import time
from uuid import uuid4

from chancery.agents.quota import ATTEMPT_OUTCOMES, ATTEMPT_REASONS, NATIVE_SOURCES
from chancery.common import ToolError, decode_cursor, dumps as compact, encode_cursor, fingerprint, is_utf8, utc_now
from chancery.hosts.codex_wait import publish_read, published as publish_host_wait
from chancery.state.write_batches import MAX_ROWS, WriteBudget, encoded_size
from .caller_sessions import claude_session_id
from .identity import CallerIdentity

IDENTITY = ("provider", "task_id", "operation_id", "turn_id", "action_id")
OUTPUT_FACTS = (
    "state", "request_key", "request_id", "operation", "acceptance", "replayed", "delivery", "this_call_may_have_sent",
    "native_prompt_send_unknown", "prompt_terminal", "terminal_kind", "native_stop_confirmed",
    "session_close_requested", "native_session_closed", "wait_timed_out", "observation_stopped",
    "source", "snapshot_sha256", "offset", "next_offset", "eof", "notification_id", "diagnostic_summary",
)
STORE_ERRORS = (OSError, RuntimeError, sqlite3.Error)
SAVE_ERRORS = (*STORE_ERRORS, ValueError, TypeError)
AUDIT_LIMITS = {name: 64 for name in ("control", "query", "page", "wait", "quota", "rejected", "updates")}
PUBLISH_BATCH_SIZE = 8
FULL_READ_GRACE_SECONDS = 0.2
MAINTENANCE_DUE = object()
_ERROR_FILTER = "json_type(output_json,'$.audit_errors')='array'"
_CATALOG_STATUSES = frozenset({
    "observed", "unverified", "unsupported", "authenticated", "auth_required", "timeout", "empty", "error",
})
_CATALOG_REASONS = frozenset({
    "native_catalog_timeout", "native_catalog_invalid", "native_catalog_route_mismatch", "native_catalog_empty",
    "native_catalog_rpc_error", "native_catalog_connection_lost", "native_catalog_connection_failed",
    "native_model_list_method_not_found", "native_connection_lost", "invalid_params", "auth_required",
    "agy_menu_timed_out", "agy_menu_error", "agy_menu_empty", "agy_auth_timed_out", "agy_auth_error",
    "agy_auth_auth_required", "acp_initialization_unconfirmed", "acp_session_rejected", "acp_session_unconfirmed",
    "acp_probe_incomplete",
})
_ROW_UPDATE = """
    UPDATE call_audit SET published_seq=?,provider=?,task_id=?,operation_id=?,turn_id=?,timing_json=?,output_json=?
    WHERE invocation_id=? AND published_seq IS NULL
"""
_ROW_INSERT = """
    INSERT INTO call_audit(invocation_id,published_seq,connection_id,rpc_id_json,tool,provider,task_id,
        operation_id,turn_id,input_sha256,timing_json,output_json)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
"""
_ROW_REFRESH = """
    UPDATE call_audit SET provider=?,task_id=?,operation_id=?,turn_id=?,timing_json=?,output_json=?
    WHERE invocation_id=? AND published_seq IS NOT NULL
"""


def _parse_record(row):
    record = dict(row)
    rpc_id = record.pop("rpc_id_json")
    action = {key: record.pop(f"action_{key}") for key in ("id", "kind", "phase", "attempt_no", "receipt_json")}
    if record["input_ref"] is None:
        del record["input_ref"]
    record["jsonrpc_id"] = json.loads(rpc_id) if rpc_id is not None else None
    record["timing"] = json.loads(record.pop("timing_json"))
    output = record["output"] = json.loads(record.pop("output_json"))
    if "write_status" in output:
        output.setdefault("write_status_scope", "mcp_response")
    if isinstance(delivery := output.get("delivery"), dict) and "write_status" in delivery:
        delivery.setdefault("write_status_scope", "business_action")
    if action_id := action.pop("id"):
        receipt = json.loads(action.pop("receipt_json") or "null")
        if isinstance(receipt, dict) and "write_status" in receipt:
            receipt.setdefault("write_status_scope", "business_action")
        record["action"] = {"action_id": action_id, **action, "receipt": receipt}
    return record


def _failure(record, output):
    return {
        **{key: record[key] for key in ("invocation_id", "connection_id", "tool", "provider", "task_id",
                                        "operation_id", "turn_id")},
        "at_ns": output["audit_failure_at_ns"],
        "audit_errors": output["audit_errors"],
    }


def _metadata(source, keys):
    entries = {}
    for key in keys:
        value = source.get(key)
        if isinstance(value, str) and len(value) <= 1024 and is_utf8(value):
            entries[key] = value
    return entries


def _read_metadata(tool, args, *, catalog_probed, quota_probed):
    # args passed validation. Catalog outcomes are recorded at the probe itself.
    if tool == "tasks":
        return {"view": args.get("view", "full")}
    if tool != "info" or "section" not in args:
        return {}
    section = args["section"]
    facts = {"section": section}
    if section == "policy":
        facts["view"] = args.get("view", "full")
    elif section == "agents" and "provider" in args:
        if "refresh" in args:
            facts["refresh"] = args["refresh"]
        facts["catalog_probed"] = catalog_probed
        facts["quota_probed"] = quota_probed
    elif section == "quota":
        facts.update(refresh=args.get("refresh", False), quota_probed=quota_probed)
    return facts


class AuditCall:
    def __init__(self, log, rpc_id, tool, args, client, meta, started, ingress_ms, *, caller=None):
        self.log = log
        self.invocation_id = str(uuid4())
        self.rpc_id = rpc_id
        self.tool = tool
        self.started = started
        self.input_sha256 = None
        self.host_wait_registered = False
        self.codex_events = ()
        self._lock = Lock()
        self._identity = {}
        self.caller = caller if caller is not None else CallerIdentity.resolve(None, client)
        self.claude_process_session_id = (log.claude_session_id
                                          if self.caller.family == "claude" and self.caller.source != "conflict" else None)
        self.claude_hook_session_id = None
        self.received_at = utc_now()
        self._output = {"received_at": self.received_at, "caller_family": self.caller.family,
                        "caller_identity_source": self.caller.source}
        if self.claude_process_session_id:
            self._output["claude_process_session_id"] = self.claude_process_session_id
        if self.caller.handshake_family is not None:
            self._output["handshake_caller_family"] = self.caller.handshake_family
        for field, data in (
            ("client_info", _metadata(client, ("name", "version"))),
            ("client_meta", _metadata(meta, ("threadId", "claudecode/toolUseId"))),
        ):
            if data:
                self._output[field] = data
        self._timing = {"ingress_ms": ingress_ms}
        self._revision = 0
        self._written = False
        self._published = False
        self._read_grace_until = None
        if tool in ("dispatch", "info", "tasks") and isinstance(args, dict) and args.get("provider") in ("kimi", "dsh", "codex", "agy"):
            self._identity["provider"] = args["provider"]

    @contextmanager
    def measure(self, stage):
        started = time.monotonic_ns()
        try:
            yield
        finally:
            self.add_time(stage, time.monotonic_ns() - started)

    def add_time(self, stage, nanoseconds):
        field = stage + "_ms"
        with self._lock:
            self._timing[field] = round(self._timing.get(field, 0) + nanoseconds / 1e6, 3)
            written = self._written
            self._revision += 1
        if written:
            self.log.dirty(self)

    def digest(self, args):
        if self.tool == "respond" and isinstance(args.get("content", {}).get("answers"), dict):
            with self.log.state.read() as db:
                request = db.execute("SELECT review_json FROM codex_interaction WHERE task_id=? AND request_id=?",
                                     (args["task_id"], args["request_id"])).fetchone()
            if request is not None:
                from chancery.tasks.records import redact_codex_answers

                content = args["content"]
                answers = redact_codex_answers(content["answers"], json.loads(request["review_json"]))
                args = {**args, "content": {**content, "answers": answers}}
        self.input_sha256 = fingerprint(args)

    def host_meta(self, name):
        with self._lock:
            return self._output.get("client_meta", {}).get(name)

    def host_client(self):
        with self._lock:
            return self._output.get("client_info", {}).get("name")

    def ensure_durable(self, db):
        if db.execute("SELECT 1 FROM call_audit WHERE invocation_id=?", (self.invocation_id,)).fetchone() is None:
            _, identity, timing, output = self._snapshot()
            self._insert(db, None, identity, timing, output)

    def record_host_reply(self, digest, observations):
        with self._lock:
            if digest is not None:
                self._output["host_body_sha256"] = digest
            if observations:
                self._output["host_observations"] = observations
            self._revision += 1

    def record_wire_digest(self, sha256):
        with self._lock:
            if self._output.get("host_body_sha256"):
                self._output["wire_sha256"] = sha256
                self._revision += 1

    def record_native_version(self, version):
        with self._lock:
            self._output["native_version"] = version
            self._revision += 1
            written = self._written
        if written:
            self.log.dirty(self)

    def record_catalog_probe(self, status, reason):
        with self._lock:
            self._output.update(
                catalog_probed=True,
                catalog_status=status if isinstance(status, str) and status in _CATALOG_STATUSES else "unknown",
                catalog_reason=reason if isinstance(reason, str) and reason in _CATALOG_REASONS else "unknown",
            )
            self._revision += 1

    def record_quota_probe(self, provider, outcome, reason, elapsed_ms):
        if not isinstance(provider, str) or provider not in NATIVE_SOURCES:
            return
        self.bind(provider=provider)
        with self._lock:
            self._output.update(
                quota_probed=True,
                quota_outcome=outcome if isinstance(outcome, str) and outcome in ATTEMPT_OUTCOMES else "unknown",
                quota_reason=(reason if reason is None or isinstance(reason, str) and reason in ATTEMPT_REASONS
                              else "unknown"),
            )
            if type(elapsed_ms) in (int, float) and 0 <= elapsed_ms and math.isfinite(elapsed_ms):
                self._output["quota_elapsed_ms"] = elapsed_ms
            self._revision += 1

    def bind(self, **identity):
        with self._lock:
            new = {key: identity[key] for key in IDENTITY if identity.get(key) is not None and key not in self._identity}
            if not new:
                return
            self._identity.update(new)
            self._revision += 1
            written = self._written
        if written:
            self.log.dirty(self)

    def _snapshot(self):
        with self._lock:
            identity = self._identity.copy()
            output = self._output.copy()
            if "action_id" in identity:
                output["action_id"] = identity["action_id"]
            if self.codex_events:
                output["host_observations"] = [item[:3] for item in self.codex_events]
            return self._revision, identity, self._timing.copy(), output

    def _insert(self, db, seq, identity, timing, output):
        self._insert_encoded(db, seq, compact(self.rpc_id), self._encode(identity, timing, output))

    def _encode(self, identity, timing, output):
        return (*(identity.get(key) for key in IDENTITY[:-1]), compact(timing), compact(output))

    def _insert_encoded(self, db, seq, rpc_json, values):
        db.execute(_ROW_INSERT, (
            self.invocation_id, seq, self.log.connection_id, rpc_json, self.tool,
            *values[:4], self.input_sha256, *values[4:],
        ))

    def admit(self, db, **identity):
        """Insert the audit record in the caller's business transaction before any native write."""
        self.bind(**identity)
        _, binding, timing, output = self._snapshot()
        try:
            self._insert(db, None, binding, timing, {**output, "admitted": True})
        except Exception as exc:
            self.record_error("admission", "audit_unavailable", str(exc))
            raise ToolError("audit_unavailable", "Action admission could not be audited durably.", **binding) from exc
        with self._lock:
            self._output["admitted"] = True

    def record_error(self, stage, code, message, **identity):
        self.bind(**identity)
        with self._lock:
            error = {
                "invocation_id": self.invocation_id,
                "operation_id": self._identity.get("operation_id"),
                "action_id": self._identity.get("action_id"),
                "stage": stage,
                "code": code,
                "message": str(message).encode("utf-8", "backslashreplace").decode(),
            }
            if error in self._output.get("audit_errors", ()):
                return
            self._output["audit_errors"] = [*self._output.get("audit_errors", ()), error]
            self._output["audit_failure_at_ns"] = time.time_ns()
            self._revision += 1
        self.log.dirty(self)

    def errors(self, operation_id):
        return self.log.errors(operation_id)

    def stack(self, stage, frames):
        with self._lock:
            if not self._written:
                self._timing.setdefault("slow_stacks", {}).setdefault(stage, frames)

    def sampled(self, stage):
        with self._lock:
            return stage in self._timing.get("slow_stacks", ())

    def body(self, body, is_error, *, read_args=None):
        self.bind(**{key: body[key] for key in IDENTITY if key in body})
        with self._lock:
            self._output["is_error"] = is_error
            self._output.update({key: body[key] for key in OUTPUT_FACTS if key in body})
            if read_args is not None:
                self._output.update(_read_metadata(self.tool, read_args,
                                                   catalog_probed=self._output.get("catalog_probed", False),
                                                   quota_probed=self._output.get("quota_probed", False)))
            if body.get("write_status_scope") == "business_action":
                self._output["operation_delivery"] = {key: body[key] for key in ("write_status", "write_status_scope")}
            if isinstance(diagnostic := body.get("diagnostic"), dict) and diagnostic.get("write_status_scope"):
                self._output["diagnostic"] = {key: diagnostic[key] for key in (
                    "code", "method", "native_record_ref", "write_status", "write_status_scope",
                ) if key in diagnostic}
            if is_error:
                self._output["error"] = {key: body[key] for key in ("code", "message") if key in body}
            if is_error and body.get("code") == "audit_unavailable":
                # An exception may have rolled back the write transaction after the insert succeeded.
                self._output.pop("admitted", None)
            self._revision += 1
            written = self._written
        if written:
            self.log.dirty(self)

    def internal_error(self, exc):
        with self._lock:
            self._output["handler_error_type"] = type(exc).__name__
            may_have_sent = self._output.get("admitted", False)
            identity = self._identity.copy()
        if may_have_sent:
            return ToolError("delivery_unknown", "The tool could not confirm delivery.", may_have_sent=True,
                             **identity).body()
        return ToolError("source_unavailable", "The tool could not complete the request.", **identity).body()

    def response_evidence(self, body, is_error):
        with self._lock:
            facts = self._identity.copy()
            admitted = self._output.get("admitted", False)
        facts.update({key: body[key] for key in (*IDENTITY, "acceptance", "replayed", "request_key", "request_id",
                                                 "native_prompt_send_unknown") if key in body})
        delivery = body.get("delivery")
        zero_write = body.get("acceptance") == "prompt_not_sent"
        if isinstance(delivery, dict):
            facts["delivery"] = {
                key: delivery[key] for key in ("phase", "write_status", "attempt_no") if key in delivery
            }
            if isinstance(native := delivery.get("native_receipt"), dict):
                facts["delivery"]["native_receipt"] = {
                    key: native[key] for key in ("native_record_ref", "confirmed_effect", "native_rejected_without_effect")
                    if key in native
                }
            phase, status = delivery.get("phase"), delivery.get("write_status")
            zero_write = phase not in {"sent", "confirmed"} and (phase == "not_sent" or status == "not_written")
        elif "delivery" in body:
            facts["delivery"] = None
        may_have_sent = body.get("this_call_may_have_sent", admitted and not is_error and not zero_write)
        return facts, bool(may_have_sent and not body.get("replayed"))

    def written(self, status, frame_bytes, accepted_bytes, error=None):
        with self._lock:
            if self._written:
                return
            self._output.update(write_status=status, write_status_scope="mcp_response",
                                frame_bytes=frame_bytes, bytes_written=accepted_bytes,
                                flushed=status == "flushed")
            if error:
                self._output["stdout_error"] = error
            self._timing["total_ms"] = round((time.monotonic_ns() - self.started) / 1e6, 3)
            self._written = True
        self.log.enqueue(self)


@dataclass(frozen=True)
class _AuditWrite:
    call: AuditCall
    revision: int
    values: tuple
    size: int
    rpc_json: str | None

    @classmethod
    def prepare(cls, call, *, publish=False):
        revision, identity, timing, output = call._snapshot()
        values = call._encode(identity, timing, output)
        rpc_json = compact(call.rpc_id) if publish else None
        size = encoded_size(*values, call.invocation_id, rpc_json)
        if publish:
            size += encoded_size(call.log.connection_id, call.tool, call.input_sha256)
        return cls(call, revision, values, size, rpc_json)


class AuditLog:
    def __init__(self, state):
        self.connection_id = str(uuid4())
        self.claude_session_id = claude_session_id(os.environ.get("CLAUDE_CODE_SESSION_ID"))
        self.state = state
        self._queue = Queue()
        self._dirty = {}
        self._lock = Condition()
        self._reserved = {}
        self._capacity = {name: dict(count=0, peak_count=0, overflowed=0, limit_count=limit)
                          for name, limit in AUDIT_LIMITS.items()}
        self._deferred = deque()
        self._read_pacing_stopped = False
        self._stop = Event()
        self._worker = Thread(target=self._run, name="call-audit", daemon=True)

    def start(self):
        self._worker.start()

    def close(self, seconds):
        with self._lock:
            self._stop.set()
            self._lock.notify_all()
        self._worker.join(seconds)

    def snapshot(self):
        with self._lock:
            return {"capacity": {name: stats.copy() for name, stats in self._capacity.items()},
                    "ready": self._queue.qsize(), "retrying": len(self._deferred), "dirty": len(self._dirty)}

    def _reserve(self, call, name, *, wait=False):
        invocation = call.invocation_id
        if invocation in self._reserved:
            return True
        stats = self._capacity[name]
        if stats["count"] >= stats["limit_count"]:
            stats["overflowed"] += 1
            if not wait:
                return False
            self._lock.wait_for(lambda: self._stop.is_set() or invocation in self._reserved
                                or stats["count"] < stats["limit_count"])
            if invocation in self._reserved:
                return True
            if stats["count"] >= stats["limit_count"]:
                return False
        self._reserved[invocation] = name
        stats["count"] += 1
        stats["peak_count"] = max(stats["peak_count"], stats["count"])
        if stats["count"] == stats["limit_count"] and name in ("query", "page"):
            call._read_grace_until = time.monotonic() + FULL_READ_GRACE_SECONDS
        return True

    def reserve(self, call, name):
        """Reserve publication before admitting a tool, independently of stdout."""
        with self._lock:
            return self._reserve(call, name)

    def pace_full_read(self, call, lane):
        deadline = call._read_grace_until
        if deadline is None:
            return
        # Queueing uses the same budget that started at reservation. Only an
        # admitted read worker waits; ingress can still reject at capacity.
        with self._lock:
            stats = self._capacity[lane]
            self._lock.wait_for(
                lambda: self._read_pacing_stopped or self._stop.is_set() or stats["count"] < stats["limit_count"],
                timeout=max(0, deadline - time.monotonic()),
            )

    def stop_read_pacing(self):
        """Wake admitted reads so shutdown can drain their replies."""
        with self._lock:
            self._read_pacing_stopped = True
            self._lock.notify_all()

    def dirty(self, call):
        # Late evidence backpressures its producer, independently of new admissions.
        with self._lock:
            if self._reserve(call, "updates", wait=True):
                self._dirty[call.invocation_id] = call
                self._lock.notify_all()

    def enqueue(self, call):
        with self._lock:
            if self._reserve(call, "updates", wait=True):
                self._queue.put(call)
                self._lock.notify_all()

    def _clear_dirty(self, call, revision):
        with self._lock, call._lock:
            call._published = True
            if call._revision == revision:
                self._dirty.pop(call.invocation_id, None)
                if (name := self._reserved.pop(call.invocation_id, None)) is not None:
                    self._capacity[name]["count"] -= 1
                    self._lock.notify_all()
            else:
                self._dirty[call.invocation_id] = call

    def _write_publication(self, db, prepared):
        call = prepared.call
        seq = db.execute("SELECT COALESCE(MAX(published_seq),0)+1 FROM call_audit").fetchone()[0]
        update = db.execute(_ROW_UPDATE, (seq, *prepared.values, call.invocation_id))
        if not update.rowcount:
            call._insert_encoded(db, seq, prepared.rpc_json, prepared.values)
        if call.host_wait_registered:
            publish_host_wait(db, call.invocation_id)
        return True

    @staticmethod
    def _write_dirty(db, prepared):
        return db.execute(_ROW_REFRESH, (*prepared.values, prepared.call.invocation_id)).rowcount

    def _write_slices(self, pending, save):
        while pending:
            saved = []
            consumed = 0
            with self.state.write(notify=False) as db:
                budget = WriteBudget()
                for prepared in pending:
                    fits = budget.add(1, prepared.size)
                    if not fits and consumed:
                        break
                    if save(db, prepared):
                        saved.append(prepared)
                    consumed += 1
                    # An existing audit row can contain an indivisible RPC ID or
                    # evidence document over the byte budget. Write it alone.
                    if not fits:
                        break
            # Drop only the committed prefix, and release reservations at its revision.
            for _ in range(consumed):
                pending.popleft()
            for prepared in saved:
                self._clear_dirty(prepared.call, prepared.revision)

    def _publish(self, call):
        prepared = _AuditWrite.prepare(call, publish=True)
        if call.codex_events or call.host_wait_registered:
            # A host receipt keeps its observation proofs, audit and wait release together.
            with self.state.write(notify=False) as db:
                before = db.total_changes
                publish_read(db, call.codex_events)
                delivery_changed = db.total_changes != before
                self._write_publication(db, prepared)
            self.state.changes.publish(host_only=not delivery_changed)
            self._clear_dirty(call, prepared.revision)
        else:
            self._write_slices(deque([prepared]), self._write_publication)

    def _publish_batch(self, calls):
        try:
            pending = deque(_AuditWrite.prepare(call, publish=True) for call in calls)
        except SAVE_ERRORS:
            pass
        else:
            try:
                self._write_slices(pending, self._write_publication)
            except SAVE_ERRORS:
                calls = (prepared.call for prepared in pending)
            else:
                return
        # Retry the uncommitted suffix in queue order. Isolate a failed record
        # so the rest of the ready queue can still be published.
        for call in calls:
            self._publish_or_defer(call)

    def _publish_or_defer(self, call):
        try:
            self._publish(call)
        except SAVE_ERRORS as exc:
            call.record_error("publish", "audit_unavailable", str(exc))
            with self._lock:
                self._deferred.append(call)
            return False
        return True

    def _publish_ready(self, first):
        # The worker is the only consumer. Take a bounded prefix of the ready
        # queue without waiting for any more replies.
        additional = min(self._queue.qsize(), PUBLISH_BATCH_SIZE - 1)
        if not additional:
            self._publish_or_defer(first)
            return
        calls = [first, *(self._queue.get_nowait() for _ in range(additional))]
        if not any(call.codex_events or call.host_wait_registered for call in calls):
            self._publish_batch(calls)
            return
        for call in calls:
            self._publish_or_defer(call)

    def _save_dirty(self):
        with self._lock:
            dirty = [call for call in self._dirty.values() if call._published]
        for start in range(0, len(dirty), MAX_ROWS):
            pending = deque(_AuditWrite.prepare(call) for call in dirty[start:start + MAX_ROWS])
            self._write_slices(pending, self._write_dirty)

    def _flush_updates(self):
        try:
            self._save_dirty()
        except SAVE_ERRORS as exc:
            with self._lock:
                dirty = [item for item in self._dirty.values() if item._published]
            for item in dirty:
                item.record_error("evidence_update", "audit_unavailable", str(exc))

    def _take_ready(self, retry_after):
        with self._lock:
            while self._queue.empty():
                if self._stop.is_set():
                    return None
                # Only actual deferred publications or late evidence need a deadline.
                timeout = None
                if self._deferred or any(call._published for call in self._dirty.values()):
                    timeout = retry_after - time.monotonic()
                    if timeout <= 0:
                        return MAINTENANCE_DUE
                self._lock.wait(timeout)
            return self._queue.get_nowait()

    def _run(self):
        retry_after = 0
        while True:
            call = None
            if time.monotonic() >= retry_after:
                self._flush_updates()
                retry_after = time.monotonic() + 0.1
                with self._lock:
                    if self._deferred:
                        call = self._deferred.popleft()
            retrying = call is not None
            if not retrying:
                call = self._take_ready(retry_after)
                if call is MAINTENANCE_DUE:
                    continue
                if call is None:
                    self._flush_updates()
                    return
            if not retrying:
                self._publish_ready(call)
            elif self._publish_or_defer(call) and self._deferred:
                retry_after = time.monotonic()

    def _pending_failures(self, provider=None, operation_id=None):
        with self._lock:
            dirty = list(self._dirty.values())
        for call in dirty:
            _, binding, _, output = call._snapshot()
            if provider is not None and binding.get("provider") != provider:
                continue
            if operation_id is not None and binding.get("operation_id") != operation_id:
                continue
            if output.get("audit_errors"):
                yield _failure({
                    "invocation_id": call.invocation_id, "connection_id": self.connection_id, "tool": call.tool,
                    **{key: binding.get(key) for key in IDENTITY},
                }, output)

    def errors(self, operation_id):
        if operation_id is None:
            return []
        failures = []
        try:
            with self.state.read() as db:
                rows = db.execute(f"SELECT output_json FROM call_audit WHERE operation_id=? AND {_ERROR_FILTER}",
                                  (operation_id,))
                failures.extend(error for row in rows for error in json.loads(row[0])["audit_errors"])
        except STORE_ERRORS:
            pass
        for record in self._pending_failures(operation_id=operation_id):
            failures.extend(error for error in record["audit_errors"] if error not in failures)
        return failures

    def page(self, provider, cursor, limit):
        failures = list(self._pending_failures(provider))
        filters = "provider=? AND " if provider else ""
        values = (provider,) if provider else ()
        try:
            with self.state.read() as db:
                generation = list(db.execute("SELECT root_id, install_epoch FROM state_meta").fetchone())
                if cursor is None:
                    through = db.execute(
                        f"SELECT COALESCE(MAX(published_seq),0) FROM call_audit WHERE {filters}published_seq IS NOT NULL",
                        values,
                    ).fetchone()[0]
                    before = through + 1
                else:
                    through, before = _decode_cursor(cursor, provider, generation)
                table = "codex_action" if provider == "codex" else "action"
                columns = ("id", "kind", "phase", "attempt_no", "receipt_json")
                join = "AND {alias}.task_id=c.task_id AND {alias}.operation_id=c.operation_id"
                action_fields = ["action_id", *columns[1:]]
                select = [f"a.{field} AS action_{label}" for label, field in zip(columns, action_fields)]
                additions = ""
                if provider is None:
                    select = [f"coalesce(a.{field},x.{field}) AS action_{label}"
                              for label, field in zip(columns, action_fields)]
                    additions = ("LEFT JOIN codex_action x ON c.provider='codex' "
                                 "AND x.action_id=json_extract(c.output_json,'$.action_id') " + join.format(alias="x"))
                rows = db.execute(f"""
                    SELECT c.*, {', '.join(select)}
                    FROM call_audit c LEFT JOIN {table} a
                      ON a.action_id=json_extract(c.output_json,'$.action_id') {join.format(alias='a')}
                    {additions}
                    WHERE {filters}published_seq<=? AND published_seq<?
                    ORDER BY published_seq DESC LIMIT ?
                    """, (*values, through, before, limit + 1)).fetchall()
                latest = db.execute(
                    f"SELECT * FROM call_audit WHERE {filters}{_ERROR_FILTER} "
                    "ORDER BY json_extract(output_json,'$.audit_failure_at_ns') DESC LIMIT 1", values,
                ).fetchone()
        except STORE_ERRORS as exc:
            raise ToolError("source_unavailable", "Call audit storage could not be read.",
                            latest_audit_failure=max(failures, key=lambda row: row["at_ns"], default=None)) from exc
        if latest:
            failures.append(_failure(latest, json.loads(latest["output_json"])))
        next_cursor = None
        if len(rows) > limit:
            next_cursor = encode_cursor([generation, provider, through, rows[limit - 1]["published_seq"]])
        return {"records": [_parse_record(row) for row in rows[:limit]], "through_seq": through, "next_cursor": next_cursor,
                "latest_audit_failure": max(failures, key=lambda record: record["at_ns"], default=None)}


def _decode_cursor(value, provider, generation):
    try:
        if len(value) > 1024 or not value.isascii():
            raise ValueError
        _, _, through, before = decode_cursor(value)
        if encode_cursor([generation, provider, through, before]) != value:
            raise ValueError
        if not (type(through) is type(before) is int and 0 < before <= through < 2**63 - 1):
            raise ValueError
    except (ValueError, TypeError, RecursionError) as exc:
        raise ToolError("invalid_cursor", "Call cursor is invalid or bound to another selection.") from exc
    return through, before
