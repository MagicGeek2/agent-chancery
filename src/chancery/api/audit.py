"""Record admission with the action and publish observations after stdout."""

from collections import deque
from contextlib import contextmanager
import math
import os
from queue import Queue
import sqlite3
from threading import Condition, Event, Lock, Thread
import time
from uuid import uuid4

from chancery.providers import EXECUTOR_PROVIDERS
from chancery.agents.quota import ATTEMPT_OUTCOMES, ATTEMPT_REASONS, NATIVE_SOURCES
from chancery.common import ToolError, is_utf8, utc_now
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
_CATALOG_STATUSES = frozenset({
    "observed", "unverified", "unsupported", "authenticated", "auth_required", "timeout", "empty", "error",
})
_CATALOG_REASONS = frozenset({
    "native_catalog_timeout", "native_catalog_invalid", "native_catalog_route_mismatch", "native_catalog_empty",
    "native_catalog_rpc_error", "native_catalog_connection_lost", "native_catalog_connection_failed",
    "native_catalog_cleanup_failed",
    "native_model_list_method_not_found", "native_connection_lost", "invalid_params", "auth_required",
    "agy_menu_timed_out", "agy_menu_error", "agy_menu_empty", "agy_auth_timed_out", "agy_auth_error",
    "agy_auth_auth_required", "acp_initialization_unconfirmed", "acp_session_rejected", "acp_session_unconfirmed",
    "acp_probe_incomplete",
})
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
        if "refresh" in args:
            facts["refresh"] = args["refresh"]
        facts["quota_probed"] = quota_probed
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
        if tool in ("dispatch", "info", "tasks") and isinstance(args, dict) and args.get("provider") in EXECUTOR_PROVIDERS:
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

    def host_meta(self, name):
        with self._lock:
            return self._output.get("client_meta", {}).get(name)

    def host_client(self):
        with self._lock:
            return self._output.get("client_info", {}).get("name")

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
        # A batch has a single invocation and no single provider identity.
        if provider is not None:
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
                                                 "native_prompt_send_unknown", "write_status", "write_status_scope")
                      if key in body})
        if self.tool == "cancel" and body.get("code") == "task_not_active":
            facts.setdefault("action_id", None)
        delivery = body.get("delivery")
        zero_write = body.get("acceptance") == "prompt_not_sent" or body.get("write_status") == "not_written"
        if isinstance(delivery, dict):
            facts["delivery"] = {
                key: delivery[key] for key in ("phase", "state", "write_status", "attempt_no") if key in delivery
            }
            if isinstance(native := delivery.get("native_receipt"), dict):
                facts["delivery"]["native_receipt"] = {
                    key: native[key] for key in ("native_record_ref", "confirmed_effect", "native_rejected_without_effect")
                    if key in native
                }
            phase = delivery.get("state", delivery.get("phase"))
            status = body.get("write_status", delivery.get("write_status"))
            zero_write = phase not in {"sent", "confirmed"} and (phase == "not_sent" or status == "not_written")
        elif "delivery" in body:
            facts["delivery"] = None
        authorized = (admitted or body.get("acceptance") == "accepted" and bool(facts.get("operation_id"))
                      or body.get("write_status_scope") == "business_action"
                      and body.get("write_status") in ("written", "unknown"))
        may_have_sent = body.get("this_call_may_have_sent", authorized and not is_error and not zero_write)
        return facts, bool(may_have_sent and not body.get("replayed"))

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

    def enqueue(self, call):
        with self._lock:
            if self._reserve(call, "updates", wait=True):
                self._queue.put(call)
                self._lock.notify_all()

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
                    return
            if not retrying:
                self._publish_ready(call)
            elif self._publish_or_defer(call) and self._deferred:
                retry_after = time.monotonic()
