"""Concurrent, line-framed JSON-RPC transport for the installed MCP server."""

from contextlib import ExitStack, contextmanager, suppress
from functools import partial
import json
import os
from pathlib import Path
from queue import Queue, SimpleQueue
import select
import signal
import sqlite3
import sys
from threading import Condition, Event, Lock, Thread, current_thread, get_ident, main_thread
import time
from traceback import extract_stack

from chancery import __version__
from chancery.agents.catalog import configuration_repair
from chancery.agents.quota_service import MAX_PROBE_SECONDS
from chancery.common import ToolError, dumps as compact, is_utf8, rpc_id
from chancery.feedback.issues import report_issue
from chancery.hosts import CODEX_CEILING_BYTES
from chancery.hosts.broker import HostBroker
from chancery.policy.presentation import capacity_tasks_read
from chancery.policy.store import read_policy_writer_version
from chancery.release import _read_current, _target
from chancery.state.modeb_audit import ModeBAuditLog, needs_persistence
from chancery.state.modeb_projection import complete_refusal as complete_modeb_refusal
from chancery.state.modeb_store import ModeBError
from chancery.tasks.delegation_contract import authorize_mcp_tool
from chancery.tasks.delegation_state import require_direct_child, worker_grant
from chancery.wakeup import WakePipe
from .audit import IDENTITY
from .caller_sessions import scheduling_caller
from .halt_gate import decorate_reliability_error, is_chancery_unreliable
from .identity import CallerIdentity
from .info import Info, SERVER_INFO
from .instructions import MODEL_CONFIGURATION_UNKNOWN, connection_instructions, model_configuration_hint
from .receipts import ReceiptOptions, tool_frame
from .schema import MUTATING, TOOLS, invalid, normalize_arguments, validate

FRAME_LIMIT = 8 * 1024 * 1024
INPUT_LIMITS = (64, 4 * FRAME_LIMIT)
LANE_LIMITS = (64, 4 * FRAME_LIMIT)
OUTPUT_LIMITS = {name: (32, 2 * FRAME_LIMIT) for name in ("control", "query", "page", "wait", "quota")}
OUTPUT_LIMITS["protocol"] = (64, 2 * FRAME_LIMIT)
OUTPUT_LIMITS["rejected"] = (64, 2 * FRAME_LIMIT)
DRAIN_SECONDS = 3
SLOW_CALL_NS = 1_000_000_000
PROTOCOLS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
METHODS = frozenset({"initialize", "ping", "tools/list", "tools/call"})
STOP = object()


def read_frames(read, *, on_oversized=None):
    """Yield (frame, first-received timestamp); a None frame is one parse error."""
    buffer = bytearray()
    oversized = False
    started = 0
    while chunk := read(65536):
        received = time.monotonic_ns()
        start = 0
        while start < len(chunk):
            newline = chunk.find(b"\n", start)
            stop = len(chunk) if newline == -1 else newline + 1
            if not started:
                started = received
            if not oversized:
                if len(buffer) + stop - start > FRAME_LIMIT:
                    buffer.clear()
                    oversized = True
                    if on_oversized is not None:
                        on_oversized()
                else:
                    buffer.extend(chunk[start:stop])
            if newline != -1:
                frame = None if oversized else bytes(buffer)
                buffer.clear()
                yield frame, started
                del frame
                oversized = False
                started = 0
            start = stop
    if started:
        yield None, started


def _requires_identity(tool, args):
    if tool in MUTATING or tool == "list_delegates":
        return True
    if not isinstance(args, dict):
        return tool == "info"
    if tool == "info":
        return args.get("section") not in ("installation", "source", "calls", "policy", "quota", "guide")
    return ((tool == "tasks" and args.get("scope") == "mine")
            or (tool == "wait" and "notification_id" in args))


def _reject_constant(value):
    raise ValueError(f"Invalid JSON constant {value}")


def _frame(request_id, **payload):
    return (compact({"jsonrpc": "2.0", "id": request_id, **payload}) + "\n").encode("utf-8")


def _error(request_id, code, message):
    return _frame(request_id, error={"code": code, "message": message})


def _tool_body(request_id, body, is_error):
    return tool_frame(request_id, compact(body), is_error=is_error)


def _installed_version():
    if not (directory := os.environ.get("CHANCERY_INSTALL_DIR")):
        return None
    try:
        install = Path(directory)
        if target := _read_current(install):
            version = target.removeprefix("releases/")
            _target(install, version)
            return version
    except (OSError, ValueError):
        pass
    return None


def _version_error(body, root):
    code, reason = body.get("code"), body.get("reason")
    if code not in {"policy_unavailable", "policy_invalid", "unknown_tool", "invalid_params"}:
        return body
    installed = _installed_version()
    written = body.get("written_by_version")
    if written is None and code != "policy_invalid" and reason != "policy_invalid":
        written = read_policy_writer_version(root)
    versions = {key: value for key, value in (("installed_version", installed), ("written_by_version", written))
                if value is not None}
    drift = any(version != __version__ for version in versions.values()) if versions else None
    if not (drift or drift is None and code == "unknown_tool"):
        return body
    evidence = [f"Running Chancery version {__version__}"]
    if installed is not None:
        evidence.append(f"installed version {installed}")
    if written is not None:
        evidence.append(f"policy written by version {written}")
    advice = ("Reconnect the MCP session to load the installed version."
              if installed is not None and installed != __version__ else
              "If Chancery was upgraded, reconnect the MCP session to load the new version.")
    return {**body, **versions, "running_version": __version__, "version_drift": drift,
            "message": f"{body['message']} {', '.join(evidence)}. {advice}"}


def _capacity_reply(request_id, body):
    payload = _tool_body(request_id, body, True)
    if len(payload) <= CODEX_CEILING_BYTES:
        return body, payload

    owners = body.get("occupants") or []
    refs = ((body.get("read") or {}).get("arguments") or {}).get("tasks") or []
    best = {**body, "occupants": [], "occupants_truncated": bool(owners or body.get("occupants_truncated")),
            "read": capacity_tasks_read(body if body.get("provider") is not None else {}, truncated=True)}
    payload = _tool_body(request_id, best, True)
    if len(payload) > CODEX_CEILING_BYTES:
        # A request with an ID this large cannot receive a correlated frame
        # within the capacity error budget, even with an empty occupant list.
        return best, _error(None, -32600, "Request ID does not fit in the capacity reply budget")

    low, high = 1, min(len(owners) - 1, len(refs))
    while low <= high:
        count = (low + high) // 2
        candidate = {**body, "occupants": owners[:count], "occupants_truncated": True,
                     "read": {"tool": "wait", "arguments": {"tasks": refs[:count], "seconds": 0}}}
        wire = _tool_body(request_id, candidate, True)
        if len(wire) <= CODEX_CEILING_BYTES:
            best, payload = candidate, wire
            low = count + 1
        else:
            high = count - 1
    return best, payload


class Ingress:
    """Keep the dispatcher's stack while the received frame waits to be parsed."""

    def __init__(self, started):
        self.started = started
        self.stacks = None

    def sampled(self, _stage):
        return self.stacks is not None

    def stack(self, _stage, frames):
        if self.stacks is None:
            self.stacks = frames


class Capacity:
    """Measure queued wire bytes and keep a permit until its consumer is done."""

    def __init__(self, limit_count, limit_bytes):
        self.limit_count = limit_count
        self.limit_bytes = limit_bytes
        self.count = self.bytes = self.peak_count = self.peak_bytes = self.overflowed = 0
        self.waiting_count = self.waiting_bytes = self.peak_waiting_count = self.peak_waiting_bytes = 0
        self.closed = False
        self._condition = Condition()

    def _room(self, size):
        return self.count < self.limit_count and self.bytes + size <= self.limit_bytes

    def acquire(self, size, *, wait=False):
        with self._condition:
            if self.closed:
                return 0
            if not self._room(size):
                self.overflowed += 1
                if not wait or size > self.limit_bytes:
                    return 0
                self.waiting_count += 1
                self.waiting_bytes += size
                self.peak_waiting_count = max(self.peak_waiting_count, self.waiting_count)
                self.peak_waiting_bytes = max(self.peak_waiting_bytes, self.waiting_bytes)
                try:
                    self._condition.wait_for(lambda: self.closed or self._room(size))
                finally:
                    self.waiting_count -= 1
                    self.waiting_bytes -= size
                if self.closed:
                    return 0
            self.count += 1
            self.bytes += size
            self.peak_count = max(self.peak_count, self.count)
            self.peak_bytes = max(self.peak_bytes, self.bytes)
            return self.count

    def release(self, size):
        with self._condition:
            self.count -= 1
            self.bytes -= size
            self._condition.notify_all()

    def oversized(self):
        with self._condition:
            self.overflowed += 1

    def close(self):
        with self._condition:
            self.closed = True
            self._condition.notify_all()

    def snapshot(self):
        with self._condition:
            return {name: getattr(self, name) for name in (
                "count", "bytes", "peak_count", "peak_bytes", "limit_count", "limit_bytes", "overflowed",
                "waiting_count", "waiting_bytes", "peak_waiting_count", "peak_waiting_bytes",
            )}


class Lane:
    """Grow a bounded pool on demand, independently of the other request classes."""

    def __init__(self, name, limit, handler):
        self.name = name
        self.limit = limit
        self.handler = handler
        self.capacity = Capacity(*LANE_LIMITS)
        self.queue = Queue()
        self.threads = []

    def submit(self, item, size):
        pending = self.capacity.acquire(size)
        if not pending:
            return False
        self.queue.put((item, size))
        if len(self.threads) < min(self.limit, pending):
            thread = Thread(target=self._run, name=f"mcp-{self.name}-{len(self.threads)}", daemon=True)
            self.threads.append(thread)
            thread.start()
        return True

    def _run(self):
        while (pending := self.queue.get()) is not STOP:
            item, size = pending
            try:
                self.handler(self.name, *item)
            finally:
                del item, pending
                self.capacity.release(size)

    def finish(self):
        for _ in self.threads:
            self.queue.put(STOP)

    def join(self, deadline):
        for thread in self.threads:
            thread.join(max(0, deadline - time.monotonic()))


class Server:
    def __init__(self, state, tasks, settings, source):
        self.tasks = tasks
        self.audit = ModeBAuditLog(state)
        self._call_type = ModeBAuditLog.call_type
        self._settings = settings
        self.receipts = ReceiptOptions.read(settings)
        self.hosts = HostBroker(state, settings, self.audit.connection_id)
        self.info = Info(source, settings, tasks, self.audit, queues=self.snapshot)
        self._agent_selection = getattr(self.info, "selection", lambda _caller, **_: None)
        self.client = {}
        self.caller_label = settings.get("caller_family")
        self.caller = CallerIdentity("unknown", "uninitialized")
        self._progress = {}
        self._progress_lock = Lock()
        self._current_ingress = None
        self._input_queue = SimpleQueue()
        self._output_queue = Queue()
        self._input_capacity = Capacity(*INPUT_LIMITS)
        # All replies share one stdout and one writer. Each request class has
        # separate space to enqueue its reply while another class is stalled.
        self._output_capacity = {name: Capacity(*limits) for name, limits in OUTPUT_LIMITS.items()}
        self._reader = self._writer = None
        self._sampler = Thread(target=self._sample, name="mcp-observe", daemon=True)
        self._lanes = {name: Lane(name, limit, self._call) for name, limit in (
            ("control", 8), ("query", 8), ("page", 8), ("wait", 32), ("quota", 4),
        )}
        self._stop = Event()
        self._sample_wake = Event()
        self._abort_writes = Event()
        self._stop_ingress = False
        self._stdin_finished = None

    def snapshot(self):
        return {
            "input": self._input_capacity.snapshot(),
            "output": {name: cap.snapshot() for name, cap in self._output_capacity.items()},
            "lanes": {name: lane.capacity.snapshot() for name, lane in self._lanes.items()},
            "audit": self.audit.snapshot(),
        }

    def _signal(self, *_):
        self._stop_ingress = True
        self._input_queue.put(STOP)

    @contextmanager
    def _signals(self):
        if current_thread() is not main_thread():
            yield
            return
        signals = (signal.SIGINT, signal.SIGTERM)
        old = [(item, signal.signal(item, self._signal)) for item in signals]
        try:
            yield
        finally:
            for item, handler in old:
                signal.signal(item, handler)

    def run(self, input_fd=None, output_fd=None):
        self._stdin = sys.stdin.fileno() if input_fd is None else input_fd
        self._stdout = sys.stdout.fileno() if output_fd is None else output_fd
        self._dispatcher = get_ident()
        was_blocking = os.get_blocking(self._stdout)
        with ExitStack() as resources:
            self._reader_wake = WakePipe()
            resources.callback(self._reader_wake.close)
            self._writer_wake = WakePipe()
            resources.callback(self._writer_wake.close)
            resources.enter_context(self._signals())
            if hasattr(self.tasks, "native_observer"):
                self.tasks.native_observer = self._sample_wake.set
                resources.callback(setattr, self.tasks, "native_observer", None)
            os.set_blocking(self._stdout, False)
            resources.callback(os.set_blocking, self._stdout, was_blocking)
            try:
                self.audit.start()
                self.hosts.start()
                if monitor := getattr(self.info, "binding_monitor", None):
                    monitor.start()
                self._reader = self._start_io(self._read, self._reader_wake, "mcp-stdin")
                self._writer = self._start_io(self._write, self._writer_wake, "mcp-stdout")
                self._sampler.start()
                while not self._ingress_interrupted():
                    item = self._input_queue.get()
                    if item is STOP:
                        break
                    frame, ingress, size = item
                    try:
                        self._sample_if_slow(ingress, "ingress_queue", self._dispatcher)
                        with self._progress_lock:
                            self._progress.pop(ingress, None)
                        self._current_ingress = ingress
                        self._handle(frame, ingress.started)
                    finally:
                        self._current_ingress = None
                        del frame, item
                        self._input_capacity.release(size)
            finally:
                self._shutdown()
        return 0

    @staticmethod
    def _start_io(target, pipe, name):
        wake = pipe.dup_reader()

        def run():
            try:
                target(wake)
            finally:
                os.close(wake)

        try:
            thread = Thread(target=run, name=name, daemon=True)
            thread.start()
        except BaseException:
            os.close(wake)
            raise
        return thread

    def _shutdown(self):
        self._input_capacity.close()
        self._reader_wake.wake()
        self.audit.stop_read_pacing()
        if monitor := getattr(self.info, "binding_monitor", None):
            monitor.stop()
        self.info.quotas.stop()
        try:
            self.hosts.close_watch_origin()
            self.tasks.stop_observing()
            for lane in self._lanes.values():
                lane.finish()
            now = time.monotonic()
            for name, lane in self._lanes.items():
                lane.join(now + (MAX_PROBE_SECONDS if name == "quota" else DRAIN_SECONDS))
        finally:
            # Handlers that cannot finish in the drain window keep their admitted
            # business record. They cannot enqueue further output after this.
            with self._progress_lock:
                self._stop.set()
                self._sample_wake.set()
                self._output_queue.put(STOP)
            for capacity in self._output_capacity.values():
                capacity.close()
            if self._reader is not None:
                self._reader.join(0.15)
            while not self._input_queue.empty():
                remaining = self._input_queue.get_nowait()
                if remaining is not STOP:
                    self._input_capacity.release(remaining[2])
            if self._writer is not None:
                self._writer.join(2)
                if self._writer.is_alive():
                    self._abort_writes.set()
                    self._writer_wake.wake()
                    self._writer.join(0.5)
            if self._sampler.ident is not None:
                self._sampler.join(0.15)
            with self._progress_lock:
                incomplete = list(self._progress.items())
                self._progress.clear()
            for call, (stage, worker) in incomplete:
                if isinstance(call, self._call_type):
                    self._sample_if_slow(call, stage, worker)
                    call.written("interrupted", 0, 0, "Server stopped before reply completed.")
            try:
                try:
                    self.tasks.close()
                finally:
                    self.audit.close(1)
            finally:
                self.hosts.stop()

    def _read(self, wake):
        try:
            poller = select.poll()
            poller.register(self._stdin, select.POLLIN)
            poller.register(wake, select.POLLIN)
            read = partial(self._read_chunk, poller, wake)
            for frame, started in read_frames(read, on_oversized=self._input_capacity.oversized):
                size = len(frame) if frame is not None else 0
                ingress = Ingress(started)
                self._progress_at(ingress, "ingress_queue", self._dispatcher)
                if not self._input_capacity.acquire(size, wait=True):
                    break
                self._input_queue.put((frame, ingress, size))
        except OSError:
            pass
        finally:
            self._stdin_finished = time.monotonic()
            self._input_queue.put(STOP)

    def _read_chunk(self, poller, wake, size):
        ready = dict(poller.poll())
        return b"" if wake in ready else os.read(self._stdin, size)

    def _progress_at(self, call, stage, worker=None):
        with self._progress_lock:
            if self._stop.is_set():
                return
            previous = self._progress.get(call)
            self._progress[call] = (stage, worker)
            self._sample_wake.set()
        # A stage can finish after the deadline but before the next sampler tick.
        if previous is not None:
            self._sample_if_slow(call, *previous)

    def _ingress_interrupted(self):
        return (self._stop_ingress or self._abort_writes.is_set()
                or self._stdin_finished is not None and time.monotonic() - self._stdin_finished >= DRAIN_SECONDS)

    def _reply_from_dispatcher(self, payload, call=None, *, lane="protocol"):
        if not self._enqueue(payload, call, lane=lane):
            self._stop_ingress = True

    def _enqueue(self, payload, call=None, *, lane="protocol"):
        ready = time.monotonic_ns()
        if call:
            self._progress_at(call, "stdout_backpressure", self._writer.ident)
        capacity = self._output_capacity[lane]
        size = len(payload)
        reserved = capacity.acquire(size, wait=lane in self._lanes)
        if not reserved and lane == "protocol":
            capacity = self._output_capacity["rejected"]
            reserved = capacity.acquire(size)
        if call:
            call.add_time("stdout_backpressure", time.monotonic_ns() - ready)
        if not reserved:
            if call:
                self._finish_reply(call, "stdout_backpressure", "interrupted", size, 0,
                                   "Reply could not enter the stdout queue.", payload=payload)
            return False
        if call:
            self._progress_at(call, "stdout_queue")
        with self._progress_lock:
            if not self._stop.is_set():
                self._output_queue.put((payload, call, time.monotonic_ns(), capacity))
                return True
        capacity.release(size)
        if call:
            self._finish_reply(call, "stdout_backpressure", "interrupted", size, 0,
                               "Server stopped before the reply could enter the stdout queue.", payload=payload)
        return False

    def _finish_reply(self, call, stage, status, size, sent, error, *, payload=None):
        self._sample_if_slow(call, stage, self._writer.ident)
        call.written(status, size, sent, error, payload=payload)
        with self._progress_lock:
            self._progress.pop(call, None)
        self.hosts.finished(call, flushed=status == "flushed" and sent == size, sent=sent)

    def _handle(self, frame, started):
        try:
            message = json.loads(frame.decode("utf-8"), parse_constant=_reject_constant) if frame else None
        except (ValueError, RecursionError):
            message = None
        if not isinstance(message, dict):
            self._reply_from_dispatcher(_error(None, -32700, "Invalid request JSON"))
            return

        request_id = message.get("id")
        method = message.get("method")
        params = message.get("params", {})
        if "id" not in message and message.get("jsonrpc") == "2.0" and isinstance(method, str) and method:
            if method == "notifications/initialized" and self.caller.initialized:
                self.tasks.start_recovery()
            return
        valid_id = rpc_id(request_id) and (not isinstance(request_id, str) or is_utf8(request_id))
        if not valid_id or message.get("jsonrpc") != "2.0" or not isinstance(method, str) or not method:
            response = _error(request_id if valid_id else None, -32600, "Invalid JSON-RPC request")
        elif not isinstance(params, dict):
            response = _error(request_id, -32602, "params must be an object")
        elif method not in METHODS:
            response = _error(request_id, -32601, "Method not found")
        elif method == "initialize":
            if not self.caller.initialized:
                try:
                    self.receipts = ReceiptOptions.read(self._settings, params)
                except ValueError:
                    self._reply_from_dispatcher(_error(request_id, -32602, "Invalid receipt_format or inline_answer_chars"))
                    return
                client = params.get("clientInfo")
                client = client if isinstance(client, dict) else {}
                caller = CallerIdentity.resolve(self.caller_label, client)
                try:
                    instructions = connection_instructions(caller, self._agent_selection(caller))
                except Exception:
                    self._reply_from_dispatcher(_error(request_id, -32603, "Could not read Agent inventory"))
                    return
                self.client, self.caller, self.instructions = client, caller, instructions
            version = params.get("protocolVersion", "2024-11-05")
            response = _frame(request_id, result={
                "protocolVersion": version if version in PROTOCOLS else PROTOCOLS[0],
                "capabilities": {"tools": {}}, "serverInfo": SERVER_INFO, "instructions": self.instructions,
            })
        elif method == "ping":
            response = _frame(request_id, result={})
        elif method == "tools/list":
            response = _frame(request_id, result={"tools": TOOLS})
        else:
            raw_tool = params.get("name")
            tool = raw_tool if isinstance(raw_tool, str) else ""
            if not is_utf8(tool):
                tool = ""
                raw_tool = None
            args = normalize_arguments(tool, params.get("arguments", {}))
            requires_identity = not self.caller.initialized and _requires_identity(tool, args)
            meta = params.get("_meta")
            submitted = time.monotonic_ns()
            call = self._call_type(self.audit, request_id, tool, args, self.client, meta if isinstance(meta, dict) else {},
                                   started, round((submitted - started) / 1e6, 3), caller=self.caller)
            if tool == "dispatch" and isinstance(args, dict):
                call.record_workspace(args.get("workspace"))
            if requires_identity:
                if not self.audit.reserve(call, "rejected"):
                    self._stop_ingress = True
                    return
                call.body(ToolError("not_initialized", "MCP server not initialized").body(), True)
                self._reply_from_dispatcher(_error(request_id, -32002, "MCP server not initialized"), call, lane="rejected")
                return
            if self._current_ingress is not None and self._current_ingress.stacks is not None:
                call.stack("ingress_queue", self._current_ingress.stacks)
            if tool == "wait" and isinstance(args, dict) and args.get("seconds", 25) != 0 and "notification_id" not in args:
                name = "wait"
            elif tool in MUTATING:
                name = "control"
            elif tool in ("result", "artifact"):
                name = "page"
            elif (tool == "info" and isinstance(args, dict) and args.get("section") == "quota"
                  and args.get("refresh") is not False):
                name = "quota"
            else:
                name = "query"
            audit_reserved = self.audit.reserve(call, name)
            if audit_reserved:
                self._progress_at(call, f"queue_{name}")
                if self._lanes[name].submit((call, raw_tool, args, submitted), len(frame)):
                    return
            elif not self.audit.reserve(call, "rejected"):
                # A client that keeps writing after both the ordinary and the
                # rejection reserves are full has exceeded the bounded pipeline.
                self._stop_ingress = True
                # Skip an unavailable stderr so the normal drain can proceed.
                with suppress(OSError, ValueError):
                    if sys.stderr is not None:
                        fd = sys.stderr.fileno()
                        poller = select.poll()
                        poller.register(fd, select.POLLOUT)
                        if dict(poller.poll(0)).get(fd, 0) & select.POLLOUT:
                            os.write(fd, b"MCP stopped reading because the call audit rejection reserve is exhausted.\n")
                return
            if audit_reserved:
                busy = ToolError("server_busy", "The request lane is at capacity. Retry when it has room.", lane=name)
            else:
                busy = ToolError("server_busy", "Call audit is at capacity. Retry when storage catches up.",
                                 lane=name, reason="audit_backpressure")
            body = decorate_reliability_error(busy.body())
            call.body(body, True)
            self._reply_from_dispatcher(_tool_body(request_id, body, True), call, lane="rejected")
            return
        self._reply_from_dispatcher(response)

    def _dispatch_error(self, call, args, body):
        code = body["code"]
        provider = args.get("provider") if isinstance(args, dict) else None
        if not isinstance(provider, str):
            provider = None
        if code == "same_provider_delegation":
            reason = "same_family"
        elif code in {"provider_unavailable", "permission_not_allowed", "delegation_denied",
                      "delegation_not_allowed", "delegation_unresolved", "model_combination_unavailable"}:
            reason = body.get("reason", code)
        elif code == "invalid_params" and body.get("field") == "provider" and body.get("reason") == "invalid_choice":
            reason = "caller_only" if provider == "claude" else "unknown_provider"
        else:
            return body
        body = {**body, "unavailable_reason": reason, "candidate_scope": "default_dispatch"}
        if reason == MODEL_CONFIGURATION_UNKNOWN:
            body = self._selection_error(body)
        try:
            selection = self._agent_selection(call.caller, scheduling_caller=lambda: scheduling_caller(call))
            if selection is None:
                return {**body, "candidate_lookup": "unavailable"}
            fact = selection["route_facts"].get(provider, {}) if provider is not None else {}
            alternatives = [item for item in selection["candidates"] if item["family"] != provider]
            checks = [row for row in selection["candidate_checks"] if row["provider"] != provider]
            decorated = {**body, "candidates": alternatives, "candidate_checks": checks,
                         "inventory_present": selection["inventory_present"], "candidate_lookup": "read",
                         **({"route_facts": fact} if fact else {})}
            if reason == MODEL_CONFIGURATION_UNKNOWN:
                decorated = self._selection_error(decorated, program_reason=fact.get("program_reason"))
                decorated["message"] += " 备选清单按省参派发计算。"
            return decorated
        except Exception as exc:
            call.record_error("candidate_read", "inventory_unavailable", type(exc).__name__)
            return {**body, "candidate_lookup": "unavailable"}

    @staticmethod
    def _selection_error(body, *, program_reason=None, followup=False):
        provider, missing = body["provider"], body["missing_fields"]
        message = model_configuration_hint(provider, missing, program_reason, followup=followup)
        if followup:
            message = "续轮未受理。按原任务核对。" + message
        repair = configuration_repair(provider, missing)
        if followup:
            ref = {key: body[key] for key in ("task_id", "operation_id", "turn_id") if key in body}
            repair["original"] = {"tool": "wait", "arguments": {"tasks": [ref], "seconds": 0}}
        return {**body, "message": message, "repair": repair,
                **({"program_reason": program_reason} if program_reason else {})}

    def _call(self, lane, call, tool, args, submitted):
        if self._stop.is_set():
            return
        self.audit.pace_full_read(call, lane)
        self._progress_at(call, "handler", get_ident())
        call.add_time("queue", time.monotonic_ns() - submitted)
        with call.measure("handler"):
            is_error = False
            read_args = None
            try:
                with call.measure("validation"):
                    validated = validate(tool, args, supports_nested=getattr(self.info, "supports_nested", None))
                    if tool in {"info", "tasks"}:
                        read_args = args
                    try:
                        call.digest(args)
                    except (ValueError, RecursionError, UnicodeEncodeError) as exc:
                        raise invalid("arguments", "expected_finite_utf8_json") from exc
                if tool in MUTATING:
                    call.caller.check_write(args)
                    grant = worker_grant(self.tasks, self._settings.get("delegation_context"))
                    if grant and (denial := authorize_mcp_tool(grant, tool)):
                        raise ToolError(message="This worker has read-only Chancery access.",
                                        delegation_depth=grant.depth, **denial)
                    if grant and "task_id" in args:
                        require_direct_child(self.tasks, grant, args["task_id"])
                if call.caller.initialized and tool != "report_issue":
                    self.hosts.begin(call, args)
                if tool == "info":
                    body = self.info.call(
                        args, caller=call.caller, on_catalog_probe=call.record_catalog_probe,
                        on_quota_probe=call.record_quota_probe, scheduling_caller=lambda: scheduling_caller(call),
                        before_probe=call.before_probe,
                    )
                elif tool == "list_delegates":
                    body = self.info.list_delegates(args, caller=call.caller, scheduling_caller=lambda: scheduling_caller(call))
                elif tool == "report_issue":
                    with self.audit.state.write(notify=False) as tx:
                        call.ensure_durable(tx)
                    body = report_issue(validated)
                elif tool == "wait" and "notification_id" in args:
                    call.add_time("poll", 0)
                    body = self.hosts.read(call, args["notification_id"], offset=args.get("notification_offset", 0))
                else:
                    if tool in ("dispatch", "followup") and "caller_model" in args:
                        # This turn's recipient model must not affect delegate selection or replay identity.
                        args = {key: value for key, value in args.items() if key != "caller_model"}
                    body = self._task_call(tool, args, call)
                if not isinstance(body, dict):
                    raise TypeError("tool result must be an object")
                call.bind(**{key: body[key] for key in IDENTITY if key in body})
                if call.caller.initialized and tool != "report_issue":
                    body = self.hosts.decorate(call, body)
            except (ToolError, ModeBError) as exc:
                body = exc.body() if isinstance(exc, ToolError) else self._store_error(exc)
                if isinstance(exc, ModeBError) or is_chancery_unreliable(body.get("code"), body.get("reason")):
                    body = decorate_reliability_error(body, state=self.audit.state)
                is_error = True
                if tool in MUTATING and (context := self._settings.get("delegation_context")) and context.grant:
                    body.setdefault("escalate_to", context.grant.escalate_to)
                complete = complete_modeb_refusal
                complete(self.audit.state, tool, args, body)
                if tool == "dispatch":
                    body = self._dispatch_error(call, args, body)
                elif tool == "followup" and body.get("reason") == MODEL_CONFIGURATION_UNKNOWN:
                    body = self._selection_error(body, followup=True)
            except Exception as exc:
                body, is_error = call.internal_error(exc), True
            if is_error and tool in ("dispatch", "followup"):
                try:
                    accepted = self.tasks.admitted_reply(call)
                except (OSError, RuntimeError, sqlite3.Error):
                    accepted = None
                    body = {**body, "stage": "admission_readback", "invocation_id": call.invocation_id}
                else:
                    if accepted is not None:
                        body, is_error = self.hosts.decorate(call, accepted), False
                    else:
                        code = body.get("code")
                        body = {**body, "accepted": False, "prompt_write": "not_started",
                                "this_call_may_have_sent": False, "invocation_id": call.invocation_id,
                                "stage": "validation" if code == "invalid_params" else "admission",
                                "reason": body.get("reason") or code,
                                "readback": {"tool": "info", "section": "calls"}}
            capacity = self._output_capacity[lane]
            try:
                if not is_error:
                    body = self.receipts.apply(self.audit.state, call, body, max_frame_bytes=capacity.limit_bytes)
                else:
                    body = _version_error(body, self.audit.state.root)
                if is_error and body.get("code") == "capacity_reached":
                    body, payload = _capacity_reply(call.rpc_id, body)
                else:
                    payload = _tool_body(call.rpc_id, body, is_error)
            except (ValueError, TypeError, RecursionError) as exc:
                body, is_error = call.internal_error(exc), True
                payload = _tool_body(call.rpc_id, body, True)
            if len(payload) > capacity.limit_bytes:
                capacity.oversized()
                facts, may_have_sent = call.response_evidence(body, is_error)
                body = ToolError("response_too_large", "The reply exceeds the stdout frame budget.",
                                 may_have_sent=may_have_sent, limit_bytes=capacity.limit_bytes, **facts).body()
                is_error = True
                payload = _tool_body(call.rpc_id, body, True)
            call.body(body, is_error, read_args=read_args)
            if not is_error and call.caller.initialized:
                self.hosts.record_reply(call, body)
            needs_persistence(call)
        self._enqueue(payload, call, lane=lane)

    def _task_call(self, tool, args, call):
        body = self.tasks.call(tool, args, call)
        if tool in ("status", "wait"):
            from chancery.tasks.reads import limit_details

            for task in body.get("completed", ()):
                limit_details(task)
            return limit_details(body)
        return body

    @staticmethod
    def _store_error(exc):
        details = {"current_sha256": exc.current_sha256} if exc.current_sha256 is not None else {}
        return ToolError(exc.code, str(exc), **details).body()

    def _write(self, wake):
        poller = select.poll()
        poller.register(self._stdout, select.POLLOUT)
        poller.register(wake, select.POLLIN)
        while (item := self._output_queue.get()) is not STOP:
            payload, call, enqueued, capacity = item
            if call:
                self._progress_at(call, "stdout", get_ident())
                call.add_time("stdout_queue", time.monotonic_ns() - enqueued)
            started = time.monotonic_ns()
            status = "interrupted"
            error = None
            sent = 0
            view = memoryview(payload)
            try:
                while sent < len(payload) and not self._abort_writes.is_set():
                    ready = dict(poller.poll())
                    if wake in ready:
                        break
                    if self._stdout in ready:
                        try:
                            sent += os.write(self._stdout, view[sent:])
                        except BlockingIOError:
                            continue
                if sent == len(payload):
                    # os.write bypasses Python buffering. The final byte is
                    # accepted by the stdout fd before the flush fact is set.
                    status = "flushed"
                else:
                    error = "Server stopped before stdout could finish."
            except OSError as exc:
                status, error = "failed", str(exc)
                self._abort_writes.set()
                self._signal()
            if call:
                call.add_time("stdout", time.monotonic_ns() - started)
                self._finish_reply(call, "stdout", status, len(payload), sent, error, payload=payload)
            size = len(payload)
            del item, payload, view, call
            capacity.release(size)

    def _sample(self):
        sample_native = getattr(self.tasks, "sample_native", None)
        while not self._stop.is_set():
            self._sample_wake.clear()
            with self._progress_lock:
                pending = self._progress.copy()
            frames = None
            now = time.monotonic_ns()
            due = sample_native(now) if sample_native is not None else None
            for call, (stage, worker) in pending.items():
                if call.sampled(stage):
                    continue
                if (deadline := call.started + SLOW_CALL_NS) > now:
                    due = deadline if due is None else min(due, deadline)
                    continue
                if frames is None:
                    frames = sys._current_frames()
                self._capture_stack(call, stage, worker, frames)
            if not self._stop.is_set():
                delay = None if due is None else max(0, (due - time.monotonic_ns()) / 1e9)
                self._sample_wake.wait(delay)

    def _sample_if_slow(self, call, stage, worker):
        if time.monotonic_ns() - call.started >= SLOW_CALL_NS and not call.sampled(stage):
            self._capture_stack(call, stage, worker, sys._current_frames())

    def _capture_stack(self, call, stage, worker, frames):
        if worker is not None:
            workers = [worker]
        elif stage in ("stdout_queue", "stdout_backpressure"):
            workers = [self._writer.ident]
        else:
            lane = self._lanes[stage.removeprefix("queue_")]
            workers = [thread.ident for thread in lane.threads[:4]]
        active = [thread_id for thread_id in workers if thread_id in frames] or [get_ident()]
        call.stack(stage, [
            [{"file": os.path.basename(entry.filename), "line": entry.lineno, "function": entry.name}
             for entry in extract_stack(frames[thread_id], limit=12)]
            for thread_id in active if thread_id in frames
        ])
