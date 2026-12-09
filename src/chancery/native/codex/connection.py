"""A private stdio app-server process, using the shared native pipe transport."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import threading
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, replace
import select
import stat
import sys
from time import monotonic, sleep
import tomllib
from weakref import WeakValueDictionary

from chancery.agents.routes import resolve_program
from chancery.native.env import CALLEE_SUBPROCESS, callee_temp_directory, clean_child_env
from chancery.native.transport import NativeError, Transport, encode


class CodexError(NativeError):
    def __init__(self, code: str, message: str, *, origin: str | None = None, raw_error=None,
                 native_record_ref=None, write_status: str = "not_written"):
        super().__init__(message, origin=origin or code, raw_error=raw_error,
                         native_record_ref=native_record_ref, write_status=write_status)
        self.code = code


class ReceivePrefixPending(Exception):
    """A write must wait for bytes already read from this connection."""


_DIAGNOSTICS = {}
_DIAGNOSTIC_LOCK = threading.Lock()
_DIAGNOSTIC_FD_LOCKS = WeakValueDictionary()
_DIAGNOSTIC_SINKS = 8
_DIAGNOSTIC_QUEUE = 32
DIAGNOSTIC_LINE_BYTES = 512  # POSIX minimum PIPE_BUF, including the newline.
DIAGNOSTIC_TIMEOUT = 0.35


class ReceiveDiagnostic:
    def __init__(self, line):
        self.line = line
        self.sink = sys.stderr
        self.deadline = monotonic() + DIAGNOSTIC_TIMEOUT
        self.done = threading.Event()
        self.written = False

    def write(self):
        if monotonic() >= self.deadline:
            return False
        try:
            fd = os.dup(self.sink.fileno())
        except (AttributeError, OSError, ValueError):
            length = self.sink.write(self.line)
            if length != len(self.line) or monotonic() >= self.deadline:
                return False
            self.sink.flush()
            return True
        try:
            return self._write_fd(fd, self.line.encode())
        finally:
            os.close(fd)

    def _write_fd(self, fd, raw):
        # Write directly from the worker. A blocked pipe must not hold the
        # Python stderr buffer lock during service shutdown.
        info = os.fstat(fd)
        if stat.S_ISREG(info.st_mode):
            return monotonic() < self.deadline and os.write(fd, raw) == len(raw)
        identity = info.st_dev, info.st_ino, info.st_rdev
        with _DIAGNOSTIC_LOCK:
            fd_lock = _DIAGNOSTIC_FD_LOCKS.get(identity)
            if fd_lock is None:
                _DIAGNOSTIC_FD_LOCKS[identity] = fd_lock = threading.Lock()
        poll = select.poll()
        poll.register(fd, select.POLLOUT)
        while True:
            remaining = self.deadline - monotonic()
            if remaining <= 0:
                return False
            events = poll.poll(max(1, int(remaining * 1000)))
            if not events:
                continue
            if events[0][1] & (select.POLLERR | select.POLLHUP | select.POLLNVAL):
                return False
            remaining = self.deadline - monotonic()
            if remaining <= 0 or not fd_lock.acquire(timeout=remaining):
                return False
            try:
                if monotonic() >= self.deadline:
                    return False
                # poll can race another writer. Enable nonblocking I/O for the
                # single syscall, serializing flag changes across fd aliases.
                blocking = os.get_blocking(fd)
                if blocking:
                    os.set_blocking(fd, False)
                try:
                    return os.write(fd, raw) == len(raw)
                finally:
                    if blocking:
                        os.set_blocking(fd, True)
            except BlockingIOError:
                pass  # No bytes from this record were written to a full pipe.
            finally:
                fd_lock.release()
            sleep(max(0, min(0.02, self.deadline - monotonic())))


def _write_receive_diagnostics(sink_key):
    while True:
        with _DIAGNOSTIC_LOCK:
            pending = _DIAGNOSTICS[sink_key]
            if not pending:
                del _DIAGNOSTICS[sink_key]
                return
            report = pending.popleft()
        try:
            report.written = report.write() and monotonic() < report.deadline
        except Exception:
            report.written = False
        finally:
            report.done.set()


def queue_receive_diagnostic(line):
    """Send a bounded diagnostic without waiting on the sink or the spool."""
    if len(line.encode()) > DIAGNOSTIC_LINE_BYTES:
        return None
    report = ReceiveDiagnostic(line)
    sink_key = id(report.sink)
    with _DIAGNOSTIC_LOCK:
        if (pending := _DIAGNOSTICS.get(sink_key)) is not None:
            while pending and pending[0].deadline <= monotonic():
                pending.popleft().done.set()
            if len(pending) >= _DIAGNOSTIC_QUEUE:
                return None
            pending.append(report)
        else:
            # A stream without fileno() can block in its own write or flush.
            # Keep one worker per active sink, including any blocked workers.
            if len(_DIAGNOSTICS) >= _DIAGNOSTIC_SINKS:
                return None
            _DIAGNOSTICS[sink_key] = deque([report])
            worker = threading.Thread(target=_write_receive_diagnostics, args=(sink_key,),
                                      name="codex-receive-log", daemon=True)
            try:
                worker.start()
            except RuntimeError:
                del _DIAGNOSTICS[sink_key]
                return None
    return report


def executable(binary: str) -> tuple[str, str | None]:
    configured = os.path.expanduser(binary)
    resolved = shutil.which(configured)
    if resolved is not None:
        return configured, os.path.abspath(resolved)
    return os.path.abspath(configured) if os.sep in configured else configured, None


def child_environment(home: str | None, *, env=None) -> dict[str, str]:
    env = clean_child_env(env)
    if home is not None:
        env["CODEX_HOME"] = os.path.abspath(os.path.expanduser(home))
    return env


def is_chancery_mcp(name, server):
    if name == "agent_chancery":
        return True
    if not isinstance(server, dict):
        return False
    command, args = server.get("command"), server.get("args", [])
    if not isinstance(command, str) or not isinstance(args, list) or not all(isinstance(arg, str) for arg in args):
        return False
    argv = [command, *args]
    return (any(Path(executable).name == "chancery" and arg == "serve" for executable, arg in zip(argv, args))
            or any(args[index:index + 3] == ["-m", "chancery.cli", "serve"] for index in range(len(args) - 2)))


def chancery_mcp_targets(env, cwd):
    env = os.environ if env is None else env
    home = Path(env.get("CODEX_HOME") or Path(env.get("HOME") or Path.home()) / ".codex")
    path = Path(cwd or ".") / home / "config.toml"
    try:
        with path.open("rb") as stream:
            servers = tomllib.load(stream).get("mcp_servers", {})
    except FileNotFoundError:
        return set()
    except (OSError, ValueError) as error:
        raise CodexError("nested_delegation_not_applied", "Could not read the callee Codex MCP configuration.") from error
    if not isinstance(servers, dict):
        raise CodexError("nested_delegation_not_applied", "The callee Codex MCP configuration must be a table.")
    return {name for name, server in servers.items() if isinstance(server, dict) and is_chancery_mcp(name, server)}


def app_server_argv(binary: str = "codex", *, env=None, cwd=None, nested_delegation="allow",
                    nested_mcp_targets=None) -> list[str]:
    configured = os.path.expanduser(binary)
    path = resolve_program(configured, env=env, cwd=cwd)
    argv = [path or configured, "app-server", "--listen", "stdio://"]
    if nested_delegation == "deny":
        targets = sorted(chancery_mcp_targets(env, cwd) if nested_mcp_targets is None else nested_mcp_targets)
        if all(re.fullmatch(r"[A-Za-z0-9_-]+", name) for name in targets):
            for name in targets:
                argv.extend(("-c", f"mcp_servers.{name}.enabled=false"))
        else:
            # Codex splits override keys on dots. Use a TOML table for quoted names.
            entries = ",".join(json.dumps(name, ensure_ascii=False).replace("\x7f", r"\u007f") + "={enabled=false}"
                               for name in targets)
            argv.extend(("-c", "mcp_servers={" + entries + "}"))
    return argv


def provider_status(binary: str = "codex", home: str | None = None, *, timeout: float = 2.0) -> dict:
    configured, resolved = executable(binary)
    version = None
    if resolved is not None:
        try:
            probe = subprocess.run(
                [resolved, "--version"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, env=child_environment(home), timeout=timeout,
            )
        except (OSError, subprocess.TimeoutExpired):
            pass
        else:
            lines = probe.stdout.decode("utf-8", "replace").strip().splitlines()
            if probe.returncode == 0 and lines:
                version = lines[0]
    return {
        "provider": "codex",
        "binary": resolved or configured,
        "binary_available": resolved is not None,
        "installed": resolved is not None,
        "available": resolved is not None,
        "availability": "not_live_verified" if resolved is not None else "unavailable",
        "transport": "app_server_stdio",
        "version": version,
        "version_probe_ok": version is not None,
        "evidence_scope": "installation_only",
    }


@dataclass(frozen=True)
class Packet:
    message: dict | None = None
    overflow: dict | None = None
    size: int = 0
    eof: bool = False
    received_at: float | None = None
    receive_seq: int = 0
    raw: bytes | None = None


class _CalleeTransport(Transport):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._start_stop_lock = threading.RLock()
        self._callee_temp = None

    def start(self):
        with self._start_stop_lock:
            if self._closing.is_set() or self._process is not None:
                return super().start()
            try:
                self._callee_temp = callee_temp_directory(self.env)
            except (OSError, ValueError) as exc:
                raise NativeError("Cannot publish Codex callee isolation in TMPDIR",
                                  origin="local_callee_isolation_unavailable", write_status="not_written") from exc
            original_env, self.env = self.env, {**self.env, "TMPDIR": self._callee_temp.name}
            try:
                super().start()
            finally:
                self.env = original_env
                if self._process is None:
                    self._clean_callee_temp()

    def shutdown(self, *args, **kwargs):
        try:
            return super().shutdown(*args, **kwargs)
        finally:
            with self._start_stop_lock:
                self._clean_callee_temp()

    def _clean_callee_temp(self):
        if (directory := self._callee_temp) is not None:
            self._callee_temp = None
            directory.cleanup()


class AppServer:
    # Match the existing native controller's buffering budget. The pipe reader
    # can block for space without blocking the task executor or the stderr reader.
    _QUEUE_FRAMES = 512
    _QUEUE_BYTES = 32 * 1024 * 1024

    def __init__(self, argv: list[str], workspace: str, env: dict[str, str], *, write_timeout: float,
                 retain_receives=None, retain_stderr=True, receive_limits=None, retain_callback_bytes=False):
        self._condition = threading.Condition()
        self._poll_interrupt = None
        self._queue: deque[Packet] = deque()
        self._unfinished_receives: dict[int, Packet] = {}
        self._bytes = 0
        self._unframed = 0
        self._complete_lines = 0
        self._last_read_at = 0.0
        self._receive_seq = 0
        self._closed = False
        self._stopping = False
        self._draining = False
        self._waiting_for_credit = False
        self._retain_receives = retain_receives
        self._receive_limits = receive_limits
        self._retain_callback_bytes = retain_callback_bytes
        self.receive_guard = None
        self.transport = _CalleeTransport(
            argv, workspace, {**clean_child_env(env), CALLEE_SUBPROCESS: "1"}, self._receive, write_timeout=write_timeout,
            on_overflow=self._overflow, read_stdout=self._read_stdout, retain_stderr=retain_stderr,
            receive_frame_limit=receive_limits[1] if receive_limits is not None else None,
        )

    def _read_stdout(self, fd: int, size: int) -> tuple[bytes, tuple[float]]:
        def read():
            block = os.read(fd, size)
            received_at = monotonic()
            # The reader finishes framing this block before it reads another.
            # Count completed lines even while decoding or queuing them.
            self._last_read_at = received_at
            self._complete_lines = block.count(b"\n")
            self._unframed += len(block)
            return block, (received_at,)
        if self.receive_guard is not None:
            return self.receive_guard(self._condition, read)
        with self._condition:
            return read()

    def _receive(self, raw: bytes | None, message: dict | None, context=None) -> None:
        # Transport forwards the read context of the bytes that end the line.
        received_at = context[0] if context is not None else None
        original = raw if (self._retain_callback_bytes and message and "id" in message and "method" in message) else None
        self._enqueue(Packet(message, size=len(raw or b""), eof=raw is None, received_at=received_at, raw=original),
                      complete=raw is not None and raw.endswith(b"\n"))

    def _overflow(self, evidence: dict, context=None) -> None:
        safe = {key: value for key, value in evidence.items() if key != "prefix_hex"}
        received_at = context[0] if context is not None else None
        self._enqueue(Packet(overflow=safe, size=evidence["bytes_received"], received_at=received_at),
                      complete=evidence["complete"])

    def _enqueue(self, packet: Packet, *, complete: bool) -> None:
        # An overflow packet contains metadata, not the discarded frame.
        size = 0 if packet.overflow else packet.size
        with self._condition:
            self._closed |= packet.eof
            frames, byte_limit = self._receive_limits or (self._QUEUE_FRAMES, self._QUEUE_BYTES)

            def over_budget():
                return len(self._unfinished_receives) >= frames or self._bytes + size > byte_limit

            while not self._stopping and over_budget():
                self._waiting_for_credit = True
                self._condition.wait()
            self._waiting_for_credit = False
            if not self._stopping:
                self._receive_seq += 1
                packet = replace(packet, receive_seq=self._receive_seq)
                self._unfinished_receives[packet.receive_seq] = packet
                self._queue.append(packet)
                self._bytes += size
                self._unframed -= packet.size
                if complete:
                    self._complete_lines -= 1
            self._condition.notify_all()

    def wake_receiver(self):
        with self._condition:
            self._condition.notify_all()

    @contextmanager
    def interruptible_receive(self, predicate):
        self._poll_interrupt = predicate
        try:
            yield
        finally:
            self._poll_interrupt = None

    def receive(self, timeout: float | None, *, received_by: float | None = None, drain=False) -> Packet | None:
        with self._condition:
            def ready():
                return (self._queue or self._stopping or (self._closed if drain else self._draining)
                        or self._poll_interrupt is not None and self._poll_interrupt()) or (
                    received_by is not None and monotonic() >= received_by
                    and (not self._complete_lines or self._last_read_at > received_by)
                )

            self._condition.wait_for(ready, timeout)
            if not self._queue:
                return None
            received_at = self._queue[0].received_at
            if received_by is not None and received_at is not None and received_at > received_by:
                return None
            return self._queue.popleft()

    def receive_prefix(self, accepts, *, frames, size, deadline, received_by=None):
        """Lease only the already-queued, matching prefix. Keep its credits."""
        with self._condition:
            batch = []
            while self._queue and not self._stopping and len(batch) < frames and monotonic() < deadline:
                packet = self._queue[0]
                if (packet.size > size or (received_by is not None and packet.received_at is not None
                                           and packet.received_at > received_by) or not accepts(packet)):
                    break
                batch.append(self._queue.popleft())
                size -= packet.size
            return batch

    def receive_credit_blocked(self):
        with self._condition:
            return self._waiting_for_credit and not self._queue

    def receive_pending(self) -> bool:
        with self._condition:
            return bool(self._queue or self._unframed)

    def completed_receive_pending(self, deadline: float) -> bool:
        with self._condition:
            return bool(
                (self._complete_lines and self._last_read_at <= deadline)
                or any(packet.received_at is not None and packet.received_at <= deadline for packet in self._queue)
            )

    @contextmanager
    def write_guard(self):
        with self._condition:
            if self._queue or self._unframed:
                raise ReceivePrefixPending
            if self._closed or self._stopping or self._draining:
                raise CodexError("native_connection_lost", "Codex stdio closed before the write")
            yield

    def write(self, frame: dict, *, first_write_guard=None) -> None:
        try:
            raw = encode(frame)
        except (TypeError, ValueError, RecursionError) as error:
            raise CodexError("invalid_params", "The Codex frame cannot be encoded as UTF-8 JSON") from error
        self.transport.send(raw, first_write_guard=first_write_guard)

    def stop_receiving(self) -> None:
        """Seal the numbered queue and leave its packets available to the consumer."""
        with self._condition:
            self._stopping = True
            self._condition.notify_all()

    def begin_receive_drain(self) -> None:
        """Wake the executor and stop writes while the stdout reader finishes its prefix."""
        with self._condition:
            self._draining = True
            self._condition.notify_all()

    def finish_receive(self, receive_seq: int) -> bool:
        """Remove a numbered packet after its commit or diagnostic succeeds."""
        with self._condition:
            packet = self._unfinished_receives.pop(receive_seq, None)
            if packet is not None:
                self._bytes -= 0 if packet.overflow else packet.size
                self._condition.notify_all()
            return packet is not None

    def unfinished_receive_sequences(self, receive_seq: int | None = None) -> list[int]:
        with self._condition:
            if receive_seq is None:
                return list(self._unfinished_receives)
            return [receive_seq] if receive_seq in self._unfinished_receives else []

    def shutdown(self, *, timeout=3.0, disposable_probe=False) -> dict:
        self.stop_receiving()
        try:
            if self._retain_receives is not None:
                self._retain_receives()
        finally:
            summary = self.transport.shutdown(timeout=timeout, disposable_probe=disposable_probe)
        summary["stderr"].pop("tail", None)
        summary.pop("stdout_capture_error", None)
        with self._condition:
            summary["unnumbered_receive_bytes"] = self._unframed
        return summary
