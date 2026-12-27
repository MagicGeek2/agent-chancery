"""Pipe ownership and byte-preserving JSON-RPC framing for native ACP."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import select
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar

from chancery.permissions.review import has_split_bash_preview
from chancery.wakeup import WakePipe


_transport_started = ContextVar("native_transport_started", default=None)
_CODEX_OBSERVATION_METHODS = {
    "initialize", "initialized", "config/read", "thread/read", "thread/turns/list", "thread/items/list", "thread/items/read",
}


@contextmanager
def observe_transport_start(callback):
    """Observe the real transport opened on this executor without wrapping the driver."""
    token = _transport_started.set(callback)
    try:
        yield
    finally:
        _transport_started.reset(token)


class NativeError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        origin: str = "native_transport",
        raw_error=None,
        native_record_ref=None,
        write_status: str = "unknown",
    ):
        super().__init__(message)
        self.origin = origin
        self.raw_error = raw_error
        self.native_record_ref = native_record_ref
        self.write_status = write_status


def encode(message: dict) -> bytes:
    return (json.dumps(message, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")


def _invalid_constant(value: str):
    raise ValueError(f"Invalid JSON constant {value}")


def _finite_float(value: str):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Non-finite native JSON number")
    return number


_SURROGATE_ESCAPE = re.compile(rb"\\u[dD][89a-fA-F][0-9a-fA-F]{2}")


def _decode(raw: bytes) -> dict | None:
    if not raw.endswith(b"\n"):
        return None
    try:
        message = json.loads(raw.decode("utf-8"), parse_constant=_invalid_constant, parse_float=_finite_float)
        if _SURROGATE_ESCAPE.search(raw):
            try:
                json.dumps(message, ensure_ascii=False).encode("utf-8")
            except UnicodeError:
                if not isinstance(message, dict) or not has_split_bash_preview(message):
                    return None
    except (ValueError, RecursionError):
        return None
    return message if isinstance(message, dict) else None


class Transport:
    """Own one child process. Callbacks receive each raw line before the next."""

    FRAME_LIMIT = 8 * 1024 * 1024  # Includes the LF.
    _READER_JOIN_RESERVE = 0.05
    _PREFIX_BYTES = 64
    _STDERR_BYTES = 65_536

    def __init__(
        self,
        argv: Sequence[str],
        cwd: str,
        env: Mapping[str, str],
        on_frame: Callable[..., None],
        *,
        write_timeout: float = 10.0,
        on_overflow: Callable[..., None] | None = None,
        read_stdout: Callable[[int, int], tuple[bytes, tuple]] | None = None,
        include_first_context: bool = False,
        retain_stderr: bool = True,
        receive_frame_limit: int | None = None,
    ):
        self.argv = list(argv)
        self.cwd = cwd
        self.env = dict(env)
        self.on_frame = on_frame
        self.on_overflow = on_overflow
        self._read_stdout_chunk = read_stdout
        self._include_first_context = include_first_context
        self._retain_stderr = retain_stderr
        self.receive_frame_limit = self.FRAME_LIMIT if receive_frame_limit is None else receive_frame_limit
        self.write_timeout = write_timeout
        self._process: subprocess.Popen | None = None
        self._verify_writer_group = False
        self._writer_group = None
        self.process_tracker = None
        self._may_have_native_writer = False
        self._stopping_observation = False
        self._start_stop_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._poll_lock = threading.Lock()
        self._closing = threading.Event()
        self._stop_reading = threading.Event()
        self._wake_lock = threading.Lock()
        self._reader_wake = self._writer_wake = None
        self._partial_write = False
        self._stdout_reader: threading.Thread | None = None
        self._stderr_reader: threading.Thread | None = None
        self._stdout_eof = False
        self._stdout_error: str | None = None
        self._frame_lock = threading.Lock()
        self._stdout_bytes = 0
        self._stdout_peak_bytes = 0
        self._stdout_overflowed = 0
        self._stdout_discarding = False
        self._stdin_overflowed = 0
        self._stderr_lock = threading.Lock()
        self._stderr_tail = b""
        self._stderr_size = 0
        self._stderr_chunks = 0
        self._stderr_eof = False
        self._stderr_error: str | None = None
        self._controller_terminated = False

    @property
    def pid(self) -> int | None:
        return self._process.pid if self._process is not None else None

    def track_observation_processes(self):
        from .process import StdioProcessTracker

        # The launch observer runs before the readers can close either pipe.
        self.process_tracker = StdioProcessTracker.start(self.pid, self._stdio_descriptors())

    def owned_writer_identity(self):
        from .process import writer_launch_identity

        return writer_launch_identity(self.pid, self._stdio_descriptors())

    def witness_writer_group(self):
        """Capture the live group before this transport is allowed to send a prompt."""
        from .process import local_child_group_identity

        with self._poll_lock:
            if not self._verify_writer_group:
                self._verify_writer_group = True
                process = self._process
                if process is not None and process.returncode is None:
                    self._writer_group = local_child_group_identity(process.pid)

    def signal_original_writer(self) -> bool:
        """Stop the verified group in one signal, before its leader can be reaped."""
        with self._start_stop_lock:
            return self._writer_group is not None and self._signal_process(self._process, signal.SIGKILL)

    def original_writer_exited(self) -> bool:
        from .process import process_group_absent

        with self._poll_lock:
            # A wrapper may exit while its children still hold the original
            # stdio endpoints. A local reader shutdown never sets EOF.
            return (self._writer_group is not None and self._stdout_eof and self._stderr_eof
                    and self._process.poll() is not None and process_group_absent(self._writer_group["pgid"]))

    def _stdio_descriptors(self):
        process = self._process
        return {peer_fd: stream.fileno()
                for peer_fd, stream in enumerate((process.stdin, process.stdout, process.stderr))}

    def observation_exit(self, rescan):
        from .process import ProcessExit

        if self._process is None:
            return ProcessExit.EXITED, []
        tracker = self.process_tracker
        state, processes = tracker.observation_exit(rescan=rescan) if tracker is not None else (ProcessExit.UNKNOWN, [])
        resources = self.resource_snapshot()
        if not resources["process_exited"]:
            # The unreaped direct child also occupies the slot.
            if not any(member["pid"] == self.pid for member in processes):
                processes.append({"pid": self.pid, "birth": None, "exit_state": "alive"})
            return ProcessExit.ALIVE, processes
        if state is ProcessExit.EXITED and not resources["resources_released"]:
            return ProcessExit.UNKNOWN, []
        return state, processes

    def deferred_observation_exit(self):
        """Hand an uninspected retirement to the slot worker during explicit recovery."""
        from .process import ProcessExit

        scheduled = False

        def inspect(rescan):
            nonlocal scheduled
            if not scheduled:
                scheduled = True
                return ProcessExit.UNKNOWN, []
            return self.observation_exit(rescan)

        return inspect

    launch_guard = staticmethod(nullcontext)

    def start(self) -> None:
        # Publish policy revisions on either side of the actual spawn,
        # without holding the policy lease during native initialization.
        with self.launch_guard():
            self._launch()

    def _launch(self):
        with self._start_stop_lock:
            if self._closing.is_set() or self._process is not None:
                raise NativeError("Native transport cannot be started", write_status="not_written")
            observer = _transport_started.get()
            spawn = subprocess.Popen
            if observer is not None and sys.platform == "darwin":
                from .process import DarwinStdioProcess

                spawn = DarwinStdioProcess
            try:
                process = spawn(
                    self.argv, cwd=self.cwd, env=self.env, start_new_session=True,
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0,
                )
            except (OSError, ValueError) as exc:
                origin = "local_executable_lookup" if isinstance(exc, FileNotFoundError) else "local_process_start"
                raise NativeError(str(exc), origin=origin, write_status="not_written") from exc
            self._process = process
            try:
                if observer is not None:
                    observer(self)
                os.set_blocking(process.stdin.fileno(), False)
                with self._wake_lock:
                    self._reader_wake = WakePipe()
                    self._writer_wake = WakePipe()
                self._stdout_reader = self._start_reader(self._read_stdout, process.stdout, "acp-stdout")
                self._stderr_reader = self._start_reader(self._read_stderr, process.stderr, "acp-stderr")
            except BaseException as exc:
                self._stop_reading.set()
                with self._wake_lock:
                    if self._reader_wake is not None:
                        self._reader_wake.wake()
                        self._reader_wake.close()
                        self._reader_wake = None
                    if self._writer_wake is not None:
                        self._writer_wake.wake()
                        self._writer_wake.close()
                        self._writer_wake = None
                if self._stdout_reader is None:
                    process.stdout.close()
                if self._stderr_reader is None:
                    process.stderr.close()
                if isinstance(exc, (OSError, RuntimeError)):
                    raise NativeError(str(exc), origin="local_process_start", write_status="not_written") from exc
                raise

    def _start_reader(self, target, stream, name: str) -> threading.Thread:
        wake = self._reader_wake.dup_reader()

        def run():
            try:
                target(stream, wake)
            finally:
                os.close(wake)

        try:
            reader = threading.Thread(target=run, name=name, daemon=True)
            reader.start()
        except BaseException:
            os.close(wake)
            raise
        return reader

    def send(self, raw: bytes, *, first_write_guard=None, write_gate=None, on_written=None) -> None:
        if len(raw) > self.FRAME_LIMIT:
            with self._frame_lock:
                self._stdin_overflowed += 1
            raise NativeError(
                "Native frame exceeds the send limit",
                raw_error=self._overflow_evidence(len(raw), hashlib.sha256(raw), raw[:self._PREFIX_BYTES],
                                                  complete=raw.endswith(b"\n")),
                write_status="not_written",
            )
        if not self._write_lock.acquire(timeout=self.write_timeout):
            raise NativeError("Native write lock timed out", write_status="not_written")
        written = 0
        deadline = None
        wake = None
        try:
            process = self._process
            if self._closing.is_set() or self._partial_write or process is None:
                raise OSError("Native transport is not writable")
            may_acquire_writer = False
            if self.process_tracker is not None and not self._may_have_native_writer:
                method = (_decode(raw) or {}).get("method")
                may_acquire_writer = not isinstance(method, str) or method not in _CODEX_OBSERVATION_METHODS
            fd = process.stdin.fileno()
            poll = select.poll()
            poll.register(fd, select.POLLOUT)
            with self._wake_lock:
                if self._closing.is_set() or self._writer_wake is None:
                    raise OSError("Native transport is not writable")
                wake = self._writer_wake.dup_reader()
            poll.register(wake, select.POLLIN)
            remaining = memoryview(raw)
            write_gate = write_gate if write_gate is not None else nullcontext()
            while remaining:
                budget = self.write_timeout if deadline is None else deadline - time.monotonic()
                if budget <= 0 or self._closing.is_set():
                    raise OSError("Native pipe closed or write timed out")
                try:
                    guard = first_write_guard() if not written and first_write_guard else write_gate
                    with guard:
                        if not written:
                            # Qualification can wait for the task's SQLite writer.
                            # Charge pipe backpressure, including before the first
                            # byte, but preserve that budget across qualification.
                            deadline = time.monotonic() + budget
                        if self._closing.is_set():
                            raise OSError("Native transport is not writable")
                        # The first write attempt can acquire native rights even
                        # if the reply or the local writer projection is lost.
                        if may_acquire_writer:
                            self._may_have_native_writer = True
                        count = process.stdin.write(remaining)
                        if count == len(remaining) and on_written is not None:
                            on_written()
                except BlockingIOError:
                    remaining_time = budget if deadline is None else deadline - time.monotonic()
                    poll.poll(max(0, math.ceil(remaining_time * 1000)))
                    continue
                if count is None:
                    poll.poll(max(0, math.ceil((deadline - time.monotonic()) * 1000)))
                    continue
                if count <= 0:
                    raise OSError("Native pipe made no write progress")
                written += count
                remaining = remaining[count:]
        except (OSError, ValueError) as exc:
            # A truncated frame can consume the start of the next command on this pipe.
            if written:
                self._partial_write = True
            raise NativeError(str(exc), write_status="unknown" if written else "not_written") from exc
        finally:
            if wake is not None:
                os.close(wake)
            self._write_lock.release()

    def stop_writes(self, *, observation: bool = False) -> None:
        if observation:
            self._stopping_observation = True
        self._closing.set()
        with self._wake_lock:
            if self._writer_wake is not None:
                self._writer_wake.wake()

    def _chunks(self, stream, read=None, *, wake=None):
        fd = stream.fileno()
        os.set_blocking(fd, False)
        poll = select.poll()
        poll.register(fd, select.POLLIN)
        if wake is not None:
            poll.register(wake, select.POLLIN)
        while not self._stop_reading.is_set():
            ready = poll.poll()
            if any(ready_fd == wake for ready_fd, _ in ready) or self._stop_reading.is_set():
                return
            try:
                block, context = (read(fd, 65_536) if read is not None else (os.read(fd, 65_536), None))
            except BlockingIOError:
                continue
            if not block:
                yield None, None
                return
            yield block, context

    def _read_stdout(self, stream, wake=None) -> None:
        pending = bytearray()
        digest = None
        size = 0
        prefix = b""
        prefix_limit = min(self._PREFIX_BYTES, self.receive_frame_limit)
        last_context = None
        first_context = None
        try:
            with stream:
                options = {} if wake is None else {"wake": wake}
                for block, context in self._chunks(stream, self._read_stdout_chunk, **options):
                    if block is None:
                        self._stdout_eof = True
                        break
                    last_context = context
                    start = 0
                    while start < len(block):
                        newline = block.find(b"\n", start)
                        complete = newline != -1
                        end = newline + 1 if complete else len(block)
                        part = memoryview(block)[start:end]
                        if not size:
                            first_context = context
                        size += len(part)
                        if digest is None and size > self.receive_frame_limit:
                            prefix = (bytes(pending[:prefix_limit]) + bytes(part[:prefix_limit]))[:prefix_limit]
                            digest = hashlib.sha256(pending)
                            pending.clear()
                            self._stdout_watermark(len(prefix), overflow=True)
                        if digest is None:
                            pending.extend(part)
                            self._stdout_watermark(len(pending))
                        else:
                            digest.update(part)
                        if complete:
                            if digest is None:
                                raw = bytes(pending)
                                pending.clear()
                                receive = (first_context, context) if self._include_first_context else context
                                self._report_frame(raw, _decode(raw), receive)
                                del raw
                            else:
                                receive = (first_context, context) if self._include_first_context else context
                                self._report_overflow(size, digest, prefix, complete=True, context=receive)
                            digest, size, prefix = None, 0, b""
                            self._stdout_watermark(0)
                        start = end
                if digest is not None:
                    receive = (first_context, last_context) if self._include_first_context else last_context
                    self._report_overflow(size, digest, prefix, complete=False, context=receive)
                elif pending:
                    receive = (first_context, last_context) if self._include_first_context else last_context
                    self._report_frame(bytes(pending), None, receive)
        except Exception as exc:
            self._stdout_error = str(exc)
        finally:
            self._stdout_watermark(0)
            try:
                self.on_frame(None, None)
            except Exception as exc:
                self._stdout_error = self._stdout_error or str(exc)

    def _stdout_watermark(self, size, *, overflow=False):
        with self._frame_lock:
            self._stdout_bytes = size
            self._stdout_peak_bytes = max(self._stdout_peak_bytes, size)
            if overflow:
                self._stdout_overflowed += 1
                self._stdout_discarding = True
            elif not size:
                self._stdout_discarding = False

    def _overflow_evidence(self, size, digest, prefix, *, complete):
        return {"bytes_received": size, "limit_bytes": self.receive_frame_limit, "sha256": digest.hexdigest(),
                "complete": complete, "prefix_hex": prefix.hex()}

    def _report_frame(self, raw, message, context):
        if context is None:
            self.on_frame(raw, message)
        else:
            self.on_frame(raw, message, context)

    def _report_overflow(self, size, digest, prefix, *, complete, context):
        if self.on_overflow is not None:
            # For an unterminated line the hash covers only the bytes received.
            evidence = self._overflow_evidence(size, digest, prefix, complete=complete)
            if context is None:
                self.on_overflow(evidence)
            else:
                self.on_overflow(evidence, context)

    def stdout_snapshot(self) -> dict:
        with self._frame_lock:
            return {"bytes": self._stdout_bytes, "peak_bytes": self._stdout_peak_bytes,
                    "limit_bytes": self.receive_frame_limit, "overflowed": self._stdout_overflowed,
                    "discarding": self._stdout_discarding}

    def _read_stderr(self, stream, wake) -> None:
        try:
            with stream:
                for block, _ in self._chunks(stream, wake=wake):
                    with self._stderr_lock:
                        if block is None:
                            self._stderr_eof = True
                            break
                        self._stderr_size += len(block)
                        self._stderr_chunks += 1
                        if self._retain_stderr:
                            self._stderr_tail = (self._stderr_tail + block)[-self._STDERR_BYTES:]
        except (OSError, ValueError) as exc:
            with self._stderr_lock:
                self._stderr_error = type(exc).__name__

    def stderr_snapshot(self, *, include_tail=True) -> dict:
        with self._stderr_lock:
            retained = len(self._stderr_tail)
            dropped = self._stderr_size - retained
            return {
                "tail": self._stderr_tail.decode("utf-8", errors="replace") if include_tail else "",
                "max_bytes": self._STDERR_BYTES,
                "bytes_received": self._stderr_size,
                "bytes_retained": retained,
                "bytes_dropped": dropped,
                "tail_start_byte": dropped,
                "chunks_received": self._stderr_chunks,
                "eof": self._stderr_eof,
                "capture_error": self._stderr_error,
            }

    def _wait_process(self, process: subprocess.Popen, deadline: float) -> bool:
        try:
            process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            return False
        return True

    def _signal_process(self, process: subprocess.Popen, sig: int) -> bool:
        from .process import local_child_group_identity

        if not self._write_lock.acquire(blocking=False):
            return False
        try:
            if self._stopping_observation and self._may_have_native_writer:
                return False
            # Keep resource polling from reaping the direct child while it
            # witnesses the original session and group during shutdown.
            with self._poll_lock:
                pid = process.pid
                if self._verify_writer_group:
                    # Do not poll/reap between checking birth and sending.
                    verified = (process.returncode is None and self._writer_group is not None
                                and local_child_group_identity(pid) == self._writer_group)
                else:
                    verified = process.poll() is None and os.getsid(pid) == pid and os.getpgid(pid) == pid
                if verified:
                    os.killpg(pid, sig)
                    self._controller_terminated = True
                    return True
        except OSError:
            pass
        finally:
            self._write_lock.release()
        return False

    def resource_snapshot(self) -> dict:
        process = self._process
        with self._poll_lock:
            exit_code = None if process is None else process.returncode
            # The leader witnesses the group even after all its pipes close.
            if process is not None and not self._verify_writer_group:
                exit_code = process.poll()
        exited = exit_code is not None
        return {
            "pid": self.pid, "process_started": process is not None,
            "process_exited": exited, "process_exit_code": exit_code,
            "transport_open": process is not None and not process.stdin.closed and not exited,
            "resources_released": (process is None or exited and process.stdin.closed
                                   and process.stdout.closed and process.stderr.closed
                                   and all(reader is None or not reader.is_alive()
                                           for reader in (self._stdout_reader, self._stderr_reader))),
            "stdout_eof": self._stdout_eof,
        }

    def shutdown(self, timeout: float = 3.0, *, disposable_probe: bool = False) -> dict:
        """Close the local pipes and reap the child without a native session RPC."""
        self.stop_writes()
        probe_group_ok = True
        with self._start_stop_lock:
            start = time.monotonic()
            deadline = start + timeout
            process = self._process
            if process is not None:
                if self._write_lock.acquire(timeout=max(0, deadline - time.monotonic())):
                    try:
                        process.stdin.close()
                    finally:
                        self._write_lock.release()
                if disposable_probe:
                    from .process import process_group_absent, stop_probe_group

                    # A short probe never sends a business prompt. Its group
                    # can still have pipe holders after the leader has exited.
                    signal_denied = False
                    try:
                        stop_probe_group(process)
                    except PermissionError:
                        # Darwin can report EPERM for a group whose leader just exited.
                        signal_denied = True
                    self._wait_process(process, deadline)
                    if signal_denied:
                        if process.returncode is None:
                            self._signal_process(process, signal.SIGKILL)
                            self._wait_process(process, deadline)
                        if not process_group_absent(process.pid):
                            probe_group_ok = False
                elif not self._wait_process(process, start + timeout / 3):
                    self._signal_process(process, signal.SIGTERM)
                    if not self._wait_process(process, start + 2 * timeout / 3):
                        self._signal_process(process, signal.SIGKILL)
                        self._wait_process(process, deadline)

            readers = (self._stdout_reader, self._stderr_reader)
            for reader in readers:
                if reader is not None and reader is not threading.current_thread():
                    reader.join(timeout=max(0, deadline - time.monotonic() - self._READER_JOIN_RESERVE))
            self._stop_reading.set()
            with self._wake_lock:
                if self._reader_wake is not None:
                    self._reader_wake.wake()
                    self._reader_wake.close()
                    self._reader_wake = None
                if self._writer_wake is not None:
                    self._writer_wake.close()
                    self._writer_wake = None
            for reader in readers:
                if reader is not None and reader is not threading.current_thread():
                    reader.join(timeout=max(0, deadline - time.monotonic()))
            stdout_alive, stderr_alive = (reader is not None and reader.is_alive() for reader in readers)
            snapshot = self.resource_snapshot()
            return {
                **snapshot,
                "resources_released": bool(snapshot["resources_released"] and probe_group_ok),
                "transport_cleanup_performed": process is not None,
                "controller_terminated": self._controller_terminated,
                "stdout_capture_error": self._stdout_error,
                "stdout_reader_alive": stdout_alive,
                "stdout_frames": self.stdout_snapshot(),
                "stdin_frames": {"limit_bytes": self.FRAME_LIMIT, "overflowed": self._stdin_overflowed},
                "stderr_reader_alive": stderr_alive,
                "stderr": self.stderr_snapshot(),
            }
