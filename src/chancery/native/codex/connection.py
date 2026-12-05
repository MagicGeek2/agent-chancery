"""A private stdio app-server process, using the shared native pipe transport."""

from __future__ import annotations

import os
import shutil
import subprocess
import threading
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, replace
from time import monotonic

from chancery.agents.routes import CODEX_APP_SERVER_SOURCE
from chancery.native.env import clean_child_env
from chancery.native.transport import NativeError, Transport, encode


class CodexError(NativeError):
    def __init__(self, code: str, message: str, *, origin: str | None = None, raw_error=None,
                 native_record_ref=None, write_status: str = "not_written"):
        super().__init__(message, origin=origin or code, raw_error=raw_error,
                         native_record_ref=native_record_ref, write_status=write_status)
        self.code = code


class ReceivePrefixPending(Exception):
    """A write must wait for bytes already read from this connection."""


def executable(binary: str) -> tuple[str, str | None]:
    configured = os.path.expanduser(binary)
    resolved = shutil.which(configured)
    if resolved is not None:
        return configured, os.path.abspath(resolved)
    return os.path.abspath(configured) if os.sep in configured else configured, None


def child_environment(home: str | None) -> dict[str, str]:
    env = clean_child_env()
    if home is not None:
        env["CODEX_HOME"] = os.path.abspath(os.path.expanduser(home))
    return env


def app_server_argv(binary: str, standalone: str | None) -> list[str]:
    if standalone is not None:
        return [standalone, "--listen", "stdio://", "--session-source", CODEX_APP_SERVER_SOURCE]
    configured, resolved = executable(binary)
    return [resolved or configured, "app-server", "--listen", "stdio://"]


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


class AppServer:
    # Match the existing native controller's buffering budget. The pipe reader
    # can block for space without blocking the task executor or the stderr reader.
    _QUEUE_FRAMES = 512
    _QUEUE_BYTES = 32 * 1024 * 1024

    def __init__(self, argv: list[str], workspace: str, env: dict[str, str], *, write_timeout: float,
                 retain_receives=None):
        self._condition = threading.Condition()
        self._queue: deque[Packet] = deque()
        self._unfinished_receives: dict[int, Packet] = {}
        self._bytes = 0
        self._unframed = 0
        self._complete_lines = 0
        self._last_read_at = 0.0
        self._receive_seq = 0
        self._closed = False
        self._stopping = False
        self._retain_receives = retain_receives
        self.transport = Transport(
            argv, workspace, clean_child_env(env), self._receive, write_timeout=write_timeout,
            on_overflow=self._overflow, read_stdout=self._read_stdout,
        )

    def _read_stdout(self, fd: int, size: int) -> tuple[bytes, tuple[float]]:
        with self._condition:
            block = os.read(fd, size)
            received_at = monotonic()
            # The reader finishes framing this block before it reads another.
            # Count completed lines even while decoding or queuing them.
            self._last_read_at = received_at
            self._complete_lines = block.count(b"\n")
            self._unframed += len(block)
            return block, (received_at,)

    def _receive(self, raw: bytes | None, message: dict | None, context=None) -> None:
        # Transport forwards the read context of the bytes that end the line.
        received_at = context[0] if context is not None else None
        self._enqueue(Packet(message, size=len(raw or b""), eof=raw is None, received_at=received_at),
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
            self._condition.wait_for(
                lambda: self._stopping or
                (len(self._queue) < self._QUEUE_FRAMES and self._bytes + size <= self._QUEUE_BYTES)
            )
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

    def receive(self, timeout: float, *, received_by: float | None = None) -> Packet | None:
        with self._condition:
            def ready():
                return self._queue or self._stopping or (
                    received_by is not None and monotonic() >= received_by
                    and (not self._complete_lines or self._last_read_at > received_by)
                )

            self._condition.wait_for(ready, timeout)
            if not self._queue:
                return None
            received_at = self._queue[0].received_at
            if received_by is not None and received_at is not None and received_at > received_by:
                return None
            packet = self._queue.popleft()
            self._bytes -= 0 if packet.overflow else packet.size
            self._condition.notify_all()
            return packet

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
            if self._closed or self._stopping:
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

    def finish_receive(self, receive_seq: int) -> bool:
        """Remove a numbered packet after its commit or diagnostic succeeds."""
        with self._condition:
            return self._unfinished_receives.pop(receive_seq, None) is not None

    def unfinished_receive_sequences(self, receive_seq: int | None = None) -> list[int]:
        with self._condition:
            if receive_seq is None:
                return list(self._unfinished_receives)
            return [receive_seq] if receive_seq in self._unfinished_receives else []

    def shutdown(self) -> dict:
        self.stop_receiving()
        try:
            if self._retain_receives is not None:
                self._retain_receives()
        finally:
            summary = self.transport.shutdown()
        summary["stderr"].pop("tail", None)
        summary.pop("stdout_capture_error", None)
        return summary
