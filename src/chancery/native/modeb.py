"""Bounded transport reception for a Mode B ACP task."""

from collections import deque
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from hashlib import sha256
from threading import Condition
from time import monotonic

from chancery.common import ToolError, rpc_id
from . import Adapter, NativeError, Transport, encode


RECEIVE_ITEMS = 128
RECEIVE_BYTES = 1024 * 1024
CODEX_RECEIVE_BYTES = Transport.FRAME_LIMIT


class ReceivePending(Exception):
    """Retry the first-byte check after applying the received prefix."""


class ACPConnection:
    def __init__(self, provider, workspace, settings, observe, verify_owner, *, original=None, send_rpc=None,
                 observe_stage=nullcontext):
        self.adapter = Adapter(provider, settings, workspace,
                               saved_kimi_home=original.home if original and provider == "kimi" else None)
        if original and self.adapter.home_ref != original.home:
            raise NativeError("Native home differs from the original ACP session", write_status="not_written")
        self.observe, self.verify_owner, self.original = observe, verify_owner, original
        self.send_rpc = send_rpc
        self.observe_stage = observe_stage
        self.condition = Condition()
        self.frames = deque()
        self.receive_times = deque()
        self._rejected_suffix = False
        self.bytes = self.items = self.unframed = self.seq = self.rpc_seq = 0
        if original is not None and type(original.prompt_rpc_id) is int:
            self.rpc_seq = original.prompt_rpc_id
        self.closed = self.stopping = False
        self.deadline = settings.get("native_rpc_timeout", 30.0)
        self.transport = Transport(
            self.adapter.argv, workspace, self.adapter.env, self._receive, on_overflow=self._overflow,
            read_stdout=self._read_stdout, retain_stderr=False, receive_frame_limit=RECEIVE_BYTES,
        )

    def _read_stdout(self, fd, size):
        import os

        with self.condition:
            data = os.read(fd, size)
            self.unframed += len(data)
        return data, ()

    def _put(self, raw, frame, reason, consumed):
        length = len(raw) if raw else 0
        with self.condition:
            self.condition.wait_for(lambda: self.stopping or (
                self.items < RECEIVE_ITEMS and self.bytes + length <= RECEIVE_BYTES
            ))
            if not self.stopping:
                self.seq += 1
                self.frames.append((self.seq, raw, frame, reason))
                self.unframed = max(0, self.unframed - consumed)
                self.receive_times.append(datetime.now(timezone.utc).isoformat())
                self.items += 1
                self.bytes += length
            self.condition.notify_all()

    def _receive(self, raw, frame, *_):
        reason = ("native_connection_lost" if raw is None else
                  "native_protocol_unsupported" if frame is None else None)
        with self.observe_stage("native_receive"):
            self._put(raw, frame, reason, len(raw or b""))

    def _overflow(self, evidence, *_):
        self._put(None, None, "native_frame_overflow", evidence["bytes_received"])

    @staticmethod
    def message(method, params, ident=None):
        return {"jsonrpc": "2.0", **({"id": ident} if ident is not None else {}), "method": method, "params": params}

    def next_rpc(self):
        self.rpc_seq += 1
        return self.rpc_seq

    def poll(self, timeout=0, *, expect=None):
        with self.condition:
            self.condition.wait_for(lambda: self.frames or self.stopping, timeout)
            if not self.frames:
                return None
            seq, raw, frame, reason = self.frames.popleft()
        try:
            if (reason == "native_protocol_unsupported" and self.original is not None and expect is None
                    and not self._rejected_suffix and raw and not raw.lstrip().startswith((b"{", b"["))):
                # An incomplete line from a detached stream cannot be
                # assigned to either prompt. Never join across connections.
                self._rejected_suffix = True
                return None
            if reason is not None:
                self.closed = True
                raise NativeError(reason, origin=reason, write_status="unknown")
            if (expect is not None and "method" not in frame and rpc_id(frame.get("id"))
                    and type(frame["id"]) is type(expect) and frame["id"] == expect):
                return frame, {"seq": seq, "sha256": sha256(raw).hexdigest()}
            with self.observe_stage("projection"):
                self.observe(seq, raw, frame)
        finally:
            with self.condition:
                self.receive_times.popleft()
                self.items -= 1
                self.bytes -= len(raw or b"")
                self.condition.notify_all()
        return None

    def drain(self):
        while self.frames:
            self.poll()

    write_guard = None

    def send(self, raw, *, authorize=None):
        from json import loads

        method = loads(raw).get("method") if self.write_guard else None

        @contextmanager
        def guard():
            self.verify_owner()
            with self.condition:
                if self.frames or self.unframed:
                    raise ReceivePending
                if self.closed or self.stopping:
                    raise NativeError("Original ACP connection is closed", write_status="not_written")
                if authorize is not None:
                    authorize()
                with self.write_guard(method) if self.write_guard else nullcontext():
                    yield

        deadline = monotonic() + self.transport.write_timeout
        while True:
            try:
                self.transport.send(raw, first_write_guard=guard)
                return
            except ReceivePending:
                self.poll(max(0, min(.05, deadline - monotonic())))
                if monotonic() >= deadline:
                    raise NativeError("Pending native input precedes the write", write_status="not_written")

    def rpc(self, method, params, *, ident=None, send=None, expected_session=None):
        ident = self.next_rpc() if ident is None else ident
        raw = encode(self.message(method, params, ident))
        if send is not None:
            send(raw)
        elif self.send_rpc is not None:
            self.send_rpc(method, ident, raw)
        else:
            self.send(raw)
        deadline = monotonic() + self.deadline
        foreign_reply = False
        while not self.stopping and (budget := deadline - monotonic()) > 0:
            if reply := self.poll(min(budget, .1), expect=ident):
                frame, ref = reply
                result, error = frame.get("result"), frame.get("error")
                scope = error.get("data") if isinstance(error, dict) else result
                if (expected_session is not None and isinstance(scope, dict)
                        and scope.get("sessionId", expected_session) != expected_session):
                    foreign_reply = True
                    continue
                if "error" in frame or not isinstance(result, dict):
                    raise NativeError(f"Native {method} failed", origin="native_rpc_error", raw_error=error,
                                      native_record_ref=ref, write_status="written")
                return result, ref
        if foreign_reply:
            raise ToolError("binding_mismatch", "Native response was for a different session",
                            may_have_sent=True)
        raise NativeError(f"No matching native response for {method}", origin="native_rpc_timeout",
                          write_status="written")

    def open(self, *, configure=True, on_session=None):
        self.verify_owner()
        self.transport.start()
        return self.adapter.open(self.rpc, self.original.session_id if self.original else None,
                                 on_session or (lambda *_: None),
                                 configure=configure)

    def stop(self):
        with self.condition:
            self.stopping = True
            self.condition.notify_all()

    def shutdown(self):
        self.stop()
        return self.transport.shutdown()
