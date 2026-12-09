"""Bounded transport reception for a Mode B ACP task."""

from collections import deque
from contextlib import contextmanager
from threading import Condition
from time import monotonic

from chancery.common import rpc_id
from . import Adapter, NativeError, Transport, encode


RECEIVE_ITEMS = 128
RECEIVE_BYTES = 1024 * 1024


class ReceivePending(Exception):
    """Retry the first-byte check after applying the received prefix."""


class ACPConnection:
    def __init__(self, provider, workspace, settings, observe, verify_owner, *, original=None, send_rpc=None):
        self.adapter = Adapter(provider, settings, workspace,
                               saved_kimi_home=original.home if original and provider == "kimi" else None)
        if original and self.adapter.home_ref != original.home:
            raise NativeError("Native home differs from the original ACP session", write_status="not_written")
        self.observe, self.verify_owner, self.original = observe, verify_owner, original
        self.send_rpc = send_rpc
        self.condition = Condition()
        self.frames = deque()
        self.bytes = self.items = self.unframed = self.seq = self.rpc_seq = 0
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
                self.items += 1
                self.bytes += length
            self.condition.notify_all()

    def _receive(self, raw, frame, *_):
        reason = ("native_connection_lost" if raw is None else
                  "native_protocol_unsupported" if frame is None else None)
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
            if reason is not None:
                self.closed = True
                raise NativeError(reason, origin=reason, write_status="unknown")
            if (expect is not None and "method" not in frame and rpc_id(frame.get("id"))
                    and type(frame["id"]) is type(expect) and frame["id"] == expect):
                return frame, {"seq": seq}
            self.observe(seq, raw, frame)
        finally:
            with self.condition:
                self.items -= 1
                self.bytes -= len(raw or b"")
                self.condition.notify_all()
        return None

    def drain(self):
        while self.frames:
            self.poll()

    def send(self, raw, *, authorize=None):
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

    def rpc(self, method, params, *, ident=None, send=None):
        ident = self.next_rpc() if ident is None else ident
        raw = encode(self.message(method, params, ident))
        if send is not None:
            send(raw)
        elif self.send_rpc is not None:
            self.send_rpc(method, ident, raw)
        else:
            self.send(raw)
        deadline = monotonic() + self.deadline
        while not self.stopping and (budget := deadline - monotonic()) > 0:
            if reply := self.poll(min(budget, .1), expect=ident):
                frame, ref = reply
                if "error" in frame or not isinstance(frame.get("result"), dict):
                    raise NativeError(f"Native {method} failed", origin="native_rpc_error",
                                      native_record_ref=ref, write_status="written")
                return frame["result"], ref
        raise NativeError(f"No matching native response for {method}", write_status="written")

    def open(self, *, configure=True):
        self.verify_owner()
        self.transport.start()
        return self.adapter.open(self.rpc, self.original.session_id if self.original else None, lambda *_: None,
                                 configure=configure)

    def stop(self):
        with self.condition:
            self.stopping = True
            self.condition.notify_all()

    def shutdown(self):
        self.stop()
        return self.transport.shutdown()
