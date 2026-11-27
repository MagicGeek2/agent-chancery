"""Link MCP invocations to the optional host reminder services."""

import sqlite3

from chancery.api.caller_sessions import observe_call
from chancery.common import fingerprint
from chancery.state.codex_extension import is_callee_thread
from . import READ_WRITE_TIMEOUT, events
from .codex_wait import ConnectionWaits, record_read, thread_id


class HostBroker:
    def __init__(self, state, settings):
        self.state = state
        self.claude = self.codex = None
        if settings.get("claude_hook_wake"):
            from .claude import decorate

            self.claude = decorate
        if settings.get("codex_desktop_notify"):
            from .codex import Codex

            self.codex = Codex(state, settings)
        self.waits = ConnectionWaits(state) if self.codex is not None else None

    def start(self):
        if self.codex is not None:
            self.codex.start()

    def stop(self):
        try:
            if self.codex is not None:
                self.codex.stop()
        finally:
            if self.waits is not None:
                self.waits.close()

    def begin(self, call, args):
        if self.claude is not None:
            observe_call(self.state, call, READ_WRITE_TIMEOUT)
        if self.waits is not None:
            if call.tool == "wait" and (thread := thread_id(call)):
                with self.state.read() as db:
                    if is_callee_thread(db, thread):
                        return
            self.waits.begin(call, args)

    def finished(self):
        if self.codex is not None:
            self.codex.wake()

    def decorate(self, call, body):
        try:
            if self.claude is not None:
                body = self.claude(self.state, call, body)
            if self.codex is not None:
                body = self.codex.decorate(call, body)
                record_read(self.state, call, body)
            elif (call.tool in ("dispatch", "followup", "status", "wait") and body.get("operation_id")
                  and body.get("provider") != "codex" and (thread := thread_id(call))):
                with self.state.read() as db:
                    if is_callee_thread(db, thread):
                        return body
                from .codex import fallback

                body = {**body, "completion_notification": {
                    **fallback("desktop_notify_disabled"), **events.ref(body),
                }}
        except (sqlite3.Error, OSError, RuntimeError):
            # The original tool has already run. A reminder failure cannot
            # replace its independent delivery receipt.
            pass
        return body

    @staticmethod
    def record_reply(call, body):
        if any(item.get("claude_wakeup") for item in events.rpc_bodies(body)):
            call.record_host_reply(fingerprint(body), None)

    def read(self, call, notification):
        from .codex import read_notification

        return read_notification(self.state, call, notification)
