"""Link MCP invocations to the optional host reminder services."""

import sqlite3
import sys

from chancery.api.caller_sessions import observe_call
from chancery.common import ToolError, fingerprint
from chancery.release import stable_entry
from chancery.state.codex_extension import is_callee_thread
from chancery.state.modeb_store import ModeBState
from . import READ_WRITE_TIMEOUT, agy, events, notifications, scheduled
from .codex_wait import ConnectionWaits, record_read, thread_id
from .render import wait_entry


_CODEX_BOUND_REASONS = frozenset({
    "pending_event", "awaiting_turn_completion", "queue_cli_receipt", "queue_prompt_seen", "stop_stdout_written",
})


def codex_desktop_reason(settings):
    if settings.get("callee_subprocess"):
        return "callee_subprocess"
    if not settings.get("codex_desktop_notify"):
        return "desktop_notify_disabled"
    return None


class HostBroker:
    def __init__(self, state, settings, connection_id):
        self.state = state
        self.command = stable_entry() or sys.argv[0]
        self.state_dir = settings.get("state_dir") or state.root
        self.modeb = None
        if isinstance(state, ModeBState):
            from .modeb import Broker

            self.modeb = Broker(state, settings, connection_id, command=self.command, state_dir=self.state_dir,
                                codex_enabled=codex_desktop_reason(settings) is None)
            return
        self.agy = agy.Connection(state.root, connection_id)
        self.dsh_scheduled = settings.get("dsh_web_scheduled_check", False)
        self.claude = self.codex = None
        self.claude_monitor = None
        if settings.get("claude_hook_wake"):
            import chancery.hosts.claude as claude
            from .claude_liveness import Monitor

            self.claude = claude
            self.claude_monitor = Monitor(state, connection_id)
        self.codex_disabled_reason = codex_desktop_reason(settings)
        if self.codex_disabled_reason is None:
            from .codex import Codex

            self.codex = Codex(state, settings)
        self.waits = ConnectionWaits(state) if self.codex is not None else None

    def start(self):
        if self.modeb is not None:
            return self.modeb.start()
        if self.claude_monitor is not None:
            self.claude_monitor.start()
        if self.codex is not None:
            self.codex.start()

    def close_watch_origin(self):
        if self.modeb is not None:
            return self.modeb.close_watch_origin()
        if self.agy.close():
            self.state.changes.publish()

    def stop(self):
        if self.modeb is not None:
            return self.modeb.stop()
        self.close_watch_origin()
        try:
            if self.codex is not None:
                self.codex.stop()
        finally:
            if self.claude_monitor is not None:
                self.claude_monitor.stop()
            if self.waits is not None:
                self.waits.close()

    def begin(self, call, args):
        if self.modeb is not None:
            return self.modeb.begin(call, args)
        if self.claude is not None:
            observe_call(self.state, call, READ_WRITE_TIMEOUT, allow_hook_only=call.tool in ("dispatch", "followup"))
        if self.waits is not None:
            if call.tool == "wait" and (thread := thread_id(call)):
                with self.state.read() as db:
                    if is_callee_thread(db, thread):
                        return
            self.waits.begin(call, args)

    def finished(self, call, *, flushed, sent):
        if self.modeb is not None:
            # Its receipts and consumption are committed with the audit.
            return
        try:
            if getattr(call, "schedule_read", None) is not None:
                scheduled.finish_read(self.state, call, flushed=flushed, sent=sent)
            elif flushed and (finish := getattr(call, "finish_notification_read", None)):
                finish(self.state, call)
        except (sqlite3.Error, OSError, RuntimeError):
            call.record_error("notification_read", "notification_consume_unavailable",
                              "Use the original reminder read entry to verify delivery.")
        if self.codex is not None:
            self.codex.wake()

    def decorate(self, call, body):
        if self.modeb is not None:
            try:
                return self.modeb.decorate(call, body)
            except (sqlite3.Error, OSError, RuntimeError):
                call.record_error("host_decoration", "notification_registration_unavailable", None)
                return body
        try:
            if self.claude is not None and call.caller.family == "claude" and call.caller.source != "conflict":
                body = self.claude.decorate(self.state, call, body)
            if (call.caller.family == "agy" and call.caller.source != "conflict"
                    and call.tool in {"status", "wait"} and "notification_id" not in body):
                body = notifications.watch_status(self.state, call, body, self.agy.context)
            if self.codex is not None:
                body = self.codex.decorate(call, body)
                record_read(self.state, call, body, context=self.codex.context)
            elif (call.tool in ("dispatch", "followup", "status", "wait") and body.get("operation_id")
                  and body.get("provider") != "codex" and (thread := thread_id(call))):
                with self.state.read() as db:
                    callee = is_callee_thread(db, thread)
                if not callee:
                    from .codex import fallback

                    body = {**body, "completion_notification": {
                        **fallback(self.codex_disabled_reason), **events.ref(body),
                    }}
        except (sqlite3.Error, OSError, RuntimeError):
            # The original tool has already run. A reminder failure cannot
            # replace its independent delivery receipt.
            call.host_registration_unavailable = True
        if call.tool in ("dispatch", "followup") and body.get("task_id") and body.get("operation_id"):
            body = {**body, "notification": self._receipt(call, body)}
        return body

    def _receipt(self, call, body):
        host = call.caller.family
        codex = body.get("completion_notification", {})
        reason = codex.get("reason", "host_channel_unverified")
        if "reason" not in codex:
            if getattr(call, "host_registration_unavailable", False):
                reason = "notification_registration_unavailable"
            elif host == "codex" and self.codex_disabled_reason == "callee_subprocess":
                reason = self.codex_disabled_reason
        receipt = {
            "mode": "wait_only",
            "host": host,
            "bound": False,
            "can_end_turn": False,
            "events": [],
            "read": wait_entry(body),
            "reason": reason,
            "hint": "请留在当前会话，用回执中的 wait 入口读取原操作。",
        }
        if host in notifications.WATCH_HOSTS and call.caller.source != "conflict":
            try:
                if host == "dsh" and self.dsh_scheduled:
                    return scheduled.receipt(self.state, call, body) or {
                        **receipt, "reason": "scheduled_check_unavailable",
                    }
                return notifications.watch_receipt(
                    self.state, call, body, self.command, self.state_dir, fallback=receipt, agy_connection=self.agy,
                ) or receipt
            except (sqlite3.Error, OSError, RuntimeError, ValueError):
                return {**receipt, "reason": "notification_registration_unavailable",
                        **({"state": "failed"} if host == "agy" else {})}
        if call.caller.source == "conflict":
            return receipt
        can_end_turn = True
        watch_until = None
        try:
            with self.state.read() as db:
                operation = notifications.operation_of(body)
                if notifications.revoked(db, operation):
                    return {**receipt, "reason": "subscription_closed"}
                if self.claude is not None and host == "claude":
                    row, watch_until, unavailable = self.claude.public_subscription(db, call, body)
                    if unavailable:
                        receipt["reason"] = unavailable
                elif self.codex is not None and host == "codex" and reason in _CODEX_BOUND_REASONS:
                    row = notifications.direct_subscription(db, operation, host, thread_id(call), self.codex.context)
                    can_end_turn = self.codex.stop_observed()
                else:
                    row = None
        except (sqlite3.Error, OSError, RuntimeError):
            return {**receipt, "reason": "host_channel_unverified"}
        if row is not None and row["state"] == "active":
            if host == "claude":
                reason = "observe_original"
                receipt["hint"] = self.claude.CLAUDE_END_TURN
                receipt["watch_until"] = watch_until
            elif not can_end_turn:
                reason = "hook_stop_unobserved"
            else:
                receipt.pop("hint", None)
            receipt.update(mode="event_wake", bound=True, can_end_turn=can_end_turn, ticket=row["ticket"],
                           events=list(events.EVENT_KINDS), reason=reason)
        return receipt

    @staticmethod
    def record_reply(call, body):
        if isinstance(call.log.state, ModeBState):
            from .modeb import Broker

            return Broker.record_reply(call, body)
        if (read := getattr(call, "watch_read", None)) is not None:
            if body.get("notification_id") == read[0]:
                call.finish_notification_read = notifications.finish_watch_read
        elif (read := getattr(call, "schedule_read", None)) is not None:
            call.schedule_reply = body.get("notification_id") == read[0] and "event" in body
        from chancery.api.receipts import claude_wakeups

        if any(claude_wakeups(body)):
            call.record_host_reply(fingerprint(body), None)

    def read(self, call, notification, *, offset=0):
        if self.modeb is not None:
            return self.modeb.read(call, notification, offset=offset)
        if call.caller.family in notifications.WATCH_HOSTS:
            if call.caller.source != "conflict" and offset == 0:
                if call.caller.family == "dsh" and self.dsh_scheduled:
                    if (body := scheduled.read(self.state, call, notification)) is not None:
                        return body
                if (body := notifications.read_watch(self.state, call, notification, context=self.agy.context)) is not None:
                    return body
            raise ToolError("binding_mismatch", "Notification does not belong to the calling connection")
        from .codex import read_notification

        return read_notification(self.state, call, notification, offset=offset, record=self.codex is not None)
