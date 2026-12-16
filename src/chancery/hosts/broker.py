"""Link MCP invocations to the optional host reminder services."""

import sqlite3
import sys

from chancery.release import stable_entry
from .modeb import Broker


def codex_desktop_reason(settings):
    if settings.get("callee_subprocess"):
        return "callee_subprocess"
    if not settings.get("codex_desktop_notify"):
        return "desktop_notify_disabled"
    return None


class HostBroker(Broker):
    def __init__(self, state, settings, connection_id):
        super().__init__(
            state, settings, connection_id,
            command=stable_entry() or sys.argv[0],
            state_dir=settings.get("state_dir") or state.root,
            codex_enabled=codex_desktop_reason(settings) is None,
        )

    def finished(self, call, *, flushed, sent):
        # Receipts and consumption are committed with the audit.
        return None

    def decorate(self, call, body):
        try:
            return super().decorate(call, body)
        except (sqlite3.Error, OSError, RuntimeError):
            call.record_error("host_decoration", "notification_registration_unavailable", None)
            return body
