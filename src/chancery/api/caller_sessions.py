"""Attribute tasks to a verified caller session, or to their original MCP connection."""

from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

from chancery.common import fingerprint
from chancery.native.env import DelegationContext
from chancery.state.capacity import SchedulingCaller
from .identity import CALLER_FAMILIES


HOOK_OBSERVATION_AGE = timedelta(hours=2)


def claude_session_id(value):
    if isinstance(value, str) and len(value) == 36:
        try:
            canonical = str(UUID(value))
        except ValueError:
            return None
        if canonical == value.lower() and canonical != "00000000-0000-0000-0000-000000000000":
            return canonical
    return None


@dataclass(frozen=True)
class CallerSession:
    connection_id: str
    process_session_id: str | None = None
    hook_session_id: str | None = None

    @property
    def session_id(self):
        return self.process_session_id if self.process_session_id == self.hook_session_id else None

    @property
    def source(self):
        if self.session_id:
            return "process_env"
        if self.process_session_id and self.hook_session_id:
            return "uncertain"
        return "connection"

    def fields(self):
        return self.connection_id, self.process_session_id, self.hook_session_id, self.session_id, self.source


def for_call(audit):
    return CallerSession(audit.log.connection_id, audit.claude_process_session_id, audit.claude_hook_session_id)


def scheduling_caller(audit):
    """Resolve each request using its own metadata, before taking a write lock."""
    family = audit.caller.family
    eligible = family in CALLER_FAMILIES and audit.caller.source != "conflict"
    state = audit.log.state
    root_id = state.generation.state_root_id

    def key(granularity, identity):
        return fingerprint([root_id, family, granularity, identity])

    connection = key("connection", audit.log.connection_id)
    session = process = None
    if eligible and family == "agy":
        from chancery.hosts.agy import session_id

        session = session_id()
        owner = getattr(audit, "agy_owner", None)
        if owner is not None:
            process = owner()
    elif eligible and family == "claude":
        session = claude_session_id(for_call(audit).session_id)
    elif eligible and family == "codex":
        from chancery.hosts.codex_wait import thread_id

        session = thread_id(audit)
        if session == "00000000-0000-0000-0000-000000000000":
            session = None
    parent = DelegationContext.from_environment().parent_task_id if eligible else None
    if session is not None or parent is not None:
        fallback = (connection,) if process is None else (connection, key("host_process", process))
        if parent is not None:
            # A worker keeps the same task across reconnects, even if native
            # session metadata appears or disappears between requests.
            if session is not None:
                fallback += (key("session", session),)
            session = ["worker", parent]
        return SchedulingCaller(family, key("session", session), "session", fallback, connection_key=connection)
    if process is not None:
        return SchedulingCaller(family, key("host_process", process), "host_process", (connection,),
                                connection_key=connection)
    return SchedulingCaller(family, connection, "connection", burst_eligible=eligible, connection_key=connection)
