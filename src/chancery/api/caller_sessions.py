"""Attribute tasks to a verified caller session, or to their original MCP connection."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import sqlite3
from uuid import UUID

from chancery.common import fingerprint, utc_now
from chancery.state.modeb_store import ModeBState
from chancery.state.v026_scheduling import SchedulingCaller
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


def available(db):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='v025_caller_session'").fetchone() is not None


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


def _oldest_observation():
    return (datetime.now(UTC) - HOOK_OBSERVATION_AGE).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _hook_ref(tool, tool_use_id):
    return f"{tool}:{tool_use_id}"


def save_pre_tool(db, tool, tool_use_id, hook_session_id):
    if not available(db):
        return
    db.execute("DELETE FROM v025_caller_session WHERE kind='hook_call' AND observed_at<?", (_oldest_observation(),))
    db.execute("""
        INSERT OR IGNORE INTO v025_caller_session(kind,ref,hook_session_id,source,observed_at)
        VALUES('hook_call',?,?,'pre_tool_hook',?)
    """, (_hook_ref(tool, tool_use_id), hook_session_id, utc_now()))


def for_call(audit):
    return CallerSession(audit.log.connection_id, audit.claude_process_session_id, audit.claude_hook_session_id)


def scheduling_caller(audit):
    """Resolve each request using its own metadata, before taking a write lock."""
    family = audit.caller.family
    eligible = family in CALLER_FAMILIES and audit.caller.source != "conflict"
    state = audit.log.state
    root_id = state.generation.state_root_id if isinstance(state, ModeBState) else state.state_root_id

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
    if session is not None:
        fallback = (connection,) if process is None else (connection, key("host_process", process))
        return SchedulingCaller(family, key("session", session), "session", fallback, connection_key=connection)
    if process is not None:
        return SchedulingCaller(family, key("host_process", process), "host_process", (connection,),
                                connection_key=connection)
    return SchedulingCaller(family, connection, "connection", burst_eligible=eligible, connection_key=connection)


def bind_task(db, audit, task_id):
    if available(db):
        owner = for_call(audit)
        db.execute("""
            INSERT INTO v025_caller_session(kind,ref,connection_id,process_session_id,
                hook_session_id,session_id,source,observed_at) VALUES('task',?,?,?,?,?,?,?)
        """, (task_id, *owner.fields(), utc_now()))


def _save_connection(db, owner, observed_at):
    db.execute("""
        INSERT INTO v025_caller_session(kind,ref,connection_id,process_session_id,
            hook_session_id,session_id,source,observed_at) VALUES('connection',?,?,?,?,?,?,?)
        ON CONFLICT(kind,ref) DO UPDATE SET process_session_id=excluded.process_session_id,
            hook_session_id=excluded.hook_session_id,session_id=excluded.session_id,
            source=excluded.source,observed_at=excluded.observed_at
        WHERE excluded.observed_at>=v025_caller_session.observed_at
    """, (owner.connection_id, *owner.fields(), observed_at))


def _pre_tool_ref(audit, allow_hook_only):
    tool_use_id = audit.host_meta("claudecode/toolUseId")
    if (not tool_use_id or audit.caller.family != "claude" or audit.caller.source == "conflict"
            or not (audit.claude_process_session_id or allow_hook_only)):
        return None
    return _hook_ref(audit.tool, tool_use_id)


def _claim_pre_tool(db, audit, ref, cutoff):
    row = db.execute("""
        UPDATE v025_caller_session SET connection_id=?
        WHERE kind='hook_call' AND ref=? AND connection_id IS NULL AND observed_at>=?
        RETURNING hook_session_id
    """, (audit.log.connection_id, ref, cutoff)).fetchone()
    if row is not None:
        owner = CallerSession(audit.log.connection_id, audit.claude_process_session_id, row["hook_session_id"])
        _save_connection(db, owner, audit.received_at)
        return owner


def _save_task_proof(db, task_id, owner):
    db.execute("""
        UPDATE v025_caller_session SET hook_session_id=?,session_id=?,source=?,observed_at=?
        WHERE kind='task' AND ref=? AND connection_id=? AND session_id IS NULL AND source='connection'
    """, (owner.hook_session_id, owner.session_id, owner.source, utc_now(), task_id, owner.connection_id))


def observe_call(state, audit, timeout, *, allow_hook_only=False):
    ref = _pre_tool_ref(audit, allow_hook_only)
    if ref is None:
        return
    cutoff = _oldest_observation()
    with state.read() as db:
        if not available(db) or db.execute("""
            SELECT 1 FROM v025_caller_session
            WHERE kind='hook_call' AND ref=? AND connection_id IS NULL AND observed_at>=?
        """, (ref, cutoff)).fetchone() is None:
            return
    try:
        with state.write(timeout=timeout) as db:
            owner = _claim_pre_tool(db, audit, ref, cutoff)
    except sqlite3.OperationalError as exc:
        code = getattr(exc, "sqlite_errorcode", 0) & 0xff
        if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise
    else:
        if owner is not None:
            audit.claude_hook_session_id = owner.hook_session_id


def observe_arm(db, audit, task_id):
    """Reuse saved PreToolUse proof inside the wake registration transaction."""
    if audit.claude_hook_session_id is not None:
        return
    ref = _pre_tool_ref(audit, allow_hook_only=True)
    if ref is None or not available(db):
        return
    if owner := _claim_pre_tool(db, audit, ref, _oldest_observation()):
        audit.claude_hook_session_id = owner.hook_session_id
        if audit.tool == "dispatch":
            _save_task_proof(db, task_id, owner)


def observe_verified(db, row, output, hook, body):
    """Preserve a matching origin even when only an authenticated post-tool hook is installed."""
    process_id = output.get("claude_process_session_id")
    hook_id = claude_session_id(hook["session_id"])
    if not (process_id and hook_id and output.get("client_meta", {}).get("claudecode/toolUseId") and available(db)):
        return
    owner = CallerSession(row["connection_id"], process_id, hook_id)
    _save_connection(db, owner, output["received_at"])
    if row["tool"] == "dispatch" and not body.get("replayed") and row["task_id"] == body.get("task_id"):
        _save_task_proof(db, row["task_id"], owner)
