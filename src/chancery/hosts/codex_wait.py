"""Codex wait leases and read evidence shared across MCP connections."""

import json
import os
import sqlite3
from threading import Lock
from uuid import UUID

from chancery.state import _flock_try, _open_private
from . import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT, events, write_busy


def uuid(value):
    if not isinstance(value, str) or len(value) != 36:
        return None
    try:
        canonical = str(UUID(value))
    except ValueError:
        return None
    return canonical if canonical == value.lower() else None


def thread_id(call):
    return uuid(call.host_meta("threadId")) if call.host_client() == "codex-mcp-client" else None


def _read_parts(body, tool):
    source = body.get("source") if tool == "result" else None
    observation_sections = ("diagnostics", "observation")
    if source in ("turns", *observation_sections):
        if body.get("offset") != 0 or body.get("eof") is not True:
            return
        try:
            details = json.loads(body.get("text"))
        except (ValueError, TypeError, RecursionError):
            return
        if not isinstance(details, dict):
            return
        body = ({**body, "observation_end_basis": details.get("observation_end_basis")}
                if source == "observation" else details)
    for part in events.rpc_bodies(body):
        if not part.get("operation_id") or not all(field in part for field in events.REF_FIELDS):
            continue
        if part.get("observation_end_basis") and source in observation_sections:
            # These sections expose the basis itself. Match it to the persisted observation-ended event.
            yield {"prompt_terminal": False, **part}
        elif part.get("prompt_terminal") is True or part.get("observation_end_basis") or source == "answer":
            yield part
def record_read(state, call, body, *, context):
    if (CODEX_CEILING_BYTES is None or body.get("notification_id")
            or call.caller.source == "conflict" or not (thread := thread_id(call))):
        return
    parts = list(_read_parts(body, call.tool))
    if not parts:
        return
    observations = []
    with state.read() as db:
        for part in parts:
            sub = db.execute("""
                SELECT * FROM host_subscription WHERE host='codex' AND host_session=? AND operation_id=?
                  AND json_extract(binding_json,'$.wire.home')=json_extract(?,'$.home')
                  AND json_extract(binding_json,'$.wire.sqlite_home') IS json_extract(?,'$.sqlite_home')
            """, (thread, part["operation_id"], context, context)).fetchone()
            if sub is None:
                continue
            matched = [(key, rev, item) for key, rev, item in events.candidates(db, sub)
                       if events.matches_read(item, part, call.tool)]
            for key, rev, item in matched:
                if call.tool == "result" and part.get("source") == "answer" and item["prompt_terminal"]:
                    part.update({field: item[field] for field in ("prompt_terminal", "terminal_kind", "stop_reason")})
            observations.extend((sub["ticket"], key, rev, item) for key, rev, item in matched)
    call.codex_events = observations


def publish_read(db, observations):
    for ticket, key, rev, item in observations:
        events.save(db, ticket, [(key, rev, item)])


class ConnectionWaits:
    def __init__(self, state):
        self.state = state
        self._lock = Lock()
        self._path = self._fd = None
        self._closed = False

    def begin(self, call, args):
        if call.tool != "wait" or "notification_id" in args or not (thread := thread_id(call)):
            return
        tasks = {ref["task_id"] for ref in args["tasks"]} if "tasks" in args else {args["task_id"]}
        connection = call.log.connection_id
        with self._lock:
            if self._closed:
                return
            if self._fd is None:
                path = _lease_path(self.state, connection)
                fd = _open_private(path, os.O_RDWR | os.O_CREAT | os.O_EXCL)
                try:
                    if not _flock_try(fd):
                        raise RuntimeError("Could not lock a new MCP connection lease")
                except BaseException:
                    os.close(fd)
                    raise
                self._path, self._fd = path, fd
        try:
            with self.state.write(timeout=READ_WRITE_TIMEOUT, notify=False) as db:
                db.executemany("INSERT INTO host_wait VALUES(?,?,?,?)",
                               ((call.invocation_id, task, thread, connection) for task in tasks))
        except sqlite3.OperationalError as exc:
            if not write_busy(exc):
                raise
        else:
            call.host_wait_registered = True
            self.state.changes.publish(host_only=True)

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            fd, self._fd = self._fd, None
        if fd is not None:
            try:
                self._path.unlink(missing_ok=True)
            finally:
                os.close(fd)
                self.state.changes.publish(host_only=True)


def _lease_path(state, connection):
    return state.root / "locks" / f"host-wait-{connection}.lock"


def _alive(state, connection):
    if uuid(connection) != connection:
        return False
    path = _lease_path(state, connection)
    try:
        fd = _open_private(path, os.O_RDWR)
    except FileNotFoundError:
        return False
    try:
        if not _flock_try(fd):
            return True
        path.unlink(missing_ok=True)
        return False
    finally:
        os.close(fd)


def published(db, invocation):
    db.execute("DELETE FROM host_wait WHERE invocation_id=?", (invocation,))


def inspect_waits(state, db, thread):
    rows = db.execute("SELECT rowid,connection_id,task_id FROM host_wait WHERE host_session=?", (thread,)).fetchall()
    connections = {row["connection_id"]: row["rowid"] for row in rows}
    stale = {connection: rowid for connection, rowid in connections.items() if not _alive(state, connection)}
    return {row["task_id"] for row in rows if row["connection_id"] not in stale}, stale


def prune_waits(db, stale, limit):
    for connection, anchor in stale.items():
        # Keep a row in the scanning thread until the connection is drained,
        # so the next tick can continue pruning rows from other threads too.
        removed = db.execute("""
            DELETE FROM host_wait WHERE rowid IN (
                SELECT rowid FROM host_wait WHERE connection_id=? AND rowid!=? LIMIT ?
            )
        """, (connection, anchor, limit)).rowcount
        limit -= removed
        if limit == 0:
            break
        db.execute("DELETE FROM host_wait WHERE rowid=?", (anchor,))
        limit -= 1
        if limit == 0:
            break
