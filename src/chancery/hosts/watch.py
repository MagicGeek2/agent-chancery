"""Entry point for ticket watches started by a native background job."""

from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
import os
import re
import sqlite3
from time import monotonic, sleep

from chancery.common import dumps
from chancery.state import State, _flock_try, _open_private, state_database_exists
from chancery.state.v026_notifications import notifications
from chancery.tasks.records import LIVE_STATES, turn_row

from . import CLAUDE_CEILING_BYTES, KIMI_BASH_TIMEOUT, READ_WRITE_TIMEOUT, events, retry_busy, wake_plan, write_busy
from . import notifications as reminders
from .render import WATCH_REHANG, wait_entry


_SESSION_VARIABLE = {"kimi": "KIMI_CODE_SESSION_ID", "dsh": "DSH_SESSION_ID"}
_SESSION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}\Z")
WATCH_SECONDS = {"kimi": KIMI_BASH_TIMEOUT - 10, "dsh": 600}
WATCH_BYTES = {"kimi": CLAUDE_CEILING_BYTES, "dsh": 1024}
POLL_SECONDS = .15
RECEIPT_SECONDS = 2


@dataclass(frozen=True)
class WatchIdentity:
    host: str
    session_id: str | None

    @property
    def binding_level(self):
        return "session" if self.session_id is not None else "ticket_only"

    def proof(self):
        return {"host": self.host, "host_session": self.session_id}


def collect_identity(host, environ):
    session = environ.get(_SESSION_VARIABLE[host], "")
    return WatchIdentity(host, session if _SESSION_ID.fullmatch(session) else None)


def _reply(output, state, message, *, operation=None, **facts):
    body = {"source": "机枢院提醒", "state": state, "message": message, **facts}
    if operation is not None:
        body["read"] = wait_entry({"task_id": operation.task_id, "operation_id": operation.operation_id})
    output.write((dumps(body) + "\n").encode())
    output.flush()


def _closed(state, output, operation):
    if operation is not None:
        with state.read() as db:
            turn = turn_row(db, operation.operation_id, operation.provider)
        if turn is not None and turn["terminal_kind"] is not None:
            _reply(output, "watch_ended", "任务已结束", operation=operation,
                   subscription_state="closed", prompt_terminal=True)
            return 0
    facts = {"prompt_terminal": False} if operation is not None else {}
    _reply(output, "watch_closed", "提醒已停用，请用 wait 核对原操作。", operation=operation,
           subscription_state="closed", **facts)
    return 0


def _binding(state, ticket, environ, started):
    with state.read() as db:
        if (host := notifications.host_for_ticket(db, ticket)) is None:
            return None, None, None
    identity = collect_identity(host, environ)
    deadline = started + WATCH_SECONDS[host]
    while True:
        try:
            with state.write(timeout=min(READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))) as db:
                row = reminders.subscription(db, ticket)
                if row is not None and reminders.revoked(db, reminders.operation_of(row)):
                    notifications.set_subscription_state(db, ticket, "closed")
                binding = notifications.claim_subscription(db, ticket, identity.proof())
            return host, binding, deadline
        except sqlite3.OperationalError as exc:
            remaining = deadline - monotonic()
            if not write_busy(exc) or remaining <= 0:
                raise
            sleep(min(POLL_SECONDS, remaining))


@contextmanager
def _lease(state, ticket):
    path = state.root / "locks" / ("native-watch-" + sha256(ticket.encode()).hexdigest())
    fd = _open_private(path, os.O_RDWR | os.O_CREAT)
    try:
        yield _flock_try(fd)
    finally:
        os.close(fd)


def _inspect(db, state, ticket, operation, at):
    row = reminders.subscription(db, ticket)
    if row is None or reminders.revoked(db, operation):
        return row, {}, None, "closed", None
    if row["state"] != "active":
        return row, {}, None, row["state"], None
    projected = reminders.current(db, state, operation, row["progress_interval_seconds"], at)
    origin = events.original(db, operation)
    outcome = json.loads(origin["outcome_json"]) if origin is not None else {}
    recovery = reminders.projected_recovery(projected)
    awaiting = any(events.awaiting_recovery({"event": event["kind"], **event["facts"]})
                   for event in projected.values())
    if outcome.get("state") in LIVE_STATES:
        running = "running"
    else:
        running = "awaiting_terminal" if recovery is not None or awaiting else None
    return row, projected, running, "active", recovery


def _next(state, ticket, operation, ceiling):
    at = wake_plan.now()
    with state.read() as db:
        row, projected, running, status, recovery = _inspect(db, state, ticket, operation, at)
        pending = notifications.pending_deliveries(db, ticket, limit=1) if status == "active" else []
        missing = projected and reminders.unpublished(db, operation, projected)
        if not pending and not missing and (status != "closed" or row is None or row["state"] == "closed"):
            uncertain = db.execute("""
                SELECT 1 FROM v026_delivery WHERE ticket=? AND state IN ('claimed','delivery_unknown') LIMIT 1
            """, (ticket,)).fetchone() is not None
            return status, running, uncertain, None, recovery
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        row, _, running, status, recovery = _inspect(db, state, ticket, operation, at)
        if status == "closed" and row is not None:
            notifications.set_subscription_state(db, ticket, "closed")
        if status != "active":
            return status, None, False, None, None
        projected = reminders.publish_current(db, state, operation, row["progress_interval_seconds"], at)
        recovery = reminders.projected_recovery(projected)
        claimed = reminders.claim_next(db, row, projected, ceiling)
        if claimed is None and not running and reminders.close_settled(db, ticket, operation):
            return "closed", None, False, None, None
        return status, running, False, claimed, recovery


def _deliver(state, output, notice, token, frame):
    sent, complete = None, False
    try:
        sent = output.write(frame)
        output.flush()
        complete = sent == len(frame)
    except OSError:
        sent = None
    delivery = "host_received" if complete else "not_sent" if sent == 0 else "delivery_unknown"
    def record():
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            return notifications.record_delivery(db, notice, delivery, claim_token=token, facts={
                "source": "watch_stdout", "frame_bytes": len(frame), "frame_sha256": sha256(frame).hexdigest(),
                "fully_written": complete,
            })

    try:
        recorded = retry_busy(record, monotonic() + RECEIPT_SECONDS, pause=POLL_SECONDS)
    except (OSError, RuntimeError, sqlite3.Error):
        return int(not complete)
    return int(not (complete and recorded))


def _observe(state, ticket, operation, output, *, host, deadline):
    while True:
        try:
            status, running, uncertain, claimed, recovery = _next(state, ticket, operation, WATCH_BYTES[host])
        except sqlite3.OperationalError as exc:
            if not write_busy(exc) or monotonic() >= deadline:
                raise
        else:
            if status == "closed":
                return _closed(state, output, operation)
            if status == "paused":
                _reply(output, "watch_paused", "提醒已暂停", operation=operation)
                return 0
            if claimed is not None:
                return _deliver(state, output, *claimed)
            if uncertain:
                _reply(output, "delivery_unknown", "上次提醒的送达待证，请用 wait 查证原操作。", operation=operation)
                return 0
            if not running:
                _reply(output, "no_pending_event", "暂无新提醒，请用 wait 核对原操作。", operation=operation)
                return 0
            if monotonic() >= deadline:
                if recovery is not None:
                    _reply(output, "recovery_in_progress", "任务正在恢复，请用 wait 核对原操作。",
                           operation=operation, recovery=recovery, hint=WATCH_REHANG)
                else:
                    message = "仍在运行、无新事件" if running == "running" else "监听到期，原生终态仍待证。"
                    _reply(output, "no_new_event", message,
                           operation=operation, hint=WATCH_REHANG)
                return 0
        sleep(min(POLL_SECONDS, max(0, deadline - monotonic())))


def run_ticket(root, ticket, output, *, environ=None):
    """Bind the real native session before observing and acknowledge only complete output."""
    started = monotonic()
    operation = None
    try:
        if not state_database_exists(root):
            _reply(output, "notification_unavailable", "提醒通道未启用，请用 wait 读取原操作。")
            return 1
        with closing(retry_busy(lambda: State(root, timeout=READ_WRITE_TIMEOUT, allow_upgrade=False),
                                started + RECEIPT_SECONDS, pause=POLL_SECONDS)) as state:
            host, binding, deadline = (
                _binding(state, ticket, os.environ if environ is None else environ, started)
                if ticket else (None, None, None)
            )
            if binding is None:
                _reply(output, "watch_binding_unverified", "未能核实票据与当前宿主会话，请用原派发回执的 wait 入口。")
                return 0
            operation = binding["operation"] if binding["level"] != "pending" else None
            if binding["state"] == "closed":
                return _closed(state, output, operation)
            if binding["state"] == "paused":
                _reply(output, "watch_paused", "提醒已暂停", operation=operation)
                return 0
            with _lease(state, ticket) as owner:
                if not owner:
                    _reply(output, "watch_already_running", "原会话已有监听，可用 wait 核对原操作。", operation=operation)
                    return 0
                def reconcile():
                    with state.read() as db:
                        stale = db.execute("SELECT 1 FROM v026_delivery WHERE ticket=? AND state='claimed' LIMIT 1",
                                           (ticket,)).fetchone()
                    if stale:
                        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
                            notifications.abandon_watch_claim(db, ticket)
                retry_busy(reconcile, deadline, pause=POLL_SECONDS)
                return _observe(state, ticket, binding["operation"], output, host=host, deadline=deadline)
    except sqlite3.OperationalError as exc:
        if write_busy(exc):
            _reply(output, "watch_unavailable", "状态库暂忙，监听未能接续。请在原会话重挂，或用原回执的 wait 入口查证。",
                   operation=operation, hint=WATCH_REHANG)
            return 0
        return 1
    except (OSError, RuntimeError, ValueError, sqlite3.Error):
        # A failed stdout or receipt write can leave a claimed revision. Never emit a second frame.
        return 1
