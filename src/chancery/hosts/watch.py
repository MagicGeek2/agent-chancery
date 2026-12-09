"""Entry point for ticket watches started by a native background job."""

from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import json
import os
import re
import sqlite3
from threading import Event
from time import monotonic, sleep

from chancery.common import dumps
from chancery.native.process import process_identity
from chancery.state import _flock_try, _open_private, state_database_exists
from chancery.state.modeb_store import ModeBState
from chancery.state.v026_notifications import agy_claim_matches, agy_origin, notifications
from chancery.tasks.records import LIVE_STATES, answer_facts, turn_row

from . import CLAUDE_CEILING_BYTES, KIMI_BASH_TIMEOUT, READ_WRITE_TIMEOUT, agy, events, retry_busy, wake_plan, write_busy
from . import notifications as reminders
from . import render
from .render import WATCH_REHANG, wait_entry


_SESSION_VARIABLE = {
    "kimi": "KIMI_CODE_SESSION_ID", "dsh": "DSH_SESSION_ID", "agy": "ANTIGRAVITY_CONVERSATION_ID",
}
_SESSION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}\Z")
WATCH_SECONDS = {"kimi": KIMI_BASH_TIMEOUT - 10, "dsh": 600, "agy": 590}
WATCH_BYTES = {"kimi": CLAUDE_CEILING_BYTES, "dsh": 1024, "agy": CLAUDE_CEILING_BYTES}
POLL_SECONDS = .15
ORIGIN_RECHECK_SECONDS = 1.0
RECEIPT_SECONDS = 2


@dataclass(frozen=True)
class WatchIdentity:
    host: str
    session_id: str | None

    @property
    def binding_level(self):
        if self.session_id is not None:
            return "session"
        return "pending" if self.host == "agy" else "ticket_only"

    def proof(self):
        return {"host": self.host, "host_session": self.session_id}


def collect_identity(host, environ):
    session = environ.get(_SESSION_VARIABLE[host], "")
    return WatchIdentity(host, session if isinstance(session, str) and _SESSION_ID.fullmatch(session) else None)


def _reply(output, state, message, *, operation=None, turn_id=None, **facts):
    body = {"source": "机枢院提醒", "state": state, "message": message, **facts}
    if operation is not None:
        ref = {"task_id": operation.task_id, "operation_id": operation.operation_id, "turn_id": turn_id}
        body.update(ref=ref, read=wait_entry(ref))
    if "prompt_terminal" in body:
        body.setdefault("final", False)
    output.write((dumps(body) + "\n").encode())
    output.flush()


def _closed(state, output, operation):
    if operation is not None:
        with state.read() as db:
            turn = turn_row(db, operation.operation_id, operation.provider)
            if turn is not None and turn["terminal_kind"] is not None:
                terminal = answer_facts(db, operation.provider, turn)
            else:
                terminal = None
        if terminal is not None:
            facts = render.terminal_fields({"event": "completed", "prompt_terminal": True, **terminal})
            _reply(output, "watch_ended", "任务已结束", operation=operation, turn_id=turn["turn_id"],
                   subscription_state="closed", **facts)
            return 0
    facts = {"prompt_terminal": False} if operation is not None else {}
    _reply(output, "watch_closed", "提醒已停用，请用 wait 核对原操作。", operation=operation,
           subscription_state="closed", **facts)
    return 0


def _binding(state, ticket, proof, deadline, *, origin_alive=None):
    while origin_alive is None or origin_alive():
        try:
            with state.write(timeout=min(READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))) as db:
                if origin_alive is not None and (monotonic() >= deadline or not origin_alive()):
                    return None
                binding = notifications.claim_subscription(db, ticket, proof)
                if binding is not None and reminders.revoked(db, binding["operation"]):
                    notifications.set_subscription_state(db, ticket, "closed")
                    binding["state"] = "closed"
            return binding
        except sqlite3.OperationalError as exc:
            remaining = deadline - monotonic()
            if not write_busy(exc) or remaining <= 0:
                raise
            sleep(min(POLL_SECONDS, remaining))


@contextmanager
def _lease(state, ticket, *, expiry=None):
    fd = _open_private(agy.receiver_path(state.root, ticket), os.O_RDWR | os.O_CREAT)
    owner = False
    try:
        owner = _flock_try(fd)
        if owner and expiry is not None:
            os.ftruncate(fd, 0)
            os.write(fd, dumps({"deadline": expiry, "process": process_identity(os.getpid())}).encode())
        yield owner
    finally:
        try:
            if owner and expiry is not None:
                os.ftruncate(fd, 0)
        finally:
            os.close(fd)


def _inspect(db, state, ticket, operation, at, *, deadlines=None):
    row = reminders.subscription(db, ticket)
    if row is None or reminders.revoked(db, operation):
        return row, {}, None, "closed", None
    if row["state"] != "active":
        return row, {}, None, row["state"], None
    projected = reminders.current(db, state, operation, row["progress_interval_seconds"], at, deadlines=deadlines)
    origin = events.original(db, operation)
    outcome = json.loads(origin["outcome_json"]) if origin is not None else {}
    recovery = reminders.projected_recovery(projected)
    awaiting = any(events.awaiting_recovery({"event": event["kind"], **event["facts"]})
                   for event in projected.values())
    # The evidence stream can defer the first Codex event during answer verification.
    if events.codex_completion_pending(db, operation):
        awaiting = True
    if outcome.get("state") in LIVE_STATES:
        running = "running"
    else:
        running = "awaiting_terminal" if recovery is not None or awaiting else None
    return row, projected, running, "active", recovery


def _ticket_revision(db, state, ticket, operation):
    # Task revisions cover native projection. Subscription and delivery writes
    # can commit independently, as can a recovery owner releasing its lease.
    task_table = "codex_task" if operation.provider == "codex" else "task"
    row = db.execute(f"""
        SELECT s.state,s.progress_interval_seconds,t.revision,t.active_operation_id,
               b.state AS business_state,c.task_id AS revoked,
               (SELECT max(event_id) FROM v026_event e
                WHERE (e.provider,e.task_id,e.operation_id)=(s.provider,s.task_id,s.operation_id)
                  AND e.kind='needs_interaction') AS latest_request,
               (SELECT max(event_id) FROM v026_delivery d WHERE d.ticket=s.ticket
                   AND d.state IN ('pending','not_sent')) AS pending,
               EXISTS(SELECT 1 FROM v026_delivery d WHERE d.ticket=s.ticket
                   AND d.state IN ('claimed','delivery_unknown')) AS uncertain
        FROM v026_subscription s
        LEFT JOIN {task_table} t ON t.task_id=s.task_id
        LEFT JOIN v026_task_close c ON (c.provider,c.task_id)=(s.provider,s.task_id)
        LEFT JOIN v026_business_outcome b ON (b.provider,b.task_id,b.operation_id)=(s.provider,s.task_id,s.operation_id)
        WHERE s.ticket=?
    """, (ticket,)).fetchone()
    if row is None:
        return ()
    recovery = (reminders.operation_recovery(db, state, operation)
                if row["state"] == "active" and row["revoked"] is None else None)
    return (*row, recovery)


@dataclass
class _WatchProjection:
    revision: tuple | None = None
    due: datetime | None = None
    idle: tuple | None = None


def _next(state, ticket, operation, ceiling, deadlines=None, *, projection=None, origin_alive=None):
    at = wake_plan.now()
    with state.read() as db:
        if projection is not None:
            revision = _ticket_revision(db, state, ticket, operation)
            due = projection.due
            if revision == projection.revision and (due is None or at < due):
                if due is not None:
                    deadlines.append(due)
                return projection.idle
            projection.revision = None
        row, projected, running, status, recovery = _inspect(db, state, ticket, operation, at, deadlines=deadlines)
        pending = notifications.pending_deliveries(db, ticket, limit=1) if status == "active" else []
        missing = projected and reminders.unpublished(db, operation, projected)
        if not pending and not missing and (status != "closed" or row is None or row["state"] == "closed"):
            uncertain = db.execute("""
                SELECT 1 FROM v026_delivery WHERE ticket=? AND state IN ('claimed','delivery_unknown') LIMIT 1
            """, (ticket,)).fetchone() is not None
            idle = status, running, uncertain, None, recovery
            if projection is not None:
                projection.revision = revision
                projection.due = min(deadlines, default=None)
                projection.idle = idle
            return idle
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        if origin_alive is not None and not origin_alive():
            return "origin_closed", None, False, None, None
        row, _, running, status, recovery = _inspect(db, state, ticket, operation, at)
        if status == "closed" and row is not None:
            notifications.set_subscription_state(db, ticket, "closed")
        if status != "active":
            return status, None, False, None, None
        projected = reminders.publish_current(db, state, operation, row["progress_interval_seconds"], at)
        recovery = reminders.projected_recovery(projected)
        claimed = reminders.claim_next(db, row, projected, ceiling)
        if claimed is None and not running and notifications.close_settled(db, ticket, operation):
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


def _observe(state, ticket, operation, output, *, host, deadline, origin_alive):
    wake = Event()
    unbind = state.changes.subscribe(wake.set)
    try:
        return _observe_events(state, ticket, operation, output, wake, host, deadline, origin_alive)
    finally:
        unbind()


def _observe_events(state, ticket, operation, output, wake, host, deadline, origin_alive):
    projection = _WatchProjection() if host == "agy" else None
    while True:
        wake.clear()
        if host == "agy":
            if not origin_alive():
                break
            if monotonic() >= deadline:
                _reply(output, "no_new_event", "监听到期，请在原对话沿原票重挂。", operation=operation)
                return 0
        due = []
        retry = None
        try:
            result = _next(state, ticket, operation, WATCH_BYTES[host], due,
                           projection=projection, origin_alive=origin_alive)
        except render.NotificationBudgetError:
            _reply(output, "notification_frame_budget", "原引用超出提醒大小上限，请用原派发回执的 wait 入口。")
            return 0
        except sqlite3.OperationalError as exc:
            if not write_busy(exc) or host != "agy" and monotonic() >= deadline:
                raise
            retry = POLL_SECONDS
        else:
            status, running, uncertain, claimed, recovery = result
            if status == "origin_closed":
                break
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
            if host != "agy" and monotonic() >= deadline:
                if recovery is not None:
                    _reply(output, "recovery_in_progress", "任务正在恢复，请用 wait 核对原操作。",
                           operation=operation, recovery=recovery, hint=WATCH_REHANG)
                else:
                    message = "仍在运行、无新事件" if running == "running" else "监听到期，原生终态仍待证。"
                    _reply(output, "no_new_event", message,
                           operation=operation, hint=WATCH_REHANG)
                return 0
        delay = max(0, deadline - monotonic())
        if due:
            delay = min(delay, max(0, (min(due) - wake_plan.now()).total_seconds()))
        if retry is not None:
            delay = min(delay, retry)
        if host == "agy" or retry is None and recovery is not None:
            # Kernel flock release on process death has no SQLite revision.
            delay = min(delay, ORIGIN_RECHECK_SECONDS)
        wake.wait(delay)
    _reply(output, "watch_origin_closed", "原连接已退出，请按原回执核对任务。", operation=operation)
    return 0


def run_ticket(root, ticket, output, *, environ=None, requested=None):
    """Bind the real native session before observing and acknowledge only complete output."""
    from .cli import open_host_state

    started = monotonic()
    operation = None
    ticket, _, claim = (ticket or "").partition(".")
    try:
        if not state_database_exists(root):
            _reply(output, "notification_unavailable", "提醒通道未启用，请用 wait 读取原操作。")
            return 1
        with closing(retry_busy(lambda: open_host_state(root, timeout=READ_WRITE_TIMEOUT, allow_upgrade=False,
                                                       requested=requested),
                                started + RECEIPT_SECONDS, pause=POLL_SECONDS)) as state, ExitStack() as stack:
            if isinstance(state, ModeBState):
                from .modeb_watch import run

                return run(state, ticket, claim, output, started=started, environ=environ)
            with state.read() as db:
                row = reminders.subscription(db, ticket) if ticket else None
            origin_alive = None
            binding = None
            reason = None
            if row is not None and row["channel"] == "event_wake" and (host := row["host"]) in _SESSION_VARIABLE:
                deadline = started + WATCH_SECONDS[host]
                identity = collect_identity(host, os.environ if environ is None else environ)
                proof = identity.proof()
                if host != "agy":
                    binding = _binding(state, ticket, proof, deadline)
                elif identity.session_id is None:
                    reason = "agy_conversation_unverified"
                elif ((origin := agy_origin(row["host_context"])) is not None
                      and agy_claim_matches(row, identity.session_id, claim) and agy.matches_owner(origin["owner"])):
                    origin_alive = stack.enter_context(agy.origin_alive(state.root, row["connection_id"]))
                    if origin_alive():
                        if not stack.enter_context(_lease(state, ticket, expiry=deadline)):
                            _reply(output, "watch_already_running", "票据已有后台监听，请沿原回执核对绑定。")
                            return 0
                        binding = _binding(state, ticket, {**proof, "host_context": row["host_context"], "claim": claim},
                                           deadline, origin_alive=origin_alive)
            if binding is None:
                _reply(output, "watch_binding_unverified", "未能核实票据与当前宿主会话，请用原派发回执的 wait 入口。",
                       **({"reason": reason} if reason else {}))
                return 0
            operation = binding["operation"] if binding["level"] != "pending" else None
            if binding["state"] == "closed":
                return _closed(state, output, operation)
            if binding["state"] == "paused":
                _reply(output, "watch_paused", "提醒已暂停", operation=operation)
                return 0
            if host != "agy" and not stack.enter_context(_lease(state, ticket)):
                _reply(output, "watch_already_running", "原会话已有监听，可用 wait 核对原操作。", operation=operation)
                return 0

            def reconcile():
                if origin_alive is not None and not origin_alive():
                    return
                with state.read() as db:
                    stale = db.execute("SELECT 1 FROM v026_delivery WHERE ticket=? AND state='claimed' LIMIT 1",
                                       (ticket,)).fetchone()
                if stale:
                    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
                        notifications.abandon_watch_claim(db, ticket)

            retry_busy(reconcile, deadline, pause=POLL_SECONDS)
            return _observe(state, ticket, binding["operation"], output, host=host, deadline=deadline,
                            origin_alive=origin_alive)
    except sqlite3.OperationalError as exc:
        if write_busy(exc):
            _reply(output, "watch_unavailable", "状态库暂忙，监听未能接续。请在原会话重挂，或用原回执的 wait 入口查证。",
                   operation=operation, hint=WATCH_REHANG)
            return 0
        return 1
    except (OSError, RuntimeError, ValueError, sqlite3.Error):
        # A failed stdout or receipt write can leave a claimed revision. Never emit a second frame.
        return 1
