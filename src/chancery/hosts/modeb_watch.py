"""Native watch jobs using Mode B subscriptions and delivery leases."""

from contextlib import ExitStack, closing, contextmanager, suppress
from hashlib import sha256
import os
import sqlite3
from threading import Event
from time import monotonic

from chancery.common import dumps
from chancery.state import StateBusy, StateError, state_database_exists
from chancery.state.modeb_locks import LeaseIdentity
from chancery.state.modeb_projection import terminal_stop_reason
from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import (
    DeliveryReceipt, ModeBError, RecipientProof, Subscription, subscription_binding_proof,
)
from chancery.state.types import agy_read_key
from . import CLAUDE_CEILING_BYTES, KIMI_BASH_TIMEOUT, READ_WRITE_TIMEOUT, render, retry_busy, wake_plan, write_busy
from .modeb import (
    _agy_owner_matches, _secret_matches, agy_watch_key, catch_up_terminal, current_event, delivery_rows, hook_audit, item_for,
    origin_flushed, recipient_alert, scope, subscription, subscription_epoch_matches, suppress_duplicate_completion, valid_subscription,
)
from .watch_identity import collect_identity


WATCH_SECONDS = {"kimi": KIMI_BASH_TIMEOUT - 10, "dsh": 600, "agy": 3600}
WATCH_BYTES = {"kimi": 1024, "dsh": 1024, "agy": CLAUDE_CEILING_BYTES}
POLL_SECONDS = .15
ORIGIN_RECHECK_SECONDS = 1.0
RECEIPT_SECONDS = 2

_STATE_ERRORS = (OSError, StateError, sqlite3.Error, ValueError)
_ORIGIN_FIELDS = ("ticket", "op", "origin", "conn", "host", "channel", "recipient_key", "context")
_BINDING_FIELDS = (*_ORIGIN_FIELDS, "level", "session")


def _reply(output, state, message, *, operation=None, turn_id=None, **facts):
    body = {"source": "机枢院提醒", "state": state, "message": message, **facts}
    if operation is not None:
        ref = {"task_id": operation.task_id, "operation_id": operation.operation_id, "turn_id": turn_id}
        body.update(ref=ref, read=render.wait_entry(ref))
    if "prompt_terminal" in body:
        body.setdefault("final", False)
    output.write((dumps(body) + "\n").encode())
    output.flush()


def _unavailable(output, *, operation=None, turn_id=None):
    _reply(output, "watch_unavailable", "状态暂不可用，监听未能接续。请按原回执核对任务。",
           operation=operation, turn_id=turn_id, hint=render.WATCH_REHANG)
    return 0


def _recoverable_state_error(exc):
    return (isinstance(exc, (OSError, sqlite3.Error, StateBusy))
            or isinstance(exc, ModeBError) and exc.code == "busy")


class _OriginClosed(Exception):
    pass


def _matches_binding(current, saved, fields):
    return (all(current[key] == saved[key] for key in fields)
            and (current["binding"] == saved["binding"] or
                 subscription_binding_proof(current["binding"]) == subscription_binding_proof(saved["binding"])))


def _write_retry(state, action, deadline, *, notify=True, guard=None):
    def attempt():
        if guard is not None and not guard():
            return None
        timeout = min(READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))
        with state.write(timeout=timeout, notify=notify) as tx:
            return action(tx)

    return retry_busy(attempt, deadline)


def _acquire(state, key, deadline):
    return retry_busy(lambda: state.leases.try_acquire("host", key, timeout=max(0, deadline - monotonic())), deadline)


def _candidate(state, ticket):
    with state.read() as db:
        row = subscription(db, ticket)
        if (row is not None and row["host"] in WATCH_SECONDS and row["channel"] == "event_wake"
                and subscription_epoch_matches(state, row) and origin_flushed(row)):
            return row
    return None


def _bind(state, ticket, secret, environ, *, deadline=None, wake=None, refusal=None, started=None):
    deadline = monotonic() + RECEIPT_SECONDS if deadline is None else deadline
    while True:
        if wake is not None:
            wake.clear()
        row = retry_busy(lambda: _candidate(state, ticket), deadline)
        if row is not None:
            break
        if wake is None or monotonic() >= deadline:
            return None
        wake.wait(min(POLL_SECONDS, max(0, deadline - monotonic())))

    host = row["host"]
    identity = collect_identity(host, environ)
    session, level = identity.session_id, identity.binding_level
    if host == "agy" and session is None:
        if refusal is not None:
            refusal["reason"] = "agy_conversation_unverified"
        return None
    if row["level"] == "session" and row["session"] != session:
        return None
    if row["level"] == "pending" and (level == "pending" or level == "ticket_only" and host != "kimi"):
        return None

    origin_alive = None
    if host == "agy":
        try:
            data = load_json(row["context"])
        except ValueError:
            return None
        if (not isinstance(data, dict)
                or row["level"] == "pending" and not _secret_matches(data.get("claim_sha256"), secret)
                or not _agy_owner_matches(row, data)):
            return None
        try:
            lease_id = LeaseIdentity(**data.get("lease", {}))
        except TypeError as exc:
            raise StateError("Invalid Antigravity origin lease proof") from exc
        key = f"agy-origin:{row['conn']}"

        def origin_alive():
            return state.host_lease_matches(key, lease_id)

        if not origin_alive():
            return None
    if row["state"] != "pending_binding":
        return row, origin_alive

    def bind(tx):
        current = subscription(tx._db, ticket)
        if (current is None or not origin_flushed(current)
                or not _matches_binding(current, row, _ORIGIN_FIELDS)):
            return None
        if origin_alive is not None and not origin_alive():
            return None
        if current["state"] != "pending_binding":
            # Another watch can bind the same ticket while this one waits for the writer.
            if (current["level"], current["session"]) == (level, session):
                return current
            return None
        state.notification_store.subscribe(tx, Subscription(
            scope(current), current["origin"], current["conn"], host, current["recipient_key"], level, session,
            current["context"], ticket=ticket, schedule=load_json(current["schedule"]),
        ))
        catch_up_terminal(state.notification_store, tx, current)
        hook_audit(tx, tool="watch_bind", host=host, connection=current["conn"], session=session,
                   context=current["context"], ref=scope(current))
        return subscription(tx._db, ticket)

    # Once the origin and native session are proven, keep waiting through
    # temporary writer contention within this host's existing watch window.
    bind_deadline = deadline if started is None else max(deadline, started + WATCH_SECONDS[host])
    bound = _write_retry(state, bind, bind_deadline, guard=origin_alive)
    return (bound, origin_alive) if bound is not None else None


def deliver_one(state, event, output, deadline, *, make_frame, write_frame, from_connection=None, origin_alive=None):
    """Commit the claim, write once, and retry only the transaction recording the receipt."""
    notice, host = event["notification_id"], event["host"]
    native_watch = host in WATCH_SECONDS
    if host == "agy" and origin_alive is None:
        raise ValueError("Antigravity delivery requires a verified origin")
    until = monotonic() + RECEIPT_SECONDS
    key = f"delivery:{notice}"
    lease = _acquire(state, key, until) if native_watch else state.leases.try_acquire("host", key)
    if lease is None:
        return None
    store = state.notification_store

    def write(action, deadline):
        if native_watch:
            return _write_retry(state, action, deadline)
        with state.write(timeout=min(READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))) as tx:
            return action(tx)

    def reserve(tx):
        rows = delivery_rows(tx._db, notice=notice)
        if not rows:
            return None
        row = rows[0]
        if (not valid_subscription(state, row) or not origin_flushed(row)
                or not _matches_binding(row, event, _BINDING_FIELDS)):
            return None
        if origin_alive is not None and not origin_alive():
            raise _OriginClosed
        if not (current_event(tx._db, row) or native_watch and row["delivery_state"] == "claimed"):
            return None
        if store.recover_delivery(tx, notice, lease=lease):
            hook_audit(tx, tool="watch_recover", host=host, connection=row["conn"],
                       session=row["session"], context=row["context"], ref=scope(row))
            return None
        if row["delivery_state"] not in ("pending", "not_sent"):
            return None
        recipient = RecipientProof(host, from_connection or row["conn"], row["session"], row["context"])
        claim = store.claim_delivery(tx, notice, recipient, lease=lease)
        if claim is None:
            return None
        item = item_for(row)
        if item["event"] == "completed" and item["final"]:
            suppress_duplicate_completion(tx._db, row)
        frame = make_frame(item, claim, row)
        hook_audit(tx, tool="watch_claim", host=host, connection=recipient.conn,
                   session=row["session"], context=row["context"], ref=scope(row))
        return row, claim, frame

    delivery = None
    try:
        with ExitStack() as held:
            held.callback(lease.release, defer_cleanup=native_watch)
            alert = recipient_alert(state, [event]) if native_watch else None
            reserved = write(reserve, until)
            if reserved is None:
                return None
            row, claim, frame = reserved
            if alert and recipient_alert(state, [row]) == alert:
                frame = make_frame(item_for(row), claim, row, alert)

            def record(receipt):
                def save(tx):
                    store.record_delivery(tx, claim, receipt, lease=lease)
                    if (host == "claude" and receipt.flushed
                            and row["event_key"] in ("progress", "stuck", "diagnostic", "observation_ended")):
                        tx._db.execute("""
                            UPDATE subscription SET binding=json_set(binding,'$.watch_rehang_due',json('true'))
                            WHERE id=? AND state='active'
                        """, (row["id"],))
                    hook_audit(tx, tool="watch_delivery", host=host, connection=claim.recipient.conn,
                               session=row["session"], context=row["context"], ref=scope(row),
                               failure=None if receipt.flushed else "notification_delivery_unconfirmed",
                               receipt=receipt, wire_sha=sha256(frame).hexdigest())

                write(save, monotonic() + RECEIPT_SECONDS)

            if origin_alive is not None:
                # The MCP process can close even while the claim is committing.
                try:
                    if not origin_alive():
                        raise _OriginClosed
                except (_OriginClosed, *_STATE_ERRORS):
                    record(DeliveryReceipt(0, len(frame), False, zero_effect=True))
                    raise
            delivery = write_frame(output, frame, deadline)
            record(delivery)
    except _STATE_ERRORS as exc:
        if delivery is None or not native_watch or not _recoverable_state_error(exc):
            raise
        # Stdout was already attempted. Leave an unsettled claim for readback
        # or recovery if the receipt could not commit, and never write twice.
    return delivery.flushed


def _rows(state, ticket, *, latest_due_us=None):
    wake_plan.refresh_progress(state, ticket, latest_due_us=latest_due_us)
    with state.read() as db:
        row = subscription(db, ticket)
        if row is None or not subscription_epoch_matches(state, row) or not origin_flushed(row):
            return None, ()
        native_watch = row["host"] in WATCH_SECONDS
        if row["state"] != "active":
            return (row if native_watch else None), ()
        pending = tuple(event for event in delivery_rows(db, ticket=ticket)
                        if (native_watch and event["delivery_state"] in ("claimed", "delivery_unknown")
                            or row["host"] == "claude" and event["delivery_state"] == "delivery_unknown"
                            and not db.execute("SELECT 1 FROM call_audit WHERE invocation_id=?",
                                               (f"claude-unknown:{event['notification_id']}",)).fetchone()
                            or event["delivery_state"] in ("claimed", "pending", "not_sent")
                            and current_event(db, event)))
        if latest_due_us is not None:
            available = {row[0] for row in db.execute("""
                SELECT d.id FROM delivery d JOIN delivery e ON e.id=d.event
                WHERE d.sub=? AND e.recorded_us<=?
            """, (row["id"], latest_due_us))}
            pending = tuple(event for event in pending if event["delivery_id"] in available)
        return row, pending


@contextmanager
def _listening(state, row, lease):
    from chancery.state.modeb_audit import wait_facts

    if row["host"] != "agy":
        yield
        return
    key = agy_watch_key(row["ticket"])

    def listen(tx):
        lease.verify()
        tx.put_meta("host", key, wait_facts(state, row["conn"], row["session"], row["context"],
                                           [row["task_id"]], lease))
        hook_audit(tx, tool="watch_listen", host="agy", connection=row["conn"],
                   session=row["session"], context=row["context"], ref=scope(row))

    def unlisten(tx):
        tx.delete_meta("host", key)
        hook_audit(tx, tool="watch_unlisten", host="agy", connection=row["conn"],
                   session=row["session"], context=row["context"], ref=scope(row))

    _write_retry(state, listen, monotonic() + RECEIPT_SECONDS, notify=False)
    try:
        yield
    finally:
        # The lease still releases even if removing its metadata fails.
        with suppress(*_STATE_ERRORS):
            _write_retry(state, unlisten, monotonic() + RECEIPT_SECONDS, notify=False)


def _watch_frame(item, claim, sub, alert=None):
    host = sub["host"]
    read_id = claim.delivery.notification_id
    if host == "agy" and load_json(sub["context"]).get("claim_sha256"):
        read_id += "." + agy_read_key(claim.token)
    return render.notification_frame(render.watch_item(item), ceiling=WATCH_BYTES[host],
                                     notification_id=read_id, quota_alert=alert)


def _observe(state, bound, output, wake, deadline, origin_alive):
    from .modeb_codex import _write

    host = bound["host"]
    while True:
        wake.clear()
        row, events = retry_busy(lambda: _rows(state, bound["ticket"]), monotonic() + RECEIPT_SECONDS)
        if row is None or not _matches_binding(row, bound, _BINDING_FIELDS):
            raise StateError("Mode B watch subscription changed after binding")
        if origin_alive is not None and not origin_alive():
            return "watch_origin_closed", row
        if row["state"] in ("paused", "closed"):
            return row["state"], row
        # Reconcile a potentially sent claim before offering another revision.
        unsettled = [event for event in events if event["delivery_state"] in ("claimed", "delivery_unknown")]
        # A late bind can expose pre-terminal diagnostics and completion in
        # the same snapshot. This one-shot watcher must surface completion first.
        terminal = [event for event in events if event["event_key"] in ("completed", "failed", "answer_final")
                    and row["terminal_kind"] and not row["active"]]
        if monotonic() >= deadline and not terminal:
            return "no_new_event", row
        for event in unsettled or terminal or events:
            if event["delivery_state"] == "delivery_unknown":
                continue
            try:
                result = deliver_one(state, event, output, deadline, make_frame=_watch_frame,
                                     write_frame=lambda stream, data, _until: _write(stream, data),
                                     origin_alive=origin_alive)
            except _OriginClosed:
                return "watch_origin_closed", row
            if result is not None:
                return int(not result), row
        if unsettled:
            return "delivery_unknown", row
        if monotonic() >= deadline:
            return "no_new_event", row
        if not row["active"] and not events:
            return "no_pending_event", row
        delay = ORIGIN_RECHECK_SECONDS if host == "agy" else 2
        if row["provider"] == "codex" and row["terminal_kind"] == "completed":
            answer_delay = wake_plan.next_progress_delay(state, (row["ticket"],))
            if answer_delay is not None:
                delay = min(delay, answer_delay)
        wake.wait(min(delay, max(0, deadline - monotonic())))


def _record_watch(state, bound, lease, *, reason=None, interrupted=False, continuing=False, timeout=None):
    def record_observation(tx):
        state.notification_store.record_watch(tx, scope(bound), bound["ticket"], lease=lease,
                                               reason=reason, interrupted=interrupted, continuing=continuing)

    # Observation writes have their own short budget and cannot change the hook outcome.
    budget = timeout if timeout is not None else RECEIPT_SECONDS if reason is not None else POLL_SECONDS
    with suppress(*_STATE_ERRORS):
        _write_retry(state, record_observation, monotonic() + budget, notify=False)


def _exit_reason(outcome, row):
    if outcome == "closed":
        return "watch_ended" if row["terminal_kind"] is not None else "watch_closed"
    return {None: "watch_interrupted", 0: "event_delivered", 1: "watch_delivery_failed",
            "paused": "watch_paused"}.get(outcome, outcome)


def _listen_and_observe(state, bound, lease, output, wake, deadline, origin_alive):
    outcome, row = None, bound
    _record_watch(state, bound, lease)
    try:
        with _listening(state, bound, lease):
            outcome, row = _observe(state, bound, output, wake, deadline, origin_alive)
    except render.NotificationBudgetError:
        outcome = "notification_frame_budget"
    except _STATE_ERRORS as exc:
        if not _recoverable_state_error(exc):
            raise
        if outcome is None:
            outcome = "watch_unavailable"
    finally:
        _record_watch(state, bound, lease, reason=_exit_reason(outcome, row),
                      interrupted=outcome in (None, 1, "watch_unavailable", "notification_frame_budget"))
    return outcome, row


def _report(output, outcome, row, **facts):
    ref = scope(row) if row is not None and row["level"] != "pending" else None
    fields = {"operation": ref, "turn_id": ref.turn_id if ref is not None else None}
    if outcome == "watch_unavailable":
        return _unavailable(output, **fields)
    if outcome == "closed":
        fields["subscription_state"] = "closed"
        if ref is not None and (kind := row["terminal_kind"]) is not None:
            attribution = load_json(row["attribution"]) if row["attribution"] else {}
            basis = load_json(row["terminal_basis"]) if row["terminal_basis"] else {}
            fields.update(render.terminal_fields({"event": "completed", "prompt_terminal": True,
                                                  "final": attribution.get("final"), "answer_attribution": attribution}))
            _reply(output, "watch_ended", "任务已结束", **fields, terminal_kind=kind,
                   stop_reason=terminal_stop_reason(basis))
        else:
            closed = {"prompt_terminal": False} if ref is not None else {}
            _reply(output, "watch_closed", "提醒已停用，请用 wait 核对原操作。", **fields, **closed)
        return 0
    if outcome == "no_new_event":
        message = "监听到期，请在原对话沿原票重挂。" if row["host"] == "agy" else "仍在运行、无新事件"
        if row["host"] != "agy":
            fields["hint"] = render.WATCH_REHANG
    else:
        message = {
            "paused": "提醒已暂停，请用 wait 核对原操作。",
            "watch_origin_closed": "原连接已退出，请按原回执核对任务。",
            "delivery_unknown": "上次提醒的送达待证，请用 wait 查证原操作。",
            "no_pending_event": "暂无新提醒，请用 wait 核对原操作。",
            "watch_binding_unverified": "未能核实票据与当前宿主会话，请用原派发回执的 wait 入口。",
            "watch_already_running": "票据已有后台监听，请沿原回执核对绑定。",
            "notification_frame_budget": "原引用超出提醒大小上限，请用原派发回执的 wait 入口。",
        }[outcome]
    _reply(output, "watch_paused" if outcome == "paused" else outcome, message, **fields, **facts)
    return 0


def run(state, ticket, secret, output, *, started, environ=None):
    environ = os.environ if environ is None else environ
    bind_deadline = monotonic() + RECEIPT_SECONDS
    wake = Event()
    row = outcome = None
    refusal = {}
    try:
        with ExitStack() as watch:
            watch.callback(state.changes.subscribe(wake.set, host=True))
            binding = _bind(state, ticket, secret, environ, deadline=bind_deadline, wake=wake,
                            refusal=refusal, started=started)
            if binding is None:
                outcome = "watch_binding_unverified"
            else:
                row, origin_alive = binding
                if row["state"] != "active":
                    outcome = row["state"]
                else:
                    lease = _acquire(state, f"watch:{ticket}", monotonic() + RECEIPT_SECONDS)
                    if lease is None:
                        outcome = "watch_already_running"
                    else:
                        watch.callback(lease.release, defer_cleanup=True)
                        deadline = started + WATCH_SECONDS[row["host"]]
                        outcome, row = _listen_and_observe(state, row, lease, output, wake, deadline, origin_alive)
    except _STATE_ERRORS as exc:
        if not _recoverable_state_error(exc):
            raise
        if outcome is None:
            outcome = "watch_unavailable"
    return outcome if isinstance(outcome, int) else _report(output, outcome, row, **refusal)


def run_ticket(root, ticket, output, *, environ=None):
    """Bind the real native session before observing and acknowledge only complete output."""
    from .cli import open_host_state

    started = monotonic()
    ticket, _, claim = (ticket or "").partition(".")
    try:
        if not state_database_exists(root):
            _reply(output, "notification_unavailable", "提醒通道未启用，请用 wait 读取原操作。")
            return 1
        opened = retry_busy(lambda: open_host_state(root, timeout=RECEIPT_SECONDS),
                            started + RECEIPT_SECONDS, pause=POLL_SECONDS)
    except (OSError, StateError, sqlite3.Error) as exc:
        if not _recoverable_state_error(exc):
            raise
        return _unavailable(output)
    try:
        with closing(opened) as state:
            return run(state, ticket, claim, output, started=started, environ=environ)
    except sqlite3.OperationalError as exc:
        return _unavailable(output) if write_busy(exc) else 1
    except StateError as exc:
        if _recoverable_state_error(exc):
            return _unavailable(output)
        raise
    except (OSError, RuntimeError, ValueError, sqlite3.Error):
        # A failed stdout or receipt write can leave a claimed revision. Never emit a second frame.
        return 1
