"""Codex hook boundaries, grouped reminders and original-notification reads."""

from contextlib import ExitStack
from hashlib import sha256
import os
import sqlite3
from threading import Event, Thread
from time import monotonic, time_ns
from uuid import uuid4

from chancery.common import ToolError, dumps, fingerprint, is_utf8
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import DeliveryReceipt, ModeBError, RecipientProof
from . import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT, codex_end, render, write_busy
from .codex_wait import uuid
from .codex_wire import QUEUE_TIMEOUT, Wire, host_context
from .modeb import (
    current_event, delivery_rows, hook_audit, interaction, item_for, origin_flushed, scope, valid_subscription,
)

POLL_SECONDS = .15
MAX_GROUP = 32
STORE_ERRORS = (OSError, sqlite3.Error, RuntimeError)


def callee_thread(db, thread):
    return db.execute("""
        SELECT 1 FROM task WHERE provider='codex' AND json_extract(session_scope,'$[2]')=? LIMIT 1
    """, (thread,)).fetchone() is not None


def _turn_prefix(thread, context):
    return f"turn/{thread}/{context}/"


def _turn(db, state, thread, context):
    prefix = _turn_prefix(thread, context)
    row = db.execute("""
        SELECT k,value FROM state_meta WHERE ns='host' AND k GLOB ?
        ORDER BY CAST(substr(k,?) AS INTEGER) DESC LIMIT 1
    """, (prefix + "*", len(prefix) + 1)).fetchone()
    if row is None:
        return None
    saved = load_json(row["value"])
    if saved["install_epoch"] != state.generation.install_epoch:
        return None
    phase, _, turn_id = saved["state"].partition(":")
    return (row["k"], int(row["k"].rsplit("/", 1)[1]), phase, turn_id)


def _store_turn(tx, key, phase, turn_id):
    tx.put_meta("host", key, {"v": 1, "install_epoch": tx._state.generation.install_epoch,
                             "state": f"{phase}:{turn_id}", "observed_us": time_ns() // 1000})


def stop_observed(state, thread, context):
    with state.read() as db:
        return db.execute("""
            SELECT 1 FROM call_audit WHERE tool='codex_stop' AND published_seq IS NOT NULL
              AND json_extract(identity_json,'$.host_session')=?
              AND json_extract(identity_json,'$.host_context')=?
              AND json_extract(identity_json,'$.lineage.install_epoch')=? LIMIT 1
        """, (thread, context, state.generation.install_epoch)).fetchone() is not None


def _apply_end(state, tx, boundary):
    thread, context = boundary["thread"], boundary["context"]
    epoch = boundary["install_epoch"]
    if not hook_audit(tx, tool="codex_stop" if boundary["event"] == "Stop" else "codex_interrupt", host="codex",
                      connection=f"hook:{thread}", session=thread, context=context,
                      nonce=f"codex-end:{boundary['nonce']}",
                      lineage={"install_epoch": epoch, "host_turn_id": boundary["turn_id"],
                               "host_sequence": boundary["seq"]}):
        return False
    # A restored witness still proves the historical boundary in its own epoch.
    if epoch != state.generation.install_epoch:
        return False
    turn = _turn(tx._db, state, thread, context)
    if turn is None or callee_thread(tx._db, thread) or turn[1] != boundary["seq"] or turn[3] != boundary["turn_id"]:
        return False
    if turn[2] == "interrupted":
        return False
    phase = "idle" if boundary["event"] == "Stop" else "interrupted"
    if turn[2] != phase:
        _store_turn(tx, turn[0], phase, turn[3])
    return phase == "idle"


def recover_ends(state, *, leased=None):
    # While the publisher holds the file flock only that hook can apply it.
    # A second process after commit sees the original nonce and just unlinks.
    for path, boundary in codex_end.pending(state, leased=leased):
        with state.write() as tx:
            _apply_end(state, tx, boundary)
        codex_end.forget(path)


def hook(state, payload, output):
    thread, turn_id = uuid(payload.get("session_id")), payload.get("turn_id")
    event = payload.get("hook_event_name")
    if (not thread or not isinstance(turn_id, str) or not 0 < len(turn_id) <= 128 or "\0" in turn_id or not is_utf8(turn_id)
            or event not in ("UserPromptSubmit", "Stop", "Interrupt")
            or event == "Stop" and type(payload.get("stop_hook_active")) is not bool):
        return 0
    context = fingerprint(host_context(os.environ))
    with state.read() as db:
        if callee_thread(db, thread):
            return 0
        old = _turn(db, state, thread, context)
    if event == "UserPromptSubmit":
        if old is not None and old[3] == turn_id:
            return 0
        with state.write() as tx:
            current = _turn(tx._db, state, thread, context)
            if callee_thread(tx._db, thread) or current is not None and current[3] == turn_id:
                return 0
            hook_audit(tx, tool="codex_prompt_submit", host="codex", connection=f"hook:{thread}",
                       session=thread, context=context)
            prefix = _turn_prefix(thread, context)
            _store_turn(tx, f"{prefix}{current[1] + 1 if current else 1}", "busy", turn_id)
            if current is not None:
                tx.delete_meta("host", current[0])
        return 0
    if old is None or old[3] != turn_id:
        return 0
    boundary = {"event": event, "turn_id": turn_id, "seq": old[1], "stop_hook_active": payload.get("stop_hook_active")}
    with codex_end.record(state, thread, context, boundary) as path:
        saved = {**boundary, "thread": thread, "context": context, "nonce": path.stem,
                 "install_epoch": state.generation.install_epoch}
        try:
            with state.write() as tx:
                idle = _apply_end(state, tx, saved)
        except (sqlite3.OperationalError, ModeBError) as exc:
            if not (write_busy(exc) or isinstance(exc, ModeBError) and exc.code == "busy"):
                raise
            return 0
        codex_end.forget(path)
        if idle:
            _deliver(state, thread, context, stop_output=output)
    return 0


def _active_key(thread, context):
    return f"active-reminder/{fingerprint([thread, context])}"


def _group(db, state, group_id, thread, context):
    if not isinstance(group_id, str) or len(group_id) != 32 or not all(c in "0123456789abcdef" for c in group_id):
        return None
    saved = read_meta(db, "host", f"notice-group/{group_id}")
    if (saved is not None and saved["install_epoch"] == state.generation.install_epoch
            and (saved["host"], saved["session"], saved["context"]) == ("codex", thread, context)):
        return saved
    return None


def mark_group_read(tx, row, output):
    proof = output.get("delivery_proofs")
    if interaction(row) and isinstance(proof, dict):
        group_id = proof["group_id"]
        group = _group(tx._db, tx._state, group_id, row["session"], row["context"])
        if group is not None:
            observed = group.get("pages", [])
            if row["notification_id"] not in observed:
                tx.put_meta("host", f"notice-group/{group_id}", {**group, "pages": [*observed, row["notification_id"]]})


def _active(db, state, thread, context):
    active = read_meta(db, "host", _active_key(thread, context))
    if active is None or active["install_epoch"] != state.generation.install_epoch:
        return None
    group = _group(db, state, active["group_id"], thread, context)
    if group is not None:
        observed = set(group.get("pages", ()))
        for notice in group["events"]:
            rows = delivery_rows(db, notice=notice)
            if rows and rows[0]["delivery_state"] not in ("consumed", "not_sent", "suppressed") and notice not in observed:
                if not current_event(db, rows[0]):
                    continue
                return group
    return None


def _queued(db, state, thread, context, waiting):
    rows = db.execute("""
        SELECT d.notification_id FROM delivery d JOIN subscription s ON s.id=d.sub AND s.op=d.op
        JOIN call_audit a ON a.invocation_id=s.origin
        JOIN operation o ON o.id=d.op JOIN task t ON t.id=o.task AND t.provider=o.provider
        WHERE s.host='codex' AND s.session=? AND s.context=? AND s.state='active'
          AND json_extract(s.binding,'$.install_epoch')=?
          AND a.published_seq IS NOT NULL AND d.state IN ('pending','not_sent')
        ORDER BY d.id
    """, (thread, context, state.generation.install_epoch))
    pending = []
    for (notice,) in rows:
        matches = delivery_rows(db, notice=notice)
        if matches:
            row = matches[0]
            if row["task_id"] not in waiting and origin_flushed(row) and current_event(db, row):
                pending.append(row)
            if len(pending) == MAX_GROUP:
                break
    return pending


def _proofs_pending(db, state, thread, context):
    frontier = read_meta(db, "host", "read-frontier")
    through = frontier["published_seq"] if frontier and frontier["install_epoch"] == state.generation.install_epoch else 0
    return db.execute("""
        SELECT 1 FROM call_audit WHERE read_candidate=1 AND published_seq>?
          AND json_extract(identity_json,'$.host_session')=?
          AND json_extract(identity_json,'$.host_context')=? LIMIT 1
    """, (through, thread, context)).fetchone() is not None


def _recover_claims(state, thread, context):
    with state.read() as db:
        group = _active(db, state, thread, context)
        if group is None:
            return
        stale = [notice for notice in group["events"] if any(
            row["delivery_state"] == "claimed" for row in delivery_rows(db, notice=notice))]
    with ExitStack() as leases:
        held = {}
        for notice in stale:
            if lease := state.leases.try_acquire("host", f"delivery:{notice}"):
                held[notice] = leases.enter_context(lease)
        if held:
            with state.write() as tx:
                for notice, lease in held.items():
                    if state.notification_store.recover_delivery(tx, notice, lease=lease):
                        hook_audit(tx, tool="codex_notification_recovery", host="codex", connection=f"host:{thread}",
                                   session=thread, context=context, failure="notification_delivery_unconfirmed")


def _eligible(db, state, thread, context):
    from chancery.state.modeb_audit import pending_waits

    turn = _turn(db, state, thread, context)
    waiting, stale = pending_waits(state, db, thread, context)
    if (turn is None or turn[2] != "idle" or _active(db, state, thread, context) is not None
            or callee_thread(db, thread) or _proofs_pending(db, state, thread, context)):
        return [], stale, bool(waiting)
    return _queued(db, state, thread, context, waiting), stale, bool(waiting)


def _deliver(state, thread, context, *, stop_output=None, wire=None):
    from chancery.state.modeb_audit import _verify_reads

    if CODEX_CEILING_BYTES is None or not _verify_reads(state, monotonic() + POLL_SECONDS):
        return True
    _recover_claims(state, thread, context)
    with state.read() as db:
        rows, stale, waiting = _eligible(db, state, thread, context)
    if not (rows or stale):
        return waiting
    with ExitStack() as leases:
        lock = state.leases.try_acquire("host", f"codex-reminder:{fingerprint([thread, context])}")
        if lock is None:
            return True
        leases.enter_context(lock)
        group = uuid4().hex
        claims = []
        store = state.notification_store
        with state.write() as tx:
            rows, stale, waiting = _eligible(tx._db, state, thread, context)
            for key in stale:
                tx.delete_meta("host", key)
            for row in rows:
                notice = row["notification_id"]
                lease = state.leases.try_acquire("host", f"delivery:{notice}")
                if lease is not None:
                    leases.enter_context(lease)
                    recipient = RecipientProof("codex", f"host:{thread}", thread, context)
                    if claim := store.claim_delivery(tx, notice, recipient, lease=lease):
                        claims.append((claim, lease))
            if claims:
                record = {"v": 1, "install_epoch": state.generation.install_epoch, "host": "codex",
                          "session": thread, "context": context,
                          "events": [claim.delivery.notification_id for claim, _ in claims]}
                tx.put_meta("host", f"notice-group/{group}", record)
                tx.put_meta("host", _active_key(thread, context),
                            {"v": 1, "install_epoch": state.generation.install_epoch, "group_id": group})
                hook_audit(tx, tool="codex_notification_claim", host="codex", session=thread, context=context,
                           connection=f"host:{thread}")
        if not claims:
            return waiting
        instruction = "机枢院提醒。请按原提醒读取 wait " + dumps({"notification_id": group, "seconds": 0})
        if stop_output is not None:
            frame = (dumps({"decision": "block", "reason": instruction}) + "\n").encode("utf-8")
            receipt = _write(stop_output, frame)
        else:
            frame = instruction.encode("utf-8")
            result = wire.enqueue(thread, instruction, int((monotonic() + QUEUE_TIMEOUT) * 1e9))
            queued = result["state"] == "queued"
            receipt = DeliveryReceipt(len(frame) if queued else None, len(frame), queued)
        with state.write() as tx:
            for claim, lease in claims:
                store.record_delivery(tx, claim, receipt, lease=lease)
            hook_audit(tx, tool="codex_notification_delivery", host="codex", session=thread, context=context,
                       connection=f"host:{thread}", failure=None if receipt.flushed else "notification_delivery_unconfirmed",
                       receipt=receipt, wire_sha=sha256(frame).hexdigest())
        return True


def _write(stream, frame):
    sent = None
    try:
        written = stream.write(frame)
        if type(written) is int and 0 <= written <= len(frame):
            sent = written
        if sent == len(frame):
            stream.flush()
            return DeliveryReceipt(sent, len(frame), True)
    except (OSError, ValueError):
        pass
    return DeliveryReceipt(sent, len(frame), False, sent == 0)


def read_notice(state, call, group_id, *, offset):
    from chancery.api.stdio import _tool_body

    thread, context = call.host_session, call.host_context
    with state.read() as db:
        group = _group(db, state, group_id, thread, context)
        if group is None or callee_thread(db, thread):
            raise ToolError("binding_mismatch", "Notification does not belong to this Codex thread and wire context.")
        if offset > len(group["events"]):
            raise ToolError("invalid_params", "Notification offset is past the end.")
        rows = []
        for notice in group["events"][offset:]:
            found = delivery_rows(db, notice=notice)
            if (found and valid_subscription(state, found[0]) and
                    (found[0]["host"], found[0]["session"], found[0]["context"]) == ("codex", thread, context)):
                rows.append((found[0], current_event(db, found[0])))
            else:
                rows.append((None, False))
    body = {"notification_id": group_id, "wait_timed_out": False, "pending": [], "processed": [], "unknown": []}
    observations, ids = [], []

    def fits(candidate):
        return CODEX_CEILING_BYTES is not None and len(_tool_body(call.rpc_id, candidate, False)) <= CODEX_CEILING_BYTES

    if not fits(body):
        raise ToolError("notification_frame_budget", "The notification reply does not fit.")
    for index, (row, current) in enumerate(rows, offset):
        bucket = ("unknown" if not current else "processed" if row["delivery_state"] == "consumed"
                  or row["notification_id"] in group.get("pages", ()) else "pending")
        if row is None:
            item = {"reason": "original_delivery_unavailable"}
        else:
            item = item_for(row)
            item["ref"] = {key: item[key] for key in ("task_id", "operation_id", "turn_id")}
            if not current:
                item.pop("request_id", None)
                item["reason"] = "original_revision_superseded"
        candidate = {**body, bucket: [*body[bucket], item]}
        if index + 1 < len(group["events"]):
            candidate["next_read"] = render.notification_entry(group_id)
            candidate["next_read"]["arguments"]["notification_offset"] = index + 1
        else:
            candidate.pop("next_read", None)
        if not fits(candidate):
            if index == offset:
                raise ToolError("notification_frame_budget", "The original notification event does not fit.")
            break
        body = candidate
        if bucket == "pending":
            observations.append((row["ticket"], row["event_key"], row["revision"]))
            ids.append(row["notification_id"])
    call.codex_events = observations
    if ids:
        call.notice_group = {"group_id": group_id, "ids": ids}
    return body


class Observer:
    def __init__(self, state, settings, *, notify=True):
        self.state = state
        self.wire = Wire(settings) if notify else None
        self.context = fingerprint(self.wire.context) if self.wire is not None else None
        self._stop, self._wake = Event(), Event()
        self._worker = Thread(target=self._run, name="modeb-codex-reminders", daemon=True)
        self._unsubscribe = None

    def start(self):
        self._unsubscribe = self.state.changes.subscribe(self._wake.set, host=True)
        self._worker.start()

    def stop(self):
        self._stop.set()
        self._wake.set()
        if self._unsubscribe is not None:
            self._unsubscribe()
        if self._worker.ident is not None:
            self._worker.join(5)

    def _run(self):
        from chancery.state.modeb_audit import _verify_reads

        while not self._stop.is_set():
            self._wake.clear()
            leased = []
            retry = False
            try:
                recover_ends(self.state, leased=leased)
                if self.wire is None:
                    self._wake.wait(POLL_SECONDS if leased else None)
                    continue
                retry = not _verify_reads(self.state, monotonic() + POLL_SECONDS)
                with self.state.read() as db:
                    threads = [row[0] for row in db.execute("""
                        SELECT session FROM subscription WHERE host='codex' AND context=?1
                        AND state='active' AND session IS NOT NULL
                        UNION
                        SELECT json_extract(value,'$.session') FROM state_meta
                        WHERE ns='host' AND k LIKE 'wait/%' AND json_extract(value,'$.context')=?1
                    """, (self.context,))]
                for thread in threads:
                    if self._stop.is_set():
                        return
                    retry |= _deliver(self.state, thread, self.context, wire=self.wire)
            except STORE_ERRORS:
                retry = True
            self._wake.wait(POLL_SECONDS if retry or leased else None)
