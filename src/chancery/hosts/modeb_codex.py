"""Codex hook boundaries, grouped reminders and original-notification reads."""

from contextlib import ExitStack
from hashlib import sha256
import logging
import os
from pathlib import Path
import sqlite3
import sys
from threading import Event, Thread
from time import monotonic, time_ns
from uuid import uuid4

from chancery.common import ToolError, dumps, fingerprint, is_utf8
from chancery.native.env import is_callee_subprocess
from chancery.release import stable_entry
from chancery.state import StateError, is_maintenance_pending_error, is_terminal_state_error
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import DeliveryReceipt, ModeBError, RecipientProof
from chancery.tasks.delegation_state import record_user_interaction
from . import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT, codex_end, render, retry_busy, wake_plan, write_busy
from .codex_wait import uuid
from .codex_wire import QUEUE_TIMEOUT, Wire, host_context
from .modeb import (
    current_event, delivery_rows, hook_audit, interaction, item_for, origin_flushed,
    recipient_alert, suppress_duplicate_completion, valid_subscription,
)

POLL_SECONDS = .15
MAINTENANCE_POLL_SECONDS = 2.0
MAX_GROUP = 32
STORE_ERRORS = (OSError, sqlite3.Error, RuntimeError)
_LOG = logging.getLogger(__name__)
PROMPT_WRITE_SECONDS = 4
UNBOUND_PROMPT_SECONDS = .2
QUEUE_PREFIX = "机枢院提醒 ["
QUEUE_GRACE_NS = (QUEUE_TIMEOUT + 1) * 1_000_000_000


def callee_thread(db, thread):
    return db.execute("""
        SELECT 1 FROM task t JOIN operation o ON o.task=t.id AND o.is_current=1
        WHERE t.provider='codex' AND json_extract(t.session_scope,'$[2]')=?
          AND coalesce(json_extract(o.facts,'$.delegation.state'),'active') <> 'taken_over' LIMIT 1
    """, (thread,)).fetchone() is not None


def _turn_prefix(thread, context):
    return f"turn/{thread}/{context}/"


def _reminder_lease(thread, context):
    return f"codex-reminder:{fingerprint([thread, context])}"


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


def _stop_observation(state, context):
    try:
        entry = (stable_entry() or Path(sys.argv[0])).resolve(strict=True)
        identity = entry.stat()
    except (OSError, RuntimeError):
        return None
    return "codex-stop-observed:" + fingerprint(
        [state.generation.install_epoch, context, str(entry), identity.st_dev, identity.st_ino],
    )


def stop_observed(state, context):
    nonce = _stop_observation(state, context)
    with state.read() as db:
        return db.execute("""
            SELECT 1 FROM call_audit WHERE invocation_id=? AND tool='codex_stop_observed'
              AND published_seq IS NOT NULL
        """, (nonce,)).fetchone() is not None


def _record_stop_observation(state, thread, context):
    nonce = _stop_observation(state, context)
    if nonce is None or stop_observed(state, context):
        return
    try:
        with state.write(timeout=READ_WRITE_TIMEOUT, notify=False) as tx:
            hook_audit(tx, tool="codex_stop_observed", host="codex", connection=f"hook:{thread}",
                       session=thread, context=context, nonce=nonce)
    except (sqlite3.OperationalError, ModeBError) as exc:
        if not (exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc)):
            raise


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
    if turn[2] == "idle" and boundary["event"] == "Stop":
        return False
    if turn[2] == "continuing" and boundary["event"] == "Stop" and not boundary["stop_hook_active"]:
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
        callee = callee_thread(db, thread)
        if callee and (event != "UserPromptSubmit" or is_callee_subprocess()):
            return 0
        old = _turn(db, state, thread, context)
        subscribed = db.execute("""
            SELECT 1 FROM subscription WHERE host='codex' AND session=? AND context=? AND state='active' LIMIT 1
        """, (thread, context)).fetchone() is not None
    if event == "Stop":
        _record_stop_observation(state, thread, context)
    if event == "UserPromptSubmit":
        if not callee and old is not None and old[3] == turn_id:
            return 0
        deadline = monotonic() + (PROMPT_WRITE_SECONDS if subscribed or callee else UNBOUND_PROMPT_SECONDS)

        def register():
            with state.write(timeout=min(READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))) as tx:
                current = _turn(tx._db, state, thread, context)
                if callee_thread(tx._db, thread):
                    if not is_callee_subprocess():
                        record_user_interaction(tx, thread, turn_id,
                                                explicit_takeover=payload.get("explicit_takeover") is True)
                    return
                if current is not None and current[3] == turn_id:
                    return
                hook_audit(tx, tool="codex_prompt_submit", host="codex", connection=f"hook:{thread}",
                           session=thread, context=context, lineage={"host_turn_id": turn_id})
                prefix = _turn_prefix(thread, context)
                _store_turn(tx, f"{prefix}{current[1] + 1 if current else 1}", "busy", turn_id)
                if current is not None:
                    tx.delete_meta("host", current[0])
                marker = payload.get("prompt")
                if isinstance(marker, str) and marker.startswith(QUEUE_PREFIX):
                    group_id, _, _ = marker[len(QUEUE_PREFIX):].partition("]")
                    if (marker == _queue_marker(group_id) and _group(tx._db, state, group_id, thread, context)
                            and hook_audit(tx, tool="codex_prompt_group", host="codex", connection=f"hook:{thread}",
                                           session=thread, context=context, nonce=f"codex-prompt-group:{group_id}",
                                           lineage={"host_turn_id": turn_id})):
                        return group_id

        group_id = retry_busy(register, deadline)
        if group_id is not None and CODEX_CEILING_BYTES is not None:
            _emit_prompt_group(state, output, group_id, thread, context)
        return 0
    if old is None:
        return 0
    if old[3] != turn_id:
        if old[2] in ("idle", "interrupted"):
            with state.write(timeout=READ_WRITE_TIMEOUT) as tx:
                if _turn(tx._db, state, thread, context) == old and not tx._db.execute("""
                    SELECT 1 FROM call_audit WHERE tool='codex_prompt_submit'
                      AND json_extract(identity_json,'$.host_session')=?
                      AND json_extract(identity_json,'$.host_context')=?
                      AND json_extract(identity_json,'$.lineage.host_turn_id')=?
                      AND json_extract(identity_json,'$.lineage.install_epoch')=? LIMIT 1
                """, (thread, context, turn_id, state.generation.install_epoch)).fetchone():
                    _store_turn(tx, f"{_turn_prefix(thread, context)}{old[1] + 1}", "unpaired", turn_id)
                    tx.delete_meta("host", old[0])
        return 0
    boundary = {"event": event, "turn_id": turn_id, "seq": old[1], "stop_hook_active": payload.get("stop_hook_active")}
    with codex_end.record(state, thread, context, boundary) as path, ExitStack() as held:
        delivery_lock = None
        if event == "Stop" and (lock := state.leases.try_acquire("host", _reminder_lease(thread, context))):
            delivery_lock = held.enter_context(lock)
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
        if idle and delivery_lock is not None:
            _deliver(state, thread, context, stop_output=output, delivery_lock=delivery_lock)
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


def _queue_marker(group_id):
    return f"{QUEUE_PREFIX}{group_id}]。事件入口 wait " + dumps({"notification_id": group_id, "seconds": 0})


def _prompt_context(group_id, items, quota_alert=None):
    body = {"source": "机枢院提醒", "notification_id": group_id,
            "read": render.notification_entry(group_id), "events": []}

    def encode(value):
        return render.json_line({"hookSpecificOutput": {
            "hookEventName": "UserPromptSubmit", "additionalContext": dumps(value),
        }})

    body["details_truncated"] = True
    shown = []
    for index, item in enumerate(items):
        last = index + 1 == len(items)
        if last:
            body.pop("details_truncated")

        def fits(candidate):
            return len(encode({**body, "events": [*body["events"], candidate]})) <= CODEX_CEILING_BYTES

        try:
            event, cropped = render.notification_body(item, fits=fits)
        except render.NotificationBudgetError:
            body["details_truncated"] = True
            break
        body["events"].append(event)
        if not cropped:
            shown.append(index)
    body = render.fit_quota_alert(body, quota_alert, lambda value: len(encode(value)) <= CODEX_CEILING_BYTES)
    frame = encode(body)
    if len(frame) > CODEX_CEILING_BYTES:
        raise render.NotificationBudgetError()
    return frame, tuple(shown)


def _emit_prompt_group(state, output, group_id, thread, context):
    with state.read() as db:
        group = _group(db, state, group_id, thread, context)
        if group is None or callee_thread(db, thread):
            return
        presented = []
        for notice in group["events"]:
            rows = delivery_rows(db, notice=notice)
            if (rows and (row := rows[0])["session"] == thread and row["context"] == context
                    and row["host"] == "codex" and current_event(db, row) and valid_subscription(state, row)
                    and origin_flushed(row) and row["delivery_state"] not in ("consumed", "suppressed")):
                presented.append((row, item_for(row)))
    if not presented:
        return
    alert = recipient_alert(state, [row for row, _ in presented])
    frame, shown = _prompt_context(group_id, [item for _, item in presented], alert)
    receipt = _write(output, frame)
    invocation = uuid4().hex
    connection = f"hook:{thread}"
    with state.write() as tx:
        observations = []
        observed_interactions = []
        if receipt.flushed and _group(tx._db, state, group_id, thread, context) and not callee_thread(tx._db, thread):
            for index in shown:
                original, item = presented[index]
                matching = delivery_rows(tx._db, notice=original["notification_id"])
                if (not matching or not valid_subscription(state, matching[0]) or not current_event(tx._db, matching[0])
                        or item_for(matching[0]) != item or matching[0]["delivery_state"] in ("consumed", "suppressed")):
                    continue
                if interaction(original):
                    observed_interactions.append(original["notification_id"])
                else:
                    observations.append(original)
        hook_audit(tx, tool="codex_prompt_group_delivery", host="codex", connection=connection, nonce=invocation,
                   session=thread, context=context, lineage={"group_id": group_id}, receipt=receipt,
                   observations=[(row["ticket"], row["event_key"], row["revision"]) for row in observations],
                   wire_sha=sha256(frame).hexdigest(), failure=None if receipt.flushed else "notification_delivery_unconfirmed")
        recipient = RecipientProof("codex", connection, thread, context)
        for row in observations:
            state.notification_store.consume(tx, row["notification_id"], recipient, invocation_id=invocation)
        for notice in observed_interactions:
            row, = delivery_rows(tx._db, notice=notice)
            mark_group_read(tx, row, {"delivery_proofs": {"group_id": group_id}})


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
    group_id, group = _active_group(db, state, thread, context)
    if group is not None:
        slot = _queue_slot(db, state, group_id, thread, context)
        if slot is not None:
            return group if slot[0] else None
        observed = set(group.get("pages", ()))
        for notice in group["events"]:
            rows = delivery_rows(db, notice=notice)
            if rows and rows[0]["delivery_state"] not in ("consumed", "not_sent", "suppressed") and notice not in observed:
                if not current_event(db, rows[0]):
                    continue
                return group
    return None


def _active_group(db, state, thread, context):
    active = read_meta(db, "host", _active_key(thread, context))
    if active is None or active["install_epoch"] != state.generation.install_epoch:
        return None, None
    group_id = active["group_id"]
    return group_id, _group(db, state, group_id, thread, context)


def _queue_slot(db, state, group_id, thread, context):
    """Hold one queue wake across readback until a marker or a later normal turn proves succession."""
    claim = db.execute("""
        SELECT json_extract(identity_json,'$.lineage.host_sequence'),json_extract(timing_json,'$.received_ns')
        FROM call_audit WHERE tool='codex_notification_claim'
        AND json_extract(identity_json,'$.lineage.group_id')=?
        AND json_extract(identity_json,'$.lineage.source')='queue'
    """, (group_id,)).fetchone()
    if claim is None:
        return None
    if db.execute("SELECT 1 FROM call_audit WHERE invocation_id IN (?,?)",
                  (f"codex-prompt-group:{group_id}", f"codex-slot-release:{group_id}")).fetchone():
        return False, False
    seq, started = claim
    turn = _turn(db, state, thread, context)
    advanced = turn is not None and turn[1] > seq and turn[2] in ("idle", "continuing")
    due = time_ns() >= started + QUEUE_GRACE_NS
    return not (advanced and due), advanced and not due


def _reply_confirmation(db, row, *, published):
    if not interaction(row) or not row["active"] or row["terminal_kind"] is not None:
        return None
    facts = load_json(row["event_facts"])
    proof = db.execute("""
        SELECT a.action_id,a.attempt,a.receipt,c.invocation_id,c.connection_id,c.published_seq,c.output_json,r.generation
        FROM interaction r JOIN action a ON a.interaction=r.id AND a.op=r.op
        JOIN call_audit c ON c.invocation_id=json_extract(a.intent,'$.invocation_id') AND c.op=r.op
        WHERE r.op=? AND r.part='request' AND r.request_id=? AND r.generation=?
          AND a.kind='reply' AND a.phase='sent' AND c.tool='respond'
          AND json_extract(c.identity_json,'$.host')='codex'
          AND json_extract(c.identity_json,'$.host_session')=?
          AND json_extract(c.identity_json,'$.host_context')=?
        ORDER BY a.attempt DESC LIMIT 1
    """, (row["op"], facts.get("request_id"), facts.get("generation", row["revision"]),
          row["session"], row["context"])).fetchone()
    if proof is None or (proof["published_seq"] is not None) != published:
        return None
    from chancery.state.modeb_store import action_attempts

    attempts = action_attempts(proof["receipt"])
    if not attempts or attempts[-1].get("native_confirmed") is not False:
        return None
    evidence = {"source": "codex_respond", "invocation_id": proof["invocation_id"],
                "connection_id": proof["connection_id"], "action_id": proof["action_id"],
                "attempt_no": proof["attempt"], "generation": proof["generation"]}
    if published:
        from chancery.state.modeb_audit import _full_write

        output = load_json(proof["output_json"])
        if not _full_write(output, CODEX_CEILING_BYTES):
            return None
        evidence["frame_bytes"] = output["frame_bytes"]
    return evidence


def _queued(db, state, thread, context, waiting, *, synchronous=False):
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
    final_tickets = set()
    for (notice,) in rows:
        matches = delivery_rows(db, notice=notice)
        if matches:
            row = matches[0]
            same_turn_reply = synchronous and row["task_id"] in waiting and _reply_confirmation(db, row, published=False)
            if (synchronous or row["task_id"] not in waiting) and origin_flushed(row) and (
                current_event(db, row) or same_turn_reply
            ):
                item = item_for(row)
                if item["event"] == "completed" and item["final"]:
                    if row["ticket"] in final_tickets:
                        continue
                    final_tickets.add(row["ticket"])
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
        _, group = _active_group(db, state, thread, context)
        if group is None:
            return False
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
        return len(held) != len(stale)


def _eligible(db, state, thread, context, *, synchronous=False):
    from chancery.state.modeb_audit import pending_waits

    turn = _turn(db, state, thread, context)
    waiting, stale = pending_waits(state, db, thread, context)
    if (turn is None or turn[2] != "idle" or _active(db, state, thread, context) is not None
            or callee_thread(db, thread) or not synchronous and _proofs_pending(db, state, thread, context)):
        return [], stale, bool(waiting)
    return _queued(db, state, thread, context, waiting, synchronous=synchronous), stale, bool(waiting)


def _deliver(state, thread, context, *, stop_output=None, wire=None, delivery_lock=None):
    from chancery.state.modeb_audit import READ_BATCH, _verify_reads

    if CODEX_CEILING_BYTES is None or not _verify_reads(state, monotonic() + POLL_SECONDS):
        return True
    with state.read() as db:
        tickets = [row[0] for row in db.execute("""
            SELECT s.ticket FROM subscription s JOIN operation o ON o.id=s.op
            WHERE s.host='codex' AND s.context=? AND s.session=? AND s.state='active' AND o.active=1
        """, (context, thread))]
    for ticket in tickets:
        wake_plan.refresh_progress(state, ticket)
    waiting_for_receipt = _recover_claims(state, thread, context)
    with state.read() as db:
        rows, stale, waiting = _eligible(db, state, thread, context, synchronous=stop_output is not None)
        active_id, _ = _active_group(db, state, thread, context)
        slot = _queue_slot(db, state, active_id, thread, context) if active_id is not None else None
    if not (rows or stale):
        return waiting or waiting_for_receipt or (slot is not None and slot[1])
    with ExitStack() as leases:
        queue_lock = None
        if delivery_lock is None:
            lock = state.leases.try_acquire("host", _reminder_lease(thread, context))
            if lock is None:
                return True
            queue_lock = leases.enter_context(lock)
        group = uuid4().hex
        claims = []
        claimed_rows = []
        alert = recipient_alert(state, rows) if stop_output is not None else None
        store = state.notification_store
        with state.write() as tx:
            rows, stale, waiting = _eligible(tx._db, state, thread, context, synchronous=stop_output is not None)
            previous_id, _ = _active_group(tx._db, state, thread, context)
            previous_slot = _queue_slot(tx._db, state, previous_id, thread, context) if previous_id is not None else None
            for key in stale[:READ_BATCH]:
                tx.delete_meta("host", key)
            for row in rows:
                notice = row["notification_id"]
                lease = state.leases.try_acquire("host", f"delivery:{notice}")
                if lease is not None:
                    leases.enter_context(lease)
                    recipient = RecipientProof("codex", f"host:{thread}", thread, context)
                    if claim := store.claim_delivery(tx, notice, recipient, lease=lease):
                        claims.append((claim, lease))
                        claimed_rows.append(row)
                        item = item_for(row)
                        if item["event"] == "completed" and item["final"]:
                            suppress_duplicate_completion(tx._db, row)
            if claims:
                active_turn = _turn(tx._db, state, thread, context)
                if (previous_slot is not None and not previous_slot[0]
                        and tx._db.execute("SELECT 1 FROM call_audit WHERE invocation_id=?",
                                           (f"codex-prompt-group:{previous_id}",)).fetchone() is None):
                    hook_audit(tx, tool="codex_notification_slot_release", host="codex", session=thread, context=context,
                               connection=f"host:{thread}", nonce=f"codex-slot-release:{previous_id}",
                               lineage={"group_id": previous_id, "reason": "later_normal_turn_and_cli_grace_elapsed"})
                record = {"v": 1, "install_epoch": state.generation.install_epoch, "host": "codex",
                          "session": thread, "context": context,
                          "events": [claim.delivery.notification_id for claim, _ in claims]}
                tx.put_meta("host", f"notice-group/{group}", record)
                tx.put_meta("host", _active_key(thread, context),
                            {"v": 1, "install_epoch": state.generation.install_epoch, "group_id": group})
                hook_audit(tx, tool="codex_notification_claim", host="codex", session=thread, context=context,
                           connection=f"host:{thread}", lineage={"group_id": group, "host_sequence": active_turn[1],
                                                                 "host_turn_id": active_turn[3],
                                                                 "source": "stop" if stop_output is not None else "queue"})
        if not claims:
            return waiting or len(stale) > READ_BATCH
        instruction = _queue_marker(group)
        failure = None
        queue_receipt = None
        lineage = {"group_id": group, "source": "stop" if stop_output is not None else "queue"}
        if stop_output is not None:
            body = {"decision": "block", "reason": instruction}
            if alert and CODEX_CEILING_BYTES is not None and recipient_alert(state, claimed_rows) == alert:
                body = render.fit_quota_alert(body, alert,
                                              lambda value: len(render.json_line(value)) <= CODEX_CEILING_BYTES)
            frame = render.json_line(body)
            receipt = _write(stop_output, frame)
            if not receipt.flushed:
                failure = "stop_output_failed"
        else:
            frame = instruction.encode("utf-8")
            send_deadline = int((monotonic() + QUEUE_TIMEOUT) * 1e9)
            if queue_lock is not None:
                queue_lock.release()
            result = _enqueue_group(state, wire, thread, context, group, instruction, send_deadline)
            queue_receipt = {key: result[key] for key in ("queue_message_id", "returncode", "stdout", "stdout_truncated")
                             if key in result}
            queued = result["state"] == "queued"
            not_sent = result["state"] == "not_sent"
            receipt = DeliveryReceipt(len(frame) if queued else 0 if not_sent else None, len(frame), queued, not_sent)
            if queued:
                lineage["queue_message_id"] = result["queue_message_id"]
            else:
                failure = result.get("reason", "queue_send_unconfirmed")
        with state.write() as tx:
            for claim, lease in claims:
                store.record_delivery(tx, claim, receipt, lease=lease)
            hook_audit(tx, tool="codex_notification_delivery", host="codex", session=thread, context=context,
                       connection=f"host:{thread}", failure=failure,
                       receipt=receipt, wire_sha=sha256(frame).hexdigest(),
                       lineage=lineage, queue_receipt=queue_receipt)
            if stop_output is not None and receipt.flushed and _turn(tx._db, state, thread, context) == active_turn:
                _store_turn(tx, active_turn[0], "continuing", active_turn[3])
        return True


def _enqueue_group(state, wire, thread, context, group, instruction, deadline_ns):
    with state.read() as db:
        active_id, _ = _active_group(db, state, thread, context)
        if active_id != group or db.execute("SELECT 1 FROM call_audit WHERE invocation_id=?",
                                            (f"codex-slot-release:{group}",)).fetchone():
            return {"state": "not_sent", "reason": "queue_send_deadline_elapsed"}
        started, = db.execute("""
            SELECT json_extract(timing_json,'$.received_ns') FROM call_audit
            WHERE tool='codex_notification_claim' AND json_extract(identity_json,'$.lineage.group_id')=?
        """, (group,)).fetchone()
        if time_ns() >= started + QUEUE_TIMEOUT * 1_000_000_000:
            return {"state": "not_sent", "reason": "queue_send_deadline_elapsed"}
    return wire.enqueue(thread, instruction, deadline_ns)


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


def _group_delivery(db, group_id):
    return db.execute("""
        SELECT json_extract(identity_json,'$.lineage.source') AS source,output_json,
               json_extract(identity_json,'$.lineage.queue_message_id') AS queue_message_id FROM call_audit
        WHERE tool='codex_notification_delivery' AND json_extract(identity_json,'$.lineage.group_id')=?
        ORDER BY published_seq DESC LIMIT 1
    """, (group_id,)).fetchone()


def _group_status(db, group_id):
    body = {}
    delivery = _group_delivery(db, group_id)
    release = db.execute("""
        SELECT json_extract(identity_json,'$.lineage.reason') FROM call_audit WHERE invocation_id=?
    """, (f"codex-slot-release:{group_id}",)).fetchone()
    claim = db.execute("""
        SELECT json_extract(identity_json,'$.lineage.source') FROM call_audit WHERE tool='codex_notification_claim'
        AND json_extract(identity_json,'$.lineage.group_id')=?
    """, (group_id,)).fetchone()
    marker = db.execute("""
        SELECT json_extract(identity_json,'$.lineage.host_turn_id') FROM call_audit WHERE invocation_id=?
    """, (f"codex-prompt-group:{group_id}",)).fetchone()
    if delivery is not None:
        source = delivery["source"]
        wire = load_json(delivery["output_json"])
        body.update(source=source, fallback="wait")
        if wire.get("flushed"):
            body.update(delivery_state="stop_output" if source == "stop" else "queued")
        else:
            body.update(delivery_state="unknown", reason=wire.get("code", "queue_send_unconfirmed"))
        if source == "stop":
            body.update(host_adoption="unknown")
        else:
            body["queue_message_id"] = delivery["queue_message_id"]
    elif claim is not None:
        source = claim[0]
        reason = "stop_output_unconfirmed" if source == "stop" else "queue_send_unconfirmed"
        body.update(source=source, delivery_state="unknown", reason=reason, queue_message_id=None, fallback="wait")
        if source == "stop":
            body["host_adoption"] = "unknown"
    if release is not None:
        body.update(possible_overlap=True, release_reason=release[0])
    if marker is not None and marker[0] is not None:
        body.update(delivery_state="prompt_seen", prompt_seen_turn_id=marker[0])
    return body


def completion_status(state, operation, thread, context):
    with state.read() as db:
        if callee_thread(db, thread):
            return None
        sub = db.execute("""
            SELECT s.id FROM subscription s JOIN operation o ON o.id=s.op
            WHERE o.operation_id=? AND s.host='codex' AND s.session=? AND s.context=?
              AND json_extract(s.binding,'$.install_epoch')=?
        """, (operation, thread, context, state.generation.install_epoch)).fetchone()
        if sub is None:
            return None
        group = db.execute("""
            SELECT substr(m.k,14)
            FROM state_meta m JOIN json_each(m.value,'$.events') members
            JOIN delivery d ON d.notification_id=members.value
            WHERE m.ns='host' AND m.k GLOB 'notice-group/*' AND d.sub=?
              AND json_extract(m.value,'$.install_epoch')=?
              AND json_extract(m.value,'$.session')=? AND json_extract(m.value,'$.context')=?
            ORDER BY d.id DESC LIMIT 1
        """, (sub[0], state.generation.install_epoch, thread, context)).fetchone()
        if group is not None:
            status = _group_status(db, group[0])
            if phase := status.pop("delivery_state", None):
                reason = {"queued": "queue_cli_receipt", "stop_output": "stop_stdout_written",
                          "prompt_seen": "queue_prompt_seen"}.get(phase)
                if reason is not None:
                    status.setdefault("reason", reason)
                return {**status, "state": phase, "notification_id": group[0]}
        turn = _turn(db, state, thread, context)
    reason, phase = {
        None: ("hook_turn_unobserved", "fallback_wait"),
        "unpaired": ("hook_turn_start_unobserved", "unknown"),
        "interrupted": ("hook_turn_interrupted", "fallback_wait"),
        "idle": ("pending_event", "registered"),
    }.get(turn[2] if turn else None, ("awaiting_turn_completion", "unknown"))
    return {"state": phase, "reason": reason, "fallback": "wait"}


def read_notice(state, call, group_id, *, offset, settings=None):
    from chancery.api.stdio import _tool_body
    from chancery.state.modeb_audit import READ_BATCH, _proof_rows, _read_audits

    thread, context = call.host_session, call.host_context
    with state.read() as db:
        group = _group(db, state, group_id, thread, context)
        if group is None or callee_thread(db, thread):
            raise ToolError("binding_mismatch", "Notification does not belong to this Codex thread and wire context.")
        if offset > len(group["events"]):
            raise ToolError("invalid_params", "Notification offset is past the end.")
        status = _group_status(db, group_id)
        group_notices = set(group["events"][offset:])
        read_proofs = {}
        for published in _read_audits(db, state.generation.install_epoch, limit=READ_BATCH):
            for delivered, recipient, receipt in _proof_rows(db, state, published):
                notice = delivered["notification_id"]
                if notice in group_notices and recipient.session == thread and not interaction(delivered):
                    read_proofs.setdefault(notice, {
                        "v": 1, "invocation_id": published["invocation_id"], "frame_bytes": receipt["frame_bytes"],
                    })
        rows = []
        for notice in group["events"][offset:]:
            found = delivery_rows(db, notice=notice)
            if (found and valid_subscription(state, found[0]) and
                    (found[0]["host"], found[0]["session"], found[0]["context"]) == ("codex", thread, context)):
                rows.append((found[0], current_event(db, found[0]), _reply_confirmation(db, found[0], published=True)))
            else:
                rows.append((None, False, None))
    body = {"notification_id": group_id, "wait_timed_out": False, "pending": [], "processed": [], "unknown": [], **status}
    observations, ids = [], []

    def fits(candidate):
        return CODEX_CEILING_BYTES is not None and len(_tool_body(call.rpc_id, candidate, False)) <= CODEX_CEILING_BYTES

    if not fits(body):
        raise ToolError("notification_frame_budget", "The notification reply does not fit.")
    for index, (row, current, reply_basis) in enumerate(rows, offset):
        bucket = ("confirmation_pending" if reply_basis is not None else "unknown" if not current
                  else "processed" if row["delivery_state"] == "consumed"
                  or row["notification_id"] in group.get("pages", ())
                  or row["notification_id"] in read_proofs else "pending")
        if row is None:
            item = {"reason": "original_delivery_unavailable"}
        else:
            item = item_for(row)
            item["ref"] = {key: item[key] for key in ("task_id", "operation_id", "turn_id")}
            if "label" in item:
                item["label"] = render.untrusted_excerpt(item["label"], limit=40)
            if row["delivery_state"] == "consumed" and row["consumption"] is not None:
                item["processing_basis"] = load_json(row["consumption"])
            elif proof := read_proofs.get(row["notification_id"]):
                item["processing_basis"] = proof
            if reply_basis is not None:
                item.update(reason="reply_written_native_confirmation_pending", reply_basis=reply_basis)
            elif not current:
                item.pop("request_id", None)
                item["reason"] = "original_revision_superseded"
        candidate = dict(body)
        if index + 1 < len(group["events"]):
            candidate["next_read"] = render.notification_entry(group_id)
            candidate["next_read"]["arguments"]["notification_offset"] = index + 1
        else:
            candidate.pop("next_read", None)
        def page(entry):
            return {**candidate, bucket: [*body.get(bucket, ()), entry]}

        if not fits(page(item)):
            if index != offset:
                break
            cropped = {key: value for key, value in item.items() if key != "label"}
            cropped["details_truncated"] = True
            if "label" in item and fits(page(cropped)):
                item = cropped
            else:
                try:
                    item, _ = render.notification_body(item, fits=lambda entry: fits(page(entry)))
                except (KeyError, render.NotificationBudgetError) as exc:
                    raise ToolError("notification_frame_budget", "The original notification event does not fit.") from exc
                cropped = {**item, "details_truncated": True}
                if fits(page(cropped)):
                    item = cropped
        candidate = page(item)
        body = candidate
        if bucket == "pending":
            observations.append((row["ticket"], row["event_key"], row["revision"]))
            ids.append(row["notification_id"])
    call.codex_events = observations
    if ids:
        call.notice_group = {"group_id": group_id, "ids": ids}
    alert = recipient_alert(state, [row for row, _, _ in rows if row is not None], settings)
    return render.fit_quota_alert(body, alert, fits)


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
        try:
            self._worker.start()
        except BaseException:
            self._unsubscribe()
            self._unsubscribe = None
            raise

    def stop(self):
        self._stop.set()
        self._wake.set()
        if self._worker.ident is not None:
            self._worker.join(5)
        if self._unsubscribe is not None:
            unsubscribe, self._unsubscribe = self._unsubscribe, None
            unsubscribe()

    def _run(self):
        from chancery.state.modeb_audit import _verify_reads

        while not self._stop.is_set():
            self._wake.clear()
            leased = []
            retry = False
            progress_delay = None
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
                    active_tickets = [row[0] for row in db.execute("""
                        SELECT s.ticket FROM subscription s JOIN operation o ON o.id=s.op
                        WHERE s.host='codex' AND s.context=? AND s.state='active' AND o.active=1
                    """, (self.context,))]
                for thread in threads:
                    if self._stop.is_set():
                        return
                    retry |= _deliver(self.state, thread, self.context, wire=self.wire)
                if active_tickets:
                    progress_delay = wake_plan.next_progress_delay(self.state, active_tickets)
            except StateError as exc:
                if is_terminal_state_error(exc):
                    _LOG.warning("Stopping Codex reminder observer after terminal state change: %s", exc)
                    return
                if is_maintenance_pending_error(exc):
                    self._wake.wait(MAINTENANCE_POLL_SECONDS)
                    continue
                retry = True
            except STORE_ERRORS:
                retry = True
            delays = [delay for delay in (POLL_SECONDS if retry or leased else None, progress_delay) if delay is not None]
            self._wake.wait(min(delays) if delays else None)
