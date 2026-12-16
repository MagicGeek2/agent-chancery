"""Claude proves a Mode B read using the response text actually delivered to the hook."""

from contextlib import ExitStack
from dataclasses import asdict
import sqlite3
from threading import Event
from time import monotonic, sleep, time_ns

from chancery.api.caller_sessions import HOOK_OBSERVATION_AGE, claude_session_id
from chancery.api.receipts import matches_frame
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import DeliveryReceipt, ModeBError, RecipientProof, read_claim_matches
from . import claude, events, render, wake_plan, write_busy
from .modeb import (
    claude_hook_key, delivery_rows, hook_audit, interaction, item_for, origin_flushed, scope, subscription,
    valid_subscription,
)
from .modeb_watch import _record_watch, _rows, deliver_one


_REVIEW_WAIT_SECONDS = .30


def _review_unpublished(state, event):
    if not interaction(event):
        return False
    facts = load_json(event["event_facts"])
    if event["request_kind"] != "permission":
        return False
    with state.read() as db:
        return db.execute("""
            SELECT 1 FROM interaction i WHERE i.op=? AND i.request_id=? AND i.part='snapshot' AND i.generation=?
        """, (event["op"], facts["request_id"], facts["generation"])).fetchone() is None


def _pre_tool(state, payload, service, deadline):
    if (target := claude._identity_target(payload, service)) is None:
        return
    tool, session = target
    session = claude_session_id(session)
    if session is None:
        return
    key = claude_hook_key(tool, payload["tool_use_id"])
    now = time_ns() // 1000
    epoch = state.generation.install_epoch
    with state.write(timeout=min(claude.READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))) as tx:
        old = read_meta(tx._db, "caller", key)
        cutoff = now - int(HOOK_OBSERVATION_AGE.total_seconds() * 1_000_000)
        if old and old["install_epoch"] == epoch and old.get("observed_us", 0) >= cutoff:
            return
        for (expired,) in tx._db.execute("""
            SELECT k FROM state_meta WHERE ns='caller' AND k LIKE 'hook/%'
            AND json_extract(value,'$.observed_us')<? ORDER BY k LIMIT 64
        """, (cutoff,)).fetchall():
            tx.delete_meta("caller", expired)
        hook_audit(tx, tool="claude_pre_tool", host="claude", connection=f"hook:{session}", session=session)
        tx.put_meta("caller", key, {"v": 1, "install_epoch": epoch, "host": "claude",
                                    "session": session, "observed_us": now})


def _verified(db, state, payload, parsed, *, arm=False):
    from chancery.state.modeb_audit import _full_write

    tool, body, wake, digest = parsed
    session = claude_session_id(payload.get("session_id"))
    row = db.execute("SELECT * FROM call_audit WHERE invocation_id=? AND tool=?",
                     (wake["invocation_id"], tool)).fetchone()
    sub = subscription(db, wake["ticket"])
    if (row is None or row["published_seq"] is None or session is None or sub is None
            or sub["host"] != "claude" or sub["level"] != "session" or sub["session"] != session
            or not valid_subscription(state, sub) or not origin_flushed(sub) or row["op"] not in (None, sub["op"])
            or events.ref(wake) != events.ref(body) or scope(sub).operation_id != body.get("operation_id")
            or scope(sub).task_id != body.get("task_id")
            or scope(sub).turn_id != body.get("turn_id") and not (arm and body.get("turn_id") is None)):
        return None
    identity, output = load_json(row["identity_json"]), load_json(row["output_json"])
    rpc = load_json(row["rpc"]) if row["rpc"] is not None else None
    if (identity.get("host") != "claude" or identity.get("host_session") != session
            or identity.get("host_context") != sub["context"]
            or identity.get("client_meta", {}).get("claudecode/toolUseId") != payload.get("tool_use_id")
            or not output.get("claude_wakeup") or output.get("receipt_sha256") != digest
            or not _full_write(output) or not matches_frame(rpc, payload, output)):
        return None
    return sub, row


def _verified_arm(state, payload, parsed, deadline):
    for item in parsed:
        if item[2].get("arm") is not True:
            continue
        while monotonic() < deadline:
            with state.read() as db:
                if _verified(db, state, payload, item, arm=True) is not None:
                    return item
                staged = db.execute("SELECT published_seq FROM call_audit WHERE invocation_id=?",
                                    (item[2]["invocation_id"],)).fetchone()
            if staged is None or staged[0] is not None:
                break
            sleep(min(.02, max(0, deadline - monotonic())))
    return None


def _consume(state, payload, parsed, deadline):
    for item in parsed:
        while True:
            with state.read() as db:
                verified = _verified(db, state, payload, item)
                staged = db.execute("SELECT published_seq FROM call_audit WHERE invocation_id=?",
                                    (item[2]["invocation_id"],)).fetchone()
            if (verified is not None or staged is None or staged[0] is not None or monotonic() >= deadline):
                break
            sleep(min(.02, max(0, deadline - monotonic())))
        if verified is None:
            continue
        tool, body, wake, _ = item
        with state.write(timeout=min(claude.READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))) as tx:
            sub, audit = _verified(tx._db, state, payload, item) or (None, None)
            if sub is None:
                continue
            recipient = RecipientProof("claude", audit["connection_id"], sub["session"], sub["context"])
            output = load_json(audit["output_json"])
            for proof in wake.get("proofs", ()):
                notice = proof.get("proof")
                for row in delivery_rows(tx._db, ticket=sub["ticket"], notice=notice, key=proof["event_key"],
                                         revision=proof["event_revision"]):
                    if (notice not in output.get("delivery_proofs", ()) or row["delivery_state"] in ("consumed", "suppressed")
                            or interaction(row) or not events.matches_read(item_for(row), body, tool)):
                        continue
                    claim = load_json(row["claim"]) if row["claim"] else {}
                    if claim and not read_claim_matches(claim, recipient) or (
                            not claim and row["delivery_state"] not in ("pending", "not_sent")):
                        continue
                    if state.notification_store.consume(tx, notice, recipient, invocation_id=audit["invocation_id"],
                                                        claim_token=claim.get("token")):
                        hook_audit(tx, tool="claude_consume", host="claude", connection=recipient.conn,
                                   session=recipient.session, context=recipient.context, ref=scope(row))


def watch_until_us(row, binding):
    return binding.get("watch_until_us", row["accepted_us"] + claude.WATCH_SECONDS * 1_000_000)


def _respond_rehang(db, state, payload, parsed):
    if parsed is None:
        return None
    verified = _verified(db, state, payload, parsed)
    if verified is not None:
        row, audit = verified
        nonce = f"claude-respond-rehang:{audit['invocation_id']}"
        if row["active"] and not db.execute("SELECT 1 FROM call_audit WHERE invocation_id=?", (nonce,)).fetchone():
            return row["ticket"], nonce
    return None


def _renew_watch(state, row, lease, until, payload, response):
    with state.write(timeout=claude.READ_WRITE_TIMEOUT, notify=False) as tx:
        lease.verify()
        proof = _respond_rehang(tx._db, state, payload, response)
        if proof is not None and proof[0] == row["ticket"]:
            hook_audit(tx, tool="claude_respond_rehang", host="claude", connection=row["conn"], session=row["session"],
                       context=row["context"], nonce=proof[1], ref=scope(row))
            tx._db.execute("""
                UPDATE subscription SET binding=json_remove(json_set(binding,'$.watch_until_us',?), '$.watch_rehang_due')
                WHERE id=? AND state='active'
            """, (until, row["id"]))
            return
        tx._db.execute("""
            UPDATE subscription SET binding=json_remove(json_set(binding,'$.watch_until_us',?), '$.watch_rehang_due')
            WHERE id=? AND state='active' AND json_extract(binding,'$.watch_rehang_due')=1
        """, (until, row["id"]))


def _reserve_unknown_warning(state, event, until):
    notice = event["notification_id"]
    nonce = f"claude-unknown:{notice}"
    with state.read() as db:
        row = db.execute("SELECT state FROM delivery WHERE notification_id=?", (notice,)).fetchone()
        if row is None or row[0] != "delivery_unknown" or db.execute(
            "SELECT 1 FROM call_audit WHERE invocation_id=?", (nonce,),
        ).fetchone():
            return False
    with state.write(timeout=min(claude.READ_WRITE_TIMEOUT, max(0, until - monotonic()))) as tx:
        row = tx._db.execute("SELECT state FROM delivery WHERE notification_id=?", (notice,)).fetchone()
        return row is not None and row[0] == "delivery_unknown" and hook_audit(
            tx, tool="claude_delivery_unknown", host="claude", connection=event["conn"], session=event["session"],
            context=event["context"], nonce=nonce, ref=scope(event),
        )


def _observe(state, session, output, *, deadline, hook_event, foreground=False, wait_for_origin=False,
             payload=None, response=None, sent_here=None):
    wake = Event()
    unsubscribe = state.changes.subscribe(wake.set)
    try:
        with ExitStack() as held:
            leases = {}
            exits = {}
            abandoned_tickets = set()
            observed_owners = {}
            other_read = None
            attempted = False
            selected_notice = None
            review_deadlines = {}

            def frame(item, _claim, row):
                nonlocal selected_notice
                selected_notice = row["notification_id"] if _claim is not None else None
                if foreground:
                    return claude._frame(item, encode=lambda body: claude._catchup_context(body, hook_event),
                                         other_read=other_read)[0]
                return claude._frame(item, other_read=other_read)[0]

            def write(stream, data, until):
                nonlocal attempted, reselect
                attempted = True
                result = claude._write_frame(stream, data, until)
                reselect = result is claude._WriteOutcome.RESELECT
                complete = result is claude._WriteOutcome.COMPLETE
                zero = reselect or result is claude._WriteOutcome.FAILED
                if not zero and selected_notice is not None and sent_here is not None:
                    sent_here.add(selected_notice)
                return DeliveryReceipt(len(data) if complete else 0 if zero else None, len(data), complete, zero)

            while monotonic() < deadline:
                reselect = False
                wake.clear()
                observed = int(wake_plan.now().timestamp() * 1_000_000)
                with state.read() as db:
                    tickets = {}
                    rehang = set()
                    proof = _respond_rehang(db, state, payload, response)
                    for row in db.execute("""
                        SELECT s.ticket,s.binding,o.accepted_us FROM subscription s JOIN operation o ON o.id=s.op
                        WHERE s.host='claude' AND s.session=? AND s.state='active'
                    """, (session,)):
                        binding = load_json(row["binding"])
                        until = watch_until_us(row, binding)
                        if (binding.get("watch_rehang_due") or proof is not None and proof[0] == row["ticket"]) and not foreground:
                            until = max(until, observed + round(max(0, deadline - monotonic()) * 1_000_000))
                            rehang.add(row["ticket"])
                        tickets[row["ticket"]] = until
                waiting = False
                found = {ticket: claude.retry_busy(deadline, lambda: _rows(state, ticket, latest_due_us=until))
                         for ticket, until in tickets.items()}
                for ticket in tickets:
                    row, pending = found[ticket]
                    if sent_here:
                        pending = tuple(event for event in pending if event["delivery_state"] != "delivery_unknown"
                                        or event["notification_id"] not in sent_here)
                    in_window = observed < tickets[ticket]
                    if row is None:
                        waiting |= wait_for_origin and in_window
                        continue
                    if not in_window and not pending:
                        continue
                    if ticket not in leases:
                        lease = state.leases.try_acquire("host", f"watch:{ticket}")
                        binding = load_json(row["binding"])
                        previous = binding.get("watch_instance_id")
                        if lease is None:
                            observed_owners[ticket] = previous
                            waiting |= bool(row["active"] or pending)
                            continue
                        leases[ticket] = held.enter_context(lease)
                        if ticket in rehang:
                            claude.retry_busy(deadline, lambda: _renew_watch(state, row, lease, tickets[ticket],
                                                                            payload, response))
                        abandoned = previous is not None and previous != binding.get("watch_last_exit", {}).get("instance_id")
                        continuing = previous is not None and observed_owners.get(ticket) == previous
                        if abandoned or row["active"] and not foreground:
                            timeout = (claude.READ_WRITE_TIMEOUT if foreground else
                                       None if abandoned else claude.REGISTRATION_SECONDS)
                            _record_watch(state, row, lease, continuing=continuing,
                                          timeout=timeout)
                            if abandoned and not continuing:
                                abandoned_tickets.add(ticket)
                            exits[ticket] = {"reason": "watch_interrupted", "interrupted": True}
                            held.callback(lambda row=row, lease=lease, ticket=ticket: _record_watch(
                                state, row, lease, timeout=claude.READ_WRITE_TIMEOUT if foreground else None,
                                **exits[ticket],
                            ))
                    other_read = next(
                        (render.wait_entry(asdict(scope(other))) for key, (other, ready) in found.items()
                         if key != ticket and other is not None
                         and (other["active"] and observed < tickets[key] or ready)),
                        None,
                    )
                    for event in pending:
                        if event["delivery_state"] in ("pending", "not_sent") and _review_unpublished(state, event):
                            now = monotonic()
                            review_until = review_deadlines.setdefault(event["notification_id"],
                                min(now + _REVIEW_WAIT_SECONDS, deadline - claude.WATCH_POLL_SECONDS))
                            if now < review_until:
                                waiting = True
                                continue
                        attempted = False
                        while True:
                            try:
                                result = deliver_one(state, event, output, deadline, make_frame=frame, write_frame=write)
                                break
                            except (ModeBError, sqlite3.OperationalError) as exc:
                                busy = exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc)
                                if attempted or not busy:
                                    raise
                                if ticket in abandoned_tickets or monotonic() >= deadline:
                                    result, pending = None, ()
                                    break
                                wake.wait(min(claude.WATCH_POLL_SECONDS, max(0, deadline - monotonic())))
                        if reselect:
                            break
                        if result is not None:
                            for watched in exits:
                                if watched != ticket:
                                    exits[watched] = {"reason": "watch_rehang"}
                                else:
                                    exits[watched] = {"reason": "event_delivered" if result else "watch_delivery_failed",
                                                      "interrupted": not result}
                            return 2 if result and not foreground else 0
                        if (event["delivery_state"] in ("claimed", "delivery_unknown")
                                and (sent_here is None or event["notification_id"] not in sent_here)
                                and claude.retry_busy(deadline, lambda: _reserve_unknown_warning(state, event, deadline))):
                            message = frame({**asdict(scope(row)), "event": "delivery_unknown"}, None, row)
                            receipt = write(output, message, deadline)
                            if ticket in exits:
                                exits[ticket] = {"reason": "watch_rehang"}
                            return 2 if receipt.flushed and not foreground else 0
                    if reselect:
                        break
                    if ticket in abandoned_tickets and not pending:
                        message = frame({**asdict(scope(row)), "event": "watch_lost"}, None, row)
                        receipt = write(output, message, deadline)
                        exits[ticket] = {"reason": "watch_rehang"}
                        return 2 if receipt.flushed and not foreground else 0
                    waiting |= bool(row["active"] or pending)
                if reselect:
                    continue
                if foreground or not waiting:
                    break
                windows = [(until - observed) / 1_000_000 for until in tickets.values() if until > observed]
                wake.wait(min(claude.WATCH_POLL_SECONDS, max(0, deadline - monotonic()), *windows))
            for ticket in exits:
                exits[ticket] = {"reason": "watch_rehang" if foreground else "no_new_event"}
        return 0
    finally:
        unsubscribe()


def hook(state, mode, payload, stderr, *, stdout, service, deadline):
    session = claude_session_id(payload.get("session_id"))
    if session is None:
        return 0
    hook_event = payload.get("hook_event_name", "UserPromptSubmit")
    if mode in ("identity", "catchup"):
        try:
            if stdout is not None:
                until = min(deadline, monotonic() + claude.CATCHUP_SECONDS)
                claude.retry_busy(until, lambda: _observe(state, session, stdout, deadline=until,
                                                        hook_event=hook_event, foreground=True))
        finally:
            if mode == "identity":
                claude.retry_busy(deadline, lambda: _pre_tool(state, payload, service, deadline))
        return 0
    if mode == "consume":
        parsed = claude.hook_payload(payload, mode, service) or ()
        claude.retry_busy(deadline, lambda: _consume(state, payload, parsed, deadline))
        return 0
    # An abandoned delivery claim is reconciled by deliver_one before it
    # considers any further write of the same event.
    parsed = claude.hook_payload(payload, "watch", service) or ()
    response = None
    if hook_event == "PostToolUse" and claude._mcp_tool(payload) in events.ARM_TOOLS:
        arm = _verified_arm(state, payload, parsed, min(deadline, monotonic() + 1))
        if arm is None:
            return 0
        if arm[0] == "respond" and arm[1].get("write_status") == "written":
            response = arm
    sent_here = set()
    return claude.retry_busy(deadline, lambda: _observe(state, session, stderr, deadline=deadline, hook_event=hook_event,
                                                      wait_for_origin=True, payload=payload, response=response,
                                                      sent_here=sent_here))
