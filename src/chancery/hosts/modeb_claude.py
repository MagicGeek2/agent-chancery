"""Claude proves a Mode B read using the response text actually delivered to the hook."""

from contextlib import ExitStack
from threading import Event
from time import monotonic, sleep, time_ns

from chancery.api.caller_sessions import HOOK_OBSERVATION_AGE, claude_session_id
from chancery.api.receipts import matches_frame
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import DeliveryReceipt, RecipientProof, read_claim_matches
from . import claude, events
from .modeb import (
    claude_hook_key, delivery_rows, hook_audit, interaction, item_for, origin_flushed, scope, subscription,
    valid_subscription,
)
from .modeb_watch import _rows, deliver_one


def _pre_tool(state, payload, service):
    if (target := claude._identity_target(payload, service)) is None:
        return
    tool, session = target
    session = claude_session_id(session)
    if session is None:
        return
    key = claude_hook_key(tool, payload["tool_use_id"])
    now = time_ns() // 1000
    epoch = state.generation.install_epoch
    with state.write() as tx:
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


def _verified(db, state, payload, parsed):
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
            or scope(sub).task_id != body.get("task_id") or scope(sub).turn_id != body.get("turn_id")):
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
        with state.write() as tx:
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


def _observe(state, session, output, *, deadline, foreground=False, wait_for_origin=False):
    wake = Event()
    unsubscribe = state.changes.subscribe(wake.set)
    try:
        with ExitStack() as held:
            leases = {}

            def frame(item, _claim, _row):
                if foreground:
                    return claude._frame(item, encode=lambda body: claude._catchup_context(body, "UserPromptSubmit"))[0]
                return claude._frame(item)[0]

            def write(stream, data, until):
                result = claude._write_frame(stream, data, until)
                complete = result is claude._WriteOutcome.COMPLETE
                zero = result in (claude._WriteOutcome.FAILED, claude._WriteOutcome.RESELECT)
                return DeliveryReceipt(len(data) if complete else 0 if zero else None, len(data), complete, zero)

            while monotonic() < deadline:
                wake.clear()
                with state.read() as db:
                    tickets = [row[0] for row in db.execute("""
                        SELECT ticket FROM subscription WHERE host='claude' AND session=? AND state='active'
                    """, (session,))]
                waiting = False
                for ticket in tickets:
                    row, pending = _rows(state, ticket)
                    if row is None:
                        waiting |= wait_for_origin
                        continue
                    if ticket not in leases and (lease := state.leases.try_acquire("host", f"watch:{ticket}")):
                        leases[ticket] = held.enter_context(lease)
                    if ticket not in leases:
                        continue
                    for event in pending:
                        result = deliver_one(state, event, output, deadline, make_frame=frame, write_frame=write)
                        if result is not None:
                            return 2 if result and not foreground else 0
                    waiting |= bool(row["active"] or pending)
                if not waiting:
                    break
                wake.wait(min(.15, max(0, deadline - monotonic())))
        return 0
    finally:
        unsubscribe()


def hook(state, mode, payload, stderr, *, stdout, service, deadline):
    session = claude_session_id(payload.get("session_id"))
    if session is None:
        return 0
    if mode in ("identity", "catchup"):
        if mode == "identity":
            _pre_tool(state, payload, service)
        if stdout is not None:
            _observe(state, session, stdout, deadline=min(deadline, monotonic() + claude.CATCHUP_SECONDS), foreground=True)
        return 0
    if mode == "consume":
        _consume(state, payload, claude.hook_payload(payload, mode, service) or (), deadline)
        return 0
    return _observe(state, session, stderr, deadline=deadline, wait_for_origin=True)
