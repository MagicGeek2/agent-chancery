"""Mode B subscription binding and wire receipts shared by the host adapters."""

from dataclasses import asdict
from hashlib import sha256
import os
from secrets import compare_digest, token_urlsafe
from threading import Lock
from time import time_ns

from chancery.api.caller_sessions import claude_session_id
from chancery.common import ToolError, dumps, fingerprint
from chancery.state.modeb_locks import LeaseIdentity
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import (
    DeliveryReceipt, ModeBError, RecipientProof, Ref, Subscription, is_interaction_event, read_claim_matches, resolve_ref,
)
from chancery.state.v026_notifications import agy_read_key
from . import CODEX_CEILING_BYTES, agy, events, render
from .codex_wait import _read_parts, thread_id
from .codex_wire import host_context

_ROWS = """
    SELECT s.*,d.id AS delivery_id,d.notification_id,d.event_key,d.revision,d.state AS delivery_state,
           d.claim,d.receipt,e.facts AS event_facts,t.task_id,o.operation_id,o.provider,o.active,
           o.business,b.turn_id,b.terminal_kind,b.terminal_basis,b.attribution,a.published_seq,
           a.output_json AS origin_output
    FROM subscription s JOIN operation o ON o.id=s.op
    JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
    JOIN call_audit a ON a.invocation_id=s.origin LEFT JOIN turn b ON b.op=o.id
    LEFT JOIN delivery d ON d.sub=s.id AND d.op=s.op
    LEFT JOIN delivery e ON e.id=d.event AND e.op=d.op AND e.state='event'
         AND (e.event_key,e.revision)=(d.event_key,d.revision)
"""


def delivery_rows(db, *, ticket=None, notice=None, key=None, revision=None):
    return db.execute(_ROWS + """
        WHERE e.id IS NOT NULL AND (? IS NULL OR s.ticket=?) AND (? IS NULL OR d.notification_id=?)
        AND (? IS NULL OR d.event_key=?) AND (? IS NULL OR d.revision=?) ORDER BY d.id
    """, (ticket, ticket, notice, notice, key, key, revision, revision)).fetchall()


def subscription(db, ticket):
    return db.execute(_ROWS + " WHERE s.ticket=? LIMIT 1", (ticket,)).fetchone()


def scope(row):
    return Ref(row["task_id"], row["operation_id"], row["turn_id"], row["provider"])


def valid_subscription(state, row, *, pending=False):
    return (row["state"] in (("active", "pending_binding") if pending else ("active",))
            and load_json(row["binding"]).get("install_epoch") == state.generation.install_epoch)


def origin_flushed(row):
    if row["published_seq"] is None:
        return False
    from chancery.state.modeb_audit import _full_write

    return _full_write(load_json(row["origin_output"]))


def group_observes(db, state, output, row):
    """A grouped read can prove only the exact deliveries emitted in its page."""
    proof = output.get("delivery_proofs")
    if proof is None:
        return True
    if (not isinstance(proof, dict) or not isinstance(proof.get("ids"), list)
            or row["notification_id"] not in proof["ids"]):
        return False
    group_id = proof.get("group_id")
    if not isinstance(group_id, str) or len(group_id) != 32 or not all(c in "0123456789abcdef" for c in group_id):
        return False
    group = read_meta(db, "host", f"notice-group/{group_id}")
    return bool(group and group["install_epoch"] == state.generation.install_epoch
                and (group["host"], group["session"], group["context"]) == ("codex", row["session"], row["context"])
                and row["notification_id"] in group["events"])


def interaction(row):
    return is_interaction_event(row["event_key"])


def mark_interaction_read(state, tx, row, recipient, output, leases):
    """Keep the claim and receipt for an interaction without settling the request."""
    if row["delivery_state"] not in ("pending", "not_sent"):
        return True
    notice = row["notification_id"]
    lease = state.leases.try_acquire("host", f"delivery:{notice}")
    if lease is None:
        return False
    leases.enter_context(lease)
    store = state.notification_store
    claim = store.claim_delivery(tx, notice, recipient, lease=lease)
    if claim is not None:
        store.record_delivery(tx, claim, DeliveryReceipt(output["bytes_written"], output["frame_bytes"], True),
                              lease=lease)
    return True


def item_for(row):
    facts = load_json(row["event_facts"])
    ref = asdict(scope(row))
    terminal = row["terminal_kind"]
    basis = load_json(row["terminal_basis"]) if row["terminal_basis"] else {}
    attribution = load_json(row["attribution"]) if row["attribution"] else {}
    key = row["event_key"]
    event = "needs_interaction" if interaction(row) else "completed" if key == "answer_final" else key
    final = attribution.get("final") is True
    state = facts.get("state") or ("completed" if row["business"] == "succeeded" else row["business"])
    answer_pending = event == "completed" and not final and (ref["provider"] != "codex" or bool(row["active"]))
    item = {**ref, **facts, "event": event, "event_revision": row["revision"], "state": state,
            "prompt_terminal": terminal is not None, "final": final, "terminal_kind": terminal,
            "stop_reason": basis.get("reason"), "answer_pending": answer_pending,
            "read": render.wait_entry(ref)}
    if event in ("observation_ended", "start_unconfirmed", "start_failed"):
        item["observation_end_basis"] = facts.get("source_ref")
    return item


def current_event(db, row):
    if not interaction(row):
        return row["event_key"] != "interaction_status"
    facts = load_json(row["event_facts"])
    request = facts.get("request_id")
    if request is None and row["event_key"].startswith("interaction:"):
        request = row["event_key"].partition(":")[2]
    if request is None or not row["active"] or row["terminal_kind"] is not None:
        return False
    saved = db.execute("""
        SELECT state,generation FROM interaction i WHERE op=? AND part='request' AND request_id=?
        AND NOT EXISTS (SELECT 1 FROM delivery e WHERE e.op=i.op AND e.state='event'
            AND e.event_key='interaction_status' AND json_extract(e.facts,'$.request_id')=i.request_id)
    """, (row["op"], request)).fetchone()
    return (saved is not None and saved["state"] in ("pending", "open", "needs_interaction")
            and str(saved["generation"]) == str(facts.get("generation", row["revision"])))


def _origin_recipient(row, conn):
    return RecipientProof(row["host"], conn, row["session"], row["context"])


def publication_delivery(state, tx, call, notice, recipient, token, states):
    rows = delivery_rows(tx._db, notice=notice)
    row = rows[0] if rows else None
    if row is not None and valid_subscription(state, row) and current_event(tx._db, row):
        claim = load_json(row["claim"]) if row["claim"] else {}
        if (row["delivery_state"] in states and row["conn"] == recipient.conn
                and claim.get("token") == token and read_claim_matches(claim, recipient)):
            return row
    hook_audit(tx, tool="delivery_read_skipped", host=recipient.host, connection=recipient.conn,
               session=recipient.session, context=recipient.context, ref=scope(row) if row is not None else None,
               lineage={"invocation_id": call.invocation_id}, failure="notification_delivery_changed")
    return None


def _host_session(host):
    from .watch import collect_identity

    return collect_identity(host, os.environ).session_id


def _agy_origin_live(state, row, data):
    if not data:
        return False
    if owner := data.get("owner"):
        if not agy.matches_owner(owner):
            return False
    elif row["level"] != "session" or not row["session"] or row["session"] != data.get("configured_session"):
        return False
    return state.active_lease_matches("host", f"agy-origin:{row['conn']}", LeaseIdentity(**data["lease"]))


def _secret_matches(proof, value):
    return bool(proof and value and compare_digest(sha256(value.encode()).hexdigest(), proof))


def hook_audit(tx, *, tool, host, connection, session=None, context=None, ref=None, nonce=None, failure=None,
               receipt=None, wire_sha=None, lineage=None):
    """Log a local hook or delivery in the transaction recording its effect."""
    from uuid import uuid4
    from chancery.state.modeb_store import AuditCall

    invocation = nonce or uuid4().hex
    if tx._db.execute("SELECT 1 FROM call_audit WHERE invocation_id=?", (invocation,)).fetchone() is not None:
        return False
    identity = {"v": 1, "host": host,
                "lineage": {"install_epoch": tx._state.generation.install_epoch, **(lineage or {})}}
    if session is not None:
        identity["host_session"] = session
    if context is not None:
        identity["host_context"] = context
    tx.insert_call_audit(AuditCall(invocation, connection, tool, ref=ref, identity=identity,
                                   timing={"v": 1, "received_ns": time_ns()}))
    output = {"v": 1, "stage": "host"}
    if receipt is not None:
        output.update(frame_bytes=receipt.frame_bytes, bytes_written=receipt.bytes_written, flushed=receipt.flushed)
    if wire_sha is not None:
        output["wire_sha256"] = wire_sha
    if failure:
        output["code"] = failure
    tx.publish_call_audit(invocation, output, classification="failure" if failure else None)
    return True


def claude_hook_key(tool, tool_id):
    return "hook/" + fingerprint([tool, tool_id])


def agy_watch_key(ticket):
    return f"wait/agy-watch.{ticket}"


def _agy_watch_status(state, db, row):
    bound = valid_subscription(state, row) and row["level"] == "session"
    live = read_meta(db, "host", agy_watch_key(row["ticket"])) if bound else None
    running = bool(live and live["install_epoch"] == state.generation.install_epoch
                   and (live["conn"], live["session"], live["context"]) == (row["conn"], row["session"], row["context"])
                   and state.active_lease_matches("host", f"watch:{row['ticket']}", LeaseIdentity(**live["lease"])))
    reason = {"pending_binding": "awaiting_native_binding", "active": "session_bound" if running else "watch_inactive",
              "paused": "subscription_paused", "closed": "subscription_closed"}[row["state"]]
    return {"host": "agy", "state": row["state"], "bound": bound, "can_end_turn": running, "reason": reason,
            "mode": "event_wake" if row["state"] in ("pending_binding", "active") else "wait_only",
            "read": render.wait_entry(asdict(scope(row)))}


class Broker:
    def __init__(self, state, settings, connection, *, command, state_dir, codex_enabled):
        from .modeb_codex import Observer

        self.state, self.connection = state, connection
        self.command, self.state_dir = command, state_dir
        self.claude = settings.get("claude_hook_wake", False)
        self.scheduled = settings.get("dsh_web_scheduled_check", False)
        self.context = fingerprint(host_context(os.environ))
        self._observer = Observer(state, settings, notify=codex_enabled)
        self.codex = self._observer if codex_enabled else None
        if self.codex is not None:
            self.context = self.codex.context
        self._lease = self._agy = None
        self._mutex = Lock()
        self._closed = False
        self._watch_origin_closed = False

    def start(self):
        self._observer.start()

    def close_watch_origin(self):
        with self._mutex:
            self._watch_origin_closed = True
            lease, self._agy = self._agy, None
            if lease is None:
                return
            lease.release()
        self.state.changes.publish()

    def stop(self):
        try:
            self.close_watch_origin()
        finally:
            try:
                self._observer.stop()
            finally:
                with self._mutex:
                    self._closed = True
                    if self._lease is not None:
                        self._lease.release()

    def begin(self, call, args):
        from chancery.state.modeb_audit import needs_persistence, wait_facts, wait_lease_key
        from .modeb_codex import callee_thread

        if call.caller.source == "conflict":
            return
        if self.claude and call.caller.family == "claude":
            self._claude_identity(call)
        if call.caller.family == "agy":
            call.agy_owner = agy.native_owner
        if not (thread := thread_id(call)):
            return
        call.host_session, call.host_context = thread, self.context
        if (self.codex is None or call.tool != "wait" or "notification_id" in args
                or args.get("seconds", 25) == 0):
            return
        tasks = {ref["task_id"] for ref in args["tasks"]} if "tasks" in args else {args["task_id"]}
        with self.state.read() as db:
            if callee_thread(db, thread):
                return
            bindings = sorted({row["task_id"] for row in self._subs(db, "codex", thread, self.context)
                               if row["task_id"] in tasks})
        if not bindings:
            return
        if len(bindings) > 128:
            raise ToolError("invalid_params", "A Codex wait can bind at most 128 subscribed tasks.")
        with self._mutex:
            if self._closed:
                return
            if self._lease is None:
                self._lease = self.state.leases.try_acquire("host", wait_lease_key(self.connection))
            lease = self._lease
        if lease is None:
            raise ToolError("audit_unavailable", "Could not acquire the Codex connection wait lease.")
        needs_persistence(call, "host_proof")
        with self.state.write(notify=False) as tx:
            lease.verify()
            call.ensure_durable(tx)
            tx.put_meta("host", f"wait/{call.invocation_id}",
                        wait_facts(self.state, self.connection, thread, self.context, bindings, lease))
        call.host_wait_registered = True
        self.state.changes.publish(host_only=True)

    def _claude_identity(self, call):
        from chancery.api.caller_sessions import HOOK_OBSERVATION_AGE

        tool_id = call.host_meta("claudecode/toolUseId")
        if not tool_id:
            return
        with self.state.read() as db:
            pre = read_meta(db, "caller", claude_hook_key(call.tool, tool_id))
        cutoff = time_ns() // 1000 - int(HOOK_OBSERVATION_AGE.total_seconds() * 1_000_000)
        if pre and pre["install_epoch"] == self.state.generation.install_epoch and pre["observed_us"] >= cutoff:
            session = claude_session_id(pre.get("session"))
            if session and call.claude_process_session_id in (None, session) and pre.get("conn") in (None, self.connection):
                # This lookup is only identity evidence. Proving a binding or
                # consuming an event happens on the audited write path.
                call.claude_hook_session_id = session
                call.claude_pre_key = claude_hook_key(call.tool, tool_id)
                call.host_session, call.host_context = session, session

    def _claim_claude_identity(self, tx, call):
        key = getattr(call, "claude_pre_key", None)
        pre = read_meta(tx._db, "caller", key) if key else None
        if (pre is None or pre["install_epoch"] != self.state.generation.install_epoch
                or pre.get("session") != call.host_session or pre.get("conn") not in (None, self.connection)):
            return False
        tx.put_meta("caller", key, {**pre, "conn": self.connection})
        return True

    def _subs(self, db, host, session, context):
        return db.execute("""
            SELECT s.*,t.task_id FROM subscription s JOIN operation o ON o.id=s.op
            JOIN task t ON t.id=o.task AND t.provider=o.provider
            WHERE s.host=? AND s.session IS ? AND s.context IS ? AND s.state='active'
              AND json_extract(s.binding,'$.install_epoch')=?
        """, (host, session, context, self.state.generation.install_epoch))

    def _registration(self, call, body):
        from .modeb_codex import callee_thread

        host = call.caller.family
        channel = "scheduled_check" if host == "dsh" and self.scheduled else "event_wake"
        connection = call.log.connection_id
        key, claim, status_secret = None, None, None
        if host == "codex" and self.codex is not None and call.host_session and body["provider"] != "codex":
            with self.state.read() as db:
                if callee_thread(db, call.host_session):
                    return None
            session, context, level = call.host_session, call.host_context, "session"
            key = fingerprint([host, session, context])
        elif host == "claude" and self.claude and call.host_session:
            session, context, level = call.host_session, call.host_context, "session"
            key = fingerprint([host, session, context])
        elif host in ("kimi", "dsh", "agy"):
            session, context, level = None, None, "pending"
            key = fingerprint([host, connection, channel])
            if host == "agy":
                context, session, claim, status_secret = self._agy_registration(call, body)
                if context is None:
                    return None
                level = "session" if session else "pending"
            elif channel == "scheduled_check":
                level = "origin_connection"
            elif session := _host_session(host):
                level = "session"
        if key is None:
            return None
        ref = Ref(body["task_id"], body["operation_id"], body.get("turn_id"), body["provider"])
        with self.state.read() as db:
            resolved = resolve_ref(db, ref)
            saved = db.execute("SELECT selection FROM operation WHERE operation_id=?", (ref.operation_id,)).fetchone()
            interval = load_json(saved["selection"]).get("progress_interval_seconds")
            row = db.execute("SELECT s.ticket,s.state,s.origin FROM subscription s JOIN operation o ON s.op=o.id "
                             "WHERE o.operation_id=? AND s.recipient_key=?", (ref.operation_id, key)).fetchone()
        if row is None:
            if body.get("replayed"):
                return None
            if type(interval) is not int or interval <= 0:
                interval = None
            if channel == "scheduled_check" and interval is None:
                return None
            options = {"progress_interval_seconds": interval} if interval else {}
            try:
                with self.state.write() as tx:
                    if host == "claude" and not self._claim_claude_identity(tx, call):
                        return None
                    call.ensure_durable(tx, ref=resolved.ref)
                    ticket = self.state.notification_store.subscribe(tx, Subscription(
                        resolved.ref, call.invocation_id, connection, host, key, level, session, context, channel,
                        schedule=options,
                    ))
                    row = subscription(tx._db, ticket)
            except ModeBError as exc:
                if exc.code != "task_closed":
                    raise
                return None
            row = dict(row)
        else:
            with self.state.read() as db:
                row = subscription(db, row["ticket"])
                if row is None or not origin_flushed(row):
                    return None
        if not valid_subscription(self.state, row, pending=True):
            return None
        return row, claim, status_secret

    def _agy_registration(self, call, body):
        # Replays can reuse an already bound session and the original owner.
        with self._mutex:
            if self._watch_origin_closed:
                return None, None, None, None
            session = agy.session_id()
            owner = agy.native_owner()
            if owner is None and not (session and call.caller.source == "startup_label"):
                return None, None, None, None
            if self._agy is None and not body.get("replayed"):
                self._agy = self.state.leases.try_acquire("host", f"agy-origin:{self.connection}")
            lease = self._agy
            if lease is None:
                return None, None, None, None
            data = {"lease": asdict(lease.identity)}
            if owner is not None:
                data["owner"] = dumps(owner, sort_keys=True)
            else:
                # An explicitly configured serve may be launched by a supervisor
                # outside the native CLI process tree. Accept only its known conversation.
                data["configured_session"] = session
            claim = status = None
            if session is None and not body.get("replayed"):
                claim, status = token_urlsafe(32), token_urlsafe(32)
                data.update(claim_sha256=sha256(claim.encode()).hexdigest(), status_sha256=sha256(status.encode()).hexdigest())
            return dumps(data, sort_keys=True), session, claim, status

    def decorate(self, call, body):
        if call.caller.source == "conflict":
            return body
        if (call.tool in ("dispatch", "followup") and all(body.get(key) for key in ("task_id", "operation_id", "provider"))):
            fallback = {"mode": "wait_only", "host": call.caller.family, "bound": False, "can_end_turn": False,
                        "events": [], "read": render.wait_entry(body), "reason": "host_channel_unverified",
                        "hint": "请留在当前会话，用回执中的 wait 入口读取原操作。"}
            registration = self._registration(call, body)
            if registration is not None:
                row, claim, secret = registration
                fallback = self._receipt(call, body, row, fallback, claim, secret)
            body = {**body, "notification": fallback}
        if call.tool in events.READ_TOOLS and not body.get("notification_id"):
            if self.codex is not None and thread_id(call):
                self._record_codex_read(call, body)
            elif self.claude and call.caller.family == "claude" and call.host_session:
                self._record_claude_read(call, body)
            elif call.caller.family == "agy" and call.tool in ("status", "wait") and (session := agy.session_id()):
                self._record_agy_status(call, body, session)
        return body

    def _record_agy_status(self, call, body, session):
        with self.state.read() as db:
            for item in events.rpc_bodies(body):
                if not item.get("operation_id"):
                    continue
                found = db.execute("""
                    SELECT s.ticket FROM subscription s JOIN operation o ON o.id=s.op
                    WHERE o.operation_id=? AND s.host='agy' AND s.conn=? AND s.session=?
                """, (item["operation_id"], call.log.connection_id, session)).fetchone()
                if found:
                    row = subscription(db, found[0])
                    if _agy_origin_live(self.state, row, load_json(row["context"])):
                        item["notification"] = _agy_watch_status(self.state, db, row)

    def _receipt(self, call, body, row, fallback, claim, secret):
        host, ticket = row["host"], row["ticket"]
        if host == "agy":
            if row["state"] == "pending_binding" and not claim:
                return fallback
            receipt = agy.receipt(body, row, self.command, self.state_dir, events.EVENT_KINDS, claim=claim, status=secret)
            with self.state.read() as db:
                return receipt | _agy_watch_status(self.state, db, row)
        if row["channel"] == "scheduled_check":
            read = render.notification_entry(ticket)
            advice = render.scheduled_check_reply({}, operation_running=bool(row["active"]), subscription_state=row["state"],
                                                  interval_seconds=load_json(row["schedule"]).get("progress_interval_seconds"))
            result = {**fallback, **advice, "mode": "scheduled_check", "bound": True, "ticket": ticket, "read": read,
                      "fallback_read": render.wait_entry(body)}
            if advice["scheduled_check"]["allow_reschedule"]:
                result["host_action"] = {"kind": "one_shot_schedule",
                                         "interval_seconds": advice["scheduled_check"]["interval_seconds"],
                                         "message": "机枢院提醒。定时回查入口 wait " + dumps(read["arguments"])}
                result["hint"] = "在原会话成功登记一次性 Schedule 后即可结束本轮。"
            return result
        if host in ("kimi", "dsh"):
            return render.pending_watch_receipt(body, host=host, command=self.command, state_dir=self.state_dir,
                                                ticket=ticket, events=events.EVENT_KINDS, state=row["state"])
        if host == "claude":
            from .claude import CLAUDE_END_TURN, _receipt

            if row["origin"] == call.invocation_id:
                body["claude_wakeup"] = _receipt(call, row, body, arm=True)
            return {**fallback, "mode": "event_wake", "bound": True, "can_end_turn": True,
                    "events": list(events.EVENT_KINDS), "ticket": ticket, "reason": "observe_original",
                    "hint": CLAUDE_END_TURN}
        from .modeb_codex import stop_observed

        bound = stop_observed(self.state, call.host_session, self.context)
        return {**fallback, "mode": "event_wake", "bound": True, "can_end_turn": bound,
                "events": list(events.EVENT_KINDS), "ticket": ticket,
                "reason": "pending_event" if bound else "hook_stop_unobserved"}

    def _record_codex_read(self, call, body):
        from .modeb_codex import callee_thread

        if CODEX_CEILING_BYTES is None or not (parts := list(_read_parts(body, call.tool))):
            return
        observations = []
        with self.state.read() as db:
            if callee_thread(db, call.host_session):
                return
            for row in self._read_matches(db, call, "codex", parts):
                observations.append((row["ticket"], row["event_key"], row["revision"]))
                if len(observations) >= 128:
                    break
        call.codex_events = tuple(dict.fromkeys(observations))

    def _read_matches(self, db, call, host, parts):
        by_op = {}
        for part in parts:
            if part.get("operation_id"):
                by_op.setdefault(part["operation_id"], []).append(part)
        for op, items in by_op.items():
            rows = db.execute(_ROWS + """
                WHERE o.operation_id=? AND e.id IS NOT NULL AND s.host=? AND s.session=? AND s.context=?
                AND s.state='active' AND d.state NOT IN ('consumed','suppressed') ORDER BY d.id LIMIT 128
            """, (op, host, call.host_session, call.host_context))
            for row in rows:
                if not valid_subscription(self.state, row) or interaction(row):
                    continue
                event = item_for(row)
                if any(events.matches_read(event, part, call.tool) for part in items):
                    yield row

    def _record_claude_read(self, call, body):
        from .claude import _receipt

        parts = tuple(events.rpc_bodies(body))
        by_op = {}
        with self.state.read() as db:
            for row in self._read_matches(db, call, "claude", parts):
                if row["level"] != "session" or not origin_flushed(row):
                    continue
                claim = load_json(row["claim"]) if row["claim"] else {}
                if claim and not read_claim_matches(claim, _origin_recipient(row, call.log.connection_id)):
                    continue
                notice = row["notification_id"]
                if len(call.delivery_proofs) == 128:
                    break
                call.delivery_proofs.append(notice)
                by_op.setdefault(row["operation_id"], (row, []))[1].append({
                    "event_key": row["event_key"], "event_revision": row["revision"], "proof": notice,
                })
        for item in parts:
            if value := by_op.pop(item.get("operation_id"), None):
                row, proofs = value
                item["claude_wakeup"] = _receipt(call, row, item, proofs=proofs)
        if call.delivery_proofs:
            from chancery.state.modeb_audit import needs_persistence

            call.claude_wakeup = True
            needs_persistence(call)
            with self.state.write(notify=False) as tx:
                if not self._claim_claude_identity(tx, call):
                    call.delivery_proofs = []
                    for item in parts:
                        item.pop("claude_wakeup", None)
                    return
                call.ensure_durable(tx)

    def read(self, call, notice, *, offset):
        host = call.caller.family
        if call.caller.source == "conflict":
            raise ToolError("binding_mismatch", "Notification does not belong to this caller.")
        if thread_id(call) and self.codex is not None:
            from .modeb_codex import read_notice

            return read_notice(self.state, call, notice, offset=offset)
        if host in ("kimi", "dsh", "agy") and offset == 0:
            if host == "dsh" and self.scheduled:
                body = self._scheduled_read(call, notice)
                if body is not None:
                    return body
            return self._watch_read(call, notice)
        raise ToolError("binding_mismatch", "Notification does not belong to this caller.")

    def _watch_read(self, call, value):
        from chancery.api.stdio import _tool_body
        from chancery.state.modeb_audit import _full_write, needs_persistence

        notice, _, secret = value.partition(".")
        with self.state.read() as db:
            if call.caller.family == "agy" and secret.startswith("status."):
                row = subscription(db, notice)
                if row is not None and row["host"] == "agy" and row["conn"] == call.log.connection_id:
                    data = load_json(row["context"])
                    session = agy.session_id()
                    authorized = (session == row["session"] if session is not None else
                                  _secret_matches(data.get("status_sha256"), secret[7:]))
                    if authorized and _agy_origin_live(self.state, row, data):
                        return {"notification_id": notice, "wait_timed_out": False,
                                "notification": _agy_watch_status(self.state, db, row)}
            rows = delivery_rows(db, notice=notice)
            row = rows[0] if rows else None
            if (row is None or row["host"] != call.caller.family or row["conn"] != call.log.connection_id
                    or row["channel"] != "event_wake" or not valid_subscription(self.state, row)
                    or row["delivery_state"] not in ("claimed", "host_received", "delivery_unknown", "consumed")):
                raise ToolError("binding_mismatch", "Notification does not belong to the originating host connection.")
            claim = load_json(row["claim"]) if row["claim"] else {}
            if row["host"] == "agy":
                data = load_json(row["context"])
                session = agy.session_id()
                authorized = (session == row["session"] if session is not None else
                              data.get("claim_sha256") and _secret_matches(
                                  sha256(agy_read_key(claim.get("token", "")).encode()).hexdigest(), secret))
                if not authorized or not _agy_origin_live(self.state, row, data):
                    raise ToolError("binding_mismatch", "The Antigravity conversation could not be verified.")
            recipient = _origin_recipient(row, call.log.connection_id)
            if claim.get("recipient") != asdict(recipient):
                raise ToolError("binding_mismatch", "Notification claim does not match this reader.")
            item = item_for(row)
            if not current_event(db, row):
                item = {**item, "reason": "original_revision_superseded"}
                item.pop("request_id", None)
                item.pop("generation", None)
        extra = {**asdict(scope(row)), "notification_id": notice, "wait_timed_out": False,
                 "delivery_state": row["delivery_state"]}

        def fits(candidate):
            return CODEX_CEILING_BYTES is None or len(_tool_body(call.rpc_id, candidate | extra, False)) <= CODEX_CEILING_BYTES

        try:
            body, _ = render.notification_body(item, fits=fits)
        except render.NotificationBudgetError as exc:
            raise ToolError(exc.code, str(exc)) from exc
        if row["delivery_state"] != "consumed":
            call.watch_read = notice
            call.host_session, call.host_context = recipient.session, recipient.context
            call.delivery_proofs = [notice]
            if not interaction(row):
                def consume(tx, inv, output):
                    if (_full_write(output) and output.get("notification_id") == notice
                            and publication_delivery(self.state, tx, inv, notice, recipient, claim["token"],
                                                     ("claimed", "host_received", "delivery_unknown"))):
                        self.state.notification_store.consume(tx, notice, recipient, invocation_id=inv.invocation_id,
                                                            claim_token=claim["token"])

                call.publish_effect = consume
            needs_persistence(call)
        return body | extra

    def _scheduled_read(self, call, ticket):
        from chancery.state.modeb_audit import _full_write, needs_persistence

        with self.state.read() as db:
            row = subscription(db, ticket)
            if (row is None or row["host"] != "dsh" or row["channel"] != "scheduled_check"
                    or row["conn"] != call.log.connection_id or not valid_subscription(self.state, row)):
                return None
            pending = [event for event in delivery_rows(db, ticket=ticket)
                       if current_event(db, event) and event["delivery_state"] in ("pending", "not_sent",
                                                                                   "claimed", "delivery_unknown")]
        read = render.notification_entry(ticket)
        reply = {**asdict(scope(row)), "notification_id": ticket, "wait_timed_out": False,
                 "read": render.wait_entry(asdict(scope(row))), "state": "no_new_event"}
        advice = render.scheduled_check_reply({}, operation_running=bool(row["active"]), subscription_state=row["state"],
                                              interval_seconds=load_json(row["schedule"]).get("progress_interval_seconds"))
        if not pending:
            return reply | advice
        target = pending[0]
        notice = target["notification_id"]
        lease = self.state.leases.try_acquire("host", f"delivery:{notice}")
        if lease is None:
            return {**reply, **advice, "state": "check_in_progress"}
        recipient = _origin_recipient(row, call.log.connection_id)
        store = self.state.notification_store
        call.schedule_read = ticket
        needs_persistence(call)
        try:
            with self.state.write() as tx:
                updated = delivery_rows(tx._db, notice=notice)
                claim = None
                if updated and valid_subscription(self.state, updated[0]) and current_event(tx._db, updated[0]):
                    call.ensure_durable(tx, ref=scope(row))
                    store.recover_delivery(tx, notice, lease=lease)
                    claim = store.claim_delivery(tx, notice, recipient, lease=lease)
                    if claim is None:
                        updated = delivery_rows(tx._db, notice=notice)
            if claim is None:
                lease.release()
                return {**reply, **advice, "state": updated[0]["delivery_state"] if updated else "no_new_event"}
        except BaseException:
            lease.release()
            raise

        call.delivery_proofs = [notice]

        def publish(tx, inv, output):
            if not publication_delivery(self.state, tx, inv, notice, recipient, claim.token,
                                        ("claimed", "delivery_unknown")):
                return
            size, written = output["frame_bytes"], output["bytes_written"]
            exact = inv.schedule_reply and _full_write(output)
            if not inv.schedule_reply:
                written = 0
            store.record_delivery(tx, claim, DeliveryReceipt(written, max(1, size), exact, written == 0), lease=lease)
            if exact and not interaction(target):
                store.consume(tx, notice, recipient, invocation_id=inv.invocation_id, claim_token=claim.token)

        call.publish_effect = publish
        call.finalizers.append(lease.release)
        item = item_for(target)
        return {**reply, **advice, **item, "read": read, **({"next_read": read} if len(pending) > 1 else {})}

    @staticmethod
    def record_reply(call, body):
        from chancery.api.receipts import claude_wakeups

        if call.schedule_read:
            call.schedule_reply = body.get("notification_id") == call.schedule_read and "event" in body
        if any(claude_wakeups(body)):
            call.claude_wakeup = True
            call.record_host_reply(fingerprint(body), None)
