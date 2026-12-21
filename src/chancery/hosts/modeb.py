"""Mode B subscription binding and wire receipts shared by the host adapters."""

from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import os
from secrets import compare_digest, token_urlsafe
import sqlite3
from threading import Lock
from time import monotonic, time_ns

from chancery.api.caller_sessions import claude_session_id
from chancery.common import ToolError, dumps, fingerprint
from chancery.state import StateBusy, StateError
from chancery.state.modeb_locks import LeaseIdentity
from chancery.state.modeb_projection import dsh_journal_diagnostic, terminal_stop_reason
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import (
    DeliveryReceipt, ModeBError, RecipientProof, Ref, Subscription, is_interaction_event, read_claim_matches,
    read_turn_config, resolve_ref,
)
from chancery.state.types import agy_read_key
from . import CODEX_CEILING_BYTES, agy, claude, events, render, wake_plan, write_busy
from .codex_wait import _read_parts, thread_id
from .codex_wire import host_context

_ROWS = """
    SELECT s.*,d.id AS delivery_id,d.notification_id,d.event_key,d.revision,d.state AS delivery_state,
           d.claim,d.receipt,d.consumption,e.facts AS event_facts,t.task_id,o.operation_id,o.provider,o.active,
           o.business,o.facts AS operation_facts,o.selection,o.accepted_us,b.turn_id,
           b.connection_id AS turn_connection,b.config AS turn_config,
           b.terminal_kind,b.terminal_basis,b.terminal_us,b.attribution,b.progress AS task_progress,a.published_seq,
           (SELECT json_extract(i.binding,'$.kind') FROM interaction i WHERE i.op=o.id AND i.part='request'
            AND i.request_id=json_extract(e.facts,'$.request_id')) AS request_kind,
           a.output_json AS origin_output
    FROM subscription s JOIN operation o ON o.id=s.op
    JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
    JOIN call_audit a ON a.invocation_id=s.origin LEFT JOIN turn b ON b.op=o.id
    LEFT JOIN delivery d ON d.sub=s.id AND d.op=s.op
    LEFT JOIN delivery e ON e.id=d.event AND e.op=d.op AND e.state='event'
         AND (e.event_key,e.revision)=(d.event_key,d.revision)
"""


def _scheduled_advice(state, row):
    schedule = load_json(row["schedule"])
    interval = schedule.get("progress_interval_seconds")
    advice = render.scheduled_check_reply({}, operation_running=bool(row["active"]),
                                          subscription_state=row["state"], interval_seconds=interval)
    public = advice["scheduled_check"]
    public["next_at"] = None
    if public["allow_reschedule"]:
        now = time_ns() // 1000
        next_due = schedule.get("next_due_us", 0)
        if next_due <= now:
            with state.write(notify=False) as tx:
                current = subscription(tx._db, row["ticket"])
                if current["state"] != "active" or not current["active"]:
                    return _scheduled_advice(state, current)
                schedule = load_json(current["schedule"])
                next_due = schedule.get("next_due_us", 0)
                if next_due <= now:
                    next_due = now + interval * 1_000_000
                    tx._db.execute("UPDATE subscription SET schedule=? WHERE id=?",
                                   (dumps({**schedule, "next_due_us": next_due}), current["id"]))
        public["next_at"] = datetime.fromtimestamp(next_due / 1_000_000, UTC).isoformat().replace("+00:00", "Z")
    public["revision"] = fingerprint([row["ticket"], row["state"], public["next_at"]])
    return advice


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
            and subscription_epoch_matches(state, row))


def subscription_epoch_matches(state, row):
    return load_json(row["binding"]).get("install_epoch") == state.generation.install_epoch


def origin_flushed(row):
    if row["published_seq"] is None:
        return False
    from chancery.state.modeb_audit import _full_write

    return _full_write(load_json(row["origin_output"]))


def catch_up_terminal(store, tx, row):
    """subscribe already backfills every published revision. Recover a missing
    terminal event only from a settled, bound turn, never from task phase alone.
    """
    kind = row["terminal_kind"]
    if row["active"] or not kind or not row["turn_id"] or not row["terminal_basis"]:
        return
    if tx._db.execute("""
        SELECT 1 FROM delivery WHERE op=? AND state='event'
        AND event_key IN ('completed','failed','answer_final') LIMIT 1
    """, (row["op"],)).fetchone():
        return
    store.publish_event(tx, scope(row), "completed" if kind == "completed" else "failed",
                        "terminal", {"kind": kind}, recorded_us=row["terminal_us"])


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


def suppress_duplicate_completion(db, row):
    db.execute("""
        UPDATE delivery SET state='suppressed'
        WHERE sub=? AND state IN ('pending','not_sent') AND event IN (
            SELECT id FROM delivery WHERE op=? AND state='event' AND event_key IN ('completed','answer_final')
              AND json_extract(facts,'$.reason') IS NULL
        )
    """, (row["id"], row["op"]))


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


def recipient_alert(state, rows, settings=None):
    """Resolve the recipient's own meter outside the claim transaction. Never guess a mixed route."""
    from chancery.agents.quota_alerts import lead
    from chancery.agents.quota_service import QuotaService
    from chancery.agents.routes import resolve_routes
    from chancery.api.identity import CallerIdentity
    from chancery.native.env import clean_child_env
    from chancery.policy.overrides import admission_view
    from chancery.policy.selection import RouteBinding
    from chancery.policy.store import policy_read
    from .cli import HOOK_SETTINGS

    settings = settings if settings is not None else HOOK_SETTINGS.get() or {}
    try:
        scopes = {(row["host"], load_json(row["selection"]).get("route_id")) for row in rows}
        if len(scopes) != 1:
            return None
        host, route = scopes.pop()
        model = settings.get("caller_model")
        if host not in ("kimi", "codex", "agy") or host == "agy" and not model:
            return None
        service = settings.get("quota_service")
        if service is None:
            env = clean_child_env()
            routes = resolve_routes(settings, env=env, include_agy=True)
            service = QuotaService(routes, RouteBinding.from_settings({**settings, "route_id": route}),
                                   state=state, env=env)
            if host == "agy" and (not settings.get("quota_route_digest")
                                  or agy.quota_route(service) != settings["quota_route_digest"]):
                return None
        if service.binding.route_id != route:
            return None
        with policy_read(state) as (snapshot, db):
            policy = admission_view(snapshot, db).document
            alert = lead(service, policy, db, CallerIdentity(host, "session"), model=model,
                         catalog_path=snapshot.catalog_path)
            return alert if alert["level"] in ("warn", "pause") else None
    except (ToolError, StateError, sqlite3.Error, OSError, ValueError, KeyError):
        return None  # Optional evidence must never prevent task delivery.


def item_for(row):
    facts = load_json(row["event_facts"])
    ref = asdict(scope(row))
    terminal = row["terminal_kind"]
    basis = load_json(row["terminal_basis"]) if row["terminal_basis"] else {}
    attribution = load_json(row["attribution"]) if row["attribution"] else {}
    key = row["event_key"]
    event = "needs_interaction" if interaction(row) or key == "diagnostic" else "completed" if key == "answer_final" else key
    if key == "failed" and terminal in ("cancelled", "canceled", "interrupted", "closed", "stopped"):
        event = "completed"
    journal_error = (dsh_journal_diagnostic(row["operation_facts"])
                     if ref["provider"] == "dsh" and event in ("completed", "failed") else {})
    if journal_error:
        event = "failed"
    settled_reason = facts.get("reason") if key == "completed" and ref["provider"] == "codex" else None
    final = attribution.get("final") is True and not settled_reason
    state = facts.get("state") or ("completed" if row["business"] == "succeeded" else row["business"])
    answer_pending = event == "completed" and terminal == "completed" and not final and (
        (ref["provider"] != "codex" or bool(row["active"])) or settled_reason == "native_final_answer_missing"
    )
    item = {**ref, **facts, "event": event, "event_revision": row["revision"], "state": state,
            "prompt_terminal": event in ("completed", "failed") and terminal is not None,
            "final": final, "terminal_kind": terminal,
            "stop_reason": terminal_stop_reason(basis),
            "read": render.wait_entry(ref)}
    if answer_pending:
        item["answer_pending"] = True
    if interaction(row) and row["request_kind"]:
        item["kind"] = row["request_kind"]
    if not final and terminal is not None:
        terminal_reason = {
            "failed": "native_turn_failed", "cancelled": "native_cancelled", "canceled": "native_cancelled",
            "interrupted": "native_cancelled",
        }.get(terminal)
        item["final_reason"] = settled_reason or attribution.get("reason") or terminal_reason or basis.get("reason")
    if settled_reason and attribution.get("final"):
        item["superseded"] = True
        attribution = {**attribution, "final": False, "reason": settled_reason}
    if attribution and event in ("completed", "failed"):
        item["answer_attribution"] = attribution
    if ref["provider"] == "dsh" and event in ("completed", "failed"):
        item["business_outcome"] = row["business"]
    if ref["provider"] == "agy" and basis.get("reason") == "endpoint_warning_unverified":
        item["business_state"] = row["business"]
        item["business_outcome"] = {"state": row["business"], "reason": basis["reason"]}
    if ref["provider"] == "agy" and basis.get("reason") == "agy_usage_limit_reached":
        item.update(business_outcome="failed", final_reason=basis["reason"])
        if duration := basis.get("source_ref", {}).get("resets_in"):
            item["resets_in"] = duration
    if journal_error:
        item["diagnostic"] = journal_error
        if key != "failed":
            item["superseded"] = True
    elif event == "failed" and (diagnostic := render.terminal_diagnostic(basis)):
        item.setdefault("diagnostic", diagnostic)
    if key == "diagnostic":
        item["kind"] = "diagnostic"
        if reason := facts.get("reason"):
            item["diagnostic"] = {"code": reason}
            if method := (facts.get("source_ref") or {}).get("method"):
                item["diagnostic"]["method"] = method
            item["diagnostic_summary"] = render.diagnostic_summary(item["diagnostic"])
    if key == "stuck":
        item["hint"] = render.action_hint(item)
    if label := load_json(row["selection"]).get("label"):
        item["label"] = label
    if row["turn_config"] is not None and event != "needs_interaction":
        configuration = read_turn_config(
            row["turn_config"], row["selection"], row["operation_id"], row["turn_connection"],
        )
        if isinstance(configuration.get("effective"), dict):
            configuration["effective"].pop("program", None)
        item["turn_configuration"] = configuration
    if event in ("observation_ended", "start_unconfirmed", "start_failed"):
        item["observation_end_basis"] = facts.get("source_ref")
    if event == "start_failed":
        basis = load_json(row["operation_facts"]).get("outcome_basis", {})
        if reason := basis.get("reason"):
            item["diagnostic"] = {"code": reason, **basis.get("diagnostic", {})}
            item["write_status_scope"] = "business_action"
    return item


def current_event(db, row):
    if not interaction(row):
        if (row["provider"] == "dsh" and row["event_key"] in ("completed", "answer_final")
                and dsh_journal_diagnostic(row["operation_facts"])):
            return False
        if row["event_key"] == "stuck":
            quiet = wake_plan.quiet_revision(db, row)
            return quiet is not None and quiet[0] == row["revision"]
        if row["event_key"] == "progress":
            return bool(row["active"]) and row["terminal_kind"] is None and not db.execute("""
                SELECT 1 FROM delivery latest WHERE op=? AND event_key='progress' AND state='event'
                AND id>(SELECT event FROM delivery WHERE id=?) LIMIT 1
            """, (row["op"], row["delivery_id"])).fetchone()
        return row["event_key"] != "interaction_status" and (
            row["event_key"] != "answer_final" or row["terminal_kind"] is not None
        )
    facts = load_json(row["event_facts"])
    request = facts.get("request_id")
    if request is None and row["event_key"].startswith("interaction:"):
        request = row["event_key"].partition(":")[2]
    if request is None or not row["active"] or row["terminal_kind"] is not None:
        return False
    saved = db.execute("""
        SELECT state,generation FROM interaction i WHERE op=? AND part='request' AND request_id=?
        AND NOT EXISTS (SELECT 1 FROM action a WHERE a.op=i.op AND a.interaction=i.id
                        AND a.kind='reply' AND a.phase='unknown')
        AND NOT EXISTS (SELECT 1 FROM delivery e WHERE e.op=i.op AND e.state='event'
            AND e.event_key='interaction_status' AND json_extract(e.facts,'$.request_id')=i.request_id)
    """, (row["op"], request)).fetchone()
    return (saved is not None and saved["state"] in ("pending", "open", "needs_interaction")
            and str(saved["generation"]) == str(facts.get("generation", row["revision"]))
            and not db.execute("""
                SELECT 1 FROM delivery newer WHERE newer.op=? AND newer.state='event'
                AND newer.event_key='needs_interaction' AND json_extract(newer.facts,'$.request_id')=?
                AND newer.id>(SELECT event FROM delivery WHERE id=?) LIMIT 1
            """, (row["op"], request, row["delivery_id"])).fetchone())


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
    from .watch_identity import collect_identity

    return collect_identity(host, os.environ).session_id


def _agy_owner_matches(row, data):
    if not isinstance(data, dict):
        return False
    if "owner" in data:
        owner = data["owner"]
        return isinstance(owner, str) and agy.matches_owner(owner)
    return row["level"] == "session" and bool(row["session"]) and row["session"] == data.get("configured_session")


def _agy_origin_live(state, row, data):
    try:
        if not _agy_owner_matches(row, data):
            return False
        return state.host_lease_matches(f"agy-origin:{row['conn']}", LeaseIdentity(**data["lease"]))
    except (OSError, StateError, ValueError, TypeError, KeyError) as exc:
        raise ToolError("watch_unavailable", "The original Antigravity connection is temporarily unverifiable.") from exc


def _secret_matches(proof, value):
    return bool(proof and value and compare_digest(sha256(value.encode()).hexdigest(), proof))


def hook_audit(tx, *, tool, host, connection, session=None, context=None, ref=None, nonce=None, failure=None,
               receipt=None, wire_sha=None, lineage=None, observations=(), queue_receipt=None):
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
        if receipt.flushed and observations:
            output["host_observations"] = observations
    if wire_sha is not None:
        output["wire_sha256"] = wire_sha
    if queue_receipt is not None:
        output["queue_receipt"] = queue_receipt
    if failure:
        output["code"] = failure
    tx.publish_call_audit(invocation, output, classification="failure" if failure else None)
    return True


def claude_hook_key(tool, tool_id):
    return "hook/" + fingerprint([tool, tool_id])


def agy_watch_key(ticket):
    return f"wait/agy-watch.{ticket}"


def _agy_watch_status(state, db, row):
    from .modeb_watch import WATCH_SECONDS

    bound = valid_subscription(state, row) and row["level"] == "session"
    live = read_meta(db, "host", agy_watch_key(row["ticket"])) if bound else None
    running = False
    reason = {"pending_binding": "awaiting_native_binding", "active": "watch_inactive",
              "paused": "subscription_paused", "closed": "subscription_closed"}[row["state"]]
    started = load_json(row["binding"]).get("watch_started_at")
    watch_current = (isinstance(started, str)
                     and datetime.fromisoformat(started) + timedelta(seconds=WATCH_SECONDS["agy"]) > datetime.now(UTC))
    if (live and watch_current and live["install_epoch"] == state.generation.install_epoch
            and (live["conn"], live["session"], live["context"]) == (row["conn"], row["session"], row["context"])):
        try:
            running = state.host_lease_matches(f"watch:{row['ticket']}", LeaseIdentity(**live["lease"]))
        except (OSError, StateError, ValueError, TypeError, KeyError):
            reason = "watch_unavailable"
        if running:
            reason = "session_bound"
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
        self._settings = settings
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
        lease = None
        try:
            with self._mutex:
                self._watch_origin_closed = True
                lease, self._agy = self._agy, None
                if lease is not None:
                    lease.release(defer_cleanup=True)
        finally:
            if lease is not None:
                self.state.changes.publish(host_only=True)

    def stop(self):
        try:
            self.close_watch_origin()
        finally:
            try:
                self._observer.stop()
            finally:
                with self._mutex:
                    self._closed = True
                    lease, self._lease = self._lease, None
                    if lease is not None:
                        lease.release()
                if lease is not None:
                    self.state.changes.publish(host_only=True)

    def begin(self, call, args):
        from chancery.state.modeb_audit import needs_persistence, wait_facts, wait_lease_key
        from .modeb_codex import callee_thread

        if call.caller.source == "conflict":
            return
        if self.claude and call.caller.family == "claude":
            self._claude_identity(call)
        if call.caller.family == "agy":
            call.agy_owner = agy.native_owner
            call.caller_model = args.get("caller_model")
        if not (thread := thread_id(call)):
            return
        call.host_session, call.host_context = thread, self.context
        if self.codex is None or call.tool != "wait" or "notification_id" in args:
            return
        zero_wait = args.get("seconds", 25) == 0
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
        try:
            with self.state.write(notify=False, timeout=.01 if zero_wait else None) as tx:
                lease.verify()
                needs_persistence(call, "host_proof")
                call.ensure_durable(tx)
                tx.put_meta("host", f"wait/{call.invocation_id}",
                            wait_facts(self.state, self.connection, thread, self.context, bindings, lease))
        except (StateBusy, sqlite3.OperationalError, ModeBError) as exc:
            busy = isinstance(exc, StateBusy) or (exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc))
            if not (zero_wait and busy):
                raise
            return
        call.host_wait_registered = True
        self.state.changes.publish(host_only=True)

    def _claude_identity(self, call, *, defer_busy=True):
        from chancery.api.caller_sessions import HOOK_OBSERVATION_AGE

        tool_id = call.host_meta("claudecode/toolUseId")
        if not tool_id:
            return
        key = claude_hook_key(call.tool, tool_id)
        with self.state.read() as db:
            pre = read_meta(db, "caller", key)
        cutoff = time_ns() // 1000 - int(HOOK_OBSERVATION_AGE.total_seconds() * 1_000_000)
        if (not pre or pre["install_epoch"] != self.state.generation.install_epoch or pre["observed_us"] < cutoff
                or pre.get("conn") not in (None, self.connection) or pre.get("claim_id") is not None):
            return
        session = claude_session_id(pre.get("session"))
        if session is None:
            return
        try:
            with self.state.write(notify=False, timeout=claude.READ_WRITE_TIMEOUT) as tx:
                if read_meta(tx._db, "caller", key) != pre:
                    return
                tx.put_meta("caller", key, {**pre, "conn": self.connection, "claim_id": call.invocation_id})
        except (sqlite3.OperationalError, ModeBError) as exc:
            if not defer_busy or not (exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc)):
                raise
            call.claude_identity_retry = True
            return
        call.claude_hook_session_id = session
        if call.claude_process_session_id in (None, session):
            call.claude_pre_key = key
            call.host_session, call.host_context = session, session

    def _claim_claude_identity(self, tx, call):
        key = getattr(call, "claude_pre_key", None)
        pre = read_meta(tx._db, "caller", key) if key else None
        return (pre is not None and pre["install_epoch"] == self.state.generation.install_epoch
                and pre.get("session") == call.host_session and pre.get("conn") == self.connection
                and pre.get("claim_id") == call.invocation_id)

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
        late_claude = host == "claude" and self.claude and getattr(call, "claude_identity_retry", False)
        if late_claude:
            claude.retry_busy(monotonic() + claude.REGISTRATION_SECONDS,
                              lambda: self._claude_identity(call, defer_busy=False))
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
            interval_row = db.execute("""
                SELECT json_extract(prior.selection,'$.progress_interval_seconds')
                FROM operation current JOIN operation prior ON (prior.task,prior.provider)=(current.task,current.provider)
                WHERE current.operation_id=? AND prior.id<=current.id
                  AND json_extract(prior.selection,'$.progress_interval_seconds') IS NOT NULL
                ORDER BY prior.id DESC LIMIT 1
            """, (ref.operation_id,)).fetchone()
            interval = interval_row[0] if interval_row is not None else None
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

            def register(timeout=None):
                with self.state.write(timeout=timeout) as tx:
                    if host == "claude" and not self._claim_claude_identity(tx, call):
                        return None
                    call.ensure_durable(tx, ref=resolved.ref)
                    if late_claude:
                        # The task's original capacity attribution is already committed.
                        # Enrich only this unpublished host response's own proof.
                        tx._db.execute("""
                            UPDATE call_audit SET identity_json=json_set(
                                identity_json,'$.host_session',?,'$.host_context',?)
                            WHERE invocation_id=? AND published_seq IS NULL
                              AND json_extract(identity_json,'$.host_session') IS NULL
                        """, (session, context, call.invocation_id))
                    ticket = self.state.notification_store.subscribe(tx, Subscription(
                        resolved.ref, call.invocation_id, connection, host, key, level, session, context, channel,
                        schedule=options,
                    ))
                    return subscription(tx._db, ticket)

            try:
                row = (claude.retry_busy(monotonic() + claude.REGISTRATION_SECONDS,
                                         lambda: register(claude.READ_WRITE_TIMEOUT))
                       if host == "claude" else register())
            except ModeBError as exc:
                if exc.code != "task_closed":
                    raise
                return None
            if row is None:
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
        if call.tool in ("status", "wait") and call.caller.family in ("kimi", "dsh") and not body.get("notification_id"):
            for head in (body, *body.get("needs_interaction", ())):
                if head.get("provider") == "codex" and not head.get("pending_requests_limitation"):
                    requests = [request for request in head.get("pending_requests", ())
                                if request.get("respondable") and request.get("request_read")]
                    if len(requests) == 1:
                        head["hint"] = render.interaction_hint(requests[0])
        if call.tool == "tasks" and body.get("scope_basis") == "connection":
            reason = "session_id_unavailable"
            if call.claude_process_session_id is not None:
                reason = "session_id_mismatch" if call.claude_hook_session_id is not None else "hook_unverified"
            body = {**body, "scope_reason": reason}
        if (call.tool in ("dispatch", "followup") and all(body.get(key) for key in ("task_id", "operation_id", "provider"))):
            fallback = {"mode": "wait_only", "host": call.caller.family, "bound": False, "can_end_turn": False,
                        "events": [], "read": render.wait_entry(body),
                        "reason": "agy_origin_unverified" if call.caller.family == "agy" else "host_channel_unverified",
                        "hint": "请留在当前会话，用回执中的 wait 入口读取原操作。"}
            registration = self._registration(call, body)
            if registration is not None:
                row, claim, secret = registration
                fallback = self._receipt(call, body, row, fallback, claim, secret)
            body = {**body, "notification": fallback}
        if call.tool in events.READ_TOOLS and not body.get("notification_id"):
            if self.codex is not None and thread_id(call):
                self._record_codex_read(call, body)
            elif self.claude and call.caller.family == "claude":
                self._record_claude_watch_status(call, body)
                if call.host_session:
                    self._record_claude_read(call, body)
            elif call.caller.family == "agy" and call.tool in ("status", "wait"):
                self._record_agy_status(call, body, agy.session_id())
        if (call.tool == "respond" and self.claude and call.caller.family == "claude" and call.host_session
                and not body.get("replayed") and body.get("write_status") == "written"):
            with self.state.read() as db:
                sub = db.execute(_ROWS + """
                    WHERE o.operation_id=? AND o.active=1 AND s.host='claude' AND s.session=? AND s.context=?
                    AND s.state='active' LIMIT 1
                """, (body.get("operation_id"), call.host_session, call.host_context)).fetchone()
                if sub is not None and origin_flushed(sub) and valid_subscription(self.state, sub):
                    body = {**body, "claude_wakeup": claude._receipt(call, sub, body, arm=True)}
        if (self.codex is not None and call.host_session and thread_id(call)
                and call.tool in ("dispatch", "followup", "status", "wait") and not body.get("notification_id")):
            from .modeb_codex import completion_status

            for item in events.rpc_bodies(body):
                if item.get("provider") == "codex" or not item.get("operation_id"):
                    continue
                status = completion_status(self.state, item["operation_id"], call.host_session, self.context)
                if status is not None:
                    item["completion_notification"] = {**status, **events.ref(item)}
        return body

    def _record_agy_status(self, call, body, session):
        with self._mutex:
            if self._agy is None:
                return
            identity = self._agy.identity
        try:
            if not self.state.host_lease_matches(f"agy-origin:{call.log.connection_id}", identity):
                return
        except (OSError, StateError):
            return
        proof = asdict(identity)
        with self.state.read() as db:
            for item in events.rpc_bodies(body):
                if not item.get("operation_id"):
                    continue
                found = db.execute("""
                    SELECT s.ticket FROM subscription s JOIN operation o ON o.id=s.op
                    WHERE o.operation_id=? AND s.host='agy' AND s.conn=?
                """, (item["operation_id"], call.log.connection_id)).fetchone()
                if found and (row := subscription(db, found[0])) is not None:
                    # This request is already on the originating MCP connection.
                    # Match its own lease instead of walking the process tree again.
                    if load_json(row["context"]).get("lease") == proof:
                        if session is None:
                            item["notification"] = {
                                "mode": "wait_only", "host": "agy", "state": "binding_unverified",
                                "bound": False, "can_end_turn": False, "reason": "agy_conversation_unverified",
                                "read": render.wait_entry(item),
                            }
                        elif row["session"] == session:
                            item["notification"] = _agy_watch_status(self.state, db, row)

    def _receipt(self, call, body, row, fallback, claim, secret):
        host, ticket = row["host"], row["ticket"]
        if host == "agy":
            if row["state"] == "pending_binding" and not claim:
                return fallback
            from chancery.agents.models import model_catalog_path
            from chancery.agents.quota import agy_quota_group

            model = getattr(call, "caller_model", None) or self._settings.get("caller_model")
            if model and not agy_quota_group(model, override_path=model_catalog_path(self.state.root)):
                model = None
            receipt = agy.receipt(body, row, self.command, self.state_dir, events.EVENT_KINDS,
                                  claim=claim, status=secret, caller_model=model,
                                  quota_service=self._settings.get("quota_service"))
            with self.state.read() as db:
                return receipt | _agy_watch_status(self.state, db, row)
        if row["channel"] == "scheduled_check":
            read = render.notification_entry(ticket)
            advice = _scheduled_advice(self.state, row)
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
            from .modeb_claude import watch_until_us

            binding = load_json(row["binding"])
            until = datetime.fromtimestamp(watch_until_us(row, binding) / 1_000_000, UTC)
            if until <= wake_plan.now() and not binding.get("watch_rehang_due"):
                return {**fallback, "reason": "watch_expired"}
            if row["origin"] == call.invocation_id:
                body["claude_wakeup"] = _receipt(call, row, body, arm=True)
            return {**fallback, "mode": "event_wake", "bound": True, "can_end_turn": True,
                    "events": list(events.EVENT_KINDS), "ticket": ticket, "reason": "observe_original",
                    "hint": CLAUDE_END_TURN, "watch_until": until.isoformat().replace("+00:00", "Z")}
        from .modeb_codex import completion_status, stop_observed

        bound = stop_observed(self.state, self.context)
        status = completion_status(self.state, row["operation_id"], call.host_session, self.context) if bound else None
        return {**fallback, "mode": "event_wake", "bound": True, "can_end_turn": bound,
                "events": list(events.EVENT_KINDS), "ticket": ticket,
                "reason": status["reason"] if status is not None else "hook_stop_unobserved"}

    def _record_codex_read(self, call, body):
        from .modeb_codex import callee_thread

        if CODEX_CEILING_BYTES is None or not (
            parts := list(_read_parts(body, call.tool, turn_id=call.request_scope.get("turn_id")))
        ):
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

    def _record_claude_watch_status(self, call, body):
        from .modeb_watch import _record_watch

        session = call.host_session or call.claude_process_session_id
        if session is None:
            return
        bindings = {}
        with self.state.read() as db:
            for item in events.rpc_bodies(body):
                op = item.get("operation_id")
                if op is None:
                    continue
                row = db.execute(_ROWS + """
                    WHERE o.operation_id=? AND s.host='claude' AND s.session=?
                      AND (s.conn=? OR (? IS NOT NULL AND s.context=?)) AND s.state='active' LIMIT 1
                """, (op, session, self.connection, call.host_session, call.host_context)).fetchone()
                if row is not None and subscription_epoch_matches(self.state, row) and origin_flushed(row):
                    bindings[op] = row
        for item in events.rpc_bodies(body):
            row = bindings.get(item.get("operation_id"))
            if row is None:
                continue
            binding = load_json(row["binding"])
            previous = binding.get("watch_instance_id")
            if previous and previous != binding.get("watch_last_exit", {}).get("instance_id"):
                if lease := self.state.leases.try_acquire("host", f"watch:{row['ticket']}"):
                    with lease:
                        _record_watch(self.state, row, lease)
                        _record_watch(self.state, row, lease, reason="watch_rehang")
                    with self.state.read() as db:
                        binding = load_json(subscription(db, row["ticket"])["binding"])
            if binding.get("watch_loss_count"):
                item["claude_watch"] = {"loss_count": binding["watch_loss_count"],
                                        "last_loss": binding["watch_last_loss"]}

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
        if thread_id(call):
            from .modeb_codex import read_notice

            return read_notice(self.state, call, notice, offset=offset, settings=self._settings)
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
            superseded_dsh = (row is not None and row["provider"] == "dsh"
                              and row["event_key"] in ("completed", "answer_final")
                              and bool(dsh_journal_diagnostic(row["operation_facts"])))
            if (row is None or row["host"] != call.caller.family or row["conn"] != call.log.connection_id
                    or row["channel"] != "event_wake" or not subscription_epoch_matches(self.state, row)
                    or not (row["state"] == "active" or row["state"] == "closed"
                            and (row["delivery_state"] == "consumed" or superseded_dsh))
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
                item = {**item, "reason": "original_revision_superseded", "superseded": True}
                item.pop("request_id", None)
                item.pop("generation", None)
        extra = {**asdict(scope(row)), "notification_id": notice, "wait_timed_out": False,
                 "delivery_state": row["delivery_state"], "superseded": item.get("superseded", False)}

        def fits(candidate):
            return CODEX_CEILING_BYTES is None or len(_tool_body(call.rpc_id, candidate | extra, False)) <= CODEX_CEILING_BYTES

        try:
            body, _ = render.notification_body(item, fits=fits)
            body = render.fit_quota_alert(body, recipient_alert(self.state, [row], self._settings), fits)
        except render.NotificationBudgetError as exc:
            raise ToolError(exc.code, str(exc)) from exc
        if row["delivery_state"] != "consumed":
            call.watch_read = notice
            call.host_session, call.host_context = recipient.session, recipient.context
            call.delivery_proofs = [notice]
            if not superseded_dsh and (not interaction(row) or row["host"] in ("kimi", "dsh")):
                # A native watch read acknowledges the delivered reminder. The request remains open.
                def consume(tx, inv, output):
                    if (_full_write(output) and output.get("notification_id") == notice
                            and publication_delivery(self.state, tx, inv, notice, recipient, claim["token"],
                                                     ("claimed", "host_received", "delivery_unknown"))):
                        if self.state.notification_store.consume(tx, notice, recipient, invocation_id=inv.invocation_id,
                                                                 claim_token=claim["token"]):
                            saved = subscription(tx._db, row["ticket"])
                            if (not saved["active"] and item["event"] in ("completed", "failed")
                                    and item["prompt_terminal"]
                                    and not item.get("answer_pending") and not item.get("superseded")):
                                tx._db.execute("UPDATE subscription SET state='closed' WHERE id=?", (saved["id"],))

                call.publish_effect = consume
            needs_persistence(call)
        return body | extra

    def _scheduled_read(self, call, ticket):
        from chancery.state.modeb_audit import _full_write, needs_persistence

        with self.state.read() as db:
            row = subscription(db, ticket)
            if (row is None or row["host"] != "dsh" or row["channel"] != "scheduled_check"
                    or row["conn"] != call.log.connection_id or not subscription_epoch_matches(self.state, row)):
                return None
        wake_plan.refresh_progress(self.state, ticket)
        with self.state.read() as db:
            row = subscription(db, ticket)
            pending = [event for event in delivery_rows(db, ticket=ticket)
                       if row["state"] == "active" and current_event(db, event)
                       and event["delivery_state"] in ("pending", "not_sent", "claimed", "delivery_unknown")]
            recovery = wake_plan.recovery_event(self.state, db, row) if row["state"] == "active" else None
        read = render.notification_entry(ticket)
        ref = asdict(scope(row))
        status = {"paused": "check_paused", "closed": "check_closed"}.get(row["state"], "no_new_event")
        if not pending and not row["active"] and row["terminal_kind"] is not None and row["state"] == "active":
            status = "check_closed"
        reply = {**ref, "ref": events.ref(ref), "notification_id": ticket, "wait_timed_out": False,
                 "read": render.wait_entry(ref), "state": status}
        if recovery is not None:
            _, evidence = recovery
            reply.update(state="recovery_in_progress", recovery=evidence["recovery"],
                         prompt_terminal=False, final=False)
        advice = _scheduled_advice(self.state, row)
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
                item = item_for(target)
                if item["event"] == "completed" and item["final"]:
                    suppress_duplicate_completion(tx._db, target)
                current = subscription(tx._db, ticket)
                if not current["active"] and current["terminal_kind"] is not None and not any(
                    event["delivery_state"] in ("pending", "not_sent", "claimed", "delivery_unknown")
                    and current_event(tx._db, event) for event in delivery_rows(tx._db, ticket=ticket)
                ):
                    tx._db.execute("UPDATE subscription SET state='closed' WHERE id=?", (current["id"],))

        call.publish_effect = publish
        call.finalizers.append(lease.release)
        item = item_for(target)
        displayed, _ = render.notification_body(item, fits=lambda _body: True)
        return {**reply, **advice, **displayed, "read": read, **({"next_read": read} if len(pending) > 1 else {})}

    @staticmethod
    def record_reply(call, body):
        from chancery.api.receipts import claude_wakeups

        if call.schedule_read:
            call.schedule_reply = body.get("notification_id") == call.schedule_read and "event" in body
        if any(claude_wakeups(body)):
            call.claude_wakeup = True
            call.record_host_reply(fingerprint(body), None)
