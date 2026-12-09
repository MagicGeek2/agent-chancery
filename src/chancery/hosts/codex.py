"""Codex reminders driven by observed turn boundaries and native task evidence."""

from contextlib import closing, nullcontext, suppress
from dataclasses import dataclass
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import Event, Thread
from time import monotonic, monotonic_ns, sleep
from uuid import uuid4

from chancery.common import ToolError, dumps, fingerprint
from chancery.release import stable_entry
from chancery.state import _open_private, _sync_dir, state_database_exists
from chancery.state.codex_extension import is_callee_thread
from chancery.state.modeb_store import ModeBState
from . import CODEX_CEILING_BYTES, READ_WRITE_TIMEOUT, codex_end, events, notifications, retry_busy, wake_plan, write_busy
from .codex_wait import inspect_waits, prune_waits, thread_id, uuid
from .codex_wire import QUEUE_TIMEOUT, Wire, host_context
from .render import (
    NotificationBudgetError, action_hint, completion_fields, diagnostic_summary, fit_diagnostics, fit_fields, fit_hint,
    interaction_fields, minimum_frame, notification_body, notification_entry, progress_summary, short_action_hint,
    terminal_fields, wait_entry,
)

READ_BATCH = 64
POLL_SECONDS = .15
WAIT_LEASE_RECHECK_SECONDS = 1.0
QUEUE_GRACE_NS = (QUEUE_TIMEOUT + 1) * 1_000_000_000
HOOK_SQLITE_WAIT = .3
PROMPT_RECORD_SECONDS = 4
PROMPT_RETRY_DELAY = .05
STOP_RECORD_SECONDS = 4
INTERRUPT_RECORD_SECONDS = 1.25
UNBOUND_PROMPT_SECONDS = .2
UNBOUND_WRITE_WAIT = .025
STORE_ERRORS = (sqlite3.Error, OSError, RuntimeError)
QUEUE_PREFIX = "机枢院提醒 ["


_WIRE_CONTEXT = """
    json_extract(binding_json,'$.wire.home')=json_extract(?2,'$.home')
    AND json_extract(binding_json,'$.wire.sqlite_home') IS json_extract(?2,'$.sqlite_home')
"""


def _has_subscription(db, thread, context):
    return db.execute(f"""
        SELECT 1 FROM host_subscription WHERE host='codex' AND host_session=?1 AND {_WIRE_CONTEXT} LIMIT 1
    """, (thread, context)).fetchone() is not None


def _delivery(db, notification):
    return db.execute("SELECT * FROM host_delivery WHERE notification_id=? AND host='codex'", (notification,)).fetchone()


def _active(db, thread):
    return db.execute("""
        SELECT d.*,t.host_context FROM host_delivery d JOIN codex_turn t ON t.seq=d.turn_seq
        WHERE d.host='codex' AND d.host_session=? AND d.active=1
    """, (thread,)).fetchone()


def _work_threads(db, context, *, reconcile=False):
    # Transport records can predate unified subscriptions. A closed unified
    # subscription can also still have an outstanding transport or receipt.
    return {row[0] for row in db.execute("""
        SELECT host_session FROM v026_subscription
        WHERE host='codex' AND host_context=?1 AND state='active'
        UNION
        SELECT d.host_session FROM host_delivery d JOIN codex_turn t ON t.seq=d.turn_seq
        WHERE d.host='codex' AND d.active=1 AND t.host_context=?1
        UNION
        SELECT s.host_session FROM v026_subscription s JOIN v026_delivery d USING(ticket)
        WHERE s.host='codex' AND s.host_context=?1 AND s.state<>'active'
          AND d.state IN ('pending','claimed','not_sent','host_received','delivery_unknown')
        UNION
        SELECT s.host_session FROM host_subscription s JOIN operation o USING(task_id,operation_id)
        WHERE s.host='codex'
          AND json_extract(s.binding_json,'$.wire.home')=json_extract(?1,'$.home')
          AND json_extract(s.binding_json,'$.wire.sqlite_home') IS json_extract(?1,'$.sqlite_home')
          AND (?2 OR EXISTS (SELECT 1 FROM host_event e WHERE e.ticket=s.ticket AND e.consumption_json IS NULL)
               OR (NOT EXISTS (
                   SELECT 1 FROM v026_subscription v
                   WHERE (v.provider,v.task_id,v.operation_id)=(o.provider,s.task_id,s.operation_id)
                     AND v.host='codex' AND v.host_session=s.host_session AND v.host_context=?1
                     AND v.channel='event_wake'
               ) AND NOT EXISTS (
                   SELECT 1 FROM v026_task_close c WHERE (c.provider,c.task_id)=(o.provider,s.task_id)
               ) AND NOT EXISTS (
                   SELECT 1 FROM host_event e WHERE e.ticket=s.ticket AND e.event_key='completed'
                     AND e.consumption_json IS NOT NULL
               )))
    """, (context, reconcile))}


def _events(db, thread, notification=None):
    return db.execute("""
        SELECT e.*,i.generation AS interaction_generation,i.state AS interaction_state,
               json_extract(s.binding_json,'$.wire') AS wire_json
        FROM host_event e JOIN host_subscription s USING(ticket)
        LEFT JOIN interaction i ON i.request_id=json_extract(e.observed_json,'$.request_id')
        WHERE s.host='codex' AND s.host_session=?
          AND (? IS NULL OR json_extract(e.delivery_claim_json,'$.notification_id')=?)
        ORDER BY e.rowid
        """, (thread, notification, notification)).fetchall()


def _key(row):
    return row["ticket"], row["event_key"], row["event_revision"]


def _latest_key(row):
    if row["interaction_generation"] is None:
        return _key(row)
    return row["ticket"], row["event_key"], str(row["interaction_generation"])


def _claim(db, key, notification):
    db.execute("UPDATE host_event SET delivery_claim_json=? "
               "WHERE ticket=? AND event_key=? AND event_revision=? AND delivery_claim_json IS NULL",
               (dumps({"notification_id": notification}), *key))


def _event_item(db, row):
    item = json.loads(row["observed_json"])
    if row["interaction_generation"] is not None:
        item["generation"] = int(row["event_revision"])
    item.update(events.reminder_turn_fields(db, item))
    item.update(terminal_fields(item))
    item.update(ref=events.ref(item), read=wait_entry(item))
    if item["event"] == "completed" and not item.get("answer_pending"):
        item.update(completion_fields(item))
    elif not events.request_event(item) and (hint := action_hint(item)):
        item["hint"] = hint
    return item


def _missing_diagnostic(saved, current):
    if (current["event"] in events.SETTLED_KINDS and not saved.get("diagnostic")
            and events.ref(saved) == events.ref(current) and saved.get("state") == current.get("state")):
        return current.get("diagnostic")
    return None


def _bound_context(row):
    wire = json.loads(row["wire_json"])
    return dumps({name: wire[name] for name in ("home", "sqlite_home")})


def _respond_audit(db, thread, action):
    params = (action["task_id"], action["operation_id"], action["turn_id"], thread, action["request_id"],
              action["action_id"], action["attempt_no"], CODEX_CEILING_BYTES)
    return db.execute("""
        SELECT invocation_id,connection_id,json_extract(output_json,'$.frame_bytes') AS frame_bytes
        FROM call_audit INDEXED BY codex_respond_audit
        WHERE provider='kimi' AND tool='respond' AND published_seq IS NOT NULL
          AND (task_id,operation_id,turn_id)=(?,?,?)
          AND json_extract(output_json,'$.client_info.name')='codex-mcp-client'
          AND lower(json_extract(output_json,'$.client_meta.threadId'))=?
          AND json_extract(output_json,'$.request_id')=?
          AND json_extract(output_json,'$.action_id')=?
          AND json_extract(output_json,'$.delivery.attempt_no')=?
          AND json_extract(output_json,'$.delivery.phase') IN ('sent','confirmed')
          AND json_extract(output_json,'$.delivery.write_status')='written'
          AND json_type(output_json,'$.is_error')='false' AND json_type(output_json,'$.flushed')='true'
          AND json_type(output_json,'$.frame_bytes')='integer'
          AND json_extract(output_json,'$.frame_bytes') BETWEEN 1 AND ?
          AND json_extract(output_json,'$.bytes_written')=json_extract(output_json,'$.frame_bytes')
        ORDER BY published_seq DESC LIMIT 1
        """, params).fetchone()


def _reply_evidence(db, thread):
    """Separate who wrote the answer from which generations can skip a reminder."""
    rows = db.execute("""
        SELECT s.ticket,'interaction:' || i.request_id AS event_key,
               CAST(json_extract(a.target_json,'$.generation') AS TEXT) AS event_revision,
               a.task_id,a.operation_id,a.turn_id,a.request_id,
               a.action_id,a.attempt_no,json_extract(a.receipt_json,'$.write_ref') AS write_ref,
               admitted.invocation_id AS admitted_invocation
        FROM host_subscription s JOIN interaction i ON (i.task_id,i.operation_id)=(s.task_id,s.operation_id)
        JOIN action a ON a.scope_key='reply:' || i.operation_id || ':' || i.request_id AND a.kind='reply'
            AND (a.task_id,a.operation_id,a.turn_id,a.request_id)=(i.task_id,i.operation_id,i.turn_id,i.request_id)
            AND a.phase IN ('sent','confirmed')
            AND json_type(a.target_json,'$.generation')='integer'
            AND json_extract(a.target_json,'$.generation')>=1
            AND (json_extract(a.target_json,'$.generation')<i.generation
                OR (json_extract(a.target_json,'$.generation')=i.generation AND i.state='reply_written' AND a.phase='sent'))
            AND json_extract(a.receipt_json,'$.write_status')='written'
        JOIN native_event n ON (n.task_id,n.seq)=(i.task_id,json_extract(a.receipt_json,'$.write_ref.seq'))
            AND (n.operation_id,n.turn_id)=(i.operation_id,i.turn_id)
            AND n.connection_id=json_extract(a.target_json,'$.connection_id')
            AND n.origin='write_receipt' AND n.direction='local'
            AND n.disposition='action_write_receipt'
        LEFT JOIN call_audit admitted ON admitted.invocation_id=json_extract(a.target_json,'$.attempt_invocation_id')
            AND (admitted.task_id,admitted.operation_id,admitted.turn_id)=(a.task_id,a.operation_id,a.turn_id)
            AND admitted.provider='kimi' AND admitted.tool='respond'
            AND json_extract(admitted.output_json,'$.action_id')=a.action_id
            AND json_type(admitted.output_json,'$.admitted')='true'
            AND json_extract(admitted.output_json,'$.client_info.name')='codex-mcp-client'
            AND lower(json_extract(admitted.output_json,'$.client_meta.threadId'))=s.host_session
        WHERE s.host='codex' AND s.host_session=?
        """, (thread,))
    answered, replies = set(), {}
    for row in rows:
        if row["admitted_invocation"]:
            answered.add(_key(row))
        if CODEX_CEILING_BYTES is not None and (audit := _respond_audit(db, thread, row)):
            replies[_key(row)] = {
                "source": "codex_respond", "invocation_id": audit["invocation_id"],
                "connection_id": audit["connection_id"], "frame_bytes": audit["frame_bytes"],
                "action_id": row["action_id"], "attempt_no": row["attempt_no"],
                "generation": int(row["event_revision"]), "write_ref": json.loads(row["write_ref"]),
            }
    return answered, replies


def _settled_keys(rows, replies):
    return {_key(row) for row in rows if row["consumption_json"]} | replies.keys()


def _successors(db, thread, answered, rows):
    """Find newer generations of requests already noticed or answered on the thread."""
    earlier = {(ticket, key): int(rev) for ticket, key, rev in answered}
    for (ticket, key, rev), row in rows.items():
        if key.startswith("interaction:") and row["delivery_claim_json"]:
            identity = ticket, key
            earlier[identity] = min(int(rev), earlier.get(identity, int(rev)))
    rows = db.execute("""
        SELECT s.ticket,i.task_id,i.operation_id,i.turn_id,i.request_id,i.generation,i.state
        FROM host_subscription s JOIN interaction i ON (i.task_id,i.operation_id)=(s.task_id,s.operation_id)
        JOIN operation o ON o.operation_id=s.operation_id AND o.provider='kimi'
        WHERE s.host='codex' AND s.host_session=? AND i.generation>1
        """, (thread,)).fetchall()
    for row in rows:
        ticket, generation = row["ticket"], row["generation"]
        binding = {field: row[field] for field in events.REF_FIELDS}
        key, rev, item = events.interaction_event(binding, row["request_id"], generation)
        if earlier.get((ticket, key), generation) >= generation:
            continue
        yield ticket, (key, rev, item), row["state"] in ("pending", "reply_written", "reply_unknown", "conflict")


def _current_events(state, db, sub, at, *, deadlines=None):
    current = list(events.candidates(db, sub, include_unconfirmed_replies=True))
    scope = {**dict(sub), "provider": None}
    if (task := wake_plan.task_for(db, scope)) is None:
        return current
    scope["provider"] = task["provider"]
    operation = notifications.operation_of(scope)
    if recovery := notifications.operation_recovery(db, state, operation):
        return list(events.recovery_candidates(db, operation, recovery, current))
    if (task["active_operation_id"] != sub["operation_id"]
            or any(item["event"] in events.SETTLED_KINDS or item.get("blocking", True) for _, _, item in current)):
        return current
    origin = events.original(db, operation)
    if origin is not None:
        for key, revision, item in events.live(db, scope, task, origin, at, wake_plan.interval(task), deadlines=deadlines):
            item["progress"] = events.live_progress(db, task["provider"], item)
            current.append((key, revision, item))
    return current


def _thread_events(state, db, thread, context, *, deadlines=None):
    subscriptions = {sub["ticket"]: sub for sub in db.execute(f"""
        SELECT * FROM host_subscription WHERE host='codex' AND host_session=?1 AND {_WIRE_CONTEXT}
    """, (thread, context))}
    rows = {_key(row): dict(row) for row in _events(db, thread) if row["ticket"] in subscriptions}
    answered, replies = _reply_evidence(db, thread)
    at = wake_plan.now()
    found = [(ticket, event, True) for ticket, sub in subscriptions.items()
             for event in _current_events(state, db, sub, at, deadlines=deadlines)]
    recovering = {ticket for ticket, (_, _, event), _ in found if event.get("recovery")}
    found.extend(entry for entry in _successors(db, thread, answered, rows)
                 if entry[0] in subscriptions and entry[0] not in recovering)
    changes = []
    for ticket, (key, rev, item), _ in found:
        previous = rows.get((ticket, key, rev))
        if previous is None:
            changes.append((ticket, key, rev, item, None))
            rows[ticket, key, rev] = _new_event(db, subscriptions[ticket], key, rev, item)
        else:
            saved = json.loads(previous["observed_json"])
            if saved.get("event") != item["event"] and json.loads(previous["orig_ref_json"]) == events.ref(item):
                changes.append((ticket, key, rev, item, None))
                previous["observed_json"] = dumps(item)
            elif diagnostic := _missing_diagnostic(saved, item):
                previous["observed_json"] = dumps({**saved, "diagnostic": diagnostic})
    for ticket in subscriptions:
        for (key, rev, item), basis in events.confirmed_interactions(db, ticket):
            row = rows.get((ticket, key, rev))
            if (row is not None and not row["consumption_json"]
                    and json.loads(row["orig_ref_json"]) == events.ref(item)
                    and json.loads(row["observed_json"]).get("request_id") == item["request_id"]):
                row["consumption_json"] = dumps(basis)
                changes.append((ticket, key, rev, None, basis))
    current = {(ticket, key, rev) for ticket, (key, rev, _), unresolved in found if unresolved}
    rows = list(rows.values())
    return rows, current - _settled_keys(rows, replies), changes


def _new_event(db, sub, key, rev, item):
    interaction = db.execute("SELECT generation,state FROM interaction WHERE request_id=?",
                             (item["request_id"],)).fetchone() if "request_id" in item else None
    return {
        "ticket": sub["ticket"], "event_key": key, "event_revision": rev, "observed_json": dumps(item),
        "orig_ref_json": dumps(events.ref(item)), "delivery_claim_json": None, "consumption_json": None,
        "interaction_generation": interaction["generation"] if interaction else None,
        "interaction_state": interaction["state"] if interaction else None,
        "wire_json": dumps(json.loads(sub["binding_json"])["wire"]),
    }


def _read_audits(db, *, thread=None, limit=-1, through=None):
    return db.execute("""
        SELECT invocation_id,published_seq,connection_id,output_json
        FROM call_audit
        WHERE published_seq>COALESCE((SELECT published_seq FROM codex_read_frontier WHERE singleton=1),0)
          AND (? IS NULL OR published_seq<=?)
          AND json_type(output_json,'$.host_observations')='array'
          AND json_extract(output_json,'$.client_info.name')='codex-mcp-client'
          AND (? IS NULL OR lower(json_extract(output_json,'$.client_meta.threadId'))=?)
        ORDER BY published_seq LIMIT ?
    """, (through, through, thread, thread, limit))


def _read_proofs(db, audits):
    if CODEX_CEILING_BYTES is None:
        return
    for row in audits:
        out = json.loads(row["output_json"])
        size = out.get("frame_bytes")
        thread = uuid(out.get("client_meta", {}).get("threadId"))
        if (out.get("flushed") is True and not out.get("is_error") and type(size) is int
                and 0 < size <= CODEX_CEILING_BYTES and size == out.get("bytes_written") and thread):
            basis = {"source": "codex_stdout", "invocation_id": row["invocation_id"],
                     "connection_id": row["connection_id"], "frame_bytes": size}
            for ticket, key, rev in out["host_observations"]:
                if not db.execute("SELECT 1 FROM host_subscription WHERE ticket=? AND host='codex' AND host_session=?",
                                  (ticket, thread)).fetchone():
                    continue
                yield (ticket, key, rev), out.get("notification_id"), basis, thread


def _preview_reads(db, thread, rows):
    for key, notification, basis, _ in _read_proofs(db, _read_audits(db, thread=thread)):
        row = rows.get(key)
        if row is None:
            continue
        if key[1].startswith("interaction:"):
            if notification and not row["delivery_claim_json"]:
                row["delivery_claim_json"] = dumps({"notification_id": notification})
        elif not row["consumption_json"]:
            row["consumption_json"] = dumps(basis)


def _verify_read_batch(db, *, through=None, threads=None):
    if CODEX_CEILING_BYTES is None:
        return True
    rows = _read_audits(db, limit=READ_BATCH + 1, through=through).fetchall()
    for (ticket, key, rev), notification, basis, thread in _read_proofs(db, rows[:READ_BATCH]):
        if threads is not None:
            threads.add(thread)
        if key.startswith("interaction:"):
            if notification:
                _claim(db, (ticket, key, rev), notification)
        else:
            events.consume(db, ticket, key, rev, basis)
    if rows:
        db.execute("INSERT INTO codex_read_frontier VALUES(1,?) "
                   "ON CONFLICT(singleton) DO UPDATE SET published_seq=excluded.published_seq",
                   (rows[min(len(rows), READ_BATCH) - 1]["published_seq"],))
    return len(rows) <= READ_BATCH


def _verify_reads(state, deadline, *, threads=None):
    if isinstance(state, ModeBState):
        from chancery.state.modeb_audit import _verify_reads as verify_modeb_reads

        return verify_modeb_reads(state, deadline, threads=threads)
    if CODEX_CEILING_BYTES is None:
        return True
    with state.read() as db:
        if _read_audits(db, limit=1).fetchone() is None:
            return True
        through = db.execute("SELECT max(published_seq) FROM call_audit").fetchone()[0]
    while True:
        with state.write(timeout=min(READ_WRITE_TIMEOUT, max(0, deadline - monotonic()))) as db:
            done = _verify_read_batch(db, through=through, threads=threads)
        if done:
            return True
        if monotonic() >= deadline:
            return False


def _audits_pending(db, thread):
    return CODEX_CEILING_BYTES is not None and _read_audits(db, thread=thread, limit=1).fetchone() is not None


def _eligible(state, db, thread, context, wire=None, waiting=(), *, deadlines=None):
    if is_callee_thread(db, thread):
        return [], []
    rows, unresolved, changes = _thread_events(state, db, thread, context, deadlines=deadlines)
    if changes:
        return [], changes
    pending = []
    for row in rows:
        if row["delivery_claim_json"] or _key(row) not in unresolved:
            continue
        if _bound_context(row) != context or (wire is not None and json.loads(row["wire_json"]) != wire):
            continue
        sub = db.execute("SELECT * FROM host_subscription WHERE ticket=?", (row["ticket"],)).fetchone()
        task = wake_plan.task_for(db, dict(sub))
        operation = notifications.operation_of({**dict(sub), "provider": task["provider"]})
        if operation.task_id in waiting or notifications.revoked(db, operation):
            continue
        bound = notifications.direct_subscription(db, operation, "codex", thread, context)
        if bound is None or bound["state"] == "active":
            pending.append(row)
            if len(pending) == READ_BATCH:
                break
    return pending, changes


def _save_changes(db, changes):
    for ticket, key, revision, item, basis in changes[:READ_BATCH]:
        if item is not None:
            events.save(db, ticket, [(key, revision, item)])
        else:
            events.consume(db, ticket, key, revision, basis)


_RETRY_PROJECTION = object()


def _project_and_commit(state, prepare, commit, timeout, **write_options):
    # Compare the same read connection before and after releasing its snapshot.
    # BEGIN IMMEDIATE prevents a peer commit between the comparison and writes.
    with state.read() as snapshot:
        version = snapshot.execute("PRAGMA data_version").fetchone()[0]
        projection = prepare(snapshot)
        if projection is None:
            return None
        snapshot.rollback()
        with state.write(timeout=timeout, **write_options) as db:
            if snapshot.execute("PRAGMA data_version").fetchone()[0] != version:
                return _RETRY_PROJECTION
            return commit(db, projection)


def _current_turn(db, thread, context):
    return db.execute("""
        SELECT * FROM codex_turn WHERE host_session=? AND host_context=? ORDER BY seq DESC LIMIT 1
    """, (thread, context)).fetchone()


def _instruction(notification):
    return "用下列参数调用机枢院 wait，读取当前待办。 " + dumps({"notification_id": notification, "seconds": 0})


def _reserve(db, turn, pending, *, queue):
    notification = str(uuid4())
    message = (QUEUE_PREFIX + uuid4().hex + "]。事件入口 wait "
               + dumps({"notification_id": notification, "seconds": 0})) if queue else None
    evidence = {"source": "queue" if queue else "stop",
                "reason": "queue_send_unconfirmed" if queue else "stop_output_unconfirmed"}
    if queue:
        evidence["message"] = message
    shared_deliveries = []
    for row in pending:
        key = _key(row)
        sub = db.execute("SELECT * FROM host_subscription WHERE ticket=?", (key[0],)).fetchone()
        task = wake_plan.task_for(db, dict(sub))
        operation = notifications.operation_of({**dict(sub), "provider": task["provider"]})
        notifications.register_direct(db, operation, sub, turn["host_context"], wake_plan.interval(task))
        # Older transport rows may predate unified registration. Link their
        # exact saved revision now, before claiming its unified delivery.
        events.save(db, key[0], [(key[1], key[2], json.loads(row["observed_json"]))])
        _claim(db, key, notification)
        if notice := events.claim_direct(db, *key, notification):
            shared_deliveries.append(notice)
    if shared_deliveries:
        evidence["shared_deliveries"] = shared_deliveries
    db.execute("INSERT INTO host_delivery VALUES(?, 'codex', ?, ?, 'unknown', NULL, ?, ?, ?)",
               (notification, turn["host_session"], int(queue), turn["seq"], monotonic_ns(), dumps(evidence)))
    return notification, message


def _public(row, evidence):
    view = {"state": row["phase"], "reason": evidence["reason"], "fallback": "wait",
            "source": evidence["source"], "notification_id": row["notification_id"],
            "queue_message_id": row["host_receipt_id"],
            **{key: evidence[key] for key in ("possible_overlap", "release_reason", "prompt_seen_turn_id")
               if key in evidence}}
    if evidence["source"] == "stop":
        view["host_adoption"] = "unknown"
    return view


def fallback(reason):
    return {"state": "fallback_wait", "reason": reason, "fallback": "wait"}


def _notice_events(state, db, thread, context, notification):
    rows = {_key(row): dict(row) for row in _events(db, thread, notification) if _bound_context(row) == context}
    _preview_reads(db, thread, rows)
    at = wake_plan.now()
    current, recovering = {}, {}
    for ticket in dict.fromkeys(key[0] for key in rows):
        sub = db.execute("SELECT * FROM host_subscription WHERE ticket=?", (ticket,)).fetchone()
        current[ticket] = {(key, rev): item for key, rev, item in _current_events(state, db, sub, at)}
        recovering[ticket] = next((item for item in current[ticket].values() if item.get("recovery")), None)
        for (key, rev, _), basis in events.confirmed_interactions(db, ticket):
            if (row := rows.get((ticket, key, rev))) is not None and not row["consumption_json"]:
                row["consumption_json"] = dumps(basis)
    _, replies = _reply_evidence(db, thread)
    for row in rows.values():
        ticket, kind, revision = key = _key(row)
        latest = current[ticket].get((kind, revision))
        if latest is not None:
            saved = json.loads(row["observed_json"])
            if latest["event"] != saved.get("event"):
                row["observed_json"] = dumps(latest)
            elif diagnostic := _missing_diagnostic(saved, latest):
                row["observed_json"] = dumps({**saved, "diagnostic": diagnostic})
        item = _event_item(db, row)
        if events.request_event(item):
            item["read"] = wait_entry(item)
        if latest is None and recovering[ticket] is not None and item["event"] not in events.SETTLED_KINDS:
            yield "unknown", row, {**recovering[ticket], "reason": "recovery_in_progress"}
        elif key != _latest_key(row):
            yield "unknown", row, {**item, "reason": "original_revision_superseded"}
        elif proof := replies.get(key):
            yield "confirmation_pending", row, {
                **item, "reason": "reply_written_native_confirmation_pending", "reply_basis": proof,
            }
        elif row["interaction_state"] == "conflict":
            yield "unknown", row, {**item, "interaction_state": "conflict", "reason": "interaction_conflict"}
        elif row["consumption_json"]:
            yield "processed", row, {**item, "processing_basis": json.loads(row["consumption_json"])}
        elif latest is not None and row["interaction_state"] in (None, "pending"):
            yield "pending", row, events.request_guidance(state, db, item)
        else:
            reason = ("reply_delivery_unverified" if latest is not None else "original_event_no_longer_observed")
            yield "unknown", row, {**item, "reason": reason}


def read_notification(state, call, notification, *, offset=0, record=False):
    from chancery.api.stdio import _tool_body

    thread, context = thread_id(call), dumps(host_context(os.environ))
    with state.read() as db:
        delivery = db.execute("""
            SELECT d.* FROM host_delivery d JOIN codex_turn t ON d.turn_seq=t.seq
            WHERE d.notification_id=? AND d.host='codex' AND d.host_session=? AND t.host_context=?
        """, (notification, thread, context)).fetchone()
        if delivery is None or call.caller.source == "conflict" or is_callee_thread(db, thread):
            raise ToolError("binding_mismatch", "Notification does not belong to the calling Codex thread and context")
        evidence = json.loads(delivery["evidence_json"])
        rows = list(_notice_events(state, db, thread, context, notification))
    public = _public(delivery, evidence)
    body = {"delivery_state": public.pop("state"), **public, "wait_timed_out": False,
            "pending": [], "confirmation_pending": [], "processed": [], "unknown": []}

    def fits(value):
        return len(_tool_body(call.rpc_id, value, False)) <= CODEX_CEILING_BYTES

    if not fits(body):
        raise ToolError(NotificationBudgetError.code, "The notification does not fit with this request ID.")
    observations = []
    for index, (bucket, row, item) in enumerate(rows[offset:], offset):
        if "progress" in item:
            item["progress"] = progress_summary(item["progress"])
        next_read = notification_entry(notification)
        next_read["arguments"]["notification_offset"] = index + 1
        if index + 1 < len(rows):
            body["next_read"] = next_read
        else:
            body.pop("next_read", None)
        body[bucket].append(item)
        if not fits(body):
            body[bucket].pop()
            if index != offset:
                next_read["arguments"]["notification_offset"] = index
                body["next_read"] = next_read
                if not fits(body):
                    raise ToolError(NotificationBudgetError.code, "The next original read does not fit.")
                break

            def fits_item(candidate):
                return fits({**body, bucket: [candidate]})

            try:
                minimum = _notification_minimum(item, bucket, fits_item)
            except NotificationBudgetError as exc:
                raise ToolError(exc.code, str(exc)) from exc
            body[bucket].append(minimum)
            if item["event"] not in events.SETTLED_KINDS:
                continue
        if bucket == "pending":
            observations.append((*_key(row), json.loads(row["observed_json"])))
    else:
        body.pop("next_read", None)
    if record:
        call.codex_events = observations
    return body


def _notification_minimum(item, bucket, fits):
    ref = events.ref(item)
    minimum = minimum_frame(item, ref, wait_entry(ref), fits)
    minimum = fit_fields(minimum, interaction_fields(item, include_request=bucket == "pending"), fits)
    minimum = fit_fields(minimum, ref, fits)
    if minimum.get("prompt_terminal"):
        facts = {key: item[key] for key in ("state", "terminal_kind", "stop_reason") if key in item}
        minimum = fit_fields(minimum, facts, fits)
    if recovery := item.get("recovery"):
        minimum = fit_fields(minimum, {"state": "recovery_in_progress", "recovery": recovery}, fits)
    if item["event"] == "completed" and not item.get("answer_pending"):
        minimum = fit_fields(minimum, completion_fields(item, compact=True), fits)
    elif bucket == "pending" and item.get("hint"):
        minimum = fit_hint(minimum, item["hint"], short_action_hint(item), fits)
    for field in ("reason", "interaction_state", "pending_requests_limitation"):
        if field in item:
            minimum = fit_fields(minimum, {field: item[field]}, fits)
    minimum = fit_fields(minimum, {"details_truncated": True}, fits)
    summaries = item.get("diagnostic_summary") or diagnostic_summary(item.get("diagnostic"))
    if summaries and not minimum.get("prompt_terminal"):
        facts = {key: item[key] for key in ("state", "prompt_terminal") if key in item}
        minimum = fit_fields(minimum, facts, fits)
    return fit_diagnostics(minimum, summaries, fits)


def _start_turn(db, thread, context, turn_id, prompt):
    new = db.execute("INSERT OR IGNORE INTO codex_turn(host_session,host_context,turn_id,phase) VALUES(?,?,?,'busy')",
                     (thread, context, turn_id))
    if not new.rowcount or not isinstance(prompt, str) or not prompt.startswith(QUEUE_PREFIX) or len(prompt) > 512:
        return
    # Match the whole private queue message, even if an old unknown slot already expired.
    row = db.execute("""
        SELECT d.* FROM host_delivery d JOIN codex_turn t ON d.turn_seq=t.seq
        WHERE d.host='codex' AND d.host_session=? AND t.host_context=?
          AND json_extract(d.evidence_json,'$.message')=?
    """, (thread, context, prompt)).fetchone()
    if row is None:
        return
    evidence = json.loads(row["evidence_json"])
    if evidence.get("prompt_seen_turn_id") is not None:
        return
    notification = row["notification_id"]
    evidence.update(prompt_seen_turn_id=turn_id, reason="queue_prompt_seen")
    db.execute("UPDATE host_delivery SET active=0,phase='prompt_seen',evidence_json=? WHERE notification_id=?",
               (dumps(evidence), notification))
    events.record_direct(db, evidence.get("shared_deliveries", ()), notification, "host_received",
                         {"source": "codex_prompt_hook", "turn_id": turn_id})
    return notification


@dataclass(frozen=True)
class _PromptContext:
    notification: str
    frame: bytes
    shown: tuple


def _prompt_context(notification, details):
    context = {"source": "机枢院提醒", "notification_id": notification,
               "read": {"tool": "wait", "arguments": {"notification_id": notification, "seconds": 0}},
               "events": [], "details_truncated": True}
    def render(body):
        return (dumps({"hookSpecificOutput": {"hookEventName": "UserPromptSubmit",
                                             "additionalContext": dumps(body)}}) + "\n").encode()

    shown = []
    for index, (row, item) in enumerate(details):
        if index + 1 == len(details):
            context.pop("details_truncated")
        def fits(candidate):
            return len(render({**context, "events": [*context["events"], candidate]})) <= CODEX_CEILING_BYTES

        try:
            event, truncated = notification_body(item, fits=fits)
        except NotificationBudgetError:
            context["details_truncated"] = True
            if not context["events"]:
                context["reason"] = NotificationBudgetError.code
            break
        context["events"].append(event)
        if ((not truncated or item["event"] in events.SETTLED_KINDS)
                and (not item.get("recovery") or json.loads(row["observed_json"]).get("recovery"))):
            shown.append(_key(row))
    else:
        context.pop("details_truncated", None)
    frame = render(context)
    if len(frame) > CODEX_CEILING_BYTES:
        raise NotificationBudgetError()
    return frame, tuple(shown)


def _finish_prompt(state, thread, context, turn_id, notification, output):
    try:
        with state.read() as db:
            details = [(row, item) for bucket, row, item in _notice_events(state, db, thread, context, notification)
                       if not row["consumption_json"]
                       and (bucket == "pending" or item.get("recovery") or item.get("reason") == "interaction_conflict")]
            if not details:
                return
            frame, shown = _prompt_context(notification, details)
            receipt = _PromptContext(notification, frame, shown)
        if output.write(receipt.frame) != len(receipt.frame):
            return
        output.flush()
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            row = _delivery(db, receipt.notification)
            if row is None:
                return
            evidence = json.loads(row["evidence_json"])
            if evidence.get("prompt_seen_turn_id") != turn_id:
                return
            db.execute("UPDATE host_delivery SET evidence_json=? WHERE notification_id=?",
                       (dumps(evidence | {"context_selected": True}), receipt.notification))
            basis = {"source": "codex_prompt_hook", "notification_id": receipt.notification,
                     "turn_id": turn_id, "frame_bytes": len(receipt.frame)}
            for key in receipt.shown:
                event = events.event_row(db, *key)
                if event is not None and json.loads(event["delivery_claim_json"] or "{}").get("notification_id") == notification:
                    events.consume(db, *key, basis)
    except (*STORE_ERRORS, NotificationBudgetError):
        # The marker is already seen. Its original wait remains available.
        return


def _finish_turn(db, turn, *, normal):
    db.execute("UPDATE codex_turn SET phase=? WHERE seq=?", ("idle" if normal else "interrupted", turn["seq"]))


def _can_recover_slot(db, row, context):
    age = monotonic_ns() - row["claimed_ns"]
    if 0 <= age <= QUEUE_GRACE_NS:
        return False
    later = db.execute("""
        SELECT 1 FROM codex_turn origin JOIN codex_turn ended USING(host_session,host_context)
        WHERE origin.seq=? AND origin.host_context=? AND ended.seq>origin.seq AND ended.phase='idle' LIMIT 1
    """, (row["turn_seq"], context)).fetchone()
    return later is not None


def _queue_request_unrecorded(row):
    age = monotonic_ns() - row["claimed_ns"]
    if row["phase"] == "unknown" and not 0 <= age <= QUEUE_GRACE_NS:
        evidence = json.loads(row["evidence_json"])
        return "queue_receipt" not in evidence and not evidence.get("receipt_unconfirmed")
    return False


def _mark_queue_unknown(db, row):
    evidence = json.loads(row["evidence_json"])
    notice = row["notification_id"]
    events.record_direct(db, evidence.get("shared_deliveries", ()), notice, "delivery_unknown",
                         {"source": "codex_queue", "reason": "enqueue_receipt_unavailable"})
    db.execute("""
        UPDATE host_delivery SET evidence_json=json_set(evidence_json,'$.receipt_unconfirmed',json('true'))
        WHERE notification_id=?
    """, (notice,))


def _recover_slot(db, row, context):
    if not _can_recover_slot(db, row, context):
        return False
    db.execute("""
        UPDATE host_delivery SET active=0,
            evidence_json=json_set(evidence_json,'$.possible_overlap',json('true'),
                                   '$.release_reason','later_normal_turn_and_cli_grace_elapsed')
        WHERE notification_id=?
    """, (row["notification_id"],))
    return True


_READ_AUDIT_PENDING = object()


def _unpaired_end(db, thread, context, turn_id):
    # There is no proof of the missing turn's start. A duplicate end for an
    # existing turn leaves its original boundary intact.
    db.execute("""
        INSERT OR IGNORE INTO codex_turn(host_session,host_context,turn_id,phase)
        VALUES(?,?,?,'unpaired')
    """, (thread, context, turn_id))


def _hook_turn(state, thread, context, turn_id, event, payload, *, timeout=None):
    def commit(db, projection):
        if is_callee_thread(db, thread):
            return
        if event == "UserPromptSubmit":
            return _start_turn(db, thread, context, turn_id, payload.get("prompt"))
        turn = _current_turn(db, thread, context)
        if turn is None:
            return
        if turn["turn_id"] != turn_id:
            if turn["phase"] in ("idle", "interrupted"):
                _unpaired_end(db, thread, context, turn_id)
            return
        if turn["phase"] in ("interrupted", "unpaired"):
            return
        if event == "Interrupt":
            _finish_turn(db, turn, normal=False)
            return
        if turn["phase"] == "idle" or (turn["phase"] == "continuing" and payload["stop_hook_active"] is not True):
            return
        if not _has_subscription(db, thread, context):
            _finish_turn(db, turn, normal=True)
            return
        if _audits_pending(db, thread):
            return _READ_AUDIT_PENDING
        pending, changes = projection
        if changes:
            _save_changes(db, changes)
            return _RETRY_PROJECTION
        if not pending:
            _finish_turn(db, turn, normal=True)
            return
        db.execute("UPDATE codex_turn SET phase='continuing' WHERE seq=?", (turn["seq"],))
        notification, _ = _reserve(db, turn, pending, queue=False)
        return notification

    if event != "Stop":
        with state.write(timeout=timeout) as db:
            return commit(db, None)

    def prepare(db):
        turn = _current_turn(db, thread, context)
        if (turn is not None and turn["turn_id"] == turn_id
                and (turn["phase"] == "busy" or turn["phase"] == "continuing" and payload["stop_hook_active"])
                and _has_subscription(db, thread, context) and not _audits_pending(db, thread)):
            return _eligible(state, db, thread, context)
        return [], []

    return _project_and_commit(state, prepare, commit, timeout)


def _emit_stop(state, notification, output):
    frame = (dumps({"decision": "block", "reason": _instruction(notification)}) + "\n").encode()
    sent = None
    try:
        sent = output.write(frame)
        if sent != len(frame):
            raise OSError("Incomplete Stop hook output")
        output.flush()
        phase, reason = "stop_output", "stop_stdout_written"
    except OSError:
        phase, reason = "unknown", "stop_output_failed"
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        row = _delivery(db, notification)
        evidence = {**json.loads(row["evidence_json"]), "reason": reason}
        db.execute("UPDATE host_delivery SET phase=?,evidence_json=? WHERE notification_id=?",
                   (phase, dumps(evidence), notification))
        events.record_direct(db, evidence.get("shared_deliveries", ()), notification,
                             "not_sent" if sent == 0 else "delivery_unknown",
                             {"source": "codex_stop_stdout", "reason": reason})
        if sent == 0:
            db.execute("""
                UPDATE host_event SET delivery_claim_json=NULL
                WHERE json_extract(delivery_claim_json,'$.notification_id')=? AND consumption_json IS NULL
            """, (notification,))
            db.execute("UPDATE codex_turn SET phase='idle' WHERE seq=? AND phase='continuing'", (row["turn_seq"],))


def _record_prompt(state, thread, context, turn_id, payload, deadline, *, write_wait):
    while True:
        try:
            return _hook_turn(state, thread, context, turn_id, "UserPromptSubmit", payload,
                              timeout=min(write_wait, max(0, deadline - monotonic())))
        except sqlite3.OperationalError as exc:
            if not write_busy(exc) or monotonic() + PROMPT_RETRY_DELAY >= deadline:
                raise
            sleep(PROMPT_RETRY_DELAY)


def _prior_stop(db, turn):
    return db.execute("""
        SELECT * FROM host_delivery WHERE turn_seq=? AND host_session=?
          AND json_extract(evidence_json,'$.source')='stop' ORDER BY rowid DESC LIMIT 1
    """, (turn["seq"], turn["host_session"])).fetchone()


def _end_hook(state, thread, context, turn, prior_stop, turn_id, event, payload, output, deadline, *, subscribed):
    def finish():
        while True:
            if event == "Stop" and subscribed and not _verify_reads(state, deadline):
                return _READ_AUDIT_PENDING
            result = _hook_turn(state, thread, context, turn_id, event, payload,
                                timeout=min(READ_WRITE_TIMEOUT, max(0, deadline - monotonic())))
            if result not in (_RETRY_PROJECTION, _READ_AUDIT_PENDING) or monotonic() >= deadline:
                return result

    # Keep the native boundary even if this process cannot acquire the write
    # lock before its synchronous hook budget, or exits during the attempt.
    boundary = {"event": event, "turn_id": turn_id, "seq": turn["seq"],
                "prior_stop": prior_stop, "stop_hook_active": payload.get("stop_hook_active")}
    lease = codex_end.record(state, thread, context, boundary) if subscribed else nullcontext(None)
    with lease as pending:
        try:
            result = retry_busy(finish, deadline)
        except sqlite3.OperationalError as exc:
            if not write_busy(exc) or pending is None:
                raise
            return
        if result in (_RETRY_PROJECTION, _READ_AUDIT_PENDING):
            return
        if result is not None:
            _emit_stop(state, result, output)
        if pending is not None:
            pending.unlink()


def _replay_end_hook(state, path, boundary, context):
    # The saved turn sequence identifies the thread even for old hash-named
    # records. Validate the filename before applying evidence from the file.
    with state.read() as db:
        origin = db.execute("SELECT host_session FROM codex_turn WHERE seq=? AND host_context=?",
                            (boundary["seq"], context)).fetchone()
    if origin is None or not codex_end.matches(state, path, origin["host_session"], context):
        return None
    thread = origin["host_session"]
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        turn = _current_turn(db, thread, context)
        if turn is not None and turn["seq"] == boundary["seq"] and not is_callee_thread(db, thread):
            if turn["turn_id"] != boundary["turn_id"]:
                if turn["phase"] in {"idle", "interrupted"}:
                    _unpaired_end(db, thread, context, boundary["turn_id"])
            elif boundary["event"] == "Interrupt" and turn["phase"] not in {"interrupted", "unpaired"}:
                _finish_turn(db, turn, normal=False)
            elif boundary["event"] == "Stop" and turn["phase"] == "busy":
                _finish_turn(db, turn, normal=True)
            elif boundary["event"] == "Stop" and turn["phase"] == "continuing" and (stop := _prior_stop(db, turn)):
                notice = stop["notification_id"]
                if boundary["stop_hook_active"] and notice == boundary.get("prior_stop"):
                    _finish_turn(db, turn, normal=True)
                elif stop["phase"] == "unknown":
                    evidence = json.loads(stop["evidence_json"])
                    events.record_direct(db, evidence.get("shared_deliveries", ()), notice, "delivery_unknown",
                                         {"source": "codex_stop_stdout", "reason": "stop_hook_exited_without_receipt"})
    path.unlink(missing_ok=True)
    return thread


def _stop_observation_path(state, context):
    try:
        entry = (stable_entry() or Path(sys.argv[0])).resolve(strict=True)
        identity = entry.stat()
    except (OSError, RuntimeError):
        return None
    scope = fingerprint([state.state_root_id, context, str(entry), identity.st_dev, identity.st_ino])
    return state.root / "locks" / f"codex-stop-{scope}"


def _record_stop_observation(state, context):
    if (path := _stop_observation_path(state, context)) is None:
        return
    # This local hook capability survives MCP reconnects. It belongs to the
    # installation and is independent of the lifecycle of any one turn.
    with suppress(OSError, RuntimeError):
        with os.fdopen(_open_private(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb") as marker:
            os.fsync(marker.fileno())
        _sync_dir(path.parent)


def hook(root, payload, output, *, requested=None):
    from .cli import open_host_state

    if not isinstance(payload, dict) or any(payload.get(key) is not None for key in ("agent_id", "agent_type")):
        return 0
    thread = uuid(payload.get("session_id"))
    turn_id, event = payload.get("turn_id"), payload.get("hook_event_name")
    if (not thread or not isinstance(turn_id, str) or not 0 < len(turn_id) <= 128
            or event not in ("UserPromptSubmit", "Stop", "Interrupt")
            or event == "Stop" and type(payload.get("stop_hook_active")) is not bool):
        return 0
    if event != "UserPromptSubmit" and not state_database_exists(root):
        return 0
    context = dumps(host_context(os.environ))
    started = monotonic()
    with closing(open_host_state(root, timeout=HOOK_SQLITE_WAIT, requested=requested)) as state:
        if isinstance(state, ModeBState):
            from .modeb_codex import hook as modeb_hook

            return modeb_hook(state, payload, output)
        with state.read() as db:
            if is_callee_thread(db, thread):
                return 0
            subscribed = _has_subscription(db, thread, context)
            turn = _current_turn(db, thread, context) if event != "UserPromptSubmit" else None
            prior = _prior_stop(db, turn) if turn is not None and turn["phase"] == "continuing" else None
            prior_stop = prior["notification_id"] if prior is not None else None
        if event == "Stop":
            _record_stop_observation(state, context)
        if event != "UserPromptSubmit" and turn is None:
            return 0
        write_wait = HOOK_SQLITE_WAIT if subscribed else UNBOUND_WRITE_WAIT
        if event == "UserPromptSubmit":
            budget = PROMPT_RECORD_SECONDS if subscribed else min(PROMPT_RECORD_SECONDS, UNBOUND_PROMPT_SECONDS)
            if receipt := _record_prompt(state, thread, context, turn_id, payload, started + budget,
                                         write_wait=write_wait):
                _finish_prompt(state, thread, context, turn_id, receipt, output)
        else:
            budget = STOP_RECORD_SECONDS if event == "Stop" else INTERRUPT_RECORD_SECONDS
            if not subscribed:
                budget = min(budget, UNBOUND_PROMPT_SECONDS)
            _end_hook(state, thread, context, turn, prior_stop, turn_id, event, payload, output, started + budget,
                      subscribed=subscribed)
    return 0


class Codex:
    def __init__(self, state, settings):
        self.state = state
        self.wire = Wire(settings)
        self.context = dumps(self.wire.context)
        self._stop_observation = _stop_observation_path(state, self.context)
        self._stop = Event()
        self._change = Event()
        self._unsubscribe = None
        self._worker = Thread(target=self._run, name="codex-reminders", daemon=True)

    def start(self):
        self._unsubscribe = self.state.changes.subscribe(self.wake, host=True)
        try:
            self._worker.start()
        except BaseException:
            self.stop()
            raise

    def stop(self):
        self._stop.set()
        self._change.set()
        if self._unsubscribe is not None:
            unsubscribe, self._unsubscribe = self._unsubscribe, None
            unsubscribe()
        if self._worker.ident is not None:
            self._worker.join(5)

    def wake(self):
        self._change.set()

    def stop_observed(self):
        if self._stop_observation is None or not self._worker.is_alive():
            return False
        try:
            os.close(_open_private(self._stop_observation, os.O_RDONLY))
        except (OSError, RuntimeError):
            return False
        return True

    def decorate(self, call, body):
        thread = thread_id(call)
        if (not thread or call.caller.source == "conflict" or body.get("provider") == "codex"
                or call.tool not in ("dispatch", "followup", "status", "wait") or not body.get("operation_id")):
            return body
        with self.state.read() as db:
            if is_callee_thread(db, thread):
                return body
        if call.tool in ("dispatch", "followup") and not body.get("replayed"):
            with self.state.write() as db:
                call.ensure_durable(db)
                db.execute("INSERT OR IGNORE INTO host_subscription VALUES(?, 'codex', ?, ?, ?, ?, ?)",
                           (str(uuid4()), thread, call.invocation_id, body["task_id"], body["operation_id"],
                            dumps({"wire": self.wire.identity()})))
                turn = _current_turn(db, thread, self.context)
                if turn is not None and turn["phase"] in {"busy", "continuing", "idle"}:
                    sub = db.execute("""
                        SELECT * FROM host_subscription WHERE host='codex' AND host_session=? AND operation_id=?
                          AND origin_invocation_id=?
                    """, (thread, body["operation_id"], call.invocation_id)).fetchone()
                    if sub is not None:
                        task = wake_plan.task_for(db, body)
                        notifications.register_direct(db, notifications.operation_of(body), sub, self.context,
                                                      wake_plan.interval(task) if task is not None else None)
            self.wake()
        with self.state.read() as db:
            sub = db.execute("""
                SELECT * FROM host_subscription WHERE host='codex' AND host_session=? AND operation_id=?
                  AND json_extract(binding_json,'$.wire.home')=json_extract(?,'$.home')
                  AND json_extract(binding_json,'$.wire.sqlite_home') IS json_extract(?,'$.sqlite_home')
            """, (thread, body["operation_id"], self.context, self.context)).fetchone()
            if sub is None:
                return body
            row = db.execute("""
                SELECT d.* FROM host_delivery d JOIN host_event e
                ON d.notification_id=json_extract(e.delivery_claim_json,'$.notification_id')
                WHERE e.ticket=? AND d.host_session=? ORDER BY d.rowid DESC LIMIT 1
            """, (sub["ticket"], thread)).fetchone()
            turn = _current_turn(db, thread, self.context)
        if row is not None:
            status = _public(row, json.loads(row["evidence_json"]))
        elif turn is None:
            status = fallback("hook_turn_unobserved")
        elif turn["phase"] == "unpaired":
            status = {**fallback("hook_turn_start_unobserved"), "state": "unknown"}
        elif turn["phase"] == "interrupted":
            status = fallback("hook_turn_interrupted")
        elif turn["phase"] != "idle":
            status = {**fallback("awaiting_turn_completion"), "state": "unknown"}
        else:
            status = {**fallback("pending_event"), "state": "registered"}
        return {**body, "completion_notification": {**status, **events.ref(body)}}

    def _run(self):
        reconcile = True
        while not self._stop.is_set():
            self._change.clear()
            self._next_due = None
            try:
                retry = self._poll(reconcile=reconcile)
                reconcile = False
            except STORE_ERRORS:
                retry = True
            if not self._stop.is_set():
                delay = None if self._next_due is None else max(0, self._next_due - monotonic())
                if retry:
                    delay = POLL_SECONDS if delay is None else min(delay, POLL_SECONDS)
                self._change.wait(delay)

    def _poll(self, *, reconcile=False):
        threads = set()
        replay_pending = False
        leased = []
        for path, boundary in codex_end.pending(self.state, leased=leased):
            if self._stop.is_set():
                return False
            try:
                if thread := _replay_end_hook(self.state, path, boundary, self.context):
                    threads.add(thread)
            except STORE_ERRORS:
                # Preserve the leased record for the next scan.
                replay_pending = True
        if leased:
            self._next_due = monotonic() + WAIT_LEASE_RECHECK_SECONDS
        verified = set()
        reads_done = _verify_reads(self.state, monotonic() + POLL_SECONDS, threads=verified)
        busy = bool(threads or verified) or replay_pending or not reads_done
        with self.state.read() as db:
            threads.update(_work_threads(db, self.context, reconcile=reconcile))
            threads.update(thread for thread in verified if _has_subscription(db, thread, self.context))
        for thread in sorted(threads):
            if self._stop.is_set():
                break
            try:
                busy = self._tick(thread) or busy
            except STORE_ERRORS:
                busy = True
        return busy

    def _tick(self, thread):
        deadlines = []
        grace = None
        delivery_changed = False
        waiting = set()

        def prepare(db):
            nonlocal grace, waiting
            if is_callee_thread(db, thread) or _audits_pending(db, thread):
                return
            turn = _current_turn(db, thread, self.context)
            active = _active(db, thread)
            if active is not None and active["host_context"] == self.context:
                due = active["claimed_ns"] + QUEUE_GRACE_NS + 1
                if 0 <= active["claimed_ns"] <= monotonic_ns() < due:
                    grace = due / 1e9
            recover_slot = active is not None and _can_recover_slot(db, active, self.context)
            unknown_receipt = (active is not None and active["host_context"] == self.context
                               and _queue_request_unrecorded(active))
            pending, changes, stale = [], [], {}
            if turn is not None and turn["phase"] == "idle":
                waiting, stale = inspect_waits(self.state, db, thread)
                if active is None or recover_slot:
                    pending, changes = _eligible(self.state, db, thread, self.context, self.wire.identity(), waiting,
                                                 deadlines=deadlines)
            if unknown_receipt or recover_slot or pending or changes or stale:
                return turn, active, unknown_receipt, recover_slot, pending, changes, stale

        def commit(db, projection):
            nonlocal delivery_changed
            turn, active, unknown_receipt, recover_slot, pending, changes, stale = projection
            prune_waits(db, stale, READ_BATCH)
            before = db.total_changes
            result = commit_delivery(db, turn, active, unknown_receipt, recover_slot, pending, changes, bool(stale))
            delivery_changed = db.total_changes != before
            return result

        def commit_delivery(db, turn, active, unknown_receipt, recover_slot, pending, changes, progressed):
            if unknown_receipt:
                _mark_queue_unknown(db, active)
                progressed = True
            if active is not None:
                if not recover_slot or not _recover_slot(db, active, self.context):
                    return progressed, None
                progressed = True
            if changes:
                _save_changes(db, changes)
                return True, None
            if pending:
                return True, _reserve(db, turn, pending, queue=True)
            return progressed, None

        result = _project_and_commit(self.state, prepare, commit, READ_WRITE_TIMEOUT, notify=False)
        if delivery_changed:
            self.state.changes.publish()
        at = wake_plan.now()
        now = monotonic()
        due = [now + max(0, (stamp - at).total_seconds()) for stamp in deadlines]
        if grace is not None:
            due.append(grace)
        if waiting:
            # Process death releases the flock without changing SQLite or the lock directory.
            due.append(now + WAIT_LEASE_RECHECK_SECONDS)
        if due:
            self._next_due = min(*due, getattr(self, "_next_due", None) or float("inf"))
        if result is None or result is _RETRY_PROJECTION:
            return result is _RETRY_PROJECTION
        progressed, ready = result
        # This commit is the final turn/consumption check. Only its caller can
        # send, once. Another turn may start between this commit and the CLI.
        if ready is not None:
            self._send(thread, *ready)
        return progressed

    def _send(self, thread, notification, message):
        with self.state.read() as db:
            row = _delivery(db, notification)
        if not row["active"]:
            return
        receipt = self.wire.enqueue(thread, message, row["claimed_ns"] + QUEUE_GRACE_NS)
        self._record_receipt(notification, receipt)

    def _record_receipt(self, notification, receipt):
        with self.state.write() as db:
            row = _delivery(db, notification)
            evidence = {**json.loads(row["evidence_json"]), "queue_receipt": receipt}
            phase = row["phase"]
            if phase != "prompt_seen":
                phase = receipt["state"]
                evidence["reason"] = receipt["reason"]
                delivery_state = "host_received" if phase == "queued" else "delivery_unknown"
                events.record_direct(db, evidence.get("shared_deliveries", ()), notification, delivery_state,
                                     {"source": "codex_queue", "reason": receipt["reason"]})
            db.execute("UPDATE host_delivery SET phase=?,host_receipt_id=?,evidence_json=? WHERE notification_id=?",
                       (phase, receipt["queue_message_id"], dumps(evidence), notification))
