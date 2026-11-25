"""Codex reminders driven by observed turn boundaries and native task evidence."""

from contextlib import closing
import json
import os
import sqlite3
from threading import Event, Thread
from time import monotonic, monotonic_ns, sleep
from uuid import uuid4

from chancery.common import ToolError, dumps
from chancery.state import State, state_database_exists
from chancery.state.codex_extension import is_callee_thread
from . import CODEX_CEILING_BYTES, events
from .codex_wait import held, thread_id, uuid
from .codex_wire import QUEUE_TIMEOUT, Wire, host_context

READ_BATCH = 64
POLL_SECONDS = .15
QUEUE_GRACE_NS = (QUEUE_TIMEOUT + 1) * 1_000_000_000
HOOK_SQLITE_WAIT = .3
PROMPT_RECORD_SECONDS = 4
PROMPT_RETRY_DELAY = .05
STORE_ERRORS = (sqlite3.Error, OSError, RuntimeError)
QUEUE_PREFIX = "机枢院提醒 ["


def _subscriptions(db, thread):
    return db.execute("SELECT * FROM host_subscription WHERE host='codex' AND host_session=?", (thread,)).fetchall()


def _delivery(db, notification):
    return db.execute("SELECT * FROM host_delivery WHERE notification_id=? AND host='codex'", (notification,)).fetchone()


def _active(db, thread):
    return db.execute("SELECT * FROM host_delivery WHERE host='codex' AND host_session=? AND active=1",
                      (thread,)).fetchone()


def _events(db, thread):
    return db.execute("""
        SELECT e.*,i.generation AS interaction_generation,i.state AS interaction_state,
               json_extract(s.binding_json,'$.wire') AS wire_json
        FROM host_event e JOIN host_subscription s USING(ticket)
        LEFT JOIN interaction i ON i.request_id=json_extract(e.observed_json,'$.request_id')
        WHERE s.host='codex' AND s.host_session=? ORDER BY e.rowid
        """, (thread,)).fetchall()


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


def _claimed(row, notification):
    return json.loads(row["delivery_claim_json"] or "{}").get("notification_id") == notification


def _original_keys(rows, notification):
    return {_latest_key(row) for row in rows if _claimed(row, notification)}


def _event_item(row):
    item = json.loads(row["observed_json"])
    if row["interaction_generation"] is not None:
        item["generation"] = int(row["event_revision"])
    return item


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


def _thread_events(db, thread, *, persist):
    subscriptions = {sub["ticket"]: sub for sub in _subscriptions(db, thread)}
    rows = {_key(row): dict(row) for row in _events(db, thread)}
    if not persist:
        _preview_reads(db, thread, rows)
    answered, replies = _reply_evidence(db, thread)
    found = [(ticket, event, True) for ticket, sub in subscriptions.items()
             for event in events.candidates(db, sub, include_unconfirmed_replies=True)]
    found.extend(_successors(db, thread, answered, rows))
    for ticket, (key, rev, item), _ in found:
        if (ticket, key, rev) not in rows:
            if persist:
                events.save(db, ticket, [(key, rev, item)])
            rows[ticket, key, rev] = _new_event(db, subscriptions[ticket], key, rev, item)
    for ticket in subscriptions:
        for (key, rev, item), basis in events.confirmed_interactions(db, ticket):
            row = rows.get((ticket, key, rev))
            if (row is not None and not row["consumption_json"]
                    and json.loads(row["orig_ref_json"]) == events.ref(item)
                    and json.loads(row["observed_json"]).get("request_id") == item["request_id"]):
                row["consumption_json"] = dumps(basis)
                if persist:
                    events.consume(db, ticket, key, rev, basis)
    current = {(ticket, key, rev) for ticket, (key, rev, _), unresolved in found if unresolved}
    rows = list(rows.values())
    return rows, current - _settled_keys(rows, replies), replies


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


def _read_audits(db, *, thread=None, limit=-1):
    return db.execute("""
        SELECT invocation_id,published_seq,connection_id,output_json
        FROM call_audit
        WHERE published_seq>COALESCE((SELECT published_seq FROM codex_read_frontier WHERE singleton=1),0)
          AND json_type(output_json,'$.host_observations')='array'
          AND json_extract(output_json,'$.client_info.name')='codex-mcp-client'
          AND (? IS NULL OR lower(json_extract(output_json,'$.client_meta.threadId'))=?)
        ORDER BY published_seq LIMIT ?
    """, (thread, thread, limit))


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
                yield (ticket, key, rev), out.get("notification_id"), basis


def _preview_reads(db, thread, rows):
    for key, notification, basis in _read_proofs(db, _read_audits(db, thread=thread)):
        row = rows.get(key)
        if row is None:
            continue
        if key[1].startswith("interaction:"):
            if notification and not row["delivery_claim_json"]:
                row["delivery_claim_json"] = dumps({"notification_id": notification})
        elif not row["consumption_json"]:
            row["consumption_json"] = dumps(basis)


def _verify_read_batch(db):
    if CODEX_CEILING_BYTES is None:
        return True
    rows = _read_audits(db, limit=READ_BATCH + 1).fetchall()
    for (ticket, key, rev), notification, basis in _read_proofs(db, rows[:READ_BATCH]):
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


def _verify_reads(db):
    # Only use evidence already published in this transaction's snapshot.
    while not _verify_read_batch(db):
        pass


def _eligible(state, db, thread, context, wire=None):
    if is_callee_thread(db, thread):
        return []
    rows, unresolved, _ = _thread_events(db, thread, persist=True)
    pending = []
    for row in rows:
        if row["delivery_claim_json"] or _key(row) not in unresolved:
            continue
        binding = json.loads(row["wire_json"])
        if (dumps({key: binding[key] for key in ("home", "sqlite_home")}) == context
                and (wire is None or binding == wire)):
            pending.append(row)
    if wire is None or not pending:
        return pending
    waiting = held(state, db, thread)
    return [r for r in pending if json.loads(r["orig_ref_json"])["task_id"] not in waiting]


def _current_turn(db, thread, context):
    return db.execute("""
        SELECT * FROM codex_turn WHERE host_session=? AND host_context=? ORDER BY seq DESC LIMIT 1
    """, (thread, context)).fetchone()


def _instruction(notification):
    return "用下列参数调用机枢院 wait，读取当前待办。 " + dumps({"notification_id": notification, "seconds": 0})


def _reserve(db, turn, pending, *, queue):
    notification = str(uuid4())
    message = QUEUE_PREFIX + uuid4().hex + "]。" + _instruction(notification) if queue else None
    evidence = {"source": "queue" if queue else "stop",
                "reason": "queue_send_unconfirmed" if queue else "stop_output_unconfirmed"}
    if queue:
        evidence["message"] = message
    db.execute("INSERT INTO host_delivery VALUES(?, 'codex', ?, ?, 'unknown', NULL, ?, ?, ?)",
               (notification, turn["host_session"], int(queue), turn["seq"], monotonic_ns(), dumps(evidence)))
    for row in pending:
        _claim(db, _key(row), notification)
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


def read_notification(state, call, notification):
    thread = thread_id(call)
    with state.read() as db:
        delivery = _delivery(db, notification)
        if delivery is None or thread is None or delivery["host_session"] != thread or is_callee_thread(db, thread):
            raise ToolError("binding_mismatch", "Notification does not belong to the calling Codex thread")
        evidence = json.loads(delivery["evidence_json"])
        rows, unresolved, replies = _thread_events(db, thread, persist=False)
        originals = _original_keys(rows, notification)
        buckets = {"pending": [], "confirmation_pending": [], "processed": [], "unknown": []}
        for row in rows:
            key = _key(row)
            if key != _latest_key(row):
                continue
            item = _event_item(row)
            original = key in originals
            unread = key in unresolved
            if original and row["consumption_json"]:
                buckets["processed"].append({**item, "processing_basis": json.loads(row["consumption_json"])})
            elif proof := replies.get(key):
                if original:
                    buckets["confirmation_pending"].append({
                        **item, "reason": "reply_written_native_confirmation_pending", "reply_basis": proof,
                    })
            elif unread and row["interaction_state"] in (None, "pending"):
                buckets["pending"].append(item)
            elif row["interaction_state"] == "conflict" and (unread or original):
                buckets["unknown"].append({**item, "interaction_state": "conflict", "reason": "interaction_conflict"})
            elif unread:
                buckets["unknown"].append({**item, "reason": "reply_delivery_unverified"})
            elif original:
                buckets["unknown"].append({**item, "reason": "original_event_no_longer_observed"})
    public = _public(delivery, evidence)
    return {"delivery_state": public.pop("state"), **public, "wait_timed_out": False, **buckets}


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
    if row is not None:
        evidence = json.loads(row["evidence_json"])
        evidence.setdefault("prompt_seen_turn_id", turn_id)
        evidence["reason"] = "queue_prompt_seen"
        db.execute("UPDATE host_delivery SET active=0,phase='prompt_seen',evidence_json=? WHERE notification_id=?",
                   (dumps(evidence), row["notification_id"]))


def _finish_turn(db, turn, *, normal):
    db.execute("UPDATE codex_turn SET phase=? WHERE seq=?", ("idle" if normal else "interrupted", turn["seq"]))


def _recover_slot(db, row, context):
    age = monotonic_ns() - row["claimed_ns"]
    if 0 <= age <= QUEUE_GRACE_NS:
        return False
    later = db.execute("""
        SELECT 1 FROM codex_turn origin JOIN codex_turn ended USING(host_session,host_context)
        WHERE origin.seq=? AND origin.host_context=? AND ended.seq>origin.seq AND ended.phase='idle' LIMIT 1
    """, (row["turn_seq"], context)).fetchone()
    if later is None:
        return False
    db.execute("""
        UPDATE host_delivery SET active=0,
            evidence_json=json_set(evidence_json,'$.possible_overlap',json('true'),
                                   '$.release_reason','later_normal_turn_and_cli_grace_elapsed')
        WHERE notification_id=?
    """, (row["notification_id"],))
    return True


def _hook_turn(state, thread, context, turn_id, event, payload):
    with state.write() as db:
        if is_callee_thread(db, thread):
            return
        if event == "UserPromptSubmit":
            _start_turn(db, thread, context, turn_id, payload.get("prompt"))
            return
        turn = _current_turn(db, thread, context)
        if turn is None:
            return
        if turn["turn_id"] != turn_id:
            if turn["phase"] in ("idle", "interrupted"):
                # A new, unpaired end invalidates the prior turn boundary.
                # A duplicate end for an already recorded turn changes nothing.
                db.execute("""
                    INSERT OR IGNORE INTO codex_turn(host_session,host_context,turn_id,phase)
                    VALUES(?,?,?,'unpaired')
                """, (thread, context, turn_id))
            return
        if turn["phase"] in ("interrupted", "unpaired"):
            return
        if event == "Interrupt":
            _finish_turn(db, turn, normal=False)
            return
        if turn["phase"] == "idle" or (turn["phase"] == "continuing" and payload["stop_hook_active"] is not True):
            return
        _verify_reads(db)
        pending = _eligible(state, db, thread, context)
        if not pending:
            _finish_turn(db, turn, normal=True)
            return
        db.execute("UPDATE codex_turn SET phase='continuing' WHERE seq=?", (turn["seq"],))
        notification, _ = _reserve(db, turn, pending, queue=False)
        return notification


def _emit_stop(state, notification, output):
    frame = (dumps({"decision": "block", "reason": _instruction(notification)}) + "\n").encode()
    try:
        if output.write(frame) != len(frame):
            raise OSError("Incomplete Stop hook output")
        output.flush()
        phase, reason = "stop_output", "stop_stdout_written"
    except OSError:
        phase, reason = "unknown", "stop_output_failed"
    with state.write() as db:
        row = _delivery(db, notification)
        evidence = {**json.loads(row["evidence_json"]), "reason": reason}
        db.execute("UPDATE host_delivery SET phase=?,evidence_json=? WHERE notification_id=?",
                   (phase, dumps(evidence), notification))


def _record_prompt(state, thread, context, turn_id, payload, deadline):
    while True:
        try:
            _hook_turn(state, thread, context, turn_id, "UserPromptSubmit", payload)
            return
        except sqlite3.OperationalError:
            if monotonic() + PROMPT_RETRY_DELAY + HOOK_SQLITE_WAIT >= deadline:
                raise
            sleep(PROMPT_RETRY_DELAY)


def hook(root, payload, output):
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
    deadline = monotonic() + PROMPT_RECORD_SECONDS
    with closing(State(root, timeout=HOOK_SQLITE_WAIT)) as state:
        if event == "UserPromptSubmit":
            _record_prompt(state, thread, context, turn_id, payload, deadline)
        elif notification := _hook_turn(state, thread, context, turn_id, event, payload):
            _emit_stop(state, notification, output)
    return 0


class Codex:
    def __init__(self, state, settings):
        self.state = state
        self.wire = Wire(settings)
        self.context = dumps(self.wire.context)
        self._stop = Event()
        self._change = Event()
        self._worker = Thread(target=self._run, name="codex-reminders", daemon=True)

    def start(self):
        self._worker.start()

    def stop(self):
        self._stop.set()
        self._change.set()
        self._worker.join(5)

    def wake(self):
        self._change.set()

    def decorate(self, call, body):
        thread = thread_id(call)
        if (not thread or body.get("provider") == "codex"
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
            self.wake()
        with self.state.read() as db:
            sub = db.execute("SELECT * FROM host_subscription WHERE host='codex' AND host_session=? AND operation_id=?",
                             (thread, body["operation_id"])).fetchone()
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
        while not self._stop.is_set():
            try:
                with self.state.read() as db:
                    threads = db.execute(
                        "SELECT DISTINCT host_session FROM host_subscription WHERE host='codex' ORDER BY host_session"
                    ).fetchall()
                for (thread,) in threads:
                    if not self._stop.is_set():
                        try:
                            self._tick(thread)
                        except STORE_ERRORS:
                            continue
            except STORE_ERRORS:
                pass
            self._change.wait(POLL_SECONDS)
            self._change.clear()

    def _tick(self, thread):
        with self.state.write() as db:
            if is_callee_thread(db, thread):
                return
            _verify_reads(db)
            active = _active(db, thread)
            if active is not None and not _recover_slot(db, active, self.context):
                return
            turn = _current_turn(db, thread, self.context)
            if turn is None or turn["phase"] != "idle":
                return
            pending = _eligible(self.state, db, thread, self.context, self.wire.identity())
            if not pending:
                return
            notification, message = _reserve(db, turn, pending, queue=True)
        # This commit is the final turn/consumption check. Only its caller can
        # send, once. Another turn may start between this commit and the CLI.
        self._send(thread, notification, message)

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
            db.execute("UPDATE host_delivery SET phase=?,host_receipt_id=?,evidence_json=? WHERE notification_id=?",
                       (phase, receipt["queue_message_id"], dumps(evidence), notification))
