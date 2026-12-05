"""Persist the original event and the proof for each stage of delivery."""

from contextlib import contextmanager
import fcntl
from hashlib import sha256
from hmac import compare_digest
import json
import os
from time import monotonic, sleep
from uuid import uuid4

from chancery.common import dumps, utc_now

from . import SCHEMA_VERSION, STATE_IN_USE, State, StateError, _flock_try, _open_private, _validate_tree, _validated_root
from .v026 import WATCH_HOSTS, OperationRef
from .v026_schema import AGY_SUBSCRIPTION_INDEX_DDL, subscription_ddl, subscription_layout, validate_shared_schema


@contextmanager
def _upgrade_lock(root, *, dry_run):
    # v0.2.6 State instances hold a shared lock here for their entire lifetime.
    # Use the existing lock file even for preview. Never create a root or a lock.
    _validate_tree(root)
    path = root / "locks" / "maintenance.lock"
    fd = _open_private(path, os.O_RDONLY)
    try:
        exclusive = _flock_try(fd)
        if not exclusive and (not dry_run or not _flock_try(fd, fcntl.LOCK_SH)):
            raise StateError(STATE_IN_USE)
        if os.path.lexists(root / "maintenance.json"):
            raise StateError("Finish state maintenance before upgrading notification subscriptions")
        yield exclusive
    finally:
        os.close(fd)


def _subscription_cut(db):
    result = {}
    for table, key in (("v026_subscription", "ticket"), ("v026_delivery", "notification_id"), ("v026_event", "event_id")):
        digest = sha256()
        count = 0
        for (value,) in db.execute(f"SELECT {key} FROM {table} ORDER BY {key}"):
            digest.update((dumps(value) + "\n").encode("utf-8"))
            count += 1
        result[table] = {"rows": count, "primary_keys_sha256": digest.hexdigest()}
    return result


def _rebuild_subscriptions(db):
    objects = db.execute("""
        SELECT sql FROM sqlite_schema WHERE tbl_name='v026_subscription'
        AND type IN ('index','trigger') AND sql IS NOT NULL ORDER BY type,name
    """).fetchall()
    db.execute(subscription_ddl("v026_subscription_upgrade"))
    db.execute("INSERT INTO v026_subscription_upgrade SELECT * FROM v026_subscription")
    db.execute("DROP TABLE v026_subscription")
    db.execute("ALTER TABLE v026_subscription_upgrade RENAME TO v026_subscription")
    for (sql,) in objects:
        db.execute(sql)
    db.execute(AGY_SUBSCRIPTION_INDEX_DDL)


def _upgrade_plan(db, exclusive):
    if db.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION:
        raise StateError("The agy subscription upgrade expects an existing schema 4 state root")
    validate_shared_schema(db)
    layout = subscription_layout(db)
    return {
        "status": "planned" if layout == "legacy" else "unchanged",
        "layout": layout, "schema_version": SCHEMA_VERSION,
        "old_writer_barrier": "exclusive" if exclusive else "in_use",
        "v026_compatibility": {
            "existing_ticket_reads": True, "existing_host_writes": True,
            "agy_ticket_watch_and_read": False,
            "requires_stopping_state_users_for_upgrade": True,
        },
    }


def upgrade_agy_subscriptions(state, *, dry_run=False, pre_upgrade_backup=None):
    """Review or atomically extend a closed schema 4 root, identified by path."""
    from .cutover import LiveSnapshotChanged, _snapshot, verify_agy_upgrade_backup
    from .generation import _connect

    root = _validated_root(state.root if isinstance(state, State) else state)
    with _upgrade_lock(root, dry_run=dry_run) as exclusive:
        if dry_run:
            deadline = monotonic() + 1
            while True:
                try:
                    with _snapshot(root) as db, db:
                        db.execute("BEGIN")
                        report = _upgrade_plan(db, exclusive)
                        if pre_upgrade_backup is not None and exclusive and report["layout"] == "legacy":
                            report["pre_upgrade_backup"] = verify_agy_upgrade_backup(root, pre_upgrade_backup)
                        return report
                except LiveSnapshotChanged:
                    remaining = deadline - monotonic()
                    if exclusive or remaining <= 0:
                        raise
                    # A live writer may finish an ordinary state update during
                    # the copy. Retry preview without opening the live DB.
                    sleep(min(0.05, remaining))
        with _connect(root / "store") as db:
            report = _upgrade_plan(db, exclusive)
            if report["layout"] == "agy":
                return report
            if pre_upgrade_backup is not None:
                report["pre_upgrade_backup"] = verify_agy_upgrade_backup(root, pre_upgrade_backup)
            # Keep the child FKs pointing to the final name. Replacing the
            # parent with enforcement enabled would reject the temporary gap.
            db.execute("PRAGMA foreign_keys=OFF")
            with db:
                db.execute("BEGIN IMMEDIATE")
                before = _subscription_cut(db)
                _rebuild_subscriptions(db)
                after = _subscription_cut(db)
                if before != after or subscription_layout(db) != "agy":
                    raise StateError("Notification subscription upgrade failed the row and key verification")
                if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
                    raise StateError("Notification subscription upgrade failed the SQLite foreign key check")
                return {**report, "status": "upgraded", "previous_layout": "legacy", "layout": "agy",
                        "foreign_key_check": "ok", "before": before, "after": after}


def _parts(operation):
    return operation.provider, operation.task_id, operation.operation_id


def _transaction(db):
    if not db.in_transaction:
        raise RuntimeError("Notification writes require the caller's SQLite transaction")


def _text(value):
    return isinstance(value, str) and bool(value)


def agy_origin(context):
    if context:
        try:
            origin = json.loads(context)
        except (ValueError, TypeError):
            return None
        if isinstance(origin, dict) and _text(origin.get("owner")) and (
            _text(origin.get("session"))
            or origin.get("session") is None and _text(origin.get("claim_sha256")) and _text(origin.get("status_sha256"))
        ):
            return origin
    return None


def agy_secret_matches(secret, expected):
    return _text(secret) and _text(expected) and compare_digest(sha256(secret.encode()).hexdigest(), expected)


def agy_claim_matches(row, session, claim):
    origin = agy_origin(row["host_context"])
    if origin is None or not _text(session):
        return False
    if row["binding_level"] == "session":
        return session == row["host_session"]
    if origin.get("session") is not None:
        return session == origin["session"]
    return agy_secret_matches(claim, origin["claim_sha256"])


def agy_read_key(claim_token):
    # The stdout receipt proves access to this watch's output without exposing
    # the internal token that permits changing its delivery state.
    return sha256(("agy notification read:" + claim_token).encode()).hexdigest()


def agy_reader_matches(row, *, owner, session, credential):
    origin = agy_origin(row["host_context"])
    if origin is None or not owner or origin["owner"] != owner or row["binding_level"] != "session":
        return False
    if session is not None:
        return session == row["host_session"]
    if origin.get("session") is not None or not _text(credential):
        return False
    claim = json.loads(row["claim_json"] or "{}")
    return _text(claim.get("token")) and compare_digest(credential.encode(), agy_read_key(claim["token"]).encode())


class Notifications:
    @staticmethod
    def _link(db, ticket, event_id, operation):
        db.execute("""
            INSERT INTO v026_delivery(notification_id,ticket,event_id,provider,task_id,operation_id,state)
            VALUES (?,?,?,?,?,?,'pending') ON CONFLICT(ticket,event_id) DO NOTHING
        """, (uuid4().hex, ticket, event_id, *_parts(operation)))

    def publish(self, db, event):
        _transaction(db)
        operation = OperationRef(*(event["binding"][key] for key in ("provider", "task_id", "operation_id")))
        row = db.execute("""
            INSERT INTO v026_event(provider,task_id,operation_id,kind,revision,recorded_at,binding_json,facts_json)
            VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(provider,task_id,operation_id,kind,revision) DO NOTHING
            RETURNING event_id
        """, (*_parts(operation), event["kind"], event["revision"], event["recorded_at"], dumps(event["binding"]),
              dumps(event["facts"]))).fetchone()
        if row is None:
            row = db.execute("""
                SELECT event_id,binding_json,facts_json FROM v026_event
                WHERE provider=? AND task_id=? AND operation_id=? AND kind=? AND revision=?
            """, (*_parts(operation), event["kind"], event["revision"])).fetchone()
            if json.loads(row["binding_json"]) != event["binding"] or json.loads(row["facts_json"]) != event["facts"]:
                raise ValueError("Event revision already identifies different evidence")
            return row["event_id"]
        event_id = row[0]
        for recipient in db.execute("""
            SELECT ticket FROM v026_subscription WHERE provider=? AND task_id=? AND operation_id=? AND state<>'closed'
        """, _parts(operation)):
            self._link(db, recipient[0], event_id, operation)
        return event_id

    def subscribe(self, db, operation, subscriber):
        _transaction(db)
        origin = db.execute("SELECT connection_id,task_id,operation_id FROM call_audit WHERE invocation_id=?",
                            (subscriber["origin_invocation_id"],)).fetchone()
        if origin is None or tuple(origin) != (subscriber["connection_id"], operation.task_id, operation.operation_id):
            raise ValueError("Subscription does not belong to the original call")
        host, channel = subscriber["host"], subscriber["channel"]
        session, context = subscriber.get("host_session"), subscriber.get("host_context")
        watch = channel == "event_wake" and host in WATCH_HOSTS
        if host == "agy" and (not watch or agy_origin(context) is None):
            raise ValueError("An agy watch needs a verified origin context")
        if watch:
            if session is not None or host != "agy" and context is not None:
                raise ValueError("Watch session proof is recorded by ticket claim")
            state, level = "pending_binding", "pending"
        elif channel == "scheduled_check" and host == "dsh" and session is None and context is None:
            state, level = "active", "origin_connection"
        elif _text(session) and _text(context):
            state, level = "active", "session"
        else:
            raise ValueError("A direct subscription needs a verified host session and context")
        ticket = uuid4().hex
        row = db.execute("""
            INSERT INTO v026_subscription(ticket,provider,task_id,operation_id,host,recipient_key,host_session,
               host_context,connection_id,origin_invocation_id,channel,progress_interval_seconds,state,binding_level,bound_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(provider,task_id,operation_id,recipient_key)
            DO NOTHING RETURNING ticket
        """, (ticket, *_parts(operation), host, subscriber["recipient_key"], session, context,
              subscriber["connection_id"], subscriber["origin_invocation_id"], channel,
              subscriber["progress_interval_seconds"], state, level, None if watch else utc_now())).fetchone()
        if row is None:
            old = db.execute("""
                SELECT * FROM v026_subscription WHERE provider=? AND task_id=? AND operation_id=? AND recipient_key=?
            """, (*_parts(operation), subscriber["recipient_key"])).fetchone()
            if (old["host"] != host or old["channel"] != channel or old["connection_id"] != subscriber["connection_id"]
                    or host == "agy" and old["host_context"] != context
                    or not watch and (old["host_session"], old["host_context"]) != (session, context)):
                raise ValueError("Recipient key already binds a different host context")
            return old["ticket"]
        for (event_id,) in db.execute("""
            SELECT event_id FROM v026_event WHERE provider=? AND task_id=? AND operation_id=? ORDER BY event_id
        """, _parts(operation)):
            self._link(db, ticket, event_id, operation)
        return ticket

    @staticmethod
    def _watch_binding(row):
        return {"operation": OperationRef(row["provider"], row["task_id"], row["operation_id"]), "state": row["state"],
                "level": row["binding_level"], "host_session": row["host_session"], "host_context": row["host_context"]}

    def host_for_ticket(self, db, ticket):
        row = db.execute("""
            SELECT host FROM v026_subscription WHERE ticket=? AND channel='event_wake' AND host IN ('kimi','dsh','agy')
        """, (ticket,)).fetchone()
        return row["host"] if row is not None else None

    def claim_subscription(self, db, ticket, proof):
        _transaction(db)
        row = db.execute("""
            SELECT * FROM v026_subscription WHERE ticket=? AND channel='event_wake' AND host IN ('kimi','dsh','agy')
        """, (ticket,)).fetchone()
        if row is None or row["host"] != proof.get("host"):
            return None
        session, context = proof.get("host_session"), proof.get("host_context")
        if (session is not None and not _text(session) or context is not None and not _text(context)
                or session is None and context is not None):
            return None
        if row["host"] in {"dsh", "agy"} and session is None:
            return None
        if row["host"] == "agy":
            if context != row["host_context"] or not agy_claim_matches(row, session, proof.get("claim")):
                return None
            # A connection can carry several conversations. Exclusivity only
            # applies to live claims on this original operation.
            if row["state"] != "closed" and db.execute("""
                SELECT 1 FROM v026_subscription s
                WHERE s.host='agy' AND s.connection_id=? AND (s.provider,s.task_id,s.operation_id)=(?,?,?)
                  AND s.state<>'closed' AND s.host_session<>?
                  AND NOT EXISTS (
                    SELECT 1 FROM v026_task_close c WHERE (c.provider,c.task_id)=(s.provider,s.task_id)
                  )
                LIMIT 1
            """, (row["connection_id"], row["provider"], row["task_id"], row["operation_id"], session)).fetchone():
                return None
        if row["binding_level"] == "session" and (session, context) != (row["host_session"], row["host_context"]):
            return None
        if row["state"] == "closed":
            return self._watch_binding(row)
        if row["state"] == "pending_binding":
            row = db.execute("""
                UPDATE v026_subscription SET host_session=?,host_context=?,binding_level=?,state='active',bound_at=?
                WHERE ticket=? AND state='pending_binding' RETURNING *
            """, (session, context, "session" if session is not None else "ticket_only", utc_now(), ticket)).fetchone()
        return self._watch_binding(row) if row is not None else None

    def pending_deliveries(self, db, ticket, *, limit, current=None):
        if type(limit) is not int or limit < 1:
            raise ValueError("Limit must be positive")
        wanted = dumps(list(current)) if current is not None else None
        rows = db.execute("""
            SELECT d.notification_id,d.ticket,d.state,e.* FROM v026_delivery d JOIN v026_event e USING(event_id)
            JOIN v026_subscription s USING(ticket)
            WHERE d.ticket=? AND s.state='active' AND d.state IN ('pending','not_sent')
              AND (? IS NULL OR e.event_id IN (
                  SELECT v.event_id FROM json_each(?) j JOIN v026_event v
                  ON (v.provider,v.task_id,v.operation_id,v.kind,v.revision)=
                     (s.provider,s.task_id,s.operation_id,json_extract(j.value,'$[0]'),json_extract(j.value,'$[1]'))
              ))
            ORDER BY CASE e.kind WHEN 'needs_interaction' THEN 0 WHEN 'completed' THEN 0 WHEN 'failed' THEN 0
                 WHEN 'start_failed' THEN 1 WHEN 'start_unconfirmed' THEN 1 WHEN 'observation_ended' THEN 1
                 WHEN 'stuck' THEN 2 ELSE 3 END,e.event_id LIMIT ?
        """, (ticket, wanted, wanted, limit))
        return [{"notification_id": row["notification_id"], "event_id": row["event_id"], "ticket": row["ticket"],
                 "state": row["state"],
                 "event": {"binding": json.loads(row["binding_json"]), "facts": json.loads(row["facts_json"]),
                           **{key: row[key] for key in ("kind", "revision", "recorded_at")}}} for row in rows]

    def set_subscription_state(self, db, ticket, state):
        _transaction(db)
        db.execute("""
            UPDATE v026_subscription SET
              state=CASE WHEN ?='active' AND binding_level='pending' THEN 'pending_binding' ELSE ? END,
              schedule_json=CASE WHEN ? IN ('paused','closed') AND schedule_json IS NOT NULL
                 THEN json_set(schedule_json,'$.allow_reschedule',json('false'),'$.next_at',NULL)
                 ELSE schedule_json END
            WHERE ticket=? AND state<>'closed'
        """, (state, state, state, ticket))

    def set_schedule(self, db, ticket, schedule, *, expected_revision):
        _transaction(db)
        allow, due = schedule["allow_reschedule"], schedule["next_at"]
        if type(allow) is not bool or (not _text(due) if allow else due is not None):
            raise ValueError("Schedule advice requires a time only when rescheduling is allowed")
        return db.execute("""
            UPDATE v026_subscription SET schedule_json=?
            WHERE ticket=? AND channel='scheduled_check' AND (state='active' OR ?=0)
              AND json_extract(schedule_json,'$.revision') IS ?
        """, (dumps(schedule), ticket, allow, expected_revision)).rowcount == 1

    @staticmethod
    def _delivery_scope(db, notification_id, proof):
        if type(proof.get("event_id")) is not int:
            return None
        row = db.execute("""
            SELECT s.*,d.state AS delivery_state,d.claim_json FROM v026_delivery d JOIN v026_subscription s USING(ticket)
            JOIN v026_event e USING(event_id)
            WHERE d.notification_id=? AND s.state='active' AND s.ticket=? AND s.host=?
              AND e.event_id=? AND e.operation_id=? AND e.revision=?
        """, (notification_id, *(proof.get(key) for key in ("ticket", "host", "event_id", "operation_id", "revision")))).fetchone()
        if row is None:
            return None
        via = proof.get("via")
        session_match = row["binding_level"] == "session" and (
            proof.get("host_session"), proof.get("host_context"),
        ) == (row["host_session"], row["host_context"])
        if via == "host_session" and row["host"] != "agy" and session_match:
            return row
        if via == "watch_ticket" and row["channel"] == "event_wake" and row["host"] in WATCH_HOSTS:
            if row["host"] == "agy" and proof.get("connection_id") != row["connection_id"]:
                return None
            if session_match or row["binding_level"] == "ticket_only" and row["host"] == "kimi":
                return row
        if (via == "origin_connection" and row["binding_level"] == "origin_connection"
                and proof.get("connection_id") == row["connection_id"]):
            return row
        return None

    def claim_delivery(self, db, notification_id, claim):
        _transaction(db)
        if not _text(claim.get("token")):
            raise ValueError("Delivery claim needs a unique token")
        if self._delivery_scope(db, notification_id, claim) is None:
            return False
        return db.execute("""
            UPDATE v026_delivery SET state='claimed',claim_json=?
            WHERE notification_id=? AND state IN ('pending','not_sent')
        """, (dumps(claim), notification_id)).rowcount == 1

    def record_delivery(self, db, notification_id, state, *, claim_token, facts):
        _transaction(db)
        if state not in {"not_sent", "host_received", "delivery_unknown", "suppressed"}:
            raise ValueError("Invalid delivery result")
        return db.execute("""
            UPDATE v026_delivery SET state=?,delivery_json=?
            WHERE notification_id=? AND json_extract(claim_json,'$.token')=?
              AND state IN ('claimed','delivery_unknown')
        """, (state, dumps(facts), notification_id, claim_token)).rowcount == 1

    def abandon_watch_claim(self, db, ticket):
        """Reconcile after an authenticated watch has obtained the exclusive ticket lease."""
        _transaction(db)
        db.execute("""
            UPDATE v026_delivery SET state='delivery_unknown',delivery_json=?
            WHERE ticket=? AND state='claimed' AND json_extract(claim_json,'$.via')='watch_ticket'
        """, (dumps({"source": "watch_stdout", "reason": "watch_exited_before_receipt"}), ticket))

    def consume(self, db, notification_id, proof, *, agy_reader=None):
        _transaction(db)
        row = self._delivery_scope(db, notification_id, proof)
        if row is None:
            return False
        if row["host"] == "agy" and (agy_reader is None or not agy_reader_matches(row, **agy_reader)
                                      or db.execute("SELECT 1 FROM v026_task_close WHERE provider=? AND task_id=?",
                                                    (row["provider"], row["task_id"])).fetchone()):
            return False
        state = row["delivery_state"]
        if state not in {"host_received", "claimed", "delivery_unknown"}:
            return False
        if proof["via"] == "watch_ticket" and (state != "host_received" or row["host"] == "agy") and not db.execute("""
            SELECT 1 FROM call_audit
            WHERE invocation_id=? AND connection_id=? AND tool='wait' AND (provider,task_id,operation_id)=(?,?,?)
              AND json_extract(output_json,'$.notification_id')=?
              AND json_type(output_json,'$.is_error')='false' AND json_type(output_json,'$.flushed')='true'
              AND json_extract(output_json,'$.frame_bytes')>0
              AND json_extract(output_json,'$.bytes_written')=json_extract(output_json,'$.frame_bytes')
        """, (proof.get("read_invocation_id"), row["connection_id"],
              row["provider"], row["task_id"], row["operation_id"], notification_id)).fetchone():
            return False
        cur = db.execute("""
            UPDATE v026_delivery SET state='consumed',consumption_json=?
            WHERE notification_id=? AND state=?
        """, (dumps(proof), notification_id, state))
        if cur.rowcount != 1:
            return False
        self.close_settled(db, row["ticket"], OperationRef(row["provider"], row["task_id"], row["operation_id"]))
        return True

    def close_settled(self, db, ticket, operation):
        """Retire a settled subscription once its terminal revisions have been consumed."""
        _transaction(db)
        scope = _parts(operation)
        if not db.execute("""
            SELECT 1 WHERE (
              EXISTS (SELECT 1 FROM v026_native_terminal WHERE (provider,task_id,operation_id)=(?,?,?))
              OR EXISTS (SELECT 1 FROM v026_capacity WHERE (provider,task_id,operation_id)=(?,?,?) AND state='released')
            )
        """, (*scope, *scope)).fetchone():
            return False
        if operation.provider == "codex":
            from chancery.hosts import events

            if events.codex_completion_owed(db, ticket, operation):
                return False
        # A consumed settled Codex revision supersedes the provisional answer
        # notification. Its historical delivery evidence is retained as saved.
        if db.execute("""
            SELECT 1 FROM v026_delivery d JOIN v026_event e USING(event_id)
            WHERE d.ticket=? AND d.state NOT IN ('consumed','suppressed')
              AND NOT (? AND e.kind='completed' AND json_type(e.facts_json,'$.answer_pending') IS 'true')
        """, (ticket, operation.provider == "codex")).fetchone():
            return False
        self.set_subscription_state(db, ticket, "closed")
        return True


notifications = Notifications()
