"""Store receipt identity once per Codex scope, with an ordered logical view."""

from datetime import UTC, datetime

from chancery.common import fingerprint


INLINE_STORAGE = (None,) * 7
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_CATEGORIES = {name: tag for tag, name in enumerate(("native_event", "transport_receipt", "observer"), 1)}
_KINDS = {name: tag for tag, name in enumerate(("native_record", "history_page_consumed", "history_scan"), 1)}


def _text(column, tags):
    choices = " ".join(f"WHEN {tag} THEN '{name}'" for name, tag in tags.items())
    return f"CASE {column} {choices} ELSE {column} END"


DDL = f"""
CREATE UNIQUE INDEX codex_task_evidence_scope_seq ON codex_task(seq,task_id);
CREATE TABLE codex_evidence_scope (
  scope_id INTEGER PRIMARY KEY, scope_key BLOB NOT NULL UNIQUE,
  task_seq INTEGER NOT NULL, task_id TEXT NOT NULL, operation_id TEXT, turn_id TEXT,
  connection_id TEXT NOT NULL, owner_epoch INTEGER NOT NULL,
  action_id TEXT REFERENCES codex_action(action_id), attempt_no INTEGER,
  UNIQUE(scope_id,task_seq),
  FOREIGN KEY(task_seq,task_id) REFERENCES codex_task(seq,task_id),
  FOREIGN KEY(task_id,connection_id,owner_epoch) REFERENCES codex_connection(task_id,connection_id,owner_epoch),
  FOREIGN KEY(task_id,operation_id) REFERENCES codex_operation(task_id,operation_id),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES codex_task_turn(task_id,operation_id,turn_id)
);
CREATE INDEX codex_evidence_scope_task ON codex_evidence_scope(task_id,connection_id,owner_epoch);
CREATE INDEX codex_evidence_turn ON codex_evidence_scope(turn_id);
CREATE TABLE codex_evidence_record (
  event_id INTEGER PRIMARY KEY, scope_id INTEGER NOT NULL, task_seq INTEGER NOT NULL,
  category NOT NULL, kind NOT NULL, recorded_at NOT NULL,
  payload BLOB, bytes INTEGER NOT NULL CHECK(bytes>=0),
  digest BLOB NOT NULL CHECK(typeof(digest)='blob' AND length(digest)=32), event_key,
  body_id INTEGER REFERENCES codex_history_body(body_id), page_prefix BLOB, page_suffix BLOB,
  packed BLOB, pack_kind INTEGER,
  scan_start INTEGER REFERENCES codex_evidence_record(event_id),
  template_id INTEGER REFERENCES codex_history_body(body_id),
  CHECK(coalesce(
    (typeof(payload)='blob' AND bytes=length(payload) AND body_id IS NULL AND packed IS NULL AND pack_kind IS NULL
        AND template_id IS NULL)
    OR (payload IS NULL AND body_id IS NOT NULL AND typeof(page_prefix)='blob' AND typeof(page_suffix)='blob'
        AND pack_kind IN (1,2) AND packed IS NULL AND template_id IS NULL)
    OR (payload IS NULL AND body_id IS NULL AND typeof(packed)='blob' AND pack_kind IN (3,4) AND template_id IS NULL)
    OR (payload IS NULL AND typeof(packed)='blob' AND pack_kind=5 AND template_id IS NOT NULL)
  ,0)),
  FOREIGN KEY(scope_id,task_seq) REFERENCES codex_evidence_scope(scope_id,task_seq)
);
CREATE UNIQUE INDEX codex_evidence_key ON codex_evidence_record(task_seq,coalesce(event_key,digest));
CREATE INDEX codex_evidence_scope_event ON codex_evidence_record(scope_id,event_id);
CREATE INDEX codex_evidence_scan_start ON codex_evidence_record(scan_start) WHERE scan_start IS NOT NULL;
CREATE VIEW codex_evidence AS
  SELECT r.event_id,s.task_id,s.operation_id,s.turn_id,s.connection_id,s.owner_epoch,s.action_id,s.attempt_no,
    {_text('r.category', _CATEGORIES)} AS category, {_text('r.kind', _KINDS)} AS kind,
    CASE WHEN typeof(r.recorded_at)='integer' THEN
      strftime('%Y-%m-%dT%H:%M:%S',r.recorded_at/1000000,'unixepoch')||printf('.%06dZ',r.recorded_at%1000000)
      ELSE r.recorded_at END AS recorded_at,
    r.payload,r.bytes,lower(hex(r.digest)) AS sha256,
    CASE WHEN r.event_key IS NULL THEN lower(hex(r.digest))
      WHEN typeof(r.event_key)='blob' THEN lower(hex(r.event_key)) ELSE r.event_key END AS event_sha256,
    r.body_id,r.page_prefix,r.page_suffix,r.packed,r.pack_kind,r.scan_start,r.template_id
  FROM codex_evidence_record r JOIN codex_evidence_scope s USING(scope_id);
"""


def _binary_key(value):
    if isinstance(value, str) and len(value) == 64 and value.isascii() and value == value.lower():
        try:
            data = bytes.fromhex(value)
        except ValueError:
            return value
        if len(data) == 32:
            return data
    return value


def _scope(db, scope):
    key = bytes.fromhex(fingerprint(scope))
    saved = db.execute("SELECT scope_id,task_seq,task_id,operation_id,turn_id,connection_id,owner_epoch,action_id,attempt_no "
                       "FROM codex_evidence_scope WHERE scope_key=?", (key,)).fetchone()
    if saved is not None:
        if tuple(saved)[2:] != scope:
            raise ValueError("Codex evidence scope disagrees with its key")
        return saved["scope_id"], saved["task_seq"]
    (seq,) = db.execute("SELECT seq FROM codex_task WHERE task_id=?", (scope[0],)).fetchone()
    row = db.execute("""
        INSERT INTO codex_evidence_scope(scope_key,task_seq,task_id,operation_id,turn_id,connection_id,
          owner_epoch,action_id,attempt_no) VALUES(?,?,?,?,?,?,?,?,?) RETURNING scope_id
    """, (key, seq, *scope)).fetchone()
    return row[0], seq


def _stamp(value):
    if len(value) == 27 and value.endswith("Z"):
        try:
            stamp = datetime.fromisoformat(value)
        except ValueError:
            return value
        if stamp >= _EPOCH and stamp.isoformat(timespec="microseconds") == value[:-1] + "+00:00":
            delta = stamp - _EPOCH
            return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
    return value


def insert_record(db, scope, category, kind, stamp, payload, length, digest, key, *, event_id=None,
                  storage=INLINE_STORAGE, idempotent=False):
    scope_id, seq = _scope(db, scope)
    values = (event_id, scope_id, seq, _CATEGORIES.get(category, category), _KINDS.get(kind, kind), _stamp(stamp),
              payload, length, bytes.fromhex(digest), None if key == digest else _binary_key(key), *storage)
    query = """
        INSERT INTO codex_evidence_record(event_id,scope_id,task_seq,category,kind,recorded_at,payload,bytes,
            digest,event_key,body_id,page_prefix,page_suffix,packed,pack_kind,scan_start,template_id)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """
    if idempotent:
        query += " ON CONFLICT(task_seq,coalesce(event_key,digest)) DO NOTHING"
    row = db.execute(query + " RETURNING event_id", values).fetchone()
    return row[0] if row is not None else None


def find_receipt(db, seq, key):
    return db.execute("""
        SELECT e.* FROM codex_evidence_record r JOIN codex_evidence e USING(event_id)
        WHERE r.task_seq=? AND coalesce(r.event_key,r.digest)=?
    """, (seq, _binary_key(key))).fetchone()
