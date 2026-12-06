"""Codex delegation storage alongside the v0.2.3 state schema."""

from contextlib import suppress
from functools import lru_cache
from hashlib import sha256
import json
import os
import sqlite3
import sys

from chancery.common import dumps
from . import (LEGACY_SCHEMA_VERSION, StateError, _TaskLock, _check_task_id, _maintenance_lock_on_root, _open_private,
               _sync_dir, _validate_lock_identity)
from .codex_observation import DDL as OBSERVATION_DDL
from .codex_payload import DDL as HISTORY_DDL, decode_body, decode_payload
from .codex_records import DDL as RECORD_DDL, LEGACY_DDL as PACKED_RECORD_DDL


LEGACY_VERSION = 1
PACKED_VERSION = 2
VERSION = 3
LEGACY_DDL = """
CREATE TABLE codex_extension (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER NOT NULL,
  root_id TEXT NOT NULL REFERENCES state_meta(root_id), install_epoch INTEGER NOT NULL,
  lock_device INTEGER NOT NULL, lock_inode INTEGER NOT NULL
);
CREATE TABLE codex_task (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL UNIQUE,
  provider TEXT NOT NULL CHECK(provider='codex'), workspace TEXT NOT NULL, project_key TEXT NOT NULL,
  startup_json TEXT NOT NULL, created_at TEXT NOT NULL, legacy_seq INTEGER NOT NULL CHECK(legacy_seq>=0),
  owner_epoch INTEGER NOT NULL, owner_id TEXT, current_operation_id TEXT, active_operation_id TEXT,
  revision INTEGER NOT NULL DEFAULT 0, received_seq INTEGER, durable_seq INTEGER, consumed_seq INTEGER,
  head_json TEXT NOT NULL,
  CHECK(active_operation_id IS NULL OR (current_operation_id IS NOT NULL AND current_operation_id=active_operation_id)),
  FOREIGN KEY(task_id,current_operation_id) REFERENCES codex_operation(task_id,operation_id) DEFERRABLE INITIALLY DEFERRED,
  FOREIGN KEY(task_id,active_operation_id) REFERENCES codex_operation(task_id,operation_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX codex_task_page ON codex_task(legacy_seq DESC,seq DESC);
CREATE TABLE codex_operation (
  operation_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL REFERENCES codex_task(task_id),
  provider TEXT NOT NULL CHECK(provider='codex'), kind TEXT NOT NULL CHECK(kind IN ('dispatch','followup')),
  request_key TEXT NOT NULL, fingerprint TEXT NOT NULL, prompt_text TEXT NOT NULL, prompt_sha256 TEXT NOT NULL,
  accepted_at TEXT NOT NULL, outcome_json TEXT NOT NULL, prompt_context TEXT NOT NULL DEFAULT '',
  UNIQUE(provider,kind,request_key), UNIQUE(task_id,operation_id)
);
CREATE TABLE codex_connection (
  connection_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL REFERENCES codex_task(task_id),
  owner_epoch INTEGER NOT NULL, opened_at TEXT NOT NULL, UNIQUE(task_id,connection_id,owner_epoch)
);
CREATE TABLE codex_callee_thread (
  thread_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL UNIQUE REFERENCES codex_task(task_id),
  binding_event_id INTEGER NOT NULL REFERENCES codex_evidence(event_id), UNIQUE(task_id,thread_id)
);
CREATE UNIQUE INDEX codex_callee_hook_id ON codex_callee_thread(lower(thread_id));
CREATE TABLE codex_task_turn (
  turn_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL UNIQUE,
  thread_id TEXT, native_turn_id TEXT, client_user_message_id TEXT NOT NULL UNIQUE,
  connection_id TEXT NOT NULL REFERENCES codex_connection(connection_id),
  session_prompt_seq INTEGER NOT NULL CHECK(session_prompt_seq>0), prompt_rpc_json TEXT,
  native_binding_json TEXT NOT NULL, terminal_kind TEXT, terminal_at TEXT, terminal_seq INTEGER,
  outcome_json TEXT NOT NULL, answer_characters INTEGER NOT NULL CHECK(answer_characters>=0), answer_sha256 TEXT NOT NULL,
  UNIQUE(task_id,operation_id,turn_id), UNIQUE(task_id,session_prompt_seq), UNIQUE(thread_id,native_turn_id),
  UNIQUE(connection_id,prompt_rpc_json),
  CHECK(native_turn_id IS NULL OR thread_id IS NOT NULL),
  FOREIGN KEY(task_id,operation_id) REFERENCES codex_operation(task_id,operation_id),
  FOREIGN KEY(task_id,thread_id) REFERENCES codex_callee_thread(task_id,thread_id)
);
CREATE TABLE codex_interaction (
  request_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL, turn_id TEXT NOT NULL,
  connection_id TEXT NOT NULL REFERENCES codex_connection(connection_id),
  native_rpc_json TEXT NOT NULL CHECK(json_valid(native_rpc_json) AND json_type(native_rpc_json) IN ('integer','text')),
  method TEXT NOT NULL, generation INTEGER NOT NULL, review_json TEXT NOT NULL, state TEXT NOT NULL,
  UNIQUE(connection_id,native_rpc_json,method), UNIQUE(task_id,operation_id,turn_id,request_id),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES codex_task_turn(task_id,operation_id,turn_id)
);
CREATE INDEX codex_interaction_turn ON codex_interaction(turn_id,state);
CREATE TABLE codex_action (
  action_id TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL REFERENCES codex_task(task_id),
  operation_id TEXT, turn_id TEXT, request_id TEXT,
  kind TEXT NOT NULL CHECK(kind IN ('prompt','cancel','reply','callback_error')), scope_key TEXT NOT NULL UNIQUE,
  attempt_no INTEGER NOT NULL CHECK(attempt_no>=0), fingerprint TEXT NOT NULL, target_json TEXT NOT NULL, receipt_json TEXT,
  phase TEXT NOT NULL CHECK(phase IN ('intent','attempting','not_sent','sent','confirmed','unknown')),
  CHECK(kind='callback_error' OR operation_id IS NOT NULL),
  CHECK((kind='reply' AND request_id IS NOT NULL AND turn_id IS NOT NULL) OR (kind<>'reply' AND request_id IS NULL)),
  FOREIGN KEY(task_id,operation_id) REFERENCES codex_operation(task_id,operation_id),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES codex_task_turn(task_id,operation_id,turn_id),
  FOREIGN KEY(task_id,operation_id,turn_id,request_id) REFERENCES codex_interaction(task_id,operation_id,turn_id,request_id)
);
CREATE INDEX codex_action_task ON codex_action(task_id);
CREATE TABLE codex_evidence (
  event_id INTEGER PRIMARY KEY, task_id TEXT NOT NULL, operation_id TEXT, turn_id TEXT,
  connection_id TEXT NOT NULL, owner_epoch INTEGER NOT NULL, action_id TEXT REFERENCES codex_action(action_id),
  attempt_no INTEGER, category TEXT NOT NULL, kind TEXT NOT NULL, recorded_at TEXT NOT NULL,
  payload BLOB NOT NULL, bytes INTEGER NOT NULL CHECK(bytes=length(payload)), sha256 TEXT NOT NULL,
  event_sha256 TEXT NOT NULL, UNIQUE(task_id,event_sha256),
  FOREIGN KEY(task_id,connection_id,owner_epoch) REFERENCES codex_connection(task_id,connection_id,owner_epoch),
  FOREIGN KEY(task_id,operation_id) REFERENCES codex_operation(task_id,operation_id),
  FOREIGN KEY(task_id,operation_id,turn_id) REFERENCES codex_task_turn(task_id,operation_id,turn_id)
);
CREATE INDEX codex_evidence_turn ON codex_evidence(turn_id,event_id);
CREATE TABLE codex_answer_chunk (
  turn_id TEXT NOT NULL REFERENCES codex_task_turn(turn_id), from_char INTEGER NOT NULL, to_char INTEGER NOT NULL,
  body TEXT NOT NULL, PRIMARY KEY(turn_id,from_char), CHECK(to_char>from_char)
);
CREATE TABLE codex_usage_snapshot (
  event_id INTEGER PRIMARY KEY REFERENCES codex_evidence(event_id), turn_id TEXT NOT NULL REFERENCES codex_task_turn(turn_id),
  total_sha256 TEXT NOT NULL, parts_json TEXT NOT NULL, issues_json TEXT NOT NULL,
  UNIQUE(turn_id,total_sha256)
);
CREATE TABLE codex_usage_frontier (
  thread_id TEXT PRIMARY KEY NOT NULL REFERENCES codex_callee_thread(thread_id),
  event_id INTEGER NOT NULL REFERENCES codex_usage_snapshot(event_id)
);
CREATE TABLE codex_host_subscription (
  ticket TEXT PRIMARY KEY NOT NULL, host TEXT NOT NULL CHECK(host='claude'), host_session TEXT,
  origin_invocation_id TEXT NOT NULL UNIQUE REFERENCES call_audit(invocation_id),
  task_id TEXT NOT NULL, operation_id TEXT NOT NULL UNIQUE, binding_json TEXT NOT NULL,
  FOREIGN KEY(task_id,operation_id) REFERENCES codex_operation(task_id,operation_id)
);
CREATE TABLE codex_host_event (
  ticket TEXT NOT NULL REFERENCES codex_host_subscription(ticket), event_key TEXT NOT NULL, event_revision TEXT NOT NULL,
  orig_ref_json TEXT NOT NULL, observed_json TEXT NOT NULL, delivery_claim_json TEXT, consumption_json TEXT,
  PRIMARY KEY(ticket,event_key,event_revision)
);
"""
_EVIDENCE_START = LEGACY_DDL.index("CREATE TABLE codex_evidence (")
_EVIDENCE_END = LEGACY_DDL.index("CREATE TABLE codex_answer_chunk (")


def _packed_ddl(records):
    return (HISTORY_DDL + LEGACY_DDL[:_EVIDENCE_START] + records + LEGACY_DDL[_EVIDENCE_END:] + OBSERVATION_DDL
            ).replace("REFERENCES codex_evidence(event_id)", "REFERENCES codex_evidence_record(event_id)")


DDL = _packed_ddl(RECORD_DDL)


def _schema(ddl):
    return {sql.split()[3 if sql.startswith("CREATE UNIQUE INDEX") else 2]: sql for part in ddl.split(";")
            if (sql := part.strip())}


_SCHEMAS = {LEGACY_VERSION: _schema(LEGACY_DDL), PACKED_VERSION: _schema(_packed_ddl(PACKED_RECORD_DDL)),
            VERSION: _schema(DDL)}


def metadata(db):
    actual = {row["name"]: row["sql"] for row in db.execute(
        "SELECT name,sql FROM sqlite_schema WHERE name IN (SELECT value FROM json_each(?))",
        (dumps(list(_SCHEMAS[VERSION])),),
    )}
    if not actual:
        return None
    if "codex_extension" not in actual:
        raise StateError("Incomplete Codex delegation extension")
    try:
        rows = db.execute("SELECT * FROM codex_extension").fetchall()
        info = rows[0] if len(rows) == 1 else None
        if info is None or info["version"] not in _SCHEMAS:
            raise StateError("Unrecognized Codex delegation extension version")
        # SQLite's INTEGER affinity still permits nonnumeric text.
        if (actual != _SCHEMAS[info["version"]] or info["singleton"] != 1
                or type(info["install_epoch"]) is not int or info["install_epoch"] < 1
                or type(info["lock_device"]) is not int or type(info["lock_inode"]) is not int):
            raise StateError("Invalid Codex delegation extension structure or metadata")
        return info
    except (IndexError, sqlite3.Error) as exc:
        raise StateError("Invalid Codex delegation extension metadata") from exc


def initialize(db, root_id, epoch, lock):
    # State._initialize creates new roots with VERSION. This path adds a
    # missing extension to an existing root that older binaries can open.
    version = (LEGACY_VERSION if db.execute("PRAGMA user_version").fetchone()[0] == LEGACY_SCHEMA_VERSION
               else PACKED_VERSION)
    for sql in _SCHEMAS[version].values():
        db.execute(sql)
    db.execute("INSERT INTO codex_extension VALUES(1,?,?,?,?,?)",
               (version, root_id, epoch, lock.st_dev, lock.st_ino))


def upgrade_packed_view(db):
    """Enable SQL templates in the private staging generation of compact."""
    (version,) = db.execute("SELECT version FROM codex_extension WHERE singleton=1").fetchone()
    if version == PACKED_VERSION:
        db.execute("DROP VIEW codex_evidence")
        db.execute(_SCHEMAS[VERSION]["codex_evidence"])
        db.execute("UPDATE codex_extension SET version=? WHERE singleton=1", (VERSION,))


def verify_evidence(db):
    if metadata(db) is None:
        return

    @lru_cache(maxsize=8)
    def read_body(body_id):
        return decode_body(db, body_id)

    for row in db.execute("SELECT * FROM codex_evidence ORDER BY event_id"):
        if decode_payload(db, row, body_reader=read_body) is None:
            raise StateError(f"Codex native evidence failed verification at event {row['event_id']}")


def verified_payload(row, db=None):
    return decode_payload(db, row) is not None


def evidence_ref(row):
    return {"source": "codex_app_server", "event_id": row["event_id"],
            "byte_length": row["bytes"], "sha256": row["sha256"]}


def _discard_staged_lock(path):
    with suppress(FileNotFoundError):
        # Validate before removing the private staging name. Never truncate an
        # existing inode, which might already be linked at the final name.
        os.close(_open_private(path, os.O_RDONLY))
        path.unlink()


def _restore_task_lock(path, token, *, legacy_token=None):
    staged = path.with_name(f".codex-rebind-{token}.lock")
    try:
        fd = _open_private(path, os.O_RDONLY)
    except FileNotFoundError:
        _discard_staged_lock(staged)
        token_bytes = token.encode("ascii")
        fd = _open_private(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        try:
            if os.write(fd, token_bytes) != len(token_bytes):
                raise StateError("Short restored Codex task lock write")
            os.fsync(fd)
        finally:
            os.close(fd)
        # Publish a complete, synced token without replacing an existing lock.
        with suppress(FileExistsError):
            os.link(staged, path, follow_symlinks=False)
        fd = _open_private(path, os.O_RDONLY)
    try:
        stat = os.fstat(fd)
        if legacy_token is not None and os.pread(fd, 33, 0) == legacy_token.encode("ascii"):
            token = legacy_token
        identity = {"device": stat.st_dev, "inode": stat.st_ino, "token": token}
        _TaskLock(fd, path, identity, lambda: None).verify()
    finally:
        os.close(fd)
    _discard_staged_lock(staged)
    if legacy_token is not None:
        _discard_staged_lock(path.with_name(f".codex-rebind-{legacy_token}.lock"))
    _sync_dir(path.parent)
    return identity


def _same_installation_lock(db, root, info, lock):
    if info["lock_inode"] != lock.st_ino:
        return False
    if info["lock_device"] == lock.st_dev:
        return True
    if sys.platform != "darwin":
        return False
    if not _maintenance_lock_on_root(root, lock.st_dev, lock.st_ino):
        raise StateError("Task lock identity mismatch")

    # A maintenance lock has no token. Verify the existing Codex task
    # locks before treating an older extension epoch as the same installation.
    from .generation import verify_task_locks

    identities = {}
    for row in db.execute("SELECT task_id,head_json FROM codex_task"):
        identity = json.loads(row["head_json"]).get("lock_identity")
        _validate_lock_identity(identity)
        identities[row["task_id"]] = identity
    verify_task_locks(root, identities)
    return True


def rebind_cold_locks(db, root, info, epoch, lock, generation):
    if (epoch <= info["install_epoch"] or generation.identity != {"root_id": info["root_id"], "install_epoch": epoch}
            or _same_installation_lock(db, root, info, lock)):
        return
    # The archived extension and the target's fixed maintenance lock survive
    # compaction. The current state_meta epoch can advance before we commit.
    origin = [info[key] for key in ("root_id", "install_epoch", "lock_device", "lock_inode")]
    for task in db.execute("SELECT task_id,head_json FROM codex_task"):
        task_id = task["task_id"]
        _check_task_id(task_id)
        head = json.loads(task["head_json"])
        original = head.get("lock_identity")
        _validate_lock_identity(original)
        scope = [lock.st_ino, task_id, original["token"]]
        previous = sha256(dumps(["codex-cold-task-lock", *origin, lock.st_dev, *scope]).encode()).hexdigest()[:32]
        token, legacy_token = previous, None
        if sys.platform == "darwin":
            # A retry may find the lock already published but the SQLite
            # transaction rolled back before a device-renumbering reboot.
            token = sha256(dumps(["codex-cold-task-lock-v2", *origin, generation.state_root_id, *scope])
                           .encode()).hexdigest()[:32]
            legacy_token = previous
        path = root / "locks" / f"task-{task_id}.lock"
        head["lock_identity"] = _restore_task_lock(path, token, legacy_token=legacy_token)
        db.execute("UPDATE codex_task SET owner_epoch=owner_epoch+1,owner_id=NULL,head_json=?,revision=revision+1 "
                   "WHERE task_id=?", (dumps(head), task_id))


def recover_cold_restore(root, lock):
    """Converge a restored extension under the state's fixed exclusive lock."""
    from .generation import _connect, checkpoint, inspect_generation, verify_task_locks

    store = root / "store"
    with _connect(store) as db:
        info = metadata(db)
        root_id, epoch = db.execute("SELECT root_id,install_epoch FROM state_meta").fetchone()
        if info is None:
            return False
        if info["root_id"] != root_id or info["install_epoch"] > epoch:
            raise StateError("Codex delegation extension does not match its state generation")
        if info["install_epoch"] == epoch or _same_installation_lock(db, root, info, lock):
            return False

    checkpoint(store)
    generation = inspect_generation(store, exact=False)
    verify_task_locks(root, generation.locks)
    with _connect(store) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        rebind_cold_locks(db, root, info, epoch, lock, generation)
        db.execute("UPDATE codex_extension SET install_epoch=?,lock_device=?,lock_inode=? WHERE singleton=1",
                   (epoch, lock.st_dev, lock.st_ino))
    return True


def is_callee_thread(db, thread_id):
    return db.execute("SELECT 1 FROM codex_callee_thread WHERE lower(thread_id)=?", (thread_id.lower(),)).fetchone() is not None
