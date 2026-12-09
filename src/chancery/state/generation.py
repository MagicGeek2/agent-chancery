"""Validate the SQLite cut and all private evidence referenced by a generation."""

from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from itertools import groupby, zip_longest
import json
import os
import sqlite3
import stat
import time

from chancery.usage.ledger import evidence_references

from . import (APPLICATION_ID, LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, StateError, _check_private, _check_task_id, _ensure_dir,
               _open_private, _open_task_lock, _sync_dir, _validate_lock_identity, _write_lock_token, _TaskLock)
from .archive import DATABASE, FORMAT_VERSION, SCHEMA, file_facts, json_bytes, parse_json, validate_path
from .codex_extension import (
    LEGACY_VERSION as INLINE_CODEX_VERSION, evidence_ref, metadata as codex_metadata, upgrade_packed_view,
    verify_evidence,
)
from .codex_payload import SHARD_BYTES, decode_payload, prepare_payload, record_ref, stage_body, store_page
from .journal import active_segment, committed_segments, verify_members
from .retirement import DIRECTORY as RETIREMENT_DIRECTORY
from .v025_extension import metadata as v025_metadata, rebind_root


def private_files(directory):
    _check_private(directory.lstat(), directory, directory=True)
    for path in directory.iterdir():
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode):
            yield from private_files(path)
        else:
            _check_private(info, path)
            yield path, info


def _connect(store, *, immutable=False):
    database = store / DATABASE
    _check_private(database.lstat(), database)
    uri = f"{database.as_uri()}?mode=ro&immutable=1" if immutable else f"{database.as_uri()}?mode=rw"
    db = sqlite3.connect(uri, uri=True)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        if not immutable:
            db.execute("PRAGMA synchronous=FULL")
        if (db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
                or db.execute("PRAGMA user_version").fetchone()[0] not in {LEGACY_SCHEMA_VERSION, SCHEMA_VERSION}):
            raise StateError("Unrecognized state database or schema version")
        return closing(db)
    except BaseException:
        db.close()
        raise


def checkpoint(store):
    with _connect(store) as db:
        if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            raise StateError("State database is not in WAL mode")
        busy, _, _ = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if busy:
            raise StateError("State database is busy during WAL checkpoint")
    fd = _open_private(store / DATABASE, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    _sync_dir(store)


@dataclass
class Generation:
    identity: dict
    files: tuple
    locks: dict
    active_segments: dict
    cut: dict
    state_root_id: str | None
    schema_version: int

    @property
    def descriptor(self):
        return {**self.identity, "sha256": sha256(json_bytes(self.files)).hexdigest()}

    def manifest(self, created_at):
        return {
            "schema": SCHEMA, "format_version": FORMAT_VERSION, "schema_version": self.schema_version,
            **self.identity, "cut": {**self.cut, "created_at": created_at}, "files": list(self.files),
        }


def _put_file(by_path, store, relative, expected=None):
    validate_path(relative)
    if relative not in by_path:
        size, digest = file_facts(store / relative)
        by_path[relative] = {"path": relative, "bytes": size, "sha256": digest}
    row = by_path[relative]
    if expected is not None and (row["bytes"], row["sha256"]) != expected:
        raise StateError("Referenced state evidence differs from its recorded length or digest")


def _separate_native(db, store, tasks, by_path):
    active_segments = {}
    native_rows = db.execute("SELECT * FROM native_member ORDER BY task_id,first_seq")
    for task_id, rows in groupby(native_rows, key=lambda row: row["task_id"]):
        active = active_segment(tasks[task_id]["head_json"])
        next_seq = 1
        for number, file_rel, members in committed_segments(task_id, rows, active):
            fd = _open_private(store / file_rel, os.O_RDONLY)
            try:
                next_seq, _ = verify_members(fd, members, file_rel, next_seq, exact=True)
            finally:
                os.close(fd)
            _put_file(by_path, store, file_rel)
            if number == active:
                active_segments[task_id] = active
    return active_segments


def inspect_generation(store, *, exact):
    actual = {path.relative_to(store).as_posix(): info for path, info in private_files(store)}
    if actual.get(DATABASE + "-wal") and actual[DATABASE + "-wal"].st_size:
        raise StateError("State generation still has uncheckpointed WAL data")
    by_path = {}
    _put_file(by_path, store, DATABASE)
    with os.fdopen(_open_private(store / DATABASE, os.O_RDONLY), "rb") as raw:
        if raw.read(20)[18:] != b"\x02\x02":
            raise StateError("State database is not in WAL mode")

    with _connect(store, immutable=True) as db:
        if [row[0] for row in db.execute("PRAGMA integrity_check")] != ["ok"]:
            raise StateError("SQLite integrity check failed")
        if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise StateError("SQLite foreign key check failed")
        meta = db.execute("SELECT singleton,root_id,install_epoch FROM state_meta").fetchall()
        if (len(meta) != 1 or meta[0][0] != 1 or not isinstance(meta[0][1], str) or not meta[0][1]
                or type(meta[0][2]) is not int or meta[0][2] < 1):
            raise StateError("Invalid state generation identity")
        identity = dict(root_id=meta[0][1], install_epoch=meta[0][2])
        verify_evidence(db)
        v025 = v025_metadata(db)
        schema_version = db.execute("PRAGMA user_version").fetchone()[0]
        if schema_version == SCHEMA_VERSION:
            from .v026_schema import validate_shared_schema

            validate_shared_schema(db)

        tasks = {row["task_id"]: row for row in db.execute("SELECT seq,task_id,head_json FROM task")}
        locks = {}
        for task_id, task in tasks.items():
            _check_task_id(task_id)
            if task["seq"] <= 0:
                raise StateError("Invalid state task sequence")
            head = parse_json(task["head_json"])
            if not isinstance(head, dict) or head.get("pending_truncate") is not None:
                raise StateError("Unresolved native tail recovery prevents maintenance")
            _validate_lock_identity(head.get("lock_identity"))
            locks[task_id] = head["lock_identity"]

        active_segments = _separate_native(db, store, tasks, by_path)
        for row in db.execute("SELECT request_id,file_rel,bytes,sha256 FROM permission_snapshot"):
            if row["file_rel"] != f"permissions/{row['request_id']}/{row['sha256']}.json":
                raise StateError("Permission snapshot path disagrees with its recorded identity")
            _put_file(by_path, store, row["file_rel"], (row["bytes"], row["sha256"]))
        try:
            references = evidence_references(db)
        except (KeyError, TypeError, ValueError) as exc:
            raise StateError(f"Invalid sealed usage evidence references: {exc}") from exc
        for relative, expected in references.items():
            _put_file(by_path, store, relative, expected)
        for name in actual:
            if name.startswith(RETIREMENT_DIRECTORY + "/"):
                _put_file(by_path, store, name)
        if schema_version == SCHEMA_VERSION:
            _verify_retirement_resources(db, store, by_path)

        cut = {
            "task_seq": max((row["seq"] for row in tasks.values()), default=0),
            "published_call_seq": db.execute("SELECT coalesce(max(published_seq),0) FROM call_audit").fetchone()[0],
        }
    leftovers = set(actual) - set(by_path) - {DATABASE + "-wal", DATABASE + "-shm"}
    for name in leftovers:
        validate_path(name)
        if exact or (name.startswith("native/") and actual[name].st_size):
            raise StateError("State generation contains uncommitted evidence")
        if not name.startswith("native/") and file_facts(store / name)[1] != name.rsplit("/", 1)[-1].split(".")[0]:
            raise StateError("Unreferenced state evidence is not content-addressed")
    return Generation(identity, tuple(by_path[name] for name in sorted(by_path)), locks, active_segments, cut,
                      v025["state_root_id"] if v025 is not None else None, schema_version)


def create_layout(store):
    for name in ("native", "permissions", "usage", "usage/evidence", RETIREMENT_DIRECTORY):
        _ensure_dir(store / name)


def _verify_retirement_resources(db, store, by_path):
    for row in db.execute("SELECT payload FROM codex_evidence WHERE kind='native_retirement'"):
        payload = parse_json(row["payload"])
        if not isinstance(payload, dict):
            raise StateError("Invalid retirement resource evidence payload")
        if "child_processes_ref" in payload:
            ref = payload["child_processes_ref"]
            if (not isinstance(ref, dict) or set(ref) != {"file_rel", "bytes", "sha256"}
                    or not isinstance(name := ref["file_rel"], str) or not name.startswith(RETIREMENT_DIRECTORY + "/")
                    or not name.endswith(".resources")):
                raise StateError("Invalid sealed retirement resource reference")
            _put_file(by_path, store, name, (ref["bytes"], ref["sha256"]))


def sync_generation(store):
    for directory, _, _ in os.walk(store, topdown=False):
        _sync_dir(directory)
    _sync_dir(store.parent)


def verify_task_locks(root, identities):
    for task_id, identity in identities.items():
        _check_task_id(task_id)
        path = root / "locks" / f"task-{task_id}.lock"
        fd = _open_task_lock(path, os.O_RDONLY)
        guard = _TaskLock(fd, path, identity, lambda: None)
        try:
            guard.verify()
        finally:
            guard.close()


def stage_task_locks(directory, identities):
    _ensure_dir(directory)
    result = {}
    for task_id in identities:
        path = directory / f"task-{task_id}.lock"
        fd = _open_private(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        try:
            result[task_id] = _write_lock_token(fd)
        finally:
            os.close(fd)
    _sync_dir(directory)
    return result


def _verify_reencoded_references(db, row, raw):
    # Native frames are provider data. Bind only references Chancery issued.
    stack = [(key, value) for key, value in raw.items() if key != "frame" or raw.get("direction") == "local"]
    while stack:
        field, value = stack.pop()
        if isinstance(value, list):
            stack.extend((field, item) for item in value)
        elif isinstance(value, dict):
            if value.get("source") == "codex_app_server" and "event_id" in value:
                eid = value["event_id"]
                target = db.execute("""
                    SELECT * FROM codex_evidence WHERE task_id=? AND event_id=?
                """, (row["task_id"], eid)).fetchone() if type(eid) is int and 0 < eid < 2**63 else None
                if (target is None or any(value.get(key) != fact for key, fact in evidence_ref(target).items())
                        or not _reference_scope_matches(db, row, raw, field, target)):
                    raise StateError(f"Unresolvable Codex evidence reference at event {row['event_id']}")
            else:
                stack.extend(value.items())


def _reference_scope_matches(db, row, raw, field, target):
    same_binding = ("operation_id", "turn_id")
    history_reply = field == "native_record_ref" and row["kind"] == "history_page_consumed"
    if field in ("scan_ref", "request_ref") or history_reply:
        # A consumed page and its scan cite the exact request/reply scope.
        if (target["kind"] != "native_record"
                or any(target[key] != row[key] for key in (*same_binding, "connection_id", "owner_epoch"))):
            return False
        payload = decode_payload(db, target)
        native = json.loads(payload) if payload is not None else None
        return (isinstance(native, dict) and native.get("method") == raw.get("method")
                and native.get("direction") == ("in" if history_reply else "out"))

    # Projections can cite an arrival from before the turn was bound. A
    # reference to an already bound receipt must belong to this operation/turn.
    if any(target[key] not in (None, row[key]) for key in same_binding):
        return False
    if field in ("native_record_ref", "capture_native_record_ref", "scope_native_record_ref",
                 "consumed_file_page_ref", "thread_status_ref", "write_ref"):
        if target["kind"] != "native_record":
            return False
        if target["turn_id"] is None and isinstance(native_id := raw.get("native_turn_id"), str):
            payload = decode_payload(db, target)
            native = json.loads(payload) if payload is not None else None
            if not isinstance(native, dict):
                return False
            frame = native.get("frame")
            params = frame.get("params") if isinstance(frame, dict) else None
            if native.get("native_turn_id") not in (None, native_id) or (
                isinstance(params, dict) and params.get("turnId") not in (None, native_id)
            ):
                return False
    return True


def _staged_db_bytes(store):
    wal = store / (DATABASE + "-wal")
    return (store / DATABASE).stat().st_size + (wal.stat().st_size if wal.exists() else 0)


def _reencode_codex(db, store):
    summary = {"records_reencoded": 0, "original_inline_bytes": 0, "encoded_record_bytes": 0,
               "shared_body_bytes_added": 0, "estimated_payload_bytes_reclaimed": 0,
               "stage_db_and_wal_peak_sample_bytes": _staged_db_bytes(store)}
    affected = {}
    info = codex_metadata(db)
    if info is None or info["version"] == INLINE_CODEX_VERSION:
        return summary, affected
    with db:
        db.execute("BEGIN IMMEDIATE")
        upgrade_packed_view(db)
    db.execute("PRAGMA wal_autocheckpoint=256")
    db.execute("PRAGMA journal_size_limit=0")
    before = db.execute("SELECT coalesce(sum(encoded_bytes),0) FROM codex_history_body").fetchone()[0]
    last = -(2**63) - 1
    while True:
        # Close the read cursor before the writes so it cannot pin the stage WAL.
        query = """
            SELECT e.* FROM codex_evidence_record r JOIN codex_evidence e USING(event_id)
            WHERE r.payload IS NOT NULL AND r.event_id>=?
              AND e.kind IN ('native_record','progress','usage','answer','history_page_consumed','history_scan')
            ORDER BY r.event_id LIMIT 128
        """
        prepared, size, scanned = [], 0, False
        if last == 2**63 - 1:
            break
        with closing(db.execute(query, (last + 1,))) as rows:
            for row in rows:
                if prepared and size + row["bytes"] > 2 * 1024 * 1024:
                    break
                last, scanned = row["event_id"], True
                payload = row["payload"]
                try:
                    raw = json.loads(payload)
                    page = prepare_payload(row["kind"], raw, scope=row, payload=payload, sql_templates=True,
                                           read_ref=lambda eid: record_ref(db, eid)).page
                except (ValueError, RecursionError):
                    continue  # Opaque bytes from an older writer remain inline.
                if page is not None:
                    prepared.append((row, raw, page))
                    size += row["bytes"]
        if not scanned:
            break
        if not prepared:
            continue
        for _, _, page in prepared:
            for content in page.contents():
                if content is not None and len(content.encoded) > SHARD_BYTES:
                    ready = False
                    while not ready:
                        with db:
                            _, ready = stage_body(db, content)
        with db:
            db.execute("BEGIN IMMEDIATE")
            for row, raw, page in prepared:
                old = decode_payload(db, row)
                if old is None or (page.length, page.digest) != (row["bytes"], row["sha256"]):
                    raise StateError(f"Invalid original Codex evidence at event {row['event_id']}")
                db.execute("""
                    UPDATE codex_evidence_record SET payload=NULL,body_id=?,page_prefix=?,page_suffix=?,
                        packed=?,pack_kind=?,scan_start=?,template_id=? WHERE event_id=? AND payload IS NOT NULL
                """, (*store_page(db, page), row["event_id"]))
                rewritten = db.execute("SELECT * FROM codex_evidence WHERE event_id=?", (row["event_id"],)).fetchone()
                if decode_payload(db, rewritten) != old:
                    raise StateError(f"Codex evidence changed during re-encoding at event {row['event_id']}")
                _verify_reencoded_references(db, row, raw)
                affected.setdefault(row["task_id"], set()).add((row["operation_id"], row["turn_id"]))
                summary["records_reencoded"] += 1
                summary["original_inline_bytes"] += row["bytes"]
                summary["encoded_record_bytes"] += sum(len(part) for part in (page.prefix, page.suffix, page.packed)
                                                       if part is not None)
        summary["stage_db_and_wal_peak_sample_bytes"] = max(
            summary["stage_db_and_wal_peak_sample_bytes"], _staged_db_bytes(store),
        )
    after = db.execute("SELECT coalesce(sum(encoded_bytes),0) FROM codex_history_body").fetchone()[0]
    summary["shared_body_bytes_added"] = after - before
    summary["estimated_payload_bytes_reclaimed"] = (
        summary["original_inline_bytes"] - summary["encoded_record_bytes"] - summary["shared_body_bytes_added"]
    )
    return summary, affected


def verify_compacted_codex_cut(original, stage, affected):
    """Compare logical receipts and the complete public transcript projection."""
    from .transcript import transcript

    with _connect(original, immutable=True) as before, _connect(stage, immutable=True) as after:
        old_info, new_info = codex_metadata(before), codex_metadata(after)
        if old_info is None and new_info is None:
            return 0
        if old_info is None or new_info is None:
            raise StateError("The staged Codex extension differs from the original generation")
        query = """
            SELECT event_id,task_id,operation_id,turn_id,connection_id,owner_epoch,action_id,attempt_no,
                   category,kind,recorded_at,bytes,sha256,event_sha256 FROM codex_evidence ORDER BY event_id
        """
        for previous, staged in zip_longest(before.execute(query), after.execute(query)):
            if previous is None or staged is None or tuple(previous) != tuple(staged):
                raise StateError("The staged Codex evidence cut differs from the original generation")
        verified = 0
        for task_id, scopes in affected.items():
            task = {"task_id": task_id, "provider": "codex"}
            for saved in before.execute("SELECT * FROM codex_task_turn WHERE task_id=?", (task_id,)):
                op, turn_id = saved["operation_id"], saved["turn_id"]
                if not scopes.intersection(((None, None), (op, None), (op, turn_id))):
                    continue
                turn = after.execute("SELECT * FROM codex_task_turn WHERE task_id=? AND operation_id=? AND turn_id=?",
                                     (task_id, op, turn_id)).fetchone()
                if turn is None or transcript(before, original, task, saved) != transcript(after, stage, task, turn):
                    raise StateError(f"The staged Codex transcript differs from the original turn {turn_id}")
                verified += 1
        return verified


def update_stage(store, epoch, *, segments, locks=None, compact=False, state_root_id=None):
    reencoding = None
    with _connect(store) as db:
        db.execute("PRAGMA foreign_keys=ON")
        with db:
            db.execute("UPDATE state_meta SET install_epoch=? WHERE singleton=1", (epoch,))
            rebind_root(db, state_root_id)
            for task_id in segments.keys() | (locks or {}).keys():
                row = db.execute("SELECT head_json FROM task WHERE task_id=?", (task_id,)).fetchone()
                head = parse_json(row[0])
                if task_id in segments:
                    head["native_segment"] = segments[task_id]
                if locks is not None and task_id in locks:
                    head["lock_identity"] = locks[task_id]
                db.execute("UPDATE task SET head_json=? WHERE task_id=?", (json_bytes(head).decode(), task_id))
        if compact:
            reencoding = _reencode_codex(db, store)
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            db.execute("VACUUM")
    checkpoint(store)
    sync_generation(store)
    return reencoding


def state_generation(path, requested=None, *, maintenance_timeout=0, allow_legacy_recovery=False):
    """Resolve the requested generation before any writer opens the root."""
    from .classify import classify_root, select_generation

    classification = classify_root(path, maintenance_timeout=maintenance_timeout,
                                   allow_legacy_recovery=allow_legacy_recovery)
    return classification, select_generation(classification, requested)


def open_state(path, *, requested=None, allow_upgrade=True, legacy_only=False, timeout=5):
    """Open an existing state by identity, or initialize the selected empty-root format."""
    from . import State
    from .classify import LEGACY_FORMAT
    from .modeb_schema import FORMAT
    from .modeb_store import ModeBState
    from .policy_file import INITIAL_POLICY_WITH_AGY, write_policy

    deadline = time.monotonic() + timeout
    classification, selected = state_generation(
        path, requested, maintenance_timeout=timeout,
        allow_legacy_recovery=allow_upgrade and requested in (None, LEGACY_FORMAT),
    )
    timeout = max(0, deadline - time.monotonic())
    if selected == FORMAT:
        if legacy_only and classification.kind != "empty":
            raise StateError("This service entry requires the Mode B provider and host adapters")
        if classification.kind == "empty":
            state = ModeBState.initialize(classification.root, timeout=timeout)
            try:
                digest = write_policy(state.root, INITIAL_POLICY_WITH_AGY)
                with state.write() as tx:
                    tx.put_meta("policy", "current", {"v": 1, "revision": digest, "sha256": digest})
                return state
            except BaseException:
                state.close()
                raise
        return ModeBState.open(classification.root, timeout=timeout)
    if selected == "schema-3":
        raise StateError("Schema 3 requires an explicit state migrate into a new root")
    return State(classification.root, allow_upgrade=allow_upgrade, timeout=timeout)


def modeb_cut(db):
    from .modeb_schema import read_meta

    task_max, task_revision = db.execute("SELECT coalesce(max(id),0),coalesce(max(revision),0) FROM task").fetchone()
    published = db.execute("SELECT coalesce(max(published_seq),0) FROM call_audit").fetchone()[0]
    frontier = read_meta(db, "host", "read-frontier")
    return {"task_max": task_max, "task_revision": task_revision, "published_seq": published,
            "read_frontier": frontier["published_seq"] if frontier else 0}


def modeb_checkpoint(database):
    with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as db:
        db.execute("PRAGMA synchronous=FULL")
        if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            raise StateError("Mode B database is not in WAL mode")
        if db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]:
            raise StateError("Mode B WAL checkpoint is busy")
    with os.fdopen(_open_private(database, os.O_RDONLY), "rb") as raw:
        os.fsync(raw.fileno())


def validate_modeb_data(db):
    """Check the published cut and invariants that span physical tables."""
    from .modeb_schema import read_meta, validate_modeb_schema
    from .modeb_store import PreparedAnswer, _verify_answer, read_turn_config

    identity = validate_modeb_schema(db)
    if [row[0] for row in db.execute("PRAGMA integrity_check")] != ["ok"]:
        raise StateError("Mode B SQLite integrity check failed")
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise StateError("Mode B SQLite foreign key check failed")
    checks = {
        "current operation": """SELECT 1 FROM task t WHERE EXISTS (SELECT 1 FROM operation o WHERE o.task=t.id)
            AND NOT EXISTS (SELECT 1 FROM operation o WHERE o.task=t.id AND o.is_current=1)""",
        "active capacity": """SELECT 1 FROM operation o LEFT JOIN capacity c ON c.op=o.id
            WHERE (o.active=1 AND (c.op IS NULL OR c.state='released'))
            OR (o.active=0 AND c.state IN ('held','held_unknown'))""",
        "answer attribution": """SELECT 1 FROM turn t LEFT JOIN answer_blob a ON t.op=a.op
            WHERE json_extract(t.attribution,'$.final')=1 AND (t.terminal_kind IS NULL OR a.op IS NULL)""",
        "action scope": """SELECT 1 FROM action a LEFT JOIN operation o ON o.id=a.op
            LEFT JOIN interaction i ON i.id=a.interaction WHERE (a.op IS NOT NULL AND o.task<>a.task)
            OR (a.interaction IS NOT NULL AND (i.op IS NOT a.op OR i.part<>'request'))""",
        "interaction scope": """SELECT 1 FROM interaction i JOIN turn t ON t.op=i.op
            LEFT JOIN interaction p ON p.id=i.parent
            WHERE i.conn<>t.connection_id OR (i.parent IS NOT NULL AND
            (p.part<>'request' OR p.op<>i.op OR p.request_id<>i.request_id OR p.conn<>i.conn))""",
        "subscription scope": """SELECT 1 FROM subscription s JOIN call_audit a ON a.invocation_id=s.origin
            WHERE a.op IS NOT s.op OR a.connection_id<>s.conn""",
        "delivery scope": """SELECT 1 FROM delivery d JOIN subscription s ON s.id=d.sub
            JOIN delivery e ON e.id=d.event WHERE d.op<>s.op OR d.op<>e.op OR e.state<>'event'
            OR d.event_key<>e.event_key OR d.revision<>e.revision""",
        "capacity release": """SELECT 1 FROM capacity c LEFT JOIN turn t ON t.op=c.op
            WHERE (c.basis='native_terminal' AND t.terminal_kind IS NULL)
            OR (c.basis='not_sent' AND NOT EXISTS
                (SELECT 1 FROM action a WHERE a.op=c.op AND a.kind='prompt' AND a.phase='not_sent'))""",
    }
    for name, sql in checks.items():
        if db.execute(sql + " LIMIT 1").fetchone():
            raise StateError(f"Mode B invariant failed: {name}")
    for config in db.execute("""
        SELECT b.config,o.selection,o.operation_id,b.connection_id FROM turn b JOIN operation o ON o.id=b.op
        WHERE json_extract(b.config,'$.v') IN (2,3)
    """):
        read_turn_config(*config)
    for row in db.execute("SELECT body,sha FROM interaction WHERE body IS NOT NULL"):
        if sha256(row[0]).digest() != row[1]:
            raise StateError("Mode B interaction body digest mismatch")
    for row in db.execute("SELECT sha,chars,bytes,codec,offsets,body FROM answer_blob"):
        try:
            _verify_answer(PreparedAnswer(row[0].hex(), *tuple(row)[1:]))
        except (StateError, ValueError) as exc:
            raise StateError("Mode B answer digest or index mismatch") from exc
    cut = modeb_cut(db)
    frontier = read_meta(db, "host", "read-frontier")
    if cut["read_frontier"] > cut["published_seq"] or frontier and frontier["install_epoch"] != identity.install_epoch:
        raise StateError("Mode B read frontier is outside the installed cut")
    return identity, cut
