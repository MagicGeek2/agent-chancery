"""Validate the SQLite cut and all private evidence referenced by a generation."""

from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from itertools import groupby
import os
import sqlite3
import stat

from chancery.usage.ledger import evidence_references

from . import (APPLICATION_ID, LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, StateError, _check_private, _check_task_id, _ensure_dir,
               _open_private, _open_task_lock, _sync_dir, _validate_lock_identity, _write_lock_token, _TaskLock)
from .archive import DATABASE, FORMAT_VERSION, SCHEMA, file_facts, json_bytes, parse_json, validate_path
from .codex_extension import verify_evidence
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


def update_stage(store, epoch, *, segments, locks=None, compact=False, state_root_id=None):
    with _connect(store) as db:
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
            db.execute("VACUUM")
    checkpoint(store)
    sync_generation(store)
