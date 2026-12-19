"""Open a verified mode-b/2 root and validate offline snapshots."""

from contextlib import ExitStack, closing
import fcntl
import os
import sqlite3
import time
import stat
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from . import (STATE_IN_USE, StateBusy, StateError, _check_private, _ensure_dir, _flock_try,
               _open_private, _sync_dir, _validated_root)
from .classify import classify_root


def sync_generation(store):
    for directory, _, _ in os.walk(store, topdown=False):
        _sync_dir(directory)
    _sync_dir(store.parent)


def private_files(directory):
    _check_private(directory.lstat(), directory, directory=True)
    for path in directory.iterdir():
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode):
            yield from private_files(path)
        else:
            _check_private(info, path)
            yield path, info


def open_state(path, *, timeout=5):
    """Serialize bootstrap and classify existing roots before opening a writer."""
    deadline = time.monotonic() + timeout
    root = _validated_root(path, check_layout=False)
    if not root.exists():
        root.parent.mkdir(parents=True, exist_ok=True)
        _ensure_dir(root)
    # The fixed maintenance file does not exist at the start of installation.
    # Serialize bootstrap on the directory until both schema and policy exist.
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        _check_private(os.fstat(fd), root, directory=True, state_root=True)
        _wait_for_root_lock(fd, deadline, fcntl.LOCK_SH)
        classification = _classify_for_open(root, deadline)
        if classification.kind == "empty":
            fcntl.flock(fd, fcntl.LOCK_UN)
            _wait_for_root_lock(fd, deadline, fcntl.LOCK_EX)
            classification = _classify_for_open(root, deadline)
        if not os.path.samestat(os.fstat(fd), root.lstat()):
            # Another initializer can publish a completed root while this opener
            # waits on the former empty directory. Never initialize a replacement.
            if classification.kind == "empty" or time.monotonic() >= deadline:
                raise StateError("State root directory changed while opening")
            return open_state(root, timeout=deadline - time.monotonic())
        remaining = max(0, min(timeout, deadline - time.monotonic()))
        return _open_root(classification, remaining)
    finally:
        os.close(fd)


def _wait_for_root_lock(fd, deadline, mode):
    while not _flock_try(fd, mode):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise StateBusy(STATE_IN_USE)
        time.sleep(min(0.01, remaining))


def _classify_for_open(root, deadline):
    classification = classify_root(root, maintenance_timeout=max(0, deadline - time.monotonic()))
    if classification.reason:
        raise (StateBusy if classification.busy else StateError)(classification.reason)
    return classification


def _open_root(classification, timeout):
    from .modeb_store import ModeBState
    from .policy_file import INITIAL_POLICY_WITH_AGY, write_policy

    if classification.kind == "empty":
        root = classification.root
        locks = root / "locks"
        fixed = locks / "maintenance.lock"
        if any(item != locks for item in root.iterdir()) or (
                locks.exists() and any(item != fixed for item in locks.iterdir())):
            raise StateError("Initialization requires an empty private state directory")
        # Publish the database, matching lock inode and committed policy together.
        # A crash during DDL cannot expose an empty database as a usable root.
        with ExitStack() as bootstrap:
            previous_lock = None
            if fixed.exists():
                previous_lock = _open_private(fixed, os.O_RDWR)
                bootstrap.callback(os.close, previous_lock)
                _wait_for_root_lock(previous_lock, time.monotonic() + timeout, fcntl.LOCK_EX)
            name = bootstrap.enter_context(TemporaryDirectory(prefix=".chancery-init-", dir=root.parent))
            stage = Path(name) / "state"
            with ModeBState.initialize(stage, timeout=timeout) as state:
                digest = write_policy(state.root, INITIAL_POLICY_WITH_AGY)
                with state.write() as tx:
                    tx.put_meta("policy", "current", {"v": 1, "revision": digest, "sha256": digest})
            sync_generation(stage)
            if locks.exists():
                if previous_lock is not None:
                    if not os.path.samestat(os.fstat(previous_lock), fixed.lstat()):
                        raise StateError("Mode B maintenance lock changed during initialization")
                    fixed.unlink()
                locks.rmdir()
            os.rename(stage, root)
            _sync_dir(root.parent)
    return ModeBState.open(classification.root, timeout=timeout)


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
    from .modeb_schema import validate_modeb_schema

    return validate_snapshot_data(db, validate_modeb_schema(db))


def validate_snapshot_data(db, identity):
    from .modeb_schema import read_meta
    from .modeb_store import PreparedAnswer, _verify_answer, read_turn_config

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
            JOIN operation o ON o.id=c.op JOIN task k ON (k.id,k.provider)=(o.task,o.provider)
            WHERE (c.basis='native_terminal' AND t.terminal_kind IS NULL AND NOT coalesce((
                o.provider='agy' AND o.active=0 AND c.resume_reason='original_native_process_exited'
                AND json_extract(c.proof,'$.binding.task_id')=k.task_id
                AND json_extract(c.proof,'$.binding.operation_id')=o.operation_id
                AND json_extract(c.proof,'$.binding.turn_id')=t.turn_id
                AND json_extract(c.proof,'$.binding.provider')=o.provider
                AND json_type(t.binding,'$.writer_process_identity')='object'
                AND json_type(t.binding,'$.writer_process_identity.stdio.keys')='array'
                AND json_type(t.binding,'$.writer_process_identity.stdio.stdout_key')='text'
                AND json_type(t.binding,'$.writer_process_identity.stdio.members') IS NULL
                AND EXISTS (SELECT 1 FROM json_each(t.binding,'$.writer_process_identity.stdio.keys') AS endpoint
                            WHERE endpoint.value=json_extract(t.binding,'$.writer_process_identity.stdio.stdout_key'))
                AND json_extract(c.proof,'$.writer_process_identity')=json_extract(t.binding,'$.writer_process_identity')
                AND json_extract(c.proof,'$.writer_exit_basis.source')='process'
                AND json_extract(c.proof,'$.writer_exit_basis.reason')='original_native_process_exited'
                AND json_extract(c.proof,'$.writer_exit_basis.source_ref.connection_id')=t.connection_id
                AND json_extract(c.proof,'$.writer_exit_basis.owner_epoch')=t.owner_epoch
                AND json_extract(c.proof,'$.writer_exit_basis.observed_us')=c.released_us
                AND EXISTS (SELECT 1 FROM action a WHERE a.op=c.op AND a.kind='prompt' AND a.phase IN ('sent','confirmed'))
            ),0))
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
