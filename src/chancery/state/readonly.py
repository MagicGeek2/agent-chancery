"""Open a committed state snapshot without creating SQLite sidecars."""

from contextlib import closing, contextmanager
import fcntl
import os
from pathlib import Path
import sqlite3
import stat
from tempfile import TemporaryDirectory, gettempdir
import time

from . import DATABASE, STATE_IN_USE, StateBusy, StateError, _check_private, _flock_try


# The first byte in SQLite's Unix shared-lock range. An open descriptor alone
# cannot stop the last SQLite connection from checkpointing and deleting WAL files.
_SQLITE_SHARED_FIRST = 0x40000002
_SNAPSHOT_RETRY_SECONDS = 1


class _SnapshotChanged(StateBusy):
    pass


def _check_file(info, path, private):
    if private:
        _check_private(info, path)
    elif not stat.S_ISREG(info.st_mode):
        raise StateError(f"Unsafe state path: {path.name}")


def _open_file(path, private):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        _check_file(os.fstat(fd), path, private)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _stat(path, private):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    _check_file(info, path, private)
    return info


def _stamp(info):
    if info is not None:
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


@contextmanager
def _maintenance_lock(root, private, timeout, *, allow_pending=False):
    try:
        if private:
            _check_private((root / "locks").lstat(), root / "locks", directory=True)
        fd = _open_file(root / "locks/maintenance.lock", private)
    except FileNotFoundError:
        # An offline copy may contain only the store.
        fd = None
    try:
        if fd is not None:
            deadline = time.monotonic() + timeout
            while not _flock_try(fd, fcntl.LOCK_SH):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise StateBusy(STATE_IN_USE)
                time.sleep(min(0.01, remaining))
        if not allow_pending and os.path.lexists(root / "maintenance.json"):
            raise StateError("State maintenance is pending. Retry after maintenance finishes.")
        yield
    finally:
        if fd is not None:
            os.close(fd)


def read_snapshot(root, read, *, private=False, require_wal=False, maintenance_timeout=0):
    """Return the materialized result of a read transaction on a fixed database."""
    with _maintenance_lock(root, private, maintenance_timeout):
        return _read_database(root, read, private=private, require_wal=require_wal)


@contextmanager
def _stable_cut(path, info, sidecar, log, private):
    # Check the names as well as their contents' stamps. SQLite can checkpoint
    # the main file, truncate the WAL, or remove it on the last close.
    def changed():
        return (_stamp(info), _stamp(log)) != (_stamp(_stat(path, private)), _stamp(_stat(sidecar, private)))

    try:
        yield
    except (OSError, StateError, sqlite3.Error) as exc:
        if not changed():
            raise
        raise _SnapshotChanged("State database changed during inspection. Retry the read.") from exc
    if changed():
        raise _SnapshotChanged("State database changed during inspection. Retry the read.")


def _read_database(root, read, *, private, require_wal):
    path = root / "store" / DATABASE
    if private:
        _check_private(path.parent.lstat(), path.parent, directory=True)
    fd = _open_file(path, private)
    try:
        pinned = os.fstat(fd)
        deadline = time.monotonic() + _SNAPSHOT_RETRY_SECONDS
        while True:
            try:
                return _read_cut(root, path, fd, pinned, read, private=private, require_wal=require_wal)
            except _SnapshotChanged:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(.005, remaining))
    finally:
        os.close(fd)


def _read_cut(root, path, fd, pinned, read, *, private, require_wal):
    # Closing SQLite's immutable descriptor may release this process's
    # POSIX locks on the pinned inode before a retry.
    try:
        fcntl.lockf(fd, fcntl.LOCK_SH | fcntl.LOCK_NB, 1, _SQLITE_SHARED_FIRST)
    except BlockingIOError as exc:
        raise _SnapshotChanged("State database is busy. Retry after the active writer finishes.") from exc
    info = _stat(path, private)
    if info is None or not os.path.samestat(info, pinned):
        raise StateError("State database was replaced during inspection. Retry the read.")
    wal_mode = os.pread(fd, 2, 18) == b"\x02\x02"
    if require_wal and not wal_mode:
        raise StateError("State database is not in WAL mode")
    sidecar = path.with_name(path.name + ("-wal" if wal_mode else "-journal"))
    log = _stat(sidecar, private)
    if wal_mode and log is not None and log.st_size:
        # Even SQLite read-only clients can update the source SHM read marks.
        # Replay the committed WAL in a private copy.
        temp_base = Path(gettempdir()).resolve()
        if temp_base.is_relative_to(root.resolve()):
            temp_base = root.parent
        with TemporaryDirectory(prefix="ch-state-read.", dir=temp_base) as name:
            scratch = Path(name)
            with _stable_cut(path, info, sidecar, log, private):
                copy_database(root, scratch, private=private, database_fd=fd, durable=False)
            return _query_snapshot(scratch / DATABASE, read, immutable=False, root=root)
    with _stable_cut(path, info, sidecar, log, private):
        if not wal_mode and log is not None and log.st_size > 512:
            with os.fdopen(_open_file(sidecar, private), "rb") as pending:
                if any(pending.read(8)):
                    raise StateError("State database has a hot rollback journal. Retry after SQLite recovery.")
        return _query_snapshot(path, read, immutable=True, root=root)


class _SnapshotConnection(sqlite3.Connection):
    snapshot_root: Path


def _query_snapshot(path, read, *, immutable, root):
    options = "mode=ro&immutable=1" if immutable else "mode=rw"
    with closing(sqlite3.connect(f"{path.as_uri()}?{options}", uri=True, timeout=0.2, factory=_SnapshotConnection)) as db:
        db.snapshot_root = root
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("BEGIN")
        return read(db)


def copy_database(root, destination, *, private=True, database_fd=None, durable=True):
    """Copy a stable DB and WAL to private staging with no source SQLite handle."""
    from . import _open_private
    from .archive import digest_stream

    database = root / "store" / DATABASE
    paths = (database, database.with_name(DATABASE + "-wal"))

    @contextmanager
    def read(path):
        if path == database and database_fd is not None:
            # Closing a second descriptor to this inode would release the
            # process's POSIX lock on the pinned descriptor as well.
            with os.fdopen(database_fd, "rb", closefd=False) as stream:
                stream.seek(0)
                yield stream
        else:
            with os.fdopen(_open_file(path, private), "rb") as stream:
                yield stream

    def facts(path):
        try:
            with read(path) as stream:
                return digest_stream(stream)
        except FileNotFoundError:
            if path == database:
                raise
            return None

    before = tuple(map(facts, paths))
    for path, expected in zip(paths, before, strict=True):
        if expected is None:
            continue
        with read(path) as source, os.fdopen(
            _open_private(destination / path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb",
        ) as output:
            if path != database and expected[0]:
                header = source.read(32)
                source.seek(0)
                if len(header) != 32 or header[:4] not in (b"\x37\x7f\x06\x82", b"\x37\x7f\x06\x83"):
                    raise StateError("Source contains an invalid SQLite WAL header")
            if digest_stream(source, expected[0], output) != expected:
                raise _SnapshotChanged("Source database changed while copying its cut")
            if durable:
                output.flush()
                os.fsync(output.fileno())
    if tuple(map(facts, paths)) != before:
        raise _SnapshotChanged("Source database changed while copying its cut")
