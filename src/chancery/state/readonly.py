"""Open a committed state snapshot without creating SQLite sidecars."""

from contextlib import closing, contextmanager
import fcntl
import os
import sqlite3
import stat

from . import DATABASE, StateError, _check_private


# The first byte in SQLite's Unix shared-lock range. An open descriptor alone
# cannot stop the last SQLite connection from checkpointing and deleting WAL files.
_SQLITE_SHARED_FIRST = 0x40000002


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
def _maintenance_lock(root, private):
    try:
        fd = _open_file(root / "locks/maintenance.lock", private)
    except FileNotFoundError:
        # An offline copy may contain only the store.
        fd = None
    try:
        if fd is not None:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        if os.path.lexists(root / "maintenance.json"):
            raise StateError("State maintenance is pending. Retry after maintenance finishes.")
        yield
    finally:
        if fd is not None:
            os.close(fd)


def read_snapshot(root, read, *, private=False):
    """Return the materialized result of a read transaction on a fixed database."""
    path = root / "store" / DATABASE
    wal, shm = (path.with_name(path.name + suffix) for suffix in ("-wal", "-shm"))
    with _maintenance_lock(root, private):
        if private:
            _check_private(path.parent.lstat(), path.parent, directory=True)
        fd = _open_file(path, private)
        try:
            pinned = os.fstat(fd)
            try:
                fcntl.lockf(fd, fcntl.LOCK_SH | fcntl.LOCK_NB, 1, _SQLITE_SHARED_FIRST)
            except BlockingIOError as exc:
                raise StateError("State database is busy. Retry after the active writer finishes.") from exc

            for _ in range(2):
                info = _stat(path, private)
                if info is None or not os.path.samestat(info, pinned):
                    break
                wal_mode = os.pread(fd, 2, 18) == b"\x02\x02"
                log, index = _stat(wal, private), _stat(shm, private)
                if wal_mode and (log is None) != (index is None):
                    raise StateError("State database has incomplete WAL sidecars. Retry after recovery.")
                immutable = wal_mode and (log is None or log.st_size == 0)
                # Even mode=ro can create a WAL. Open without sidecars only in
                # immutable mode. For a live WAL, the pin prevents SQLite's
                # last-connection cleanup and readonly_shm opens its existing index.
                options = "immutable=1" if immutable else "readonly_shm=1"
                with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro&{options}", uri=True, timeout=0.2)) as db:
                    db.row_factory = sqlite3.Row
                    db.execute("PRAGMA query_only=ON")
                    db.execute("PRAGMA trusted_schema=OFF")
                    db.execute("PRAGMA temp_store=MEMORY")
                    db.execute("BEGIN")
                    result = read(db)
                    latest = _stat(path, private)
                    if latest is None or not os.path.samestat(latest, pinned):
                        break
                    if not immutable or (_stamp(info), _stamp(log)) == (_stamp(latest), _stamp(_stat(wal, private))):
                        return result
            raise StateError("State database changed during inspection. Retry the read.")
        finally:
            os.close(fd)
