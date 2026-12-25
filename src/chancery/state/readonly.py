"""Open a committed state snapshot without creating SQLite sidecars."""

import atexit
from contextlib import closing, contextmanager, suppress
import ctypes
import errno
import fcntl
import json
import math
import os
from pathlib import Path
import re
import signal
import sqlite3
import stat
import subprocess
import sys
from tempfile import gettempdir, mkdtemp
import threading
import time

from . import DATABASE, STATE_IN_USE, MaintenancePendingError, StateBusy, StateError, _check_private, _flock_try


# The first byte in SQLite's Unix shared-lock range. An open descriptor alone
# cannot stop the last SQLite connection from checkpointing and deleting WAL files.
_SQLITE_SHARED_FIRST = 0x40000002
# SQLite WAL-index (-shm) lock byte range (WAL_WRITE_LOCK..WAL_READ_LOCK(4) + DMS).
_SQLITE_SHM_LOCK_OFFSET = 120
_SQLITE_SHM_LOCK_LEN = 12
_SNAPSHOT_RETRY_SECONDS = 1
_SNAPSHOT_PREFIX = "ch-state-read."
_SNAPSHOT_NAME = re.compile(r"^ch-state-read\.[A-Za-z0-9_-]{6,32}$")
_OWNER_LOCK = ".owner.lock"
_ALLOWED_SNAPSHOT_FILES = frozenset((
    _OWNER_LOCK,
    DATABASE,
    f"{DATABASE}-wal",
    f"{DATABASE}-shm",
    f"{DATABASE}-journal",
))
_WAL_MAGICS = (b"\x37\x7f\x06\x82", b"\x37\x7f\x06\x83")
_CLONE_FALLBACK_ERRNOS = frozenset((
    errno.ENOTSUP,
    getattr(errno, "EOPNOTSUPP", errno.ENOTSUP),
    errno.EXDEV,
    errno.EINVAL,
    errno.ENOSYS,
    errno.EACCES,
    errno.EPERM,
))

_STATE_LOCK = threading.Lock()
_ACTIVE_SNAPSHOTS: dict[int, tuple[Path, int]] = {}
_ACTIVE_CONNECTIONS: tuple[sqlite3.Connection, ...] = ()
_NEXT_TOKEN = 0
_SIGTERM_DEPTH = 0
_SIGTERM_INSTALLED = False


class _SnapshotChanged(StateBusy):
    pass


class _SnapshotTerminated(BaseException):
    def __init__(self, signum: int):
        super().__init__(f"Snapshot read interrupted by signal {signum}")
        self.signum = signum


def _load_fclonefileat():
    if sys.platform != "darwin":
        return None
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        fn = libc.fclonefileat
    except (OSError, AttributeError):
        return None
    fn.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
    fn.restype = ctypes.c_int
    return fn


_FCLONEFILEAT = _load_fclonefileat()


def _handle_sigterm(signum, _frame):
    # Signal-handler safe: never acquire threading locks; read the immutable tuple directly.
    for conn in _ACTIVE_CONNECTIONS:
        with suppress(Exception):
            conn.interrupt()
    raise _SnapshotTerminated(signum)


@contextmanager
def _register_connection(conn: sqlite3.Connection):
    global _ACTIVE_CONNECTIONS
    with _STATE_LOCK:
        _ACTIVE_CONNECTIONS = (*_ACTIVE_CONNECTIONS, conn)
    try:
        yield
    finally:
        with _STATE_LOCK:
            _ACTIVE_CONNECTIONS = tuple(item for item in _ACTIVE_CONNECTIONS if item is not conn)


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


def _open_verified_dir(path: Path, *, uid: int) -> tuple[int, os.stat_result] | None:
    try:
        dfd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        return None
    try:
        info = os.fstat(dfd)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != uid:
            os.close(dfd)
            return None
        return dfd, info
    except OSError:
        os.close(dfd)
        return None


def _inspect_snapshot_dir_entries(dfd: int, *, uid: int) -> tuple[list[tuple[str, os.stat_result]], bool]:
    entries: list[tuple[str, os.stat_result]] = []
    try:
        names = os.listdir(dfd)
    except OSError:
        return [], False
    for name in names:
        if name not in _ALLOWED_SNAPSHOT_FILES:
            return [], False
        try:
            info = os.lstat(name, dir_fd=dfd)
        except FileNotFoundError:
            continue
        except OSError:
            return [], False
        if not stat.S_ISREG(info.st_mode) or info.st_uid != uid:
            return [], False
        entries.append((name, info))
    return entries, True


def _unlink_verified_snapshot_dir(path: Path, dfd: int, *, uid: int) -> bool:
    entries, safe = _inspect_snapshot_dir_entries(dfd, uid=uid)
    if not safe:
        return False
    for name, _ in entries:
        try:
            os.unlink(name, dir_fd=dfd)
        except FileNotFoundError:
            continue
        except OSError:
            return False
    try:
        os.rmdir(path)
        return True
    except FileNotFoundError:
        return True
    except OSError:
        return False


def _remove_owned_snapshot(path: Path, lock_fd: int) -> None:
    uid = os.geteuid()
    try:
        opened = _open_verified_dir(path, uid=uid)
        if opened is not None:
            dfd, _ = opened
            try:
                _unlink_verified_snapshot_dir(path, dfd, uid=uid)
            finally:
                os.close(dfd)
    finally:
        # Hold flock until directory removal completes so no concurrent reaper can race us.
        with suppress(OSError):
            os.close(lock_fd)


def _cleanup_active_snapshots_atexit() -> None:
    with _STATE_LOCK:
        items = list(_ACTIVE_SNAPSHOTS.values())
        _ACTIVE_SNAPSHOTS.clear()
    for path, lock_fd in items:
        with suppress(OSError):
            _remove_owned_snapshot(path, lock_fd)


atexit.register(_cleanup_active_snapshots_atexit)


def _overlaps_protected(candidate: Path, protected: tuple[Path, ...]) -> bool:
    resolved = candidate.resolve()
    for root in protected:
        if resolved == root or resolved.is_relative_to(root) or root.is_relative_to(resolved):
            return True
    return False


def _active_snapshot_paths() -> set[Path]:
    with _STATE_LOCK:
        return {entry[0].resolve() for entry in _ACTIVE_SNAPSHOTS.values()}


def _default_protected_roots(exclude_roots=()) -> tuple[Path, ...]:
    roots: list[Path] = []
    default_state = (Path.home() / ".local" / "state" / "agent-chancery").resolve()
    roots.append(default_state)
    for item in exclude_roots:
        if item is not None:
            roots.append(Path(item).expanduser().resolve())
    return tuple(dict.fromkeys(roots))


def _is_initializing_owner_lock(lock_fd: int) -> bool:
    """Return True if an unlocked .owner.lock was just created (<2s ago, 0 bytes) and may be racing its creator."""
    info = os.fstat(lock_fd)
    return info.st_size == 0 and (time.time() - info.st_mtime) < 2.0


def reap_orphaned_snapshots(temp_base: Path | None = None, *, exclude_roots=(), max_reap: int = 32) -> int:
    """Reap provably dead ``ch-state-read.*`` directories whose ``.owner.lock`` flock is released."""
    base = Path(temp_base).resolve() if temp_base is not None else Path(gettempdir()).resolve()
    protected = _default_protected_roots(exclude_roots)
    active = _active_snapshot_paths()
    uid = os.geteuid()
    reaped = 0
    try:
        iterator = os.scandir(base)
    except OSError:
        return 0
    with iterator:
        for entry in iterator:
            if reaped >= max_reap:
                break
            if not _SNAPSHOT_NAME.fullmatch(entry.name):
                continue
            try:
                if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                    continue
            except OSError:
                continue
            candidate = base / entry.name
            if candidate in active or _overlaps_protected(candidate, protected):
                continue
            opened = _open_verified_dir(candidate, uid=uid)
            if opened is None:
                continue
            dfd, _ = opened
            lock_fd = None
            try:
                try:
                    lock_fd = os.open(_OWNER_LOCK, os.O_RDWR | os.O_NOFOLLOW, dir_fd=dfd)
                except OSError:
                    # Legacy directories lack .owner.lock; leave them to explicit safe cleanup.
                    continue
                if not stat.S_ISREG(os.fstat(lock_fd).st_mode) or os.fstat(lock_fd).st_uid != uid:
                    continue
                if not _flock_try(lock_fd, fcntl.LOCK_EX):
                    continue
                if _is_initializing_owner_lock(lock_fd):
                    continue
                if _unlink_verified_snapshot_dir(candidate, dfd, uid=uid):
                    reaped += 1
            finally:
                if lock_fd is not None:
                    with suppress(OSError):
                        os.close(lock_fd)
                os.close(dfd)
    return reaped


def _lsof_open_directories(file_paths: list[Path]) -> tuple[set[Path], bool]:
    """Return parent directories that have at least one open descriptor reported by lsof."""
    if not file_paths:
        return set(), True
    open_dirs: set[Path] = set()
    for offset in range(0, len(file_paths), 200):
        chunk = [str(p) for p in file_paths[offset:offset + 200]]
        try:
            proc = subprocess.run(
                ["lsof", "-w", "-F", "n", "--", *chunk],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return set(), False
        if proc.returncode not in (0, 1):
            return set(), False
        if proc.returncode == 1 and proc.stderr.strip():
            # lsof exits 1 with empty stderr when none of the target files are open.
            # Tolerate only vanished-file notices and non-fatal macOS mount warnings;
            # fail closed on permission denied or other real invocation errors.
            bad_lines = [
                line for line in proc.stderr.splitlines()
                if line.strip()
                and not line.lstrip().startswith("lsof: WARNING:")
                and "output information may be incomplete" not in line.lower()
                and 'assuming "dev=' not in line.lower()
                and "no such file or directory" not in line.lower()
            ]
            if bad_lines:
                return set(), False
        for line in proc.stdout.splitlines():
            if line.startswith("n") and len(line) > 1:
                open_dirs.add(Path(line[1:]).resolve().parent)
    return open_dirs, True


def _legacy_sqlite_lock_active(dfd: int, entries: list[tuple[str, os.stat_result]]) -> str | None:
    names = {name for name, _ in entries}
    checks = []
    if f"{DATABASE}-shm" in names:
        checks.append((f"{DATABASE}-shm", _SQLITE_SHM_LOCK_OFFSET, _SQLITE_SHM_LOCK_LEN, "active_sqlite_shm"))
    if DATABASE in names:
        checks.append((DATABASE, _SQLITE_SHARED_FIRST, 1, "active_sqlite_db"))
    for filename, offset, length, reason in checks:
        try:
            fd = os.open(filename, os.O_RDWR | os.O_NOFOLLOW, dir_fd=dfd)
        except OSError:
            return reason
        try:
            try:
                fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, length, offset)
            except BlockingIOError:
                return reason
            except OSError:
                return reason
        finally:
            os.close(fd)
    return None


def cleanup_temp_snapshots(
    *,
    temp_base: Path | None = None,
    exclude_roots=(),
    apply: bool = False,
    min_age_seconds: float = 120.0,
    require_lsof: bool = True,
) -> dict:
    """Safely inspect or remove orphaned ``ch-state-read.*`` directories (both locked and legacy)."""
    if not math.isfinite(min_age_seconds) or min_age_seconds < 0:
        raise ValueError("min_age_seconds must be a finite nonnegative number")
    base = Path(temp_base).resolve() if temp_base is not None else Path(gettempdir()).resolve()
    protected = _default_protected_roots(exclude_roots)
    active = _active_snapshot_paths()
    uid = os.geteuid()
    now = time.time()

    candidates: list[dict] = []
    legacy_probe_files: list[Path] = []
    legacy_indices: list[int] = []
    skipped: list[dict] = []

    try:
        scan_entries = sorted(os.scandir(base), key=lambda item: item.name)
    except OSError as exc:
        raise StateError(f"Could not inspect temporary directory {base}: {exc}") from exc

    for entry in scan_entries:
        if not _SNAPSHOT_NAME.fullmatch(entry.name):
            continue
        candidate = base / entry.name
        try:
            if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                skipped.append({"path": str(candidate), "reason": "not_private_directory"})
                continue
        except OSError:
            skipped.append({"path": str(candidate), "reason": "stat_failed"})
            continue
        if candidate in active:
            skipped.append({"path": str(candidate), "reason": "active_in_process"})
            continue
        if _overlaps_protected(candidate, protected):
            skipped.append({"path": str(candidate), "reason": "protected_state_root"})
            continue

        opened = _open_verified_dir(candidate, uid=uid)
        if opened is None:
            skipped.append({"path": str(candidate), "reason": "not_owned_directory"})
            continue
        dfd, dir_stat = opened
        try:
            entries, safe = _inspect_snapshot_dir_entries(dfd, uid=uid)
            if not safe:
                skipped.append({"path": str(candidate), "reason": "unexpected_contents"})
                continue
            size_bytes = sum(info.st_size for _, info in entries)
            max_mtime = max([dir_stat.st_mtime, *(info.st_mtime for _, info in entries)])
            names = {name for name, _ in entries}
            has_owner_lock = _OWNER_LOCK in names
            if has_owner_lock:
                try:
                    lfd = os.open(_OWNER_LOCK, os.O_RDWR | os.O_NOFOLLOW, dir_fd=dfd)
                except OSError:
                    skipped.append({"path": str(candidate), "reason": "lock_open_failed", "bytes": size_bytes})
                    continue
                try:
                    if not _flock_try(lfd, fcntl.LOCK_EX):
                        skipped.append({"path": str(candidate), "reason": "active_lock", "bytes": size_bytes})
                        continue
                    if _is_initializing_owner_lock(lfd):
                        skipped.append({"path": str(candidate), "reason": "initializing_lock", "bytes": size_bytes})
                        continue
                finally:
                    os.close(lfd)
                candidates.append({
                    "path": candidate, "kind": "tracked_orphan", "bytes": size_bytes,
                    "age_seconds": max(0.0, now - max_mtime),
                })
            else:
                age = max(0.0, now - max_mtime)
                if age < min_age_seconds:
                    skipped.append({
                        "path": str(candidate), "reason": "too_recent",
                        "age_seconds": round(age, 1), "bytes": size_bytes,
                    })
                    continue
                lock_reason = _legacy_sqlite_lock_active(dfd, entries)
                if lock_reason is not None:
                    skipped.append({"path": str(candidate), "reason": lock_reason, "bytes": size_bytes})
                    continue
                legacy_indices.append(len(candidates))
                candidates.append({
                    "path": candidate, "kind": "legacy_orphan", "bytes": size_bytes,
                    "age_seconds": age, "files": [candidate / name for name, _ in entries],
                })
                legacy_probe_files.extend(candidate / name for name, _ in entries)
        finally:
            os.close(dfd)

    lsof_checked = True
    open_dirs: set[Path] = set()
    if legacy_probe_files:
        open_dirs, lsof_checked = _lsof_open_directories(legacy_probe_files)

    eligible: list[dict] = []
    for idx, item in enumerate(candidates):
        if idx in legacy_indices:
            if not lsof_checked and require_lsof:
                skipped.append({"path": str(item["path"]), "reason": "lsof_unavailable", "bytes": item["bytes"]})
                continue
            if item["path"].resolve() in open_dirs:
                skipped.append({"path": str(item["path"]), "reason": "open_by_process", "bytes": item["bytes"]})
                continue
        eligible.append(item)

    removed: list[dict] = []
    if apply:
        for item in eligible:
            target: Path = item["path"]
            opened = _open_verified_dir(target, uid=uid)
            if opened is None:
                continue
            dfd, dir_stat = opened
            lock_fd = None
            try:
                entries, safe = _inspect_snapshot_dir_entries(dfd, uid=uid)
                if not safe:
                    skipped.append({"path": str(target), "reason": "unexpected_contents", "bytes": item["bytes"]})
                    continue
                if item["kind"] == "tracked_orphan":
                    try:
                        lock_fd = os.open(_OWNER_LOCK, os.O_RDWR | os.O_NOFOLLOW, dir_fd=dfd)
                    except OSError:
                        skipped.append({"path": str(target), "reason": "lock_open_failed", "bytes": item["bytes"]})
                        continue
                    if not _flock_try(lock_fd, fcntl.LOCK_EX):
                        skipped.append({"path": str(target), "reason": "active_lock", "bytes": item["bytes"]})
                        continue
                    if _is_initializing_owner_lock(lock_fd):
                        skipped.append({"path": str(target), "reason": "initializing_lock", "bytes": item["bytes"]})
                        continue
                else:
                    max_mtime = max([dir_stat.st_mtime, *(info.st_mtime for _, info in entries)])
                    if max(0.0, time.time() - max_mtime) < min_age_seconds:
                        skipped.append({"path": str(target), "reason": "too_recent", "bytes": item["bytes"]})
                        continue
                    lock_reason = _legacy_sqlite_lock_active(dfd, entries)
                    if lock_reason is not None:
                        skipped.append({"path": str(target), "reason": lock_reason, "bytes": item["bytes"]})
                        continue
                if _unlink_verified_snapshot_dir(target, dfd, uid=uid):
                    removed.append({
                        "path": str(target), "kind": item["kind"], "bytes": item["bytes"],
                        "age_seconds": round(item["age_seconds"], 1),
                    })
                else:
                    skipped.append({"path": str(target), "reason": "remove_failed", "bytes": item["bytes"]})
            finally:
                if lock_fd is not None:
                    with suppress(OSError):
                        os.close(lock_fd)
                os.close(dfd)

    selected_summary = removed if apply else [
        {"path": str(item["path"]), "kind": item["kind"], "bytes": item["bytes"],
         "age_seconds": round(item["age_seconds"], 1)}
        for item in eligible
    ]
    return {
        "temp_dir": str(base),
        "applied": bool(apply),
        "lsof_checked": lsof_checked,
        "min_age_seconds": min_age_seconds,
        "candidate_count": len(eligible),
        "candidate_bytes": sum(item["bytes"] for item in eligible),
        "removed_count": len(removed),
        "removed_bytes": sum(item["bytes"] for item in removed),
        "skipped_count": len(skipped),
        "skipped": skipped,
        "items": selected_summary,
    }


@contextmanager
def _snapshot_scratch(root: Path):
    """Create a locked temporary snapshot directory with deterministic cleanup on normal exit or SIGTERM."""
    global _NEXT_TOKEN, _SIGTERM_DEPTH, _SIGTERM_INSTALLED

    temp_base = Path(gettempdir()).resolve()
    resolved_root = root.resolve()
    if temp_base.is_relative_to(resolved_root):
        temp_base = resolved_root.parent
    reap_orphaned_snapshots(temp_base, exclude_roots=(resolved_root,))

    scratch = Path(mkdtemp(prefix=_SNAPSHOT_PREFIX, dir=temp_base))
    lock_fd = None
    try:
        dfd = os.open(scratch, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            lock_fd = os.open(_OWNER_LOCK, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=dfd)
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            payload = json.dumps({"v": 1, "pid": os.getpid(), "started_ns": time.time_ns()}, separators=(",", ":"))
            os.write(lock_fd, payload.encode("utf-8"))
        finally:
            os.close(dfd)
    except BaseException:
        if lock_fd is not None:
            _remove_owned_snapshot(scratch, lock_fd)
        else:
            with suppress(OSError):
                os.rmdir(scratch)
        raise

    is_main = threading.current_thread() is threading.main_thread()
    token: int | None = None
    cleanup_path: Path | None = scratch
    cleanup_lock_fd: int | None = lock_fd
    depth_incremented = False
    terminated_signal: int | None = None
    should_resignal = False
    try:
        with _STATE_LOCK:
            _NEXT_TOKEN += 1
            token = _NEXT_TOKEN
            _ACTIVE_SNAPSHOTS[token] = (scratch, lock_fd)
            if is_main:
                _SIGTERM_DEPTH += 1
                depth_incremented = True
                if _SIGTERM_DEPTH == 1 and signal.getsignal(signal.SIGTERM) == signal.SIG_DFL:
                    _SIGTERM_INSTALLED = True
                    signal.signal(signal.SIGTERM, _handle_sigterm)
        yield scratch
    except _SnapshotTerminated as exc:
        terminated_signal = exc.signum
        raise
    finally:
        # Clean up our snapshot directory even if a second SIGTERM arrives mid-cleanup.
        # Unlink files and rmdir before releasing lock_fd so no concurrent reaper can race us.
        try:
            while True:
                try:
                    if token is not None:
                        with _STATE_LOCK:
                            _ACTIVE_SNAPSHOTS.pop(token, None)
                        token = None
                    if cleanup_path is not None:
                        uid = os.geteuid()
                        opened = _open_verified_dir(cleanup_path, uid=uid)
                        if opened is not None:
                            dfd, _ = opened
                            try:
                                _unlink_verified_snapshot_dir(cleanup_path, dfd, uid=uid)
                            finally:
                                os.close(dfd)
                        cleanup_path = None
                    break
                except _SnapshotTerminated as exc:
                    terminated_signal = exc.signum
        finally:
            if cleanup_lock_fd is not None:
                fd_to_close = cleanup_lock_fd
                cleanup_lock_fd = None
                with suppress(OSError):
                    os.close(fd_to_close)
        if is_main and depth_incremented:
            while True:
                try:
                    with _STATE_LOCK:
                        _SIGTERM_DEPTH = max(0, _SIGTERM_DEPTH - 1)
                        if _SIGTERM_DEPTH == 0 and _SIGTERM_INSTALLED:
                            if signal.getsignal(signal.SIGTERM) is _handle_sigterm:
                                signal.signal(signal.SIGTERM, signal.SIG_DFL)
                            _SIGTERM_INSTALLED = False
                            should_resignal = terminated_signal is not None
                    break
                except _SnapshotTerminated as exc:
                    terminated_signal = exc.signum
        if should_resignal and terminated_signal is not None:
            os.kill(os.getpid(), terminated_signal)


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
            raise MaintenancePendingError("State maintenance is pending. Retry after maintenance finishes.")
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
        # Replay the committed WAL in a private copy (CoW-cloned on APFS when available).
        with _snapshot_scratch(root) as scratch:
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
    if immutable:
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro&immutable=1", uri=True, timeout=0.2,
                                     factory=_SnapshotConnection)) as db:
            db.snapshot_root = root
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA query_only=ON")
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("PRAGMA temp_store=MEMORY")
            db.execute("BEGIN")
            with _register_connection(db):
                return read(db)
    # Use a short-lived rw handle solely to materialize -shm from the private WAL, then
    # hold an active mode=ro transaction so closing the rw handle skips close-checkpoint I/O.
    bootstrap = sqlite3.connect(f"{path.as_uri()}?mode=rw", uri=True, timeout=0.2)
    db = None
    try:
        bootstrap.execute("PRAGMA query_only=ON")
        bootstrap.execute("PRAGMA trusted_schema=OFF")
        bootstrap.execute("PRAGMA temp_store=MEMORY")
        bootstrap.execute("BEGIN")
        bootstrap.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        db = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=0.2, factory=_SnapshotConnection)
        db.snapshot_root = root
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("BEGIN")
        # Pin a real WAL read mark on -shm before closing bootstrap so bootstrap
        # does not act as the last WAL connection and trigger close-checkpoint I/O.
        db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        bootstrap.close()
        bootstrap = None
        with _register_connection(db):
            return read(db)
    finally:
        if bootstrap is not None:
            with suppress(sqlite3.Error):
                bootstrap.close()
        if db is not None:
            with suppress(sqlite3.Error):
                db.close()


def _clone_database_cut(root, destination, *, private, database_fd) -> bool:
    """Create a zero-copy APFS CoW cut from verified descriptors when supported."""
    if _FCLONEFILEAT is None or database_fd is None:
        return False
    wal_path = root / "store" / f"{DATABASE}-wal"
    try:
        wal_fd = _open_file(wal_path, private)
    except FileNotFoundError:
        wal_fd = None

    dst_dfd = None
    created: list[str] = []
    try:
        db_stat_before = os.fstat(database_fd)
        db_hdr_before = os.pread(database_fd, 100, 0)
        if wal_fd is not None:
            wal_stat_before = os.fstat(wal_fd)
            wal_hdr_before = os.pread(wal_fd, 32, 0) if wal_stat_before.st_size else b""
            if wal_stat_before.st_size and (len(wal_hdr_before) != 32 or wal_hdr_before[:4] not in _WAL_MAGICS):
                raise StateError("Source contains an invalid SQLite WAL header")
        else:
            wal_stat_before = None
            wal_hdr_before = b""

        dst_dfd = os.open(destination, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        targets = [(database_fd, DATABASE)]
        if wal_fd is not None:
            targets.append((wal_fd, f"{DATABASE}-wal"))
        for src_fd, name in targets:
            if _FCLONEFILEAT(src_fd, dst_dfd, name.encode("utf-8"), 0) != 0:
                err = ctypes.get_errno()
                for partial in created:
                    with suppress(OSError):
                        os.unlink(partial, dir_fd=dst_dfd)
                if err in _CLONE_FALLBACK_ERRNOS:
                    return False
                raise OSError(err, os.strerror(err), str(destination / name))
            created.append(name)
            cfd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=dst_dfd)
            try:
                if not stat.S_ISREG(os.fstat(cfd).st_mode):
                    raise StateError(f"Cloned snapshot target is not a regular file: {name}")
                os.fchmod(cfd, 0o600)
            finally:
                os.close(cfd)

        db_stat_after = os.fstat(database_fd)
        db_hdr_after = os.pread(database_fd, 100, 0)
        if _stamp(db_stat_after) != _stamp(db_stat_before) or db_hdr_after != db_hdr_before:
            raise _SnapshotChanged("Source database changed while cloning its cut")
        if wal_fd is not None:
            wal_stat_after = os.fstat(wal_fd)
            wal_hdr_after = os.pread(wal_fd, 32, 0) if wal_stat_after.st_size else b""
            if _stamp(wal_stat_after) != _stamp(wal_stat_before) or wal_hdr_after != wal_hdr_before:
                raise _SnapshotChanged("Source database changed while cloning its cut")
        elif _stat(wal_path, private) is not None:
            raise _SnapshotChanged("Source database changed while cloning its cut")
        return True
    except BaseException:
        if dst_dfd is not None:
            for partial in created:
                with suppress(OSError):
                    os.unlink(partial, dir_fd=dst_dfd)
        raise
    finally:
        if dst_dfd is not None:
            os.close(dst_dfd)
        if wal_fd is not None:
            os.close(wal_fd)


def copy_database(root, destination, *, private=True, database_fd=None, durable=True):
    """Copy a stable DB and WAL to private staging with no source SQLite handle."""
    from . import _open_private
    from .archive import digest_stream

    if not durable and _clone_database_cut(root, destination, private=private, database_fd=database_fd):
        return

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

    copied = []
    for path in paths:
        try:
            with read(path) as source:
                with os.fdopen(
                    _open_private(destination / path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb",
                ) as output:
                    if path != database:
                        header = source.read(32)
                        source.seek(0)
                        if header and (len(header) != 32 or header[:4] not in _WAL_MAGICS):
                            raise StateError("Source contains an invalid SQLite WAL header")
                    result = digest_stream(source, None, output)
                    if durable:
                        output.flush()
                        os.fsync(output.fileno())
                if path != database and result[0] > 0:
                    with os.fdopen(_open_file(destination / path.name, True), "rb") as copied_wal:
                        header = copied_wal.read(32)
                    if len(header) != 32 or header[:4] not in _WAL_MAGICS:
                        raise StateError("Source contains an invalid SQLite WAL header")
                copied.append(result)
        except FileNotFoundError:
            if path == database:
                raise
            copied.append(None)
    if tuple(map(facts, paths)) != tuple(copied):
        raise _SnapshotChanged("Source database changed while copying its cut")
