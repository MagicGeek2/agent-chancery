"""Open and coordinate a private, WAL-backed state generation."""

import fcntl
import os
from pathlib import Path
import sqlite3
import stat

APPLICATION_ID = 0x43484E43
DATABASE = "state.sqlite3"
STATE_IN_USE = "State is in use by another process"
MODEL_CATALOG_FILE = "model-catalog.toml"
PRICING_OVERRIDE_FILE = "pricing-override.json"
CALENDAR_OVERRIDE_FILE = "calendar_override.json"
_ROOT_ENTRIES = {"locks", "store", "maintenance.json", "policy.toml",
                 MODEL_CATALOG_FILE, PRICING_OVERRIDE_FILE, CALENDAR_OVERRIDE_FILE}


def write_busy(error):
    code = getattr(error, "sqlite_errorcode", 0) or 0
    return code & 0xff in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


class StateError(RuntimeError):
    """The state generation cannot be used safely."""


class StateBusy(StateError):
    """A state lock or snapshot is temporarily unavailable."""


class StateTerminalError(StateError):
    """The open state handle can no longer be used safely without reopening."""


class StaleStateError(StateTerminalError):
    """The underlying state generation, schema, or root lock identity changed."""


class StateClosedError(StateTerminalError):
    """The state handle was closed."""


class MaintenancePendingError(StateError):
    """Offline state maintenance is pending on this state root."""


class InvalidStateRoot(StateTerminalError):
    """The directory is neither empty nor recognizable as this version's state."""

    def __init__(self, hint="Use a new empty directory."):
        super().__init__(f"Unrecognized state directory. {hint}")


class UnsafeStatePath(StateTerminalError):
    """A state path has an unsafe type, owner, or permissions."""


def is_terminal_state_error(exc: BaseException | None) -> bool:
    """Return True when an open Mode B handle cannot recover without reopening."""
    return isinstance(exc, StateTerminalError)


def is_maintenance_pending_error(exc: BaseException | None) -> bool:
    """Return True when offline maintenance currently fences the state root."""
    return isinstance(exc, MaintenancePendingError)


def _check_private(info, path, *, directory=False, state_root=False):
    is_type = stat.S_ISDIR if directory else stat.S_ISREG
    if not is_type(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o7077:
        hint = ". Use a new private empty directory." if state_root else ""
        raise UnsafeStatePath(f"Unsafe state path: {path.name}{hint}")


def _sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _ensure_dir(path):
    try:
        path.mkdir(mode=0o700)
    except FileExistsError:
        pass
    else:
        _sync_dir(path.parent)
    _check_private(path.lstat(), path, directory=True)


def _open_private(path, flags):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        _check_private(os.fstat(fd), path)
        return fd
    except BaseException:
        os.close(fd)
        raise


def _validate_tree(path):
    # Another connection may remove a WAL sidecar after the directory listing.
    for child in path.iterdir():
        try:
            info = child.lstat()
        except FileNotFoundError:
            continue
        directory = stat.S_ISDIR(info.st_mode)
        _check_private(info, child, directory=directory)
        if directory:
            _validate_tree(child)


def _flock_try(fd, mode=fcntl.LOCK_EX):
    try:
        fcntl.flock(fd, mode | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def _validated_root(path, *, check_layout=True):
    configured = Path(os.path.abspath(Path(path).expanduser()))
    root = configured.parent.resolve() / configured.name
    try:
        info = root.lstat()
    except FileNotFoundError:
        return root
    _check_private(info, root, directory=True, state_root=True)
    if not check_layout:
        return root
    names = {entry.name for entry in root.iterdir()}
    if any(not name.startswith(".maintenance-") for name in names - _ROOT_ENTRIES):
        raise InvalidStateRoot()
    locks = root / "locks"
    if names == {"locks"}:
        _check_private(locks.lstat(), locks, directory=True)
        if next(locks.iterdir(), None) is None:
            return root
    if names and not os.path.lexists(locks / "maintenance.lock"):
        raise InvalidStateRoot()
    return root


def state_database_exists(path):
    """Validate a hook's state root even when it has no database to open."""
    return (_validated_root(path) / "store" / DATABASE).is_file()


def _open_state_root(root, *, create):
    """Open the fixed maintenance lock for a validated root."""
    if create:
        root.parent.mkdir(parents=True, exist_ok=True)
        _ensure_dir(root)
    else:
        _check_private(root.lstat(), root, directory=True)
    locks = root / "locks"
    _ensure_dir(locks)
    flags = os.O_RDWR
    if not os.path.lexists(root / "store") and not os.path.lexists(root / "maintenance.json"):
        flags |= os.O_CREAT
    try:
        fd = _open_private(locks / "maintenance.lock", flags)
    except FileNotFoundError as exc:
        raise StateError("Missing fixed maintenance lock") from exc
    try:
        _sync_dir(locks)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _check_task_id(task_id):
    if not isinstance(task_id, str) or task_id in ("", ".", "..") or "/" in task_id or "\0" in task_id:
        raise ValueError("Invalid task id for state path")


def __getattr__(name):
    if name == "ModeBState":
        from .modeb_store import ModeBState
        return ModeBState
    raise AttributeError(name)
