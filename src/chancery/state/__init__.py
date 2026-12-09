"""Open and coordinate a private, WAL-backed state generation."""

from collections import deque
from contextlib import closing, contextmanager, nullcontext
import errno
import fcntl
import os
from pathlib import Path
import sqlite3
import stat
import sys
from threading import Condition, Lock
import time
from uuid import uuid4

APPLICATION_ID = 0x43484E43
LEGACY_SCHEMA_VERSION = 3
SCHEMA_VERSION = 4
DATABASE = "state.sqlite3"
STATE_IN_USE = "State is in use by another process"
_ROOT_ENTRIES = {"locks", "store", "maintenance.json", "policy.toml"}


def write_busy(error):
    code = getattr(error, "sqlite_errorcode", 0) or 0
    return code & 0xff in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


class StateError(RuntimeError):
    """The state generation cannot be used safely."""


class InvalidStateRoot(StateError):
    """The directory is neither empty nor recognizable as this version's state."""

    def __init__(self, hint="Use a new empty directory."):
        super().__init__(f"Unrecognized state directory. {hint}")


class UnsafeStatePath(StateError):
    """A state path has an unsafe type, owner, or permissions."""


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


def _open_task_lock(path, flags):
    try:
        return _open_private(path, flags)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR, errno.EACCES, errno.EPERM):
            raise UnsafeStatePath(f"Unsafe state path: {path.name}") from exc
        if exc.errno == errno.ENOENT and not flags & os.O_CREAT:
            raise StateError("Task lock identity mismatch") from exc
        raise


def _check_task_lock_file(info, path):
    _check_private(info, path)
    if stat.S_IMODE(info.st_mode) != 0o600:
        raise UnsafeStatePath(f"Unsafe state path: {path.name}")


def _maintenance_lock_on_root(root, device, inode):
    path = root / "locks" / "maintenance.lock"
    root_info = root.lstat()
    _check_private(root_info, root, directory=True)
    _check_private(path.parent.lstat(), path.parent, directory=True)
    current = path.lstat()
    _check_private(current, path)
    return current.st_dev == device == root_info.st_dev and current.st_ino == inode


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


def _validated_root(path):
    configured = Path(os.path.abspath(Path(path).expanduser()))
    root = configured.parent.resolve() / configured.name
    try:
        info = root.lstat()
    except FileNotFoundError:
        return root
    _check_private(info, root, directory=True, state_root=True)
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


def _write_lock_token(fd):
    info = os.fstat(fd)
    identity = {"device": info.st_dev, "inode": info.st_ino, "token": uuid4().hex}
    token = identity["token"].encode("ascii")
    if os.write(fd, token) != len(token):
        raise StateError("Short task lock write")
    os.fsync(fd)
    return identity


def _validate_lock_identity(identity):
    if (not isinstance(identity, dict)
            or type(identity.get("device")) is not int or type(identity.get("inode")) is not int
            or not isinstance(identity.get("token"), str) or len(identity["token"]) != 32
            or any(char not in "0123456789abcdef" for char in identity["token"])):
        raise StateError("Invalid task lock identity")


class _TaskLock:
    def __init__(self, fd, path, identity, release):
        self._fd = fd
        self._path = path
        self._identity = identity.copy()
        self._release = release
        self._mutex = Lock()
        self._claim = None

    @property
    def identity(self):
        return self._identity.copy()

    @property
    def claim_id(self):
        return self._claim.claim_id if self._claim is not None else None

    def attach_claim(self, claim):
        with self._mutex:
            if self._fd is None or self._claim is not None:
                raise StateError("Cannot attach the task claim")
            self._claim = claim

    def verify(self):
        with self._mutex:
            if self._fd is None:
                raise StateError("Task lock is closed")
            try:
                locks = self._path.parent
                root = locks.parent
                root_info = root.lstat()
                _check_private(root_info, root, directory=True)
                _check_private(locks.lstat(), locks, directory=True)
                opened = os.fstat(self._fd)
                current = self._path.lstat()
                _check_task_lock_file(opened, self._path)
                _check_task_lock_file(current, self._path)
                token = self._identity["token"].encode("ascii")
                # macOS can renumber an APFS device on reboot. Preserve the
                # stored identity used by task heads, claims and receipts.
                if (not os.path.samestat(opened, current)
                        or opened.st_dev != root_info.st_dev
                        or opened.st_ino != self._identity["inode"]
                        or (sys.platform != "darwin" and opened.st_dev != self._identity["device"])
                        or os.pread(self._fd, len(token) + 1, 0) != token):
                    raise StateError("Task lock identity mismatch")
            except OSError as exc:
                raise StateError("Task lock identity mismatch") from exc

    def close(self):
        with self._mutex:
            if self._fd is None:
                return False
            os.close(self._fd)
            self._fd = None
            try:
                if self._claim is not None:
                    self._claim.close()
            finally:
                self._release()
            return True


class State:
    def __init__(self, root, *, usage_ddl=None, timeout=5, allow_upgrade=True):
        from .changes import Changes
        from .v026_store import admissions, notifications, observations

        self.root = _validated_root(root)
        self.admission_store = admissions
        self.evidence_store = observations
        self.notification_store = notifications
        self._fd = _open_state_root(self.root, create=True)
        self.store = self.root / "store"
        self.db_path = self.store / DATABASE
        self.changes = None
        self._mutex = Lock()
        self._timeout = timeout
        self._users = 0
        self._closed = False
        self._idle = None
        self._writer_order = Condition()
        self._writers = deque()
        try:
            self._open_generation(usage_ddl, allow_upgrade=allow_upgrade)
            self.changes = Changes(self, root_id=self.retirement_generation["root_id"])
        except BaseException:
            self.close()
            raise
        # Leave no cached connection open while bootstrapping or switching locks.
        self._idle = {}

    def _open_generation(self, usage_ddl, *, allow_upgrade):
        marker = self.root / "maintenance.json"
        deadline = time.monotonic() + self._timeout
        while True:
            if _flock_try(self._fd, fcntl.LOCK_SH):
                if os.path.lexists(marker):
                    from .maintenance import check_marker
                    check_marker(self.root)
                    if not allow_upgrade:
                        raise StateError("Unfinished state maintenance. Run state recover first.")
                else:
                    ready = self._generation_ready(require_v025=not allow_upgrade)
                    if ready is True:
                        return
                fcntl.flock(self._fd, fcntl.LOCK_UN)

                # Another opener may have finished the installation while we
                # released the shared lock. Recheck with the exclusive lock.
                if _flock_try(self._fd):
                    if os.path.lexists(marker):
                        from .maintenance import recover_locked
                        recover_locked(self.root)
                    ready = self._generation_ready(require_v025=not allow_upgrade)
                    if ready is None:
                        self._initialize(usage_ddl)
                    elif not ready:
                        self._upgrade_extension()
                    continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise StateError(STATE_IN_USE)
            time.sleep(min(0.01, remaining))

    def _generation_ready(self, *, require_v025=False):
        """Return None for a new database, or whether its extension is current."""
        from .codex_extension import LEGACY_VERSION as INLINE_CODEX_VERSION, metadata
        from .retirement import generation
        from .v025_extension import metadata as v025_metadata

        _validate_tree(self.root)
        if not self.db_path.exists():
            return None
        with closing(self._connect(read_only=True)) as db, db:
            db.execute("BEGIN")
            application_id = db.execute("PRAGMA application_id").fetchone()[0]
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if application_id == version == 0:
                if db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone() is None:
                    return None
            if application_id == APPLICATION_ID and version == LEGACY_SCHEMA_VERSION:
                raise StateError("Schema 3 requires an explicit state migrate into a new root")
            if application_id != APPLICATION_ID or version != SCHEMA_VERSION:
                raise StateError("Unrecognized state database or schema version")
            if db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
                raise StateError("State database is not in WAL mode")
            rows = db.execute("SELECT singleton, root_id, install_epoch FROM state_meta").fetchall()
            if len(rows) != 1:
                raise StateError("Invalid state root metadata")
            singleton, root_id, epoch = rows[0]
            if singleton != 1 or not isinstance(root_id, str) or not root_id or type(epoch) is not int or epoch < 1:
                raise StateError("Invalid state root metadata")
            info = metadata(db)
            v025 = v025_metadata(db)
            if require_v025 and v025 is None:
                raise StateError("The state generation needs an explicit upgrade")
            if info is None:
                return False
            if info["version"] == INLINE_CODEX_VERSION:
                raise StateError("The inline Codex evidence layout requires an explicit state migrate into a new root")
            if info["root_id"] != root_id or info["install_epoch"] > epoch:
                raise StateError("Codex delegation extension does not match its state generation")
            if v025 is None or info["install_epoch"] != epoch:
                return False
            from .v026_schema import validate_shared_schema
            # Existing roots remain readable across subscription layouts.
            # The managed subscription upgrade takes an exclusive root lock.
            validate_shared_schema(db)
            # A State keeps the shared generation lock for its lifetime.
            self.codex_evidence_version = info["version"]
            self.state_root_id = v025["state_root_id"]
            self.retirement_generation = generation(root_id, epoch, self.state_root_id, os.fstat(self._fd))
            return True

    def _initialize(self, usage_ddl):
        from chancery.common import utc_now

        from .codex_extension import VERSION as CODEX_VERSION
        from .policy_file import INITIAL_POLICY, INITIAL_POLICY_WITH_AGY, POLICY, read_policy, write_policy
        from .v025_extension import VERSION as INVENTORY_VERSION
        from .v026_schema import ACTIVE_DDL, CODEX_DDL, CORE_DDL, INVENTORY_DDL, LIFECYCLE_DDL, SHARED_DDL

        schema = ACTIVE_DDL if usage_ddl is None else (
            CORE_DDL + CODEX_DDL + INVENTORY_DDL + usage_ddl + SHARED_DDL + LIFECYCLE_DDL
        )

        _ensure_dir(self.store)
        fd = _open_private(self.db_path, os.O_CREAT | os.O_RDWR)
        os.close(fd)
        _sync_dir(self.store)
        for name in ("native", "permissions", "usage", "usage/evidence", "retirement"):
            _ensure_dir(self.store / name)

        if not os.path.lexists(self.root / POLICY):
            initial_revision = write_policy(self.root, INITIAL_POLICY_WITH_AGY)
        else:
            # A crash during bootstrap can leave the already-published default.
            raw, revision = read_policy(self.root / POLICY)
            initial_revision = revision if raw in (INITIAL_POLICY, INITIAL_POLICY_WITH_AGY) else None
        with closing(self._connect()) as db:
            if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise StateError("Could not enable WAL mode")
            # executescript starts the one schema transaction. It has no COMMIT
            # so metadata and all components are rolled back together on failure.
            db.executescript(f"BEGIN IMMEDIATE;\nPRAGMA application_id={APPLICATION_ID};\n{schema}")
            root_id = str(uuid4())
            db.execute("INSERT INTO state_meta VALUES (1, ?, 1)", (root_id,))
            lock = os.fstat(self._fd)
            db.execute("INSERT INTO codex_extension VALUES(1,?,?,?,?,?)", (CODEX_VERSION, root_id, 1, lock.st_dev, lock.st_ino))
            db.execute("INSERT INTO v025_settings(singleton,version,state_root_id) VALUES(1,?,?)",
                       (INVENTORY_VERSION, uuid4().hex))
            if initial_revision is not None:
                db.execute("INSERT INTO v026_policy_publication VALUES (1,?,?,'policy_default')",
                           (initial_revision, utc_now()))
            db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            db.commit()
        _sync_dir(self.store)

    def _upgrade_extension(self):
        from .codex_extension import initialize, metadata, recover_cold_restore
        from .v025_extension import initialize as initialize_v025, metadata as v025_metadata

        lock = os.fstat(self._fd)
        recover_cold_restore(self.root, lock)
        with self.write() as db:
            info = metadata(db)
            root_id, epoch = db.execute("SELECT root_id,install_epoch FROM state_meta").fetchone()
            if info is None:
                initialize(db, root_id, epoch, lock)
            elif info["install_epoch"] != epoch:
                db.execute("UPDATE codex_extension SET install_epoch=?,lock_device=?,lock_inode=? WHERE singleton=1",
                           (epoch, lock.st_dev, lock.st_ino))
            if v025_metadata(db) is None:
                initialize_v025(db, schema_version=SCHEMA_VERSION)

    def _connect(self, *, read_only=False, timeout=None, reusable=False):
        mode = "ro" if read_only else "rw"
        deadline = time.monotonic() + timeout if timeout is not None else None
        db = sqlite3.connect(f"{self.db_path.as_uri()}?mode={mode}", uri=True, isolation_level=None,
                             timeout=self._timeout if timeout is None else timeout, check_same_thread=not reusable)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            if deadline is not None:
                remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
                db.execute(f"PRAGMA busy_timeout={remaining_ms}")
            db.execute("PRAGMA synchronous=FULL")
            if read_only:
                db.execute("PRAGMA query_only=ON")
            return db
        except BaseException:
            db.close()
            raise

    def _retain(self):
        with self._mutex:
            if self._closed:
                raise StateError("State is closed")
            self._users += 1

    def _release(self):
        with self._mutex:
            self._users -= 1
            if self._closed and not self._users:
                os.close(self._fd)

    @contextmanager
    def _write_turn(self, timeout, *, timed=False):
        # Queue local writers before SQLite's busy handler. Otherwise a thread
        # can take the write lock again while an earlier waiter is asleep.
        ticket = object()
        with self._writer_order:
            deadline = time.monotonic() + timeout if timed or self._writers else None
            self._writers.append(ticket)
            try:
                if deadline is not None and not self._writer_order.wait_for(
                    lambda: self._writers[0] is ticket, timeout,
                ):
                    exc = sqlite3.OperationalError("database is locked")
                    exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
                    exc.sqlite_errorname = "SQLITE_BUSY"
                    raise exc
            except BaseException:
                self._writers.remove(ticket)
                self._writer_order.notify_all()
                raise
        try:
            yield deadline
        finally:
            with self._writer_order:
                self._writers.popleft()
                self._writer_order.notify_all()

    @staticmethod
    def _begin_write(db, timeout, deadline):
        if deadline is not None:
            # The wait for a local writer and SQLite's wait for other
            # processes share the same lock acquisition budget.
            remaining_ms = max(0, int(min(timeout, deadline - time.monotonic()) * 1000))
            db.execute(f"PRAGMA busy_timeout={remaining_ms}")
        db.execute("BEGIN IMMEDIATE")
        if deadline is not None:
            db.execute(f"PRAGMA busy_timeout={int(timeout * 1000)}")

    @contextmanager
    def _transaction(self, *, read_only, timeout=None, notify=True):
        self._retain()
        reusable = self._idle is not None
        wait = self._timeout if timeout is None else timeout
        try:
            if read_only:
                turn = nullcontext(time.monotonic() + wait if timeout is not None else None)
            else:
                turn = self._write_turn(wait, timed=timeout is not None)
            changed = False
            with turn as deadline:
                db = None
                poolable = False
                try:
                    if reusable:
                        with self._mutex:
                            db = self._idle.pop(read_only, None)
                    if db is None:
                        remaining = max(0, deadline - time.monotonic()) if deadline is not None else None
                        db = self._connect(read_only=read_only, timeout=remaining, reusable=reusable)
                    try:
                        with db:
                            if read_only:
                                if deadline is not None:
                                    remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
                                    db.execute(f"PRAGMA busy_timeout={remaining_ms}")
                                db.execute("BEGIN")
                                db.execute("SELECT singleton FROM state_meta").fetchone()
                            else:
                                self._begin_write(db, wait, deadline)
                                if notify:
                                    before = db.total_changes
                            yield db
                            changed = not read_only and notify and db.total_changes != before
                    finally:
                        if reusable:
                            try:
                                if not db.in_transaction:
                                    db.execute(f"PRAGMA busy_timeout={int(self._timeout * 1000)}")
                                    poolable = True
                            except sqlite3.Error:
                                # The transaction has already ended. Discard this connection.
                                pass
                finally:
                    if poolable:
                        # A connection is exclusive to its borrower. Keep one idle
                        # connection per mode to avoid reopening and parsing the schema.
                        with self._mutex:
                            if not self._closed and read_only not in self._idle:
                                self._idle[read_only], db = db, None
                    if db is not None:
                        db.close()
            if changed and self.changes is not None:
                self.changes.publish()
        finally:
            self._release()

    def read(self, *, timeout=None):
        """Open a consistent read-only snapshot for this context."""
        return self._transaction(read_only=True, timeout=timeout)

    def write(self, *, timeout=None, notify=True):
        """Commit on successful exit and publish a wakeup for business writes."""
        return self._transaction(read_only=False, timeout=timeout, notify=notify)

    def create_task_lock(self, task_id):
        """Create and persist a lock for a newly allocated task."""
        return self._task_lock(task_id, None, create=True)

    def try_task_lock(self, task_id, identity):
        """Acquire the original lock, or return None if another owner holds it."""
        _validate_lock_identity(identity)
        return self._task_lock(task_id, identity, create=False)

    def _task_lock(self, task_id, identity, *, create):
        _check_task_id(task_id)
        self._retain()
        path = self.root / "locks" / f"task-{task_id}.lock"
        fd = None
        retained = False
        try:
            flags = os.O_RDWR | (os.O_CREAT | os.O_EXCL if create else 0)
            fd = _open_task_lock(path, flags)
            acquired = _flock_try(fd)
            if create:
                if not acquired:
                    raise StateError("New task lock is already held")
                identity = _write_lock_token(fd)
                _sync_dir(path.parent)
            guard = _TaskLock(fd, path, identity, self._release)
            guard.verify()
            if acquired:
                retained = True
                return guard
            return None
        except OSError as exc:
            raise StateError("Could not open task lock") from exc
        finally:
            if not retained:
                if fd is not None:
                    os.close(fd)
                self._release()

    def close(self):
        if self.changes is not None:
            self.changes.close()
        with self._mutex:
            if not self._closed:
                self._closed = True
                try:
                    for db in (self._idle or {}).values():
                        db.close()
                finally:
                    if self._idle is not None:
                        self._idle.clear()
                    if not self._users:
                        os.close(self._fd)


def _check_task_id(task_id):
    if not isinstance(task_id, str) or task_id in ("", ".", "..") or "/" in task_id or "\0" in task_id:
        raise ValueError("Invalid task id for state path")


def __getattr__(name):
    # Preserve the legacy import path and avoid initializing Mode B on old roots.
    if name == "ModeBState":
        from .modeb_store import ModeBState
        return ModeBState
    raise AttributeError(name)
