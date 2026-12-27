"""Transactional facts for mode-b/2. Native and host I/O belongs outside writes."""

from __future__ import annotations

import codecs
import fcntl
import os
import re
import sqlite3
import struct
import tempfile
import time
import zlib
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from functools import wraps
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Any, Literal
from uuid import UUID, uuid4

from chancery.providers import EXECUTOR_PROVIDERS
from chancery.common import utc_now
from . import (
    CALENDAR_OVERRIDE_FILE, DATABASE, MODEL_CATALOG_FILE, PRICING_OVERRIDE_FILE,
    InvalidStateRoot, MaintenancePendingError, StaleStateError, StateBusy, StateClosedError, StateError,
    UnsafeStatePath, _ensure_dir, _flock_try, _sync_dir, write_busy,
)
from .capacity import ExecutionPools, SchedulingCaller, operation_key
from .changes import Changes
from .modeb_locks import (
    Lease, LeaseIdentity, LeaseKind, LeaseRegistry, check_private, known_lock_file, open_private, registry_guard,
)
from .modeb_schema import (
    APPLICATION_ID, SCHEMA_VERSION, GenerationIdentity, delete_meta, dump_json, ensure_additive_indexes,
    install_modeb_schema, load_json, read_identity, read_meta, schema_fence, validate_modeb_schema, write_meta,
)
from .pending_host import DIRECTORY as PENDING_HOST, pending_name
from .readonly import read_snapshot
from .types import AdmissionKey, Host, Provider


ActionKind = Literal["prompt", "reply", "cancel", "close", "steer", "callback_error", "configure", "attach", "retire"]
ActionPhase = Literal["intent", "attempting", "not_sent", "sent", "confirmed", "unknown"]
UsageKind = Literal["unit", "scan", "scope", "frontier"]
UsageState = Literal["observed", "pending", "settled", "partial", "conflict", "unknown", "not_applicable"]
AuditClass = Literal["mutation", "host_proof", "failure"]
NativeID = int | str
JSON = Mapping[str, Any]
_PROVIDERS = EXECUTOR_PROVIDERS
_ACTIONS = ("prompt", "reply", "cancel", "close", "steer", "callback_error", "configure", "attach", "retire")
_TERMINALS = {"completed", "failed", "cancelled", "canceled", "interrupted", "closed", "stopped"}
_REQUEST_PENDING = {"pending", "open", "needs_interaction"}


def is_interaction_event(key: str) -> bool:
    return key in ("needs_interaction", "interaction") or key.startswith("interaction:")
_SHA = re.compile(r"[0-9a-f]{64}")
_PATH_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
_CHUNK = 16_384
_INDEX = struct.Struct(">QQ")


class ModeBError(StateError):
    def __init__(self, code: str, message: str, *, current_sha256: str | None = None,
                 capacity: CapacitySnapshot | None = None):
        super().__init__(message)
        self.code = code
        self.current_sha256 = current_sha256
        self.capacity = capacity


class AdmissionConflict(ModeBError):
    """Reusing a request key with different inputs is a public API conflict."""


class StaleGenerationError(ModeBError, StaleStateError):
    """The open Mode B state handle's generation or schema is permanently stale."""


def _conflict(message: str) -> ModeBError:
    return ModeBError("conflict", message)


def _stale(message: str) -> ModeBError:
    return ModeBError("stale", message)


def _scope(message: str) -> ModeBError:
    return ModeBError("invalid_scope", message)


def _id(value: str) -> str:
    if not isinstance(value, str) or not value or "\0" in value or len(value) > 1024:
        raise ValueError("Invalid Mode B identifier")
    value.encode("utf-8")
    return value


def _int(value: int, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value < 2**63:
        raise ValueError("Invalid Mode B integer")
    return value


def _digest(value: str | bytes) -> bytes:
    if type(value) is bytes and len(value) == 32:
        return value
    if isinstance(value, str) and _SHA.fullmatch(value):
        return bytes.fromhex(value)
    raise ValueError("Expected SHA-256 in lowercase hex or 32 raw bytes")


def _native_id(value: NativeID) -> NativeID:
    return _int(value, -(2**63)) if type(value) is int else _id(value)


def _now() -> int:
    return time.time_ns() // 1000


def _json(value: JSON, *, fields: str | None = None, limit: int = 65_536) -> str:
    if not isinstance(value, Mapping) or (fields is not None and value.keys() - set(fields.split())):
        raise ValueError("Invalid Mode B object fields")
    if any(type(key) is not str for key in value):
        raise ValueError("Mode B JSON keys must be strings")
    return dump_json(dict(value), limit=limit)


def _same_payload(row: sqlite3.Row, values: Mapping[str, Any], message: str) -> None:
    if any(row[name] != value for name, value in values.items()):
        raise _conflict(message)


def _cas(cursor: sqlite3.Cursor, message: str) -> None:
    if cursor.rowcount != 1:
        raise _stale(message)


def _command(method):
    @wraps(method)
    def run(self, *args, **kwargs):
        tx = self if isinstance(self, ModeBTransaction) else args[0]
        if not tx._open or tx._failed or not tx._db.in_transaction:
            raise ModeBError("transaction_aborted", "Mode B write transaction is unavailable")
        try:
            return method(self, *args, **kwargs)
        except BaseException:
            tx._failed = True
            raise
    return run


@dataclass(frozen=True, slots=True)
class Ref:
    task_id: str
    operation_id: str
    turn_id: str | None
    provider: Provider

    def __post_init__(self) -> None:
        _id(self.task_id)
        _id(self.operation_id)
        if self.turn_id is not None:
            _id(self.turn_id)
        if self.provider not in _PROVIDERS:
            raise ValueError("Invalid Mode B provider")


@dataclass(frozen=True, slots=True)
class ResolvedRef:
    ref: Ref
    revision: int
    owner_epoch: int
    current: bool
    active: bool


_RESOLVE = """
    SELECT t.id AS task_pk, t.task_id, t.provider, t.owner_id, t.owner_epoch, t.revision,
           t.session_scope, t.head, o.id AS op_pk, o.operation_id, o.is_current, o.active, o.selection,
           b.turn_id, b.connection_id, b.owner_epoch AS turn_epoch, b.prompt_seq,
           b.native_scope, b.native_turn, b.binding, b.terminal_kind, b.terminal_us, b.terminal_basis, b.attribution
    FROM task t JOIN operation o ON o.task=t.id AND o.provider=t.provider
    LEFT JOIN turn b ON b.op=o.id
    WHERE t.task_id=? AND o.operation_id=? AND t.provider=?
"""


def _resolve(db: sqlite3.Connection, ref: Ref, *, turn: bool = False) -> sqlite3.Row:
    row = db.execute(_RESOLVE, (ref.task_id, ref.operation_id, ref.provider)).fetchone()
    if row is None or ref.turn_id is not None and row["turn_id"] != ref.turn_id or turn and ref.turn_id is None:
        raise _scope("Task, operation, turn and provider must resolve to the same scope")
    return row


def _ref(row: sqlite3.Row) -> Ref:
    return Ref(row["task_id"], row["operation_id"], row["turn_id"], row["provider"])


def resolve_ref(db: sqlite3.Connection, ref: Ref) -> ResolvedRef:
    row = _resolve(db, ref)
    return ResolvedRef(_ref(row), row["revision"], row["owner_epoch"], bool(row["is_current"]), bool(row["active"]))


def _entries(path: Path) -> Iterator[Path]:
    for child in path.iterdir():
        try:
            child.lstat()
        except FileNotFoundError:  # Leases and WAL sidecars may disappear concurrently.
            continue
        yield child


def _check_tree(root: Path, leases: LeaseRegistry | None = None, *, timeout: float = 5) -> None:
    check_private(root.lstat(), root, directory=True)
    if os.path.lexists(root / "maintenance.json"):
        raise MaintenancePendingError("Mode B state maintenance is pending")
    if {p.name for p in _entries(root)} - {
            "store", "locks", "policy.toml", MODEL_CATALOG_FILE, PRICING_OVERRIDE_FILE, CALENDAR_OVERRIDE_FILE}:
        raise InvalidStateRoot("Use a private Mode B state directory.")
    for directory in (root / "locks", root / "store"):
        check_private(directory.lstat(), directory, directory=True)
    for name in ("policy.toml", MODEL_CATALOG_FILE, PRICING_OVERRIDE_FILE, CALENDAR_OVERRIDE_FILE):
        path = root / name
        if os.path.lexists(path):
            check_private(path.lstat(), path)
    known_lock = leases.known_file if leases is not None else known_lock_file
    # A concurrent unlink can leave lstat with a zero-link inode. Stabilize
    # just the lock directory and require exactly one link as before.
    with registry_guard(root / "locks" / "registry.lock", shared=True, timeout=timeout):
        for child in _entries(root / "locks"):
            if not known_lock(child.name):
                raise UnsafeStatePath(f"Unexpected Mode B lock: {child.name}")
            with suppress(FileNotFoundError):
                check_private(child.lstat(), child)
    for child in _entries(root / "store"):
        if child.name in {"permissions", PENDING_HOST}:
            check_private(child.lstat(), child, directory=True)
            for entry in _entries(child):
                if child.name == PENDING_HOST and pending_name(entry.name):
                    with suppress(FileNotFoundError):
                        check_private(entry.lstat(), entry)
                elif child.name == "permissions" and _PATH_ID.fullmatch(entry.name):
                    check_private(entry.lstat(), entry, directory=True)
                    for snapshot in _entries(entry):
                        if re.fullmatch(r"(?:[0-9a-f]{64}\.json|\.permission-[A-Za-z0-9_-]+)",
                                        snapshot.name) is None:
                            raise UnsafeStatePath(f"Unexpected permission file: {snapshot.name}")
                        with suppress(FileNotFoundError):
                            check_private(snapshot.lstat(), snapshot)
                else:
                    raise UnsafeStatePath(f"Unexpected Mode B store entry: {entry.name}")
        elif child.name in {DATABASE, f"{DATABASE}-wal", f"{DATABASE}-shm"}:
            with suppress(FileNotFoundError):
                check_private(child.lstat(), child)
        else:
            raise UnsafeStatePath(f"Unexpected Mode B store entry: {child.name}")


class ModeBState:
    """Explicit new-generation entry point. Open handles hold a shared maintenance lock."""

    def __init__(
        self,
        root: Path | str,
        *,
        create: bool = False,
        timeout: float = 5,
        expected_generation: GenerationIdentity | None = None,
    ):
        configured = Path(os.path.abspath(Path(root).expanduser()))
        self.root = configured.parent.resolve() / configured.name
        self.store = self.root / "store"
        self.db_path = self.store / DATABASE
        self._timeout = timeout
        self._writer_lock = Lock()
        self._lifetime = Lock()
        self._closed = False
        self._users = 0
        self._writer: sqlite3.Connection | None = None
        self.changes: Changes | None = None
        if create:
            self._create_tree()
        else:
            for path in (self.root, self.root / "locks", self.store):
                check_private(path.lstat(), path, directory=True)
        fixed = self.root / "locks" / "maintenance.lock"
        self._fd = open_private(fixed, os.O_RDWR if create else os.O_RDONLY)
        try:
            deadline = time.monotonic() + timeout
            while not _flock_try(self._fd, fcntl.LOCK_EX if create else fcntl.LOCK_SH):
                if time.monotonic() >= deadline:
                    raise StateBusy("Mode B state is in use by maintenance")
                time.sleep(0.005)
            _check_tree(self.root, timeout=max(0, deadline - time.monotonic()))
            fixed_info = os.fstat(self._fd)
            if not os.path.samestat(fixed_info, fixed.lstat()):
                raise StateError("Mode B maintenance lock changed while opening")
            if create:
                with closing(self._connect()) as db:
                    self.generation = install_modeb_schema(db, lock_dev=fixed_info.st_dev, lock_ino=fixed_info.st_ino)
                _sync_dir(self.store)
                fcntl.flock(self._fd, fcntl.LOCK_SH)
            else:
                self.generation = read_snapshot(self.root, validate_modeb_schema, private=True, require_wal=True)
                if expected_generation is not None and self.generation != expected_generation:
                    raise StaleGenerationError("stale", "Mode B generation changed")
            self.leases = LeaseRegistry(self.root, self.generation, timeout=timeout)
            self.leases.verify_fixed(self._fd)
            _check_tree(self.root, self.leases, timeout=max(0, deadline - time.monotonic()))
            self._db_stat = self.db_path.lstat()
            check_private(self._db_stat, self.db_path)
            self.leases.reap()
            self.changes = Changes(self, root_id=self.generation.root_id)
            self.admission_store = AdmissionStore(self)
            self.notification_store = NotificationStore(self)
            # The schema cookie fences uncoordinated SQLite DDL after open.
            # Opening a live writer connection for the schema check lets
            # SQLite remove transient WAL sidecars on the last clean close.
            with closing(self._connect()) as db:
                db.execute("BEGIN")
                self._schema_matches = schema_fence(db)
        except BaseException:
            self.close()
            raise

    @classmethod
    def initialize(cls, root: Path | str, *, timeout: float = 5) -> ModeBState:
        return cls(root, create=True, timeout=timeout)

    @classmethod
    def open(
        cls,
        root: Path | str,
        *,
        timeout: float = 5,
        expected_generation: GenerationIdentity | None = None,
    ) -> ModeBState:
        return cls(root, timeout=timeout, expected_generation=expected_generation)

    def _create_tree(self) -> None:
        self.root.parent.mkdir(parents=True, exist_ok=True)
        _ensure_dir(self.root)
        check_private(self.root.lstat(), self.root, directory=True)
        if {path.name for path in self.root.iterdir()} - {"locks"}:
            raise InvalidStateRoot("Mode B initialization requires an empty root.")
        locks = self.root / "locks"
        _ensure_dir(locks)
        check_private(locks.lstat(), locks, directory=True)
        if any(locks.iterdir()):
            raise InvalidStateRoot("Mode B initialization requires an empty root.")
        # Claim the maintenance lock exclusively even when locks/ already exists.
        for name in ("maintenance.lock", "registry.lock"):
            os.close(open_private(locks / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL))
        _sync_dir(locks)
        _ensure_dir(self.store)
        for name in ("permissions", PENDING_HOST):
            _ensure_dir(self.store / name)
        os.close(open_private(self.db_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL))

    def _connect(self, *, read_only: bool = False, reusable: bool = False) -> sqlite3.Connection:
        if hasattr(self, "leases"):
            self._verify_root()
        mode = "ro" if read_only else "rw"
        db = sqlite3.connect(f"{self.db_path.as_uri()}?mode={mode}", uri=True, isolation_level=None,
                             timeout=self._timeout, check_same_thread=not reusable)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            if read_only:
                db.execute("PRAGMA query_only=ON")
            else:
                db.execute("PRAGMA wal_autocheckpoint=1000")
            return db
        except BaseException:
            db.close()
            raise

    def _verify_root(self) -> None:
        self.leases.verify_fixed(self._fd)
        if os.path.lexists(self.root / "maintenance.json"):
            raise MaintenancePendingError("Mode B state maintenance is pending")
        try:
            check_private(self.store.lstat(), self.store, directory=True)
        except FileNotFoundError as exc:
            raise StaleGenerationError("stale", "Mode B store disappeared") from exc
        for suffix in ("", "-wal", "-shm"):
            path = self.db_path.with_name(DATABASE + suffix)
            try:
                info = path.lstat()
            except FileNotFoundError as exc:
                if suffix:
                    continue
                raise StaleGenerationError("stale", "Mode B database disappeared") from exc
            check_private(info, path)
            if not suffix and not os.path.samestat(info, self._db_stat):
                raise StaleGenerationError("stale", "Mode B database inode changed")

    def _verify_database(self, db: sqlite3.Connection) -> None:
        if (db.execute("PRAGMA main.application_id").fetchone()[0] != APPLICATION_ID
                or db.execute("PRAGMA main.user_version").fetchone()[0] != SCHEMA_VERSION
                or not self._schema_matches(db)):
            raise StaleGenerationError("stale", "Mode B generation changed")
        try:
            identity = read_identity(db)
        except StateBusy:
            raise
        except StateError as exc:
            cause = exc.__cause__
            cause_code = getattr(cause, "sqlite_errorcode", None)
            if isinstance(cause, sqlite3.Error) and cause_code is not None and (
                (cause_code & 0xFF) in (sqlite3.SQLITE_INTERRUPT, sqlite3.SQLITE_IOERR)
            ):
                raise
            raise StaleGenerationError("stale", "Mode B generation changed") from exc
        if identity != self.generation:
            raise StaleGenerationError("stale", "Mode B generation changed")

    @contextmanager
    def _use(self):
        with self._lifetime:
            if self._closed:
                raise StateClosedError("Mode B state is closed")
            self._users += 1
        try:
            yield
        finally:
            with self._lifetime:
                self._users -= 1
                if self._closed and not self._users:
                    self._dispose()

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """Query-only SQLite snapshot for B/C projections."""
        with self._use(), closing(self._connect(read_only=True)) as db:
            db.execute("BEGIN")
            self._verify_database(db)
            yield db

    @contextmanager
    def write(
        self, *, expected_generation: GenerationIdentity | None = None,
        task: str | Ref | None = None, epoch: int | None = None,
        expected_revision: int | None = None, notify: bool = True, timeout: float | None = None,
    ) -> Iterator[ModeBTransaction]:
        """Start a fenced transaction and publish a hint only after durable commit."""
        if (epoch is not None or expected_revision is not None) and task is None:
            raise ValueError("Task is required for epoch or revision CAS")
        if expected_generation is not None and expected_generation != self.generation:
            raise _stale("Unexpected Mode B generation")
        for value in (epoch, expected_revision):
            if value is not None:
                _int(value)
        with self._use():
            wait = self._timeout if timeout is None else timeout
            deadline = time.monotonic() + wait
            if not self._writer_lock.acquire(timeout=wait):
                raise ModeBError("busy", "Mode B local writer is busy")
            try:
                self._verify_root()
                if self._writer is None:
                    self._writer = self._connect(reusable=True)
                db = self._writer
                try:
                    db.execute(f"PRAGMA busy_timeout={max(0, int((deadline - time.monotonic()) * 1000))}")
                    db.execute("BEGIN IMMEDIATE")
                except sqlite3.Error:
                    self._writer = None
                    db.close()
                    raise
                tx = ModeBTransaction(self, db, task, epoch, expected_revision)
                try:
                    self._verify_database(db)
                    cut = read_meta(db, "generation", "cut") or {}
                    if (cut.get("lineage") or {}).get("activation") == "offline_prepared":
                        raise ModeBError("offline_prepared", "Mode B state awaits activation before it can be written.")
                    tx._verify_task()
                    ensure_additive_indexes(db)
                    before = db.total_changes
                    yield tx
                    if tx._failed:
                        raise ModeBError("transaction_aborted", "A Mode B command failed in this transaction")
                    changed = db.total_changes != before
                    if changed:
                        tx._advance_revisions()
                    self._verify_root()
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
                finally:
                    tx._open = False
                    if tx._audit_cache_size is not None:
                        try:
                            db.execute(f"PRAGMA cache_size={tx._audit_cache_size}")
                            if tx._audit_checkpoint:
                                db.execute(f"PRAGMA wal_autocheckpoint={tx._audit_checkpoint}")
                        except sqlite3.Error:
                            self._writer = None
                            db.close()
            finally:
                self._writer_lock.release()
            if changed and notify and self.changes is not None:
                self.changes.publish()

    def checkpoint_large_audit(self):
        # Never race another transaction on the reusable writer connection.
        # A busy checkpoint can wait for the next normal auto-checkpoint.
        with suppress(StateError, OSError, sqlite3.Error), self._use(), closing(self._connect()) as db:
            self._verify_database(db)
            db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()

    def active_lease_matches(
        self, kind: LeaseKind, key: str, identity: LeaseIdentity, *,
        owner_id: str | None = None, claim_id: str | None = None,
    ) -> bool:
        return self.leases.active_lease_matches(kind, key, identity, owner_id=owner_id, claim_id=claim_id)

    def host_lease_matches(self, key: str, identity: LeaseIdentity) -> bool:
        with self._use():
            self._verify_root()
            return self.leases.host_lease_matches(key, identity)

    def read_answer_page(
        self, op: Ref, offset: int = 0, limit: int = 12_000, snapshot_sha256: str | None = None,
    ) -> AnswerPage:
        with self.read() as db:
            return read_answer_page(db, op, offset, limit, snapshot_sha256)

    def _dispose(self) -> None:
        try:
            if self._writer is not None:
                self._writer.close()
        finally:
            os.close(self._fd)

    def close(self) -> None:
        if self.changes is not None:
            self.changes.close()
        with self._lifetime:
            if not self._closed:
                self._closed = True
                if not self._users:
                    self._dispose()

    def __enter__(self) -> ModeBState:
        return self

    def __exit__(self, *_exc) -> None:
        self.close()


@dataclass(frozen=True, slots=True)
class ProviderLimit:
    provider: Provider
    max_active: int
    first_session_burst: int = 0

    def __post_init__(self) -> None:
        if self.provider not in _PROVIDERS:
            raise ValueError("Invalid capacity provider")
        _int(self.max_active, 1)
        _int(self.first_session_burst)


@dataclass(frozen=True, slots=True)
class CapacityLimits:
    max_open: int | None = None
    max_active: int | None = None
    providers: tuple[ProviderLimit, ...] = ()
    discount_waiting: bool = True

    def __post_init__(self) -> None:
        for limit in (self.max_open, self.max_active):
            if limit is not None:
                _int(limit, 1)
        if len({rule.provider for rule in self.providers}) != len(self.providers):
            raise ValueError("Duplicate Provider capacity limits")


@dataclass(frozen=True, slots=True)
class PoolCapacity:
    provider: Provider
    limit: int | None
    open: int
    active: int
    waiting: int
    uncertain: int
    regular_available: int | None
    burst_available: int
    caller_active: int | None
    blocked_by: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CapacitySnapshot:
    open: int
    active: int
    waiting: int
    uncertain: int
    max_open: int | None
    max_active: int | None
    available: int | None
    providers: tuple[PoolCapacity, ...]


_CAPACITY = """
    SELECT c.*,o.operation_id,o.provider,t.task_id,t.owner_epoch,t.owner_id,t.head,
           b.turn_id,b.owner_epoch AS turn_epoch,i.generation AS request_generation,
           i.state AS request_state,i.binding AS request_binding,
           c.granularity AS caller_granularity,c.conn_key AS caller_connection_key,
           json_extract(o.selection,'$.caller_family') AS caller_family
    FROM capacity c JOIN operation o ON o.id=c.op
    JOIN task t ON t.id=o.task AND t.provider=o.provider
    LEFT JOIN turn b ON b.op=o.id
    LEFT JOIN interaction i ON i.op=b.op AND i.conn=b.connection_id
        AND i.request_id=json_extract(c.pause,'$.request_id') AND i.part='request'
    WHERE c.state<>'released'
"""


def _live_pause(state: ModeBState, row: sqlite3.Row) -> bool:
    if row["state"] != "held" or row["pause"] is None:
        return False
    try:
        pause = load_json(row["pause"])
        head = load_json(row["head"])
        _int(pause["paused_us"])
        return (_int(pause["v"], 1) == 1
                and not head.get("closed")
                and pause["owner_id"] == row["owner_id"]
                and _int(pause["epoch"], 1) == row["owner_epoch"] == row["turn_epoch"]
                and pause["turn_id"] == row["turn_id"] and _int(pause["generation"], 1) == row["request_generation"]
                and row["request_state"] in _REQUEST_PENDING
                and _matches_pause_kind(row["request_binding"], pause["kind"])
                and pause["lock_identity"] == head["lease"] and pause["claim_id"] == head["claim_id"]
                and state.active_lease_matches(
                    "task", row["task_id"], LeaseIdentity(**pause["lock_identity"]),
                    owner_id=pause["owner_id"], claim_id=_id(pause["claim_id"]),
                ))
    except (ValueError, KeyError, TypeError):
        return False


def _matches_pause_kind(binding: str, kind: str) -> bool:
    facts = load_json(binding)
    return isinstance(facts, dict) and kind in ("permission", "question") and facts.get("kind") in (None, kind)


class _Capacity(ExecutionPools):
    """Verify Mode B leases inside the caller's snapshot before applying shared limits."""

    def __init__(self, db, state, limits, caller):
        rows = tuple(db.execute(_CAPACITY))
        waiting = {operation_key(row) for row in rows if _live_pause(state, row)} if limits.discount_waiting else ()
        super().__init__(rows, max_active=limits.max_active, max_open=limits.max_open,
                         providers={rule.provider: rule for rule in limits.providers}, caller=caller,
                         waiting=waiting)

    def snapshot(self) -> CapacitySnapshot:
        providers = []
        for provider in _PROVIDERS:
            pool = self.pool(provider)
            providers.append(PoolCapacity(
                provider, pool["limit"], pool["open"], pool["active"], pool["waiting"], pool["uncertain"],
                pool["regular_available"], pool["burst_available"], pool["caller_active"], tuple(pool["blocked_by"]),
            ))
        return CapacitySnapshot(
            self.totals["open"], self.totals["active"], self.totals["waiting"], self.totals["uncertain"],
            self.max_open, self.limit, self.totals["available"], tuple(providers),
        )


@dataclass(frozen=True, slots=True)
class AuditCall:
    invocation_id: str
    connection_id: str
    tool: str
    classification: AuditClass = "mutation"
    ref: Ref | None = None
    provider: Provider | None = None
    rpc: NativeID | None = None
    identity: JSON = field(default_factory=dict)
    input_sha: str | bytes | None = None
    timing: JSON = field(default_factory=dict)
    rpc_json: str | None = field(default=None, repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class ReserveRequest:
    key: AdmissionKey
    workspace: str
    project_key: str
    prompt: str
    context: str = ""
    task_id: str | None = None
    limits: CapacityLimits = CapacityLimits()
    caller: SchedulingCaller | None = None
    selection: JSON = field(default_factory=dict)
    startup: JSON = field(default_factory=dict)
    receipt: JSON = field(default_factory=dict)
    audit: AuditCall | None = None
    accepted_us: int | None = None
    delegation: JSON = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Reservation:
    ref: Ref
    receipt: JSON
    accepted_us: int
    fingerprint_version: int
    replayed: bool


_ADMISSION = """
    SELECT t.task_id,o.*,b.turn_id FROM operation o
    JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
    LEFT JOIN turn b ON b.op=o.id
    WHERE o.provider=? AND o.kind=? AND o.request_key=?
"""


class AdmissionStore:
    def __init__(self, state: ModeBState):
        self._state = state

    def capacity(self, *, limits: CapacityLimits = CapacityLimits(), caller: SchedulingCaller | None = None,
                 db: sqlite3.Connection | None = None) -> CapacitySnapshot:
        if db is not None:
            return _Capacity(db, self._state, limits, caller).snapshot()
        with self._state.read() as snapshot:
            return self.capacity(limits=limits, caller=caller, db=snapshot)

    def replay(self, key: AdmissionKey, *, task_id: str | None = None,
               db: sqlite3.Connection | None = None) -> Reservation | None:
        if db is None:
            with self._state.read() as snapshot:
                return self.replay(key, task_id=task_id, db=snapshot)
        if key.provider not in _PROVIDERS or key.kind not in ("dispatch", "followup"):
            raise ValueError("Invalid admission scope")
        _int(key.fingerprint_version, 1)
        row = db.execute(_ADMISSION, (key.provider, key.kind, _id(key.request_key))).fetchone()
        if row is None:
            return None
        fp = key.fingerprint if row["fingerprint_version"] == key.fingerprint_version else (
            key.legacy_fingerprint if row["fingerprint_version"] == 1 else None)
        if fp is None or row["fingerprint"] != _digest(fp) or (task_id is not None and task_id != row["task_id"]):
            raise AdmissionConflict("conflict", "Admission key already refers to different parameters or task")
        if key.kind == "followup" and task_id is None:
            raise _scope("Followup replay requires the original task")
        return Reservation(_ref(row), load_json(row["receipt"]), row["accepted_us"], row["fingerprint_version"], True)

    def reserve(self, request: ReserveRequest, *, tx: ModeBTransaction | None = None) -> Reservation:
        if tx is not None:
            return self._reserve(tx, request)
        with self._state.write() as write:
            return self._reserve(write, request)

    @_command
    def _reserve(self, tx: ModeBTransaction, request: ReserveRequest) -> Reservation:
        if tx._state is not self._state:
            raise _scope("Admission transaction belongs to another state")
        db, key = tx._db, request.key
        replay = self.replay(key, task_id=request.task_id, db=db)
        if replay is not None:
            row = tx._resolve(replay.ref)
            _same_payload(db.execute("SELECT prompt,context FROM operation WHERE id=?", (row["op_pk"],)).fetchone(),
                          {"prompt": request.prompt, "context": request.context},
                          "Admission key already refers to a different prompt or context")
            if request.audit is not None:
                tx._admission_audit(request.audit, replay.ref)
            return replay
        if key.kind == "followup" and request.task_id is None:
            raise _scope("A followup requires its task")
        _id(request.project_key)
        if not isinstance(request.workspace, str) or not request.workspace:
            raise ValueError("Missing workspace")
        if not isinstance(request.prompt, str) or not isinstance(request.context, str):
            raise ValueError("Prompt and context must be text")
        prompt_sha = sha256(request.prompt.encode("utf-8")).hexdigest()
        context_sha = sha256(request.context.encode("utf-8")).hexdigest()
        timestamp = _now() if request.accepted_us is None else _int(request.accepted_us)
        caller = request.caller
        if caller is not None and caller.granularity not in ("session", "host_process", "connection", "legacy_unknown"):
            raise ValueError("Invalid caller granularity")
        capacity = _Capacity(db, tx._state, request.limits, caller)
        if capacity.pool(key.provider)["blocked_by"]:
            raise ModeBError("capacity_reached", "Mode B capacity limit reached", capacity=capacity.snapshot())
        if key.kind == "followup":
            task = tx._task(_id(request.task_id))
            if (task["provider"] != key.provider or task["workspace"] != request.workspace
                    or task["project_key"] != request.project_key):
                raise _scope("Followup task belongs to another provider, workspace or project")
            task_pk, task_id = task["id"], task["task_id"]
            if db.execute("SELECT 1 FROM operation WHERE task=? AND active=1", (task_pk,)).fetchone():
                raise _conflict("Task already has an active operation")
            if _closed_task(db, task):
                raise _conflict("Task has a close barrier")
            _cas(db.execute("UPDATE operation SET is_current=0 WHERE task=? AND is_current=1 AND active=0",
                            (task_pk,)), "Followup no longer has the expected current operation")
        else:
            task_id = _id(request.task_id) if request.task_id is not None else str(uuid4())
            try:
                task_pk = db.execute("""
                    INSERT INTO task(task_id,provider,workspace,project_key,created_us,startup,head)
                    VALUES(?,?,?,?,?,?,'{"v":1}') RETURNING id
                """, (task_id, key.provider, request.workspace, request.project_key, timestamp,
                      _json(request.startup, fields="v source profile route_id settings launch_plan identity label"))).fetchone()[0]
            except sqlite3.IntegrityError as exc:
                raise _conflict("Task identity already exists") from exc
        selection = dict(request.selection)
        if caller is not None:
            selection["caller_family"] = _id(caller.family)
        selection.update(v=1, prompt_sha256=prompt_sha, context_sha256=context_sha)
        selection_json = _json(selection, fields="v settings policy_revision route_id caller_family "
                               "progress_interval_seconds label prompt_sha256 context_sha256 caller workspace "
                               "subscription_tag account_fingerprint observed_plan api_channel billing "
                               "auto_routed_from spillover_rationale")
        receipt = _json(request.receipt, fields="v accepted_at label message status route_id settings progress "
                        "notification_id ticket policy_revision")
        operation_id = str(uuid4())
        facts = {"v": 1}
        if request.delegation:
            facts["delegation"] = dict(request.delegation)
        op_pk = db.execute("""
            INSERT INTO operation(operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,
                accepted_us,prompt,context,is_current,active,selection,receipt,business,facts)
            VALUES(?,?,?,?,?,?,?,?,?,?,1,1,?,?,'pending',?) RETURNING id
        """, (operation_id, task_pk, key.provider, key.kind, key.request_key, _digest(key.fingerprint),
              key.fingerprint_version, timestamp, request.prompt, request.context, selection_json, receipt,
              _json(facts))).fetchone()[0]
        db.execute("""
            INSERT INTO capacity(op,started_us,state,caller_key,conn_key,granularity)
            VALUES(?,?,'held',?,?,?)
        """, (op_pk, timestamp, _id(caller.key) if caller else None,
              _id(caller.connection_key) if caller and caller.connection_key is not None else None,
              caller.granularity if caller else "legacy_unknown"))
        ref = Ref(task_id, operation_id, None, key.provider)
        call = request.audit or AuditCall(str(uuid4()), "admission", key.kind, input_sha=key.fingerprint)
        tx._admission_audit(call, ref)
        tx._touch(task_pk, task_id)
        return Reservation(ref, load_json(receipt), timestamp, key.fingerprint_version, False)


@dataclass(frozen=True, slots=True)
class Owner:
    task_id: str
    owner_id: str
    epoch: int
    lock_identity: LeaseIdentity
    claim_id: str | None


@dataclass(frozen=True, slots=True)
class NativeBinding:
    home: str
    session_id: NativeID
    connection_id: str
    owner_epoch: int
    prompt_seq: int
    native_turn_id: NativeID | None = None
    prompt_rpc_id: NativeID | None = None
    client_user_message_id: str | None = None
    basis: str | None = None
    turn_id: str | None = None
    writer_process_identity: JSON | None = None


@dataclass(frozen=True, slots=True)
class Action:
    action_id: str
    ref: Ref | None
    task_id: str
    kind: ActionKind
    scope: str
    phase: ActionPhase
    attempt: int
    epoch: int


@dataclass(frozen=True, slots=True)
class ArmResult:
    action: Action
    may_send: bool


@dataclass(frozen=True, slots=True)
class WriteEvidence:
    phase: Literal["not_sent", "sent", "confirmed", "unknown"]
    bytes_written: int | None
    basis: str
    native_id: NativeID | None = None
    zero_effect: bool = False
    native_confirmed: bool = False
    recorded_us: int | None = None
    source_sha256: str | None = None
    native_error: JSON | None = None
    session_cleanup: Literal["deleted", "unconfirmed"] | None = None


@dataclass(frozen=True, slots=True)
class InteractionRecord:
    ref: Ref
    request_id: str
    part: Literal["request", "update", "snapshot", "reply"]
    part_key: str
    generation: int
    seq: int
    sha256: str


@dataclass(frozen=True, slots=True)
class Review:
    ref: Ref
    request_id: str
    review_sha: str
    source_sha: str
    generation: int
    latest_frontier: int
    file_rel: str


@dataclass(frozen=True, slots=True)
class TerminalEvidence:
    kind: str
    binding: NativeBinding
    basis: JSON
    recorded_us: int | None = None


def _native_scopes(ref: Ref, native: NativeBinding) -> tuple[str, str | None, str]:
    session = _native_id(native.session_id)
    if ref.provider == "codex":
        try:
            session = str(UUID(session))
        except (AttributeError, TypeError, ValueError) as exc:
            raise _scope("Codex native session must be a thread UUID") from exc
    scope = dump_json((ref.provider, _id(native.home), session))
    native_turn = None if native.native_turn_id is None else dump_json(_native_id(native.native_turn_id))
    payload = {
        "v": 2,
        "prompt_rpc_id": None if native.prompt_rpc_id is None else _native_id(native.prompt_rpc_id),
        "client_user_message_id": None if native.client_user_message_id is None else _id(native.client_user_message_id),
        "basis": None if native.basis is None else _id(native.basis),
        "writer_process_identity": native.writer_process_identity,
    }
    _id(native.connection_id)
    _int(native.owner_epoch, 1)
    _int(native.prompt_seq, 1)
    return scope, native_turn, _json({key: value for key, value in payload.items() if value is not None})


def read_turn_binding(row):
    binding = load_json(row["binding"])
    if binding["v"] == 2:
        provider, home, session = load_json(row["native_scope"])
        for key in ("prompt_rpc_id", "client_user_message_id", "basis"):
            binding.setdefault(key, None)
        binding.update(v=1, provider=provider, home=home, session_id=session,
                       connection_id=row["connection_id"], owner_epoch=row["turn_epoch"], prompt_seq=row["prompt_seq"])
    return binding


def _same_native_binding(row, native, packed):
    saved = read_turn_binding(row)
    expected = load_json(packed)
    turn = (row["connection_id"], row["turn_epoch"], row["prompt_seq"])
    return (turn == (native.connection_id, native.owner_epoch, native.prompt_seq)
            and turn == (saved["connection_id"], saved["owner_epoch"], saved["prompt_seq"])
            and row["native_scope"] == dump_json([saved["provider"], saved["home"], saved["session_id"]])
            and all(saved.get(key) == expected.get(key) for key in (
                "prompt_rpc_id", "client_user_message_id", "basis", "writer_process_identity")))


def _action(row: sqlite3.Row, ref: Ref | None, task_id: str, *, epoch: int | None = None) -> Action:
    return Action(row["action_id"], ref, task_id, row["kind"], row["scope_key"], row["phase"],
                  row["attempt"], row["epoch"] if epoch is None else epoch)


def _closed_task(db: sqlite3.Connection, task: sqlite3.Row) -> bool:
    # Previous Mode B writers recorded the native confirmation only on the action.
    return bool(load_json(task["head"]).get("closed") or db.execute("""
        SELECT 1 FROM action WHERE task=? AND kind='close' AND phase='confirmed' LIMIT 1
    """, (task["id"],)).fetchone())


def _action_receipt(row: sqlite3.Row, evidence: dict, phase: str, *, attempt: int | None = None) -> str:
    receipt = load_json(row["receipt"]) if row["receipt"] else {"v": 3, "attempts": []}
    if receipt["v"] == 2 and (receipt["fingerprint"], receipt["scope"]) != (
            row["fingerprint"].hex(), load_json(row["intent"])["scope"]):
        raise _conflict("Action receipt identity differs from its intent")
    if receipt["v"] not in (1, 2, 3):
        raise _conflict("Unknown action receipt format")
    attempts = {item["attempt"]: {k: v for k, v in item.items() if k not in ("fingerprint", "scope")}
                for item in receipt["attempts"]}
    number = row["attempt"] if attempt is None else attempt
    if number not in attempts and len(attempts) >= 128:
        raise _conflict("Action attempt history is full")
    attempts[number] = {
        "attempt": number, "phase": phase, "epoch": row["epoch"], **evidence,
    }
    receipt.pop("fingerprint", None)
    receipt.pop("scope", None)
    return _json(receipt | {"v": 3, "attempts": list(attempts.values())})


def action_attempts(raw):
    receipt = load_json(raw)
    if receipt["v"] == 2:
        common = {key: receipt[key] for key in ("fingerprint", "scope")}
        return [common | item for item in receipt["attempts"]]
    return receipt["attempts"]


def steer_scope(request_key):
    return "steer:" + dump_json(_id(request_key))


def steer_state(row):
    if saved := load_json(row["intent"]).get("state"):  # Migrated v0.2.6 action.
        return saved
    if row["phase"] == "confirmed":
        basis = action_attempts(row["receipt"])[-1]["basis"]
        return {"steer_rejected": "rejected", "steer_in_turn": "in_turn"}.get(basis, "accepted")
    return "not_written" if row["phase"] == "not_sent" else "send_unknown"


def steer_conflict(row):
    attempts = action_attempts(row["receipt"]) if row["receipt"] else []
    return bool(attempts and attempts[-1].get("basis") == "steer_in_turn"
                and attempts[-1].get("steer_reply", {}).get("basis") == "steer_rejected")


def steer_status(row):
    state = steer_state(row)
    if steer_conflict(row):
        return {"state": state, "evidence_conflict": True,
                "message": "Codex reported conflicting evidence for this steering request. Do not resend it."}
    messages = {
        "not_written": "The steering request did not reach Codex.",
        "send_unknown": "It is unconfirmed whether the steering request entered the original Codex turn. "
                        "Check the original request key without resending.",
        "rejected": "Codex explicitly rejected the steering request.",
        "accepted": "Codex acknowledged the steering request. Entry into the original turn is still unconfirmed.",
        "in_turn": "A matching user message was recorded in the original Codex turn.",
    }
    return {"state": state, "message": messages[state]}


def steer_actions(db, turn_id):
    return db.execute("""
        SELECT a.*, json_extract(a.intent,'$.arguments.client_user_message_id') AS client_id
        FROM turn b JOIN action a ON a.op=b.op
        WHERE b.turn_id=? AND a.kind='steer'
          AND a.phase IN ('sent','unknown','confirmed')
          AND json_type(a.intent,'$.arguments.client_user_message_id')='text'
    """, (turn_id,))


def _pack_turn_config(config, row, connection):
    saved = load_json(_json(config, fields="v requested thread_settings effective native")) | {"v": 1}
    requested = saved.get("requested")
    inherited = isinstance(requested, dict) and requested == load_json(row["selection"]).get("settings")
    if inherited:
        saved.pop("requested")
        saved["v"] = 2  # Requested settings are on the same operation's immutable admission.
    sections = {}
    native = {"operation_id": row["operation_id"], "connection_id": connection}
    effective = saved.get("effective")
    if isinstance(effective, dict) and (steps := effective.get("steps")) is not None:
        if not isinstance(steps, list):
            raise ValueError("Turn configuration steps must be a list")
        seen = set()
        for step in steps:
            if not isinstance(step, dict) or step.keys() != {"step_ref", "fields"}:
                raise ValueError("Invalid turn configuration step")
            reference = _id(step["step_ref"])
            fields = step["fields"]
            if reference in seen or not isinstance(fields, dict) or not fields or not all(
                isinstance(fact, dict) and fact.get("native_ref") == {**native, "step_ref": reference}
                for fact in fields.values()
            ):
                raise _scope("Configuration evidence must match the original native step")
            seen.add(reference)
    for name in ("thread_settings", "effective"):
        fields = saved.get(name)
        if not isinstance(fields, dict) or not fields:
            continue
        first = next(iter(fields.values()))
        if not isinstance(first, dict):
            continue
        source, observed = first.get("source"), first.get("observed_us")
        meta = {"source": source, "observed_us": observed, "level": "server_reported", "native_ref": native}
        if not all(isinstance(item, dict) and "value" in item and (meta | {"value": item["value"]}) == item
                   for item in fields.values()):
            continue
        sections[name] = [source, observed,
                          {k: item["value"] for k, item in fields.items()}]
        del saved[name]
    if sections:
        saved.update(v=3, sections=sections)
        if inherited:
            saved["inherit_requested"] = True
    return _json(saved, fields="v requested thread_settings effective native sections inherit_requested")


def read_turn_config(raw, selection, operation_id=None, connection_id=None):
    saved = load_json(raw) if raw is not None else {}
    version = saved.get("v")
    if version == 3:
        sections = saved.pop("sections", None)
        if (not isinstance(sections, dict) or sections.keys() - {"effective", "thread_settings"}
                or not all(isinstance(item, list) and len(item) == 3 and isinstance(item[2], dict)
                           for item in sections.values())):
            raise StateError("Invalid compact Mode B turn configuration")
        native = {"operation_id": operation_id, "connection_id": connection_id}
        for section, (source, observed, values) in sections.items():
            saved[section] = {key: {"source": source, "observed_us": observed, "level": "server_reported",
                                    "native_ref": native, "value": value} for key, value in values.items()}
        saved["v"] = 1
    if version == 2 or version == 3 and saved.pop("inherit_requested", False):
        requested = load_json(selection).get("settings")
        if not isinstance(requested, dict) or "requested" in saved:
            raise StateError("Mode B turn is missing its admitted configuration")
        return {**saved, "v": 1, "requested": requested}
    return saved


def _source_scope(row):
    return {"provider": row["provider"], "connection": row["connection_id"],
            "epoch": row["turn_epoch"], "turn": row["turn_id"]}


def _transcript_answer(row):
    return {"operation_id": row["operation_id"], "turn_id": row["turn_id"], "sha256": row["answer_sha"].hex()}


def _transcript_attribution(row):
    return load_json(row["attribution"])


def _pack_turn_transcript(transcript, row, through):
    if (transcript.get("format"), transcript.get("turn_id"), transcript.get("through_seq")) != (
            "summary-v1", row["turn_id"], through):
        return transcript
    scope = _source_scope(row)
    if any(not isinstance(source, dict) or scope.keys() - source.keys() for source in transcript.get("source_refs", ())):
        return transcript
    packed = {"v": 2}
    for key, default in (("entries", []), ("source_refs", []), ("answer_ref", None), ("answer_attribution", {})):
        if transcript.get(key, default) != default:
            packed[key] = transcript[key]
    omitted = {k: v for k, v in transcript.get("omitted", {}).items() if k != "coverage" and v not in (0, None)}
    if omitted:
        packed["omitted"] = omitted
    for source in packed.get("source_refs", ()):
        for key, value in scope.items():
            if source.get(key) == value:
                del source[key]
    attr = _transcript_attribution(row) if row["answer_sha"] is not None else {}
    if (row["answer_sha"] is not None and attr.get("final") is True and packed.get("answer_attribution") == attr
            and packed.get("answer_ref") == _transcript_answer(row)):
        packed["final"] = True  # The final answer blob and its attribution are immutable.
        del packed["answer_ref"], packed["answer_attribution"]
    for entry in packed.get("entries", ()):
        if entry.get("last_seq") == entry.get("first_seq") and "last_seq" in entry:
            del entry["last_seq"]
        if packed.get("final") and entry.get("answer_ref") == transcript["answer_ref"]:
            entry["answer_ref"] = True
    return packed


def read_turn_transcript(row):
    saved = load_json(row["transcript"])
    if not isinstance(saved, dict):
        raise StateError("Invalid Mode B turn transcript")
    if saved.get("v") != 2:
        return saved
    saved["through_seq"] = row["last_seq"]
    if saved.pop("final", False):
        saved["answer_attribution"] = _transcript_attribution(row)
        if row["answer_sha"] is None or saved["answer_attribution"].get("final") is not True:
            raise StateError("Mode B transcript lost its committed final answer")
        saved["answer_ref"] = _transcript_answer(row)
    for entry in saved.get("entries", ()):
        entry.setdefault("last_seq", entry["first_seq"])
        if entry.get("answer_ref") is True:
            entry["answer_ref"] = saved["answer_ref"]
    scope = _source_scope(row)
    saved["source_refs"] = [scope | item for item in saved.get("source_refs", ())]
    return saved


def _has_zero_write(action: sqlite3.Row) -> bool:
    if action["phase"] != "not_sent" or action["attempt"] < 1 or action["receipt"] is None:
        return False
    receipt = load_json(action["receipt"])
    attempts = receipt.get("attempts") if isinstance(receipt, dict) else None
    if not isinstance(attempts, list) or not attempts or not isinstance(attempts[-1], dict):
        return False
    last = attempts[-1]
    return (last.get("phase") == "not_sent" and last.get("attempt") == action["attempt"]
            and type(last.get("bytes_written")) is int and last["bytes_written"] == 0
            and last.get("zero_effect") is True)


def has_unconfirmed_native_session(row) -> bool:
    if row["session_scope"] is not None:
        return True
    if row["unconfirmed_startup_session"]:
        return True
    startup_session = load_json(row["facts"]).get("startup_native_session")
    return isinstance(startup_session, dict) and startup_session.get("cleanup") != "confirmed"


class ModeBTransaction:
    """A single caller-owned write scope. Command errors abort the whole scope."""

    def __init__(self, state: ModeBState, db: sqlite3.Connection, task: str | Ref | None,
                 epoch: int | None, revision: int | None):
        self._state, self._db, self._scope = state, db, task
        self._epoch, self._revision = epoch, revision
        self._touched: set[int] = set()
        self._fences: set[Lease] = set()
        self._open, self._failed = True, False
        self._audit_cache_size = None
        self._audit_checkpoint = 0

    def _cache_large_audit_rpc(self, rpc):
        if self._audit_cache_size is None and isinstance(rpc, str) and len(rpc) >= 128 * 1024:
            rpc_bytes = len(rpc.encode())
            if rpc_bytes < 512 * 1024:
                return
            # Keep the receipt's pages until publication and commit rather than
            # spilling and reloading the same pages inside the writer fence.
            self._audit_cache_size = self._db.execute("PRAGMA cache_size").fetchone()[0]
            self._db.execute(f"PRAGMA cache_size=-{3 * AUDIT_RPC_LIMIT // 1024}")
            # An oversized receipt can cross the checkpoint threshold on its
            # own. Keep FULL WAL sync, but copy pages back after publication.
            threshold = self._db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
            if threshold and rpc_bytes >= threshold * self._db.execute("PRAGMA page_size").fetchone()[0]:
                self._audit_checkpoint = threshold
                self._db.execute("PRAGMA wal_autocheckpoint=0")

    def _check_task(self, task_id: str) -> None:
        scoped = self._scope.task_id if isinstance(self._scope, Ref) else self._scope
        if scoped is not None and task_id != scoped:
            raise _scope("Command belongs to another task")

    def _task(self, task_id: str) -> sqlite3.Row:
        self._check_task(task_id)
        row = self._db.execute("SELECT * FROM task WHERE task_id=?", (_id(task_id),)).fetchone()
        if row is None:
            raise _scope("Unknown Mode B task")
        return row

    def _resolve(self, ref: Ref, *, turn: bool = False) -> sqlite3.Row:
        self._check_task(ref.task_id)
        if isinstance(self._scope, Ref):
            scope = self._scope
            if ((ref.operation_id, ref.provider) != (scope.operation_id, scope.provider)
                    or scope.turn_id is not None and ref.turn_id != scope.turn_id):
                raise _scope("Command belongs to another operation or turn")
        return _resolve(self._db, ref, turn=turn)

    def _verify_task(self) -> None:
        if self._scope is None:
            return
        row = self._resolve(self._scope) if isinstance(self._scope, Ref) else self._task(self._scope)
        if (self._epoch is not None and row["owner_epoch"] != self._epoch
                or self._revision is not None and row["revision"] != self._revision):
            raise _stale("Task epoch or revision changed")

    def _touch(self, pk: int, task_id: str) -> None:
        self._check_task(task_id)
        self._touched.add(pk)

    def _touch_ref(self, row: sqlite3.Row) -> None:
        self._touch(row["task_pk"], row["task_id"])

    def _advance_revisions(self) -> None:
        for lease in self._fences:
            self._verify_lease(lease)
        for pk in sorted(self._touched):
            _cas(self._db.execute("UPDATE task SET revision=revision+1 WHERE id=?", (pk,)),
                 "Task disappeared during transaction")

    def _fence(self, lease: Lease, kind: LeaseKind, key: str) -> None:
        if lease._registry is not self._state.leases or (lease.kind, lease.key) != (kind, key):
            raise _scope("Lease belongs to another scope or generation")
        self._verify_lease(lease)
        self._fences.add(lease)

    @staticmethod
    def _verify_lease(lease: Lease) -> None:
        try:
            lease.verify()
        except (StateError, OSError) as exc:
            raise _stale("Task or resource lease is no longer current") from exc

    def _require_owner(self, task_id: str, lease: Lease) -> sqlite3.Row:
        task = self._task(task_id)
        self._fence(lease, "task", task_id)
        head = load_json(task["head"])
        if (task["owner_epoch"] < 1 or not lease.owner_id or task["owner_id"] != lease.owner_id
                or head.get("lease") != asdict(lease.identity) or head.get("claim_id") != lease.claim_id):
            raise _stale("Task owner or lease changed")
        return task

    def _clear_pause(self, task_pk: int, reason: str, *, op_pk: int | None = None,
                     request_id: str | None = None) -> bool:
        return self._db.execute("""
            UPDATE capacity SET pause=NULL,resume_reason=?
            WHERE pause IS NOT NULL AND op IN (SELECT id FROM operation WHERE task=? AND (? IS NULL OR id=?))
              AND (? IS NULL OR json_extract(pause,'$.request_id')=?)
        """, (reason, task_pk, op_pk, op_pk, request_id, request_id)).rowcount > 0

    @_command
    def put_meta(self, namespace: str, key: str, value: JSON) -> None:
        if namespace == "generation":
            raise _scope("Generation metadata is reserved for installation and maintenance")
        if namespace in ("caller", "host") and "install_epoch" in value:
            if value["install_epoch"] != self._state.generation.install_epoch:
                raise _stale("Metadata belongs to another installation epoch")
        write_meta(self._db, namespace, key, value)

    @_command
    def delete_meta(self, namespace: str, key: str) -> None:
        if namespace == "generation":
            raise _scope("Generation metadata is reserved for installation and maintenance")
        delete_meta(self._db, namespace, key)

    def _close_task(self, row: sqlite3.Row) -> None:
        self._db.execute("UPDATE task SET head=json_set(head,'$.closed',json('true')) WHERE id=?",
                         (row["task_pk"],))
        self._clear_pause(row["task_pk"], "close")
        self._db.execute("""
            UPDATE subscription SET state='closed' WHERE state<>'closed'
            AND op IN (SELECT id FROM operation WHERE task=?)
        """, (row["task_pk"],))
        self._touch_ref(row)

    @_command
    def close_local(self, ref: Ref, *, invocation_id: str | None = None, provider_unavailable=False) -> bool:
        row = self._resolve(ref)
        if not row["is_current"]:
            raise _scope("Local close requires the current operation")
        if ref.provider in ("grok", "dsh") and not provider_unavailable:
            from chancery.tasks.delegation_state import session_link
            from .modeb_projection import select_operation

            projected = select_operation(self._db, ref.task_id)
            if has_unconfirmed_native_session(projected):
                # Resolve both the startup origin and any subsequent takeover.
                link = session_link(projected)
                if link.close_effect()["archive_native_session"]:
                    label = "Grok" if ref.provider == "grok" else "DSH"
                    raise _scope(f"Native {label} sessions require a confirmed close")
        if load_json(row["head"]).get("closed"):
            return False
        self._close_task(row)
        # A written or uncertain prompt already has an action and keeps its reservation.
        if row["active"] and row["turn_id"] is None:
            self.fail_unarmed_prompt(ref, "task_closed", invocation_id=invocation_id)
        return True

    @_command
    def claim_owner(self, task_id: str, expected_epoch: int, *, lease: Lease,
                    recovering: Ref | None = None) -> Owner:
        task = self._task(task_id)
        self._fence(lease, "task", task_id)
        owner_id = _id(lease.owner_id)
        epoch = _int(expected_epoch) + 1
        head = load_json(task["head"])
        head.update(v=1, lease=asdict(lease.identity), claim_id=lease.claim_id)
        head.pop("recovering", None)
        if recovering is not None:
            op = self._resolve(recovering)
            if recovering.task_id != task_id or not op["is_current"] or not op["active"]:
                raise _stale("Original operation is no longer recoverable")
            head["recovering"] = recovering.operation_id
        _cas(self._db.execute("""
            UPDATE task SET owner_id=?,owner_epoch=?,head=? WHERE id=? AND owner_epoch=?
        """, (owner_id, epoch, _json(head), task["id"], expected_epoch)), "Task owner epoch changed")
        self._clear_pause(task["id"], "owner_changed")
        for action in self._db.execute("SELECT * FROM action WHERE task=? AND phase='attempting'", (task["id"],)):
            receipt = _action_receipt(action, {"basis": "owner_lost", "recorded_us": _now()}, "unknown")
            self._db.execute("UPDATE action SET phase='unknown',receipt=? WHERE id=?", (receipt, action["id"]))
            if action["kind"] == "prompt":
                self._mark_unknown(action["op"])
        self._touch(task["id"], task_id)
        return Owner(task_id, owner_id, epoch, lease.identity, lease.claim_id)

    @_command
    def bind_turn(self, op: Ref, native: NativeBinding, config: JSON, *, lease: Lease | None = None) -> Ref:
        row = self._resolve(op)
        session, native_turn, binding = _native_scopes(op, native)
        config_json = _pack_turn_config(config, row, native.connection_id)
        if row["turn_id"] is not None:
            if (row["native_scope"] != session or not _same_native_binding(row, native, binding)
                    or native.turn_id is not None and native.turn_id != row["turn_id"]
                    or row["native_turn"] is not None and native_turn not in (None, row["native_turn"])):
                raise _conflict("Turn already has a different native binding")
            if row["native_turn"] is None and native_turn is not None:
                try:
                    _cas(self._db.execute("UPDATE turn SET native_turn=? WHERE op=? AND native_turn IS NULL",
                                          (native_turn, row["op_pk"])), "Native turn was already bound")
                except sqlite3.IntegrityError as exc:
                    raise _conflict("Native turn is already bound to another operation") from exc
                self._touch_ref(row)
            return _ref(row)
        if lease is None:
            raise _scope("The initial turn binding requires the active task lease")
        task = self._require_owner(op.task_id, lease)
        if (native.owner_epoch != task["owner_epoch"] or not row["is_current"] or not row["active"]
                or task["session_scope"] not in (None, session)):
            raise _scope("Turn binding does not match the current owner and native session")
        previous = self._db.execute("""
            SELECT max(b.prompt_seq) FROM operation o JOIN turn b ON b.op=o.id WHERE o.task=?
        """, (row["task_pk"],)).fetchone()[0]
        if previous is not None and native.prompt_seq <= previous:
            raise _scope("Session prompt sequence does not advance")
        turn_id = _id(native.turn_id) if native.turn_id is not None else str(uuid4())
        try:
            if task["session_scope"] is None:
                _cas(self._db.execute("UPDATE task SET session_scope=? WHERE id=? AND session_scope IS NULL",
                                      (session, row["task_pk"])), "Task session was already bound")
            self._db.execute("""
                INSERT INTO turn(op,turn_id,connection_id,owner_epoch,native_scope,native_turn,prompt_seq,
                                 binding,config,attribution,progress,transcript)
                VALUES(?,?,?,?,?,?,?,?,?,'{"v":1}','{"v":1}','{"v":1}')
            """, (row["op_pk"], turn_id, native.connection_id, native.owner_epoch, session, native_turn,
                  native.prompt_seq, binding, config_json))
        except sqlite3.IntegrityError as exc:
            raise _conflict("Native session or turn is already bound") from exc
        self._touch_ref(row)
        return Ref(op.task_id, op.operation_id, turn_id, op.provider)

    def _validate_binding(self, row: sqlite3.Row, native: NativeBinding) -> None:
        scope, native_turn, binding = _native_scopes(_ref(row), native)
        if (row["session_scope"] != scope or row["native_scope"] != scope or not _same_native_binding(row, native, binding)
                or row["native_turn"] != native_turn or native.turn_id not in (None, row["turn_id"])):
            raise _scope("Evidence does not match the bound native turn")

    @_command
    def record_turn_summary(self, op: Ref, native: NativeBinding, *, through_seq: int,
                            transcript: JSON, progress: JSON, config: JSON | None = None) -> None:
        row = self._resolve(op, turn=True)
        self._validate_binding(row, native)
        through_seq = _int(through_seq)
        snap = self._db.execute("""
            SELECT b.transcript,b.progress,b.config,b.last_seq,b.attribution,b.turn_id,b.connection_id,
                   b.owner_epoch AS turn_epoch,a.sha AS answer_sha,o.operation_id,o.provider
            FROM turn b JOIN operation o ON o.id=b.op LEFT JOIN answer_blob a ON a.op=b.op WHERE b.op=?
        """, (row["op_pk"],)).fetchone()
        entries = transcript.get("entries", ())
        if not isinstance(entries, (list, tuple)) or len(entries) > 64:
            raise ValueError("Too many turn summary entries")
        logical = load_json(_json(transcript, limit=16_384, fields="v format turn_id answer_attribution entries "
                                  "through_seq omitted source_refs answer_ref"))
        summary = _json(_pack_turn_transcript(logical, snap, through_seq), limit=16_384)
        current = _json(progress, fields="v phase reason stage last_tool plan preview observed_us "
                        "last_durable_seq source activity native_start_evidence unassigned")
        configuration = snap["config"] if config is None else _pack_turn_config(config, row, row["connection_id"])
        if through_seq < snap["last_seq"]:
            raise _stale("Turn summary is behind the durable sequence")
        if (through_seq, summary, current, configuration) == tuple(
                snap[name] for name in ("last_seq", "transcript", "progress", "config")):
            return
        _cas(self._db.execute("""
            UPDATE turn SET transcript=?,progress=?,config=?,last_seq=? WHERE op=? AND last_seq=?
        """, (summary, current, configuration, through_seq, row["op_pk"], snap["last_seq"])),
            "Turn summary changed")
        self._touch_ref(row)

    @_command
    def record_turn_activity(self, op: Ref, native: NativeBinding, evidence: JSON, *, last_tool: JSON | None = None) -> None:
        row = self._resolve(op, turn=True)
        self._validate_binding(row, native)
        if not row["active"] or row["terminal_kind"] is not None:
            return
        patch = {"activity": load_json(_json(evidence, fields="phase seq observed_us running_tools"))}
        if last_tool is not None:
            patch["last_tool"] = load_json(_json(last_tool, fields="tool_id title state"))
        advanced = self._db.execute("""
            UPDATE turn SET progress=json_patch(progress,?)
            WHERE op=? AND owner_epoch=?
              AND coalesce(json_extract(progress,'$.activity.seq'),0)<?
        """, (_json(patch), row["op_pk"], native.owner_epoch, _int(evidence["seq"], 1))).rowcount
        if advanced:
            self._touch_ref(row)

    def _audit_for_action(self, invocation: str, task_id: str, op_pk: int | None, *, prompt=False) -> None:
        call = self._db.execute("""
            SELECT a.op,a.class,a.tool,o.kind FROM call_audit a
            LEFT JOIN operation o ON o.id=a.op WHERE a.invocation_id=?
        """, (_id(invocation),)).fetchone()
        accepted_prompt = (prompt and call is not None and call["class"] == "failure"
                           and call["tool"] == call["kind"] and call["tool"] in ("dispatch", "followup"))
        if call is None or call["op"] != op_pk or (call["class"] != "mutation" and not accepted_prompt):
            raise _scope(f"Action audit does not belong to task {task_id}")

    def _begin_action(
        self, target: Ref | str, kind: ActionKind, scope: str, fingerprint: str | bytes, *,
        lease: Lease, intent: JSON, invocation_id: str | None, interaction: sqlite3.Row | None = None,
    ) -> Action:
        if kind not in _ACTIONS:
            raise ValueError("Invalid action kind")
        row = self._resolve(target) if isinstance(target, Ref) else None
        if row is None and kind not in ("attach", "retire", "callback_error"):
            raise _scope("Action requires an operation")
        task_id = target.task_id if isinstance(target, Ref) else target
        task = self._require_owner(task_id, lease)
        op_pk = row["op_pk"] if row else None
        scope = _id(scope)
        scope_key = f"prompt:{op_pk}" if kind == "prompt" else f"{kind}:{dump_json((task_id, target.operation_id if row else None, scope))}"
        if kind == "steer":
            scope_key = steer_scope(scope)
        fp = _digest(fingerprint)
        arguments = load_json(_json(intent, fields="command payload_sha256 native_rpc_id native_turn_id "
                                    "client_user_message_id source_ref parameters reason field value request_id review "
                                    "reply_sha256 expected_native_turn"))
        if arguments.get("payload_sha256") == fp.hex():
            del arguments["payload_sha256"]
        existing = self._db.execute("SELECT * FROM action WHERE scope_key=?", (scope_key,)).fetchone()
        request_pk = interaction["id"] if interaction is not None else None
        actual_ref = _ref(row) if row else None
        if existing is not None:
            saved = load_json(existing["intent"])
            if saved["arguments"].get("payload_sha256") == fp.hex():
                del saved["arguments"]["payload_sha256"]
            if (existing["fingerprint"] != fp or existing["task"] != task["id"] or existing["op"] != op_pk
                    or existing["interaction"] != request_pk or existing["kind"] != kind
                    or saved["scope"] != scope or saved["arguments"] != arguments):
                raise _conflict("Action scope already records different parameters")
            epoch = existing["epoch"]
            first_intent = existing["phase"] == "intent" and existing["attempt"] == 0
            if epoch != task["owner_epoch"] and (first_intent or _has_zero_write(existing)):
                # The new owner explicitly revalidates the safe intent. Its
                # original parameters and previous receipts are immutable.
                _cas(self._db.execute("""
                    UPDATE action SET epoch=? WHERE id=? AND epoch=? AND phase=? AND attempt=?
                """, (task["owner_epoch"], existing["id"], epoch, existing["phase"], existing["attempt"])),
                    "Action changed during owner revalidation")
                epoch = task["owner_epoch"]
                self._touch(task["id"], task_id)
            return _action(existing, actual_ref, task_id, epoch=epoch)
        if row is not None and not row["is_current"] and kind not in ("retire", "callback_error"):
            raise _scope("Action cannot send for a historical operation")
        if kind == "prompt" and row is not None and not row["active"]:
            raise _scope("Prompt operation no longer holds capacity")
        if invocation_id is None and kind not in ("attach", "configure"):
            invocation_id = str(uuid4())
            self.insert_call_audit(AuditCall(invocation_id, lease.owner_id, kind, ref=actual_ref,
                                             provider=task["provider"], input_sha=fp))
        payload = {"v": 1, "scope": scope, "arguments": arguments}
        if invocation_id is not None:
            self._audit_for_action(invocation_id, task_id, op_pk, prompt=kind == "prompt")
            payload["invocation_id"] = invocation_id
        saved = self._db.execute("""
            INSERT INTO action(action_id,task,op,interaction,kind,scope_key,fingerprint,phase,attempt,epoch,intent)
            VALUES(?,?,?,?,?,?,?,'intent',0,?,?) RETURNING *
        """, (str(uuid4()), task["id"], op_pk, request_pk, kind, scope_key, fp, task["owner_epoch"],
              _json(payload))).fetchone()
        self._touch(task["id"], task_id)
        return _action(saved, actual_ref, task_id)

    @_command
    def begin_action(self, target: Ref | str, kind: ActionKind, scope: str, fingerprint: str | bytes, *,
                     lease: Lease, intent: JSON, invocation_id: str | None = None) -> Action:
        if kind == "reply":
            raise _scope("Use begin_reply to bind and check the permission review")
        return self._begin_action(target, kind, scope, fingerprint, lease=lease, intent=intent,
                                  invocation_id=invocation_id)

    def _action_row(self, action: Action) -> sqlite3.Row:
        task = self._task(action.task_id)
        op = self._resolve(action.ref) if action.ref is not None else None
        row = self._db.execute("SELECT * FROM action WHERE action_id=?", (_id(action.action_id),)).fetchone()
        if (row is None or row["task"] != task["id"] or row["op"] != (op["op_pk"] if op else None)
                or (row["kind"], row["scope_key"]) != (action.kind, action.scope)):
            raise _scope("Action belongs to another task, operation or scope")
        return row

    def _check_send(self, task: sqlite3.Row, action: sqlite3.Row, ref: Ref | None) -> None:
        kind = action["kind"]
        # A local close still allows stopping the original live operation.
        if (kind not in ("close", "retire") and not (kind == "cancel" and task["provider"] != "dsh")
                and _closed_task(self._db, task)):
            raise _stale("Task has a close barrier")
        op = self._resolve(ref) if ref is not None else None
        if op is not None:
            if not op["is_current"] and kind not in ("retire", "callback_error"):
                raise _stale("Operation is no longer current")
            if kind in ("prompt", "reply", "steer", "cancel") and not op["active"]:
                raise _stale("Operation no longer holds execution")
        if kind == "reply":
            if op is None:
                raise _scope("Reply requires its original operation")
            self._check_reply(action, op)

    @_command
    def recheck_armed(self, action: Action, *, lease: Lease) -> None:
        task = self._require_owner(action.task_id, lease)
        row = self._action_row(action)
        if (row["phase"], row["attempt"], row["epoch"]) != ("attempting", action.attempt, action.epoch):
            raise _stale("Armed action changed before its first byte")
        self._check_send(task, row, action.ref)

    @_command
    def arm(self, action: Action, *, lease: Lease, attempt: int | None = None) -> ArmResult:
        """After commit, may_send authorizes only this newly armed attempt."""
        task = self._require_owner(action.task_id, lease)
        row = self._action_row(action)
        current = _action(row, action.ref, action.task_id)
        number = (1 if row["attempt"] == 0 else row["attempt"]) if attempt is None else _int(attempt, 1)
        if number <= row["attempt"]:
            return ArmResult(current, False)
        if action.epoch != row["epoch"] or row["epoch"] != task["owner_epoch"]:
            raise _stale("Action was prepared by an older owner epoch")
        if action.attempt != row["attempt"] or number != row["attempt"] + 1:
            raise _stale("Action attempt has changed")
        first_intent = row["phase"] == "intent" and row["attempt"] == 0
        if not first_intent and not _has_zero_write(row):
            raise _conflict("Action can only retry after proof of zero effect")
        self._check_send(task, row, action.ref)
        if first_intent and row["kind"] == "close":
            self._close_task(self._resolve(action.ref))
        if row["kind"] in ("reply", "cancel", "close", "steer"):
            self._clear_pause(row["task"], row["kind"], op_pk=row["op"])
        if row["kind"] == "reply":
            if number > 1:
                self._db.execute("""
                    INSERT INTO interaction(op,request_id,part,part_key,seq,generation,parent,conn,body,sha,binding)
                    SELECT op,request_id,part,?,seq,generation,parent,conn,body,sha,binding FROM interaction
                    WHERE parent=? AND part='reply' AND part_key=?
                """, (f"{action.action_id}:{number}", row["interaction"], f"{action.action_id}:1"))
        receipt = _action_receipt(row, {"recorded_us": _now(), "epoch": task["owner_epoch"]},
                                  "attempting", attempt=number)
        _cas(self._db.execute("""
            UPDATE action SET phase='attempting',attempt=?,epoch=?,receipt=?
            WHERE id=? AND phase=? AND attempt=?
        """, (number, task["owner_epoch"], receipt, row["id"], row["phase"], row["attempt"])),
            "Action changed before first-write barrier")
        self._touch(task["id"], action.task_id)
        return ArmResult(Action(action.action_id, action.ref, action.task_id, action.kind, action.scope,
                                "attempting", number, task["owner_epoch"]), True)

    def _mark_unknown(self, op: int) -> None:
        self._db.execute("""
            UPDATE capacity SET state='held_unknown',pause=NULL,resume_reason='send_unknown'
            WHERE op=? AND state='held'
        """, (op,))
        from chancery.usage.cash_reservations import mark_cash_unresolved_for_op
        from chancery.usage.reservations import mark_unresolved_for_op

        mark_cash_unresolved_for_op(self, op)
        mark_unresolved_for_op(self, op)

    @_command
    def record_write(self, action: Action, evidence: WriteEvidence, *, lease: Lease) -> Action:
        return self._record_write(action, evidence, lease=lease)

    def _record_write(self, action: Action, evidence: WriteEvidence, *, lease: Lease, history=False) -> Action:
        task = self._require_owner(action.task_id, lease)
        row = self._action_row(action)
        historical_steer = (history and row["kind"] == "steer" and evidence.phase == "confirmed"
                            and evidence.basis == "steer_in_turn" and evidence.source_sha256 is not None
                            and row["epoch"] < task["owner_epoch"])
        if ((action.attempt, action.epoch) != (row["attempt"], row["epoch"])
                or row["epoch"] != task["owner_epoch"] and not historical_steer):
            raise _stale("Receipt belongs to another action attempt or owner")
        phase, written = evidence.phase, evidence.bytes_written
        # Sending a process signal has no corresponding native frame or byte count.
        signal_sent = row["kind"] == "cancel" and evidence.basis == "original_process_signal" and written is None
        if written is not None:
            _int(written)
        if (phase not in ("not_sent", "sent", "confirmed", "unknown")
                or phase == "not_sent" and (written != 0 or evidence.zero_effect is not True)
                or phase != "not_sent" and evidence.zero_effect
                or phase == "sent" and not written and not signal_sent
                or phase == "confirmed" and evidence.native_confirmed is not True
                or phase != "confirmed" and evidence.native_confirmed):
            raise ValueError("Action receipt lacks evidence for its write phase")
        payload = {
            "bytes_written": written, "basis": _id(evidence.basis), "zero_effect": evidence.zero_effect,
            "native_confirmed": evidence.native_confirmed,
            "native_id": None if evidence.native_id is None else _native_id(evidence.native_id),
        }
        if evidence.source_sha256 is not None:
            payload["source_sha256"] = _digest(evidence.source_sha256).hex()
        if evidence.session_cleanup is not None:
            if (row["kind"] != "close" or action.ref is None or action.ref.provider != "grok"
                    or evidence.session_cleanup not in ("deleted", "unconfirmed")):
                raise ValueError("Invalid Grok session cleanup evidence")
            payload["session_cleanup"] = evidence.session_cleanup
        if evidence.native_error is not None:
            if row["kind"] != "close" or evidence.basis != "native_rpc_error" or evidence.source_sha256 is None:
                raise ValueError("Native error evidence requires the bound close response")
            payload["raw_error"] = evidence.native_error
        history = action_attempts(row["receipt"]) if row["receipt"] else []
        if row["phase"] == phase and history and all(history[-1].get(k) == v for k, v in payload.items()):
            return _action(row, action.ref, action.task_id)
        steer_witness = (row["kind"] == "steer" and row["phase"] == phase == "confirmed"
                         and history and history[-1]["basis"] in ("steer_accepted", "steer_rejected")
                         and evidence.basis == "steer_in_turn" and evidence.source_sha256 is not None)
        if steer_witness:
            payload["steer_reply"] = {key: history[-1][key] for key in ("basis", "source_sha256")
                                      if key in history[-1]}
        close_witness = (row["kind"] == "close" and row["phase"] == phase == "sent"
                         and history and history[-1]["basis"] == "native_transport"
                         and evidence.basis in ("native_rpc_error", "native_rpc_timeout", "native_connection_lost",
                                                "native_close_unconfirmed")
                         and evidence.native_id == history[-1]["native_id"])
        if (not (steer_witness or close_witness) and row["phase"] != "attempting"
                and (row["phase"], phase) not in {("sent", "confirmed"), ("unknown", "confirmed"),
                                                  ("unknown", "not_sent")}):
            raise _conflict("Invalid action receipt transition")
        if history:
            previous_written = history[-1].get("bytes_written")
            if previous_written and (written is None or written < previous_written):
                raise _conflict("Action receipt cannot remove evidence of written bytes")
        if row["kind"] == "prompt" and phase in ("not_sent", "confirmed"):
            self._db.execute("""
                UPDATE capacity SET state='held',pause=NULL,resume_reason=?
                WHERE op=? AND state='held_unknown'
            """, ("write_reconciled", row["op"]))
            if phase == "confirmed":
                from chancery.usage.cash_reservations import restore_cash_live_for_op

                restore_cash_live_for_op(self, row["op"])
        if phase == "unknown":
            if row["kind"] == "prompt":
                self._mark_unknown(row["op"])
            else:
                self._clear_pause(task["id"], "send_unknown", op_pk=row["op"])
        payload["recorded_us"] = _now() if evidence.recorded_us is None else _int(evidence.recorded_us)
        receipt = _action_receipt(row, payload, phase)
        _cas(self._db.execute("UPDATE action SET phase=?,receipt=? WHERE id=? AND phase=? AND attempt=?",
                              (phase, receipt, row["id"], row["phase"], row["attempt"])), "Action changed")
        if row["kind"] == "close" and phase == "confirmed":
            self._close_task(self._resolve(action.ref))
        saved = Action(action.action_id, action.ref, action.task_id, action.kind, action.scope,
                       phase, action.attempt, action.epoch)
        if row["kind"] == "reply" and phase == "sent":
            args = load_json(row["intent"])["arguments"]
            if action.ref.provider == "codex":
                _, request = self._request(action.ref, args["request_id"])
                proof = load_json(request["binding"]).get("native_resolution_sha256")
                if request["state"] == "resolved" and proof and payload["native_id"] == load_json(request["rpc"]):
                    return self._confirm_codex_reply(saved, written, request, proof, lease)
            else:
                self.resolve_interaction(action.ref, args["request_id"], args["review"]["generation"],
                                         state="resolved", reason="native_reply_written", lease=lease)
        self._touch(task["id"], action.task_id)
        return saved

    def _confirm_codex_reply(self, action, written, request, source_sha256, lease):
        return self.record_write(action, WriteEvidence(
            "confirmed", written, "native_request_resolved", load_json(request["rpc"]),
            native_confirmed=True, source_sha256=source_sha256,
        ), lease=lease)

    @_command
    def arm_process_stop(self, ref: Ref, action_id: str, *, lease: Lease) -> Action:
        # A previous owner sent the native cancel. A verified orphan process
        # stop is a distinct effect and must never resend that native RPC.
        task = self._require_owner(ref.task_id, lease)
        row = self._db.execute("SELECT * FROM action WHERE action_id=?", (action_id,)).fetchone()
        original = self._resolve(ref, turn=True)
        if (not row or row["op"] != original["op_pk"] or row["task"] != task["id"]
                or row["kind"] != "cancel" or row["phase"] != "sent" or row["epoch"] >= task["owner_epoch"]
                or action_attempts(row["receipt"])[-1]["basis"] == "original_process_signal"):
            raise _conflict("No original native cancellation to reconcile")
        self._check_send(task, row, ref)
        receipt = _action_receipt(row, {"epoch": task["owner_epoch"], "recorded_us": _now(),
                                        "basis": "original_process_stop_armed"}, "attempting", attempt=row["attempt"] + 1)
        _cas(self._db.execute("""
            UPDATE action SET epoch=?,attempt=attempt+1,phase='attempting',receipt=? WHERE id=? AND phase='sent'
        """, (task["owner_epoch"], receipt, row["id"])), "Original cancellation changed")
        saved = self._db.execute("SELECT * FROM action WHERE id=?", (row["id"],)).fetchone()
        self._touch_ref(original)
        return _action(saved, ref, ref.task_id)

    @_command
    def confirm_codex_cancel(self, op: Ref, *, lease: Lease) -> Action | None:
        row = self._resolve(op, turn=True)
        owner = self._require_owner(op.task_id, lease)
        basis = load_json(row["terminal_basis"] or "{}")
        if (op.provider != "codex" or row["turn_epoch"] != owner["owner_epoch"] or row["terminal_kind"] != "cancelled"
                or basis.get("event") != "turn/completed" or basis.get("native_state") != "interrupted"
                or not basis.get("sha256")):
            return None
        action = self._db.execute("""
            SELECT * FROM action WHERE op=? AND kind='cancel' AND phase='sent' AND epoch=?
              AND json_extract(intent,'$.arguments.command')='turn/interrupt'
        """, (row["op_pk"], row["turn_epoch"])).fetchone()
        if action is None:
            return None
        written = action_attempts(action["receipt"])[-1]
        return self.record_write(_action(action, op, op.task_id), WriteEvidence(
            "confirmed", written["bytes_written"], "native_prompt_cancelled", written["native_id"],
            native_confirmed=True, source_sha256=basis["sha256"],
        ), lease=lease)

    @_command
    def confirm_codex_steer_reply(self, op: Ref, native: NativeBinding, rpc: NativeID, basis: str,
                                 source_sha256: str, *, lease: Lease) -> Action | None:
        row = self._resolve(op, turn=True)
        self._validate_binding(row, native)
        if op.provider != "codex" or basis not in ("steer_accepted", "steer_rejected"):
            raise _scope("Steering reply is outside the original Codex operation")
        action = self._db.execute("""
            SELECT * FROM action WHERE op=? AND kind='steer' AND phase IN ('sent','confirmed') AND epoch=?
              AND json_extract(intent,'$.arguments.native_rpc_id')=?
              AND json_extract(intent,'$.arguments.expected_native_turn')=?
        """, (row["op_pk"], native.owner_epoch, _native_id(rpc), native.native_turn_id)).fetchone()
        if action is None:
            return None
        written = action_attempts(action["receipt"])[-1]
        args = load_json(action["intent"])["arguments"]
        if dump_json(args["native_rpc_id"]) != dump_json(rpc):
            raise _scope("Steering reply has a different native RPC identity")
        if action["phase"] == "confirmed":
            if self._require_owner(op.task_id, lease)["owner_epoch"] != action["epoch"]:
                raise _stale("Steering reply belongs to a previous owner")
            if written["basis"] != "steer_in_turn" or "steer_reply" in written:
                return None
            reply = {"basis": basis, "source_sha256": _digest(source_sha256).hex()}
            receipt = _action_receipt(action, written | {"steer_reply": reply}, "confirmed")
            _cas(self._db.execute("UPDATE action SET receipt=? WHERE id=? AND receipt=?",
                                  (receipt, action["id"], action["receipt"])), "Steering receipt changed")
            self._touch_ref(row)
            return _action(action, op, op.task_id)
        if dump_json(written["native_id"]) != dump_json(rpc):
            raise _scope("Steering receipt does not match the original native RPC")
        return self.record_write(_action(action, op, op.task_id), WriteEvidence(
            "confirmed", written["bytes_written"], basis, native.native_turn_id,
            native_confirmed=True, source_sha256=source_sha256,
        ), lease=lease)

    @_command
    def record_steer_item(self, ref: Ref, native: NativeBinding, client_id: str, item_id: str, source_sha256: str,
                          *, lease: Lease, history=False) -> Action | None:
        turn = self._resolve(ref, turn=True)
        self._validate_binding(turn, native)
        matches = [row for row in steer_actions(self._db, ref.turn_id)
                   if row["client_id"] == client_id and row["epoch"] == native.owner_epoch
                   and load_json(row["intent"])["arguments"]["expected_native_turn"] == native.native_turn_id]
        if len(matches) != 1:
            return None
        row, = matches
        previous = action_attempts(row["receipt"])[-1]
        if row["phase"] == "confirmed" and previous["basis"] not in ("steer_accepted", "steer_rejected"):
            return None
        return self._record_write(_action(row, ref, ref.task_id), WriteEvidence(
            "confirmed", previous.get("bytes_written"), "steer_in_turn", item_id,
            native_confirmed=True, source_sha256=source_sha256,
        ), lease=lease, history=history)

    @_command
    def release_capacity(self, op: Ref, *, basis: Literal["native_terminal", "not_sent"],
                         recorded_us: int | None = None) -> bool:
        row = self._resolve(op)
        return self._release_capacity(row, basis, _now() if recorded_us is None else _int(recorded_us))

    @_command
    def fail_unarmed_prompt(self, op: Ref, reason: str, *, lease: Lease | None = None,
                            invocation_id: str | None = None, detail: JSON | None = None) -> bool:
        """Finish an admission whose controller never armed a prompt write."""
        row = self._resolve(op)
        if lease is not None:
            self._require_owner(op.task_id, lease)
        elif row["turn_id"] is not None:
            raise _scope("A bound startup failure needs its original owner lease")
        scope = f"prompt:{row['op_pk']}"
        if (not row["active"] or not row["is_current"] or self._db.execute(
                "SELECT 1 FROM action WHERE scope_key=?", (scope,)).fetchone()):
            return False
        reason, epoch = _id(reason), max(1, row["owner_epoch"])
        intent = {"v": 1, "scope": "prompt", "arguments": {"reason": reason}}
        if invocation_id is not None:
            self._audit_for_action(invocation_id, op.task_id, row["op_pk"], prompt=True)
            intent["invocation_id"] = invocation_id
        now = _now()
        receipt = {"v": 3, "attempts": [{"attempt": 1, "phase": "not_sent", "epoch": epoch,
                   "basis": reason, "recorded_us": now, "bytes_written": 0, "zero_effect": True,
                   "native_confirmed": False, "native_id": None}]}
        self._db.execute("""
            INSERT INTO action(action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent,receipt)
            VALUES(?,?,?,'prompt',?,?,'not_sent',1,?,?,?)
        """, (str(uuid4()), row["task_pk"], row["op_pk"], scope,
              sha256(f"{op.operation_id}:no_native_prompt".encode()).digest(), epoch, _json(intent), _json(receipt)))
        self._release_capacity(row, "not_sent", now)
        self.record_outcome(op, "failed", {**(detail or {}), "source": "startup", "reason": reason})
        self._state.notification_store.publish_event(self, op, "start_failed", "prompt_not_sent", {
            "state": "failed", "reason": reason, "write_status": "not_written",
            "source_ref": {"source": "startup", "reason": reason},
        }, recorded_us=now)
        return True

    def _release_capacity(self, row: sqlite3.Row, basis: str, timestamp: int) -> bool:
        if basis == "native_terminal" and row["terminal_kind"] is not None:
            proof = {"v": 1, "turn_id": row["turn_id"], "kind": row["terminal_kind"]}
        elif basis == "not_sent":
            prompt = self._db.execute(
                "SELECT * FROM action WHERE op=? AND task=? AND kind='prompt'", (row["op_pk"], row["task_pk"]),
            ).fetchone()
            if prompt is None or not _has_zero_write(prompt):
                raise _scope("Capacity release needs durable zero-effect prompt proof")
            proof = {"v": 1, "action_id": prompt["action_id"], "attempt": prompt["attempt"]}
        else:
            raise _scope("Capacity release needs terminal proof or a definitely unsent prompt")
        released = self._commit_capacity_release(row, basis, proof, timestamp, reason=basis)
        if released:
            from chancery.usage.cash_reservations import release_cash_for_op

            release_cash_for_op(self, row["op_pk"], force_not_sent=(basis == "not_sent"), now_us=timestamp)
            if basis == "not_sent":
                from chancery.usage.reservations import release_for_op

                release_for_op(self, row["op_pk"], verified_settled=True, now_us=timestamp)
        return released

    @_command
    def record_writer_exit(self, op: Ref, native: NativeBinding, *, lease: Lease) -> bool:
        """Release an orphaned AGY writer without asserting a native prompt terminal."""
        from chancery.native.process import writer_needs_exit_census

        row = self._resolve(op, turn=True)
        self._fence(lease, "task", op.task_id)
        self._validate_binding(row, native)
        if not row["active"]:
            return False
        if (op.provider != "agy" or not row["is_current"] or row["terminal_kind"] is not None
                or not writer_needs_exit_census(native.writer_process_identity) or not self._db.execute("""
                    SELECT 1 FROM action WHERE op=? AND kind='prompt' AND phase IN ('sent','confirmed')
                """, (row["op_pk"],)).fetchone()):
            raise _scope("Writer exit needs the current original AGY writer and a durable prompt write")
        now, reason = _now(), "original_native_process_exited"
        evidence = {"source": "process", "reason": reason, "source_ref": {"connection_id": native.connection_id}}
        exit_basis = {**evidence, "observed_us": now, "owner_epoch": native.owner_epoch}
        proof = {"v": 1, "binding": asdict(op), "writer_exit_basis": exit_basis,
                 "writer_process_identity": native.writer_process_identity}
        if not self._commit_capacity_release(row, "native_terminal", proof, now, reason=reason):
            return False
        self._db.execute("""
            UPDATE interaction SET state='unobservable'
            WHERE op=? AND part='request' AND state IN ('pending','open','needs_interaction')
        """, (row["op_pk"],))
        self.record_outcome(op, "unknown", evidence)
        if not self.has_turn_usage(op):
            from chancery.state.modeb_usage import pending_usage, usage_stream

            self.apply_usage(pending_usage(
                op, usage_stream(op.provider, native.home, native.session_id),
                state="unknown", reason=reason,
            ))
        from chancery.usage.cash_reservations import release_cash_for_op

        release_cash_for_op(self, row["op_pk"], force_not_sent=False, now_us=now)
        self._state.notification_store.publish_event(self, op, "observation_ended", "writer-exit", {
            "state": "interrupted", "reason": reason, "write_status": "written", "source_ref": exit_basis,
        }, recorded_us=now)
        return True

    def _commit_capacity_release(self, row, basis, proof, timestamp, *, reason):
        current = self._db.execute("SELECT state,basis FROM capacity WHERE op=?", (row["op_pk"],)).fetchone()
        if current is None:
            raise _scope("Operation has no capacity reservation")
        if current["state"] == "released":
            if current["basis"] != basis:
                raise _conflict("Operation already has a different release basis")
            return False
        _cas(self._db.execute("""
            UPDATE capacity SET state='released',released_us=?,basis=?,proof=?,pause=NULL,resume_reason=?
            WHERE op=? AND state<>'released'
        """, (timestamp, basis, _json(proof), reason, row["op_pk"])), "Capacity changed")
        _cas(self._db.execute("UPDATE operation SET active=0 WHERE id=? AND active=1", (row["op_pk"],)),
             "Operation no longer holds capacity")
        self._touch_ref(row)
        return True

    def _request(self, op: Ref, request_id: str) -> tuple[sqlite3.Row, sqlite3.Row]:
        row = self._resolve(op, turn=True)
        request = self._db.execute("SELECT * FROM interaction WHERE request_id=? AND part='request'",
                                   (_id(request_id),)).fetchone()
        if request is None or request["op"] != row["op_pk"] or request["conn"] != row["connection_id"]:
            raise _scope("Interaction belongs to another turn or connection")
        return row, request

    def _frontier(self, request: sqlite3.Row) -> int:
        seq = self._db.execute("SELECT max(seq) FROM interaction WHERE parent=? AND part='update'",
                               (request["id"],)).fetchone()[0]
        return max(request["seq"], seq or 0)

    @_command
    def resolve_interaction(self, op: Ref, request_id: str, generation: int, *,
                            state: Literal["resolved", "unobservable"], reason: str, lease: Lease,
                            source_sha256: str | None = None) -> bool:
        row, request = self._request(op, request_id)
        owner = self._require_owner(op.task_id, lease)
        if row["turn_epoch"] != owner["owner_epoch"] or request["generation"] != _int(generation, 1):
            raise _stale("Interaction no longer belongs to its original owner or generation")
        if state not in ("resolved", "unobservable"):
            raise ValueError("Invalid interaction resolution")
        if request["state"] not in _REQUEST_PENDING:
            return False
        native_closure = (op.provider == "codex" and state == "resolved" and reason == "native_request_resolved"
                          and source_sha256 is not None)
        binding = request["binding"]
        if native_closure:
            binding = _json(load_json(binding) | {"native_resolution_sha256": _digest(source_sha256).hex()})
        _cas(self._db.execute("UPDATE interaction SET state=?,binding=? WHERE id=? AND state=?",
                              (state, binding, request["id"], request["state"])), "Interaction state changed")
        if native_closure:
            reply = self._db.execute("""
                SELECT * FROM action WHERE op=? AND interaction=? AND kind='reply' AND phase='sent'
            """, (row["op_pk"], request["id"])).fetchone()
            if reply is not None:
                sent = action_attempts(reply["receipt"])[-1]
                if sent["native_id"] == load_json(request["rpc"]):
                    self._confirm_codex_reply(_action(reply, op, op.task_id), sent["bytes_written"], request,
                                              source_sha256, lease)
        self._clear_pause(row["task_pk"], _id(reason), op_pk=row["op_pk"], request_id=request_id)
        self._touch_ref(row)
        return True

    def _verify_permission_source(self, row: sqlite3.Row, request: sqlite3.Row,
                                  raw: bytes, latest_frontier: int) -> None:
        from chancery.permissions.source import frontier, no_duplicate_json, source_text, validate_document

        try:
            doc = validate_document(no_duplicate_json(_wire_bytes(raw).decode("utf-8")))
        except (ValueError, RecursionError) as exc:
            raise _scope("Invalid original permission snapshot") from exc
        ref, bound = _ref(row), doc["binding"]
        original = _permission_frame(request["body"], callback_provider=ref.provider)
        metadata = load_json(request["binding"])
        native = read_turn_binding(row)
        if ((bound["task_id"], bound["operation_id"], bound["turn_id"], bound["connection_id"], bound["request_id"])
                != (ref.task_id, ref.operation_id, ref.turn_id, row["connection_id"], request["request_id"])
                or bound["session_id"] != native["session_id"]
                or dump_json(bound["native_request_id"]) != request["rpc"]
                or doc["request"]["method"] != request["method"]
                or doc["request"]["observed_sequence"] != request["seq"]
                or original.get("method") != request["method"]
                or not _rpc_matches(original, request["rpc"])
                or source_text(doc["request"]["params"]) != source_text(original.get("params"))
                or (metadata.get("tool_call_id") not in (None, bound["tool_call_id"]))
                or (metadata.get("native_record_ref") not in (None, bound["request_native_record_ref"]))
                or ("scope_native_record_ref" in doc and doc["scope_native_record_ref"]["owner_epoch"] != row["turn_epoch"])
                or sha256(request["body"]).digest() != request["sha"]
                or frontier(doc) != latest_frontier):
            raise _scope("Permission snapshot does not match its indexed original request")
        updates = self._db.execute("""
            SELECT * FROM interaction WHERE parent=? AND part='update' ORDER BY seq,id
        """, (request["id"],)).fetchall()
        if [update["seq"] for update in updates] != [item["observed_sequence"] for item in doc["updates"]]:
            raise _stale("Permission snapshot no longer covers the indexed update range")
        for update, item in zip(updates, doc["updates"], strict=True):
            message = _permission_frame(update["body"])
            params = message.get("params")
            metadata = load_json(update["binding"])
            if ((update["op"], update["request_id"], update["conn"]) != (
                    request["op"], request["request_id"], request["conn"])
                    or message.get("method") != "session/update" or "id" in message or not isinstance(params, dict)
                    or params.get("sessionId") != native["session_id"]
                    or source_text(params.get("update")) != source_text(item["data"])
                    or (metadata.get("native_record_ref") not in (None, item["native_record_ref"]))
                    or sha256(update["body"]).digest() != update["sha"]):
                raise _scope("Permission snapshot does not match its indexed original update")

    @_command
    def record_interaction(
        self, op: Ref, *, part: Literal["request", "update"], body: bytes, seq: int, generation: int,
        conn: str, request_id: str | None = None, part_key: str = "0",
        method: str | None = None, rpc: NativeID | None = None, state: str = "pending", binding: JSON | None = None,
    ) -> InteractionRecord:
        row = self._resolve(op, turn=True)
        if conn != row["connection_id"]:
            raise _scope("Interaction connection differs from its turn")
        _int(seq)
        _int(generation, 1)
        sha = sha256(_wire_bytes(body)).digest()
        packed = _json(dict(binding or {}) | {"v": 1}, fields="v kind tool_call_id native_record_ref "
                       "origin evidence_complete options source_ref")
        if part == "request":
            if part_key != "0" or not method or rpc is None:
                raise ValueError("A native request requires method and typed RPC ID")
            rpc_json = dump_json(_native_id(rpc))
            existing = self._db.execute("""
                SELECT * FROM interaction WHERE conn=? AND method=? AND rpc=? AND part='request'
            """, (conn, _id(method), rpc_json)).fetchone()
            if existing is not None:
                if existing["op"] != row["op_pk"] or request_id not in (None, existing["request_id"]):
                    raise _conflict("Native request identity belongs to another turn or request")
                _same_payload(existing, {"body": body, "sha": sha}, "Native request has different original bytes")
                return _interaction_record(op, existing)
            request_id = request_id or str(uuid4())
            if not _PATH_ID.fullmatch(request_id):
                raise ValueError("Invalid permission request ID")
            parent = None
        elif part == "update" and request_id is not None:
            _, request = self._request(op, request_id)
            if generation != request["generation"]:
                raise _stale("Interaction generation changed")
            if seq == request["seq"] or not part_key or part_key == "0":
                raise _scope("Interaction update must have its own native sequence and key")
            existing = self._db.execute("""
                SELECT * FROM interaction WHERE request_id=? AND part='update' AND (part_key=? OR seq=?)
            """, (request_id, part_key, seq)).fetchone()
            if existing is not None:
                _same_payload(existing, {"body": body, "seq": seq, "part_key": part_key, "binding": packed},
                              "Native interaction update has different original bytes or scope")
                return _interaction_record(op, existing)
            parent, state, method, rpc_json = request["id"], None, None, None
        else:
            raise ValueError("Invalid original interaction part")
        try:
            saved = self._db.execute("""
                INSERT INTO interaction(op,request_id,part,part_key,seq,generation,parent,state,method,rpc,
                                        conn,body,sha,binding)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) RETURNING *
            """, (row["op_pk"], request_id, part, _id(part_key), seq, generation, parent, state, method,
                  rpc_json, conn, body, sha, packed)).fetchone()
        except sqlite3.IntegrityError as exc:
            raise _conflict("Interaction identity already exists") from exc
        self._touch_ref(row)
        return _interaction_record(op, saved)

    @_command
    def freeze_review(self, op: Ref, request_id: str, source: bytes | JSON, *,
                      generation: int, latest_frontier: int, defer_file_error=False) -> Review | None:
        from chancery.permissions.source import source_text

        row, request = self._request(op, request_id)
        if (request["generation"] != _int(generation, 1) or self._frontier(request) != _int(latest_frontier)
                or request["state"] not in _REQUEST_PENDING):
            raise _stale("Review request generation or received frontier changed")
        raw = source if isinstance(source, bytes) else (source_text(dict(source)) + "\n").encode("utf-8")
        self._verify_permission_source(row, request, raw, latest_frontier)
        source_sha = sha256(raw).hexdigest()
        review_sha = sha256(dump_json((op.task_id, op.operation_id, op.turn_id, request_id, source_sha,
                                       generation, latest_frontier)).encode()).hexdigest()
        relative = f"permissions/{request_id}/{source_sha}.json"
        try:
            _retain_snapshot(self._state.store, request_id, source_sha, raw)
        except OSError:
            # Keep the authenticated request and update bytes. Without a fixed
            # snapshot no review or reply capability can be issued yet.
            if defer_file_error:
                return None
            raise
        existing = self._db.execute("""
            SELECT * FROM interaction WHERE request_id=? AND part='snapshot' AND part_key=?
        """, (request_id, source_sha)).fetchone()
        packed = _json({"v": 1, "review_sha": review_sha, "latest_frontier": latest_frontier})
        if existing is not None:
            _same_payload(existing, {
                "generation": generation, "seq": latest_frontier, "binding": packed, "op": row["op_pk"],
                "parent": request["id"], "conn": row["connection_id"], "file_rel": relative, "sha": _digest(source_sha),
            }, "Permission snapshot has a different review binding")
        else:
            self._db.execute("""
                INSERT INTO interaction(op,request_id,part,part_key,seq,generation,parent,conn,file_rel,sha,binding)
                VALUES(?,?,'snapshot',?,?,?,?,?,?,?,?)
            """, (row["op_pk"], request_id, source_sha, latest_frontier, generation, request["id"],
                  row["connection_id"], relative, _digest(source_sha), packed))
            self._touch_ref(row)
        return Review(_ref(row), request_id, review_sha, source_sha, generation, latest_frontier, relative)

    def _verify_review(self, row: sqlite3.Row, request: sqlite3.Row, *, review_sha: str, source_sha: str,
                       generation: int, latest_frontier: int) -> None:
        if (request["generation"] != _int(generation, 1) or self._frontier(request) != _int(latest_frontier)
                or request["state"] not in _REQUEST_PENDING):
            raise _stale("Permission generation or received frontier changed")
        if load_json(request["binding"]).get("evidence_complete") is False:
            raise _scope("Permission review evidence is incomplete")
        if any(not isinstance(digest, str) or not _SHA.fullmatch(digest) for digest in (review_sha, source_sha)):
            raise _scope("Invalid permission review or source digest")
        snapshot = self._db.execute("""
            SELECT * FROM interaction WHERE parent=? AND part='snapshot' AND part_key=? AND sha=?
        """, (request["id"], source_sha, _digest(source_sha))).fetchone()
        if (snapshot is None or snapshot["generation"] != generation or snapshot["seq"] != latest_frontier
                or (snapshot["op"], snapshot["request_id"], snapshot["conn"]) != (
                    request["op"], request["request_id"], request["conn"])
                or load_json(snapshot["binding"])["review_sha"] != review_sha
                or snapshot["file_rel"] != f"permissions/{request['request_id']}/{source_sha}.json"):
            raise _scope("Permission review and source hashes do not match")
        try:
            raw = _snapshot_bytes(self._state.store / snapshot["file_rel"])
        except (OSError, UnsafeStatePath) as exc:
            raise _scope("Permission snapshot is unavailable") from exc
        if sha256(raw).digest() != snapshot["sha"]:
            raise _scope("Permission snapshot digest does not match")
        self._verify_permission_source(row, request, raw, latest_frontier)

    @staticmethod
    def _check_reply_turn(row: sqlite3.Row) -> None:
        if (not row["is_current"] or not row["active"] or row["terminal_kind"] is not None
                or row["turn_epoch"] != row["owner_epoch"]):
            raise _stale("Original permission turn is no longer active under this owner epoch")

    def _check_reply(self, action: sqlite3.Row, row: sqlite3.Row) -> None:
        request = self._db.execute("SELECT * FROM interaction WHERE id=? AND part='request'",
                                   (action["interaction"],)).fetchone()
        args = load_json(action["intent"])["arguments"]
        if (request is None or request["op"] != row["op_pk"] or request["conn"] != row["connection_id"]
                or request["request_id"] != args["request_id"]):
            raise _scope("Reply action is detached from its original request")
        self._check_reply_turn(row)
        self._verify_review(row, request, **args["review"])
        original = self._db.execute("""
            SELECT * FROM interaction WHERE parent=? AND part='reply' AND part_key=?
        """, (request["id"], f"{action['action_id']}:1")).fetchone()
        if (original is None or (original["op"], original["request_id"], original["conn"], original["generation"]) != (
                request["op"], request["request_id"], request["conn"], request["generation"])
                or original["sha"].hex() != args["reply_sha256"]
                or sha256(original["body"]).digest() != original["sha"]):
            raise _scope("Reply action is missing its original bytes")

    def _insert_reply(self, request: sqlite3.Row, part_key: str, body: bytes, seq: int) -> None:
        self._db.execute("""
            INSERT INTO interaction(op,request_id,part,part_key,seq,generation,parent,conn,body,sha,binding)
            VALUES(?,?,'reply',?,?,?,?,?,?,?,'{"v":1}')
        """, (request["op"], request["request_id"], part_key, seq, request["generation"], request["id"],
              request["conn"], body, sha256(body).digest()))

    @_command
    def begin_reply(self, review: Review, body: bytes, *, lease: Lease, invocation_id: str | None = None) -> Action:
        row, request = self._request(review.ref, review.request_id)
        if review.file_rel != f"permissions/{review.request_id}/{review.source_sha}.json":
            raise _scope("Permission review source path does not match its scope")
        frame = _permission_frame(body, callback_provider=review.ref.provider)
        if (not _rpc_matches(frame, request["rpc"]) or "method" in frame
                or ("result" in frame) == ("error" in frame)):
            raise _scope("Reply bytes must answer the original typed RPC")
        args = {name: getattr(review, name) for name in ("review_sha", "source_sha", "generation", "latest_frontier")}
        wire_digest = sha256(body).digest()
        if (review.ref.provider == "codex" and request["method"] == "item/tool/requestUserInput"
                and isinstance(frame.get("result"), dict) and isinstance(frame["result"].get("answers"), dict)):
            from chancery.native.codex.callbacks import redact_question_answers

            callback = _permission_frame(request["body"], callback_provider="codex")
            reviewed = redact_question_answers(callback["params"], frame["result"])
            if reviewed != frame["result"]:
                body = (dump_json({**frame, "result": reviewed}) + "\n").encode("utf-8")
        scope = dump_json((review.request_id, review.generation))
        if review.ref.provider != "codex":
            prior = self._db.execute("""
                SELECT * FROM action WHERE interaction=? AND kind='reply' ORDER BY id DESC LIMIT 1
            """, (request["id"],)).fetchone()
            if prior is not None:
                saved = load_json(prior["intent"])
                if prior["fingerprint"] == wire_digest and saved["arguments"]["review"] == args:
                    scope = saved["scope"]
                elif _has_zero_write(prior):
                    # This authorization refers to a new review or choice. Keep
                    # the original immutable intent and its zero-write witness.
                    scope = dump_json((review.request_id, review.generation, review.review_sha, wire_digest.hex()))
                else:
                    raise _conflict("A different reply already has an intent or write attempt")
        action = self._begin_action(
            review.ref, "reply", scope, wire_digest,
            lease=lease, intent={"review": args, "reply_sha256": sha256(body).hexdigest(), "request_id": review.request_id},
            invocation_id=invocation_id, interaction=request,
        )
        if action.phase in ("intent", "not_sent"):
            self._check_reply_turn(row)
            self._verify_review(row, request, **args)
        key = f"{action.action_id}:1"
        existing = self._db.execute("""
            SELECT body FROM interaction WHERE request_id=? AND part='reply' AND part_key=?
        """, (review.request_id, key)).fetchone()
        if existing is None:
            self._insert_reply(request, key, body, review.latest_frontier)
            self._touch_ref(row)
        elif existing["body"] != body:
            raise _conflict("Reply replay differs from its original bytes")
        if self._clear_pause(row["task_pk"], "reply", op_pk=row["op_pk"], request_id=review.request_id):
            self._touch_ref(row)
        return action

    @_command
    def pause_capacity(self, op: Ref, request_id: str, generation: int, *,
                       lease: Lease, kind: Literal["permission", "question"]) -> bool:
        row, request = self._request(op, request_id)
        task = self._require_owner(op.task_id, lease)
        if (not _matches_pause_kind(request["binding"], kind) or request["generation"] != _int(generation, 1)
                or request["state"] not in _REQUEST_PENDING or not lease.claim_id or not row["active"]
                or row["turn_epoch"] != task["owner_epoch"]
                or not self._state.active_lease_matches(
                    "task", op.task_id, lease.identity, owner_id=lease.owner_id, claim_id=lease.claim_id)):
            raise _scope("Capacity pause requires a pending interaction and a live owner claim")
        if self._db.execute("""
            SELECT 1 FROM action WHERE op=? AND (phase='unknown' OR
                (interaction=? AND kind='reply' AND phase<>'not_sent')) LIMIT 1
        """, (row["op_pk"], request["id"])).fetchone():
            raise _scope("Capacity pause cannot discount an interaction with a reply or unresolved write")
        value = {
            "v": 1, "turn_id": op.turn_id, "request_id": request_id, "generation": generation, "kind": kind,
            "owner_id": task["owner_id"], "epoch": task["owner_epoch"],
            "lock_identity": asdict(lease.identity), "claim_id": lease.claim_id,
        }
        current = self._db.execute("SELECT state,pause FROM capacity WHERE op=?", (row["op_pk"],)).fetchone()
        if current is None or current["state"] != "held":
            raise _scope("Only a definitely held reservation can pause")
        if current["pause"] is not None:
            existing = load_json(current["pause"])
            existing.pop("paused_us")
            if existing != value:
                raise _conflict("Operation already has a different capacity pause")
            return False
        _cas(self._db.execute("""
            UPDATE capacity SET pause=?,resume_reason=NULL WHERE op=? AND state='held' AND pause IS NULL
        """, (_json(value | {"paused_us": _now()}), row["op_pk"])), "Capacity pause changed")
        self._touch_ref(row)
        return True

    @_command
    def resume_capacity(self, op: Ref, *, lease: Lease, reason: str) -> bool:
        row = self._resolve(op)
        self._require_owner(op.task_id, lease)
        changed = self._db.execute("UPDATE capacity SET pause=NULL,resume_reason=? WHERE op=? AND pause IS NOT NULL",
                                   (_id(reason), row["op_pk"])).rowcount == 1
        if changed:
            self._touch_ref(row)
        return changed

    @_command
    def record_terminal(self, op: Ref, evidence: TerminalEvidence, *,
                        outcome: Literal["succeeded", "failed", "unknown"] | None = None,
                        answer: PreparedAnswer | None = None, event_revision: str = "terminal",
                        usage: UsageUnit | None = None, defer_completion: bool = False) -> bool:
        row = self._resolve(op, turn=True)
        self._validate_binding(row, evidence.binding)
        if evidence.kind not in _TERMINALS or not evidence.basis or evidence.binding.native_turn_id is None:
            raise _scope("Terminal requires a matching native turn and terminal evidence")
        if defer_completion and (op.provider != "codex" or evidence.kind != "completed"
                                 or answer is not None or outcome is not None):
            raise _scope("Only a completed Codex turn can defer completion for answer verification")
        timestamp = _now() if evidence.recorded_us is None else _int(evidence.recorded_us)
        basis = _json(dict(evidence.basis) | {"v": 1}, fields="v source source_ref event sequence sha256 reason native_state")
        changed = row["terminal_kind"] is None
        if changed:
            _cas(self._db.execute("""
                UPDATE turn SET terminal_kind=?,terminal_us=?,terminal_basis=? WHERE op=? AND terminal_kind IS NULL
            """, (evidence.kind, timestamp, basis, row["op_pk"])), "Terminal evidence changed")
            self._db.execute("""
                UPDATE interaction SET state='unobservable'
                WHERE op=? AND part='request' AND state IN ('pending','open','needs_interaction')
            """, (row["op_pk"],))
            if not defer_completion:
                self._release_capacity(self._resolve(op, turn=True), "native_terminal", timestamp)
                event_key = "completed" if evidence.kind == "completed" else "failed"
                self._state.notification_store.publish_event(self, op, event_key, event_revision,
                                                             {"kind": evidence.kind}, recorded_us=timestamp)
            else:
                self._clear_pause(row["task_pk"], "native_terminal", op_pk=row["op_pk"])
                self._touch_ref(row)
        elif row["terminal_kind"] != evidence.kind or row["terminal_basis"] != basis:
            raise _conflict("Turn already has different terminal evidence")
        if outcome is not None:
            self.record_outcome(op, outcome, evidence.basis)
        if answer is not None:
            self.publish_answer(op, answer, final=True)
        if usage is not None:
            if usage.ref != op:
                raise _scope("Terminal usage belongs to another turn")
            self.apply_usage(usage)
        return changed

    @_command
    def note_codex_answer_observation(self, op: Ref, reason: str) -> bool:
        row = self._resolve(op, turn=True)
        if op.provider != "codex" or row["terminal_kind"] != "completed":
            raise _scope("Answer observation requires a completed Codex turn")
        attribution = load_json(row["attribution"])
        reason = _id(reason)
        if attribution.get("final") or attribution.get("reason") == reason:
            return False
        attribution.update(final=False, reason=reason)
        self._db.execute("UPDATE turn SET attribution=? WHERE op=?", (_json(attribution), row["op_pk"]))
        self._touch_ref(row)
        return True

    @_command
    def finish_codex_answer(self, op: Ref, *, reason: str | None = None) -> bool:
        """Settle answer attribution and report whether capacity was released."""
        row = self._resolve(op, turn=True)
        if op.provider != "codex" or row["terminal_kind"] != "completed":
            raise _scope("Answer settlement requires a completed Codex turn")
        attribution = load_json(row["attribution"])
        facts = {"kind": "completed"}
        if attribution.get("final") is True:
            business = self._db.execute("SELECT business FROM operation WHERE id=?", (row["op_pk"],)).fetchone()[0]
            if business in ("pending", "unknown"):
                basis = load_json(row["terminal_basis"])
                basis.pop("v")
                self.record_outcome(op, "succeeded", basis)
        elif not row["active"]:
            return False
        else:
            reason = _id(reason)
            self.note_codex_answer_observation(op, reason)
            self.record_outcome(op, "unknown", {"source": "observation", "reason": reason})
            facts["reason"] = reason
        if not row["active"]:
            return False
        self._release_capacity(row, "native_terminal", _now())
        self._state.notification_store.publish_event(self, op, "completed", "terminal", facts)
        return True

    @_command
    def record_outcome(self, op: Ref, outcome: Literal["succeeded", "failed", "unknown"], evidence: JSON) -> bool:
        return self._record_outcome(op, outcome, evidence)

    def _record_outcome(self, op: Ref, outcome: str, evidence: JSON, *, refine_dsh=False) -> bool:
        row = self._resolve(op)
        if outcome not in ("succeeded", "failed", "unknown") or not evidence:
            raise ValueError("Invalid business outcome or evidence")
        saved = self._db.execute("SELECT business,facts FROM operation WHERE id=?", (row["op_pk"],)).fetchone()
        facts = load_json(saved["facts"])
        normalized = load_json(_json(evidence, fields="source source_ref event sequence sha256 reason native_state "
                                    "available_efforts available_efforts_reason diagnostic"))
        terminal = load_json(row["terminal_basis"]) if row["terminal_basis"] is not None else {}
        terminal.pop("v", None)
        if saved["business"] == outcome and facts.get("outcome_basis", terminal) == normalized:
            return False
        if saved["business"] in ("succeeded", "failed") and not (
            refine_dsh and saved["business"] == "succeeded" and "outcome_basis" not in facts
        ):
            raise _conflict("Business outcome is already established")
        if normalized != terminal:
            facts["outcome_basis"] = normalized
        else:
            # The same original evidence is already in the bound turn row.
            facts.pop("outcome_basis", None)
        self._db.execute("UPDATE operation SET business=?,facts=? WHERE id=?", (outcome, _json(facts), row["op_pk"]))
        self._touch_ref(row)
        return True

    @_command
    def record_dsh_journal_error(self, op: Ref, binding: NativeBinding, source_ref: str) -> bool:
        """Bind a qualified journal failure without replacing ACP terminal or answer evidence."""
        row = self._resolve(op, turn=True)
        self._validate_binding(row, binding)
        if op.provider != "dsh" or row["terminal_kind"] != "completed":
            return False
        basis = load_json(row["terminal_basis"])
        if basis.get("source") != "acp" or basis.get("event") != "session/prompt":
            return False
        if self._db.execute("SELECT business FROM operation WHERE id=?", (row["op_pk"],)).fetchone()[0] == "failed":
            return False
        reason = "bound_native_turn_error"
        if not self._record_outcome(op, "failed", {"source": "dsh-v4", "source_ref": source_ref, "reason": reason},
                                    refine_dsh=True):
            return False
        self._state.notification_store.publish_event(self, op, "failed", reason, {"reason": reason})
        return True

    @_command
    def publish_answer(self, op: Ref, answer: PreparedAnswer | str | bytes, *, final: bool = True,
                       reason: str | None = None) -> bool:
        return _publish_answer(self, op, answer, final=final, reason=reason)

    @_command
    def apply_usage(self, unit: UsageUnit) -> UsageResult:
        return _apply_usage(self, unit)

    def has_turn_usage(self, op: Ref) -> bool:
        row = self._resolve(op, turn=True)
        return self._db.execute("SELECT 1 FROM usage_ledger WHERE op=? AND kind IN ('unit','scan') LIMIT 1",
                                (row["op_pk"],)).fetchone() is not None

    @_command
    def insert_call_audit(self, call: AuditCall) -> bool:
        return _insert_call_audit(self, call)

    @_command
    def publish_call_audit(self, invocation_id: str, output: JSON, *,
                           classification: AuditClass | None = None, failure_ns: int | None = None,
                           timing: JSON | None = None) -> int:
        return _publish_call_audit(self, invocation_id, output, classification, failure_ns, timing)

    @_command
    def publish_new_call_audit(self, call: AuditCall, output: JSON, *, classification: AuditClass,
                               failure_ns: int | None = None) -> int:
        values = _audit_call_values(self, call)
        kind, out, candidate = _audit_publication(values["class"], values["identity_json"], output, classification)
        values["class"] = kind
        seq = _next_audit_sequence(self._db)
        at = _audit_failure_time(kind, failure_ns)
        _insert_audit_row(self._db, call.invocation_id, values, seq, out, candidate, at)
        _record_audit_publication(self, call.invocation_id, values, kind, at)
        return seq

    def _admission_audit(self, call: AuditCall, op: Ref) -> None:
        if call.classification != "mutation" or call.provider not in (None, op.provider):
            raise _scope("Admission needs a mutation audit in the same provider scope")
        if call.ref is not None and self._resolve(call.ref)["op_pk"] != self._resolve(op)["op_pk"]:
            raise _scope("Admission audit refers to another operation")
        try:
            self.insert_call_audit(replace(call, ref=op, provider=op.provider))
        except sqlite3.Error as exc:
            if write_busy(exc):
                raise
            raise ModeBError("audit_unavailable", "Could not record the original admission audit") from exc


def _interaction_record(op: Ref, row: sqlite3.Row) -> InteractionRecord:
    return InteractionRecord(op, row["request_id"], row["part"], row["part_key"], row["generation"],
                             row["seq"], row["sha"].hex())


def _wire_bytes(raw: bytes) -> bytes:
    if type(raw) is not bytes or not raw:
        raise ValueError("Original permission payload must be nonempty bytes")
    raw.decode("utf-8", errors="strict")
    return raw


def _permission_frame(raw: bytes, *, callback_provider: str | None = None) -> dict:
    from chancery.permissions.source import native_callback_envelope, no_duplicate_json

    try:
        frame = no_duplicate_json(_wire_bytes(raw).decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise _scope("Invalid original permission wire message") from exc
    if not native_callback_envelope(frame, callback_provider):
        raise _scope("Invalid native permission wire version")
    return frame


def _rpc_matches(frame: dict, rpc: str) -> bool:
    identity = frame.get("id")
    return type(identity) in (int, str) and dump_json(identity) == rpc


def _snapshot_bytes(path: Path) -> bytes:
    check_private(path.parent.parent.lstat(), path.parent.parent, directory=True)
    check_private(path.parent.lstat(), path.parent, directory=True)
    with os.fdopen(open_private(path, os.O_RDONLY), "rb") as stream:
        return stream.read()


def _retain_snapshot(store: Path, request_id: str, digest: str, raw: bytes) -> None:
    if not _PATH_ID.fullmatch(request_id):
        raise ValueError("Invalid permission snapshot path")
    directory = store / "permissions" / request_id
    check_private(directory.parent.lstat(), directory.parent, directory=True)
    _ensure_dir(directory)
    check_private(directory.lstat(), directory, directory=True)
    path = directory / f"{digest}.json"
    if os.path.lexists(path):
        if _snapshot_bytes(path) != raw:
            raise _conflict("Permission file has different original bytes")
        _sync_dir(directory)
        _sync_dir(directory.parent)
        return
    fd, name = tempfile.mkstemp(prefix=".permission-", dir=directory)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _sync_dir(directory)
        _sync_dir(directory.parent)
    finally:
        temporary.unlink(missing_ok=True)


@dataclass(frozen=True, slots=True)
class PreparedAnswer:
    sha256: str
    chars: int
    bytes: int
    codec: Literal["utf8", "zlib-seek-v1"]
    offsets: bytes | None
    body: bytes


@dataclass(frozen=True, slots=True)
class AnswerPage:
    ref: Ref
    text: str
    offset: int
    next_offset: int
    total_characters: int
    eof: bool
    snapshot_sha256: str | None
    final: bool
    reason: str | None


def prepare_answer(answer: str | bytes) -> PreparedAnswer:
    """Encode before entering the terminal write transaction."""
    if isinstance(answer, bytes):
        answer = answer.decode("utf-8", errors="strict")
    if not isinstance(answer, str):
        raise TypeError("Answer must be Unicode or strict UTF-8 bytes")
    digest = sha256()
    utf8, compressed, index = bytearray(), bytearray(), bytearray()
    for start in range(0, len(answer), _CHUNK):
        data = answer[start:start + _CHUNK].encode("utf-8", errors="strict")
        digest.update(data)
        utf8.extend(data)
        index.extend(_INDEX.pack(start, len(compressed)))
        compressed.extend(zlib.compress(data))
    index.extend(_INDEX.pack(len(answer), len(compressed)))
    if len(compressed) + len(index) < len(utf8):
        return PreparedAnswer(digest.hexdigest(), len(answer), len(utf8), "zlib-seek-v1", bytes(index), bytes(compressed))
    return PreparedAnswer(digest.hexdigest(), len(answer), len(utf8), "utf8", None, bytes(utf8))


def _blocks(offsets: bytes, chars: int, body_length: int) -> tuple[tuple[int, int], ...]:
    try:
        points = tuple(_INDEX.iter_unpack(offsets))
        if (len(points) != (chars + _CHUNK - 1) // _CHUNK + 1 or points[0] != (0, 0)
                or points[-1] != (chars, body_length)
                or any(char != i * _CHUNK or byte >= points[i + 1][1]
                       for i, (char, byte) in enumerate(points[:-1]))):
            raise ValueError
        return points
    except (TypeError, struct.error, ValueError, IndexError) as exc:
        raise ModeBError("corrupt_answer", "Invalid answer block index") from exc


def _inflate(compressed: bytes, chars: int) -> tuple[bytes, str]:
    decoder = zlib.decompressobj()
    try:
        raw = decoder.decompress(compressed, chars * 4 + 1)
        text = raw.decode("utf-8", errors="strict")
        if not decoder.eof or decoder.unused_data or decoder.unconsumed_tail or len(text) != chars:
            raise ValueError
        return raw, text
    except (zlib.error, ValueError) as exc:
        raise ModeBError("corrupt_answer", "Invalid compressed answer block") from exc


def _verify_answer(answer: PreparedAnswer) -> None:
    if answer.codec == "utf8" and answer.offsets is None:
        pieces = (answer.body,)
        chars = len(answer.body.decode("utf-8", errors="strict"))
    elif answer.codec == "zlib-seek-v1" and answer.offsets is not None:
        points = _blocks(answer.offsets, answer.chars, len(answer.body))
        chars = answer.chars
        pieces = (_inflate(answer.body[start:end], next_char - char)[0]
                  for (char, start), (next_char, end) in zip(points, points[1:]))
    else:
        raise ValueError("Invalid prepared answer codec")
    digest, size = sha256(), 0
    for piece in pieces:
        digest.update(piece)
        size += len(piece)
    if (chars, size, digest.hexdigest()) != (answer.chars, answer.bytes, answer.sha256):
        raise ModeBError("corrupt_answer", "Prepared answer does not match its digest and lengths")


def _publish_answer(tx: ModeBTransaction, op: Ref, answer: PreparedAnswer | str | bytes, *,
                    final: bool, reason: str | None) -> bool:
    row = tx._resolve(op, turn=True)
    if final and row["terminal_kind"] is None:
        raise _scope("Final answer requires verified terminal evidence for this turn")
    if isinstance(answer, PreparedAnswer):
        _verify_answer(answer)
    else:
        answer = prepare_answer(answer)
    previous = tx._db.execute("SELECT sha,chars,bytes,codec,offsets,length(body) AS size FROM answer_blob WHERE op=?",
                              (row["op_pk"],)).fetchone()
    attr = load_json(row["attribution"])
    digest = _digest(answer.sha256)
    same = previous is not None and previous["sha"] == digest
    if same:
        if (previous["chars"], previous["bytes"]) != (answer.chars, answer.bytes):
            raise ModeBError("corrupt_answer", "Answer digest has inconsistent lengths")
        with tx._db.blobopen("answer_blob", "body", row["op_pk"], readonly=True) as body:
            if previous["codec"] == answer.codec and previous["offsets"] == answer.offsets:
                if any(body.read(len(chunk)) != chunk for chunk in _byte_chunks(answer.body)) or body.read(1):
                    raise ModeBError("corrupt_answer", "Answer digest has different committed bytes")
            else:
                _verify_answer(PreparedAnswer(previous["sha"].hex(), previous["chars"], previous["bytes"],
                                              previous["codec"], previous["offsets"], body.read()))
        if attr.get("final") or attr.get("final") == final and attr.get("reason") == reason:
            return False
    elif previous is not None and attr.get("final"):
        raise _conflict("Verified final answer cannot be replaced")
    if not same:
        tx._db.execute("""
            INSERT INTO answer_blob(op,sha,chars,bytes,codec,offsets,body) VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(op) DO UPDATE SET sha=excluded.sha,chars=excluded.chars,bytes=excluded.bytes,
                codec=excluded.codec,offsets=excluded.offsets,body=excluded.body
        """, (row["op_pk"], digest, answer.chars, answer.bytes, answer.codec, answer.offsets, answer.body))
    attr.update(v=1, final=bool(final), reason=reason)
    if op.provider != "codex":
        attr.update(complete=row["terminal_kind"] == "completed" and reason != "native_final_answer_blank",
                    final_separated=bool(final))
    tx._db.execute("UPDATE turn SET attribution=? WHERE op=?", (_json(attr), row["op_pk"]))
    tx._touch_ref(row)
    if final:
        if op.provider == "codex" and row["terminal_kind"] == "completed" and tx.finish_codex_answer(op):
            return True
        tx._state.notification_store.publish_event(tx, op, "answer_final", answer.sha256,
                                                   {"answer_sha256": answer.sha256})
    return True


def _byte_chunks(body: bytes) -> Iterator[bytes]:
    for i in range(0, len(body), 65_536):
        yield body[i:i + 65_536]


def _utf8_page(blob: sqlite3.Blob, start: int, end: int) -> str:
    decoder = codecs.getincrementaldecoder("utf-8")()
    pos, out = 0, []
    while pos < end:
        part = blob.read(65_536)
        text = decoder.decode(part, final=not part)
        out.append(text[max(0, start - pos):max(0, end - pos)])
        pos += len(text)
        if not part:
            if pos < end:
                raise ModeBError("corrupt_answer", "Answer ended before its stored character length")
            break
    return "".join(out)


def read_answer_page(db: sqlite3.Connection, op: Ref, offset: int = 0, limit: int = 12_000,
                     snapshot_sha256: str | None = None) -> AnswerPage:
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 16_000:
        raise ModeBError("invalid_params", "Invalid answer offset or limit")
    if offset and op.turn_id is None:
        raise ModeBError("invalid_params", "A continuation requires a pinned turn ID")
    if snapshot_sha256 is not None and (not isinstance(snapshot_sha256, str) or not _SHA.fullmatch(snapshot_sha256)):
        raise ModeBError("invalid_params", "Invalid answer snapshot SHA-256")
    row = _resolve(db, op)
    attr = load_json(row["attribution"]) if row["attribution"] else {}
    blob = db.execute("SELECT sha,chars,codec,offsets,length(body) AS size FROM answer_blob WHERE op=?",
                      (row["op_pk"],)).fetchone()
    digest = blob["sha"].hex() if blob else None
    if snapshot_sha256 is not None and snapshot_sha256 != digest:
        raise ModeBError("snapshot_changed", "Answer snapshot has changed", current_sha256=digest)
    length = blob["chars"] if blob else 0
    if offset > length:
        raise ModeBError("invalid_params", "Answer offset lies past the end")
    end = min(offset + limit, length)
    text = ""
    if offset < end:
        with db.blobopen("answer_blob", "body", row["op_pk"], readonly=True) as body:
            if blob["codec"] == "utf8":
                text = _utf8_page(body, offset, end)
            else:
                points = _blocks(blob["offsets"], length, blob["size"])
                parts = []
                for block in range(offset // _CHUNK, (end - 1) // _CHUNK + 1):
                    char, byte = points[block]
                    next_char, next_byte = points[block + 1]
                    body.seek(byte)
                    _, chunk = _inflate(body.read(next_byte - byte), next_char - char)
                    parts.append(chunk[max(0, offset - char):end - char])
                text = "".join(parts)
    return AnswerPage(_ref(row), text, offset, end, length, end == length, digest, bool(attr.get("final")),
                      attr.get("reason", "answer_pending" if blob is None else None))


@dataclass(frozen=True, slots=True)
class UsageUnit:
    stream: str
    unit_key: str
    kind: UsageKind
    source_kind: str
    state: UsageState
    revision: int
    counts: Mapping[str, int] = field(default_factory=dict)
    basis: JSON = field(default_factory=dict)
    ref: Ref | None = None
    model: str | None = None
    native_us: int | None = None
    next_due_us: int | None = None
    cumulative_key: str | None = None


@dataclass(frozen=True, slots=True)
class UsageResult:
    state: UsageState
    revision: int
    contribution: Mapping[str, int]
    applied: bool


_USAGE_PARTS = frozenset(("input", "output", "total", "cached_input", "cache_read", "cache_write", "reasoning",
                          "input_tokens", "output_tokens", "total_tokens", "cached_input_tokens", "reasoning_tokens",
                          "uncached_input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens",
                          "cache_write_input_tokens", "cache_creation_5m_input_tokens", "cache_creation_1h_input_tokens"))


def _usage_delta(total: dict, previous: dict) -> dict:
    return {k: total.get(k, 0) - previous.get(k, 0) for k in sorted(total.keys() | previous.keys())}


def read_usage_basis(raw, parts, turn_id, provider):
    basis = load_json(raw)
    if basis["v"] in (2, 3):
        if basis["v"] == 3:
            basis["evidence"]["provider"] = provider
        basis["v"] = 1
        basis.setdefault("turn_id", turn_id)
        basis.setdefault("counts", parts)
    return basis


_USAGE_SEQ_KEY = "probe/qe-usage-seq"


def _bump_usage_mutation_seq(tx: ModeBTransaction) -> int:
    current = 0
    try:
        rec = read_meta(tx._db, "inventory", _USAGE_SEQ_KEY)
        if isinstance(rec, dict):
            seq = (rec.get("settings") or {}).get("seq")
            if type(seq) is int and seq >= 0:
                current = seq
    except (ValueError, KeyError, TypeError):
        current = 0
    nxt = current + 1
    tx.put_meta("inventory", _USAGE_SEQ_KEY, {
        "v": 1,
        "observed_us": _now(),
        "settings": {"format": "qe-usage-seq/1", "seq": nxt},
    })
    return nxt


def _apply_usage(tx: ModeBTransaction, unit: UsageUnit) -> UsageResult:
    if (unit.kind not in ("unit", "scan", "scope", "frontier")
            or unit.state not in ("observed", "pending", "settled", "partial", "conflict", "unknown", "not_applicable")):
        raise ValueError("Invalid usage record kind or state")
    if unit.cumulative_key is not None and (unit.kind != "unit" or not unit.counts
                                           or unit.state not in ("observed", "settled", "partial")):
        raise ValueError("Only counted units can advance a cumulative frontier")
    stream, key = _id(unit.stream), f"{unit.kind}:{_id(unit.unit_key)}"
    revision, source = _int(unit.revision), _id(unit.source_kind)
    counts = {k: _int(v) for k, v in unit.counts.items()}
    if counts.keys() - _USAGE_PARTS or (unit.state in ("pending", "unknown", "not_applicable") and counts):
        raise ValueError("Invalid token parts for usage state")
    if unit.model is not None:
        _id(unit.model)
    for timestamp in (unit.native_us, unit.next_due_us):
        if timestamp is not None:
            _int(timestamp)
    row = tx._resolve(unit.ref, turn=unit.ref is not None and unit.kind == "unit") if unit.ref else None
    op_pk = row["op_pk"] if row else None
    data = _json(unit.basis, fields="source_ref source_id source_sha256 range_sha256 byte_offset byte_length "
                 "root_alias dimensions billing_dimensions time_basis reason native_state project run phase baseline "
                 "selected claim scope session provider model pricing observed_us source_status next_due_us")
    raw = {"v": 1, "evidence": load_json(data), "counts": counts, "state": unit.state,
           "cumulative_key": unit.cumulative_key, "turn_id": unit.ref.turn_id if unit.ref else None}
    # Storage-owned frozen `evidence.pricing` is strictly internal: strip any externally supplied
    # `pricing` field before comparison or persistence so callers cannot forge settled cash figures!
    incoming_evidence = raw["evidence"]
    incoming_evidence.pop("pricing", None)
    saved = tx._db.execute("SELECT * FROM usage_ledger WHERE stream=? AND unit_key=?", (stream, key)).fetchone()
    state, contribution = unit.state, counts
    old_parts, old_basis = {}, {}
    saved_pricing = None

    def _billing_facts_disagree(old_ev: dict, new_ev: dict, *, old_cnt: dict, new_cnt: dict) -> bool:
        old_dims = old_ev.get("billing_dimensions", old_ev.get("dimensions"))
        new_dims = new_ev.get("billing_dimensions", new_ev.get("dimensions"))
        return (
            old_cnt != new_cnt
            or saved["model"] != unit.model
            or saved["native_us"] != unit.native_us
            or old_ev.get("time_basis") != new_ev.get("time_basis")
            or (old_dims is not None and new_dims is not None and old_dims != new_dims)
        )

    if saved is not None:
        old_parts = load_json(saved["parts"])
        if saved["state"] == "conflict":
            return UsageResult("conflict", saved["revision"], old_parts, False)
        old_basis = read_usage_basis(saved["basis"], old_parts, row["turn_id"] if row else None,
                                     row["provider"] if row else None)
        saved_pricing = (old_basis.get("evidence") or {}).get("pricing")
        if saved["op"] != op_pk or saved["source_kind"] != source or old_basis.get("turn_id") != raw["turn_id"]:
            return _usage_conflict(tx, row, saved, "binding_or_source_changed")
        if revision < saved["revision"]:
            old_ev = old_basis.get("evidence") or {}
            if saved_pricing is not None and saved["state"] == "settled":
                if _billing_facts_disagree(old_ev, incoming_evidence, old_cnt=old_basis.get("counts", {}), new_cnt=counts):
                    return _usage_conflict(tx, row, saved, "settled_pricing_evidence_changed")
            if old_basis.get("counts") == counts:
                return UsageResult(saved["state"], saved["revision"], old_parts, False)
            return _usage_conflict(tx, row, saved, "revision_regressed")
        if revision == saved["revision"]:
            old_ev_cmp = {k: v for k, v in (old_basis.get("evidence") or {}).items() if k != "pricing"}
            if (old_ev_cmp == incoming_evidence
                    and all(old_basis.get(k) == v for k, v in raw.items() if k != "evidence")
                    and saved["model"] == unit.model
                    and saved["native_us"] == unit.native_us and saved["next_due_us"] == unit.next_due_us):
                return UsageResult(saved["state"], revision, old_parts, False)
            return _usage_conflict(tx, row, saved, "duplicate_unit_disagrees")
        if saved_pricing is not None and saved["state"] == "settled":
            old_ev = old_basis.get("evidence") or {}
            if _billing_facts_disagree(old_ev, incoming_evidence, old_cnt=old_basis.get("counts", {}), new_cnt=counts):
                return _usage_conflict(tx, row, saved, "settled_pricing_evidence_changed")
    if unit.cumulative_key is not None:
        fkey = f"frontier:cumulative:{_id(unit.cumulative_key)}"
        frontier = tx._db.execute("SELECT * FROM usage_ledger WHERE stream=? AND unit_key=?", (stream, fkey)).fetchone()
        prior = load_json(frontier["parts"]) if frontier else {}
        fb = load_json(frontier["basis"]) if frontier else {}
        if frontier is not None and frontier["source_kind"] != source:
            state = "conflict"
            raw["conflict"] = "cumulative_source_changed"
        elif saved is not None and fb.get("unit") != key:
            if counts != old_basis.get("counts"):
                state = "conflict"
                raw["conflict"] = "cumulative_history_changed"
            contribution = old_parts
        else:
            base = fb.get("previous", {}) if saved is not None else prior
            contribution = _usage_delta(counts, base)
            if any(v < 0 for v in _usage_delta(counts, prior).values()):
                state = "conflict"
                raw["conflict"] = "cumulative_total_regressed"
            elif saved is not None and saved_pricing is not None and saved["state"] == "settled" and contribution != old_parts:
                return _usage_conflict(tx, row, saved, "settled_pricing_evidence_changed")
            if state != "conflict":
                tx._db.execute("""
                    INSERT INTO usage_ledger(stream,unit_key,kind,source_kind,state,revision,parts,basis)
                    VALUES(?,?,'frontier',?,'settled',?,?,?) ON CONFLICT(stream,unit_key) DO UPDATE SET
                    revision=excluded.revision,parts=excluded.parts,basis=excluded.basis
                """, (stream, fkey, source, 0 if frontier is None else frontier["revision"] + 1,
                      _json(counts), _json({"v": 1, "unit": key, "previous": base})))
    if state == "conflict":
        contribution = old_parts
    elif saved_pricing is not None:
        # Inherit previously frozen monetary snapshot ONLY across strictly billing-identical revisions.
        raw["evidence"]["pricing"] = saved_pricing
    elif state == "settled" and unit.kind == "unit" and op_pk is not None:
        # Freeze unit monetary snapshot on first settled write using immutable admission terms + delta contribution.
        op_sel_row = tx._db.execute(
            "SELECT o.provider, o.operation_id, o.selection, b.connection_id, b.config "
            "FROM operation o LEFT JOIN turn b ON b.op=o.id WHERE o.id=?",
            (op_pk,),
        ).fetchone()
        if op_sel_row is not None and op_sel_row["selection"]:
            op_selection = load_json(op_sel_row["selection"])
            if isinstance(op_selection.get("api_channel"), dict):
                from chancery.usage.cash import build_frozen_unit_pricing

                ev_info = raw["evidence"]
                dims = ev_info.get("billing_dimensions", ev_info.get("dimensions", {}))
                turn_cfg = read_turn_config(
                    op_sel_row["config"], op_sel_row["selection"],
                    op_sel_row["operation_id"], op_sel_row["connection_id"],
                )
                frozen_pricing = build_frozen_unit_pricing(
                    tx._db,
                    provider=op_sel_row["provider"],
                    model=unit.model,
                    occurred_us=unit.native_us,
                    time_basis=ev_info.get("time_basis"),
                    parts=contribution,
                    dimensions=dims if isinstance(dims, dict) else {},
                    source_kind=source,
                    state=state,
                    selection=op_selection,
                    turn_config=turn_cfg,
                    binding={"operation_id": op_sel_row["operation_id"], "connection_id": op_sel_row["connection_id"]},
                )
                if frozen_pricing is not None:
                    raw["evidence"]["pricing"] = frozen_pricing
    raw["v"] = 2
    if row is None or raw["turn_id"] is not None and raw["turn_id"] == row["turn_id"]:
        del raw["turn_id"]
    if row is not None and raw["evidence"].get("provider") == row["provider"]:
        del raw["evidence"]["provider"]
        raw["v"] = 3  # Recover the explicitly supplied provider from the operation.
    if counts == contribution:
        del raw["counts"]
    tx._db.execute("""
        INSERT INTO usage_ledger(stream,unit_key,kind,op,source_kind,state,revision,next_due_us,model,native_us,parts,basis)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(stream,unit_key) DO UPDATE SET
        state=excluded.state,revision=excluded.revision,next_due_us=excluded.next_due_us,model=excluded.model,
        native_us=excluded.native_us,parts=excluded.parts,basis=excluded.basis
    """, (stream, key, unit.kind, op_pk, source, state, revision, unit.next_due_us, unit.model, unit.native_us,
          _json(contribution), _json(raw)))
    if row is not None:
        tx._touch_ref(row)
    _bump_usage_mutation_seq(tx)
    if op_pk is not None:
        if state in ("settled", "not_applicable"):
            from chancery.usage.cash_reservations import release_cash_for_op
            from chancery.usage.reservations import release_for_op

            release_cash_for_op(tx, op_pk, force_not_sent=False, now_us=unit.native_us)
            release_for_op(tx, op_pk, verified_settled=True, now_us=unit.native_us)
        elif state in ("unknown", "partial") and unit.next_due_us is None:
            from chancery.usage.cash_reservations import release_cash_for_op

            release_cash_for_op(tx, op_pk, force_not_sent=False, now_us=unit.native_us)
    return UsageResult(state, revision, contribution, True)


def _usage_conflict(tx: ModeBTransaction, row: sqlite3.Row | None, saved: sqlite3.Row, reason: str) -> UsageResult:
    basis = load_json(saved["basis"])
    changed = saved["state"] != "conflict" or basis.get("conflict") != reason
    if changed:
        basis["conflict"] = reason
        tx._db.execute("UPDATE usage_ledger SET state='conflict',basis=? WHERE id=?", (_json(basis), saved["id"]))
        if saved["op"] is not None:
            saved_task = tx._db.execute("""
                SELECT t.id,t.task_id FROM operation o JOIN task t ON t.id=o.task WHERE o.id=?
            """, (saved["op"],)).fetchone()
            tx._touch(saved_task["id"], saved_task["task_id"])
        _bump_usage_mutation_seq(tx)
    return UsageResult("conflict", saved["revision"], load_json(saved["parts"]), changed)


_AUDIT_CLASSES = ("mutation", "host_proof", "failure")
_AUDIT_STRENGTH = {"host_proof": 0, "mutation": 1, "failure": 2}


AUDIT_RPC_LIMIT = 8 * 1024 * 1024


def audit_rpc_json(value):
    """Preserve an MCP frame's original typed id, including escaped control characters."""
    if not isinstance(value, str):
        return dump_json(None if value is None else _native_id(value))
    if len(value) > 256 * 1024 and value.isascii() and value.isprintable() and '"' not in value and chr(92) not in value:
        if len(value) + 2 > AUDIT_RPC_LIMIT:
            raise ValueError("Oversized MCP request ID")
        return f'"{value}"'
    return dump_json(value, limit=AUDIT_RPC_LIMIT)


def _audit_call_values(tx: ModeBTransaction, call: AuditCall):
    if call.classification not in _AUDIT_CLASSES:
        raise ValueError("Invalid call audit classification")
    row = tx._resolve(call.ref) if call.ref is not None else None
    if row is not None and call.provider not in (None, row["provider"]):
        raise _scope("Audit provider does not match its operation")
    provider = row["provider"] if row is not None else call.provider
    if provider is not None and provider not in _PROVIDERS:
        raise ValueError("Invalid call audit provider")
    rpc = call.rpc_json
    if rpc is None and call.rpc is not None:
        rpc = audit_rpc_json(call.rpc)
    tx._cache_large_audit_rpc(rpc)
    return {
        "connection_id": _id(call.connection_id), "rpc": rpc,
        "tool": _id(call.tool), "class": call.classification, "provider": provider,
        "op": row["op_pk"] if row is not None else None,
        "identity_json": _json(call.identity, fields="v host host_session host_context client_info client_meta "
                              "recipient_key caller_family caller_identity_source handshake_caller_family "
                              "origin_connection workspace request_key lineage"),
        "input_sha": None if call.input_sha is None else _digest(call.input_sha),
        "timing_json": _audit_timing(call.timing),
    }


def _audit_timing(timing):
    return _json(timing, fields="v received_ns started_ns accepted_ns done_ns elapsed_us stage "
                 "poll_ms stdout_ms slow_stacks")


def _insert_audit_row(db, invocation_id, values, seq=None, output="{}", candidate=False, failure_ns=None):
    db.execute("""
        INSERT INTO call_audit(invocation_id,connection_id,rpc,tool,class,provider,op,identity_json,input_sha,
                               timing_json,published_seq,output_json,read_candidate,failure_ns)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (_id(invocation_id), *values.values(), seq, output, int(candidate), failure_ns))


def _insert_call_audit(tx: ModeBTransaction, call: AuditCall) -> bool:
    values = _audit_call_values(tx, call)
    existing = tx._db.execute("SELECT * FROM call_audit WHERE invocation_id=?", (_id(call.invocation_id),)).fetchone()
    if existing is not None:
        if existing["class"] == "failure":
            values["class"] = "failure"
        _same_payload(existing, values, "Audit invocation already has a different identity")
        return False
    _insert_audit_row(tx._db, call.invocation_id, values)
    _touch_audit_operation(tx, values["op"])
    return True


def _audit_publication(previous_class, identity_json, output, classification):
    kind = previous_class if classification is None else classification
    if kind not in _AUDIT_STRENGTH or _AUDIT_STRENGTH[kind] < _AUDIT_STRENGTH[previous_class]:
        raise _conflict("Audit classification cannot be replaced")
    out = _json(output, fields="v client_info client_meta host_observations notification_id host_wait_registered "
                "watch_read schedule_read claude_wakeup interaction origin_connection bytes_written flushed frame_bytes "
                "is_error stage code reason wire_sha256 receipt_sha256 write_status delivery_proofs "
                "action_id operation_delivery queue_receipt diagnostic")
    ident = load_json(identity_json)
    client = output.get("client_info", ident.get("client_info"))
    observations = output.get("host_observations")
    if observations is not None and (
        not isinstance(observations, (list, tuple)) or len(observations) > 128
        or any(not isinstance(item, (list, tuple)) or len(item) != 3
               or any(not isinstance(x, str) or not x for x in item) for item in observations)
    ):
        raise ValueError("Invalid host observation tuples")
    read_candidate = (isinstance(client, Mapping) and client.get("name") == "codex-mcp-client"
                      and isinstance(observations, (list, tuple))
                      and ident.get("host") in (None, "codex"))
    return kind, out, read_candidate


def _audit_failure_time(kind, failure_ns):
    if kind == "failure":
        return time.time_ns() if failure_ns is None else _int(failure_ns)
    if failure_ns is not None:
        raise ValueError("Failure time requires a failure audit")
    return None


def _next_audit_sequence(db):
    return db.execute("SELECT coalesce(max(published_seq),0)+1 FROM call_audit").fetchone()[0]


def _publish_call_audit(tx: ModeBTransaction, invocation_id: str, output: JSON,
                        classification: AuditClass | None, failure_ns: int | None, timing: JSON | None) -> int:
    db = tx._db
    call = db.execute("""
        SELECT published_seq,class,provider,op,identity_json,output_json,failure_ns
        FROM call_audit WHERE invocation_id=?
    """, (_id(invocation_id),)).fetchone()
    if call is None:
        raise _scope("Cannot publish a missing audit invocation")
    kind, out, read_candidate = _audit_publication(call["class"], call["identity_json"], output, classification)
    if call["published_seq"] is not None:
        if (call["class"] != kind or call["output_json"] != out
                or failure_ns not in (None, call["failure_ns"])):
            raise _conflict("Published audit output is immutable")
        return call["published_seq"]
    failure_ns = _audit_failure_time(kind, failure_ns)
    seq = _next_audit_sequence(db)
    _cas(db.execute("""
        UPDATE call_audit SET published_seq=?,class=?,output_json=?,read_candidate=?,failure_ns=?,
                             timing_json=json_patch(timing_json,?)
        WHERE invocation_id=? AND published_seq IS NULL
    """, (seq, kind, out, int(read_candidate), failure_ns, _audit_timing(timing or {}), invocation_id)),
         "Audit publication changed")
    _record_audit_publication(tx, invocation_id, call, kind, failure_ns)
    return seq


def _record_audit_publication(tx, invocation_id, call, kind, failure_ns):
    if kind == "failure":
        index_audit_failure(tx._db, invocation_id, call["provider"], failure_ns)
    _touch_audit_operation(tx, call["op"])


def _touch_audit_operation(tx, op):
    if op is not None:
        row = tx._db.execute("SELECT t.id,t.task_id FROM operation o JOIN task t ON t.id=o.task WHERE o.id=?",
                             (op,)).fetchone()
        tx._touch(row["id"], row["task_id"])


def index_audit_failure(db, invocation_id, provider, failure_ns):
    for scope in {"all", provider or "all"}:
        key = f"last-failure/{scope}"
        previous = read_meta(db, "host", key)
        old = db.execute("SELECT failure_ns FROM call_audit WHERE invocation_id=?",
                         (previous["invocation_id"],)).fetchone() if previous else None
        if old is None or old[0] is None or failure_ns >= old[0]:
            write_meta(db, "host", key, {"invocation_id": invocation_id})


@dataclass(frozen=True, slots=True)
class Subscription:
    ref: Ref
    origin: str
    conn: str
    host: Host
    recipient_key: str
    level: Literal["pending", "session", "ticket_only", "origin_connection"]
    session: str | None = None
    context: str | None = None
    channel: Literal["event_wake", "scheduled_check"] = "event_wake"
    ticket: str | None = None
    schedule: JSON = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RecipientProof:
    host: Host
    conn: str
    session: str | None = None
    context: str | None = None


def read_claim_matches(claim, recipient):
    saved = claim.get("recipient")
    expected = asdict(recipient)
    if recipient.host == "claude" and isinstance(saved, dict) and isinstance(saved.get("conn"), str):
        expected["conn"] = saved["conn"]  # Claude PostToolUse proves the session across MCP connections.
    return saved == expected


@dataclass(frozen=True, slots=True)
class Delivery:
    ref: Ref
    ticket: str
    event_key: str
    revision: str
    notification_id: str
    state: str


@dataclass(frozen=True, slots=True)
class DeliveryClaim:
    delivery: Delivery
    token: str
    recipient: RecipientProof
    lease_identity: LeaseIdentity


@dataclass(frozen=True, slots=True)
class DeliveryReceipt:
    bytes_written: int | None
    frame_bytes: int
    flushed: bool
    zero_effect: bool = False


_NOTICE = """
    SELECT d.*,s.ticket,s.host,s.conn,s.session,s.context,s.level,s.binding,s.state AS sub_state,
           t.id AS task_pk,t.task_id,o.operation_id,o.provider,b.turn_id
    FROM delivery d JOIN subscription s ON s.id=d.sub AND s.op=d.op
    JOIN delivery e ON e.id=d.event AND e.op=d.op AND e.state='event'
        AND e.event_key=d.event_key AND e.revision=d.revision
    JOIN operation o ON o.id=d.op JOIN task t ON t.id=o.task AND t.provider=o.provider
    LEFT JOIN turn b ON b.op=o.id
"""


def _delivery(row: sqlite3.Row) -> Delivery:
    return Delivery(_ref(row), row["ticket"], row["event_key"], row["revision"], row["notification_id"], row["state"])


_WATCH_OBSERVATION_FIELDS = {
    "watch_instance_id", "watch_started_at", "watch_last_exit", "watch_rehang_count", "watch_timeout_count",
    "watch_loss_count", "watch_last_loss", "watch_until_us", "watch_rehang_due",
}


def subscription_binding_proof(encoded: str) -> JSON:
    """Keep mutable watch observations out of recipient proof comparisons."""
    return {key: value for key, value in load_json(encoded).items() if key not in _WATCH_OBSERVATION_FIELDS}


def _record_watch_loss(binding, instance, reason, at):
    binding["watch_loss_count"] = _int(binding.get("watch_loss_count", 0)) + 1
    binding["watch_last_loss"] = {"instance_id": instance, "reason": reason, "detected_at": at}


class NotificationStore:
    def __init__(self, state: ModeBState):
        self._state = state

    def _db(self, tx: ModeBTransaction) -> sqlite3.Connection:
        if tx._state is not self._state:
            raise _scope("Notification transaction belongs to another state")
        return tx._db

    def _backfill(self, db: sqlite3.Connection, op: int, now: int) -> None:
        db.execute("""
            INSERT INTO delivery(op,sub,event,event_key,revision,notification_id,state,recorded_us,facts)
            SELECT e.op,s.id,e.id,e.event_key,e.revision,lower(hex(randomblob(16))),'pending',?, '{}'
            FROM subscription s JOIN delivery e ON s.op=e.op
            WHERE s.op=? AND e.state='event' AND s.state='active' AND NOT EXISTS
                (SELECT 1 FROM delivery d WHERE d.sub=s.id AND d.event=e.id)
        """, (now, op))

    @_command
    def publish_event(self, tx: ModeBTransaction, op: Ref, key: str, revision: str, facts: JSON, *,
                      recorded_us: int | None = None) -> bool:
        db, row = self._db(tx), tx._resolve(op)
        key, revision = _id(key), _id(revision)
        packed = _json(facts, fields="v kind reason request_id generation answer_sha256 progress "
                       "through_seq state observed_us settlement source_ref quiet_phase write_status recovery")
        now = _now() if recorded_us is None else _int(recorded_us)
        event = db.execute("SELECT facts FROM delivery WHERE op=? AND state='event' AND event_key=? AND revision=?",
                           (row["op_pk"], key, revision)).fetchone()
        before = db.total_changes
        if event is None:
            db.execute("""
                INSERT INTO delivery(op,event_key,revision,state,recorded_us,facts) VALUES(?,?,?,'event',?,?)
            """, (row["op_pk"], key, revision, now, packed))
        elif event["facts"] != packed:
            raise _conflict("Event revision already has different facts")
        self._backfill(db, row["op_pk"], now)
        if db.total_changes != before:
            tx._touch_ref(row)
        return event is None

    @_command
    def subscribe(self, tx: ModeBTransaction, subscription: Subscription) -> str:
        db, row = self._db(tx), tx._resolve(subscription.ref)
        if load_json(row["head"]).get("closed"):
            raise ModeBError("task_closed", "A closed task cannot register notifications")
        s = subscription
        origin = db.execute("SELECT * FROM call_audit WHERE invocation_id=?", (_id(s.origin),)).fetchone()
        if origin is None or origin["op"] != row["op_pk"] or origin["connection_id"] != s.conn:
            raise _scope("Subscription origin must be a real audit in the same operation and connection")
        origin_identity = load_json(origin["identity_json"])
        if (origin_identity.get("host") not in (None, s.host)
                or origin_identity.get("host_session") not in (None, s.session)
                or origin_identity.get("host_context") not in (None, s.context)):
            raise _scope("Subscriber differs from its origin host scope")
        state = "pending_binding" if s.level == "pending" else "active"
        schedule = _json(s.schedule, fields="v interval_us next_due_us progress_interval_seconds reason")
        binding = _json({"v": 1, "install_epoch": self._state.generation.install_epoch})
        existing = db.execute("SELECT * FROM subscription WHERE op=? AND recipient_key=?",
                              (row["op_pk"], _id(s.recipient_key))).fetchone()
        before = db.total_changes
        try:
            if existing is None:
                ticket = _id(s.ticket) if s.ticket is not None else uuid4().hex
                db.execute("""
                    INSERT INTO subscription(ticket,op,origin,conn,host,recipient_key,session,context,channel,
                                             state,level,binding,schedule)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """, (ticket, row["op_pk"], s.origin, s.conn, s.host, s.recipient_key, s.session, s.context,
                      s.channel, state, s.level, binding, schedule))
            else:
                ticket = existing["ticket"]
                if load_json(existing["binding"]).get("install_epoch") != self._state.generation.install_epoch:
                    raise _stale("Subscription belongs to another installation epoch")
                _same_payload(existing, {"origin": s.origin, "conn": s.conn, "host": s.host, "channel": s.channel},
                              "Subscription origin scope changed")
                if s.ticket not in (None, ticket):
                    raise _scope("Subscription ticket changed")
                if existing["state"] == "pending_binding" and state == "active":
                    _cas(db.execute("""
                        UPDATE subscription SET state='active',level=?,session=?,context=?,schedule=?
                        WHERE id=? AND state='pending_binding'
                    """, (s.level, s.session, s.context, schedule, existing["id"])), "Subscription binding changed")
                else:
                    _same_payload(existing, {"state": state, "level": s.level, "session": s.session,
                                             "context": s.context, "schedule": schedule},
                                  "Subscription already has a different binding")
        except sqlite3.IntegrityError as exc:
            raise _scope("Invalid or duplicate subscription binding") from exc
        self._backfill(db, row["op_pk"], _now())
        if db.total_changes != before:
            tx._touch_ref(row)
        return ticket

    @_command
    def record_watch(self, tx: ModeBTransaction, ref: Ref, ticket: str, *, lease: Lease,
                     reason: str | None = None, interrupted: bool = False, continuing: bool = False) -> None:
        """Observe one start or exit under the exclusive ticket lease."""
        db, op = self._db(tx), tx._resolve(ref)
        row = db.execute("""
            SELECT id,state,binding,schedule FROM subscription WHERE op=? AND ticket=?
            AND channel='event_wake' AND host IN ('agy','claude','kimi','dsh')
        """, (op["op_pk"], _id(ticket))).fetchone()
        if row is None:
            return
        binding = load_json(row["binding"])
        if binding.get("install_epoch") != self._state.generation.install_epoch:
            return
        instance = lease.identity.token
        previous = binding.get("watch_instance_id")
        last_exit = binding.get("watch_last_exit")
        exited = last_exit.get("instance_id") if isinstance(last_exit, dict) else None
        now = utc_now()
        if reason is None:
            if row["state"] != "active" or previous == instance:
                return
            count = binding.get("watch_loss_count")
            if type(count) is not int or count < 0:
                legacy = load_json(row["schedule"]).get("watch_loss_count")
                binding["watch_loss_count"] = legacy if type(legacy) is int and legacy >= 0 else 0
            binding.setdefault("watch_rehang_count", 0)
            binding.setdefault("watch_timeout_count", 0)
            if previous is not None:
                binding["watch_rehang_count"] = _int(binding["watch_rehang_count"]) + 1
                # The exclusive lease proves the previous instance no longer owns this ticket.
                if previous != exited and not continuing:
                    _record_watch_loss(binding, previous, "watch_replaced", now)
            binding.update(watch_instance_id=instance, watch_started_at=now)
        else:
            if previous != instance or exited == instance:
                return
            binding["watch_last_exit"] = {"instance_id": instance, "reason": reason, "exited_at": now}
            if reason == "no_new_event":
                binding["watch_timeout_count"] = _int(binding.get("watch_timeout_count", 0)) + 1
            elif interrupted and row["state"] == "active" and op["active"]:
                _record_watch_loss(binding, instance, reason, now)
        tx._fence(lease, "host", f"watch:{ticket}")
        db.execute("UPDATE subscription SET binding=? WHERE id=?", (_json(binding), row["id"]))

    def _notice(self, tx: ModeBTransaction, notification_id: str) -> sqlite3.Row:
        row = self._db(tx).execute(_NOTICE + " WHERE d.notification_id=?", (_id(notification_id),)).fetchone()
        if row is None:
            raise _scope("Unknown or inconsistent notification")
        tx._resolve(_ref(row))
        return row

    def _check_recipient(self, row: sqlite3.Row, recipient: RecipientProof) -> None:
        if (row["sub_state"] != "active" or row["host"] != recipient.host or row["context"] != recipient.context
                or load_json(row["binding"]).get("install_epoch") != self._state.generation.install_epoch
                or row["level"] == "session" and row["session"] != recipient.session
                or row["level"] == "origin_connection" and row["conn"] != recipient.conn):
            raise _scope("Notification recipient proof differs from the subscription")
        _id(recipient.conn)

    @_command
    def claim_delivery(self, tx: ModeBTransaction, notification_id: str, recipient: RecipientProof, *,
                       lease: Lease) -> DeliveryClaim | None:
        row = self._notice(tx, notification_id)
        self._check_recipient(row, recipient)
        tx._fence(lease, "host", f"delivery:{notification_id}")
        if row["state"] not in ("pending", "not_sent"):
            return None
        claim = DeliveryClaim(_delivery(row), uuid4().hex, recipient, lease.identity)
        packed = _json({"v": 1, "token": claim.token, "recipient": asdict(recipient), "lease": asdict(lease.identity)})
        _cas(tx._db.execute("""
            UPDATE delivery SET state='claimed',claim=?,receipt=NULL WHERE id=? AND state IN ('pending','not_sent')
        """, (packed, row["id"])), "Notification was already claimed")
        tx._touch_ref(row)
        return DeliveryClaim(_delivery(self._notice(tx, notification_id)), claim.token, recipient, lease.identity)

    @_command
    def recover_delivery(self, tx: ModeBTransaction, notification_id: str, *, lease: Lease) -> bool:
        row = self._notice(tx, notification_id)
        tx._fence(lease, "host", f"delivery:{notification_id}")
        if row["state"] != "claimed":
            return False
        if load_json(row["claim"])["lease"] == asdict(lease.identity):
            return False
        _cas(tx._db.execute("UPDATE delivery SET state='delivery_unknown' WHERE id=? AND state='claimed'",
                            (row["id"],)), "Notification claim changed")
        tx._touch_ref(row)
        return True

    @_command
    def record_delivery(self, tx: ModeBTransaction, claim: DeliveryClaim, receipt: DeliveryReceipt, *,
                        lease: Lease) -> str:
        notification_id = claim.delivery.notification_id
        row = self._notice(tx, notification_id)
        self._check_recipient(row, claim.recipient)
        tx._fence(lease, "host", f"delivery:{notification_id}")
        saved = load_json(row["claim"]) if row["claim"] else {}
        if (saved.get("token") != claim.token or saved.get("recipient") != asdict(claim.recipient)
                or saved.get("lease") != asdict(claim.lease_identity)):
            raise _scope("Delivery receipt belongs to another claim")
        frame = _int(receipt.frame_bytes, 1)
        written = receipt.bytes_written
        if written is not None and _int(written) > frame:
            raise ValueError("Delivered bytes exceed the frame")
        if receipt.zero_effect and (written != 0 or receipt.flushed):
            raise ValueError("Delivery lacks proof of zero effect")
        state = ("not_sent" if receipt.zero_effect else "host_received" if receipt.flushed and written == frame
                 else "delivery_unknown")
        if row["state"] == "delivery_unknown" and state == "host_received":
            raise _scope("Recovered delivery requires an independent read proof")
        if claim.lease_identity != lease.identity and (row["state"], state) != ("delivery_unknown", "not_sent"):
            raise _scope("Delivery receipt requires its original live lease")
        packed = _json(asdict(receipt) | {"v": 1})
        if row["state"] == state and row["receipt"] == packed:
            return state
        if row["state"] == "consumed":
            return "consumed"  # A verified MCP read can settle the same claim before its stdout receipt.
        if row["state"] not in ("claimed", "delivery_unknown"):
            raise _conflict("Delivery already has a different receipt")
        _cas(tx._db.execute("UPDATE delivery SET state=?,receipt=? WHERE id=? AND state=?",
                            (state, packed, row["id"], row["state"])), "Delivery claim changed")
        tx._touch_ref(row)
        return state

    @_command
    def consume(self, tx: ModeBTransaction, notification_id: str, recipient: RecipientProof, *,
                invocation_id: str, claim_token: str | None = None) -> bool:
        row = self._notice(tx, notification_id)
        self._check_recipient(row, recipient)
        call = tx._db.execute("SELECT * FROM call_audit WHERE invocation_id=? AND published_seq IS NOT NULL",
                              (_id(invocation_id),)).fetchone()
        if call is None or call["connection_id"] != recipient.conn or call["op"] not in (None, row["op"]):
            raise _scope("Consumption needs a published read audit in the original scope")
        output, identity = load_json(call["output_json"]), load_json(call["identity_json"])
        size = output.get("frame_bytes")
        if (output.get("flushed") is not True or output.get("is_error") or type(size) is not int or size <= 0
                or output.get("bytes_written") != size):
            raise _scope("Consumption requires a complete successful stdout write")
        if recipient.host == "codex":
            from chancery.hosts import CODEX_CEILING_BYTES

            if call["tool"] == "codex_prompt_group_delivery":
                lineage = identity.get("lineage", {})
                group_id = lineage.get("group_id")
                group = read_meta(tx._db, "host", f"notice-group/{group_id}") if isinstance(group_id, str) else None
                proved = (identity.get("host") == "codex" and identity.get("host_session") == row["session"]
                          and identity.get("host_context") == row["context"]
                          and lineage.get("install_epoch") == self._state.generation.install_epoch
                          and group is not None and group["install_epoch"] == self._state.generation.install_epoch
                          and (group.get("host"), group.get("session"), group.get("context"))
                          == ("codex", row["session"], row["context"])
                          and notification_id in group.get("events", ()))
            else:
                meta = output.get("client_meta", identity.get("client_meta", {}))
                try:
                    thread = str(UUID(meta["threadId"]))
                except (KeyError, ValueError, TypeError, AttributeError) as exc:
                    raise _scope("Codex read proof has no valid thread identity") from exc
                proved = call["read_candidate"] and thread == row["session"]
            if (not proved or CODEX_CEILING_BYTES is None or size > CODEX_CEILING_BYTES
                    or output.get("notification_id") not in (None, notification_id)
                    or [row["ticket"], row["event_key"], row["revision"]] not in output.get("host_observations", ())):
                raise _scope("Codex read proof does not observe this notification")
            if is_interaction_event(row["event_key"]):
                raise _scope("Interaction observations must be claimed in the host flow")
        else:
            saved = load_json(row["claim"]) if row["claim"] else {}
            claude = (recipient.host == "claude" and row["level"] == "session"
                      and call["tool"] in ("status", "wait", "result") and output.get("claude_wakeup") is True)
            direct = claude and not saved and row["state"] in ("pending", "not_sent", "consumed")
            claimed = claim_token is not None and saved.get("token") == claim_token and read_claim_matches(saved, recipient)
            if (identity.get("host") != recipient.host or identity.get("host_session") != recipient.session
                    or identity.get("host_context") != recipient.context or not (direct or claimed)
                    or recipient.host == "claude" and not claude
                    or notification_id not in output.get("delivery_proofs", ())):
                raise _scope("Non-Codex read proof does not match its claim and host binding")
        if row["state"] == "consumed":
            return False
        if row["state"] == "suppressed":
            raise _scope("Suppressed delivery cannot be consumed")
        consumption = {"v": 1, "invocation_id": invocation_id, "frame_bytes": size}
        if recipient.host == "codex" and call["tool"] == "codex_prompt_group_delivery":
            consumption["source"] = "codex_prompt_hook"
        _cas(tx._db.execute("UPDATE delivery SET state='consumed',consumption=? WHERE id=? AND state=?",
                            (_json(consumption), row["id"], row["state"])),
             "Delivery changed before consumption")
        tx._touch_ref(row)
        return True

    def list_pending(self, *, ticket: str | None = None, limit: int = 100) -> tuple[Delivery, ...]:
        _int(limit, 1)
        if limit > 1000:
            raise ValueError("Too many pending notifications requested")
        with self._state.read() as db:
            return tuple(_delivery(row) for row in db.execute(_NOTICE + """
                WHERE s.state='active' AND d.state IN ('pending','not_sent','claimed','delivery_unknown','host_received')
                  AND (? IS NULL OR s.ticket=?) ORDER BY d.id LIMIT ?
            """, (ticket, ticket, limit)))
