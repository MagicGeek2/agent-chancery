"""Short registry sections and process-owned flock leases for mode-b/2."""

from __future__ import annotations

import fcntl
import os
import re
import stat
import sys
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from typing import Iterator, Literal
from uuid import uuid4

from . import (
    MaintenancePendingError, StaleStateError, StateBusy, StateError, UnsafeStatePath,
    _check_private, _flock_try, _sync_dir,
)
from .modeb_schema import GenerationIdentity, dump_json, load_json


LeaseKind = Literal["task", "claim", "admission", "policy", "host"]
_LEASE_KINDS = ("task", "claim", "admission", "policy", "host")
_FIXED_LOCKS = {"maintenance.lock", "registry.lock"}
_MAX_RECORD = 8192
_LOCK_NAME = re.compile(rf"(?P<generation>[0-9a-f]{{32}})\."
                        rf"(?:(?P<kind>{'|'.join(_LEASE_KINDS)}|binding)\.[0-9a-f]{{64}}|tmp\.[0-9a-f]{{32}})\.lease")


class LeaseBusy(StateBusy):
    """The registry or maintenance lock could not be acquired in time."""


def known_lock_file(name: str, generation: str | None = None) -> bool:
    if name in _FIXED_LOCKS:
        return True
    match = _LOCK_NAME.fullmatch(name)
    return match is not None and (generation is None or match["generation"] == generation)


def check_private(info: os.stat_result, path: Path, *, directory: bool = False) -> None:
    _check_private(info, path, directory=directory, state_root=False)
    if stat.S_IMODE(info.st_mode) != (0o700 if directory else 0o600) or not directory and info.st_nlink != 1:
        raise UnsafeStatePath(f"Unsafe Mode B state path: {path.name}")


def open_private(path: Path, flags: int) -> int:
    descriptor = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        check_private(os.fstat(descriptor), path)
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _same_file(fd: int, path: Path) -> os.stat_result:
    opened, current = os.fstat(fd), path.lstat()
    check_private(opened, path)
    check_private(current, path)
    if not os.path.samestat(opened, current):
        exc_type = StaleStateError if path.name in _FIXED_LOCKS else StateError
        raise exc_type(f"Mode B lease inode changed: {path.name}")
    return opened


@contextmanager
def registry_guard(path: Path, *, timeout: float, shared: bool = False) -> Iterator[os.stat_result]:
    """Serialize lease publication and removal against directory inspections."""
    fd = open_private(path, os.O_RDONLY if shared else os.O_RDWR)
    try:
        deadline = time.monotonic() + timeout
        while not _flock_try(fd, fcntl.LOCK_SH if shared else fcntl.LOCK_EX):
            if time.monotonic() >= deadline:
                raise LeaseBusy("Mode B lease registry is busy")
            time.sleep(0.001)
        yield _same_file(fd, path)
    finally:
        os.close(fd)


def _key_digest(kind: LeaseKind, key: str) -> str:
    if kind not in _LEASE_KINDS or not isinstance(key, str) or not key or "\0" in key or len(key) > 1024:
        raise ValueError("Invalid Mode B lease scope")
    return sha256(key.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class LeaseIdentity:
    device: int
    inode: int
    token: str

    def __post_init__(self) -> None:
        if (type(self.device) is not int or self.device < 0 or type(self.inode) is not int or self.inode <= 0
                or not isinstance(self.token, str) or re.fullmatch(r"[0-9a-f]{32}", self.token) is None):
            raise ValueError("Invalid lease identity")


@dataclass(frozen=True, slots=True)
class _LeaseRecord:
    key: str
    token: str
    owner_id: str | None
    claim_id: str | None
    claim_identity: LeaseIdentity | None = None


class Lease:
    """Keep this handle open across arm, the actual write and its receipt."""

    def __init__(self, registry: LeaseRegistry, maintain: int, fd: int, path: Path,
                 kind: LeaseKind, record: _LeaseRecord, identity: LeaseIdentity):
        self._registry, self._maintain, self._fd, self._path = registry, maintain, fd, path
        self._kind, self._record, self._identity = kind, record, identity

    @property
    def kind(self) -> LeaseKind:
        return self._kind

    @property
    def key(self) -> str:
        return self._record.key

    @property
    def owner_id(self) -> str | None:
        return self._record.owner_id

    @property
    def claim_id(self) -> str | None:
        return self._record.claim_id

    @property
    def identity(self) -> LeaseIdentity:
        return self._identity

    def verify(self) -> None:
        if self._fd < 0:
            raise StateError("Mode B lease is closed")
        if self.kind == "host":
            # The held exclusive lease already pins this record. Host leases
            # do not have the additional task/claim relationship to verify.
            self._registry.verify_fixed(self._maintain)
            self._registry._verify(self)
            return
        with self._registry._locked(self._maintain):
            self._registry._verify(self)
            if self.kind == "task" and self.claim_id is not None and not self._registry._claim_matches(self._record):
                raise StateError("Mode B task claim is no longer live")

    def _close_locked(self, *, timeout: float | None = None) -> None:
        if self._fd < 0:
            return
        with self._registry._locked(self._maintain, timeout=timeout):
            self._registry._verify(self)
            self._release_descriptor()
            self._path.unlink()

    def _release_descriptor(self) -> None:
        fcntl.flock(self._fd, fcntl.LOCK_UN)
        os.close(self._fd)
        self._fd = -1

    def __enter__(self) -> Lease:
        return self

    def __exit__(self, *_exc) -> None:
        self.release()

    def release(self, *, defer_cleanup: bool = False) -> None:
        if self._fd < 0:
            return
        try:
            self._close_locked(timeout=0 if defer_cleanup else None)
        except LeaseBusy:
            if not defer_cleanup:
                raise
            # Closing drops the kernel lock even when unlinking has to wait
            # for reap() or the next acquisition of this key.
        finally:
            if self._fd >= 0:
                os.close(self._fd)
                self._fd = -1
            os.close(self._maintain)
            self._maintain = -1

    close = release


def _generation_tag(generation: GenerationIdentity) -> str:
    return sha256(dump_json(asdict(generation)).encode()).hexdigest()[:32]


def _binding_marker(directory: Path, tag: str, provider: str) -> Path:
    return directory / f"{tag}.binding.{sha256(provider.encode()).hexdigest()}.lease"


def binding_pending(db, provider: str) -> bool:
    """Read the original root's fence even when a WAL snapshot is queried in a private copy."""
    from .modeb_schema import read_identity

    if db is None:
        return False
    root = getattr(db, "snapshot_root", None)
    if root is None:
        path = db.execute("PRAGMA database_list").fetchone()[2]
        if not path or Path(path).parent.name != "store":
            return False
        root = Path(path).parent.parent
    marker = _binding_marker(root / "locks", _generation_tag(read_identity(db)), provider)
    try:
        marker.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True


@dataclass(frozen=True)
class BindingFence:
    """Result of acquiring generation-scoped binding transition fences."""

    owned: frozenset[str]
    adopted: frozenset[str]
    busy: frozenset[str]


class LeaseRegistry:
    """Live resources are addressed by generation and canonical resource key."""

    def __init__(self, root: Path, generation: GenerationIdentity, *, timeout: float = 5):
        self.root = root
        self.generation = generation
        self.directory = root / "locks"
        self.maintenance_path = self.directory / "maintenance.lock"
        self.registry_path = self.directory / "registry.lock"
        info = self.registry_path.lstat()
        check_private(info, self.registry_path)
        self._registry_id = (info.st_dev, info.st_ino)
        self._timeout = timeout
        self._generation_tag = _generation_tag(generation)

    def pending_bindings(self, providers):
        return {p for p in providers if _binding_marker(self.directory, self._generation_tag, p).exists()}

    def recoverable_bindings(self, pending):
        """Only replay abandoned markers. Admission still honors every marker."""
        abandoned = set()
        with self._locked():
            for provider in pending:
                path = _binding_marker(self.directory, self._generation_tag, provider)
                try:
                    fd = open_private(path, os.O_RDONLY)
                except FileNotFoundError:
                    continue
                try:
                    if _flock_try(fd, fcntl.LOCK_SH):
                        abandoned.add(provider)
                finally:
                    os.close(fd)
        return abandoned

    @contextmanager
    def claim_abandoned_bindings(self, providers):
        """Claim only unlocked, abandoned binding markers and hold LOCK_EX through commit."""
        markers = {}
        claimed = set()
        try:
            with self._locked():
                for provider in providers:
                    path = _binding_marker(self.directory, self._generation_tag, provider)
                    try:
                        fd = open_private(path, os.O_RDWR)
                    except FileNotFoundError:
                        continue
                    try:
                        if not _flock_try(fd, fcntl.LOCK_EX):
                            os.close(fd)
                            continue
                        if not os.path.samestat(path.lstat(), os.fstat(fd)):
                            os.close(fd)
                            continue
                    except FileNotFoundError:
                        os.close(fd)
                        continue
                    except BaseException:
                        os.close(fd)
                        raise
                    markers[path] = fd
                    claimed.add(provider)
            yield frozenset(claimed)
            if not markers:
                return
            with self._locked():
                for path, fd in markers.items():
                    try:
                        if os.path.samestat(path.lstat(), os.fstat(fd)):
                            path.unlink()
                    except FileNotFoundError:
                        pass
                _sync_dir(self.directory)
        finally:
            for fd in markers.values():
                os.close(fd)

    @contextmanager
    def fence_bindings(self, providers, *, clear_on_success=True):
        """Publish empty, generation-scoped markers before waiting for the SQLite writer.

        Never overwrites a marker currently held by a live writer; adopts unlocked abandoned
        markers in place. A failed transaction leaves owned markers for retry, including after
        restart. Pin each inode so a committing observer cannot remove a newer observer's marker.
        """
        markers = {}
        owned = set()
        adopted = set()
        busy = set()
        try:
            with self._locked():
                created_any = False
                for provider in providers:
                    path = _binding_marker(self.directory, self._generation_tag, provider)
                    existing_fd = None
                    try:
                        existing_fd = open_private(path, os.O_RDWR)
                    except FileNotFoundError:
                        existing_fd = None
                    if existing_fd is not None:
                        try:
                            if _flock_try(existing_fd, fcntl.LOCK_EX) and os.path.samestat(
                                path.lstat(), os.fstat(existing_fd),
                            ):
                                markers[path] = existing_fd
                                owned.add(provider)
                                adopted.add(provider)
                                continue
                        except FileNotFoundError:
                            os.close(existing_fd)
                            existing_fd = None
                        except BaseException:
                            os.close(existing_fd)
                            raise
                        else:
                            os.close(existing_fd)
                            busy.add(provider)
                            continue
                    temp = self.directory / f"{self._generation_tag}.tmp.{uuid4().hex}.lease"
                    fd = open_private(temp, os.O_RDWR | os.O_CREAT | os.O_EXCL)
                    markers[path] = fd
                    owned.add(provider)
                    try:
                        # Keep ownership visible through COMMIT until marker removal.
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        os.replace(temp, path)
                        created_any = True
                    finally:
                        temp.unlink(missing_ok=True)
                if created_any:
                    _sync_dir(self.directory)
            yield BindingFence(frozenset(owned), frozenset(adopted), frozenset(busy))
            if not clear_on_success or not markers:
                return
            with self._locked():
                for path, fd in markers.items():
                    try:
                        if os.path.samestat(path.lstat(), os.fstat(fd)):
                            path.unlink()
                    except FileNotFoundError:
                        pass
                _sync_dir(self.directory)
        finally:
            for fd in markers.values():
                os.close(fd)

    def _path(self, kind: LeaseKind, key: str) -> Path:
        return self.directory / f"{self._generation_tag}.{kind}.{_key_digest(kind, key)}.lease"

    def known_file(self, name: str) -> bool:
        return known_lock_file(name, self._generation_tag)

    def verify_fixed(self, maintenance: int) -> None:
        try:
            root_info, dir_info = self.root.lstat(), self.directory.lstat()
            check_private(root_info, self.root, directory=True)
            check_private(dir_info, self.directory, directory=True)
            info = _same_file(maintenance, self.maintenance_path)
            # APFS can assign a new device number on remount. The live fd and path
            # must still agree and belong to this root's filesystem.
            if (info.st_dev != root_info.st_dev or info.st_dev != dir_info.st_dev
                    or info.st_ino != self.generation.lock_ino
                    or (sys.platform != "darwin" and info.st_dev != self.generation.lock_dev)):
                raise StaleStateError("Mode B maintenance lock identity changed")
            registry = self.registry_path.lstat()
            check_private(registry, self.registry_path)
            if (registry.st_dev, registry.st_ino) != self._registry_id or registry.st_dev != info.st_dev:
                raise StaleStateError("Mode B registry lock identity changed")
        except FileNotFoundError as exc:
            raise StaleStateError("Mode B fixed lock disappeared") from exc

    def _maintenance(self) -> int:
        try:
            fd = open_private(self.maintenance_path, os.O_RDONLY)
        except FileNotFoundError as exc:
            raise StaleStateError("Mode B maintenance lock disappeared") from exc
        try:
            if not _flock_try(fd, fcntl.LOCK_SH):
                raise LeaseBusy("Mode B state maintenance is in use")
            self.verify_fixed(fd)
            if os.path.lexists(self.root / "maintenance.json"):
                raise MaintenancePendingError("Mode B state maintenance is pending")
            return fd
        except BaseException:
            os.close(fd)
            raise

    @contextmanager
    def _locked(self, maintenance: int | None = None, *, timeout: float | None = None) -> Iterator[None]:
        owned = maintenance is None
        if maintenance is None:
            maintenance = self._maintenance()
        try:
            self.verify_fixed(maintenance)
            with registry_guard(self.registry_path, timeout=self._timeout if timeout is None else timeout) as info:
                if (info.st_dev, info.st_ino) != self._registry_id:
                    raise StaleStateError("Mode B registry lock identity changed")
                yield
        finally:
            if owned:
                os.close(maintenance)

    def _read_record(self, fd: int, path: Path, kind: LeaseKind) -> _LeaseRecord:
        _same_file(fd, path)
        return self._decode_record(fd, path, kind)

    def _decode_record(self, fd: int, path: Path, kind: LeaseKind) -> _LeaseRecord:
        try:
            fields = load_json(os.pread(fd, _MAX_RECORD + 1, 0).decode("utf-8"), limit=_MAX_RECORD)
            if not isinstance(fields, dict):
                raise ValueError("Invalid lease record")
            claim = fields.pop("claim_identity", None)
            record = _LeaseRecord(**fields, claim_identity=LeaseIdentity(**claim) if claim is not None else None)
            if (self._path(kind, record.key) != path
                    or not isinstance(record.token, str) or re.fullmatch(r"[0-9a-f]{32}", record.token) is None):
                raise ValueError("Invalid lease scope or token")
            return record
        except (ValueError, TypeError) as exc:
            raise StateError("Corrupt Mode B lease record") from exc

    def _verify(self, lease: Lease) -> None:
        if lease._registry is not self or lease._fd < 0:
            raise StateError("Mode B lease is closed or belongs to another registry")
        info = _same_file(lease._fd, lease._path)
        if ((info.st_dev, info.st_ino) != (lease.identity.device, lease.identity.inode)
                or self._read_record(lease._fd, lease._path, lease.kind) != lease._record):
            raise StateError("Mode B lease token or inode changed")

    def _live(self, kind: LeaseKind, path: Path) -> tuple[LeaseIdentity, _LeaseRecord] | None:
        try:
            fd = open_private(path, os.O_RDWR)
        except FileNotFoundError:
            return None
        try:
            info = _same_file(fd, path)
            if _flock_try(fd, fcntl.LOCK_SH):
                return None
            record = self._read_record(fd, path, kind)
            return LeaseIdentity(info.st_dev, info.st_ino, record.token), record
        finally:
            os.close(fd)

    def _claim_matches(self, task: _LeaseRecord) -> bool:
        if task.claim_identity is None:
            return False
        claim = self._live("claim", self._path("claim", task.key))
        return (claim is not None and claim[0] == task.claim_identity
                and (claim[1].owner_id, claim[1].claim_id) == (task.owner_id, task.claim_id))

    def try_claim(self, task_id: str, owner_id: str, *, claim_id: str | None = None) -> Lease | None:
        return self.try_acquire("claim", task_id, owner_id=owner_id, claim_id=claim_id or uuid4().hex)

    def try_acquire(self, kind: LeaseKind, key: str, *, owner_id: str | None = None,
                    claim: Lease | None = None, claim_id: str | None = None,
                    timeout: float | None = None) -> Lease | None:
        path = self._path(kind, key)
        for value in (owner_id, claim_id):
            if value is not None and (not isinstance(value, str) or not value or len(value) > 1024 or "\0" in value):
                raise ValueError("Invalid lease owner or claim")
        if kind == "claim" and (not owner_id or not claim_id) or kind != "claim" and claim_id is not None:
            raise ValueError("Claim leases must bind one owner and claim ID")
        if claim is not None and (kind != "task" or claim.kind != "claim" or claim.key != key):
            raise ValueError("Claim must reserve this task lease")
        maintenance = self._maintenance()
        fd, retained = None, False
        try:
            with self._locked(maintenance, timeout=timeout):
                if kind == "task":
                    if claim is not None:
                        self._verify(claim)
                        if owner_id is not None and owner_id != claim.owner_id:
                            raise StateError("Mode B claim belongs to another owner")
                        owner_id, claim_id = claim.owner_id, claim.claim_id
                    elif self._live("claim", self._path("claim", key)) is not None:
                        return None
                try:
                    previous = open_private(path, os.O_RDWR)
                except FileNotFoundError:
                    pass
                else:
                    try:
                        _same_file(previous, path)
                        if not _flock_try(previous, fcntl.LOCK_SH):
                            return None
                    finally:
                        os.close(previous)

                # Publish only a complete, exclusively locked inode. Readers of
                # the canonical path do not take the registry lock.
                temp = self.directory / f"{self._generation_tag}.tmp.{uuid4().hex}.lease"
                fd = os.open(temp, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
                try:
                    _same_file(fd, temp)
                    if not _flock_try(fd):
                        raise StateError("Unexpected contention on a fresh Mode B lease")
                    record = _LeaseRecord(key, uuid4().hex, owner_id, claim_id, claim.identity if claim else None)
                    raw = memoryview(dump_json(asdict(record), limit=_MAX_RECORD).encode())
                    while raw:
                        written = os.write(fd, raw)
                        if written <= 0:
                            raise StateError("Could not register Mode B lease")
                        raw = raw[written:]
                    if self._decode_record(fd, path, kind) != record:
                        raise StateError("Could not register Mode B lease")
                    os.fsync(fd)
                    os.replace(temp, path)
                except BaseException:
                    temp.unlink(missing_ok=True)
                    raise
                info = _same_file(fd, path)
                lease = Lease(self, maintenance, fd, path, kind, record,
                              LeaseIdentity(info.st_dev, info.st_ino, record.token))
                retained = True
                return lease
        finally:
            if not retained:
                if fd is not None:
                    os.close(fd)
                os.close(maintenance)

    def active_lease_matches(
        self, kind: LeaseKind, key: str, identity: LeaseIdentity, *,
        owner_id: str | None = None, claim_id: str | None = None,
    ) -> bool:
        try:
            with self._locked():
                live = self._live(kind, self._path(kind, key))
                if live is None or live[0] != identity:
                    return False
                record = live[1]
                if owner_id is not None and record.owner_id != owner_id:
                    return False
                if claim_id is not None and record.claim_id != claim_id:
                    return False
                return kind != "task" or record.claim_id is None or self._claim_matches(record)
        except (OSError, StateError, ValueError):
            return False  # A questionable pause must be charged as execution.

    def host_lease_matches(self, key: str, identity: LeaseIdentity) -> bool:
        """Probe a published host lease without contending for the registry."""
        path = self._path("host", key)
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return False
        try:
            info = os.fstat(fd)
            if info.st_nlink == 0:
                return False
            check_private(info, path)
            if (info.st_dev, info.st_ino) != (identity.device, identity.inode):
                return False
            # Under the registry, inspections and stale-file reclamation take
            # shared locks too. Only the actual lease holder takes LOCK_EX.
            if _flock_try(fd, fcntl.LOCK_SH):
                return False
            record = self._decode_record(fd, path, "host")
            current = path.lstat()
            check_private(current, path)
            return os.path.samestat(info, current) and record.token == identity.token
        except FileNotFoundError:
            return False  # The holder released and unlinked this lease.
        finally:
            os.close(fd)

    def reap(self) -> int:
        """Inspect and reclaim inactive generation-local leases, never by age."""
        removed = 0
        # Scan outside the critical section. Every candidate is reopened and
        # rechecked under registry; a busy fd never leaves the critical section.
        paths = tuple(self.directory.iterdir())
        for path in paths:
            if path.name in _FIXED_LOCKS:
                continue
            match = _LOCK_NAME.fullmatch(path.name)
            if match is None or match["generation"] != self._generation_tag:
                raise UnsafeStatePath(f"Unexpected Mode B lock: {path.name}")
            if match["kind"] == "binding":
                continue  # A committed generation advance, not process exit, retires this fence.
            with self._locked():
                try:
                    fd = open_private(path, os.O_RDWR)
                except FileNotFoundError:
                    continue
                try:
                    _same_file(fd, path)
                    if not _flock_try(fd, fcntl.LOCK_SH):
                        continue
                    if match["kind"] == "task":
                        claim_path = self.directory / path.name.replace(".task.", ".claim.", 1)
                        if self._live("claim", claim_path) is not None:
                            continue
                    path.unlink()
                    removed += 1
                finally:
                    os.close(fd)
        return removed
