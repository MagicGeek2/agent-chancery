"""Short registry sections and process-owned flock leases for mode-b/1."""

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

from . import StateError, UnsafeStatePath, _check_private, _flock_try
from .modeb_schema import GenerationIdentity, dump_json, load_json


LeaseKind = Literal["task", "claim", "admission", "policy", "host"]
_LEASE_KINDS = ("task", "claim", "admission", "policy", "host")
_FIXED_LOCKS = {"maintenance.lock", "registry.lock"}
_MAX_RECORD = 8192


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
        raise StateError(f"Mode B lease inode changed: {path.name}")
    return opened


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
        with self._registry._locked(self._maintain):
            self._registry._verify(self)
            if self.kind == "task" and self.claim_id is not None and not self._registry._claim_matches(self._record):
                raise StateError("Mode B task claim is no longer live")

    def _close_locked(self) -> None:
        if self._fd < 0:
            return
        with self._registry._locked(self._maintain):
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

    def release(self) -> None:
        if self._fd < 0:
            return
        try:
            self._close_locked()
        finally:
            if self._fd >= 0:
                os.close(self._fd)
                self._fd = -1
            os.close(self._maintain)
            self._maintain = -1

    close = release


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
        self._generation_tag = sha256(dump_json(asdict(generation)).encode()).hexdigest()[:32]
        kinds = "|".join(_LEASE_KINDS)
        self._name = re.compile(rf"{self._generation_tag}\.({kinds})\.([0-9a-f]{{64}})\.lease")

    def _path(self, kind: LeaseKind, key: str) -> Path:
        return self.directory / f"{self._generation_tag}.{kind}.{_key_digest(kind, key)}.lease"

    def known_file(self, name: str) -> bool:
        return name in _FIXED_LOCKS or self._name.fullmatch(name) is not None

    def verify_fixed(self, maintenance: int) -> None:
        root_info, dir_info = self.root.lstat(), self.directory.lstat()
        check_private(root_info, self.root, directory=True)
        check_private(dir_info, self.directory, directory=True)
        info = _same_file(maintenance, self.maintenance_path)
        # APFS can assign a new device number on remount. The live fd and path
        # must still agree and belong to this root's filesystem.
        if (info.st_dev != root_info.st_dev or info.st_dev != dir_info.st_dev
                or info.st_ino != self.generation.lock_ino
                or (sys.platform != "darwin" and info.st_dev != self.generation.lock_dev)):
            raise StateError("Mode B maintenance lock identity changed")
        registry = self.registry_path.lstat()
        check_private(registry, self.registry_path)
        if (registry.st_dev, registry.st_ino) != self._registry_id or registry.st_dev != info.st_dev:
            raise StateError("Mode B registry lock identity changed")

    def _maintenance(self) -> int:
        fd = open_private(self.maintenance_path, os.O_RDONLY)
        try:
            if not _flock_try(fd, fcntl.LOCK_SH):
                raise StateError("Mode B state maintenance is in use")
            self.verify_fixed(fd)
            if os.path.lexists(self.root / "maintenance.json"):
                raise StateError("Mode B state maintenance is pending")
            return fd
        except BaseException:
            os.close(fd)
            raise

    @contextmanager
    def _locked(self, maintenance: int | None = None) -> Iterator[None]:
        owned = maintenance is None
        if maintenance is None:
            maintenance = self._maintenance()
        try:
            self.verify_fixed(maintenance)
            fd = open_private(self.registry_path, os.O_RDWR)
            try:
                deadline = time.monotonic() + self._timeout
                while not _flock_try(fd):
                    if time.monotonic() >= deadline:
                        raise StateError("Mode B lease registry is busy")
                    time.sleep(0.001)
                info = _same_file(fd, self.registry_path)
                if (info.st_dev, info.st_ino) != self._registry_id:
                    raise StateError("Mode B registry lock identity changed")
                yield
            finally:
                os.close(fd)
        finally:
            if owned:
                os.close(maintenance)

    def _read_record(self, fd: int, path: Path, kind: LeaseKind) -> _LeaseRecord:
        _same_file(fd, path)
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
            if _flock_try(fd):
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
                    claim: Lease | None = None, claim_id: str | None = None) -> Lease | None:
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
            with self._locked(maintenance):
                if kind == "task":
                    if claim is not None:
                        self._verify(claim)
                        if owner_id is not None and owner_id != claim.owner_id:
                            raise StateError("Mode B claim belongs to another owner")
                        owner_id, claim_id = claim.owner_id, claim.claim_id
                    elif self._live("claim", self._path("claim", key)) is not None:
                        return None
                fresh = False
                try:
                    fd = open_private(path, os.O_RDWR | os.O_CREAT | os.O_EXCL)
                    fresh = True
                except FileExistsError:
                    fd = open_private(path, os.O_RDWR)
                if not _flock_try(fd):
                    os.close(fd)
                    fd = None
                    return None
                if not fresh:
                    # An unlocked generation-local file is left by a dead holder.
                    _same_file(fd, path)
                    os.close(fd)
                    fd = None
                    path.unlink()
                    fd = open_private(path, os.O_RDWR | os.O_CREAT | os.O_EXCL)
                    if not _flock_try(fd):
                        raise StateError("Unexpected contention on a fresh Mode B lease")
                info = _same_file(fd, path)
                record = _LeaseRecord(key, uuid4().hex, owner_id, claim_id, claim.identity if claim else None)
                raw = dump_json(asdict(record), limit=_MAX_RECORD).encode()
                if os.write(fd, raw) != len(raw) or self._read_record(fd, path, kind) != record:
                    raise StateError("Could not register Mode B lease")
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

    def reap(self) -> int:
        """Inspect and reclaim inactive generation-local leases, never by age."""
        removed = 0
        # Scan outside the critical section. Every candidate is reopened and
        # rechecked under registry; a busy fd never leaves the critical section.
        paths = tuple(self.directory.iterdir())
        for path in paths:
            match = self._name.fullmatch(path.name)
            if match is None:
                if path.name not in _FIXED_LOCKS:
                    raise UnsafeStatePath(f"Unexpected Mode B lock: {path.name}")
                continue
            with self._locked():
                try:
                    fd = open_private(path, os.O_RDWR)
                except FileNotFoundError:
                    continue
                try:
                    _same_file(fd, path)
                    if not _flock_try(fd):
                        continue
                    if match[1] == "task":
                        claim_path = path.with_name(f"{self._generation_tag}.claim.{match[2]}.lease")
                        if self._live("claim", claim_path) is not None:
                            continue
                    path.unlink()
                    removed += 1
                finally:
                    os.close(fd)
        return removed
