"""Private, immutable receipts at the task-lock release boundary."""

from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
import io
import os
import sys
from uuid import uuid4

from . import StateError, _check_private, _check_task_id, _flock_try, _maintenance_lock_on_root, _validate_lock_identity
from .archive import _hex, digest_stream, json_bytes, parse_json


DIRECTORY = "retirement"
_MAX_RECEIPT = 256 * 1024
_PHASES = {"prepared", "released", "resources", "unconfirmed"}


class InvalidRetirement(StateError):
    pass


def artifact_name(name):
    key, dot, phase = name.partition(".")
    return dot and _hex(key) and (phase in _PHASES or phase.startswith("tmp-") and _hex(phase[4:], 32))


def generation(root_id, install_epoch, state_root_id, lock):
    return {"root_id": root_id, "install_epoch": install_epoch, "state_root_id": state_root_id,
            "device": lock.st_dev, "inode": lock.st_ino}


def receipt_id(origin, provider, task_id, epoch):
    return sha256(json_bytes([origin, provider, task_id, epoch])).hexdigest()


@contextmanager
def directory(store, *, create=False):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(store, flags)
    try:
        _check_private(os.fstat(parent), store, directory=True)
        if create:
            try:
                os.mkdir(DIRECTORY, mode=0o700, dir_fd=parent)
            except FileExistsError:
                pass
            else:
                os.fsync(parent)
        try:
            fd = os.open(DIRECTORY, flags, dir_fd=parent)
        except FileNotFoundError:
            if create:
                raise
            yield None
            return
        try:
            _check_private(os.fstat(fd), DIRECTORY, directory=True)
            yield fd
        finally:
            os.close(fd)
    finally:
        os.close(parent)


def _open(directory_fd, name, flags):
    fd = os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=directory_fd)
    try:
        _check_private(os.fstat(fd), name)
        return fd
    except BaseException:
        os.close(fd)
        raise


def _facts(key, phase, data):
    return json_bytes({"schema": 1, "id": key, "phase": phase, **data})


def _install(directory_fd, key, phase, raw, *, lease=False):
    name, temporary = f"{key}.{phase}", f"{key}.tmp-{uuid4().hex}"
    fd = _open(directory_fd, temporary, os.O_RDWR | os.O_CREAT | os.O_EXCL)
    keep = False
    try:
        if lease and not _flock_try(fd):
            raise InvalidRetirement("Could not lock the prepared retirement receipt")
        with os.fdopen(os.dup(fd), "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, name, src_dir_fd=directory_fd, dst_dir_fd=directory_fd, follow_symlinks=False)
        os.unlink(temporary, dir_fd=directory_fd)
        os.fsync(directory_fd)
        keep = lease
        return fd if keep else None
    finally:
        if not keep:
            os.close(fd)
        with suppress(FileNotFoundError):
            os.unlink(temporary, dir_fd=directory_fd)


def _read(fd, key, phase):
    raw = os.pread(fd, _MAX_RECEIPT + 1, 0)
    if len(raw) > _MAX_RECEIPT:
        raise InvalidRetirement("Oversized retirement receipt")
    try:
        data = parse_json(raw)
        if not isinstance(data, dict) or (data.get("schema"), data.get("id"), data.get("phase")) != (1, key, phase):
            raise ValueError
    except (ValueError, RecursionError) as exc:
        raise InvalidRetirement("Invalid retirement receipt envelope") from exc
    return raw, data


def _stamp(value):
    return isinstance(value, str) and datetime.fromisoformat(value).utcoffset() is not None


def _validate_prepared(key, data):
    try:
        origin, evidence = data["generation"], data["evidence"]
        binding = evidence["binding"]
        provider, task, epoch = binding["provider"], binding["task_id"], binding["owner_epoch"]
        _check_task_id(task)
        _validate_lock_identity(data["lock_identity"])
        if (set(origin) != {"root_id", "install_epoch", "state_root_id", "device", "inode"}
                or not isinstance(origin["root_id"], str) or not _hex(origin["state_root_id"], 32)
                or any(type(origin[field]) is not int for field in ("install_epoch", "device", "inode"))
                or provider not in {"codex", "kimi", "dsh", "agy"} or type(epoch) is not int or epoch < 1
                or not isinstance(binding.get("operation_id"), str) or not isinstance(data["owner_id"], str)
                or not _stamp(evidence["observed_at"]) or binding["state_root_id"] != origin["state_root_id"]
                or receipt_id(origin, provider, task, epoch) != key
                or not isinstance(data["resources"], dict)
                or any(binding.get(field) is not None and not isinstance(binding[field], str) for field in (
                    "connection_id", "turn_id", "native_session_id", "native_turn_id",
                ))):
            raise ValueError
        if (source := data["source"]) is not None:
            if (not isinstance(source, dict) or not _hex(source.get("sha256")) or (
                    provider == "codex" and (type(source.get("event_id")) is not int or not binding.get("turn_id"))
                    or provider != "codex" and (type(source.get("seq")) is not int or not binding.get("turn_id")))):
                raise ValueError
    except (KeyError, TypeError, ValueError, StateError) as exc:
        raise InvalidRetirement("Invalid prepared retirement scope") from exc


@dataclass
class Receipt:
    key: str
    prepared: dict
    digest: str
    released_at: str | None = None
    resource_failed: bool = False
    resource_error: Exception | None = None

    @property
    def binding(self):
        return self.prepared["evidence"]["binding"]

    def seal(self, directory_fd, released_at):
        _install(directory_fd, self.key, "released", _facts(self.key, "released", {
            "prepared_sha256": self.digest, "write_released_at": released_at,
        }))
        self.released_at = released_at

    def remember_resource_failure(self, directory_fd):
        _install(directory_fd, self.key, "unconfirmed", _facts(self.key, "unconfirmed", {
            "prepared_sha256": self.digest, "write_released_at": self.released_at,
        }))
        self.resource_failed = True

    def acknowledge(self, directory_fd):
        # Remove the seal only after SQLite committed and read it back. A
        # prepared file surviving this unlink still has a durable spent marker.
        for phase in ("released", "unconfirmed", "prepared"):
            with suppress(FileNotFoundError):
                os.unlink(f"{self.key}.{phase}", dir_fd=directory_fd)
        os.fsync(directory_fd)


@contextmanager
def prepare(directory_fd, origin, owner, lock_identity, evidence, resources, *, source=None):
    binding = evidence["binding"]
    key = receipt_id(origin, binding["provider"], binding["task_id"], binding["owner_epoch"])
    resources = resources.copy()
    if (children := resources.pop("codex_child_processes", None)) is not None:
        raw_children = json_bytes(children)
        if len(raw_children) > 32 * 1024:
            _install(directory_fd, key, "resources", raw_children)
            resources["child_processes_ref"] = {
                "file_rel": f"{DIRECTORY}/{key}.resources", "bytes": len(raw_children),
                "sha256": sha256(raw_children).hexdigest(),
            }
        else:
            resources["codex_child_processes"] = children
    raw = _facts(key, "prepared", {"generation": origin, "owner_id": owner, "lock_identity": lock_identity,
                                  "evidence": evidence, "resources": resources, "source": source})
    if len(raw) > _MAX_RECEIPT:
        raise InvalidRetirement("Oversized prepared retirement receipt")
    data = parse_json(raw)
    _validate_prepared(key, data)
    fd = _install(directory_fd, key, "prepared", raw, lease=True)
    try:
        yield Receipt(key, data, sha256(raw).hexdigest())
    finally:
        os.close(fd)


def _resource_bytes(directory_fd, name, ref, output=None):
    if (not isinstance(ref, dict) or ref.get("file_rel") != f"{DIRECTORY}/{name}"
            or type(ref.get("bytes")) is not int or ref["bytes"] < 0 or not _hex(ref.get("sha256"))):
        raise InvalidRetirement("Invalid retirement resource reference")
    with os.fdopen(_open(directory_fd, name, os.O_RDONLY), "rb") as stream:
        if (os.fstat(stream.fileno()).st_size != ref["bytes"]
                or digest_stream(stream, size=ref["bytes"], output=output) != (ref["bytes"], ref["sha256"])
                or stream.read(1)):
            raise InvalidRetirement("Retirement resource bytes differ from the prepared receipt")


def child_processes(store, ref):
    prefix, name = ref["file_rel"].split("/", 1)
    if prefix != DIRECTORY or not artifact_name(name) or not name.endswith(".resources"):
        raise InvalidRetirement("Invalid retirement resource path")
    with directory(store) as directory_fd, io.BytesIO() as output:
        if directory_fd is None:
            raise InvalidRetirement("Missing retirement resource directory")
        _resource_bytes(directory_fd, name, ref, output)
        result = parse_json(output.getvalue())
        if not isinstance(result, list) or any(not isinstance(child, dict) or "role" not in child for child in result):
            raise InvalidRetirement("Invalid retirement process tree")
        return result


def _optional_stage(directory_fd, key, phase):
    try:
        fd = _open(directory_fd, f"{key}.{phase}", os.O_RDONLY)
    except FileNotFoundError:
        return None
    try:
        return _read(fd, key, phase)[1]
    finally:
        os.close(fd)


def _matches_origin(root, origin, recorded):
    return origin == recorded or (
        sys.platform == "darwin"
        and origin == recorded | {"device": origin["device"]}
        and _maintenance_lock_on_root(root, origin["device"], origin["inode"])
    )


def drifted_keys(directory_fd, root, origin, scope):
    """Find pre-reboot IDs when the current device hashes to a different key."""
    if sys.platform != "darwin":
        return
    with os.scandir(directory_fd) as entries:
        for entry in entries:
            key, _, phase = entry.name.partition(".")
            if phase != "prepared" or not artifact_name(entry.name):
                continue
            try:
                # The prepared bytes are immutable after publication. Read
                # the binding even if another service holds the replay lease.
                fd = _open(directory_fd, entry.name, os.O_RDONLY)
                try:
                    _, data = _read(fd, key, phase)
                finally:
                    os.close(fd)
                _validate_prepared(key, data)
            except (OSError, StateError):
                continue
            binding, recorded = data["evidence"]["binding"], data["generation"]
            if ((binding["provider"], binding["task_id"], binding["owner_epoch"]) == scope
                    and recorded["device"] != origin["device"] and _matches_origin(root, origin, recorded)):
                yield key


@contextmanager
def load(directory_fd, key, *, root, origin, on_leased=None):
    try:
        fd = _open(directory_fd, f"{key}.prepared", os.O_RDONLY)
    except FileNotFoundError:
        yield None
        return
    try:
        if not _flock_try(fd):
            if on_leased is not None:
                on_leased()
            yield None
            return
        raw, data = _read(fd, key, "prepared")
        _validate_prepared(key, data)
        if not _matches_origin(root, origin, data["generation"]):
            yield None
            return
        receipt = Receipt(key, data, sha256(raw).hexdigest())
        if seal := _optional_stage(directory_fd, key, "released"):
            try:
                released_at = seal.get("write_released_at")
                if seal.get("prepared_sha256") != receipt.digest or not _stamp(released_at):
                    raise ValueError
            except ValueError as exc:
                raise InvalidRetirement("Retirement release seal does not match its prepared receipt") from exc
            receipt.released_at = released_at
            if failure := _optional_stage(directory_fd, key, "unconfirmed"):
                if (failure.get("prepared_sha256"), failure.get("write_released_at")) != (receipt.digest, released_at):
                    raise InvalidRetirement("Retirement resource failure does not match its release seal")
                receipt.resource_failed = True
        if receipt.released_at is not None and (ref := receipt.prepared["resources"].get("child_processes_ref")):
            try:
                _resource_bytes(directory_fd, f"{receipt.key}.resources", ref)
            except (OSError, StateError) as exc:
                receipt.resource_error = exc
        yield receipt
    finally:
        os.close(fd)



def migration_blockers(store, db):
    """Check retirement witnesses against their committed receipts without replaying them."""
    blocked = []
    with directory(store) as directory_fd:
        if directory_fd is None:
            return blocked
        ledger = db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='retirement_replay'").fetchone()
        for name in sorted(os.listdir(directory_fd)):
            if not artifact_name(name):
                blocked.append({"reason": "unknown_retirement_artifact", "file": name})
                continue
            key, _, phase = name.partition(".")
            if phase != "prepared":
                if phase.startswith("tmp-") or _optional_stage(directory_fd, key, "prepared") is None:
                    blocked.append({"reason": "unresolved_retirement_artifact", "file": name})
                continue
            with os.fdopen(_open(directory_fd, name, os.O_RDONLY), "rb") as file:
                raw, data = _read(file.fileno(), key, "prepared")
            _validate_prepared(key, data)
            binding = data["evidence"]["binding"]
            applied = db.execute("SELECT phase,sha256 FROM retirement_replay WHERE receipt_id=?", (key,)).fetchone() if ledger else None
            seal = _optional_stage(directory_fd, key, "released")
            digest = sha256(raw).hexdigest()
            if (not applied or tuple(applied) != ("released", digest) or seal is None
                    or seal.get("prepared_sha256") != digest or not _stamp(seal.get("write_released_at"))):
                blocked.append({"reason": "unreplayed_retirement_witness", "id": key, "task_id": binding["task_id"],
                                "operation_id": binding["operation_id"]})
    return blocked
