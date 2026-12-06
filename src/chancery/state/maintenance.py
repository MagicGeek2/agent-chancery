"""Exclusive state backup and crash-recoverable installation."""

from contextlib import contextmanager
import base64
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import plistlib
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
from uuid import uuid4
import zlib

from chancery.usage.ledger import cleanup_usage_staging, unreferenced_usage_evidence

from . import (DATABASE, SCHEMA_VERSION, STATE_IN_USE, InvalidStateRoot, StateError, _check_private, _ensure_dir, _flock_try, _open_private,
               _open_state_root, _sync_dir, _validated_root)
from .archive import _hex, archived_policy, file_facts, json_bytes, parse_json, read_archive, write_archive
from .codex_extension import recover_cold_restore
from .generation import (_connect, checkpoint, create_layout, inspect_generation, private_files, stage_task_locks,
                         sync_generation, update_stage, verify_compacted_codex_cut, verify_task_locks)
from .journal import JournalCorrupt
from .policy_file import POLICY, parse_policy, write_policy


MARKER = "maintenance.json"
MARKER_SCHEMA = "chancery-state-maintenance.v1"
ERRORS = (OSError, EOFError, ValueError, sqlite3.Error, tarfile.TarError, zlib.error, JournalCorrupt)
MIN_SQLITE_PAGE_BYTES = 512
WAL_HEADER_BYTES = 32
WAL_FRAME_HEADER_BYTES = 24


@contextmanager
def _exclusive(root, *, create=False):
    fd = _open_state_root(root, create=create)
    try:
        if not _flock_try(fd):
            raise StateError(STATE_IN_USE)
        yield fd
    finally:
        os.close(fd)


def usage_evidence_orphans(root, *, remove=False):
    """Return the count and logical bytes of orphan usage blobs, optionally removing them."""
    root = _validated_root(root)
    with _exclusive(root):
        if _present(root / MARKER):
            raise StateError("Unfinished state maintenance. Run state recover first.")
        store = root / "store"
        _check_private(store.lstat(), store, directory=True)
        # Include committed WAL entries when computing the live reference set.
        for suffix in ("-wal", "-shm"):
            sidecar = store / (DATABASE + suffix)
            if _present(sidecar):
                _check_private(sidecar.lstat(), sidecar)
        with _connect(store) as db, db:
            db.execute("BEGIN")
            return unreferenced_usage_evidence(db, store, remove=remove)


def _external(root, path, *, writing_backup=False):
    configured = Path(os.path.abspath(Path(path).expanduser()))
    resolved = configured.resolve()
    if writing_backup:
        # Resolved paths can still use different spellings on a case-insensitive volume.
        ancestor = _existing(resolved)
        if configured.is_relative_to(root) or resolved.is_relative_to(root) or (
            root.exists() and any(root.samefile(parent) for parent in (ancestor, *ancestor.parents))
        ):
            raise StateError("Choose a backup directory outside the state directory.")
    for candidate in (configured, resolved):
        if candidate == root:
            raise StateError("Backup path must stay outside the managed state locations")
        if candidate.is_relative_to(root):
            first = candidate.relative_to(root).parts[0]
            if first in ("store", "locks", MARKER) or first.startswith(".maintenance-"):
                raise StateError("Backup path must stay outside the managed state locations")
    return configured.parent.resolve() / configured.name


def _existing(path):
    while not path.exists():
        path = path.parent
    return path


def _apfs_space(path):
    """Return the container and its shared free space for a local APFS volume."""
    try:
        filesystem = subprocess.run(["/bin/df", "-P", str(path)], capture_output=True, text=True,
                                    check=True, timeout=5).stdout.splitlines()[-1].split()[0]
        if not filesystem.startswith("/dev/disk"):
            return None
        info = plistlib.loads(subprocess.run(["/usr/sbin/diskutil", "info", "-plist", filesystem],
                                            capture_output=True, check=True, timeout=5).stdout)
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return None
    if isinstance(container := info.get("APFSContainerReference"), str):
        free = info.get("APFSContainerFree")
        if type(free) is int:
            return container, free
    return None


def _space(allocations, data_bytes):
    volumes = {}
    for role, path, amount in allocations:
        parent = _existing(path)
        row = volumes.setdefault(parent.stat().st_dev, {"path": parent, "roles": [], "bytes": 0})
        row["roles"].append(role)
        row["bytes"] += amount
    margin = max(1024 * 1024, (data_bytes + 9) // 10)
    pools = {}
    for row in volumes.values():
        available = shutil.disk_usage(row["path"]).free
        if available < row["bytes"] + margin:
            roles = ", ".join(row["roles"])
            raise StateError(f"Insufficient disk space for {roles}: need {row['bytes'] + margin}, available {available}")
        if sys.platform == "darwin" and len(volumes) > 1 and (pool := _apfs_space(row["path"])):
            device, free = pool
            combined = pools.setdefault(device, {"bytes": 0, "free": free, "roles": []})
            combined["bytes"] += row["bytes"]
            combined["free"] = min(combined["free"], free)
            combined["roles"].extend(row["roles"])
    for pool in pools.values():
        needed = pool["bytes"] + margin
        if needed > pool["free"]:
            roles = ", ".join(pool["roles"])
            raise StateError(f"Insufficient disk space for {roles}: need {needed}, available {pool['free']} in APFS container")


def _tree_size(store):
    logical = allocated = database = wal = 0
    seen = set()
    for path, info in private_files(store):
        logical += info.st_size
        identity = info.st_dev, info.st_ino
        if identity not in seen:
            seen.add(identity)
            allocated += info.st_blocks * 512
        if path == store / DATABASE:
            database = info.st_size
        if path == store / (DATABASE + "-wal"):
            wal = info.st_size
    return logical, allocated, database + wal, wal


def _archive_size(manifest):
    return sum(row["bytes"] for row in manifest["files"])


def _descriptor(value):
    return (isinstance(value, dict) and set(value) == {"root_id", "install_epoch", "sha256"}
            and isinstance(value["root_id"], str) and bool(value["root_id"])
            and type(value["install_epoch"]) is int and value["install_epoch"] > 0 and _hex(value["sha256"]))


def _archive_ref(path):
    size, digest = file_facts(path)
    return {"path": str(path), "bytes": size, "sha256": digest}


def _verify_archive_ref(root, reference):
    if (not isinstance(reference, dict) or set(reference) != {"path", "bytes", "sha256"}
            or not isinstance(reference["path"], str) or not Path(reference["path"]).is_absolute()
            or type(reference["bytes"]) is not int or reference["bytes"] <= 0 or not _hex(reference["sha256"])):
        raise StateError("Invalid retained archive reference in maintenance marker")
    path = _external(root, reference["path"])
    if file_facts(path) != (reference["bytes"], reference["sha256"]):
        raise StateError("Retained maintenance archive changed")
    return path, read_archive(path)


def _paths(root, token):
    return tuple(root / f".maintenance-{token}.{suffix}" for suffix in ("new", "old", "locks", "rollback"))


def _mark(root, marker):
    path = root / f".maintenance-{marker['token']}.marker"
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        with os.fdopen(_open_private(path, flags), "wb") as stream:
            stream.write(json_bytes(marker))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(path, root / MARKER)
        _sync_dir(root)
    finally:
        path.unlink(missing_ok=True)


def _read_marker(root):
    with os.fdopen(_open_private(root / MARKER, os.O_RDONLY), "rb") as stream:
        value = parse_json(stream.read())
    if (not isinstance(value, dict) or value.get("schema") != MARKER_SCHEMA or not _hex(value.get("token"), 32)):
        raise StateError("Unclassifiable state maintenance marker")
    if value.get("phase") == "staging":
        if set(value) != {"schema", "phase", "token", "old"} or not _descriptor(value["old"]):
            raise StateError("Unclassifiable state maintenance marker")
        return value
    if (value.get("phase") not in ("prepared", "installed") or not _descriptor(value.get("new"))
            or "old" not in value or "rollback" not in value or "input" not in value
            or (value["old"] is not None and not _descriptor(value["old"]))
            or (value["old"] is None) != (value["rollback"] is None)
            or (value["old"] is None and value["input"] is None)
            or (value["old"] is not None
                and (value["old"]["root_id"] != value["new"]["root_id"]
                     or value["old"]["install_epoch"] >= value["new"]["install_epoch"]))):
        raise StateError("Unclassifiable state maintenance marker")
    return value


def check_marker(root):
    """Reject an invalid marker while still holding the shared coordination lock."""
    try:
        _read_marker(root)
    except (*ERRORS, StateError) as exc:
        raise StateError(f"Unfinished state maintenance: {exc}") from exc


def _rename(root, old, new):
    os.rename(old, new)
    _sync_dir(root)


def _present(path):
    return os.path.lexists(path)


def _matches(path, expected):
    if expected is None:
        return not _present(path)
    try:
        return inspect_generation(path, exact=False).descriptor == expected
    except (*ERRORS, StateError):
        return False


def _extract(archive, destination, manifest):
    _ensure_dir(destination)
    create_layout(destination)
    read_archive(archive, destination, expected_manifest=manifest)
    data = inspect_generation(destination, exact=True)
    identity = {key: manifest[key] for key in ("root_id", "install_epoch")}
    expected_files = sorted(manifest["files"], key=lambda row: row["path"])
    if (data.identity != identity or list(data.files) != expected_files
            or data.schema_version != manifest["schema_version"]):
        raise StateError("State archive does not match its SQLite generation")
    if any(manifest["cut"].get(key) != value for key, value in data.cut.items()):
        raise StateError("State archive cut does not match its SQLite generation")
    return data


def _clean_locks(root, staged, *, activate):
    if not _present(staged):
        return
    _check_private(staged.lstat(), staged, directory=True)
    for source in staged.iterdir():
        info = source.lstat()
        _check_private(info, source)
        if not source.name.startswith("task-") or not source.name.endswith(".lock"):
            raise StateError("Invalid staged task lock")
        target = root / "locks" / source.name
        if not _present(target):
            if activate:
                os.link(source, target, follow_symlinks=False)
        else:
            current = target.lstat()
            _check_private(current, target)
            if not os.path.samestat(info, current):
                raise StateError("A staged task lock conflicts with an existing lock")
            if not activate:
                target.unlink()
    _sync_dir(root / "locks")


def _clean_marker(root, token, *paths):
    for path in paths:
        if _present(path):
            _check_private(path.lstat(), path, directory=True)
            shutil.rmtree(path)
    temporary = root / f".maintenance-{token}.marker"
    if _present(temporary):
        _check_private(temporary.lstat(), temporary)
        temporary.unlink()
    _sync_dir(root)
    (root / MARKER).unlink()
    _sync_dir(root)


def _preserve_path(root, path, preserved):
    retained = root / f".maintenance-preserved-{uuid4().hex}"
    _rename(root, path, retained)
    preserved.append(retained.name)


def _vacate_store(root, store, staged, expected, preserved):
    if not _present(store):
        return
    if not _present(staged) and _matches(store, expected):
        _rename(root, store, staged)
    else:
        _preserve_path(root, store, preserved)


def _apply_archived_policy(root, manifest):
    policy = archived_policy(manifest) if manifest is not None else None
    if policy is not None:
        write_policy(root, policy)
    elif _present(root / POLICY):
        (root / POLICY).unlink()
        _sync_dir(root)


def _recover(root):
    store = root / "store"
    if not _present(root / MARKER):
        usage = store / "usage"
        evidence = usage / "evidence"
        if _present(evidence):
            for directory in (store, usage, evidence):
                _check_private(directory.lstat(), directory, directory=True)
            cleanup_usage_staging(store)
        return {"status": "no_interrupted_maintenance"}
    marker = _read_marker(root)
    token = marker["token"]
    staged, retired, lock_stage, rollback_stage = _paths(root, token)
    if marker["phase"] == "staging":
        # The installer cannot move the original until the prepared marker is durable.
        if any(map(_present, (retired, lock_stage, rollback_stage))) or not _matches(store, marker["old"]):
            raise StateError("Original state does not match interrupted compaction")
        verify_task_locks(root, inspect_generation(store, exact=False).locks)
        _clean_marker(root, token, staged)
        return {"status": "original_state_retained", "generation": marker["old"], "preserved": []}
    rollback = _verify_archive_ref(root, marker["rollback"]) if marker["rollback"] is not None else None
    source = _verify_archive_ref(root, marker["input"]) if marker["input"] is not None else rollback

    if marker["phase"] == "installed" and _matches(store, marker["new"]):
        verify_task_locks(root, inspect_generation(store, exact=True).locks)
        if source is not None:
            _apply_archived_policy(root, source[1])
        _clean_marker(root, token, retired, staged, lock_stage, rollback_stage)
        return {"status": "prepared_state_installed", "generation": marker["new"]}

    old = marker["old"]
    preserved = []
    if old is None:
        _vacate_store(root, store, staged, marker["new"], preserved)
        _clean_locks(root, lock_stage, activate=False)
        status = "empty_root_restored"
    elif _matches(store, old):
        verify_task_locks(root, inspect_generation(store, exact=False).locks)
        status = "original_state_retained"
    else:
        if _matches(retired, old):
            candidate = retired
        else:
            if _present(rollback_stage) and not _matches(rollback_stage, old):
                _preserve_path(root, rollback_stage, preserved)
            if not _present(rollback_stage):
                archive, manifest = rollback
                _space((("rollback stage", root, _archive_size(manifest)),), _archive_size(manifest))
                _extract(archive, rollback_stage, manifest)
                sync_generation(rollback_stage)
            if not _matches(rollback_stage, old):
                raise StateError("Rollback generation does not match the recorded original")
            candidate = rollback_stage
        verify_task_locks(root, inspect_generation(candidate, exact=False).locks)
        _vacate_store(root, store, staged, marker["new"], preserved)
        _rename(root, candidate, store)
        if not _matches(store, old):
            raise StateError("Original state failed readback after restoration")
        status = "original_state_restored"
    if _present(retired) and not _matches(retired, old):
        _preserve_path(root, retired, preserved)
    _apply_archived_policy(root, rollback[1] if rollback is not None else None)
    _clean_marker(root, token, retired, staged, lock_stage, rollback_stage)
    return {"status": status, "generation": old, "preserved": preserved}


def recover_locked(root):
    """Converge an interrupted generation while holding the fixed exclusive lock."""
    try:
        return _recover(root)
    except ERRORS as exc:
        raise StateError(f"Unable to recover state maintenance: {exc}") from exc


def _deduplicate(stage, files):
    seen = {}
    for row in files:
        name = row["path"]
        if not name.startswith(("permissions/", "usage/evidence/")):
            continue
        path = stage / name
        original = seen.setdefault((row["bytes"], row["sha256"]), path)
        if path != original:
            linked = path.with_suffix(".link")
            os.link(original, linked, follow_symlinks=False)
            os.replace(linked, path)
            _sync_dir(path.parent)


def _install(root, staged, previous, new, rollback, source, lock_stage, retired, token, *, policy_manifest=None):
    marker = {
        "schema": MARKER_SCHEMA, "phase": "prepared", "token": token,
        "old": previous.descriptor if previous else None, "new": new.descriptor,
        "rollback": _archive_ref(rollback) if rollback else None,
        "input": _archive_ref(source) if source else None,
    }
    _mark(root, marker)
    if previous is not None:
        _rename(root, root / "store", retired)
    _rename(root, staged, root / "store")
    _clean_locks(root, lock_stage, activate=True)
    installed = inspect_generation(root / "store", exact=True)
    if installed.descriptor != new.descriptor:
        raise StateError("Installed state does not match the staged generation")
    verify_task_locks(root, installed.locks)
    if policy_manifest is not None:
        _apply_archived_policy(root, policy_manifest)
    marker["phase"] = "installed"
    _mark(root, marker)
    _clean_marker(root, token, retired, lock_stage)
    return installed


def _save_backup(store, directory, generation):
    directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _ensure_dir(directory)
    manifest = generation.manifest(datetime.now(timezone.utc).isoformat())
    if generation.schema_version == SCHEMA_VERSION:
        with os.fdopen(_open_private(store.parent / POLICY, os.O_RDONLY), "rb") as file:
            policy = file.read()
        parse_policy(policy)
        manifest["policy"] = {"sha256": sha256(policy).hexdigest(), "payload": base64.b64encode(policy).decode("ascii")}
    return write_archive(store, directory, manifest), manifest


def _operate(root, command, directory, source, coordination):
    store = root / "store"
    if _present(root / MARKER):
        raise StateError("Unfinished state maintenance. Run state recover first.")
    if source is not None:
        source = _external(root, source)
        source_manifest = read_archive(source)
    else:
        source_manifest = None
    has_store = _present(store)
    if not has_store and source_manifest is None:
        raise StateError("State generation does not exist")
    logical, before, database, wal = _tree_size(store) if has_store else (0, 0, 0, 0)
    if has_store and store.stat().st_dev != root.stat().st_dev and command != "backup":
        raise StateError("The store filesystem does not support atomic installation at this state root")
    archived = _archive_size(source_manifest) if source_manifest else logical
    allocations = [
        ("backup", directory, logical + logical // 20), ("WAL checkpoint", store, wal),
    ] if has_store else []
    if command != "backup":
        staged_wal = database
        if source_manifest is not None:
            source_database = next(row["bytes"] for row in source_manifest["files"] if row["path"] == DATABASE)
            # Budget one rewrite of the input pages, including each frame's overhead.
            pages = (source_database + MIN_SQLITE_PAGE_BYTES - 1) // MIN_SQLITE_PAGE_BYTES
            staged_wal = WAL_HEADER_BYTES + source_database + pages * WAL_FRAME_HEADER_BYTES
            if not has_store:
                # Positive, unique task sequences bound the number of locks to recreate.
                volume = os.statvfs(root)
                locks = source_manifest["cut"]["task_seq"] * (volume.f_frsize or volume.f_bsize)
                allocations.append(("task locks", root, locks))
        allocations.append(("staged generation", root, archived + staged_wal))
    if command == "compact":
        allocations.append(("Codex evidence re-encoding", root, database))
        allocations.append(("vacuum", root, database))
        allocations.append(("SQLite temporary files", Path(os.environ.get("SQLITE_TMPDIR") or tempfile.gettempdir()),
                            database))
    _space(allocations, max(logical, archived))
    previous = rollback = None
    if has_store:
        from chancery.tasks.retirement import replay_before_backup

        replay_before_backup(root, store, coordination)
        cleanup_usage_staging(store)
        checkpoint(store)
        previous = inspect_generation(store, exact=False)
        verify_task_locks(root, previous.locks)
        if source_manifest and source_manifest["root_id"] != previous.identity["root_id"]:
            raise StateError("Backup belongs to a different initialized state root")
        if source_manifest and source_manifest["schema_version"] != previous.schema_version:
            raise StateError("Restore across schema versions requires state rollback into an independent root")
        if command in ("backup", "compact"):
            rollback, manifest = _save_backup(store, directory, previous)
    if command == "backup":
        return {"status": "backed_up", "backup": str(rollback), "cut": manifest["cut"], "files": len(manifest["files"])}

    token = uuid4().hex
    staged, retired, lock_stage, _ = _paths(root, token)
    compact = command == "compact"
    try:
        if compact:
            _mark(root, {"schema": MARKER_SCHEMA, "phase": "staging", "token": token, "old": previous.descriptor})
        data = _extract(rollback if compact else source, staged, manifest if compact else source_manifest)
        if previous is None:
            for task in data.locks:
                if _present(root / "locks" / f"task-{task}.lock"):
                    raise StateError("A cold restore would replace an existing task lock")
            rebound = stage_task_locks(lock_stage, data.locks)
        else:
            verify_task_locks(root, data.locks)
            rebound = None
            if not compact:
                rollback, _ = _save_backup(store, directory, previous)
        segments = {}
        if compact:
            _deduplicate(staged, data.files)
            for task, segment in data.active_segments.items():
                if segment >= 99999999:
                    raise StateError("Native segment numbering exhausted")
                segments[task] = segment + 1
        epoch = max(previous.identity["install_epoch"] if previous else 0, data.identity["install_epoch"]) + 1
        recoded = update_stage(staged, epoch, segments=segments, locks=rebound, compact=compact,
                               state_root_id=previous.state_root_id if previous else None)
        prepared = inspect_generation(staged, exact=True)
        if compact:
            reencoding, affected = recoded
            reencoding["public_transcripts_verified"] = verify_compacted_codex_cut(store, staged, affected)
            staged_allocated = _tree_size(staged)[1]
        installed = _install(root, staged, previous, prepared, rollback, source, lock_stage, retired, token,
                             policy_manifest=manifest if compact else source_manifest)
    finally:
        if not _present(root / MARKER):
            for path in (staged, lock_stage):
                if _present(path):
                    shutil.rmtree(path)
            _sync_dir(root)
        elif compact and _read_marker(root)["phase"] == "staging":
            _clean_marker(root, token, staged)
    result = {
        "status": "compacted" if compact else "restored", "previous_state_backup": str(rollback) if rollback else None,
        "cut": (manifest if compact else source_manifest)["cut"], "generation": installed.identity,
        "files": len(installed.files),
    }
    if compact:
        after = _tree_size(store)[1]
        db_before = next(file["bytes"] for file in previous.files if file["path"] == DATABASE)
        db_after = next(file["bytes"] for file in installed.files if file["path"] == DATABASE)
        result.update(
            verified={"files": len(installed.files), "sealed_native_tasks": len(segments),
                      "task_seq": installed.cut["task_seq"]},
            space={"store_allocated_bytes_before": before, "store_allocated_bytes_after": after,
                   "store_allocated_bytes_reclaimed": before - after,
                   "database_bytes_before": db_before, "database_bytes_after": db_after,
                   "database_bytes_reclaimed": db_before - db_after,
                   "temporary": {"estimated_bytes_by_role": {role: amount for role, _, amount in allocations},
                                 "staged_store_allocated_bytes_before_install": staged_allocated,
                                 "backup_allocated_bytes": rollback.stat().st_blocks * 512}},
            codex_evidence_reencoding=reencoding,
        )
    else:
        result["source_backup"] = str(source)
    return result


def _handle(args):
    try:
        if args.state_command == "verify":
            manifest = read_archive(Path(args.backup).expanduser())
            result = {"status": "verified", "format_version": manifest["format_version"],
                      "files": len(manifest["files"])}
        else:
            root = _validated_root(args.state_dir)
            if args.state_command == "recover":
                with _exclusive(root) as fd:
                    result = recover_locked(root)
                    if _present(root / "store" / DATABASE):
                        recover_cold_restore(root, os.fstat(fd))
            else:
                restore = args.state_command == "restore"
                creating_root = restore and not root.exists()
                directory = _external(root, args.backup_dir or root.parent / (root.name + "-backups"),
                                      writing_backup=True)
                with _exclusive(root, create=restore) as coordination:
                    if creating_root:
                        directory = _external(root, directory, writing_backup=True)
                    result = _operate(root, args.state_command, directory, getattr(args, "backup", None), coordination)
    except InvalidStateRoot as exc:
        if args.state_command != "restore":
            raise
        raise InvalidStateRoot(
            "Move the backup outside the target directory if that leaves it empty, "
            "or choose another empty directory as the restore target."
        ) from exc
    except ERRORS as exc:
        raise StateError(f"State maintenance failed: {exc}") from exc
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))


def register(subparsers):
    from . import cutover

    state = subparsers.add_parser("state", help="back up and maintain private state")
    commands = state.add_subparsers(dest="state_command", required=True)
    for command in ("backup", "verify", "restore", "compact", "recover"):
        parser = commands.add_parser(command)
        if command != "verify":
            parser.add_argument("--state-dir", required=True)
        if command in ("verify", "restore"):
            parser.add_argument("--backup", required=True)
        if command in ("backup", "restore", "compact"):
            parser.add_argument("--backup-dir")
        parser.set_defaults(handler=_handle)
    cutover.register(commands)
