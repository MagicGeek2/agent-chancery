"""Exclusive state backup and crash-recoverable installation."""

from contextlib import closing, contextmanager
import base64
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import plistlib
import re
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
               _open_state_root, _sync_dir, _validate_tree, _validated_root)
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
    from .archive import archive_manifest, modeb_external_status
    from .classify import MODEB_FORMAT, classify_root

    roots = {}
    for setting in getattr(args, "native_root", ()):
        alias, separator, path = setting.partition("=")
        if not separator or not alias or not path or alias in roots:
            raise StateError("Use each external native root alias once as ALIAS=PATH")
        roots[alias] = Path(path).expanduser()
    try:
        command = args.state_command
        if command == "verify":
            backup = Path(args.backup).expanduser()
            manifest = archive_manifest(backup)
            if manifest.get("generation_format") == MODEB_FORMAT:
                with tempfile.TemporaryDirectory(prefix="ch-modeb-verify.") as name:
                    data = _modeb_extract(backup, Path(name), manifest)
                result = {"status": "verified", "archive_version": manifest["archive_version"],
                          "cut": manifest["cut"], "orchestration": {"status": "verified"},
                          "external_native": modeb_external_status(data["external_native"], roots)}
            else:
                manifest = read_archive(backup, expected_manifest=manifest)
                result = {"status": "verified", "format_version": manifest["format_version"],
                          "files": len(manifest["files"])}
        else:
            root = _validated_root(args.state_dir)
            if command == "recover" and (_present(root / MARKER) or any(
                _MODEB_STAGING_NAME.fullmatch(path.name) for path in root.glob(".maintenance-*"))
            ):
                with _exclusive(root) as fd:
                    if not _present(root / MARKER):
                        result = _modeb_recover_orphans(root, fd)
                    else:
                        with os.fdopen(_open_private(root / MARKER, os.O_RDONLY), "rb") as raw:
                            marker = parse_json(raw.read())
                        if isinstance(marker, dict) and marker.get("schema") == MODEB_MARKER:
                            result = _modeb_marker(root, marker, fd)
                        else:
                            result = recover_locked(root)
                            if _present(root / "store" / DATABASE):
                                recover_cold_restore(root, os.fstat(fd))
            else:
                classification = classify_root(root)
                if classification.kind == "abnormal":
                    raise StateError(classification.reason)
                if command == "init":
                    from .generation import open_state

                    if classification.kind != "empty":
                        raise StateError("State initialization requires an empty root")
                    with closing(open_state(root, requested=args.state_generation)):
                        result = {"status": "initialized", "generation_format": classify_root(root).generation_format}
                elif command == "recover":
                    if classification.kind == MODEB_FORMAT:
                        result = {"status": "no_interrupted_maintenance"}
                    else:
                        with _exclusive(root) as fd:
                            result = recover_locked(root)
                            if _present(root / "store" / DATABASE):
                                recover_cold_restore(root, os.fstat(fd))
                else:
                    restore = command == "restore"
                    archive = _external(root, args.backup) if restore else None
                    manifest = archive_manifest(archive) if archive else None
                    incoming = manifest and manifest.get("generation_format") == MODEB_FORMAT
                    current = classification.kind == MODEB_FORMAT
                    cold = classification.kind == "empty" or incoming and _modeb_empty_target(root)
                    if restore and not cold and bool(incoming) != current:
                        raise StateError("Cross-generation restore requires an independent empty root")
                    if classification.kind == "empty" and not restore:
                        raise StateError("State generation does not exist")
                    directory = _external(root, args.backup_dir or root.parent / (root.name + "-backups"),
                                          writing_backup=True)
                    if current or incoming:
                        if incoming and cold:
                            with tempfile.TemporaryDirectory(prefix="ch-modeb-restore-check.") as name:
                                _modeb_extract(archive, Path(name), manifest)
                        result = _modeb_operate(root, command, directory, archive, manifest, roots)
                    else:
                        with _exclusive(root, create=restore) as coordination:
                            result = _operate(root, command, directory, archive, coordination)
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
    from .classify import LEGACY_FORMAT, MODEB_FORMAT

    init = commands.add_parser("init", help="initialize an empty state root")
    init.add_argument("--state-dir", required=True)
    init.add_argument("--state-generation", choices=(LEGACY_FORMAT, MODEB_FORMAT))
    init.set_defaults(handler=_handle)
    for command in ("backup", "verify", "restore", "compact", "recover"):
        parser = commands.add_parser(command)
        if command != "verify":
            parser.add_argument("--state-dir", required=True)
        if command in ("verify", "restore"):
            parser.add_argument("--backup", required=True)
        if command in ("backup", "restore", "compact"):
            parser.add_argument("--backup-dir")
        if command != "recover":
            parser.add_argument("--native-root", action="append", default=[], metavar="ALIAS=PATH")
        parser.set_defaults(handler=_handle)
    cutover.register(commands)


MODEB_MARKER = "chancery-mode-b-maintenance.v1"
_MODEB_STAGING_NAME = re.compile(r"\.maintenance-[0-9a-f]{32}\.(?:new|marker)")


def _modeb_empty_target(root):
    if not _present(root):
        return True
    _check_private(root.lstat(), root, directory=True)
    entries = {path.name for path in root.iterdir()}
    if entries != {"locks"}:
        return not entries
    locks = root / "locks"
    _check_private(locks.lstat(), locks, directory=True)
    return {path.name for path in locks.iterdir()} <= {"maintenance.lock"}


def _modeb_connection(root, *, store=None):
    database = (store or root / "store") / DATABASE
    db = sqlite3.connect(database.as_uri() + "?mode=ro&immutable=1", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA trusted_schema=OFF")
    return closing(db)


def _modeb_files(root, db, identity, *, store=None, policy_path=None):
    from .archive import MODEB_DB, modeb_required_path, native_reference
    from .modeb_locks import check_private
    from .modeb_schema import read_meta
    from .modeb_store import read_turn_transcript
    from .pending_host import DIRECTORY, read_boundary

    store = store or root / "store"
    policy_path = policy_path or root / POLICY
    required = {MODEB_DB, POLICY}
    for row in db.execute("SELECT request_id,file_rel,sha FROM interaction WHERE part='snapshot'"):
        expected = f"permissions/{row['request_id']}/{row['sha'].hex()}.json"
        relative = f"store/{row['file_rel']}"
        if not modeb_required_path(relative) or row["file_rel"] != expected:
            raise StateError("Mode B permission snapshot path disagrees with its index")
        if file_facts(store / row["file_rel"])[1] != row["sha"].hex():
            raise StateError("Mode B permission snapshot digest differs from its index")
        required.add(relative)
    for name in ("permissions", DIRECTORY):
        directory = store / name
        if not _present(directory):
            continue
        check_private(directory.lstat(), directory, directory=True)
        for path, info in private_files(directory):
            check_private(info, path)
            if name == DIRECTORY:
                relative = "store/" + path.relative_to(store).as_posix()
                if not modeb_required_path(relative):
                    raise StateError("Invalid pending host witness")
                with os.fdopen(_open_private(path, os.O_RDONLY), "rb") as stream:
                    if read_boundary(stream, path.name, identity) is not None:
                        required.add(relative)
    with os.fdopen(_open_private(policy_path, os.O_RDONLY), "rb") as policy:
        raw = policy.read()
    document = parse_policy(raw)
    saved = read_meta(db, "policy", "current")
    digest = sha256(raw).hexdigest()
    if saved and saved["sha256"] != digest:
        raise StateError("Mode B policy differs from the published revision")
    external = {}
    for turn in db.execute("""
        SELECT b.transcript,b.turn_id,b.last_seq,b.attribution,b.connection_id,b.owner_epoch AS turn_epoch,
               o.operation_id,o.provider,a.sha AS answer_sha
        FROM turn b JOIN operation o ON b.op=o.id LEFT JOIN answer_blob a ON a.op=b.op
    """):
        item = read_turn_transcript(turn)
        if not isinstance(item, dict) or not isinstance(item.get("source_refs", []), list):
            raise StateError("Mode B turn transcript has invalid source references")
        for row in item.get("source_refs", []):
            reference = native_reference(row)
            if reference["provider"] != turn["provider"]:
                raise StateError("Mode B external native source is outside its provider scope")
            external[tuple(reference.values())] = reference
    return sorted(required), saved["revision"] if saved else str(document["schema"]), list(external.values())


def _modeb_inspect(root, *, exact=False, store=None, policy_path=None):
    from .archive import MODEB_ARCHIVE_VERSION, SCHEMA, modeb_runtime_exclusions
    from .generation import validate_modeb_data

    store = store or root / "store"
    policy_path = policy_path or root / POLICY
    wal = store / (DATABASE + "-wal")
    if _present(wal) and wal.stat().st_size:
        raise StateError("Mode B staging still contains uncheckpointed WAL")
    with os.fdopen(_open_private(store / DATABASE, os.O_RDONLY), "rb") as raw:
        if raw.read(20)[18:] != b"\x02\x02":
            raise StateError("Mode B staged database is not WAL backed")
    with _modeb_connection(root, store=store) as db:
        identity, cut = validate_modeb_data(db)
        paths, revision, external = _modeb_files(root, db, identity, store=store, policy_path=policy_path)
    if exact:
        actual = {"store/" + path.relative_to(store).as_posix() for path, _ in private_files(store)}
        if actual - set(paths):
            raise StateError("Mode B staged store contains unlisted files")
    members = []
    for relative in paths:
        size, digest = file_facts(policy_path if relative == POLICY else store / relative.removeprefix("store/"))
        members.append({"relative_path": relative, "bytes": size, "sha256": digest,
                        "class": "orchestration_required"})
    return {"schema": SCHEMA, "archive_version": MODEB_ARCHIVE_VERSION, "generation_format": identity.format,
            "schema_digest": identity.schema_digest, "root_id": identity.root_id,
            "state_root_id": identity.state_root_id, "install_epoch": identity.install_epoch, "cut": cut,
            "policy_revision": revision, "orchestration_required": members,
            "runtime_ephemeral": modeb_runtime_exclusions(), "external_native": external}


def _modeb_copy_file(source, destination):
    from .archive import digest_stream

    with os.fdopen(_open_private(source, os.O_RDONLY), "rb") as src, os.fdopen(
        _open_private(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb",
    ) as target:
        digest_stream(src, output=target)
        target.flush()
        os.fsync(target.fileno())


def _modeb_layout(root):
    _ensure_dir(root / "store")
    for name in ("permissions", "pending-host"):
        _ensure_dir(root / "store" / name)


def _modeb_snapshot(root, stage, lock):
    from .generation import modeb_checkpoint, validate_modeb_data
    from .modeb_locks import LeaseRegistry
    from .modeb_store import _check_tree
    from .readonly import copy_database

    _check_tree(root)
    _modeb_layout(stage)
    copy_database(root, stage / "store")
    modeb_checkpoint(stage / "store" / DATABASE)
    with _modeb_connection(stage) as db:
        identity, _ = validate_modeb_data(db)
        leases = LeaseRegistry(root, identity)
        leases.verify_fixed(lock)
        _check_tree(root, leases)
        paths, _, _ = _modeb_files(root, db, identity)
    for relative in paths:
        if relative == f"store/{DATABASE}":
            continue
        destination = stage / relative
        if not destination.parent.exists():
            _ensure_dir(destination.parent)
        _modeb_copy_file(root / relative, destination)
    return _modeb_inspect(stage, exact=True)


def _modeb_backup(stage, directory, manifest, roots):
    from .archive import modeb_external_status

    directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _ensure_dir(directory)
    external = modeb_external_status(manifest["external_native"], roots)
    archived = manifest | {"external_native": external["references"]}
    return write_archive(stage, directory, archived), external


def _modeb_extract(archive, stage, manifest):
    from .archive import native_reference

    declared = sum(row["bytes"] for row in manifest["orchestration_required"])
    _space((("Mode B archive extraction", stage, declared),), declared)
    read_archive(archive, stage, expected_manifest=manifest)
    _modeb_layout(stage)
    data = _modeb_inspect(stage, exact=True)
    expected = {**manifest, "external_native": [native_reference(row) for row in manifest["external_native"]]}
    if data != expected:
        raise StateError("Mode B archive manifest differs from its verified SQLite cut")
    return data


def _modeb_rebind(stage, lock, epoch, *, invalidate):
    from dataclasses import asdict, replace
    from .generation import modeb_checkpoint
    from .modeb_schema import read_identity, read_meta, write_meta

    database = stage / "store" / DATABASE
    info = os.fstat(lock)
    with closing(sqlite3.connect(database.as_uri() + "?mode=rw", uri=True)) as db, db:
        db.execute("PRAGMA synchronous=FULL")
        new = replace(read_identity(db), install_epoch=epoch, lock_dev=info.st_dev, lock_ino=info.st_ino)
        write_meta(db, "generation", "identity", asdict(new))
        if frontier := read_meta(db, "host", "read-frontier"):
            write_meta(db, "host", "read-frontier", frontier | {"install_epoch": epoch})
        if invalidate:
            db.execute("UPDATE task SET owner_id=NULL,owner_epoch=owner_epoch+1 WHERE owner_id IS NOT NULL")
            db.execute("UPDATE capacity SET pause=NULL,resume_reason='state_restore' WHERE pause IS NOT NULL")
            db.execute("""UPDATE capacity SET state='held_unknown',pause=NULL,resume_reason='state_restore'
                WHERE state='held' AND op IN (SELECT op FROM action WHERE phase='attempting')""")
            db.execute("""UPDATE action SET phase='unknown',
                receipt=json_set(coalesce(receipt,'{}'),'$.restore_uncertain',json('true'))
                WHERE phase='attempting'""")
            db.execute("UPDATE delivery SET state='delivery_unknown' WHERE state='claimed'")
            db.execute("DELETE FROM state_meta WHERE ns='caller' OR (ns='host' AND k LIKE '%/%' AND k NOT LIKE 'last-failure/%')")
            db.execute("UPDATE subscription SET state='paused' WHERE state IN ('active','pending_binding')")
    modeb_checkpoint(database)
    return _modeb_inspect(stage, exact=True)


def _modeb_descriptor(manifest):
    return {key: manifest[key] for key in ("root_id", "state_root_id", "install_epoch")} | {
        "sha256": sha256(json_bytes(manifest)).hexdigest(),
    }


def _modeb_matches(root, descriptor, *, exact=True, store=None, policy_path=None):
    try:
        return _modeb_descriptor(_modeb_inspect(root, exact=exact, store=store, policy_path=policy_path)) == descriptor
    except (*ERRORS, StateError):
        return False


def _modeb_install_policy(root, stage, source):
    expected = file_facts(source)
    if _present(root / POLICY) and file_facts(root / POLICY) == expected:
        return
    temporary = stage / "policy-install"
    if _present(temporary):
        _check_private(temporary.lstat(), temporary)
        temporary.unlink()
    _modeb_copy_file(source, temporary)
    if file_facts(temporary) != expected:
        raise StateError("Mode B staged policy changed during installation")
    _rename(root, temporary, root / POLICY)
    _sync_dir(stage)


def _modeb_readback(root, expected, lock, *, exact=True):
    from .modeb_locks import LeaseRegistry
    from .modeb_schema import read_identity

    if not _modeb_matches(root, expected, exact=exact):
        raise StateError("Installed Mode B generation failed readback")
    with _modeb_connection(root) as db:
        LeaseRegistry(root, read_identity(db)).verify_fixed(lock)


def _modeb_clear_cold_target(root, *, installed):
    locks = root / "locks"
    if {path.name for path in locks.iterdir()} - {"maintenance.lock", "registry.lock"}:
        raise StateError("Unexpected locks in an interrupted Mode B cold install")
    store, policy = root / "store", root / POLICY
    if not installed and (_present(store) or _present(policy)):
        raise StateError("An interrupted cold staging has unexpected installed files")
    files = [path for path in (policy, locks / "registry.lock") if _present(path)]
    for path in files:
        _check_private(path.lstat(), path)
    if _present(store):
        _check_private(store.lstat(), store, directory=True)
        _validate_tree(store)
        shutil.rmtree(store)
    for path in files:
        path.unlink()
    # Keep the fixed coordination inode for a retry into the empty target.
    _sync_dir(locks)
    _sync_dir(root)


def _modeb_rollback(root, marker, stage, retired, lock):
    old = marker["old"]
    store = root / "store"
    previous_policy = stage / "previous-policy"
    if old is None:
        if _present(retired) or _present(store) and _present(stage / "store"):
            raise StateError("Unexpected previous store in a Mode B cold install")
        _modeb_clear_cold_target(root, installed=True)
    else:
        if _present(retired):
            if not _modeb_matches(root, old, exact=False, store=retired, policy_path=previous_policy):
                raise StateError("Retired Mode B store failed rollback verification")
            rejected = stage / "interrupted-store"
            if _present(store):
                if _present(rejected):
                    raise StateError("Interrupted Mode B store has an unexpected replacement")
                _rename(root, store, rejected)
                _sync_dir(stage)
            _rename(root, retired, store)
        if not _modeb_matches(root, old, exact=False, policy_path=previous_policy):
            raise StateError("Original Mode B store failed rollback verification")
        _modeb_install_policy(root, stage, previous_policy)
        _modeb_readback(root, old, lock, exact=False)
    marker["phase"] = "rolled_back"
    _mark(root, marker)


def _modeb_marker(root, marker, lock):
    def descriptor(value):
        return (isinstance(value, dict) and set(value) == {"root_id", "state_root_id", "install_epoch", "sha256"}
                and _descriptor({key: val for key, val in value.items() if key != "state_root_id"})
                and isinstance(value["state_root_id"], str) and bool(value["state_root_id"]))

    phases = {"prepared", "installed", "rolling_back", "rolled_back"}
    staging = isinstance(marker, dict) and marker.get("phase") == "staging"
    keys = {"schema", "phase", "token", "old"} | (set() if staging else {"new", "policy_sha256"})
    if (not isinstance(marker, dict) or set(marker) != keys or marker["schema"] != MODEB_MARKER
            or not _hex(marker["token"], 32) or marker["old"] is not None and not descriptor(marker["old"])
            or not staging and (marker["phase"] not in phases or not _hex(marker["policy_sha256"])
                or not descriptor(marker["new"]) or marker["old"] is not None and (
                    any(marker["old"][key] != marker["new"][key] for key in ("root_id", "state_root_id"))
                    or marker["old"]["install_epoch"] > marker["new"]["install_epoch"]))):
        raise StateError("Unclassifiable Mode B maintenance marker")
    stage, retired, _, _ = _paths(root, marker["token"])
    unpublished_marker = root / f".maintenance-{marker['token']}.marker"
    if _present(unpublished_marker):
        _check_private(unpublished_marker.lstat(), unpublished_marker)
        unpublished_marker.unlink()
        _sync_dir(root)
    store, policy = root / "store", stage / POLICY
    if _present(stage):
        _check_private(stage.lstat(), stage, directory=True)
        _validate_tree(stage)
    if _present(retired):
        _check_private(retired.lstat(), retired, directory=True)
        _validate_tree(retired)
    if staging:
        old = marker["old"]
        if _present(retired):
            raise StateError("Mode B staging cannot have moved the original store")
        if old is None:
            _modeb_clear_cold_target(root, installed=False)
        else:
            _modeb_readback(root, old, lock, exact=False)
        _clean_marker(root, marker["token"], stage)
        return {"status": "original_state_restored", "generation": old}
    if marker["phase"] == "prepared":
        has_candidate = _present(stage / "store")
        policy_ok = _present(policy) and file_facts(policy)[1] == marker["policy_sha256"]
        valid = policy_ok and (_modeb_matches(stage, marker["new"]) if has_candidate else
                               _modeb_matches(root, marker["new"], policy_path=policy))
        if valid:
            if has_candidate:
                if _present(store):
                    if _present(retired) or marker["old"] is None or not _modeb_matches(root, marker["old"], exact=False):
                        raise StateError("Original Mode B store differs from its prepared marker")
                    _rename(root, store, retired)
                _rename(root, stage / "store", store)
                _sync_dir(stage)
            _modeb_install_policy(root, stage, policy)
            _modeb_readback(root, marker["new"], lock)
            marker["phase"] = "installed"
        else:
            marker["phase"] = "rolling_back"
        _mark(root, marker)
    if marker["phase"] == "rolling_back":
        _modeb_rollback(root, marker, stage, retired, lock)
    rolled_back = marker["phase"] == "rolled_back"
    identity = marker["old"] if rolled_back else marker["new"]
    if identity is not None:
        _modeb_readback(root, identity, lock, exact=not rolled_back)
    elif _present(store) or _present(root / POLICY) or _present(root / "locks" / "registry.lock"):
        raise StateError("Mode B cold rollback did not clear the target")
    _clean_marker(root, marker["token"], stage, retired)
    return {"status": "original_state_restored" if rolled_back else "prepared_state_installed", "generation": identity}


def _modeb_install(root, token, old, new, lock):
    staged, _, _, _ = _paths(root, token)
    if old:
        _modeb_copy_file(root / POLICY, staged / "previous-policy")
    sync_generation(staged)
    marker = {"schema": MODEB_MARKER, "phase": "prepared", "token": token,
              "old": _modeb_descriptor(old) if old else None, "new": _modeb_descriptor(new),
              "policy_sha256": file_facts(staged / POLICY)[1]}
    _mark(root, marker)
    result = _modeb_marker(root, marker, lock)
    if result["status"] != "prepared_state_installed":
        raise StateError("Mode B candidate failed verification and the original state was restored")


@contextmanager
def _modeb_staging(root, token, old, lock):
    stage, _, _, _ = _paths(root, token)
    _mark(root, {"schema": MODEB_MARKER, "phase": "staging", "token": token,
                 "old": _modeb_descriptor(old) if old else None})
    try:
        _ensure_dir(stage)
        yield stage
    finally:
        if _present(root / MARKER):
            with os.fdopen(_open_private(root / MARKER, os.O_RDONLY), "rb") as raw:
                marker = parse_json(raw.read())
            if isinstance(marker, dict) and marker.get("phase") == "staging":
                _modeb_marker(root, marker, lock)


def _modeb_recover_orphans(root, lock):
    artifacts = tuple(root.glob(".maintenance-*"))
    if not artifacts:
        return {"status": "no_interrupted_maintenance"}
    if any(not _MODEB_STAGING_NAME.fullmatch(path.name) for path in artifacts):
        raise StateError("Unmarked Mode B maintenance has unexpected artifacts")
    _validate_tree(root)
    for path in artifacts:
        _check_private(path.lstat(), path, directory=path.suffix == ".new")
    if _present(root / "store"):
        identity = _modeb_descriptor(_modeb_inspect(root))
        _modeb_readback(root, identity, lock, exact=False)
    else:
        identity = None
        _modeb_clear_cold_target(root, installed=False)
    for path in artifacts:
        if path.suffix == ".new":
            shutil.rmtree(path)
        else:
            path.unlink()
    _sync_dir(root)
    return {"status": "original_state_restored", "generation": identity}


def _modeb_prune_leases(root):
    locks = root / "locks"
    for path in locks.iterdir():
        if path.name.endswith(".lease"):
            _check_private(path.lstat(), path)
            path.unlink()
    _sync_dir(locks)


def _modeb_operate(root, command, directory, archive, manifest, roots):
    from .archive import modeb_external_status
    from .generation import modeb_checkpoint

    with _exclusive(root, create=command == "restore") as lock:
        if _present(root / MARKER):
            raise StateError("Unfinished state maintenance. Run state recover first.")
        has_store = _present(root / "store")
        if has_store and command != "backup" and (root / "store").stat().st_dev != root.stat().st_dev:
            raise StateError("Mode B store and root cannot be atomically exchanged across filesystems")
        if not has_store and (command != "restore" or {p.name for p in root.iterdir()} != {"locks"}):
            raise StateError("Mode B restore requires an empty target or the same logical root")
        manifest_before = previous_backup = None
        if has_store:
            logical, _, _, wal = _tree_size(root / "store")
            snapshot_bytes = logical + wal + (root / POLICY).stat().st_size
            _space((("Mode B snapshot and checkpoint", root.parent, snapshot_bytes),
                    ("Mode B backup archive", directory, snapshot_bytes + snapshot_bytes // 20)), snapshot_bytes)
            with tempfile.TemporaryDirectory(prefix="ch-modeb-backup.", dir=root.parent) as name:
                snapshot = Path(name)
                manifest_before = _modeb_snapshot(root, snapshot, lock)
                if manifest and any(manifest[k] != manifest_before[k] for k in ("root_id", "state_root_id")):
                    raise StateError("Mode B backup belongs to a different logical root")
                previous_backup, external = _modeb_backup(snapshot, directory, manifest_before, roots)
            if command == "backup":
                return {"status": "backed_up", "backup": str(previous_backup), "cut": manifest_before["cut"],
                        "orchestration": {"status": "verified"}, "external_native": external}
            modeb_checkpoint(root / "store" / DATABASE)
            manifest_before = _modeb_inspect(root)
        compact = command == "compact"
        if compact:
            before = read_archive(previous_backup)
            files = before["orchestration_required"]
            staged = sum(row["bytes"] for row in files)
            db_bytes = next(row["bytes"] for row in files if row["relative_path"] == f"store/{DATABASE}")
            pages = (db_bytes + MIN_SQLITE_PAGE_BYTES - 1) // MIN_SQLITE_PAGE_BYTES
            _space((("Mode B compact staging", root, staged),
                    ("Mode B VACUUM output and WAL", root, db_bytes + WAL_HEADER_BYTES + pages * WAL_FRAME_HEADER_BYTES),
                    ("Mode B SQLite temporary files", Path(os.environ.get("SQLITE_TMPDIR") or tempfile.gettempdir()),
                     db_bytes)), staged)
        token = uuid4().hex
        with _modeb_staging(root, token, manifest_before, lock) as stage:
            if compact:
                _modeb_extract(previous_backup, stage, before)
                database = stage / "store" / DATABASE
                # SQLite's logical dump includes every table, including unconsumed deliveries,
                # idempotency keys, and historical unknowns. VACUUM changes physical pages only.
                def contents():
                    digest = sha256()
                    with _modeb_connection(stage) as db:
                        for statement in db.iterdump():
                            digest.update(json_bytes(statement))
                    return digest.digest()

                expected = contents()
                with closing(sqlite3.connect(database)) as db:
                    db.execute("PRAGMA synchronous=FULL")
                    db.execute("PRAGMA temp_store=FILE")
                    db.execute("VACUUM")
                modeb_checkpoint(database)
                if contents() != expected:
                    raise StateError("Mode B compaction changed logical SQLite contents")
                new = _modeb_inspect(stage, exact=True)
                if new["cut"] != before["cut"]:
                    raise StateError("Mode B compaction changed its cut")
            else:
                _modeb_extract(archive, stage, manifest)
                epoch = max(manifest["install_epoch"], manifest_before["install_epoch"] if manifest_before else 0) + 1
                registry = root / "locks" / "registry.lock"
                if not has_store:
                    os.close(_open_private(registry, os.O_WRONLY | os.O_CREAT | os.O_EXCL))
                    _sync_dir(registry.parent)
                new = _modeb_rebind(stage, lock, epoch, invalidate=True)
                if new["cut"] != manifest["cut"]:
                    raise StateError("Mode B restore changed its cut")
                _modeb_prune_leases(root)
            _modeb_install(root, token, manifest_before, new, lock)
    return {"status": "compacted" if compact else "restored", "cut": new["cut"],
            "generation": _modeb_descriptor(new), "previous_state_backup": str(previous_backup) if previous_backup else None,
            "orchestration": {"status": "verified"}, "external_native": modeb_external_status(new["external_native"], roots)}
