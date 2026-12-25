"""Exclusive state backup and crash-recoverable installation."""

import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import math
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

from . import (DATABASE, STATE_IN_USE, InvalidStateRoot, StateError, _check_private, _ensure_dir, _flock_try, _open_private,
               _open_state_root, _sync_dir, _validate_tree, _validated_root)
from .archive import _hex, file_facts, json_bytes, parse_json, read_archive, write_archive
from .generation import private_files, sync_generation
from .modeb_schema import FORMAT, V1_FORMAT
from .policy_file import POLICY, parse_policy
from .upgrade import offline_identity, upgrade_staged


MARKER = "maintenance.json"
ERRORS = (OSError, EOFError, ValueError, sqlite3.Error, tarfile.TarError, zlib.error)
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


def _descriptor(value):
    return (isinstance(value, dict) and set(value) == {"root_id", "install_epoch", "sha256"}
            and isinstance(value["root_id"], str) and bool(value["root_id"])
            and type(value["install_epoch"]) is int and value["install_epoch"] > 0 and _hex(value["sha256"]))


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


def _rename(root, old, new):
    os.rename(old, new)
    _sync_dir(root)


def _present(path):
    return os.path.lexists(path)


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


def recover_interrupted_switch(path):
    """Finish only a verified Mode B switch on service restart, never an unknown marker."""
    root = _validated_root(path, check_layout=False)
    if not _present(root / MARKER):
        return
    fd = _open_state_root(root, create=False)
    try:
        import time

        until = time.monotonic() + 5
        while not _flock_try(fd):
            if not _present(root / MARKER):
                return
            if time.monotonic() >= until:
                raise StateError(STATE_IN_USE)
            time.sleep(.01)
        if _present(root / MARKER):
            with os.fdopen(_open_private(root / MARKER, os.O_RDONLY), "rb") as raw:
                marker = parse_json(raw.read())
            if (not isinstance(marker, dict) or marker.get("schema") != MODEB_MARKER
                    or marker.get("phase") not in ("prepared", "installed", "rolled_back")):
                raise StateError("Unsupported or unfinished maintenance. Run state recover first.")
            _modeb_marker(root, marker, fd)
    finally:
        os.close(fd)


def _handle(args):
    from .archive import archive_manifest, modeb_external_status
    from .classify import classify_root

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
            with tempfile.TemporaryDirectory(prefix="ch-modeb-verify.") as name:
                data = _modeb_extract(backup, Path(name), manifest)
            result = {"status": "verified", "archive_version": manifest["archive_version"],
                      "cut": manifest["cut"], "orchestration": {"status": "verified"},
                      "external_native": modeb_external_status(data["external_native"], roots)}
        else:
            root = _validated_root(args.state_dir)
            if command == "upgrade":
                if not _present(root / "store") and not _present(root / MARKER):
                    raise StateError("State generation does not exist")
                result = _modeb_operate(root, command, args.backup_dir, None, None, roots)
            elif command == "recover" and (_present(root / MARKER) or any(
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
                            raise StateError("Unsupported maintenance marker.")
            else:
                classification = classify_root(root)
                if classification.reason:
                    raise StateError(classification.reason)
                if command == "init":
                    from .generation import open_state

                    if classification.kind != "empty":
                        raise StateError("State initialization requires an empty root")
                    with closing(open_state(root)):
                        result = {"status": "initialized", "generation_format": classify_root(root).generation_format}
                elif command == "recover":
                    result = {"status": "no_interrupted_maintenance"}
                else:
                    restore = command == "restore"
                    archive = _external(root, args.backup) if restore else None
                    manifest = archive_manifest(archive) if archive else None
                    if manifest and manifest["generation_format"] == V1_FORMAT:
                        raise StateError("Restore mode-b/1 archives with the original release into an empty root, "
                                         "then stop services and run chancery state upgrade --state-dir <root>.")
                    if classification.kind == "empty" and not restore:
                        raise StateError("State generation does not exist")
                    directory = _external(root, args.backup_dir or root.parent / (root.name + "-backups"),
                                          writing_backup=True)
                    if restore and classification.kind == "empty":
                        with tempfile.TemporaryDirectory(prefix="ch-modeb-restore-check.") as name:
                            _modeb_extract(archive, Path(name), manifest)
                    result = _modeb_operate(root, command, directory, archive, manifest, roots)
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


def read(args):
    from chancery.tasks.reads import _json_page

    root = _validated_root(args.state_dir)
    if args.offset < 0 or not 1 <= args.limit <= 16000:
        raise StateError("Use a nonnegative offset and a limit between 1 and 16000")
    from .classify import MODEB_FORMAT, classify_root, classify_snapshot
    from .readonly import read_snapshot

    classification = classify_root(root)

    def verify_identity(db):
        snapshot = classify_snapshot(db)
        for key in ("root_id", "install_epoch", "generation_format"):
            if snapshot[key] != getattr(classification, key):
                raise StateError("State generation changed between classification and read")

    if classification.kind != MODEB_FORMAT:
        raise StateError(classification.reason or "State generation does not exist")

    def modeb_read(db):
        from dataclasses import asdict
        from .modeb_store import Ref, read_answer_page

        verify_identity(db)
        row = db.execute("""
            SELECT t.task_id,o.operation_id,o.provider,o.business,o.selection,o.facts,b.turn_id,b.attribution,
                   b.config,b.progress,b.terminal_kind,b.binding,b.native_scope,b.connection_id,
                   b.owner_epoch AS turn_epoch,b.prompt_seq
            FROM task t JOIN operation o ON o.task=t.id JOIN turn b ON b.op=o.id
            WHERE t.task_id=? AND b.turn_id=?
        """, (args.task_id, args.turn_id)).fetchone()
        if row is None:
            raise StateError("Original turn not found in this task")
        ref = Ref(args.task_id, row["operation_id"], args.turn_id, row["provider"])
        if args.section == "usage":
            from chancery.common import ToolError
            from .modeb_projection import usage_readback

            try:
                usage = usage_readback(db, row, root=root)
            except ToolError as exc:
                raise StateError(str(exc)) from exc
            page = _json_page(usage, args.offset, args.limit, args.snapshot_sha256)
        else:
            page = asdict(read_answer_page(db, ref, args.offset, args.limit, args.snapshot_sha256))
            page.pop("ref")
            page["answer_attribution"] = json.loads(row["attribution"] or "{}")
            page["business_outcome"] = row["business"]
        return {"task_id": ref.task_id, "operation_id": ref.operation_id, "turn_id": ref.turn_id,
                "source": args.section, **page}

    result = read_snapshot(root, modeb_read, private=True, require_wal=True)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))


def _non_negative_seconds(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a finite nonnegative number") from exc
    if not math.isfinite(parsed) or parsed < 0:
        raise argparse.ArgumentTypeError("must be a finite nonnegative number")
    return parsed


def cleanup_temp(args):
    from .readonly import cleanup_temp_snapshots

    exclude = [args.state_dir] if args.state_dir else []
    report = cleanup_temp_snapshots(
        temp_base=Path(args.temp_dir).expanduser() if args.temp_dir else None,
        exclude_roots=exclude,
        apply=bool(args.apply),
        min_age_seconds=float(args.min_age),
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, allow_nan=False))
        return
    mb = lambda count: f"{count / (1024 * 1024):.1f} MiB"
    if report["applied"]:
        print(
            f"Removed {report['removed_count']} orphaned snapshot directories ({mb(report['removed_bytes'])}) "
            f"from {report['temp_dir']}; skipped {report['skipped_count']}."
        )
    else:
        print(
            f"Dry run: {report['candidate_count']} orphaned snapshot directories ({mb(report['candidate_bytes'])}) "
            f"eligible for removal in {report['temp_dir']}; skipped {report['skipped_count']}. "
            "Pass --apply to remove."
        )


def register(subparsers):
    state = subparsers.add_parser("state", help="back up and maintain private state")
    commands = state.add_subparsers(dest="state_command", required=True)
    parser = commands.add_parser("read")
    for field in ("state-dir", "task-id", "turn-id"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--section", choices=("answer", "usage"), default="answer")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=12000)
    parser.add_argument("--snapshot-sha256")
    parser.set_defaults(handler=read)
    cleanup = commands.add_parser(
        "cleanup-temp",
        help="safely inspect or remove orphaned ch-state-read.* temporary snapshot directories",
    )
    cleanup.add_argument("--state-dir", help="exclude this state root from cleanup")
    cleanup.add_argument("--temp-dir", help="temporary directory to inspect (defaults to system TMPDIR)")
    cleanup.add_argument("--min-age", type=_non_negative_seconds, default=120.0,
                         help="minimum age in seconds for legacy directories without .owner.lock (default: 120)")
    cleanup.add_argument("--apply", action="store_true", help="remove eligible orphaned directories (dry-run by default)")
    cleanup.add_argument("--json", action="store_true", help="emit JSON report")
    cleanup.set_defaults(handler=cleanup_temp)
    init = commands.add_parser("init", help="initialize an empty state root")
    init.add_argument("--state-dir", required=True)
    init.set_defaults(handler=_handle)
    for command in ("backup", "verify", "restore", "compact", "recover", "upgrade"):
        parser = commands.add_parser(command)
        if command != "verify":
            parser.add_argument("--state-dir", required=True)
        if command in ("verify", "restore"):
            parser.add_argument("--backup", required=True)
        if command in ("backup", "restore", "compact", "upgrade"):
            parser.add_argument("--backup-dir")
        if command not in ("recover", "upgrade"):
            parser.add_argument("--native-root", action="append", default=[], metavar="ALIAS=PATH")
        parser.set_defaults(handler=_handle)


MODEB_MARKER = "chancery-mode-b-maintenance.v1"
_MODEB_STAGING_NAME = re.compile(r"\.maintenance-[0-9a-f]{32}\.(?:new|marker)")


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
    from .generation import validate_snapshot_data

    store = store or root / "store"
    policy_path = policy_path or root / POLICY
    wal = store / (DATABASE + "-wal")
    if _present(wal) and wal.stat().st_size:
        raise StateError("Mode B staging still contains uncheckpointed WAL")
    with os.fdopen(_open_private(store / DATABASE, os.O_RDONLY), "rb") as raw:
        if raw.read(20)[18:] != b"\x02\x02":
            raise StateError("Mode B staged database is not WAL backed")
    with _modeb_connection(root, store=store) as db:
        identity, cut = validate_snapshot_data(db, offline_identity(db))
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
    from .generation import modeb_checkpoint, validate_snapshot_data
    from .modeb_locks import LeaseRegistry
    from .modeb_store import _check_tree
    from .readonly import copy_database

    _check_tree(root)
    _modeb_layout(stage)
    copy_database(root, stage / "store")
    modeb_checkpoint(stage / "store" / DATABASE)
    with _modeb_connection(stage) as db:
        identity, _ = validate_snapshot_data(db, offline_identity(db))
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

    if not _modeb_matches(root, expected, exact=exact):
        raise StateError("Installed Mode B generation failed readback")
    with _modeb_connection(root) as db:
        LeaseRegistry(root, offline_identity(db)).verify_fixed(lock)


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


def _rollback_copy(root, stage, previous, token, lock):
    """Use only the local, verified pre-switch copy and keep both damaged stores for inspection."""
    copy = stage / "rollback"
    policy = stage / "previous-policy"
    store = root / "store"
    retired = _paths(root, token)[1]
    preserved = [root.parent / f".{root.name}.{token}.{kind}" for kind in ("interrupted", "retired", "residual")]
    if not _modeb_matches(root, previous, store=copy, policy_path=policy):
        if _present(copy) or not _modeb_matches(root, previous, policy_path=policy):
            raise StateError("No verified original Mode B store is available for rollback")
    else:
        for source, target in ((store, preserved[0]), (retired, preserved[1])):
            if _present(source):
                _check_private(source.lstat(), source, directory=True)
                if source == store and not _present(retired) and _present(target):
                    # A partial store may remain alongside both preserved originals.
                    target = preserved[2]
                if _present(target):
                    raise StateError("Refusing to replace a preserved store")
                _rename(root, source, target)
                _sync_dir(root.parent)
        _rename(root, copy, store)
        _sync_dir(stage)
    _modeb_install_policy(root, stage, policy)
    _modeb_readback(root, previous, lock)
    return [os.path.relpath(path, root) for path in preserved if _present(path)]


def _modeb_rollback(root, marker, stage, retired, lock):
    old = marker["old"]
    store = root / "store"
    previous_policy = stage / "previous-policy"
    preserved = None
    if old is None:
        if _present(retired) or _present(store) and _present(stage / "store"):
            raise StateError("Unexpected previous store in a Mode B cold install")
        _modeb_clear_cold_target(root, installed=True)
    else:
        if _present(retired) and _modeb_matches(root, old, exact=False, store=retired, policy_path=previous_policy):
            rejected = stage / "interrupted-store"
            if _present(store):
                if _present(rejected):
                    raise StateError("Interrupted Mode B store has an unexpected replacement")
                _rename(root, store, rejected)
                _sync_dir(stage)
            _rename(root, retired, store)
        # A crash while preserving damaged stores can leave neither name in place.
        # Re-enter the verified local-copy path until the original is installed.
        if _present(retired) or not _modeb_matches(root, old, exact=False, policy_path=previous_policy):
            preserved = _rollback_copy(root, stage, old, marker["token"], lock)
        else:
            _modeb_install_policy(root, stage, previous_policy)
            _modeb_readback(root, old, lock, exact=False)
    marker["phase"] = "rolled_back"
    _mark(root, marker)
    return preserved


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
    preserved = None
    if marker["phase"] == "rolling_back":
        preserved = _modeb_rollback(root, marker, stage, retired, lock)
    rolled_back = marker["phase"] == "rolled_back"
    identity = marker["old"] if rolled_back else marker["new"]
    if identity is not None:
        _modeb_readback(root, identity, lock, exact=not rolled_back)
    elif _present(store) or _present(root / POLICY) or _present(root / "locks" / "registry.lock"):
        raise StateError("Mode B cold rollback did not clear the target")
    _clean_marker(root, marker["token"], stage, retired)
    return {"status": "original_state_restored" if rolled_back else "prepared_state_installed", "generation": identity,
            **({"preserved": preserved} if preserved else {})}


def _modeb_install(root, token, old, new, lock):
    staged, _, _, _ = _paths(root, token)
    if old:
        _modeb_copy_file(root / POLICY, staged / "previous-policy")
        # A rollback must not need to follow an external path from an interrupted marker.
        rollback = staged / "rollback"
        _ensure_dir(rollback)
        for name in ("permissions", "pending-host"):
            _ensure_dir(rollback / name)
        required = sum(row["bytes"] for row in old["orchestration_required"])
        _space((("Mode B rollback copy", root, required),), required)
        for row in old["orchestration_required"]:
            relative = row["relative_path"]
            if relative == POLICY:
                continue
            target = rollback / relative.removeprefix("store/")
            if not target.parent.exists():
                _ensure_dir(target.parent)
            _modeb_copy_file(root / relative, target)
        if not _modeb_matches(root, _modeb_descriptor(old), store=rollback, policy_path=staged / "previous-policy"):
            raise StateError("Mode B rollback copy failed verification")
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


def reconcile_quota_journals(state, *, now_us: int | None = None) -> int:
    """Atomically migrate/sweep PAYG probe/cash-* journals FIRST, then subscription probe/qejournal-*."""
    from chancery.usage.cash_reservations import reconcile_all_cash_journals
    from chancery.usage.reservations import reconcile_all_journals

    with state.write(notify=False) as tx:
        cash_updated = reconcile_all_cash_journals(tx, now_us=now_us)
        sub_updated = reconcile_all_journals(tx, now_us=now_us)
        return cash_updated + sub_updated


def _upgrade_config_backup(root, archive):
    # A v1 reader rejects additional archive members. Keep optional root files
    # alongside the verified v1 archive, outside the store being exchanged.
    from . import CALENDAR_OVERRIDE_FILE, MODEL_CATALOG_FILE, PRICING_OVERRIDE_FILE
    from .modeb_locks import check_private

    files = [root / name for name in (MODEL_CATALOG_FILE, PRICING_OVERRIDE_FILE, CALENDAR_OVERRIDE_FILE) if _present(root / name)]
    if not files:
        return None
    directory = archive.with_suffix(".config")
    directory.mkdir(mode=0o700)
    directory.chmod(0o700, follow_symlinks=False)
    check_private(directory.lstat(), directory, directory=True)
    for source in files:
        target = directory / source.name
        _modeb_copy_file(source, target)
        info = target.lstat()
        _check_private(info, target)
        if info.st_nlink != 1:
            raise StateError("Mode B configuration backup must have a single link")
        target.chmod(0o600, follow_symlinks=False)
        check_private(target.lstat(), target)
        if file_facts(source) != file_facts(target):
            raise StateError("Mode B configuration backup failed verification")
    _sync_dir(directory)
    _sync_dir(directory.parent)
    return str(directory)


def _modeb_operate(root, command, directory, archive, manifest, roots):
    from .archive import modeb_external_status
    from .classify import classify_database
    from .generation import modeb_checkpoint
    from .readonly import _read_database

    upgrade = command == "upgrade"
    with _exclusive(root, create=command == "restore") as lock:
        if _present(root / MARKER):
            raise StateError("Unfinished state maintenance. Run state recover first.")
        has_store = _present(root / "store")
        if has_store:
            _validate_tree(root)
            current = _read_database(root, classify_database, private=True, require_wal=True)
            if upgrade:
                if current["kind"] == FORMAT:
                    return {"status": "already_current", "generation_format": FORMAT}
                directory = _external(root, directory or root.parent / (root.name + "-backups"), writing_backup=True)
            elif current["kind"] != FORMAT:
                raise StateError(current["reason"])
        if has_store and command != "backup" and (root / "store").stat().st_dev != root.stat().st_dev:
            raise StateError("Mode B store and root cannot be atomically exchanged across filesystems")
        if not has_store and (command != "restore" or {p.name for p in root.iterdir()} != {"locks"}):
            raise StateError("Mode B restore requires an empty target or the same logical root")
        manifest_before = previous_backup = config_backup = None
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
            if upgrade:
                # Re-extraction must be tied to the snapshot verified under this lock.
                expected_backup = manifest_before | {"external_native": external["references"]}
                config_backup = _upgrade_config_backup(root, previous_backup)
            if command == "backup":
                return {"status": "backed_up", "backup": str(previous_backup), "cut": manifest_before["cut"],
                        "orchestration": {"status": "verified"}, "external_native": external}
            modeb_checkpoint(root / "store" / DATABASE)
            manifest_before = _modeb_inspect(root)
        compact = command == "compact"
        if compact or upgrade:
            before = read_archive(previous_backup, expected_manifest=expected_backup if upgrade else None)
            files = before["orchestration_required"]
            staged = sum(row["bytes"] for row in files)
            db_bytes = next(row["bytes"] for row in files if row["relative_path"] == f"store/{DATABASE}")
            pages = (db_bytes + MIN_SQLITE_PAGE_BYTES - 1) // MIN_SQLITE_PAGE_BYTES
            if upgrade:
                staged += 2 * db_bytes  # Rebuilt tables, indexes and WAL growth.
            staging = "Mode B upgrade staging" if upgrade else "Mode B compact staging"
            output = "Mode B upgrade WAL" if upgrade else "Mode B VACUUM output and WAL"
            _space(((staging, root, staged),
                    (output, root, db_bytes + WAL_HEADER_BYTES + pages * WAL_FRAME_HEADER_BYTES),
                    ("Mode B SQLite temporary files", Path(os.environ.get("SQLITE_TMPDIR") or tempfile.gettempdir()),
                     db_bytes)), staged)
        else:
            files = manifest["orchestration_required"]
            staged = sum(row["bytes"] for row in files)
            db_bytes = next(row["bytes"] for row in files if row["relative_path"] == f"store/{DATABASE}")
            pages = (db_bytes + MIN_SQLITE_PAGE_BYTES - 1) // MIN_SQLITE_PAGE_BYTES
            wal = db_bytes + WAL_HEADER_BYTES + pages * WAL_FRAME_HEADER_BYTES
            volume = os.statvfs(root)
            registry = 0 if has_store else volume.f_frsize or volume.f_bsize
            _space((("Mode B restore staging", root, staged), ("Mode B identity rebind WAL", root, wal),
                    ("Mode B registry lock", root, registry)), staged)
        token = uuid4().hex
        with _modeb_staging(root, token, manifest_before, lock) as stage:
            if compact or upgrade:
                _modeb_extract(previous_backup, stage, before)
            if upgrade:
                upgrade_staged(stage, lock, before["cut"])
                new = _modeb_inspect(stage, exact=True)
                _modeb_prune_leases(root)
            elif compact:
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
    status = "upgraded" if upgrade else "compacted" if compact else "restored"
    return {"status": status, "cut": new["cut"],
            **({"generation_format": FORMAT, "previous_config_backup": config_backup} if upgrade else {}),
            "generation": _modeb_descriptor(new), "previous_state_backup": str(previous_backup) if previous_backup else None,
            "orchestration": {"status": "verified"}, "external_native": modeb_external_status(new["external_native"], roots)}
