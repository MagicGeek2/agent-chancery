"""Exclusive schema transition and restore to an independent prior root."""

from contextlib import closing, contextmanager, nullcontext
from dataclasses import asdict
from datetime import UTC, datetime
from functools import cache
from hashlib import sha256
import fcntl
import json
import os
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory, gettempdir
from uuid import uuid4

from chancery.common import dumps, fingerprint, utc_now
from chancery.native.process import local_volume_identity, read_boot_history
from chancery.tasks.process_recovery import LegacyPromptEvidenceError, legacy_written_prompt

from . import (APPLICATION_ID, DATABASE, LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, STATE_IN_USE, StateError, UnsafeStatePath,
               _check_private, _check_task_id, _check_task_lock_file, _ensure_dir, _flock_try, _open_private, _sync_dir,
               _validate_lock_identity, _validated_root)
from .archive import archive_manifest, archived_policy, digest_stream, file_facts, json_bytes, parse_json, read_archive
from .codex_extension import LEGACY_VERSION as INLINE_CODEX_VERSION, VERSION as CODEX_VERSION
from .codex_extension import metadata as codex_metadata, recover_cold_restore
from .codex_payload import SHARD_BYTES, completed_body, prepare_page, record_ref, stage_body
from .codex_records import INLINE_STORAGE, insert_record
from .generation import (_connect, checkpoint, create_layout, inspect_generation, stage_task_locks, sync_generation,
                         update_stage, verify_task_locks)
from .maintenance import (ERRORS, MARKER, MIN_SQLITE_PAGE_BYTES, WAL_FRAME_HEADER_BYTES, WAL_HEADER_BYTES,
                          _archive_size, _exclusive, _existing, _external, _extract, _mark, _save_backup, _space,
                          _tree_size)
from .policy_file import POLICY, read_policy, write_policy
from .v025_extension import _OPTIONAL_SCHEMA, ensure_program_file_identity
from .v026 import OperationRef
from .v026_schema import ACTIVE_DDL
from .v026_store import observations


FENCE_SCHEMA = "chancery-state-cutover.v1"
RECEIPT = ".maintenance-cutover.json"
LOCK_IDENTITY_ERROR = "Task lock identity mismatch or insufficient evidence. See records."
REBOOT_APPROVAL_ERROR = "Legacy finalization evidence changed after preflight. Review a fresh dry-run."
ORIGINAL_HOST_REBOOT = "original_host_reboot"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECONDS = 1_000_000


def _descriptor(state):
    return {"root_id": state.state_root_id, "generation": state.identity, "schema_version": state.schema_version}


def _describe_db(db, root):
    generation = db.execute("SELECT root_id,install_epoch FROM state_meta WHERE singleton=1").fetchone()
    settings = db.execute("SELECT state_root_id FROM v025_settings WHERE singleton=1").fetchone()
    if generation is None or settings is None:
        raise StateError("Missing state generation metadata")
    return {"path": str(root), "root_id": settings[0], "generation": dict(generation),
            "schema_version": db.execute("PRAGMA user_version").fetchone()[0]}


def _fence(root, token, phase, **facts):
    _mark(root, {"schema": FENCE_SCHEMA, "token": token, "phase": phase, **facts})


def _fence_info(root):
    with os.fdopen(_open_private(root / MARKER, os.O_RDONLY), "rb") as read:
        fence = parse_json(read.read())
    if (not isinstance(fence, dict) or fence.get("schema") != FENCE_SCHEMA
            or fence.get("phase") not in {"fenced", "prepared", "switching", "switched", "complete", "read_only"}):
        raise StateError("Unknown cutover fence")
    return fence


def _unfence(root):
    (root / MARKER).unlink()
    _sync_dir(root)


def _save_receipt(root, report):
    path = root / f".maintenance-{uuid4().hex}.receipt"
    try:
        with os.fdopen(_open_private(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb") as output:
            output.write(json_bytes(report))
            output.flush()
            os.fsync(output.fileno())
        os.replace(path, root / RECEIPT)
        _sync_dir(root)
    finally:
        path.unlink(missing_ok=True)


def _saved_receipt(root):
    try:
        fd = _open_private(root / RECEIPT, os.O_RDONLY)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        report = parse_json(stream.read())
    if not isinstance(report, dict) or report.get("status") not in {"paused", "activated", "restored"}:
        raise StateError("Unrecognized cutover receipt")
    return report


def prepared_receipt(root):
    """Return a prepared writable target whose next step is offline configuration."""
    if not os.path.lexists(root / MARKER):
        return None
    fence = _fence_info(root)
    if fence["phase"] != "prepared":
        return None
    report = _saved_receipt(root)
    if (report is not None and report.get("stage") in {"registrations", "complete"}
            and report.get("mode") != "read_only"
            and report.get("target", {}).get("path") == str(root)
            and fence["token"] == (report.get("rollback_id") or report["cut_id"])):
        return report
    return None


@contextmanager
def _persist_failure(root, report):
    try:
        yield
    except Exception as exc:
        if report.get("status") == "paused":
            report["error"] = str(exc)
            _save_receipt(root, report)
        raise


def _paths(args):
    source, target = map(_validated_root, (args.state_dir, args.target_state_dir))
    if (source.is_relative_to(target) or target.is_relative_to(source)
            or target.exists() and source.samefile(target)):
        raise StateError("Use independent source and target roots")
    if target.exists() and any(target.iterdir()):
        raise StateError("Choose an empty target state root")
    backup = _external(source, args.backup_dir, writing_backup=True)
    _external(target, backup, writing_backup=True)
    if backup.exists():
        _check_private(backup.lstat(), backup, directory=True)
    elif not _existing(backup).is_dir():
        raise StateError("Choose a backup path in a directory")
    return source, target, backup


@contextmanager
def _target_lock(root):
    with _exclusive(root, create=True) as lock:
        if ({entry.name for entry in root.iterdir()} != {"locks"}
                or {entry.name for entry in (root / "locks").iterdir()} != {"maintenance.lock"}):
            raise StateError("Choose an empty target state root")
        yield lock


def _wal_index_bytes(wal_bytes):
    # Allow for SQLite's 32 KiB index blocks, each indexing at least 4,000 frames.
    frames = max(0, wal_bytes - WAL_HEADER_BYTES) // (MIN_SQLITE_PAGE_BYTES + WAL_FRAME_HEADER_BYTES)
    return (1 + frames // 4000) * 32768


class LiveSnapshotChanged(StateError):
    """The live database files changed while copying a read-only snapshot."""


@contextmanager
def _snapshot(root, *, extra_space=()):
    store = root / "store"
    wal = store / (DATABASE + "-wal")
    if wal.exists() and wal.stat().st_size:
        # A read-only view of a live WAL may still write an index sidecar.
        files = [store / DATABASE, wal]
        before = [file_facts(path) for path in files]
        main_bytes, wal_bytes = (size for size, _ in before)
        scratch_space = ("temporary SQLite snapshot", Path(gettempdir()),
                         main_bytes + 2 * wal_bytes + _wal_index_bytes(wal_bytes))
        # The private connection may checkpoint on close. Any preview archive
        # is extracted while this snapshot still exists.
        largest = max((size for _, _, size in extra_space), default=0)
        _space((scratch_space, *extra_space), max(main_bytes + wal_bytes, largest))
        with TemporaryDirectory(prefix="ch-cut.") as scratch:
            snapshot = Path(scratch)
            for path, expected in zip(files, before, strict=True):
                with os.fdopen(_open_private(path, os.O_RDONLY), "rb") as src, os.fdopen(
                    _open_private(snapshot / path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb"
                ) as dst:
                    if digest_stream(src, expected[0], dst) != expected:
                        raise LiveSnapshotChanged("The live state changed during preflight")
            if before != [file_facts(path) for path in files]:
                raise LiveSnapshotChanged("The live state changed during preflight")
            with _connect(snapshot) as db:
                yield db
    else:
        with _connect(store, immutable=True) as db:
            yield db


@contextmanager
def _readonly(root, *, extra_space=()):
    fd = _open_private(root / "locks" / "maintenance.lock", os.O_RDONLY)
    try:
        if not _flock_try(fd, fcntl.LOCK_SH):
            raise StateError(STATE_IN_USE)
        with _snapshot(root, extra_space=extra_space) as db:
            yield db
    finally:
        os.close(fd)


def _operations(db):
    version = db.execute("PRAGMA user_version").fetchone()[0]
    for prefix, turns in (("", "turn"), ("codex_", "codex_task_turn")):
        close_pending = "0"
        if not prefix:
            settled_close = (
                """AND NOT EXISTS (
                         SELECT 1 FROM v026_task_close s WHERE s.task_id=o.task_id AND s.operation_id=o.operation_id
                           AND s.native_state IN ('closed','unconfirmed')
                       )""" if version == SCHEMA_VERSION else ""
            )
            close_pending = f"""json_extract(k.head_json,'$.native_session_closed') IS NOT 1 AND EXISTS (
                      SELECT 1 FROM action c WHERE c.operation_id=o.operation_id AND c.kind='close'
                        AND c.phase IN ('intent','attempting','sent','unknown')
                    ) {settled_close}"""
        yield from db.execute(f"""
            SELECT o.*,a.action_id,a.phase,a.receipt_json,k.head_json,k.active_operation_id,k.current_operation_id,
              r.turn_id,r.terminal_kind,r.terminal_at,r.terminal_seq,r.connection_id,
              r.outcome_json AS turn_outcome_json,
              EXISTS (SELECT 1 FROM {prefix}interaction i WHERE i.operation_id=o.operation_id
                      AND i.state IN ('pending','conflict','auto_pending','reply_unknown','reply_written')) AS pending,
              EXISTS (SELECT 1 FROM {prefix}action c WHERE c.operation_id=o.operation_id
                      AND c.kind NOT IN ('prompt','close') AND c.phase IN ('intent','attempting','sent','unknown'))
                    AS turn_control_pending,
              ({close_pending}) AS close_pending
            FROM {prefix}operation o
            JOIN {prefix}task k USING(task_id,provider)
            LEFT JOIN {prefix}action a ON a.operation_id=o.operation_id AND a.kind='prompt'
            LEFT JOIN {turns} r ON r.operation_id=o.operation_id
            ORDER BY o.rowid
        """)


def _status(row, *, writer=False):
    if writer or row["close_pending"]:
        return "needs_finalize"
    # Reply and cancel records are evidence about their original prompt.
    # They cannot keep that prompt active after a matching native terminal.
    if row["terminal_kind"]:
        return "other"
    if row["pending"] or row["turn_control_pending"]:
        return "needs_finalize"
    if row["phase"] == "not_sent":
        return "other"
    outcome = json.loads(row["outcome_json"])
    receipt = json.loads(row["receipt_json"] or "{}")
    if (row["phase"] in {"attempting", "unknown"} or outcome.get("native_prompt_send_unknown")
            or row["phase"] == "sent" and receipt.get("write_status") == "unknown"):
        return "send_unknown"
    if row["phase"] != "intent" or row["active_operation_id"] == row["operation_id"]:
        return "needs_finalize"
    return "other"


def _probe_task_lock(root, row):
    task_id = row["task_id"]
    _check_task_id(task_id)
    relative = f"locks/task-{task_id}.lock"
    path = root / relative
    matches = dict.fromkeys(("device", "inode", "token"))
    detail = {"path": relative, "status": "unverified", "matches": matches,
              "path_matches": None, "same_device_as_root": None, "exclusive_lock": None}
    acquired = None
    try:
        head = json.loads(row["head_json"])
        identity = head.get("lock_identity") if isinstance(head, dict) else None
        _validate_lock_identity(identity)
        detail["recorded_device"] = identity["device"]
        directory = path.parent.lstat()
        _check_private(directory, path.parent, directory=True)
        original = path.lstat()
        _check_task_lock_file(original, path)
        fd = _open_private(path, os.O_RDONLY)
        try:
            try:
                acquired = _flock_try(fd)
            except OSError:
                # Still report the identity comparisons if lock support is unverified.
                pass
            detail["exclusive_lock"] = acquired
            opened = os.fstat(fd)
            _check_task_lock_file(opened, path)
            matches.update(device=opened.st_dev == identity["device"], inode=opened.st_ino == identity["inode"])
            detail["observed_device"] = opened.st_dev
            token = identity["token"].encode("ascii")
            matches["token"] = os.pread(fd, len(token) + 1, 0) == token
            current = path.lstat()
            _check_task_lock_file(current, path)
            current_directory = path.parent.lstat()
            _check_private(current_directory, path.parent, directory=True)
            detail["path_matches"] = (os.path.samestat(opened, original) and os.path.samestat(opened, current)
                                      and os.path.samestat(directory, current_directory))
            root_info = root.lstat()
            _check_private(root_info, root, directory=True)
            detail["same_device_as_root"] = opened.st_dev == root_info.st_dev
        finally:
            os.close(fd)
    except UnsafeStatePath:
        detail["path_matches"] = False
        return acquired is False, detail, None, None
    except (OSError, StateError, TypeError, ValueError):
        return acquired is False, detail, None, None

    writer = acquired is False
    if acquired is None:
        return writer, detail, None, None
    birth = getattr(opened, "st_birthtime", 0)
    proof = {"path": relative, "recorded": identity, "observed_device": opened.st_dev,
             "observed_inode": opened.st_ino, "birth_us": round(birth * _MICROSECONDS) if birth > 0 else None,
             "matches": matches,
             "path_matches": True, "same_device_as_root": True, "exclusive_lock": True}
    if not (acquired and detail["path_matches"] and detail["same_device_as_root"]):
        proof = None
    if detail["path_matches"] and detail["same_device_as_root"] and all(matches.values()):
        return writer, None, None, proof
    only_device_changed = not matches["device"] and matches["inode"] and matches["token"]
    if only_device_changed and detail["path_matches"] and detail["same_device_as_root"] and acquired:
        detail["status"] = "device_drift"
        # Keep the original token in the private approval input only.
        approval = {"provider": row["provider"], "task_id": task_id, "path": relative,
                    "recorded": identity, "observed_device": opened.st_dev}
        return writer, detail, approval, proof
    detail["status"] = "mismatch"
    return writer, detail, None, None


def _task_lock_findings(db, root):
    findings, drifts, locks = {}, [], {}
    for row in db.execute("""
        SELECT provider,task_id,head_json FROM task
        UNION ALL
        SELECT provider,task_id,head_json FROM codex_task
        ORDER BY provider,task_id
    """):
        writer, detail, drift, proof = _probe_task_lock(root, row)
        key = row["provider"], row["task_id"]
        if writer or detail is not None:
            findings[key] = writer, detail
        if drift is not None:
            drifts.append(drift)
        if proof is not None:
            locks[key] = proof
    return findings, drifts, locks


def _lock_mismatch(findings):
    return any(detail is not None and detail["status"] != "device_drift" for _, detail in findings.values())


def _legacy_reboot_proof(db, source, row, lock, volume, history):
    if row["phase"] not in {"sent", "confirmed"} or row["turn_id"] is None:
        raise LegacyPromptEvidenceError("Original written prompt and turn are required.")
    pending = {key: row[key] for key in ("active_operation_id", "pending", "turn_control_pending", "close_pending")}
    if row["provider"] == "codex":
        pending["steer_pending"] = db.execute("""
            SELECT 1 FROM v025_steer
            WHERE (task_id,operation_id,turn_id)=(?,?,?) AND state IN ('send_unknown','accepted')
            LIMIT 1
        """, (row["task_id"], row["operation_id"], row["turn_id"])).fetchone() is not None
    if any(pending.values()):
        raise LegacyPromptEvidenceError("An active operation or independent native action is pending.")
    outcome = json.loads(row["outcome_json"])
    ended = outcome.get("observation_end_basis")
    local_end = ended.get("local_end") if isinstance(ended, dict) else None
    if not isinstance(local_end, dict) or not (local_end.get("reason") and local_end.get("recorded_at")):
        raise LegacyPromptEvidenceError("The local observation has no recorded end.")
    if lock is None:
        raise LegacyPromptEvidenceError("The original task lock was not verified as available on the source volume.")
    volume = volume()
    if volume is None or volume.get("device") != lock["observed_device"]:
        raise LegacyPromptEvidenceError("The source is not on a verified internal local volume.")

    prompt = legacy_written_prompt(db, Path(source["path"]), row)
    history = history()
    if history is None:
        raise LegacyPromptEvidenceError("The current boot and its login accounting could not be reconciled.")
    receipts = []
    for receipt in prompt["receipts"]:
        offset = datetime.fromisoformat(receipt["recorded_at"]) - _EPOCH
        stamp = (offset.days * 86400 + offset.seconds) * _MICROSECONDS + offset.microseconds
        # A cold restore rebinds task heads to freshly created locks. In a later
        # generation verify this file already existed when the prompt was written.
        if source["generation"]["install_epoch"] > 1 and (
            lock["birth_us"] is None or lock["birth_us"] >= stamp
        ):
            raise LegacyPromptEvidenceError("The recorded task lock could have been created after the original write.")
        interval = history.interval_at(stamp)
        if interval is None:
            raise LegacyPromptEvidenceError("A write receipt is not strictly inside an ended earlier boot interval.")
        start, end = interval
        receipts.append(receipt | {"boot_interval": {"start": asdict(start), "end": asdict(end)}})
    return prompt | {
        "reason": ORIGINAL_HOST_REBOOT, "version": 2, "source": source,
        "request_key": row["request_key"], "phase": row["phase"], "local_end": local_end,
        "prior_state": outcome.get("state"), "task_lock": lock, "volume": volume,
        "pending": pending,
        "boot": {"uuid_sha256": history.boot_uuid_sha256, "record": asdict(history.records[-1]),
                 "kernel_time_within_tolerance": True},
        "receipts": receipts, "disposition": {"terminal_kind": "native_stop", "stop_reason": "interrupted",
                                             "business_outcome": "unknown", "capacity": "released",
                                             "release_basis": "native_terminal"},
    }


def _published_reboot(proof):
    return {"reason": ORIGINAL_HOST_REBOOT, "evidence_sha256": fingerprint(proof),
            **proof["disposition"], "write_receipts": [
                {key: row[key] for key in ("recorded_at", "ref", "boot_interval")} for row in proof["receipts"]
            ]}


def _report_records(report, db, findings, locks, *, legacy_source=None):
    records = {"needs_finalize": [], "send_unknown": [], "other": []}
    remaining = findings.copy()
    finalizations = []
    report.pop("boot_observation", None)
    # Both providers use the same snapshot of the system accounting.
    get_volume = cache(lambda: local_volume_identity(legacy_source))

    @cache
    def boot_history():
        history = read_boot_history()
        if history is not None:
            report["boot_observation"] = {"sec": history.sec, "usec": history.usec, "observed_at": utc_now()}
        return history

    for row in _operations(db):
        key = row["provider"], row["task_id"]
        writer, detail = False, None
        if row["current_operation_id"] == row["operation_id"]:
            writer, detail = remaining.pop(key, (False, None))
        status = _status(row, writer=writer)
        entry = {key: row[key] for key in
                 ("provider", "task_id", "operation_id", "turn_id", "request_key", "phase")}
        if writer:
            entry["writer"] = "task_lock_held"
        if detail is not None:
            entry["task_lock"] = detail
        if (legacy_source is not None and status == "needs_finalize" and not row["terminal_kind"]
                and row["provider"] in {"codex", "kimi"}):
            try:
                proof = _legacy_reboot_proof(
                    db, report["source"], row, locks.get(key), get_volume, boot_history,
                )
            except LegacyPromptEvidenceError as error:
                entry["finalization_error"] = str(error)
            else:
                route = proof["route"]
                entry["finalization"] = _published_reboot(proof) | {"original_program": {
                    "path": route["agent_route"]["path"], "route": route["kind"],
                    "route_id": route["agent_route"]["entry_id"], "recognition": route["executable"]["kind"],
                }}
                finalizations.append(proof)
                status = "other"
        records[status].append(entry)
    # Historical tasks may have a lock without a current operation.
    for (provider, task_id), (writer, detail) in remaining.items():
        entry = dict(provider=provider, task_id=task_id, operation_id=None, turn_id=None, request_key=None, phase=None)
        if writer:
            entry["writer"] = "task_lock_held"
        if detail is not None:
            entry["task_lock"] = detail
        records["needs_finalize" if writer else "other"].append(entry)
    report.update(records=records, record_counts={kind: len(rows) for kind, rows in records.items()})
    fields = ("provider", "task_id", "operation_id", "turn_id", "action_id", "attempt_no")
    return sorted(finalizations, key=lambda proof: tuple(proof["binding"][key] for key in fields))


def _verify_source_task_locks(report, source, approved_drifts, *,
                              approved_finalizations=None, restoring_paused_legacy=False):
    # Recheck the approved lock facts after checkpointing and before archiving.
    with _connect(source / "store", immutable=True) as db:
        findings, drifts, locks = _task_lock_findings(db, source)
        mismatch = not restoring_paused_legacy and _lock_mismatch(findings)
        writer = any(held for held, _ in findings.values())
        if not mismatch and not writer and drifts == approved_drifts and approved_finalizations is None:
            return
        finalizations = _report_records(report, db, findings, locks,
                                        legacy_source=source if approved_finalizations is not None else None)
        source_matches = approved_finalizations is None or _describe_db(db, source) == report["source"]
    if mismatch:
        raise StateError(LOCK_IDENTITY_ERROR)
    if writer:
        raise StateError("A task lock is held after preflight. See records.")
    if drifts != approved_drifts:
        raise StateError("Task lock device drift changed after approval. Review a fresh dry-run.")
    if not source_matches or finalizations != approved_finalizations or report["records"]["needs_finalize"]:
        raise StateError(REBOOT_APPROVAL_ERROR)


def _record_legacy_reboot(db, operation, row, root_id, proof, boot_observation):
    binding = proof["binding"] | {"state_root_id": root_id}
    public = _published_reboot(proof)
    observed_at = boot_observation["observed_at"]
    basis = public | {"owner_epoch": binding["owner_epoch"], "connection_id": binding["connection_id"],
                      "observed_at": observed_at}
    evidence = {"binding": binding, "reason": ORIGINAL_HOST_REBOOT, "observed_at": observed_at,
                "source_ref": public["write_receipts"][0]["ref"], "terminal_basis": basis,
                "legacy_finalization": proof, "boot_observation": boot_observation}
    prefix = "codex_" if operation.provider == "codex" else ""
    turns = "codex_task_turn" if prefix else "turn"
    turn_id = binding["turn_id"]
    terminal = db.execute(f"""
        UPDATE {turns} SET terminal_kind='native_stop',terminal_at=?,
            outcome_json=json_set(outcome_json,'$.stop_reason','interrupted','$.terminal_basis',json(?))
        WHERE task_id=? AND operation_id=? AND turn_id=? AND terminal_kind IS NULL RETURNING turn_id
    """, (observed_at, dumps(basis), operation.task_id, operation.operation_id, turn_id)).fetchone()
    if terminal is None:
        raise StateError("The approved original turn changed in the candidate generation.")
    db.execute(f"""
        UPDATE {prefix}operation SET outcome_json=json_set(outcome_json,'$.state','interrupted')
        WHERE task_id=? AND operation_id=?
    """, (operation.task_id, operation.operation_id))
    # Register the slot after updating the old turn so the lifecycle trigger
    # cannot install its minimal release receipt before the full proof.
    db.execute("""
        INSERT INTO v026_capacity(provider,task_id,operation_id,started_at,state) VALUES (?,?,?,?,'held')
    """, (operation.provider, operation.task_id, operation.operation_id, row["accepted_at"]))
    observations.record_terminal(db, operation, turn_id, "native_stop", evidence)
    observations.record_outcome(db, operation, "unknown", evidence)


def _seed_legacy(db, root_id, finalizations, boot_observation):
    approved = {tuple(proof["binding"][key] for key in ("provider", "task_id", "operation_id")): proof
                for proof in finalizations}
    for row in list(_operations(db)):
        operation = OperationRef(row["provider"], row["task_id"], row["operation_id"])
        reference = (operation.provider, operation.task_id, operation.operation_id)
        head = json.loads(row["head_json"])
        db.execute("""
            INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version,prompt_action_id)
            VALUES (?,?,?,1,?)
        """, (*reference, row["action_id"]))
        if (proof := approved.pop(reference, None)) is not None:
            _record_legacy_reboot(db, operation, row, root_id, proof, boot_observation)
        if _status(row) == "send_unknown":
            db.execute("""
                INSERT INTO v026_capacity(provider,task_id,operation_id,started_at,state)
                VALUES (?,?,?,?,'held_unknown')
            """, (*reference, row["accepted_at"]))
        binding = asdict(operation) | {"state_root_id": root_id}
        if row["turn_id"] and row["terminal_kind"] and row["terminal_at"]:
            binding |= {"turn_id": row["turn_id"], "connection_id": row["connection_id"]}
            evidence = {"binding": binding, "observed_at": row["terminal_at"],
                        "source_ref": str(row["terminal_seq"]) if row["terminal_seq"] is not None else None}
            observations.record_terminal(db, operation, row["turn_id"], row["terminal_kind"], evidence)
        if head.get("native_session_closed") and row["operation_id"] == row["current_operation_id"]:
            observations.record_close(db, operation, "closed", {"binding": binding,
                                       "observed_at": None, "source_ref": head.get("close_action_id")})
    if approved:
        raise StateError("The candidate generation is missing approved original operations.")


def _objects(db, database="main"):
    return {row[0] for row in db.execute(f"""
        SELECT name FROM {database}.sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'
    """)}


def _copy_codex_evidence(db, original, reserve):
    before = original.execute("SELECT count(*) FROM codex_evidence").fetchone()[0]
    batch = []
    batch_bytes = copied = 0

    def flush():
        nonlocal batch_bytes, copied
        if not batch:
            return
        reserve(batch_bytes)
        with db:
            for scope, row, payload, storage in batch:
                insert_record(db, scope, row["category"], row["kind"], row["recorded_at"], payload, row["bytes"],
                              row["sha256"], row["event_sha256"], event_id=row["event_id"], storage=storage)
        copied += len(batch)
        batch.clear()
        batch_bytes = 0

    # The frozen source is separate from the candidate writer. Stream it in
    # primary-key order, and keep large BLOB work out of the receipt batches.
    for row in original.execute("SELECT * FROM codex_evidence ORDER BY event_id"):
        payload = row["payload"]
        page = prepare_page(row["kind"], payload=payload, scope=row,
                            read_ref=lambda ref: record_ref(original, ref))
        storage = INLINE_STORAGE
        if page is not None:
            body_id = None
            if page.body is not None:
                body_id = completed_body(db, page.body)
                if body_id is None:
                    ready = False
                    while not ready:
                        reserve(SHARD_BYTES)
                        with db:
                            body_id, ready = stage_body(db, page.body)
            payload, storage = None, page.storage(body_id)
        scope = tuple(row[key] for key in (
            "task_id", "operation_id", "turn_id", "connection_id", "owner_epoch", "action_id", "attempt_no",
        ))
        size = 256 + (len(payload) if payload is not None else sum(len(part) for part in storage if isinstance(part, bytes)))
        if len(batch) == 64 or batch_bytes + size > SHARD_BYTES:
            flush()
        columns = ("category", "kind", "recorded_at", "bytes", "sha256", "event_sha256", "event_id")
        batch.append((scope, {key: row[key] for key in columns}, payload, storage))
        batch_bytes += size
    flush()
    if copied != before:
        raise StateError("Historical Codex evidence row counts differ")
    return copied


def _rebuild(store, token, source, source_store, archive_sha, *, reserve, finalizations, boot_observation):
    reserve(SHARD_BYTES)
    destination = store / DATABASE
    fd = _open_private(destination, os.O_CREAT | os.O_EXCL | os.O_RDWR)
    os.close(fd)
    with closing(sqlite3.connect(destination.as_uri() + "?mode=rw", uri=True)) as db:
        db.row_factory = sqlite3.Row
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
            raise StateError("Could not enable WAL for the candidate generation")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA wal_autocheckpoint=256")
        db.execute("PRAGMA journal_size_limit=0")
        db.execute("ATTACH DATABASE ? AS previous", ((source_store / DATABASE).as_uri() + "?mode=ro&immutable=1",))
        with db:
            db.executescript(f"BEGIN IMMEDIATE;\nPRAGMA application_id={APPLICATION_ID};\n"
                             f"PRAGMA user_version={SCHEMA_VERSION};\n{ACTIVE_DDL}")
            old_tables = _objects(db, "previous")
            for name in old_tables & _OPTIONAL_SCHEMA.keys():
                db.execute(_OPTIONAL_SCHEMA[name])
            if any(row[1] == "file_identity" for row in db.execute("PRAGMA previous.table_info(v025_program_observation)")):
                ensure_program_file_identity(db)
            if old_tables - (_objects(db) | {"codex_evidence"}):
                raise StateError("The candidate schema would omit an existing table")
        # A cursor on the writer, even one selecting an attached source,
        # can pin the candidate's WAL across commits. Keep the scan separate.
        with _connect(source_store, immutable=True) as original:
            for table in sorted(old_tables - {"codex_evidence", "v026_cutover"}):
                _copy_table(db, original, table, reserve)
            count = _copy_codex_evidence(db, original, reserve) if "codex_evidence" in old_tables else 0
        with db:
            db.execute("DELETE FROM main.sqlite_sequence")
            db.execute("INSERT INTO main.sqlite_sequence SELECT * FROM previous.sqlite_sequence")
            if source.schema_version == LEGACY_SCHEMA_VERSION:
                _seed_legacy(db, source.state_root_id, finalizations, boot_observation)
            db.execute("INSERT INTO v026_cutover VALUES (1,?,?)", (token, archive_sha))
            db.execute("UPDATE codex_extension SET version=?", (CODEX_VERSION,))
        if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise StateError("Candidate foreign-key check failed")
    checkpoint(store)
    return count


def _copy_table(db, source, table, reserve):
    if not table.isascii() or not table.replace("_", "").isalnum():
        raise StateError("Invalid existing table name")
    columns = [row[1] for row in db.execute(f"PRAGMA previous.table_info({table})")]
    if any(not column.isascii() or not column.replace("_", "").isalnum() for column in columns):
        raise StateError("Invalid existing state column")
    names = ",".join(f'"{column}"' for column in columns)
    sizes = "+".join(f'coalesce(length(CAST("{column}" AS BLOB)),0)' for column in columns)

    def copy(low, high, size):
        reserve(size)
        with db:
            db.execute(f"""
                INSERT INTO main."{table}"({names}) SELECT {names} FROM previous."{table}"
                WHERE rowid BETWEEN ? AND ? ORDER BY rowid
            """, (low, high))

    start = end = None
    batch_rows = batch_bytes = count = 0
    for row_id, size in source.execute(f'SELECT rowid,{sizes} FROM "{table}" ORDER BY rowid'):
        if batch_rows and (batch_rows == 64 or batch_bytes + size > SHARD_BYTES):
            copy(start, end, batch_bytes)
            start = None
            batch_rows = batch_bytes = 0
        if start is None:
            start = row_id
        end = row_id
        batch_rows += 1
        batch_bytes += size
        count += 1
    if batch_rows:
        copy(start, end, batch_bytes)
    if db.execute(f'SELECT count(*) FROM main."{table}"').fetchone()[0] != count:
        raise StateError("Historical state row counts differ")


def _rebind_target(root, lock, old, *, keep_identity):
    store = root / "store"
    rebound = stage_task_locks(root / "locks", old.locks)
    update_stage(store, old.identity["install_epoch"] + 1, segments={}, locks=rebound,
                 state_root_id=old.state_root_id if keep_identity else None)
    recover_cold_restore(root, os.fstat(lock))
    checkpoint(store)
    generation = inspect_generation(store, exact=True)
    verify_task_locks(root, generation.locks)
    return generation


def _restore_into(root, lock, source, source_manifest, *, keep_identity):
    old = _extract(source, root / "store", source_manifest)
    if (policy := archived_policy(source_manifest)) is not None:
        write_policy(root, policy)
    return _rebind_target(root, lock, old, keep_identity=keep_identity)


def _build_target(target, lock, source_store, generation, token, archive_sha, reserve, *, finalizations,
                  boot_observation):
    store = target / "store"
    _ensure_dir(store)
    create_layout(store)
    for fact in generation.files:
        relative = fact["path"]
        if relative == DATABASE:
            continue
        reserve(fact["bytes"])
        destination = store / relative
        destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with os.fdopen(_open_private(source_store / relative, os.O_RDONLY), "rb") as src, os.fdopen(
            _open_private(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb"
        ) as dst:
            if digest_stream(src, fact["bytes"], dst) != (fact["bytes"], fact["sha256"]) or src.read(1):
                raise StateError("Candidate evidence file disagrees with the pre-cut archive")
            dst.flush()
            os.fsync(dst.fileno())
    count = _rebuild(store, token, generation, source_store, archive_sha, reserve=reserve,
                     finalizations=finalizations, boot_observation=boot_observation)
    sync_generation(store)
    result = _rebind_target(target, lock, generation, keep_identity=True)
    reserve()
    return result, count


def _release_plan(args, release, *, projects=()):
    if release is None:
        from chancery import release
    install = Path(args.install_dir).expanduser().resolve(strict=True)
    scope = tuple(dict.fromkeys([*projects, *getattr(args, "project", ())]))
    return release, release.plan_use(install, args.release, projects=scope)


def _window_plan(args, report, plan, source, target, backup, *, lock_drifts, lock_mismatch,
                 finalizations_sha256=None, rollback_cut_id=None, policy=None, earlier=None):
    from chancery.agents.cutover_setup import registration_plan

    # Rollback after an interrupted rebind may still have entries on both
    # generations. Read the saved pre-cut scope alongside the actual files.
    roots = {str(source)}
    if earlier is not None:
        roots.update(earlier["approval"]["source_roots"])
    projects = plan.get("projects", [])
    registrations, routes = [], []
    if "registrations" in plan:
        from chancery.release import _registration_inventory, observe_registrations

        install = Path(plan["install_dir"])
        recorded = _registration_inventory(install)["registrations"]
        observed = list(observe_registrations(install, projects, recorded=recorded))
        if [row for row, _ in observed] != plan["registrations"]:
            raise StateError("Registrations changed during preflight. Review a fresh plan.")
        registrations, routes = registration_plan(observed, roots, policy=policy, earlier=earlier)
    report.update(
        affected_registrations=plan["affected_registrations"], registrations=registrations,
        pointer={key: plan[key] for key in ("from", "to", "install_dir", "version") if key in plan}
        | {"status": "planned"},
        backup_directory=str(backup),
    )
    if policy is not None:
        report["routes"] = routes
    approval = {
        "projects": projects, "source_roots": sorted(roots), "source": report["source"], "target": report["target"],
        "backup_directory": str(backup), "pre_cut_backup": report.get("pre_cut_backup"),
        "policy_revision": report.get("policy_revision"), "release_snapshot": plan.get("snapshot_sha256"),
        "registrations": registrations, "routes": routes,
    }
    if lock_drifts:
        approval["task_lock_device_drifts"] = lock_drifts
    if finalizations_sha256 is not None:
        approval["legacy_finalizations_sha256"] = finalizations_sha256
        report["legacy_finalizations_sha256"] = finalizations_sha256
    if rollback_cut_id is not None:
        approval["rollback_cut_id"] = rollback_cut_id
    approval_id = fingerprint(approval)
    required = bool(lock_drifts or finalizations_sha256 or rollback_cut_id) or (
        "registrations" in plan and bool(
            plan["affected_registrations"] or any(row["disposition"] == "rebind" for row in registrations)
        )
    )
    selected = getattr(args, "approve", None)
    report.update(approval_sha256=approval_id, approval_required=required, approval={
        "projects": projects, "source_roots": sorted(roots), "status": "confirmed" if selected == approval_id else (
            "required" if required else "command_scope"
        ),
    })
    if lock_drifts:
        report["approval"]["task_lock_device_drifts"] = len(lock_drifts)
    if lock_mismatch:
        raise StateError(LOCK_IDENTITY_ERROR)
    if any(row["disposition"] == "needs_review" for row in registrations):
        raise StateError("Some Chancery registrations could not be verified. Review the reported locations before switching.")
    if any(not row["equal"] for row in routes):
        raise StateError("The supplied policy would change or omit an observed legacy route's permissions")
    if not args.dry_run and (required or selected) and selected != approval_id:
        raise StateError("Review a fresh dry-run and provide its approval_sha256 with --approve.")


def _switch(report, release, plan, source, target, token):
    report["stage"] = "pointer"
    _save_receipt(source, report)
    report["pointer"] = {**release.apply_use(plan), "status": "verified"}
    if report["pointer"]["current"] != plan["to"]:
        raise StateError("The release switch did not confirm current")
    report["stage"] = "registrations"
    report["registration_readback"] = [
        {key: row[key] for key in ("client", "scope", "location")}
        | {"status": "kept_paused" if report.get("mode") == "read_only" else "pending"}
        for row in report["registrations"] if row["disposition"] == "rebind"
    ]
    _save_receipt(source, report)
    _fence(source, token, "switched", cut_id=report["cut_id"], target=report["target"],
           backup=report["backup"])
    _save_receipt(target, report)
    if not report["registration_readback"] or report.get("mode") == "read_only":
        guard = release.confirm_use(report["pointer"]) if "release_sha256" in plan else nullcontext()
        with guard:
            _finish(report, source, target, token)


def _finish(report, source, target, token):
    completed = report | {"status": "restored" if report.get("rollback_id") else "activated", "stage": "complete"}
    _fence(source, token, "complete", cut_id=report["cut_id"], target=report["target"], backup=report["backup"])
    _save_receipt(target, completed)
    _save_receipt(source, completed)
    if report.get("mode") == "read_only":
        _fence(target, token, "read_only", cut_id=report["cut_id"])
    else:
        _unfence(target)
    report.update(completed)


def _migrate_preflight(args, db, report, source, target, backup, plan, approved):
    from chancery.policy.config import parse_policy

    report["source"] = _describe_db(db, source)
    version = report["source"]["schema_version"]
    info = codex_metadata(db)
    if version != LEGACY_SCHEMA_VERSION:
        if version != SCHEMA_VERSION or info is None or info["version"] != INLINE_CODEX_VERSION:
            raise StateError("Migration requires a v0.2.5 source or the earlier inline v0.2.6 layout")
        original, _ = read_policy(source / POLICY)
        if original != approved:
            raise StateError("Use the source policy for the v0.2.6 storage migration")
    report["policy_revision"] = sha256(approved).hexdigest()
    findings, drifts, locks = _task_lock_findings(db, source)
    legacy_source = source if version == LEGACY_SCHEMA_VERSION else None
    finalizations = _report_records(report, db, findings, locks, legacy_source=legacy_source)
    _window_plan(args, report, plan, source, target, backup, policy=parse_policy(approved),
                 lock_drifts=drifts, lock_mismatch=_lock_mismatch(findings),
                 finalizations_sha256=fingerprint(finalizations) if finalizations else None)
    store = source / "store"
    logical, _, database, wal = _tree_size(store)
    files = sum(path.is_file() for path in store.rglob("*"))
    events = db.execute("SELECT count(*) FROM codex_evidence").fetchone()[0] if info is not None else 0
    tasks = db.execute("SELECT (SELECT count(*) FROM task)+(SELECT count(*) FROM codex_task)").fetchone()[0]
    volume = os.statvfs(_existing(target))
    locks = tasks * (volume.f_frsize or volume.f_bsize)
    rebuilt_database = database + events * 1024
    source_policy_bytes = len(approved) if version == SCHEMA_VERSION else 0
    build_wal = max(32 * 1024 * 1024, _staged_wal_bytes(rebuilt_database))
    allocations = (
        ("pre-cut backup", backup, _backup_space(logical, files, source_policy_bytes)),
        ("candidate state", target, logical + events * 1024 + locks + len(approved)),
        ("candidate build WAL", target, build_wal + _wal_index_bytes(build_wal)),
        ("source checkpoint", source, wal + _wal_index_bytes(wal)),
    )
    report["space_bytes"] = {role: amount for role, _, amount in allocations}
    report["space_bytes"]["reserve"] = max(1024 * 1024, (logical + 9) // 10)
    return (allocations, logical), drifts, finalizations if legacy_source is not None else None


def migrate(args, report, release=None):
    source, target, backup = _paths(args)
    release, plan = _release_plan(args, release)
    approved = Path(args.policy_file).expanduser().read_bytes()
    report["target"] = {"path": str(target), "schema_version": SCHEMA_VERSION}
    if args.dry_run:
        with _readonly(source) as db:
            if os.path.lexists(source / MARKER):
                raise StateError("Source is already in maintenance or a paused cutover")
            space, _, _ = _migrate_preflight(args, db, report, source, target, backup, plan, approved)
        _space(*space)
        return
    with _exclusive(source):
        if os.path.lexists(source / MARKER):
            raise StateError("Source is already in maintenance or a paused cutover")
        with _snapshot(source) as db:
            space, drifts, finalizations = _migrate_preflight(args, db, report, source, target, backup, plan, approved)
        _space(*space)
        if report["records"]["needs_finalize"]:
            raise StateError("Operations still require finalization")
        with _target_lock(target) as lock, _persist_failure(source, report):
            _migrate_locked(report, release, plan, source, target, backup, lock, approved, drifts, finalizations)


def _migrate_locked(report, release, plan, source, target, backup, lock, approved, drifts, finalizations):
    token = uuid4().hex
    report.update(status="paused", cut_id=token, stage="fence")
    lineage = {"cut_id": token, "source": report["source"], "target": report["target"]}
    if finalizations:
        # Preserve the original approval even if interruption precedes the
        # first receipt write or a later verification updates the report.
        lineage["legacy_finalizations_sha256"] = report["legacy_finalizations_sha256"]
    _fence(source, token, "fenced", **lineage)
    _fence(target, token, "prepared", **lineage)
    _save_receipt(source, report)
    _prepare_migration(report, source, target, backup, lock, approved, token, lineage, drifts, finalizations)
    _fence(source, token, "switching", **lineage, backup=report["backup"])
    _switch(report, release, plan, source, target, token)


def _prepare_migration(report, source, target, backup, lock, approved, token, lineage, drifts, finalizations):
    store = source / "store"
    report["stage"] = "pre_cut_backup"
    checkpoint(store)
    data = inspect_generation(store, exact=False)
    if data.schema_version != report["source"]["schema_version"] or data.state_root_id is None:
        raise StateError("Source generation changed during migration")
    _verify_source_task_locks(report, source, drifts, approved_finalizations=finalizations)
    archive, _ = _save_backup(store, backup, data)
    sha = file_facts(archive)[1]
    report["backup"] = {"path": str(archive), "sha256": sha}
    _fence(source, token, "fenced", **lineage, backup=report["backup"])
    report["stage"] = "candidate_generation"
    _save_receipt(source, report)

    def reserve(next_write=0):
        # A batch can grow both the WAL and the database on checkpoint.
        needed = report["space_bytes"]["reserve"] + 2 * _staged_wal_bytes(next_write)
        if shutil.disk_usage(target).free < needed:
            raise StateError("Insufficient disk space to finish the staged migration")

    reserve()
    new, count = _build_target(target, lock, store, data, token, sha, reserve,
                               finalizations=finalizations or (), boot_observation=report.get("boot_observation"))
    database = next(fact for fact in data.files if fact["path"] == DATABASE)
    if file_facts(store / DATABASE) != (database["bytes"], database["sha256"]):
        raise StateError("Source database changed after the cut")
    report["verified_codex_events"] = count
    report["target"] |= _descriptor(new)
    revision = write_policy(target, approved)
    if data.schema_version == LEGACY_SCHEMA_VERSION:
        with _connect(target / "store") as db, db:
            db.execute("INSERT INTO v026_policy_publication VALUES (1,?,?,'migration')", (revision, utc_now()))
    checkpoint(target / "store")


def _changes(old, new):
    output = []
    shared_pre_cut = old.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
    for prefix, turns in (("", "turn"), ("codex_", "codex_task_turn")):
        original_tasks = {row[0] for row in old.execute(f"SELECT task_id FROM {prefix}task")}
        previous = {row["action_id"]: tuple(row) for row in old.execute(
            f"SELECT action_id,phase,attempt_no,receipt_json FROM {prefix}action")}
        session_join = "" if prefix else "LEFT JOIN native_session n ON n.session_key=r.session_key"
        turn_session = "r.thread_id" if prefix else "n.native_session_id"
        action_session = "thread_id" if prefix else "native_session_id"
        rows = new.execute(f"""
            SELECT a.*,o.provider,o.request_key,o.outcome_json,
                   coalesce({turn_session},json_extract(a.target_json,'$.{action_session}')) AS native_session_ref,
                   r.turn_id AS original_turn_id,r.terminal_kind
            FROM {prefix}action a JOIN {prefix}operation o USING(operation_id)
            LEFT JOIN {turns} r ON r.operation_id=o.operation_id
            {session_join}
        """)
        for row in rows:
            change = tuple(row[k] for k in ("action_id", "phase", "attempt_no", "receipt_json")) != previous.get(row["action_id"])
            unknown = row["phase"] in {"attempting", "unknown"} or (
                row["kind"] == "prompt" and not row["terminal_kind"]
                and json.loads(row["outcome_json"]).get("native_prompt_send_unknown"))
            if unknown or change and row["phase"] in {"sent", "confirmed"}:
                record = {k: row[k] for k in ("task_id", "operation_id", "request_key")}
                output.append(record | {"provider": row["provider"], "turn_id": row["original_turn_id"],
                              "in_pre_cut": row["task_id"] in original_tasks,
                              "native_session_ref": row["native_session_ref"],
                              "reason": "send_unknown" if unknown else "native_advanced",
                              "evidence_ref": row["action_id"]})
        for row in new.execute(f"""
            SELECT s.provider,s.task_id,s.operation_id,o.request_key,s.native_state,r.turn_id,
                   {turn_session} AS native_session_ref,
                   coalesce(json_extract(s.evidence_json,'$.source_ref'),'v026_task_close') AS evidence_ref
            FROM v026_task_close s JOIN {prefix}operation o USING(provider,task_id,operation_id)
            LEFT JOIN {turns} r ON r.operation_id=o.operation_id
            {session_join}
        """):
            before = old.execute(f"SELECT head_json FROM {prefix}task WHERE task_id=?", (row["task_id"],)).fetchone()
            if before is None or not json.loads(before[0]).get("native_session_closed"):
                output.append({**dict(row), "reason": "explicit_close", "in_pre_cut": before is not None})
    earlier_steers = {tuple(row) for row in old.execute("SELECT steer_id,state FROM v025_steer")}
    for row in new.execute("""
        SELECT s.steer_id,s.state,s.task_id,s.operation_id,s.turn_id,s.request_key,s.thread_id
        FROM v025_steer s WHERE s.state IN ('send_unknown','accepted','in_turn')
          AND EXISTS (SELECT 1 FROM v026_operation o WHERE o.provider='codex' AND o.task_id=s.task_id)
    """):
        if (row["steer_id"], row["state"]) in earlier_steers:
            continue
        in_pre_cut = old.execute("SELECT 1 FROM codex_task WHERE task_id=?", (row["task_id"],)).fetchone() is not None
        output.append({**{key: row[key] for key in ("task_id","operation_id","turn_id","request_key")},
                       "provider": "codex", "native_session_ref": row["thread_id"], "evidence_ref": row["steer_id"],
                       "reason": "send_unknown" if row["state"] == "send_unknown" else "native_advanced",
                       "in_pre_cut": in_pre_cut})
    for row in new.execute("""
        SELECT s.provider,s.task_id,s.operation_id,s.side_effects_json,o.request_key
        FROM v026_operation s JOIN (
            SELECT provider,task_id,operation_id,request_key FROM operation
            UNION ALL SELECT provider,task_id,operation_id,request_key FROM codex_operation
        ) o USING(provider,task_id,operation_id)
        WHERE s.side_effects_json<>'[]'
    """):
        table = "codex_task" if row["provider"] == "codex" else "task"
        in_pre_cut = old.execute(f"SELECT 1 FROM {table} WHERE task_id=?", (row["task_id"],)).fetchone() is not None
        earlier = old.execute("""
            SELECT side_effects_json FROM v026_operation WHERE (provider,task_id,operation_id)=(?,?,?)
        """, (row["provider"], row["task_id"], row["operation_id"])).fetchone() if shared_pre_cut else None
        saved = {effect["action_id"]: effect for effect in json.loads(earlier[0])} if earlier else {}
        effects = {effect["action_id"]: effect for effect in json.loads(row["side_effects_json"])}
        for action_id, effect in effects.items():
            if effect["state"] == "not_applied" or (effect["state"] == "applied" and effect == saved.get(action_id)):
                continue
            binding = effect["evidence"]["binding"]
            output.append({**{key: row[key] for key in ("provider","task_id","operation_id","request_key")},
                           "turn_id": binding.get("turn_id"), "native_session_ref": binding.get("native_session_id"),
                           "evidence_ref": action_id, "in_pre_cut": in_pre_cut,
                           "reason": "native_advanced" if effect["state"] == "applied" else "send_unknown"})
    return output


def _mark_closed(store, changes):
    with _connect(store) as db, db:
        for provider, task_id in {(item["provider"], item["task_id"]) for item in changes}:
            table = "codex_task" if provider == "codex" else "task"
            row = db.execute(f"SELECT head_json FROM {table} WHERE task_id=?", (task_id,)).fetchone()
            if row is not None:
                head = json.loads(row[0]) | {"native_session_closed": True, "rollback_closed": True}
                db.execute(f"UPDATE {table} SET head_json=?,owner_id=NULL,revision=revision+1 WHERE task_id=?",
                           (dumps(head), task_id))


def _export(backup, token, cut_id, changes):
    path = backup / f"rollback-{token}.json"
    with os.fdopen(_open_private(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "w", encoding="utf-8") as output:
        output.write(dumps({"cut_id": cut_id, "changes": changes}) + "\n")
        output.flush()
        os.fsync(output.fileno())
    _sync_dir(backup)
    return {"path": str(path), "sha256": file_facts(path)[1]}


def _check_rollback_source(source, version, pre_cut):
    fence = _fence_info(source) if os.path.lexists(source / MARKER) else None
    if fence is not None and fence["phase"] == "read_only":
        raise StateError("The read-only rollback root cannot become writable")
    if pre_cut:
        if fence is None:
            raise StateError(f"The schema {version} rollback source is not a paused cutover")
        if fence["phase"] != "fenced":
            raise StateError("Rollback must inspect the candidate generation after the switch started")
    return fence


def _rollback_archive(args, source, target, db, report):
    current = report["source"]
    version = current["schema_version"]
    info = codex_metadata(db) if version == SCHEMA_VERSION else None
    pre_cut = version == LEGACY_SCHEMA_VERSION or (info is not None and info["version"] == INLINE_CODEX_VERSION)
    fence = _check_rollback_source(source, version, pre_cut)
    reference = fence.get("backup") if pre_cut else db.execute(
        "SELECT cut_id,pre_cut_sha256 FROM v026_cutover WHERE singleton=1"
    ).fetchone()
    configured = args.pre_cut_backup or (reference["path"] if pre_cut and reference else None)
    archive = _external(source, configured) if configured else None
    if archive is not None:
        _external(target, archive)
    if pre_cut:
        report["cut_id"] = fence["token"]
        if version == LEGACY_SCHEMA_VERSION and fence.get("source") != current:
            raise StateError("Paused cutover fence names a different source generation")
    if archive is None or not os.path.lexists(archive):
        if pre_cut and (not reference or (version == LEGACY_SCHEMA_VERSION and not args.pre_cut_backup)):
            report["archive_status"] = "will_create_from_paused_source"
            return None, None, fence
        raise StateError("Rollback needs the existing cut archive")
    before = file_facts(archive)
    expected = reference and reference["sha256" if pre_cut else "pre_cut_sha256"]
    if before[1] != expected:
        reason = "paused source" if pre_cut else "candidate generation"
        raise StateError(f"Cut archive does not match the {reason}")
    manifest = read_archive(archive)
    if file_facts(archive) != before:
        raise StateError("Cut archive changed while it was being verified")
    if pre_cut and manifest["schema_version"] != version:
        raise StateError("Cut archive layout differs from the paused source")
    identity = current["generation"]
    if (manifest["root_id"] != identity["root_id"]
            or (manifest["install_epoch"] != identity["install_epoch"] if pre_cut
                else manifest["install_epoch"] >= identity["install_epoch"])):
        raise StateError("Cut archive has a different state generation identity")
    if not pre_cut:
        report["cut_id"] = reference["cut_id"]
    report["pre_cut_backup"] = {"path": str(archive), "sha256": before[1]}
    report["archive_status"] = "verified"
    return archive, manifest, fence


def _staged_wal_bytes(database):
    pages = (database + MIN_SQLITE_PAGE_BYTES - 1) // MIN_SQLITE_PAGE_BYTES
    return WAL_HEADER_BYTES + database + pages * WAL_FRAME_HEADER_BYTES


def _backup_space(logical, files, policy_bytes):
    # Include the tar headers, manifest entries and archived base64 policy.
    uncompressed = logical + files * 2048 + 2 * policy_bytes
    return uncompressed + uncompressed // 20 + 1024 * 1024


def _archive_extraction_space(manifest, path):
    volume = os.statvfs(_existing(path))
    block = volume.f_frsize or volume.f_bsize
    return _archive_size(manifest) + len(manifest["files"]) * block


def _rollback_allocations(source, target, backup, manifest, version, db):
    logical, _, database, wal = _tree_size(source / "store")
    archived = _archive_extraction_space(manifest, target) if manifest is not None else logical
    if manifest is not None:
        database = next(row["bytes"] for row in manifest["files"] if row["path"] == DATABASE)
    staged_wal = _staged_wal_bytes(database)
    counts = db.execute("SELECT (SELECT count(*) FROM task)+(SELECT count(*) FROM codex_task)").fetchone()[0]
    volume = os.statvfs(_existing(target))
    files = sum(path.is_file() for path in (source / "store").rglob("*"))
    source_policy_bytes = (source / POLICY).stat().st_size if version == SCHEMA_VERSION else 0
    policy = (archived_policy(manifest) if manifest is not None else None)
    restored_policy_bytes = len(policy or b"") if manifest is not None else source_policy_bytes
    allocations = [
        ("rollback backup", backup, _backup_space(logical, files, source_policy_bytes)),
        ("WAL checkpoint", source / "store", wal + _wal_index_bytes(wal)),
        ("restored generation and locks", target,
         archived + staged_wal + _wal_index_bytes(staged_wal) + restored_policy_bytes
         + counts * (volume.f_frsize or volume.f_bsize)),
    ]
    return allocations, max(logical, archived)


def _rollback_preflight(args, source, target, backup, db, report, plan, earlier):
    report["source"] = _describe_db(db, source)
    archive, manifest, fence = _rollback_archive(args, source, target, db, report)
    report["target"]["schema_version"] = (
        manifest["schema_version"] if manifest is not None else report["source"]["schema_version"]
    )
    findings, drifts, locks = _task_lock_findings(db, source)
    _report_records(report, db, findings, locks)
    restoring_paused_legacy = report["source"]["schema_version"] == LEGACY_SCHEMA_VERSION
    migration_digest = None
    if restoring_paused_legacy:
        # The fenced source and its archive preserve the original rows.
        # Restoring them with new task locks requires no proof of native exit.
        migration_digest = fence.get("legacy_finalizations_sha256")
        if any(held for held, _ in findings.values()):
            raise StateError("A task lock is held before rollback. See records.")
    elif earlier is not None and earlier.get("cut_id") == report["cut_id"]:
        migration_digest = earlier.get("legacy_finalizations_sha256")
    _window_plan(args, report, plan, source, target, backup, earlier=earlier,
                 lock_drifts=drifts, lock_mismatch=not restoring_paused_legacy and _lock_mismatch(findings),
                 finalizations_sha256=migration_digest,
                 rollback_cut_id=report["cut_id"] if restoring_paused_legacy else None)
    space = _rollback_allocations(source, target, backup, manifest, report["source"]["schema_version"], db)
    if args.dry_run:
        report["changes"] = []
        if manifest is not None and report["source"]["schema_version"] == SCHEMA_VERSION:
            temporary = Path(gettempdir())
            archived = _archive_extraction_space(manifest, temporary)
            _space((("preflight archive extraction", temporary, archived),), archived)
            with TemporaryDirectory(prefix="ch-rollback.") as scratch:
                historical = Path(scratch) / "store"
                _extract(archive, historical, manifest)
                with _connect(historical, immutable=True) as old:
                    report["changes"] = _changes(old, db)
    return (archive, manifest, fence), space, drifts


def _rollback_receipt(root):
    recorded = _saved_receipt(root)
    if recorded is not None:
        return recorded
    if os.path.lexists(root / MARKER):
        fence = _fence_info(root)
        source = fence.get("source", {})
        if fence["phase"] == "prepared" and source.get("path"):
            # The pointer may have moved before the target receipt was
            # saved. The original fenced root retains the approved scope.
            original = _saved_receipt(_validated_root(source["path"]))
            if (original is not None and original["cut_id"] == fence["cut_id"]
                    and original["target"]["path"] == str(root)):
                return original
    return None


def _preview_extraction(args, source):
    configured = args.pre_cut_backup
    if not configured and os.path.lexists(source / MARKER):
        fence = _fence_info(source)
        if fence["phase"] == "fenced":
            configured = (fence.get("backup") or {}).get("path")
    archive = _external(source, configured) if configured else None
    if archive is None or not os.path.lexists(archive):
        return ()
    temporary = Path(gettempdir())
    return (("preflight archive extraction", temporary, _archive_extraction_space(archive_manifest(archive), temporary)),)


def rollback(args, report, release=None):
    source, target, backup = _paths(args)
    earlier = _rollback_receipt(source)
    projects = (earlier or {}).get("approval", {}).get("projects", ())
    release, plan = _release_plan(args, release, projects=projects)
    report["target"] = {"path": str(target)}
    if args.dry_run:
        with _readonly(source, extra_space=_preview_extraction(args, source)) as db:
            _, space, _ = _rollback_preflight(args, source, target, backup, db, report, plan, earlier)
        _space(*space)
        return
    with _exclusive(source):
        if _rollback_receipt(source) != earlier:
            raise StateError("The source cutover receipt changed. Review a fresh dry-run.")
        with _snapshot(source) as db:
            archive, space, drifts = _rollback_preflight(args, source, target, backup, db, report, plan, earlier)
        _space(*space)
        if report["source"]["schema_version"] != LEGACY_SCHEMA_VERSION and report["records"]["needs_finalize"]:
            raise StateError("Operations still require finalization before rollback")
        with _target_lock(target) as lock, _persist_failure(source, report):
            _rollback_locked(report, release, plan, source, target, backup, lock, *archive, approved_drifts=drifts)


def _rollback_locked(report, release, plan, source, target, backup, lock, archive, manifest, source_fence, *,
                     approved_drifts):
    store = source / "store"
    token = uuid4().hex
    report.update(status="paused", rollback_id=token, stage="fence")
    if source_fence is None:
        _fence(source, token, "fenced", cut_id=report["cut_id"], target=report["target"])
    _fence(target, token, "prepared", cut_id=report["cut_id"], source=report["source"], target=report["target"])
    _save_receipt(source, report)
    report["stage"] = "post_cut_backup"
    checkpoint(store)
    current = inspect_generation(store, exact=False)
    restoring_paused_legacy = report["source"]["schema_version"] == LEGACY_SCHEMA_VERSION
    if restoring_paused_legacy and {"path": str(source), **_descriptor(current)} != report["source"]:
        raise StateError("Paused source generation changed after preflight")
    _verify_source_task_locks(report, source, approved_drifts, restoring_paused_legacy=restoring_paused_legacy)
    new_archive, new_manifest = _save_backup(store, backup, current)
    report["backup"] = {"path": str(new_archive), "sha256": file_facts(new_archive)[1]}
    if archive is None:
        archive, manifest = new_archive, new_manifest
        report["pre_cut_backup"] = report["backup"]
        report["archive_status"] = "verified"
        _mark(source, source_fence | {"backup": report["pre_cut_backup"]})
    cut_id, changes = report["cut_id"], []
    report["stage"] = "restore"
    _restore_into(target, lock, archive, manifest, keep_identity=False)
    if file_facts(archive)[1] != report["pre_cut_backup"]["sha256"]:
        raise StateError("Cut archive changed during restoration")
    if current.schema_version == SCHEMA_VERSION:
        with _connect(target / "store", immutable=True) as before, _connect(store, immutable=True) as after:
            changes = _changes(before, after)
    _mark_closed(target / "store", changes)
    checkpoint(target / "store")
    inspected = inspect_generation(target / "store", exact=True)
    report["target"] |= _descriptor(inspected)
    report["changes"] = changes
    report["export"] = _export(backup, token, cut_id, changes)
    # v0.2.5 ACP checks the saved close fact. Its Codex branch has no such guard.
    readonly = any(item["provider"] == "codex" and item["in_pre_cut"] for item in changes)
    report["mode"] = "read_only" if readonly else "closed"
    if readonly:
        report["readback"] = {"command": "state read", "state_dir": str(target)}
    _switch(report, release, plan, source, target, token)


def activate(args, report):
    from chancery.agents.cutover_setup import registration_readback
    from chancery.release import confirm_use

    from .classify import MODEB_FORMAT, classify_root

    target = _validated_root(args.state_dir)
    if classify_root(target).kind == MODEB_FORMAT:
        status = _modeb_cutover_status(target)
        if status["cut_id"] != args.cut_id:
            raise StateError("No matching prepared Mode B cutover at this target root")
        report.update(status)
        report["status"] = "paused"
        if status["pending_deliveries"]:
            raise StateError("Settle the listed legacy deliveries before Mode B activation")
        raise StateError("Mode B activation requires the integrated provider and host registration readback")
    saved = prepared_receipt(target)
    if saved is None or saved["cut_id"] != args.cut_id:
        raise StateError("No matching prepared cutover at this target root")
    source = _validated_root(saved["source"]["path"])
    if source == target:
        raise StateError("The cutover receipt names the same source and target")
    with _exclusive(source), _exclusive(target):
        saved = prepared_receipt(target)
        if saved is None or saved["cut_id"] != args.cut_id or saved["source"]["path"] != str(source):
            raise StateError("The prepared cutover changed before activation")
        report.update(saved, status="paused", stage="registrations")
        report.pop("error", None)
        token = report.get("rollback_id") or report["cut_id"]
        if _fence_info(source)["token"] != token or report.get("mode") == "read_only":
            raise StateError("The source and target no longer describe the same writable cutover")
        with _persist_failure(source, report), confirm_use(report["pointer"]) as install:
            with _connect(target / "store", immutable=True) as db:
                if _describe_db(db, target) != report["target"]:
                    raise StateError("The target state generation changed before activation")
            policy = None
            if "policy_revision" in report:
                with os.fdopen(_open_private(target / "policy.toml", os.O_RDONLY), "rb") as stream:
                    policy = stream.read()
                if sha256(policy).hexdigest() != report["policy_revision"]:
                    raise StateError("The approved policy changed before activation")
            report["registration_readback"] = registration_readback(install, report, target, policy_bytes=policy)
            _save_receipt(target, report)
            if any(row["status"] != "verified" for row in report["registration_readback"]):
                raise StateError("Complete the reported registration rebinds before opening the target.")
            report["activation"] = {"confirmed_by": "operator", "confirmed_at": utc_now()}
            _finish(report, source, target, token)


def _modeb_cutover_status(root):
    from .modeb_schema import read_meta, validate_modeb_schema
    from .readonly import read_snapshot

    def status(db):
        identity = validate_modeb_schema(db)
        cut = read_meta(db, "generation", "cut") or {}
        lineage = cut.get("lineage")
        if not lineage:
            raise StateError("No migration lineage at this Mode B root")
        pending = db.execute("SELECT count(*) FROM delivery WHERE sub IS NOT NULL AND state NOT IN ('consumed','suppressed')")
        return {"status": "offline_prepared", "cut_id": lineage["cut_id"], "generation_format": identity.format,
                "activation": lineage["activation"], "source": lineage,
                "target": {"root_id": identity.root_id, "state_root_id": identity.state_root_id,
                           "install_epoch": identity.install_epoch},
                "pending_deliveries": pending.fetchone()[0]}

    return read_snapshot(root, status, private=True, require_wal=True)


def cutover_status(args):
    from chancery.release import installed_pointer

    from .classify import MODEB_FORMAT, classify_root

    root = _validated_root(args.state_dir)
    if classify_root(root).kind == MODEB_FORMAT:
        return _modeb_cutover_status(root)
    report = _saved_receipt(root)
    if report is None:
        raise StateError("No saved cutover receipt at this root")
    fence = _fence_info(root)["phase"] if os.path.lexists(root / MARKER) else None
    if fence == "prepared" and report["stage"] == "complete" and report["target"]["path"] == str(root):
        # The completion receipt is durable before the target is unsealed.
        report = report | {"status": "paused", "stage": "registrations"}
    observation = {"status": "unverified"}
    if install := report["pointer"].get("install_dir"):
        try:
            current = installed_pointer(Path(install))
        except (OSError, ValueError):
            pass
        else:
            observation = {"status": "observed", "current": current,
                           "matches_target": current == report["pointer"]["to"]}
    return {**report, "local_fence": fence, "pointer_observation": observation}


def read(args):
    from chancery.tasks.reads import _answer, _json_page, _page
    from chancery.tasks.records import answer_facts, business_outcome, task_row
    from chancery.usage.report import task_usage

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

    if classification.kind == MODEB_FORMAT:
        def modeb_read(db):
            from dataclasses import asdict
            from .modeb_store import Ref, read_answer_page

            verify_identity(db)
            row = db.execute("""SELECT o.id,o.operation_id,o.provider FROM task t JOIN operation o ON o.task=t.id
                JOIN turn b ON b.op=o.id WHERE t.task_id=? AND b.turn_id=?""", (args.task_id, args.turn_id)).fetchone()
            if row is None:
                raise StateError("Original turn not found in this task")
            ref = Ref(args.task_id, row["operation_id"], args.turn_id, row["provider"])
            if args.section == "usage":
                records = [dict(unit) for unit in db.execute("SELECT * FROM usage_ledger WHERE op=? ORDER BY id", (row["id"],))]
                page = _json_page(records, args.offset, args.limit, args.snapshot_sha256)
            else:
                page = asdict(read_answer_page(db, ref, args.offset, args.limit, args.snapshot_sha256))
                page.pop("ref")
            return {"task_id": ref.task_id, "operation_id": ref.operation_id, "turn_id": ref.turn_id,
                    "source": args.section, **page}

        return read_snapshot(root, modeb_read, private=True, require_wal=True)

    def legacy_read(db):
        if classification.kind != "abnormal":
            verify_identity(db)
        task = task_row(db, args.task_id)
        table = "codex_task_turn" if task["provider"] == "codex" else "turn"
        turn = db.execute(f"SELECT * FROM {table} WHERE task_id=? AND turn_id=?",
                          (task["task_id"], args.turn_id)).fetchone()
        if turn is None:
            raise StateError("Original turn not found in this task")
        metadata = {}
        if args.section == "usage":
            usage = task_usage(db, root / "store", task, args.turn_id)
            page = _json_page(usage, args.offset, args.limit, args.snapshot_sha256)
        else:
            sha, total = turn["answer_sha256"], turn["answer_characters"]
            text = _answer(db, turn, args.offset, args.limit, task["provider"])
            page = _page(text, args.offset, sha, total, args.snapshot_sha256)
            metadata = answer_facts(db, task["provider"], turn)
            if business := business_outcome(
                db, task["provider"], task["task_id"], turn["operation_id"], metadata,
                terminal=turn["terminal_kind"] is not None,
                shared=db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION,
            ):
                metadata["business_outcome"] = business
        return {"task_id": task["task_id"], "operation_id": turn["operation_id"], "turn_id": args.turn_id,
                "source": args.section, **metadata, **page}

    if classification.kind != "abnormal":
        return read_snapshot(root, legacy_read, private=True, require_wal=True)
    if not os.path.lexists(root / MARKER) or _fence_info(root)["phase"] != "read_only":
        raise StateError(classification.reason)
    with _readonly(root) as db:
        if _fence_info(root)["phase"] != "read_only":
            raise StateError("Offline readback expects a sealed read-only rollback root")
        return legacy_read(db)


def verify_agy_upgrade_backup(root, path):
    """Identify the exact offline generation covered by a schema 4 backup."""
    archive = _external(root, path, writing_backup=True)
    size, digest = file_facts(archive)
    manifest = read_archive(archive)
    saved = inspect_generation(root / "store", exact=False)
    if (manifest["schema_version"] != SCHEMA_VERSION
            or any(manifest[key] != value for key, value in saved.identity.items())
            or any(manifest["cut"][key] != value for key, value in saved.cut.items())
            or tuple(manifest["files"]) != saved.files
            or manifest["policy"]["sha256"] != read_policy(root / POLICY)[1]):
        raise StateError("The pre-upgrade backup does not match this offline state root. Make and verify a new backup.")
    if file_facts(archive) != (size, digest):
        raise StateError("The pre-upgrade backup changed during verification")
    return {"path": str(archive), "bytes": size, "sha256": digest, "cut": manifest["cut"]}


def run(args):
    from chancery.common import ToolError

    report = {"status": "planned", "cut_id": None, "stage": "preflight"}
    try:
        if args.state_command == "upgrade-agy-subscriptions":
            from .v026_notifications import upgrade_agy_subscriptions

            report = upgrade_agy_subscriptions(
                args.state_dir, dry_run=args.dry_run, pre_upgrade_backup=args.pre_upgrade_backup,
            )
        elif args.state_command == "read":
            report = read(args)
        elif args.state_command == "migrate":
            if getattr(args, "target_generation", None) == "mode-b/1":
                from .modeb_migration import migrate as migrate_modeb

                migrate_modeb(args, report)
            else:
                missing = [name for name in ("backup_dir", "install_dir", "release", "policy_file")
                           if not getattr(args, name)]
                if missing:
                    raise StateError("Legacy cutover requires " + ", ".join("--" + name.replace("_", "-") for name in missing))
                migrate(args, report)
        elif args.state_command == "rollback":
            rollback(args, report)
        elif args.state_command == "cutover-status":
            report = cutover_status(args)
        else:
            activate(args, report)
    except (*ERRORS, ImportError, AttributeError, RuntimeError, ToolError) as exc:
        if report["status"] not in {"paused", "blocked"}:
            report["status"] = "failed"
        report["error"] = str(exc)
        print(dumps(report))
        return 1
    print(dumps(report))
    return 0


def register(commands):
    upgrade = commands.add_parser("upgrade-agy-subscriptions", help="extend an existing schema 4 notification store")
    upgrade.add_argument("--state-dir", required=True)
    upgrade.add_argument("--dry-run", action="store_true")
    upgrade.add_argument("--pre-upgrade-backup", help="verify and record the backup for this exact offline state root")
    upgrade.set_defaults(handler=run)
    for name in ("migrate", "rollback"):
        parser = commands.add_parser(name)
        for field in ("state-dir", "target-state-dir", "backup-dir", "install-dir", "release"):
            parser.add_argument("--" + field, required=name == "rollback" or field in ("state-dir", "target-state-dir"))
        if name == "migrate":
            parser.add_argument("--policy-file")
            parser.add_argument("--target-generation", choices=("root-v0.2.6", "mode-b/1"))
        else:
            parser.add_argument("--pre-cut-backup", help="verified source archive from this cutover")
        parser.add_argument("--project", action="append", default=[], help="include an existing project's registrations")
        parser.add_argument("--approve", help="approval_sha256 from the reviewed dry-run")
        parser.add_argument("--dry-run", action="store_true")
        parser.set_defaults(handler=run)
    for name in ("activate", "cutover-status"):
        parser = commands.add_parser(name)
        parser.add_argument("--state-dir", required=True)
        if name == "activate":
            parser.add_argument("--cut-id", required=True)
        parser.set_defaults(handler=run)
    parser = commands.add_parser("read")
    for field in ("state-dir", "task-id", "turn-id"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--section", choices=("answer", "usage"), default="answer")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=12000)
    parser.add_argument("--snapshot-sha256")
    parser.set_defaults(handler=run)
