"""Classify setup's target root without going through State's write paths."""

from contextlib import closing
from dataclasses import dataclass
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

from . import (APPLICATION_ID, DATABASE, LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, STATE_IN_USE, StateError, _flock_try,
               _open_private, _validate_tree, _validated_root)
from .codex_extension import metadata as codex_metadata
from .v025_extension import metadata as v025_metadata


@dataclass(frozen=True)
class RootClassification:
    root: Path
    kind: str
    reason: str | None = None
    state_root_id: str | None = None
    managed_paths_json: str = "{}"


def _classify_database(path, *, immutable):
    with closing(sqlite3.connect(path.as_uri() + ("?mode=ro&immutable=1" if immutable else "?mode=ro"),
                                 uri=True, timeout=0.2)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if (db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
                or version not in {LEGACY_SCHEMA_VERSION, SCHEMA_VERSION}):
            raise StateError("Unrecognized state database or schema version")
        rows = db.execute("SELECT singleton,root_id,install_epoch FROM state_meta").fetchall()
        if not (len(rows) == 1 and rows[0]["singleton"] == 1 and isinstance(rows[0]["root_id"], str)
                and rows[0]["root_id"] and type(rows[0]["install_epoch"]) is int and rows[0]["install_epoch"] >= 1):
            raise StateError("Invalid state root metadata")
        codex = codex_metadata(db)
        if codex is None or codex["root_id"] != rows[0]["root_id"] or codex["install_epoch"] > rows[0]["install_epoch"]:
            raise StateError("Missing or invalid v0.2.4 state metadata")
        inventory = v025_metadata(db)
        if version == SCHEMA_VERSION:
            from .v026_schema import validate_shared_schema

            validate_shared_schema(db)
            if inventory is None:
                raise StateError("Missing v0.2.6 state metadata")
        if inventory is None:
            return {"kind": "v0.2.4"}
        return {"kind": "v0.2.6" if version == SCHEMA_VERSION else "v0.2.5", "state_root_id": inventory["state_root_id"],
                "managed_paths_json": inventory["managed_paths_json"]}


def _classify_locked(path):
    fd = _open_private(path, os.O_RDONLY)
    try:
        if os.pread(fd, 2, 18) != b"\x02\x02":
            raise StateError("State database is not in WAL mode")
    finally:
        os.close(fd)
    wal = path.with_name(path.name + "-wal")
    try:
        pending_wal = wal.stat().st_size > 0
    except FileNotFoundError:
        pending_wal = False
    if not pending_wal:
        return _classify_database(path, immutable=True)

    if sys.platform == "darwin":
        # A normal read-only WAL connection may create a missing sidecar.
        # Use the same operating-system write denial as the CC Switch reader.
        from chancery.agents.cc_switch import WRITE_GUARD
        child = subprocess.run(
            ["/usr/bin/sandbox-exec", "-D", f"DATA_DIR={path.parent}", "-D", f"DB={path}",
             "-D", f"WAL={wal}", "-D", f"SHM={path}-shm", "-p", WRITE_GUARD,
             sys.executable, "-I", "-B", "-m", "chancery.state.classify", str(path)],
            capture_output=True, check=True, timeout=3,
        )
        result = json.loads(child.stdout)
        if result["kind"] == "abnormal":
            raise StateError(result["reason"])
        return result

    # Installed schemas are checkpointed before their exclusive maintenance
    # lock is released. Refuse ambiguous legacy-looking WAL snapshots.
    result = _classify_database(path, immutable=True)
    if result["kind"] not in {"v0.2.5", "v0.2.6"}:
        raise StateError("Could not verify the state schema while its WAL has pending data")
    return result


def classify_root(path):
    configured = Path(os.path.abspath(Path(path).expanduser()))
    root = configured
    try:
        root = _validated_root(configured)
        if not root.exists() or next(root.iterdir(), None) is None:
            return RootClassification(root, "empty")
        _validate_tree(root)
        lock = root / "locks" / "maintenance.lock"
        fd = _open_private(lock, os.O_RDONLY)
        try:
            if not _flock_try(fd, fcntl.LOCK_SH):
                raise StateError(STATE_IN_USE)
            if os.path.lexists(root / "maintenance.json"):
                raise StateError("Unfinished state maintenance. Run state recover first.")
            return RootClassification(root, **_classify_locked(root / "store" / DATABASE))
        finally:
            os.close(fd)
    except StateError as exc:
        return RootClassification(root, "abnormal", str(exc))
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError):
        return RootClassification(root, "abnormal", "Could not read a valid state generation without writes")


if __name__ == "__main__":
    try:
        result = _classify_database(Path(sys.argv[1]), immutable=False)
    except (IndexError, OSError, StateError, sqlite3.Error):
        result = {"kind": "abnormal", "reason": "Could not read a valid state generation under the write guard"}
    print(json.dumps(result))
