"""Classify a state root without going through State's write paths."""

from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3

from . import DATABASE, APPLICATION_ID, LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, StateError, _validate_tree, _validated_root
from .codex_extension import metadata as codex_metadata
from .modeb_schema import APPLICATION_ID as MODEB_ID, FORMAT as MODEB_FORMAT, validate_modeb_schema
from .policy_file import INITIAL_POLICY, INITIAL_POLICY_WITH_AGY, POLICY, read_policy
from .readonly import _maintenance_lock, _read_database
from .v025_extension import metadata as v025_metadata


LEGACY_FORMAT = "root-v0.2.6"


@dataclass(frozen=True)
class RootClassification:
    root: Path
    kind: str
    reason: str | None = None
    state_root_id: str | None = None
    managed_paths_json: str = "{}"
    generation_format: str | None = None
    root_id: str | None = None
    install_epoch: int | None = None
    schema_digest: str | None = None


def classify_snapshot(db):
    """Read the generation from one SQLite snapshot, with no schema upgrades."""
    application = db.execute("PRAGMA application_id").fetchone()[0]
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if application == MODEB_ID:
        identity = validate_modeb_schema(db)
        return {"kind": MODEB_FORMAT, "state_root_id": identity.state_root_id, "generation_format": MODEB_FORMAT,
                "root_id": identity.root_id, "install_epoch": identity.install_epoch,
                "schema_digest": identity.schema_digest}
    if application != APPLICATION_ID or version not in {LEGACY_SCHEMA_VERSION, SCHEMA_VERSION}:
        raise StateError("Unrecognized state database or schema version")
    columns = {row[1] for row in db.execute("PRAGMA table_info(state_meta)")}
    if {"ns", "k", "value"} & columns:
        raise StateError("Legacy database contains Mode B identity columns")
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
    return {
        "kind": "v0.2.6" if version == SCHEMA_VERSION else "v0.2.5" if inventory else "v0.2.4",
        "generation_format": LEGACY_FORMAT if version == SCHEMA_VERSION else "schema-3",
        "root_id": rows[0]["root_id"], "install_epoch": rows[0]["install_epoch"],
        "state_root_id": inventory["state_root_id"] if inventory else None,
        "managed_paths_json": inventory["managed_paths_json"] if inventory else "{}",
    }


def _classify_installed(db, root):
    # A killed legacy installer can have left its private directories and a
    # WAL database whose schema transaction rolled back completely.
    if (db.execute("PRAGMA application_id").fetchone()[0] == 0
            and db.execute("PRAGMA user_version").fetchone()[0] == 0
            and db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone() is None
            and {p.name for p in root.iterdir()} == {"locks", "store", POLICY}
            and {p.name for p in (root / "locks").iterdir()} == {"maintenance.lock"}):
        store = root / "store"
        directories = {"native", "permissions", "retirement", "usage"}
        members = {p.name for p in store.iterdir()} - {DATABASE + "-wal", DATABASE + "-shm"}
        if (members == directories | {DATABASE}
                and {p.name for p in (store / "usage").iterdir()} == {"evidence"}
                and all((p := store / name).is_dir() and next(p.iterdir(), None) is None
                        for name in (directories - {"usage"}) | {"usage/evidence"})
                and read_policy(root / POLICY)[0] in (INITIAL_POLICY, INITIAL_POLICY_WITH_AGY)):
            return {"kind": "legacy_bootstrap", "generation_format": LEGACY_FORMAT}
    return classify_snapshot(db)


def classify_root(path, *, maintenance_timeout=0, allow_legacy_recovery=False):
    root = Path(os.path.abspath(Path(path).expanduser()))
    try:
        root = _validated_root(root)
        with _maintenance_lock(root, True, maintenance_timeout, allow_pending=allow_legacy_recovery):
            if not root.exists():
                return RootClassification(root, "empty")
            _validate_tree(root)
            if allow_legacy_recovery and os.path.lexists(root / "maintenance.json"):
                from .maintenance import check_marker

                # A prepared switch may have moved the live store away.
                # Only a validated legacy marker may reach State's recovery.
                check_marker(root)
                return RootClassification(root, "legacy_maintenance", generation_format=LEGACY_FORMAT)
            entries = {child.name for child in root.iterdir()}
            if not entries:
                return RootClassification(root, "empty")
            if entries == {"locks"}:
                locks = {child.name for child in (root / "locks").iterdir()}
                if not locks:
                    # Mode B's installer still requires a truly empty root.
                    return RootClassification(root, "empty")
                if locks == {"maintenance.lock"}:
                    # The legacy installer creates its fixed lock before it has a
                    # database to inspect. State rechecks under that same lock.
                    return RootClassification(root, "legacy_bootstrap", generation_format=LEGACY_FORMAT)
            return RootClassification(root, **_read_database(root, lambda db: _classify_installed(db, root),
                                                              private=True, require_wal=True))
    except StateError as exc:
        return RootClassification(root, "abnormal", str(exc))
    except (OSError, ValueError, sqlite3.Error):
        return RootClassification(root, "abnormal", "Could not read a valid state generation without writes")


def select_generation(classification, requested):
    if classification.kind == "abnormal":
        raise StateError(classification.reason)
    if requested not in (None, LEGACY_FORMAT, MODEB_FORMAT):
        raise StateError("Unsupported state generation")
    if classification.kind == "empty":
        return requested or LEGACY_FORMAT
    if requested and requested != classification.generation_format:
        raise StateError(f"Cross-generation open refused: {classification.generation_format} is not {requested}")
    return classification.generation_format
