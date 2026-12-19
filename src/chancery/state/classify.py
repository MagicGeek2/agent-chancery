"""Classify a state root without going through State's write paths."""

from dataclasses import dataclass
import os
from pathlib import Path
import sqlite3

from . import (
    APPLICATION_ID, StateBusy, StateError, _validate_tree,
    _validated_root, write_busy,
)
from .modeb_schema import (
    APPLICATION_ID as MODEB_ID, FORMAT as MODEB_FORMAT, V1_FORMAT, V1_SCHEMA_VERSION,
    validate_modeb_schema, validate_modeb_v1_schema,
)
from .readonly import _maintenance_lock, _read_database


@dataclass(frozen=True)
class RootClassification:
    root: Path
    kind: str
    reason: str | None = None
    state_root_id: str | None = None
    generation_format: str | None = None
    root_id: str | None = None
    install_epoch: int | None = None
    schema_digest: str | None = None
    busy: bool = False


def classify_snapshot(db):
    snapshot = classify_database(db)
    if snapshot["kind"] != MODEB_FORMAT:
        raise StateError(snapshot["reason"])
    return snapshot


def classify_database(db):
    """Read the generation from one SQLite snapshot, with no schema upgrades."""
    application = db.execute("PRAGMA application_id").fetchone()[0]
    version = db.execute("PRAGMA user_version").fetchone()[0]
    if application == MODEB_ID:
        previous = version == V1_SCHEMA_VERSION
        identity = validate_modeb_v1_schema(db) if previous else validate_modeb_schema(db)
        hint = (f"Stop all services using this {V1_FORMAT} root, then run "
                "chancery state upgrade --state-dir <root>.")
        return {"kind": identity.format, "state_root_id": identity.state_root_id, "generation_format": identity.format,
                **({"reason": hint} if previous else {}),
                "root_id": identity.root_id, "install_epoch": identity.install_epoch,
                "schema_digest": identity.schema_digest}
    if application == APPLICATION_ID and version in (3, 4):
        raise StateError(
            f"Unsupported state schema {version}. v0.4.0 supports only {MODEB_FORMAT}. "
            "In-place migration is not supported. Use a new empty state directory."
        )
    raise StateError("Unrecognized state database or schema version")


def classify_root(path, *, maintenance_timeout=0):
    root = Path(os.path.abspath(Path(path).expanduser()))
    try:
        root = _validated_root(root)
        with _maintenance_lock(root, True, maintenance_timeout):
            if not root.exists():
                return RootClassification(root, "empty")
            _validate_tree(root)
            entries = {child.name for child in root.iterdir()}
            if not entries:
                return RootClassification(root, "empty")
            if entries == {"locks"}:
                locks = {child.name for child in (root / "locks").iterdir()}
                if locks <= {"maintenance.lock"}:
                    return RootClassification(root, "empty")
            return RootClassification(root, **_read_database(root, classify_database,
                                                              private=True, require_wal=True))
    except StateError as exc:
        return RootClassification(root, "abnormal", str(exc), busy=isinstance(exc, StateBusy))
    except (OSError, ValueError, sqlite3.Error) as exc:
        return RootClassification(root, "abnormal", "Could not read a valid state generation without writes",
                                  busy=write_busy(exc))
