"""ADR-0007 reliability gate, health projection, and error decoration.

Bridges `chancery.tasks.halt_snapshot` into control-plane snapshots and MCP
error bodies without mutating state or auto-cancelling healthy in-flight tasks.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import sqlite3

from chancery.tasks.halt_snapshot import (
    CHANCERY_UNRELIABLE_ERRORS,
    HaltSnapshot,
    classify_failure,
    project_halt_snapshot_from_db,
)


TRANSIENT_BACKPRESSURE_CODES = frozenset({
    "audit_backpressure",
    "server_busy",
    "busy",
})


def is_chancery_unreliable(code: str | None, reason: str | None = None) -> bool:
    """Return True when an error indicates Chancery itself cannot schedule reliably."""
    for candidate in (reason, code):
        if candidate in CHANCERY_UNRELIABLE_ERRORS:
            return True
    return False


def evaluate_health(
    db: sqlite3.Connection | None,
    *,
    backpressure_exhausted: bool = False,
    backpressure_active: bool = False,
    storage_error: str | None = None,
    reason_code: str | None = None,
    unsent_planned: Iterable[Mapping[str, str]] = (),
) -> tuple[dict, dict | None]:
    """Compute control-plane/1 `health` and optional three-part `halt_snapshot`."""
    unreliable_reason: str | None = None
    if backpressure_exhausted:
        unreliable_reason = "audit_backpressure_exhausted"
    elif storage_error:
        unreliable_reason = storage_error
    elif reason_code and is_chancery_unreliable(reason_code):
        unreliable_reason = reason_code

    if unreliable_reason is not None:
        health = {"status": "unreliable", "reason": unreliable_reason}
        if db is None:
            return health, {
                **HaltSnapshot().to_compact_dict(),
                "snapshot_unavailable": True,
            }
        try:
            snapshot = project_halt_snapshot_from_db(db, unsent_planned=unsent_planned).to_compact_dict()
        except sqlite3.Error:
            snapshot = {
                **HaltSnapshot().to_compact_dict(),
                "snapshot_unavailable": True,
            }
        return health, snapshot

    if backpressure_active:
        return {"status": "degraded", "reason": "audit_backpressure"}, None

    return {"status": "ok", "reason": None}, None


def decorate_reliability_error(
    body: Mapping,
    *,
    db: sqlite3.Connection | None = None,
    state=None,
    unsent_planned: Iterable[Mapping[str, str]] = (),
) -> dict:
    """Attach ADR-0007 reliability classification and halt snapshot to an error body."""
    out = dict(body)
    code = out.get("code")
    reason = out.get("reason")
    effective = reason if isinstance(reason, str) and reason else (code if isinstance(code, str) else "unknown")

    if (
        (code in TRANSIENT_BACKPRESSURE_CODES or reason in TRANSIENT_BACKPRESSURE_CODES)
        and effective not in CHANCERY_UNRELIABLE_ERRORS
    ):
        out["reliability"] = {
            "scope": "transient_backpressure",
            "halt_required": False,
            "allow_bypass": False,
            "auto_cancel_in_flight": False,
            "backoff_recommended": True,
            "reason_code": effective,
        }
        return out

    classification = classify_failure(effective)
    out["reliability"] = classification.to_compact_dict()
    if not classification.halt_required:
        return out

    snapshot: dict | None = None
    if db is not None:
        try:
            snapshot = project_halt_snapshot_from_db(db, unsent_planned=unsent_planned).to_compact_dict()
        except sqlite3.Error:
            snapshot = None
    elif state is not None:
        try:
            with state.read() as read_db:
                snapshot = project_halt_snapshot_from_db(read_db, unsent_planned=unsent_planned).to_compact_dict()
        except Exception:
            snapshot = None

    if snapshot is None:
        snapshot = {
            **HaltSnapshot().to_compact_dict(),
            "snapshot_unavailable": True,
        }
    out["halt_snapshot"] = snapshot
    return out
