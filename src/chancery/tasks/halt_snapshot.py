"""ADR-0007 halt classification and three-part breakpoint snapshot projection.

Distinguishes local backend/provider issues from Chancery-unreliable failures,
and projects a read-only three-bucket snapshot (confirmed_not_sent,
send_unknown_frozen, confirmed_in_flight) from Mode B state without mutating
or cancelling in-flight tasks.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
import sqlite3


BACKEND_LOCAL_ERRORS = frozenset({
    "auth_required",
    "budget_exceeded",
    "capability_banned",
    "capacity_reached",
    "cross_vendor_review_unavailable",
    "native_selection_mismatch",
    "override_denied",
    "permission_denied",
    "provider_timeout",
    "provider_unavailable",
    "qualified_pool_exhausted",
    "quota_blocked",
    "quota_exhausted",
    "review_isolation_unavailable",
})

CHANCERY_UNRELIABLE_ERRORS = frozenset({
    "audit_backpressure_exhausted",
    "audit_rejection_reserve_exhausted",
    "control_plane_disconnected",
    "send_verification_unavailable",
    "sqlite_busy_exhausted",
    "state_corrupt",
    "state_inconsistent",
    "state_unreadable",
    "state_unwritable",
})


@dataclass(frozen=True)
class ReliabilityClassification:
    """Separates normal backend degradation from Chancery-wide halt triggers."""

    scope: str  # "backend_local" | "chancery_unreliable"
    halt_required: bool
    allow_bypass: bool
    auto_cancel_in_flight: bool
    reason_code: str

    def to_compact_dict(self) -> dict:
        return {
            "scope": self.scope,
            "halt_required": self.halt_required,
            "allow_bypass": self.allow_bypass,
            "auto_cancel_in_flight": self.auto_cancel_in_flight,
            "reason_code": self.reason_code,
        }


def classify_failure(reason_code: str) -> ReliabilityClassification:
    """Classify an error code under ADR-0007.

    Unknown control-plane faults fail safe as `chancery_unreliable` with
    bypass forbidden and in-flight cancellation disabled.
    """
    if reason_code in BACKEND_LOCAL_ERRORS:
        return ReliabilityClassification(
            scope="backend_local",
            halt_required=False,
            allow_bypass=False,
            auto_cancel_in_flight=False,
            reason_code=reason_code,
        )
    return ReliabilityClassification(
        scope="chancery_unreliable",
        halt_required=True,
        allow_bypass=False,
        auto_cancel_in_flight=False,
        reason_code=reason_code,
    )


@dataclass(frozen=True)
class OperationStateView:
    """Minimal read-only facts needed to classify one active Mode B operation."""

    task_id: str
    operation_id: str
    provider: str
    request_key: str
    active: bool = True
    business: str = "pending"
    prompt_phase: str | None = None
    capacity_state: str | None = None
    capacity_basis: str | None = None
    native_turn: str | None = None
    terminal_kind: str | None = None


@dataclass(frozen=True)
class HaltTaskEntry:
    """Compact control-plane/1 entry for one task inside a halt bucket."""

    task_id: str
    provider: str
    operation_id: str | None = None
    request_key: str | None = None
    note: str | None = None

    def to_compact_dict(self) -> dict:
        out: dict = {"task_id": self.task_id, "provider": self.provider}
        if self.operation_id is not None:
            out["operation_id"] = self.operation_id
        if self.request_key is not None:
            out["request_key"] = self.request_key
        if self.note is not None:
            out["note"] = self.note
        return out


@dataclass(frozen=True)
class HaltSnapshot:
    """Three-part breakpoint snapshot emitted when Chancery itself is unreliable."""

    confirmed_not_sent: tuple[HaltTaskEntry, ...] = ()
    send_unknown_frozen: tuple[HaltTaskEntry, ...] = ()
    confirmed_in_flight: tuple[HaltTaskEntry, ...] = ()

    def to_compact_dict(self) -> dict:
        return {
            "confirmed_not_sent": [item.to_compact_dict() for item in self.confirmed_not_sent],
            "send_unknown_frozen": [item.to_compact_dict() for item in self.send_unknown_frozen],
            "confirmed_in_flight": [item.to_compact_dict() for item in self.confirmed_in_flight],
        }


def build_halt_snapshot(
    operations: Iterable[OperationStateView],
    *,
    unsent_planned: Iterable[Mapping[str, str]] = (),
) -> HaltSnapshot:
    """Partition active/planned work into the three ADR-0007 safety buckets."""
    not_sent: list[HaltTaskEntry] = []
    unknown_frozen: list[HaltTaskEntry] = []
    in_flight: list[HaltTaskEntry] = []

    for planned in unsent_planned:
        not_sent.append(
            HaltTaskEntry(
                task_id=planned.get("task_id", "unadmitted"),
                provider=planned["provider"],
                request_key=planned.get("request_key"),
                note=planned.get("note") or "paused_before_dispatch",
            )
        )

    for op in operations:
        if not op.active or op.terminal_kind is not None:
            continue
        if op.prompt_phase == "not_sent" or op.capacity_basis == "not_sent":
            not_sent.append(
                HaltTaskEntry(
                    task_id=op.task_id,
                    operation_id=op.operation_id,
                    provider=op.provider,
                    request_key=op.request_key,
                    note="confirmed_not_sent",
                )
            )
        elif op.prompt_phase == "intent" and op.native_turn is None and op.capacity_state != "held_unknown":
            not_sent.append(
                HaltTaskEntry(
                    task_id=op.task_id,
                    operation_id=op.operation_id,
                    provider=op.provider,
                    request_key=op.request_key,
                    note="intent_not_attempted",
                )
            )
        elif (
            op.capacity_state == "held_unknown"
            or (op.prompt_phase in ("attempting", "unknown") and op.native_turn is None)
            or (op.business == "unknown" and op.native_turn is None)
        ):
            unknown_frozen.append(
                HaltTaskEntry(
                    task_id=op.task_id,
                    operation_id=op.operation_id,
                    provider=op.provider,
                    request_key=op.request_key,
                    note="do_not_replay_verify_by_request_key",
                )
            )
        elif op.native_turn is not None or op.prompt_phase in ("sent", "confirmed") or op.capacity_state == "held":
            in_flight.append(
                HaltTaskEntry(
                    task_id=op.task_id,
                    operation_id=op.operation_id,
                    provider=op.provider,
                    request_key=op.request_key,
                    note="preserved_do_not_auto_cancel",
                )
            )
        else:
            # Conservative fallback: never silently claim not_sent when state is ambiguous.
            unknown_frozen.append(
                HaltTaskEntry(
                    task_id=op.task_id,
                    operation_id=op.operation_id,
                    provider=op.provider,
                    request_key=op.request_key,
                    note="ambiguous_state_frozen",
                )
            )

    return HaltSnapshot(
        confirmed_not_sent=tuple(not_sent),
        send_unknown_frozen=tuple(unknown_frozen),
        confirmed_in_flight=tuple(in_flight),
    )


def project_halt_snapshot_from_db(
    db: sqlite3.Connection,
    *,
    unsent_planned: Iterable[Mapping[str, str]] = (),
) -> HaltSnapshot:
    """Read-only SQLite projection of active Mode B operations into a HaltSnapshot."""
    rows = db.execute(
        """
        SELECT
            t.task_id,
            o.operation_id,
            o.provider,
            o.request_key,
            o.active,
            o.business,
            a.phase AS prompt_phase,
            c.state AS capacity_state,
            c.basis AS capacity_basis,
            tr.native_turn,
            tr.terminal_kind
        FROM operation o
        JOIN task t ON t.id = o.task AND t.provider = o.provider
        LEFT JOIN action a ON a.op = o.id AND a.kind = 'prompt'
        LEFT JOIN capacity c ON c.op = o.id
        LEFT JOIN turn tr ON tr.op = o.id
        WHERE o.active = 1
        ORDER BY o.accepted_us ASC, o.id ASC
        """
    ).fetchall()
    views = [
        OperationStateView(
            task_id=row[0],
            operation_id=row[1],
            provider=row[2],
            request_key=row[3],
            active=bool(row[4]),
            business=row[5],
            prompt_phase=row[6],
            capacity_state=row[7],
            capacity_basis=row[8],
            native_turn=row[9],
            terminal_kind=row[10],
        )
        for row in rows
    ]
    return build_halt_snapshot(views, unsent_planned=unsent_planned)
