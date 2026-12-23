"""Transactional soft reservations, fixed local daily cuts & 7d hysteresis journal.

Implements Wave 3H (v5 Section 2.3 & 3.3.1) strictly inside mode-b/2's existing
`ns='inventory'` metadata namespace without modifying `modeb_schema.py`:
  - Key: `probe/qejournal-<provider>-t<tag_digest>` (hard ceiling <= 32 KiB)
  - Stores `live_holds`, `unresolved_exposure` (retained on `send_unknown`),
    monotonic DST-safe local `daily_cut`, 7d hysteresis state, and `overflow_since_op_pk`.
  - Cold reads (`read_journal`, `compute_daily_cut_readonly`) NEVER write to SQLite.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
import sqlite3
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from chancery.agents.quota_signals import US
from chancery.agents.tag_history import tag_digest
from chancery.state.modeb_schema import dump_json, load_json, read_meta


QEJOURNAL_MAX_BYTES = 32768  # 32 KiB hard ceiling per (provider, subscription_tag)
DEFAULT_HOLD_TTL_SECONDS = 3600  # 1 hour soft hold TTL (reconciled earlier on settlement/not_sent)
DEFAULT_RESERVE_CUSHION_PP = 5.0
DEFAULT_TIMEZONE = "Asia/Shanghai"
_MAX_HOLDS_PER_JOURNAL = 64


def qejournal_key(provider: str, tag: str) -> str:
    return f"probe/qejournal-{provider}-{tag_digest(tag)}"


@dataclass(frozen=True, slots=True)
class SoftHold:
    operation_id: str
    op_pk: int | None
    request_key: str
    group: str
    usd: Decimal
    pp_5h: Decimal
    pp_7d: Decimal
    created_us: int
    expires_us: int
    state: str = "held"  # "held" | "unresolved"

    def to_json(self) -> dict:
        return {
            "op_pk": self.op_pk,
            "rk": self.request_key,
            "g": self.group,
            "usd": format(self.usd, "f"),
            "p5": format(self.pp_5h, "f"),
            "p7": format(self.pp_7d, "f"),
            "c": self.created_us,
            "e": self.expires_us,
            "s": self.state,
        }

    @classmethod
    def from_json(cls, op_id: str, data: dict) -> SoftHold | None:
        if not isinstance(data, dict):
            return None
        try:
            return cls(
                operation_id=op_id,
                op_pk=int(data["op_pk"]) if data.get("op_pk") is not None else None,
                request_key=str(data.get("rk", "")),
                group=str(data.get("g", "default")),
                usd=max(Decimal(0), Decimal(str(data.get("usd", "0")))),
                pp_5h=max(Decimal(0), Decimal(str(data.get("p5", "0")))),
                pp_7d=max(Decimal(0), Decimal(str(data.get("p7", "0")))),
                created_us=int(data.get("c", 0)),
                expires_us=int(data.get("e", 0)),
                state=str(data.get("s", "held")),
            )
        except (KeyError, ValueError, TypeError, ArithmeticError):
            return None


@dataclass(frozen=True, slots=True)
class DailyCut:
    group: str
    local_date: str  # YYYY-MM-DD in tz_name
    tz_name: str
    day_start_us: int
    day_end_us: int  # clamped by resets_at_us if reset happens before local midnight
    safe_budget_pp: float
    anchor_remaining_7d_pp: float
    resets_at: int | None
    frozen_at_us: int

    def to_json(self) -> dict:
        return {
            "d": self.local_date,
            "tz": self.tz_name,
            "s": self.day_start_us,
            "e": self.day_end_us,
            "b": round(self.safe_budget_pp, 6),
            "a": round(self.anchor_remaining_7d_pp, 6),
            "r": self.resets_at,
            "f": self.frozen_at_us,
        }

    @classmethod
    def from_json(cls, group: str, data: dict) -> DailyCut | None:
        if not isinstance(data, dict):
            return None
        try:
            return cls(
                group=group,
                local_date=str(data["d"]),
                tz_name=str(data["tz"]),
                day_start_us=int(data["s"]),
                day_end_us=int(data["e"]),
                safe_budget_pp=float(data["b"]),
                anchor_remaining_7d_pp=float(data["a"]),
                resets_at=int(data["r"]) if data.get("r") is not None else None,
                frozen_at_us=int(data["f"]),
            )
        except (KeyError, ValueError, TypeError):
            return None


@dataclass(frozen=True, slots=True)
class PacingHysteresis:
    group: str
    state: str = "on_pace"  # "behind" | "on_pace" | "ahead" | "reserve_exhausted"
    state_since_us: int = 0
    pending_state: str | None = None
    pending_count: int = 0
    last_observed_us: int = 0

    def to_json(self) -> dict:
        return {
            "st": self.state,
            "si": self.state_since_us,
            "ps": self.pending_state,
            "pc": self.pending_count,
            "lo": self.last_observed_us,
        }

    @classmethod
    def from_json(cls, group: str, data: dict) -> PacingHysteresis | None:
        if not isinstance(data, dict):
            return None
        try:
            return cls(
                group=group,
                state=str(data.get("st", "on_pace")),
                state_since_us=int(data.get("si", 0)),
                pending_state=str(data["ps"]) if data.get("ps") is not None else None,
                pending_count=int(data.get("pc", 0)),
                last_observed_us=int(data.get("lo", 0)),
            )
        except (KeyError, ValueError, TypeError):
            return None


@dataclass
class QuotaJournal:
    provider: str
    tag: str
    live_holds: dict[str, SoftHold] = field(default_factory=dict)
    unresolved_exposure: dict[str, SoftHold] = field(default_factory=dict)
    daily_cuts: dict[str, DailyCut] = field(default_factory=dict)
    hysteresis: dict[str, PacingHysteresis] = field(default_factory=dict)
    overflow_since_op_pk: int | None = None


@dataclass(frozen=True, slots=True)
class ExposureSummary:
    held_usd: Decimal
    held_5h_pp: Decimal
    held_7d_pp: Decimal
    unresolved_usd: Decimal
    unresolved_5h_pp: Decimal
    unresolved_7d_pp: Decimal
    live_hold_count: int
    unresolved_count: int
    overflow_locked: bool

    @property
    def total_usd(self) -> Decimal:
        return self.held_usd + self.unresolved_usd

    @property
    def total_5h_pp(self) -> Decimal:
        return self.held_5h_pp + self.unresolved_5h_pp

    @property
    def total_7d_pp(self) -> Decimal:
        return self.held_7d_pp + self.unresolved_7d_pp


def _resolve_tz(tz_name: str | None) -> tuple[ZoneInfo, str]:
    name = tz_name or DEFAULT_TIMEZONE
    try:
        return ZoneInfo(name), name
    except ZoneInfoNotFoundError:
        return ZoneInfo("UTC"), "UTC"


def compute_local_day_bounds(
    now_us: int,
    *,
    tz_name: str | None = None,
    resets_at: int | None = None,
) -> tuple[str, str, int, int]:
    """Compute DST-safe UTC bounds [day_start_us, day_end_us] for the local calendar day, clamped by resets_at."""
    tz, canonical_tz = _resolve_tz(tz_name)
    now_dt = datetime.fromtimestamp(now_us / US, tz=UTC).astimezone(tz)
    local_date = now_dt.date().isoformat()
    start_local = datetime(now_dt.year, now_dt.month, now_dt.day, 0, 0, 0, tzinfo=tz)
    next_day = now_dt.date() + timedelta(days=1)
    end_local = datetime(next_day.year, next_day.month, next_day.day, 0, 0, 0, tzinfo=tz)
    day_start_us = int(start_local.astimezone(UTC).timestamp() * US)
    day_end_us = int(end_local.astimezone(UTC).timestamp() * US)
    if resets_at is not None and resets_at * US > now_us and resets_at * US < day_end_us:
        day_end_us = resets_at * US
    return local_date, canonical_tz, day_start_us, day_end_us


def compute_daily_cut_readonly(
    group: str,
    *,
    remaining_7d_pp: float,
    resets_at: int | None,
    now_us: int,
    tz_name: str | None = None,
    reserve_cushion_pp: float = DEFAULT_RESERVE_CUSHION_PP,
    existing: DailyCut | None = None,
) -> DailyCut:
    """Compute DST-safe fixed local daily 7d budget without any DB write (monotonic non-increasing if existing matches)."""
    local_date, canonical_tz, day_start_us, day_end_us = compute_local_day_bounds(
        now_us, tz_name=tz_name, resets_at=resets_at,
    )
    usable = max(0.0, float(remaining_7d_pp) - float(reserve_cushion_pp))
    remaining_today_s = max(0.0, (day_end_us - now_us) / US)
    if resets_at is not None and resets_at * US > now_us:
        remaining_reset_s = (resets_at * US - now_us) / US
        share = min(1.0, remaining_today_s / remaining_reset_s) if remaining_reset_s > 0 else 1.0
    else:
        # Unknown reset boundary -> conservative 1/7th share of usable budget.
        share = 1.0 / 7.0
    fresh_budget = max(0.0, min(usable, usable * share))

    # Same local date & same reset anchor (within 120s): keep the day's total safe_budget_pp
    # frozen relative to anchor_remaining_7d_pp so it never shrinks toward 0 as midnight approaches
    # or double-penalizes the user's own same-day spend. Only tighten monotonically if resets_at
    # moved earlier inside the day or if usable anchor headroom shrinks below the frozen budget.
    if (existing is not None
            and existing.local_date == local_date
            and existing.tz_name == canonical_tz
            and ((existing.resets_at is None and resets_at is None)
                 or (existing.resets_at is not None and resets_at is not None
                     and abs(existing.resets_at - resets_at) <= 120))):
        eff_day_end = min(existing.day_end_us, day_end_us)
        usable_anchor = max(0.0, existing.anchor_remaining_7d_pp - float(reserve_cushion_pp))
        kept_budget = min(existing.safe_budget_pp, usable_anchor)
        if eff_day_end < existing.day_end_us and resets_at is not None and resets_at * US > existing.frozen_at_us:
            span_today = max(0.0, (eff_day_end - existing.frozen_at_us) / US)
            span_reset = max(1.0, (resets_at * US - existing.frozen_at_us) / US)
            tightened = max(0.0, min(usable_anchor, usable_anchor * min(1.0, span_today / span_reset)))
            kept_budget = min(kept_budget, tightened)
        return DailyCut(
            group=group,
            local_date=local_date,
            tz_name=canonical_tz,
            day_start_us=existing.day_start_us,
            day_end_us=eff_day_end,
            safe_budget_pp=kept_budget,
            anchor_remaining_7d_pp=existing.anchor_remaining_7d_pp,
            resets_at=existing.resets_at,
            frozen_at_us=existing.frozen_at_us,
        )

    return DailyCut(
        group=group,
        local_date=local_date,
        tz_name=canonical_tz,
        day_start_us=day_start_us,
        day_end_us=day_end_us,
        safe_budget_pp=fresh_budget,
        anchor_remaining_7d_pp=float(remaining_7d_pp),
        resets_at=resets_at,
        frozen_at_us=now_us,
    )


def read_journal(db: sqlite3.Connection | None, provider: str, tag: str) -> QuotaJournal:
    """Strictly read-only load of probe/qejournal-<provider>-<tag_digest>."""
    journal = QuotaJournal(provider=provider, tag=tag)
    if db is None:
        return journal
    try:
        rec = read_meta(db, "inventory", qejournal_key(provider, tag))
    except (ValueError, KeyError, TypeError):
        return journal
    if not isinstance(rec, dict) or rec.get("v") != 1:
        return journal
    data = rec.get("settings")
    if not isinstance(data, dict) or data.get("format") != "qejournal/1":
        return journal
    for op_id, item in (data.get("live_holds") or {}).items():
        if isinstance(op_id, str) and (hold := SoftHold.from_json(op_id, item)):
            journal.live_holds[op_id] = hold
    for op_id, item in (data.get("unresolved_exposure") or {}).items():
        if isinstance(op_id, str) and (hold := SoftHold.from_json(op_id, item)):
            journal.unresolved_exposure[op_id] = hold
    for grp, item in (data.get("daily_cuts") or {}).items():
        if isinstance(grp, str) and (cut := DailyCut.from_json(grp, item)):
            journal.daily_cuts[grp] = cut
    for grp, item in (data.get("hysteresis") or {}).items():
        if isinstance(grp, str) and (h := PacingHysteresis.from_json(grp, item)):
            journal.hysteresis[grp] = h
    ov = data.get("overflow_since_op_pk")
    if type(ov) is int and ov >= 0:
        journal.overflow_since_op_pk = ov
    return journal


def _serialize_journal(journal: QuotaJournal, observed_us: int) -> dict:
    return {
        "v": 1,
        "observed_us": observed_us,
        "settings": {
            "format": "qejournal/1",
            "provider": journal.provider,
            "tag": journal.tag,
            "live_holds": {k: v.to_json() for k, v in journal.live_holds.items()},
            "unresolved_exposure": {k: v.to_json() for k, v in journal.unresolved_exposure.items()},
            "daily_cuts": {k: v.to_json() for k, v in journal.daily_cuts.items()},
            "hysteresis": {k: v.to_json() for k, v in journal.hysteresis.items()},
            "overflow_since_op_pk": journal.overflow_since_op_pk,
        },
    }


def _compact_rk(request_key: str) -> str:
    """Bound stored request_key length so 64 holds never approach SQLite meta limits."""
    if len(request_key) <= 64:
        return request_key
    return "sha256:" + sha256(request_key.encode("utf-8")).hexdigest()[:32]


def _raw_size(rec: dict) -> int:
    return len(json.dumps(rec, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def write_journal(tx, journal: QuotaJournal, *, observed_us: int) -> bool:
    """Persist QuotaJournal under 32 KiB ceiling. Sets overflow_since_op_pk if truncated/full."""
    rec = _serialize_journal(journal, observed_us)
    if _raw_size(rec) <= QEJOURNAL_MAX_BYTES:
        dump_json(rec)  # Validate schema ceiling cleanly after <= 32 KiB check.
        tx.put_meta("inventory", qejournal_key(journal.provider, journal.tag), rec)
        return True

    # Journal exceeded 32 KiB: record overflow_since_op_pk and trim oldest live holds FIRST
    # (before dump_json's 64 KiB cap) while keeping unresolved_exposure & overflow_since_op_pk intact!
    candidate_pks = [
        h.op_pk for h in (*journal.live_holds.values(), *journal.unresolved_exposure.values())
        if h.op_pk is not None
    ]
    if journal.overflow_since_op_pk is None:
        journal.overflow_since_op_pk = min(candidate_pks) if candidate_pks else 0
    while _raw_size(_serialize_journal(journal, observed_us)) > QEJOURNAL_MAX_BYTES:
        if journal.live_holds:
            oldest = min(journal.live_holds, key=lambda k: journal.live_holds[k].created_us)
            dropped = journal.live_holds.pop(oldest)
            if dropped.op_pk is not None:
                journal.overflow_since_op_pk = (
                    dropped.op_pk if journal.overflow_since_op_pk is None
                    else min(journal.overflow_since_op_pk, dropped.op_pk)
                )
        elif journal.unresolved_exposure:
            oldest = min(journal.unresolved_exposure, key=lambda k: journal.unresolved_exposure[k].created_us)
            dropped = journal.unresolved_exposure.pop(oldest)
            if dropped.op_pk is not None:
                journal.overflow_since_op_pk = (
                    dropped.op_pk if journal.overflow_since_op_pk is None
                    else min(journal.overflow_since_op_pk, dropped.op_pk)
                )
        else:
            break
    final_rec = _serialize_journal(journal, observed_us)
    dump_json(final_rec)
    tx.put_meta("inventory", qejournal_key(journal.provider, journal.tag), final_rec)
    return False


def summarize_exposure(
    journal: QuotaJournal,
    *,
    group: str | None = None,
    now_us: int | None = None,
) -> ExposureSummary:
    """Aggregate live holds + unresolved exposure for one group (or all groups if group is None)."""
    h_usd = h_5h = h_7d = Decimal(0)
    u_usd = u_5h = u_7d = Decimal(0)
    h_cnt = u_cnt = 0
    for hold in journal.live_holds.values():
        if group is not None and hold.group != group:
            continue
        if now_us is not None and hold.expires_us > 0 and hold.expires_us <= now_us:
            continue
        h_usd += hold.usd
        h_5h += hold.pp_5h
        h_7d += hold.pp_7d
        h_cnt += 1
    for hold in journal.unresolved_exposure.values():
        if group is not None and hold.group != group:
            continue
        # Unresolved exposure (e.g. send_unknown) NEVER silently expires on wall clock!
        u_usd += hold.usd
        u_5h += hold.pp_5h
        u_7d += hold.pp_7d
        u_cnt += 1
    return ExposureSummary(
        held_usd=h_usd,
        held_5h_pp=h_5h,
        held_7d_pp=h_7d,
        unresolved_usd=u_usd,
        unresolved_5h_pp=u_5h,
        unresolved_7d_pp=u_7d,
        live_hold_count=h_cnt,
        unresolved_count=u_cnt,
        overflow_locked=(journal.overflow_since_op_pk is not None),
    )


def reserve_soft_hold(
    tx,
    provider: str,
    tag: str,
    operation_id: str,
    *,
    op_pk: int | None,
    request_key: str,
    group: str = "default",
    usd: Decimal = Decimal(0),
    pp_5h: Decimal = Decimal(0),
    pp_7d: Decimal = Decimal(0),
    now_us: int,
    ttl_seconds: int = DEFAULT_HOLD_TTL_SECONDS,
) -> tuple[QuotaJournal, bool]:
    """Replay-idempotent transactional soft hold inside BEGIN IMMEDIATE admission write.

    Returns `(journal, created_new)`. If `operation_id` (or `request_key` for an existing live/unresolved hold)
    already exists, returns `(journal, False)` without double-counting!
    """
    journal = read_journal(tx._db, provider, tag)
    rk_norm = _compact_rk(request_key) if request_key else ""
    if operation_id in journal.live_holds or operation_id in journal.unresolved_exposure:
        return journal, False
    if rk_norm and any(
        h.request_key == rk_norm
        for h in (*journal.live_holds.values(), *journal.unresolved_exposure.values())
    ):
        return journal, False

    # Sweep strictly expired live holds whose DB operation is no longer active before checking cap.
    _prune_settled_expired(tx._db, journal, now_us)

    if len(journal.live_holds) + len(journal.unresolved_exposure) >= _MAX_HOLDS_PER_JOURNAL:
        if journal.overflow_since_op_pk is None:
            journal.overflow_since_op_pk = op_pk if op_pk is not None else 0
        elif op_pk is not None:
            journal.overflow_since_op_pk = min(journal.overflow_since_op_pk, op_pk)
        write_journal(tx, journal, observed_us=now_us)
        return journal, False

    hold = SoftHold(
        operation_id=operation_id,
        op_pk=op_pk,
        request_key=rk_norm,
        group=group,
        usd=max(Decimal(0), usd),
        pp_5h=max(Decimal(0), pp_5h),
        pp_7d=max(Decimal(0), pp_7d),
        created_us=now_us,
        expires_us=now_us + max(60, ttl_seconds) * US,
        state="held",
    )
    journal.live_holds[operation_id] = hold
    write_journal(tx, journal, observed_us=now_us)
    return journal, True


def mark_unresolved_exposure(tx, provider: str, tag: str, operation_id: str, *, now_us: int) -> bool:
    """Move a live hold into unresolved_exposure on send_unknown so exposure is never dropped."""
    journal = read_journal(tx._db, provider, tag)
    hold = journal.live_holds.pop(operation_id, None)
    if hold is None:
        return operation_id in journal.unresolved_exposure
    journal.unresolved_exposure[operation_id] = SoftHold(
        operation_id=hold.operation_id,
        op_pk=hold.op_pk,
        request_key=hold.request_key,
        group=hold.group,
        usd=hold.usd,
        pp_5h=hold.pp_5h,
        pp_7d=hold.pp_7d,
        created_us=hold.created_us,
        expires_us=hold.expires_us,
        state="unresolved",
    )
    write_journal(tx, journal, observed_us=now_us)
    return True


def release_soft_hold(
    tx,
    provider: str,
    tag: str,
    operation_id: str,
    *,
    verified_settled: bool = True,
    now_us: int,
) -> bool:
    """Release a hold on verified settlement or verified zero-effect not_sent.

    Unresolved exposure is ONLY released when `verified_settled=True`.
    """
    journal = read_journal(tx._db, provider, tag)
    removed = journal.live_holds.pop(operation_id, None) is not None
    if verified_settled:
        if journal.unresolved_exposure.pop(operation_id, None) is not None:
            removed = True
    if not removed:
        # Even if this op_id was evicted during overflow, settling it may allow unlocking overflow_since_op_pk!
        if (journal.overflow_since_op_pk is not None
                and not journal.live_holds
                and not journal.unresolved_exposure
                and not _has_unsettled_overflow_ops(tx._db, provider, journal.overflow_since_op_pk)):
            journal.overflow_since_op_pk = None
            write_journal(tx, journal, observed_us=now_us)
            return True
        return False
    # Clear overflow lock ONLY after confirming zero active/unconfirmed ops remain >= overflow_since_op_pk.
    if (journal.overflow_since_op_pk is not None
            and not journal.live_holds
            and not journal.unresolved_exposure
            and not _has_unsettled_overflow_ops(tx._db, provider, journal.overflow_since_op_pk)):
        journal.overflow_since_op_pk = None
    write_journal(tx, journal, observed_us=now_us)
    return True


def ensure_daily_cut(
    tx,
    provider: str,
    tag: str,
    *,
    group: str,
    remaining_7d_pp: float,
    resets_at: int | None,
    now_us: int,
    tz_name: str | None = None,
    reserve_cushion_pp: float = DEFAULT_RESERVE_CUSHION_PP,
) -> DailyCut:
    """Write-path monotonic daily cut persistence (never called on cold reads)."""
    journal = read_journal(tx._db, provider, tag)
    prev = journal.daily_cuts.get(group)
    cut = compute_daily_cut_readonly(
        group,
        remaining_7d_pp=remaining_7d_pp,
        resets_at=resets_at,
        now_us=now_us,
        tz_name=tz_name,
        reserve_cushion_pp=reserve_cushion_pp,
        existing=prev,
    )
    if prev != cut:
        journal.daily_cuts[group] = cut
        write_journal(tx, journal, observed_us=now_us)
    return cut


def update_hysteresis(tx, provider: str, tag: str, hysteresis: PacingHysteresis, *, now_us: int) -> None:
    """Persist updated 7d pacing hysteresis state on write paths."""
    journal = read_journal(tx._db, provider, tag)
    if journal.hysteresis.get(hysteresis.group) != hysteresis:
        journal.hysteresis[hysteresis.group] = hysteresis
        write_journal(tx, journal, observed_us=now_us)


def _op_tag_and_provider(db: sqlite3.Connection, op_pk: int) -> tuple[str, str, str] | None:
    row = db.execute(
        "SELECT operation_id, provider, selection FROM operation WHERE id=?", (op_pk,),
    ).fetchone()
    if row is None:
        return None
    provider = row["provider"]
    op_id = row["operation_id"]
    sel = load_json(row["selection"]) if row["selection"] else {}
    tag = sel.get("subscription_tag")
    if not isinstance(tag, str) or not tag:
        tag = f"{provider}-default"
    if read_meta(db, "inventory", qejournal_key(provider, tag)) is None:
        from chancery.agents.subscription_tags import read_registry

        resolved = read_registry(db, provider).resolve_alias(tag)
        if resolved and resolved != tag:
            tag = resolved
    return provider, tag, op_id


def mark_unresolved_for_op(tx, op_pk: int, *, now_us: int | None = None) -> bool:
    """Fast write-hook for ModeBTransaction._mark_unknown; no-op if no journal exists."""
    info = _op_tag_and_provider(tx._db, op_pk)
    if info is None:
        return False
    provider, tag, op_id = info
    if read_meta(tx._db, "inventory", qejournal_key(provider, tag)) is None:
        return False
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    return mark_unresolved_exposure(tx, provider, tag, op_id, now_us=ts)


def release_for_op(tx, op_pk: int, *, verified_settled: bool = True, now_us: int | None = None) -> bool:
    """Fast write-hook for verified settlement / not_sent; no-op if no journal exists."""
    info = _op_tag_and_provider(tx._db, op_pk)
    if info is None:
        return False
    provider, tag, op_id = info
    if read_meta(tx._db, "inventory", qejournal_key(provider, tag)) is None:
        return False
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    return release_soft_hold(tx, provider, tag, op_id, verified_settled=verified_settled, now_us=ts)


def _op_is_settled_or_not_sent(db: sqlite3.Connection, op_id: str) -> tuple[bool, bool, bool]:
    """Return `(exists, is_active, verified_settled_or_not_sent)` for one operation_id."""
    row = db.execute(
        """
        SELECT o.id, o.active, c.basis
        FROM operation o
        LEFT JOIN capacity c ON c.op = o.id
        WHERE o.operation_id=?
        """,
        (op_id,),
    ).fetchone()
    if row is None:
        return False, False, False
    if row["active"]:
        return True, True, False
    if row["basis"] == "not_sent":
        return True, False, True
    settled = db.execute(
        "SELECT 1 FROM usage_ledger WHERE op=? AND kind='unit' AND state='settled' LIMIT 1",
        (row["id"],),
    ).fetchone()
    return True, False, settled is not None


def _has_unsettled_overflow_ops(db: sqlite3.Connection, provider: str, overflow_since_op_pk: int) -> bool:
    """Return True if any operation >= overflow_since_op_pk for provider is still active or unconfirmed."""
    row = db.execute(
        """
        SELECT 1
        FROM operation o
        LEFT JOIN capacity c ON c.op = o.id
        WHERE o.id >= ? AND o.provider = ?
          AND (
              o.active = 1
              OR (c.op IS NOT NULL AND c.basis IS NULL)
              OR EXISTS (SELECT 1 FROM action a WHERE a.op = o.id AND a.phase = 'unknown')
          )
        LIMIT 1
        """,
        (overflow_since_op_pk, provider),
    ).fetchone()
    return row is not None


def _prune_settled_expired(
    db: sqlite3.Connection,
    journal: QuotaJournal,
    now_us: int,
    *,
    prune_orphans: bool = False,
) -> bool:
    changed = False
    for op_id in list(journal.live_holds):
        hold = journal.live_holds[op_id]
        exists, active, settled = _op_is_settled_or_not_sent(db, op_id)
        if settled or (prune_orphans and not exists):
            journal.live_holds.pop(op_id, None)
            changed = True
        elif not active and hold.expires_us > 0 and hold.expires_us <= now_us:
            journal.live_holds.pop(op_id, None)
            changed = True
    for op_id in list(journal.unresolved_exposure):
        exists, active, settled = _op_is_settled_or_not_sent(db, op_id)
        if (not active and settled) or (prune_orphans and not exists):
            journal.unresolved_exposure.pop(op_id, None)
            changed = True
    if (journal.overflow_since_op_pk is not None
            and not journal.live_holds
            and not journal.unresolved_exposure
            and not _has_unsettled_overflow_ops(db, journal.provider, journal.overflow_since_op_pk)):
        journal.overflow_since_op_pk = None
        changed = True
    return changed


def reconcile_all_journals(tx, *, now_us: int | None = None) -> int:
    """Maintenance sweep: release holds whose DB operations have verified settlement or not_sent."""
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    rows = tx._db.execute(
        "SELECT k, value FROM state_meta WHERE ns='inventory' AND k GLOB 'probe/qejournal-*'",
    ).fetchall()
    updated = 0
    for _k, raw in rows:
        try:
            rec = load_json(raw)
            data = rec.get("settings") or {}
            prov, tag = data.get("provider"), data.get("tag")
            if not isinstance(prov, str) or not isinstance(tag, str):
                continue
        except (ValueError, KeyError, TypeError):
            continue
        journal = read_journal(tx._db, prov, tag)
        if _prune_settled_expired(tx._db, journal, ts, prune_orphans=True):
            write_journal(tx, journal, observed_us=ts)
            updated += 1
    return updated
