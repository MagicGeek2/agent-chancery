"""Executor-scoped shared PAYG cash reservations with lifetime residual math.

Stored strictly inside mode-b/2's registered `ns="inventory"` metadata namespace
at `probe/cash-<provider>` (<= 32 KiB ceiling, <= 64 active obligations) with ZERO
DDL migration:
  - Strictly keyed and deduplicated by `operation_id` (NEVER by `request_key`).
  - Mutually exclusive states per operation: `live_held` <-> `unresolved` -> `released`.
  - Never evicts live cash obligations on capacity limit; rejects new admission instead.
  - Computes exact operation-lifetime residual exposure `max(0, P90_op - S_op_lifetime)`
    projected onto every active budget window (prevents cross-month/7d rebound or drop).
  - Never releases on single DSH unit settlement or wall-clock TTL expiry alone;
    requires verified `not_sent` or `is_operation_monetarily_complete(db, op_pk)`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
import json
import sqlite3

from chancery.agents.quota_signals import US
from chancery.state.modeb_schema import dump_json, load_json, read_meta
from chancery.usage.pricing import Pricing, product


CASH_JOURNAL_MAX_BYTES = 32768
MAX_CASH_HOLDS = 64
MAX_AUDIT_RESOLUTIONS = 16


def cash_journal_key(provider: str) -> str:
    return f"probe/cash-{provider}"


@dataclass(frozen=True, slots=True)
class CashHold:
    operation_id: str
    op_pk: int | None
    channel_tag: str
    pricing_mode: str | None
    official_p90_usd: Decimal
    cash_p90_cny: Decimal | None
    cash_p90_usd: Decimal | None
    created_us: int
    state: str = "live_held"  # "live_held" | "unresolved"

    def to_json(self) -> dict:
        return {
            "op_pk": self.op_pk,
            "ch": self.channel_tag,
            "pm": self.pricing_mode,
            "ou": format(self.official_p90_usd, "f"),
            "cc": format(self.cash_p90_cny, "f") if self.cash_p90_cny is not None else None,
            "cu": format(self.cash_p90_usd, "f") if self.cash_p90_usd is not None else None,
            "c": self.created_us,
            "s": self.state,
        }

    @classmethod
    def from_json(cls, op_id: str, data: dict) -> CashHold | None:
        if not isinstance(data, dict):
            return None
        try:
            def _opt_dec(val):
                if val is None or val == "":
                    return None
                return max(Decimal(0), Decimal(str(val)))

            state = str(data.get("s", "live_held"))
            if state not in ("live_held", "unresolved"):
                state = "live_held"
            return cls(
                operation_id=op_id,
                op_pk=int(data["op_pk"]) if data.get("op_pk") is not None else None,
                channel_tag=str(data.get("ch", "")),
                pricing_mode=str(data["pm"]) if data.get("pm") is not None else None,
                official_p90_usd=max(Decimal(0), Decimal(str(data.get("ou", "0")))),
                cash_p90_cny=_opt_dec(data.get("cc")),
                cash_p90_usd=_opt_dec(data.get("cu")),
                created_us=int(data.get("c", 0)),
                state=state,
            )
        except (KeyError, ValueError, TypeError, ArithmeticError):
            return None

    def amount_for_currency(self, currency: str, *, fallback_fx: Decimal | None = None) -> Decimal:
        if currency == "CNY":
            if self.cash_p90_cny is not None:
                return self.cash_p90_cny
            if self.cash_p90_usd is not None and fallback_fx is not None:
                return product(self.cash_p90_usd, fallback_fx)
            return Decimal(0)
        if self.cash_p90_usd is not None:
            return self.cash_p90_usd
        if self.cash_p90_cny is not None and fallback_fx is not None and fallback_fx > 0:
            return self.cash_p90_cny / fallback_fx
        return self.official_p90_usd


@dataclass
class CashJournal:
    provider: str
    holds: dict[str, CashHold] = field(default_factory=dict)
    legacy_migrated: bool = False
    manual_resolutions: list[dict] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class CashExposureSummary:
    currency: str
    reserved_amount: Decimal
    unresolved_amount: Decimal
    live_hold_count: int
    unresolved_count: int
    capacity_saturated: bool
    held_operation_ids: frozenset[str] = frozenset()

    @property
    def total_amount(self) -> Decimal:
        return self.reserved_amount + self.unresolved_amount


def read_cash_journal(db: sqlite3.Connection | None, provider: str) -> CashJournal:
    journal = CashJournal(provider=provider)
    if db is None:
        return journal
    try:
        rec = read_meta(db, "inventory", cash_journal_key(provider))
    except (ValueError, KeyError, TypeError):
        return journal
    if not isinstance(rec, dict) or rec.get("v") != 1:
        return journal
    data = rec.get("settings")
    if not isinstance(data, dict) or data.get("format") != "cash/1":
        return journal
    for op_id, item in (data.get("holds") or {}).items():
        if isinstance(op_id, str) and (hold := CashHold.from_json(op_id, item)):
            journal.holds[op_id] = hold
    journal.legacy_migrated = bool(data.get("legacy_migrated", False))
    journal.manual_resolutions = [
        dict(r) for r in (data.get("manual_resolutions") or []) if isinstance(r, dict)
    ][-MAX_AUDIT_RESOLUTIONS:]
    return journal


def _serialize_cash_journal(journal: CashJournal, observed_us: int) -> dict:
    return {
        "v": 1,
        "provider": journal.provider,
        "observed_us": observed_us,
        "settings": {
            "format": "cash/1",
            "provider": journal.provider,
            "legacy_migrated": journal.legacy_migrated,
            "holds": {k: v.to_json() for k, v in journal.holds.items()},
            "manual_resolutions": journal.manual_resolutions[-MAX_AUDIT_RESOLUTIONS:],
        },
    }


def _raw_size(rec: dict) -> int:
    return len(json.dumps(rec, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def write_cash_journal(tx, journal: CashJournal, *, observed_us: int) -> bool:
    """Persist CashJournal under 32 KiB. NEVER evicts live holds; trims only old manual audit logs."""
    rec = _serialize_cash_journal(journal, observed_us)
    if _raw_size(rec) > CASH_JOURNAL_MAX_BYTES:
        for keep in (8, 2, 0):
            journal.manual_resolutions = journal.manual_resolutions[-keep:] if keep else []
            rec = _serialize_cash_journal(journal, observed_us)
            if _raw_size(rec) <= CASH_JOURNAL_MAX_BYTES:
                break
    if _raw_size(rec) > CASH_JOURNAL_MAX_BYTES:
        return False
    dump_json(rec)
    tx.put_meta("inventory", cash_journal_key(journal.provider), rec)
    return True


def _op_channel_is_unresolved_quarantine(db: sqlite3.Connection, provider: str, op_id: str, selection_raw: str | None) -> bool:
    """True when an operation was stamped quarantined/conflict and has NO durable claim resolving it."""
    if not selection_raw:
        return False
    try:
        sel = load_json(selection_raw)
    except ValueError:
        return False
    stamp = sel.get("api_channel") if isinstance(sel, dict) else None
    if not isinstance(stamp, dict):
        return False
    tag = stamp.get("tag")
    status = stamp.get("status")
    if status not in ("quarantined", "conflict") and not (isinstance(tag, str) and tag.startswith("unchanneled:")):
        return False
    from chancery.agents.api_channels import read_all_claims

    for claim in read_all_claims(db, provider):
        if claim.get("bucket") != tag:
            continue
        op_ids = claim.get("operation_ids")
        if isinstance(op_ids, list):
            if op_id in op_ids:
                return False
        else:
            return False
    return True


def is_terminal_missing_log_op(db: sqlite3.Connection, op_pk: int) -> bool:
    """True for a terminal, non-quarantined operation whose usage settlement cannot advance further.

    These ops transition OUT of the bounded 64-hold live admission pool and directly into
    `budget.py`'s accounted spend or transparent `estimated_ungrounded_amount` + warning, so
    missing logs, exhausted retries, or terminal partial/invalid counters NEVER silently stall
    dispatch or exhaust the 64-hold pool!

    Preserves conservative holds for:
      - active or unreleased operations,
      - unclaimed quarantined / conflict channel operations,
      - operations with any `conflict` ledger row,
      - operations with a scan still scheduled for retry (`next_due_us IS NOT NULL`),
      - channel-stamped operations with a `settled` unit lacking frozen pricing (e.g. unknown model).
    """
    row = db.execute(
        """
        SELECT o.id, o.provider, o.operation_id, o.active, o.business, o.selection,
               c.state AS cap_state, c.basis AS cap_basis, t.terminal_kind
        FROM operation o
        LEFT JOIN capacity c ON c.op = o.id
        LEFT JOIN turn t ON t.op = o.id
        WHERE o.id=?
        """,
        (op_pk,),
    ).fetchone()
    if row is None:
        return False
    if row["active"] or row["cap_state"] != "released" or row["cap_basis"] == "not_sent":
        return False
    is_writer_exit = (
        row["terminal_kind"] is None and row["cap_basis"] == "native_terminal" and row["business"] == "unknown"
    )
    if row["terminal_kind"] is None and not is_writer_exit:
        return False
    if _op_channel_is_unresolved_quarantine(db, row["provider"], row["operation_id"], row["selection"]):
        return False
    sel = load_json(row["selection"]) if row["selection"] else {}
    has_ch_stamp = isinstance(sel.get("api_channel"), dict) and sel["api_channel"].get("status") not in (None, "unconfigured")
    ledger_rows = db.execute(
        "SELECT kind, state, next_due_us, basis FROM usage_ledger WHERE op=? AND kind IN ('unit', 'scan')",
        (op_pk,),
    ).fetchall()
    if not ledger_rows:
        return False
    has_terminal_gap = False
    for lrow in ledger_rows:
        state = lrow["state"]
        if state == "conflict":
            return False
        if lrow["kind"] == "scan":
            if state == "pending":
                return False
            elif state == "partial":
                if lrow["next_due_us"] is not None:
                    return False
                has_terminal_gap = True
            elif state == "unknown":
                has_terminal_gap = True
        else:
            if state == "settled":
                if has_ch_stamp:
                    basis = load_json(lrow["basis"]) if lrow["basis"] else {}
                    ev = basis.get("evidence") or {}
                    frozen = ev.get("pricing") if isinstance(ev, dict) else None
                    has_frozen = (
                        isinstance(frozen, dict) and frozen.get("v") == 1 and frozen.get("status") == "settled"
                        and (frozen.get("cash_cost_cny") is not None or frozen.get("cash_cost_usd") is not None)
                    )
                    if not has_frozen:
                        stamp = sel.get("api_channel") or {}
                        if stamp.get("status") != "quarantined":
                            return False
            elif state in ("partial", "observed", "unknown"):
                has_terminal_gap = True
            elif state == "pending":
                return False
    return has_terminal_gap


def is_operation_monetarily_complete(db: sqlite3.Connection, op_pk: int) -> tuple[bool, bool]:
    """Return `(exists, complete)` for one operation's monetary settlement.

    An operation is monetarily complete ONLY when:
      1. `capacity.basis == 'not_sent'` (verified zero effect), OR
      2. `operation.active == 0` AND `capacity.state == 'released'` AND NOT an unclaimed
         quarantined/conflict channel op AND zero open `scan` gaps AND zero non-terminal
         (`pending`/`observed`/`partial`/`unknown`/`conflict`) `unit` rows AND every settled
         unit on a channel-stamped op is monetarily resolved AND at least one settled/not_applicable proof.
    """
    row = db.execute(
        """
        SELECT o.id, o.provider, o.operation_id, o.active, o.business, o.selection,
               c.state AS cap_state, c.basis AS cap_basis
        FROM operation o
        LEFT JOIN capacity c ON c.op = o.id
        WHERE o.id=?
        """,
        (op_pk,),
    ).fetchone()
    if row is None:
        return False, False
    if row["cap_basis"] == "not_sent":
        return True, True
    if row["active"] or row["cap_state"] != "released":
        return True, False
    # Unclaimed quarantined / conflict channel ops MUST retain conservative hold until claimed or resolved!
    if _op_channel_is_unresolved_quarantine(db, row["provider"], row["operation_id"], row["selection"]):
        return True, False
    sel = load_json(row["selection"]) if row["selection"] else {}
    has_ch_stamp = isinstance(sel.get("api_channel"), dict) and sel["api_channel"].get("status") not in (None, "unconfigured")
    ledger_rows = db.execute(
        "SELECT kind, state, basis FROM usage_ledger WHERE op=? AND kind IN ('unit', 'scan')",
        (op_pk,),
    ).fetchall()
    has_settled_proof = False
    has_settled_scan = False
    for lrow in ledger_rows:
        if lrow["kind"] == "scan":
            if lrow["state"] != "settled":
                basis = load_json(lrow["basis"]) if lrow["basis"] else {}
                native_state = (basis.get("evidence") or basis).get("native_state")
                if native_state not in ("complete", "not_sent"):
                    return True, False
            has_settled_proof = True
            has_settled_scan = True
        else:
            if lrow["state"] == "not_applicable":
                has_settled_proof = True
            elif lrow["state"] == "settled":
                if has_ch_stamp:
                    # Verify the settled unit carries valid frozen pricing; never release a hold
                    # on an unpriced channel-stamped unit unless it is an already-claimed quarantine op!
                    basis = load_json(lrow["basis"]) if lrow["basis"] else {}
                    ev = basis.get("evidence") or {}
                    frozen = ev.get("pricing") if isinstance(ev, dict) else None
                    has_frozen = (
                        isinstance(frozen, dict) and frozen.get("v") == 1 and frozen.get("status") == "settled"
                        and (frozen.get("cash_cost_cny") is not None or frozen.get("cash_cost_usd") is not None)
                    )
                    if not has_frozen:
                        stamp = sel.get("api_channel") or {}
                        if stamp.get("status") != "quarantined":
                            return True, False
                has_settled_proof = True
            else:
                return True, False
    # For scan-backed providers like DSH, require scan completion if any scan rows exist (checked above),
    # and require at least one settled proof.
    if row["provider"] == "dsh" and not has_settled_scan and not has_settled_proof:
        return True, False
    return True, has_settled_proof


def _read_legacy_payg_holds(db: sqlite3.Connection, provider: str) -> dict[str, CashHold]:
    """Read any not-yet-migrated PAYG holds from legacy `probe/qejournal-<provider>-*`."""
    rows = db.execute(
        "SELECT k, value FROM state_meta WHERE ns='inventory' AND k GLOB ?",
        (f"probe/qejournal-{provider}-*",),
    ).fetchall()
    legacy: dict[str, CashHold] = {}
    for _k, raw in rows:
        try:
            rec = load_json(raw)
        except ValueError:
            continue
        data = (rec.get("settings") or {}) if isinstance(rec, dict) else {}
        if data.get("format") != "qejournal/1":
            continue
        for bucket_name, target_state in (("live_holds", "live_held"), ("unresolved_exposure", "unresolved")):
            for op_id, item in (data.get(bucket_name) or {}).items():
                if not isinstance(op_id, str) or not isinstance(item, dict) or op_id in legacy:
                    continue
                try:
                    usd = max(Decimal(0), Decimal(str(item.get("usd", "0"))))
                    op_pk = int(item["op_pk"]) if item.get("op_pk") is not None else None
                    created_us = int(item.get("c", 0))
                except (ValueError, TypeError, ArithmeticError):
                    continue
                legacy[op_id] = CashHold(
                    operation_id=op_id, op_pk=op_pk, channel_tag=str(data.get("tag", f"{provider}-legacy")),
                    pricing_mode="legacy", official_p90_usd=usd, cash_p90_cny=None, cash_p90_usd=usd,
                    created_us=created_us, state=target_state,
                )
    return legacy


def migrate_legacy_payg_holds(tx, provider: str, *, now_us: int) -> int:
    """Atomically absorb legacy `probe/qejournal-<provider>-*` PAYG holds into `probe/cash-<provider>`.

    Fail-closed: pre-validates BOTH MAX_CASH_HOLDS (64) and CASH_JOURNAL_MAX_BYTES (32 KiB)
    BEFORE clearing any legacy journal. Raises `StateError("cash_migration_overflow: ...")`
    to roll back the SQLite transaction rather than silently losing obligations!
    """
    from chancery.state import StateError

    journal = read_cash_journal(tx._db, provider)
    if journal.legacy_migrated:
        return 0
    legacy = _read_legacy_payg_holds(tx._db, provider)
    candidate_holds = dict(journal.holds)
    imported = 0
    for op_id, hold in legacy.items():
        if op_id in candidate_holds:
            continue
        if hold.op_pk is not None:
            exists, complete = is_operation_monetarily_complete(tx._db, hold.op_pk)
            if not exists or complete or is_terminal_missing_log_op(tx._db, hold.op_pk):
                continue
        candidate_holds[op_id] = hold
        imported += 1

    if len(candidate_holds) > MAX_CASH_HOLDS:
        raise StateError(
            f"cash_migration_overflow: legacy PAYG holds for {provider} ({len(candidate_holds)}) exceed limit {MAX_CASH_HOLDS}; "
            "legacy journals preserved intact."
        )
    candidate = CashJournal(
        provider=journal.provider,
        legacy_migrated=True,
        holds=candidate_holds,
        manual_resolutions=list(journal.manual_resolutions),
    )
    if _raw_size(_serialize_cash_journal(candidate, now_us)) > CASH_JOURNAL_MAX_BYTES:
        raise StateError(
            f"cash_migration_overflow: serialized cash journal for {provider} exceeds {CASH_JOURNAL_MAX_BYTES} bytes; "
            "legacy journals preserved intact."
        )
    if not write_cash_journal(tx, candidate, observed_us=now_us):
        raise StateError(
            f"cash_migration_overflow: failed to persist cash journal for {provider}; legacy journals preserved intact."
        )
    verified = read_cash_journal(tx._db, provider)
    if len(verified.holds) != len(candidate_holds) or not verified.legacy_migrated:
        raise StateError(
            f"cash_migration_overflow: destination verification failed for {provider}; legacy journals preserved intact."
        )
    # Only clear legacy qejournal rows AFTER destination persistence & verification succeeded!
    if legacy:
        rows = tx._db.execute(
            "SELECT k, value FROM state_meta WHERE ns='inventory' AND k GLOB ?",
            (f"probe/qejournal-{provider}-*",),
        ).fetchall()
        for k, raw in rows:
            try:
                rec = load_json(raw)
            except ValueError:
                continue
            settings = rec.get("settings") if isinstance(rec, dict) else None
            if not isinstance(settings, dict) or settings.get("format") != "qejournal/1":
                continue
            lh = settings.get("live_holds") or {}
            ue = settings.get("unresolved_exposure") or {}
            if lh or ue:
                settings["live_holds"] = {}
                settings["unresolved_exposure"] = {}
                rec["observed_us"] = now_us
                tx.put_meta("inventory", k, rec)
    return imported


def _op_lifetime_settled_amount(
    db: sqlite3.Connection,
    op_pk: int,
    *,
    currency: str,
    pricing: Pricing,
    policy=None,
) -> Decimal:
    """Sum all settled units belonging to `op_pk` across its entire lifetime (cross-window safe)."""
    from chancery.state.modeb_store import read_turn_config, read_usage_basis
    from chancery.usage.cash import resolve_cash_contribution
    from chancery.usage.modeb import _ELIGIBLE, _evidence

    rows = db.execute(
        f"""
        SELECT l.*, o.provider, o.operation_id, o.selection, b.turn_id, b.connection_id, b.config
        FROM usage_ledger l
        JOIN operation o ON o.id = l.op
        LEFT JOIN turn b ON b.op = o.id
        WHERE l.op = ? AND l.kind = 'unit' AND l.state = 'settled' AND {_ELIGIBLE}
        """,
        (op_pk,),
    ).fetchall()
    total = Decimal(0)
    fx = pricing.preferences.fx.usd_to_cny
    for row in rows:
        parts = load_json(row["parts"])
        basis = read_usage_basis(row["basis"], parts, row["turn_id"], row["provider"])
        ev_info = basis.get("evidence", {})
        selection = load_json(row["selection"]) if row["selection"] else None
        config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        ev = _evidence(row, row["provider"], parts, ev_info, basis.get("legacy", {}), config)
        cq = resolve_cash_contribution(
            db, pricing, evidence=ev, evidence_info=ev_info, selection=selection, policy=policy,
        )
        if cq.status == "unpriced":
            continue
        if currency == "CNY":
            if cq.cash_cny is not None:
                total += cq.cash_cny
            elif cq.cash_usd is not None:
                total += product(cq.cash_usd, fx)
        else:
            if cq.cash_usd is not None:
                total += cq.cash_usd
            elif cq.cash_cny is not None and fx > 0:
                total += cq.cash_cny / fx
    return total


def summarize_cash_exposure(
    db: sqlite3.Connection | None,
    provider: str,
    *,
    currency: str = "CNY",
    pricing: Pricing | None = None,
    policy=None,
) -> CashExposureSummary:
    """Compute exact operation-lifetime residual cash exposure (read-only, zero DB writes).

    For each live/unresolved hold `op`, computes `R_op = max(0, P90_op - S_op_lifetime)`.
    Never drops an active or unresolved hold on wall-clock TTL.
    """
    eff_pricing = pricing or Pricing()
    fx = eff_pricing.preferences.fx.usd_to_cny
    journal = read_cash_journal(db, provider)
    merged: dict[str, CashHold] = dict(journal.holds)
    if db is not None and not journal.legacy_migrated:
        for op_id, hold in _read_legacy_payg_holds(db, provider).items():
            merged.setdefault(op_id, hold)

    reserved = Decimal(0)
    unresolved = Decimal(0)
    live_cnt = 0
    unres_cnt = 0
    held_ids: set[str] = set()

    for op_id, hold in merged.items():
        op_pk = hold.op_pk
        if db is not None and op_pk is None:
            r = db.execute("SELECT id FROM operation WHERE operation_id=?", (op_id,)).fetchone()
            if r is not None:
                op_pk = int(r[0])
        if db is not None and op_pk is not None:
            exists, complete = is_operation_monetarily_complete(db, op_pk)
            if not exists or complete or is_terminal_missing_log_op(db, op_pk):
                continue
            settled = _op_lifetime_settled_amount(db, op_pk, currency=currency, pricing=eff_pricing, policy=policy)
        else:
            settled = Decimal(0)
        p90 = hold.amount_for_currency(currency, fallback_fx=fx)
        residual = max(Decimal(0), p90 - settled)
        held_ids.add(op_id)
        if hold.state == "unresolved":
            unresolved += residual
            unres_cnt += 1
        else:
            reserved += residual
            live_cnt += 1

    return CashExposureSummary(
        currency=currency,
        reserved_amount=reserved,
        unresolved_amount=unresolved,
        live_hold_count=live_cnt,
        unresolved_count=unres_cnt,
        capacity_saturated=(len(held_ids) >= MAX_CASH_HOLDS),
        held_operation_ids=frozenset(held_ids),
    )


def _prune_monetarily_complete(db: sqlite3.Connection, journal: CashJournal) -> bool:
    changed = False
    for op_id in list(journal.holds):
        hold = journal.holds[op_id]
        op_pk = hold.op_pk
        if op_pk is None:
            r = db.execute("SELECT id FROM operation WHERE operation_id=?", (op_id,)).fetchone()
            op_pk = int(r[0]) if r is not None else None
        if op_pk is None:
            journal.holds.pop(op_id, None)
            changed = True
            continue
        exists, complete = is_operation_monetarily_complete(db, op_pk)
        if not exists or complete or is_terminal_missing_log_op(db, op_pk):
            journal.holds.pop(op_id, None)
            changed = True
    return changed


def reserve_cash_hold(
    tx,
    provider: str,
    operation_id: str,
    *,
    op_pk: int | None,
    channel_tag: str,
    pricing_mode: str | None,
    official_p90_usd: Decimal,
    cash_p90_cny: Decimal | None,
    cash_p90_usd: Decimal | None,
    now_us: int,
) -> tuple[bool, str | None]:
    """Strictly operation_id-idempotent cash hold inside BEGIN IMMEDIATE.

    Returns `(persisted, error_reason)`. If the journal is saturated (>= 64 holds or > 32 KiB),
    returns `(False, "cash_journal_full")` so the caller MUST roll back the entire admission!
    """
    migrate_legacy_payg_holds(tx, provider, now_us=now_us)
    journal = read_cash_journal(tx._db, provider)
    if operation_id in journal.holds:
        return True, None
    _prune_monetarily_complete(tx._db, journal)
    if len(journal.holds) >= MAX_CASH_HOLDS:
        return False, "cash_journal_full"
    journal.holds[operation_id] = CashHold(
        operation_id=operation_id,
        op_pk=op_pk,
        channel_tag=channel_tag,
        pricing_mode=pricing_mode,
        official_p90_usd=max(Decimal(0), official_p90_usd),
        cash_p90_cny=max(Decimal(0), cash_p90_cny) if cash_p90_cny is not None else None,
        cash_p90_usd=max(Decimal(0), cash_p90_usd) if cash_p90_usd is not None else None,
        created_us=now_us,
        state="live_held",
    )
    if not write_cash_journal(tx, journal, observed_us=now_us):
        return False, "cash_journal_size_limit"
    return True, None


def _op_provider_and_id(db: sqlite3.Connection, op_pk: int) -> tuple[str, str] | None:
    row = db.execute("SELECT provider, operation_id FROM operation WHERE id=?", (op_pk,)).fetchone()
    if row is None:
        return None
    return row["provider"], row["operation_id"]


def mark_cash_unresolved_for_op(tx, op_pk: int, *, now_us: int | None = None) -> bool:
    info = _op_provider_and_id(tx._db, op_pk)
    if info is None:
        return False
    provider, op_id = info
    if read_meta(tx._db, "inventory", cash_journal_key(provider)) is None:
        return False
    journal = read_cash_journal(tx._db, provider)
    hold = journal.holds.get(op_id)
    if hold is None or hold.state == "unresolved":
        return hold is not None
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    journal.holds[op_id] = CashHold(
        operation_id=hold.operation_id, op_pk=hold.op_pk, channel_tag=hold.channel_tag,
        pricing_mode=hold.pricing_mode, official_p90_usd=hold.official_p90_usd,
        cash_p90_cny=hold.cash_p90_cny, cash_p90_usd=hold.cash_p90_usd,
        created_us=hold.created_us, state="unresolved",
    )
    return write_cash_journal(tx, journal, observed_us=ts)


def restore_cash_live_for_op(tx, op_pk: int, *, now_us: int | None = None) -> bool:
    """Restore an unresolved cash hold back to live_held when prompt send is confirmed."""
    info = _op_provider_and_id(tx._db, op_pk)
    if info is None:
        return False
    provider, op_id = info
    if read_meta(tx._db, "inventory", cash_journal_key(provider)) is None:
        return False
    journal = read_cash_journal(tx._db, provider)
    hold = journal.holds.get(op_id)
    if hold is None or hold.state != "unresolved":
        return False
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    journal.holds[op_id] = CashHold(
        operation_id=hold.operation_id, op_pk=hold.op_pk, channel_tag=hold.channel_tag,
        pricing_mode=hold.pricing_mode, official_p90_usd=hold.official_p90_usd,
        cash_p90_cny=hold.cash_p90_cny, cash_p90_usd=hold.cash_p90_usd,
        created_us=hold.created_us, state="live_held",
    )
    return write_cash_journal(tx, journal, observed_us=ts)


def release_cash_for_op(tx, op_pk: int, *, force_not_sent: bool = False, now_us: int | None = None) -> bool:
    """Release a cash hold ONLY on verified not_sent or full monetary settlement completeness."""
    info = _op_provider_and_id(tx._db, op_pk)
    if info is None:
        return False
    provider, op_id = info
    if read_meta(tx._db, "inventory", cash_journal_key(provider)) is None:
        return False
    journal = read_cash_journal(tx._db, provider)
    if op_id not in journal.holds:
        return False
    if not force_not_sent:
        exists, complete = is_operation_monetarily_complete(tx._db, op_pk)
        if exists and not complete and not is_terminal_missing_log_op(tx._db, op_pk):
            return False
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    journal.holds.pop(op_id, None)
    return write_cash_journal(tx, journal, observed_us=ts)


def _valid_audit_reason(reason: str) -> bool:
    from chancery.policy.presentation import _contains_credential

    text = reason.strip() if isinstance(reason, str) else ""
    if not text or len(text) > 200 or not text.isprintable():
        return False
    if "@" in text or _contains_credential(text):
        return False
    return True


def resolve_cash_exposure_manually(
    tx,
    provider: str,
    operation_id: str,
    *,
    reason: str,
    now_us: int | None = None,
) -> tuple[bool, str | None]:
    """Audited manual resolution for orphaned unresolved obligations (never live active ops!)."""
    if not _valid_audit_reason(reason):
        return False, "invalid_reason"
    journal = read_cash_journal(tx._db, provider)
    hold = journal.holds.get(operation_id)
    if hold is None:
        return False, "exposure_not_found"
    # Independently verify inside write lock that this operation is NOT currently live/active!
    op_row = tx._db.execute(
        """
        SELECT o.id, o.active, c.state AS cap_state
        FROM operation o
        LEFT JOIN capacity c ON c.op = o.id
        WHERE o.operation_id = ?
        """,
        (operation_id,),
    ).fetchone()
    if op_row is not None and hold.state != "unresolved" and (op_row["active"] or op_row["cap_state"] == "held"):
        return False, "cannot_resolve_live_operation"
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    journal.holds.pop(operation_id, None)
    journal.manual_resolutions.append({
        "op_id": operation_id, "at_us": ts, "prev_state": hold.state, "reason": reason.strip()[:120],
        "p90_cny": format(hold.cash_p90_cny, "f") if hold.cash_p90_cny is not None else None,
        "p90_usd": format(hold.cash_p90_usd, "f") if hold.cash_p90_usd is not None else None,
    })
    if not write_cash_journal(tx, journal, observed_us=ts):
        return False, "cash_journal_size_limit"
    return True, None


def reconcile_all_cash_journals(tx, *, now_us: int | None = None) -> int:
    """Atomically migrate legacy PAYG qejournals first, then prune strictly complete cash holds."""
    from chancery.agents.quota import NATIVE_SOURCES

    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    updated = 0
    # First migrate any non-native PAYG providers that still have legacy qejournal rows.
    legacy_rows = tx._db.execute(
        "SELECT value FROM state_meta WHERE ns='inventory' AND k GLOB 'probe/qejournal-*'",
    ).fetchall()
    legacy_payg_providers: set[str] = set()
    for (raw,) in legacy_rows:
        try:
            rec = load_json(raw)
            prov = (rec.get("settings") or {}).get("provider")
            if isinstance(prov, str) and prov not in NATIVE_SOURCES:
                legacy_payg_providers.add(prov)
        except (ValueError, KeyError, TypeError):
            continue
    for prov in sorted(legacy_payg_providers):
        if migrate_legacy_payg_holds(tx, prov, now_us=ts):
            updated += 1

    rows = tx._db.execute(
        "SELECT k, value FROM state_meta WHERE ns='inventory' AND k GLOB 'probe/cash-*'",
    ).fetchall()
    for _k, raw in rows:
        try:
            rec = load_json(raw)
            prov = (rec.get("settings") or {}).get("provider")
            if not isinstance(prov, str):
                continue
        except (ValueError, KeyError, TypeError):
            continue
        journal = read_cash_journal(tx._db, prov)
        if _prune_monetarily_complete(tx._db, journal):
            write_cash_journal(tx, journal, observed_us=ts)
            updated += 1
    return updated
