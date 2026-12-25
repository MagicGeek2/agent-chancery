"""Local provider API-equivalent and channel-adjusted cash spend with shared reservations."""

from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from chancery.agents.api_channels import read_migration_state
from chancery.agents.quota import LOW_REMAINING, NATIVE_SOURCES
from chancery.common import utc_microseconds
from chancery.policy.config import Budget, CashLimit, Policy, PricingPreferences
from .cash_reservations import summarize_cash_exposure
from .modeb import preload_selection_context, provider_cost_rows
from .pricing import Pricing, _exact, display, display_metadata, exact_add, product
from .recent import modeb_recent_usage
from .source import at_time, instant


def _database_state_root(db):
    """The state root holding the main database file of ``db``, when it is a real file."""
    try:
        rows = db.execute("PRAGMA database_list").fetchall()
    except (AttributeError, sqlite3.Error):
        return None
    file = next((row[2] for row in rows if len(row) > 2 and row[1] == "main"), None)
    if not isinstance(file, str) or not file:
        return None
    path = Path(file)
    if not path.is_file():
        return None
    parent = path.parent
    if parent.name == "store" and (
            (parent.parent / "locks").is_dir() or (parent.parent / "policy.toml").is_file()):
        return parent.parent
    return parent


def _overlaps(window, start, end):
    if not isinstance(window, dict):
        return True
    try:
        return (not window.get("since") or utc_microseconds(instant(window["since"])) <= end) and (
            not window.get("until") or utc_microseconds(instant(window["until"])) >= start)
    except (ValueError, OSError, OverflowError):
        return True  # Unknown placement must not erase an evidence gap.


def _pricing(db: sqlite3.Connection, state_root: Path | None, preferences: PricingPreferences | None) -> Pricing:
    # Legacy direct database callers can still use an open on-disk database.
    root = state_root if state_root is not None else _database_state_root(db)
    return Pricing.for_state_root(root, preferences=preferences) if root else Pricing(preferences=preferences)


def _add(left: Decimal, right: Decimal) -> Decimal:
    return exact_add(left, right)


def _div(num: Decimal, denom: Decimal) -> Decimal:
    with localcontext() as ctx:
        ctx.prec = 28
        return num / denom


def _fallback_ungrounded_op_estimate(
    provider: str,
    currency: str,
    pricing: Pricing,
    policy: Policy | None,
    *,
    model: str | None = None,
    channel_stamp: dict | None = None,
) -> Decimal:
    """Conservative P50 fallback per ungrounded operation using the op's own frozen model & channel terms."""
    from chancery.usage.estimator import _prior_baseline_detailed

    eff_model = model
    if not eff_model and policy is not None and (md := policy.defaults.get(provider)):
        eff_model = md.model
    if not eff_model:
        eff_model = {"dsh": "deepseek-v4-pro", "grok": "grok-4.6"}.get(provider)
    _, _, p50_usd, _, p50_official_cny, _ = _prior_baseline_detailed(
        provider, eff_model, "T2", "dispatch", "standard",
        now_us=utc_microseconds(datetime.now(UTC)),
    )
    fx = pricing.preferences.fx.usd_to_cny

    # Prefer the missing operation's own frozen admission channel terms if stamped!
    stamp_mode = channel_stamp.get("pricing_mode") if isinstance(channel_stamp, dict) else None
    stamp_mult_raw = channel_stamp.get("multiplier") if isinstance(channel_stamp, dict) else None
    stamp_fx_raw = channel_stamp.get("accounting_fx") if isinstance(channel_stamp, dict) else None
    stamp_mult = Decimal(str(stamp_mult_raw)) if stamp_mult_raw not in (None, "") else None
    stamp_fx = Decimal(str(stamp_fx_raw)) if stamp_fx_raw not in (None, "") else None

    if currency == "CNY":
        if stamp_mode == "cny_per_official_usd" and stamp_mult is not None:
            return product(p50_usd, stamp_mult)
        if stamp_mode == "official_cny_table" and p50_official_cny is not None:
            return p50_official_cny
        if stamp_mode == "official_usd":
            return product(p50_usd, stamp_fx if stamp_fx is not None else fx)

        channels = policy.api_channels.get(provider) if policy is not None else None
        profile = None
        if channels is not None:
            if channels.default_tag and channels.default_tag in channels.profiles:
                profile = channels.profiles[channels.default_tag]
            elif len(channels.profiles) == 1:
                profile = next(iter(channels.profiles.values()))
        if profile is not None and profile.pricing_mode == "cny_per_official_usd" and profile.multiplier is not None:
            return product(p50_usd, profile.multiplier)
        if ((profile is not None and profile.pricing_mode == "official_cny_table")
                or (provider == "dsh" and pricing.has_official_cny_rate("dsh", eff_model))):
            if p50_official_cny is not None:
                return p50_official_cny
        return product(p50_usd, fx)

    if stamp_mode == "cny_per_official_usd" and stamp_mult is not None and fx > 0:
        return _div(product(p50_usd, stamp_mult), fx)
    if stamp_mode == "official_cny_table" and p50_official_cny is not None and fx > 0:
        return _div(p50_official_cny, fx)
    return p50_usd


def _op_frozen_model_and_channel(db: sqlite3.Connection, op_id: str) -> tuple[str | None, dict | None]:
    from chancery.state.modeb_schema import load_json

    row = db.execute(
        "SELECT o.selection, b.config FROM operation o LEFT JOIN turn b ON b.op = o.id WHERE o.operation_id = ?",
        (op_id,),
    ).fetchone()
    if row is None:
        return None, None
    sel = load_json(row["selection"]) if row["selection"] else {}
    ch_stamp = sel.get("api_channel") if isinstance(sel.get("api_channel"), dict) else None
    model = None
    if row["config"]:
        try:
            cfg = load_json(row["config"])
            eff = cfg.get("effective") or {}
            m_obj = eff.get("model")
            model = m_obj.get("value") if isinstance(m_obj, dict) else (m_obj if isinstance(m_obj, str) else None)
        except ValueError:
            pass
    if not model:
        resolved = (sel.get("settings") or {}).get("resolved") or {}
        model = resolved.get("model") if isinstance(resolved.get("model"), str) else None
    return model, ch_stamp


def _is_payg_budget_scope(provider: str, budget: Budget | None, policy: Policy | None) -> bool:
    """True when cash accounting for a mixed-mode native provider must isolate PAYG ops from subscriptions."""
    if provider not in NATIVE_SOURCES:
        return False
    if policy is not None and provider in policy.api_channels:
        return True
    if budget is not None and any(lim.currency == "CNY" for lim in budget.cash_limits().values()):
        return True
    return False


def collect_completed_grounded_op_stats(
    db: sqlite3.Connection,
    provider: str,
    pricing: Pricing,
    now: datetime,
    *,
    policy: Policy | None = None,
    lookback_days: int = 90,
    prefetched: tuple[int, dict[str, Decimal], dict[str, Decimal], dict[str, str | None], set[str]] | None = None,
    selection_cache=None,
) -> tuple[dict[str, list[Decimal]], list[Decimal], dict[str, list[Decimal]], list[Decimal]]:
    """Collect completed, non-conflict, grounded per-op spend over 90d grouped by canonical model.

    Shared by BOTH `budget.py` and `channel_cli.py reconcile` so estimates are always identical.
    """
    from chancery.agents.models import canonical_model_id

    end_us = utc_microseconds(now.astimezone(UTC))
    since_us = utc_microseconds(now.astimezone(UTC) - timedelta(days=lookback_days))
    fx = pricing.preferences.fx.usd_to_cny
    budget = policy.budget.get(provider) if policy is not None else None
    payg_only = _is_payg_budget_scope(provider, budget, policy)

    if prefetched is not None:
        prefetched_since_us, p_cny, p_usd, p_model, p_excluded = prefetched
        op_cny: dict[str, Decimal] = defaultdict(Decimal, p_cny)
        op_usd: dict[str, Decimal] = defaultdict(Decimal, p_usd)
        op_model: dict[str, str | None] = dict(p_model)
        excluded_ops: set[str] = set(p_excluded)
        query_end_us = prefetched_since_us - 1
    else:
        op_cny = defaultdict(Decimal)
        op_usd = defaultdict(Decimal)
        op_model = {}
        excluded_ops = set()
        query_end_us = end_us

    if since_us <= query_end_us:
        for stamp, price, _scopes in provider_cost_rows(
            db, provider, pricing, since_us, query_end_us, detailed=True, policy=policy, payg_only=payg_only,
            selection_cache=selection_cache, budget_fast=True,
        ):
            if not isinstance(price, dict):
                continue
            op_id = price.get("op_id")
            if not op_id:
                continue
            if price.get("op_active") or price.get("ledger_conflict"):
                excluded_ops.add(op_id)
                continue
            if stamp is None or price.get("gap_kind") is not None:
                continue
            has_cny = price.get("cash_cost_cny") is not None
            has_usd = price.get("cost_usd") is not None
            if not has_cny and not has_usd:
                continue
            b_usd = Decimal(price["cost_usd"]) if has_usd else Decimal(0)
            c_cny = Decimal(price["cash_cost_cny"]) if has_cny else product(b_usd, fx)
            c_usd = (
                Decimal(price["cash_cost_usd"]) if price.get("cash_cost_usd") is not None
                else (_div(c_cny, fx) if has_cny and fx > 0 else b_usd)
            )
            op_cny[op_id] = _add(op_cny[op_id], c_cny)
            op_usd[op_id] = _add(op_usd[op_id], c_usd)
            if op_id not in op_model and price.get("raw_model"):
                op_model[op_id] = canonical_model_id(price["raw_model"], provider) or price["raw_model"]

    by_model_cny: dict[str, list[Decimal]] = defaultdict(list)
    all_cny: list[Decimal] = []
    by_model_usd: dict[str, list[Decimal]] = defaultdict(list)
    all_usd: list[Decimal] = []
    for op_id, val_cny in op_cny.items():
        if op_id in excluded_ops or val_cny <= 0:
            continue
        val_usd = op_usd[op_id]
        all_cny.append(val_cny)
        all_usd.append(val_usd)
        if m := op_model.get(op_id):
            by_model_cny[m].append(val_cny)
            by_model_usd[m].append(val_usd)
    return dict(by_model_cny), all_cny, dict(by_model_usd), all_usd


def estimate_ungrounded_operation_cash(
    db: sqlite3.Connection,
    provider: str,
    op_id: str,
    currency: str,
    pricing: Pricing,
    policy: Policy | None,
    *,
    by_model: dict[str, list[Decimal]],
    all_ops: list[Decimal],
) -> tuple[Decimal, str]:
    """Estimate one completed missing-log op: same-model completed mean -> provider mean -> op frozen prior P50."""
    from chancery.agents.models import canonical_model_id

    op_model, ch_stamp = _op_frozen_model_and_channel(db, op_id)
    canon_model = canonical_model_id(op_model, provider) if op_model else None
    if canon_model and (same := by_model.get(canon_model)):
        return _div(sum(same, Decimal(0)), Decimal(len(same))), "historical_op_mean"
    if all_ops:
        return _div(sum(all_ops, Decimal(0)), Decimal(len(all_ops))), "historical_op_mean"
    return (
        _fallback_ungrounded_op_estimate(provider, currency, pricing, policy, model=op_model, channel_stamp=ch_stamp),
        "prior_fallback",
    )


def _summary(
    db: sqlite3.Connection,
    budget: Budget,
    now: datetime,
    provider: str,
    pricing: Pricing,
    limits: dict[str, CashLimit | None],
    *,
    policy: Policy | None = None,
    selection_cache=None,
) -> dict:
    now = now.astimezone(UTC)
    zone = budget.timezone or "Asia/Shanghai"
    month = now.astimezone(ZoneInfo(zone)).replace(day=1, hour=0, minute=0, second=0, microsecond=0, fold=0)
    start = {"24h": now - timedelta(hours=24), "7d": now - timedelta(days=7), "month": month.astimezone(UTC)}
    bounds = {key: utc_microseconds(start[key]) for key in limits}
    end = utc_microseconds(now)

    base = dict.fromkeys(limits, Decimal(0))
    adjusted = dict.fromkeys(limits, Decimal(0))
    booked_cny = dict.fromkeys(limits, Decimal(0))
    booked_usd = dict.fromkeys(limits, Decimal(0))
    gaps = dict.fromkeys(limits, 0)
    reasons = {key: set() for key in limits}
    priced = dict.fromkeys(limits, 0)
    breakdown: dict[str, dict[tuple, dict]] = {key: {} for key in limits}

    window_grounded_ops: dict[str, set[str]] = {key: set() for key in limits}
    window_gap_completed_ops: dict[str, set[str]] = {key: set() for key in limits}
    window_gap_active_ops: dict[str, set[str]] = {key: set() for key in limits}
    window_anon_gaps: dict[str, int] = dict.fromkeys(limits, 0)
    window_has_conflict: dict[str, bool] = dict.fromkeys(limits, False)

    has_channels = bool(policy is not None and provider in policy.api_channels)
    payg_only = _is_payg_budget_scope(provider, budget, policy)
    mig = read_migration_state(db, provider)
    acked_gap_ops = set(mig.get("acknowledged_gap_ops") or ())

    metadata = display_metadata(pricing.preferences)
    fx = pricing.preferences.fx.usd_to_cny
    min_bound = min(bounds.values())
    lookback_90d_us = utc_microseconds(now - timedelta(days=90))
    from chancery.agents.models import canonical_model_id
    pref_op_cny: dict[str, Decimal] = defaultdict(Decimal)
    pref_op_usd: dict[str, Decimal] = defaultdict(Decimal)
    pref_op_model: dict[str, str | None] = {}
    pref_excluded_ops: set[str] = set()
    track_prefetched = any(
        lim is not None and (lim.currency == "CNY" or has_channels)
        for lim in limits.values()
    )

    from chancery.usage.pricing import _FAST_EXACT, Inexact
    _fast_add = _FAST_EXACT.add

    def _sum_dec(a: Decimal, b: Decimal) -> Decimal:
        try:
            return _fast_add(a, b)
        except Inexact:
            return exact_add(a, b)

    def _as_dec(val):
        if val is None or isinstance(val, Decimal):
            return val
        return Decimal(val)

    for stamp, price, scopes in provider_cost_rows(
        db, provider, pricing, min_bound, end, detailed=True, policy=policy, payg_only=payg_only,
        selection_cache=selection_cache, budget_fast=True,
    ):
        is_dict = isinstance(price, dict)
        op_id = price.get("op_id") if is_dict else None
        op_active = bool(price.get("op_active")) if is_dict else False
        is_conflict = bool(price.get("ledger_conflict")) if is_dict else False
        raw_cny = _as_dec(price.get("cash_cost_cny")) if is_dict else None
        raw_usd = _as_dec(price.get("cost_usd")) if is_dict else None
        has_cny_price = raw_cny is not None
        has_usd_price = raw_usd is not None
        b_usd = a_usd = c_cny = c_usd = None
        if not is_conflict and (has_cny_price or has_usd_price):
            b_usd = raw_usd if has_usd_price else Decimal(0)
            raw_adj = _as_dec(price.get("adjusted_cost_usd"))
            a_usd = raw_adj if raw_adj is not None else b_usd
            c_cny = raw_cny if has_cny_price else product(a_usd if budget.cost_basis == "adjusted" else b_usd, fx)
            raw_cash_usd = _as_dec(price.get("cash_cost_usd"))
            if raw_cash_usd is not None:
                c_usd = raw_cash_usd
            elif has_cny_price and fx > 0:
                c_usd = _div(c_cny, fx)
            else:
                c_usd = a_usd if budget.cost_basis == "adjusted" else b_usd

        if track_prefetched and is_dict and op_id:
            if op_active or is_conflict:
                pref_excluded_ops.add(op_id)
            elif stamp is not None and lookback_90d_us <= stamp <= end and price.get("gap_kind") is None:
                if has_cny_price or has_usd_price:
                    pc_cny = raw_cny if has_cny_price else product(b_usd, fx)
                    raw_cash_usd = _as_dec(price.get("cash_cost_usd"))
                    pc_usd = (
                        raw_cash_usd if raw_cash_usd is not None
                        else (_div(pc_cny, fx) if has_cny_price and fx > 0 else b_usd)
                    )
                    pref_op_cny[op_id] = _sum_dec(pref_op_cny[op_id], pc_cny)
                    pref_op_usd[op_id] = _sum_dec(pref_op_usd[op_id], pc_usd)
                    if op_id not in pref_op_model and price.get("raw_model"):
                        pref_op_model[op_id] = canonical_model_id(price["raw_model"], provider) or price["raw_model"]

        ch_tag = ch_key = None
        if not is_conflict and stamp is not None and (has_cny_price or has_usd_price):
            ch_tag = price.get("api_channel_tag") or f"{provider}-legacy"
            ch_key = (
                ch_tag,
                price.get("channel_display_name"),
                price.get("channel_kind"),
                price.get("pricing_mode") or "legacy",
                price.get("cash_multiplier"),
            )

        for key, boundary in bounds.items():
            if stamp is None:
                if scopes and not any(_overlaps(scope, boundary, end) for scope in scopes):
                    continue
            elif not boundary <= stamp <= end:
                continue

            if is_conflict:
                window_has_conflict[key] = True
                gaps[key] += 1
                reasons[key].add("ledger_conflict")
                continue

            if stamp is None or not price or (not has_usd_price and not has_cny_price):
                gaps[key] += 1
                reasons[key].update((price.get("unknown_limits") if is_dict else None) or ["incomplete_coverage"])
                if op_id:
                    if op_active:
                        window_gap_active_ops[key].add(op_id)
                    elif op_id not in acked_gap_ops:
                        window_gap_completed_ops[key].add(op_id)
                else:
                    window_anon_gaps[key] += 1
            else:
                priced[key] += 1
                adjusted[key] = _sum_dec(adjusted[key], a_usd)
                if op_id:
                    window_grounded_ops[key].add(op_id)

                slot_entry = breakdown[key].get(ch_key)
                if slot_entry is None:
                    slot_entry = {
                        "tag": ch_tag,
                        "display_name": price.get("channel_display_name"),
                        "kind": price.get("channel_kind"),
                        "pricing_mode": price.get("pricing_mode") or "legacy",
                        "multiplier": price.get("cash_multiplier"),
                        "priced_records": 0,
                        "base_usd": Decimal(0),
                        "cash_cny": Decimal(0),
                        "cash_usd": Decimal(0),
                    }
                    breakdown[key][ch_key] = slot_entry
                slot_entry["priced_records"] += 1
                slot_entry["base_usd"] = _sum_dec(slot_entry["base_usd"], b_usd)
                slot_entry["cash_cny"] = _sum_dec(slot_entry["cash_cny"], c_cny)
                slot_entry["cash_usd"] = _sum_dec(slot_entry["cash_usd"], c_usd)

    for key in limits:
        if breakdown[key]:
            b_tot = Decimal(0)
            cny_tot = Decimal(0)
            usd_tot = Decimal(0)
            for item in breakdown[key].values():
                b_tot = _sum_dec(b_tot, item["base_usd"])
                cny_tot = _sum_dec(cny_tot, item["cash_cny"])
                usd_tot = _sum_dec(usd_tot, item["cash_usd"])
            base[key] = b_tot
            booked_cny[key] = cny_tot
            booked_usd[key] = usd_tot

    # Pre-fetch shared cash reservations per currency needed.
    exposures_by_ccy = {}
    for lim in limits.values():
        ccy = lim.currency if lim is not None else "USD"
        if ccy not in exposures_by_ccy:
            exposures_by_ccy[ccy] = summarize_cash_exposure(db, provider, currency=ccy, pricing=pricing, policy=policy)

    # Lazily load 90-day completed grounded op stats ONLY if any window actually has ungrounded completed ops!
    stats_cache = None

    result = {}
    for key, lim in limits.items():
        ch_list = [
            {
                "tag": item["tag"],
                **({"display_name": item["display_name"]} if item["display_name"] else {}),
                **({"kind": item["kind"]} if item["kind"] else {}),
                "pricing_mode": item["pricing_mode"],
                **({"multiplier": item["multiplier"]} if item["multiplier"] is not None else {}),
                "priced_records": item["priced_records"],
                "base_usd": format(item["base_usd"], "f"),
                "cash_cny": format(item["cash_cny"], "f"),
                "cash_usd": format(item["cash_usd"], "f"),
            }
            for item in sorted(breakdown[key].values(), key=lambda x: (-x["cash_cny"], x["tag"]))
        ]
        exp = exposures_by_ccy[lim.currency if lim is not None else "USD"]
        # Completed operations with gap rows and zero grounded spend (not covered by an active hold).
        ungrounded_ops = sorted(
            op_id for op_id in window_gap_completed_ops[key]
            if op_id not in window_grounded_ops[key] and op_id not in exp.held_operation_ids
        )
        ungrounded_op_count = len(ungrounded_ops)
        uncovered_active_ops = sorted(
            op_id for op_id in window_gap_active_ops[key]
            if op_id not in exp.held_operation_ids
        )
        covered_active_ops = sorted(
            op_id for op_id in window_gap_active_ops[key]
            if op_id in exp.held_operation_ids
        )

        window = {
            "since": at_time(start[key]),
            "priced_records": priced[key],
            "unpriced_or_unsettled": gaps[key],
            "unknown_limits": sorted(reasons[key])[:12],
            "base_accounted_usd": format(base[key], "f"),
            "adjusted_accounted_usd": format(adjusted[key], "f"),
            "booked_cash_cny": format(booked_cny[key], "f"),
            "booked_cash_usd": format(booked_usd[key], "f"),
            "ungrounded_op_count": ungrounded_op_count,
            **({"channel_breakdown": ch_list} if ch_list else {}),
            **metadata,
        }

        if lim is None:
            known_usd = booked_usd[key] if has_channels else (adjusted[key] if budget.cost_basis == "adjusted" else base[key])
            shown = (
                format(booked_cny[key], "f")
                if metadata["display_currency"] == "CNY" and has_channels
                else display(known_usd, metadata)
            )
            unbudgeted_cov = (
                "conflict" if window_has_conflict[key]
                else "uncovered_active" if uncovered_active_ops
                else "complete" if not gaps[key]
                else "estimated_gaps" if ungrounded_op_count
                else "pending_covered" if covered_active_ops
                else "unknown"
            )
            window.update(
                state="unknown" if gaps[key] else "ok",
                coverage=unbudgeted_cov,
                cost_usd=None if gaps[key] else format(base[key], "f"),
                reported_cost_usd=format(base[key], "f"),
                adjusted_cost_usd=None if gaps[key] else format(adjusted[key], "f"),
                reported_adjusted_cost_usd=format(adjusted[key], "f"),
                display_cost=None if gaps[key] else shown,
                reported_display_cost=shown,
            )
            result[key] = window
            continue

        limit_amt = lim.amount
        ccy = lim.currency
        use_modern_accounting = (ccy == "CNY") or has_channels

        if ccy == "CNY":
            grounded_amt = booked_cny[key]
        else:
            # Shadow legacy global multipliers on channel-enabled providers!
            grounded_amt = booked_usd[key] if has_channels else (adjusted[key] if budget.cost_basis == "adjusted" else base[key])

        est_basis = None
        est_ungrounded = Decimal(0)
        if use_modern_accounting and ungrounded_op_count > 0:
            if stats_cache is None:
                stats_cache = collect_completed_grounded_op_stats(
                    db, provider, pricing, now, policy=policy,
                    prefetched=(min_bound, pref_op_cny, pref_op_usd, pref_op_model, pref_excluded_ops),
                    selection_cache=selection_cache,
                )
            by_m_cny, all_cny, by_m_usd, all_usd = stats_cache
            by_m, all_vals = (by_m_cny, all_cny) if ccy == "CNY" else (by_m_usd, all_usd)
            bases_used: set[str] = set()
            for u_op in ungrounded_ops:
                amt, b_name = estimate_ungrounded_operation_cash(
                    db, provider, u_op, ccy, pricing, policy, by_model=by_m, all_ops=all_vals,
                )
                est_ungrounded = _add(est_ungrounded, amt)
                bases_used.add(b_name)
            est_basis = "historical_op_mean" if "historical_op_mean" in bases_used else "prior_fallback"

        # User rule: for CNY/channel budgets, include transparent estimated ungrounded spend so
        # a handful of missing-log completed ops never silently deadlock normal or auto dispatch!
        # For legacy USD-only non-channel budgets, preserve exact historical accounted_usd semantics.
        accounted_amt = _add(grounded_amt, est_ungrounded) if use_modern_accounting else grounded_amt
        reserved_amt = exp.reserved_amount
        unresolved_amt = exp.unresolved_amount
        available_amt = max(
            Decimal(0),
            _add(_add(_add(limit_amt, accounted_amt.copy_negate()), reserved_amt.copy_negate()), unresolved_amt.copy_negate()),
        )
        rem_upper = max(Decimal(0), _add(limit_amt, accounted_amt.copy_negate()))
        usage_fraction = _div(accounted_amt, limit_amt) if limit_amt > 0 else Decimal(0)

        with _exact(len(rem_upper.as_tuple().digits) + 32):
            if available_amt <= 0 or rem_upper <= 0:
                state = "exhausted"
                coverage = "exhausted"
            elif window_has_conflict[key]:
                state = "unknown"
                coverage = "conflict"
            elif uncovered_active_ops:
                state = "unknown"
                coverage = "uncovered_active"
            elif available_amt * 100 <= limit_amt * LOW_REMAINING:
                state = "low_remaining"
                coverage = (
                    "estimated_gaps" if (use_modern_accounting and (ungrounded_op_count > 0 or window_anon_gaps[key] > 0))
                    else "pending_covered" if (reserved_amt > 0 or unresolved_amt > 0 or covered_active_ops)
                    else "complete"
                )
            elif use_modern_accounting:
                # Modern CNY/channel mode: estimated missing-log ops are accounted for with explicit
                # ungrounded warning rather than turning state="unknown" and stalling auto routing.
                state = "ok"
                if ungrounded_op_count > 0 or window_anon_gaps[key] > 0:
                    coverage = "estimated_gaps"
                elif reserved_amt > 0 or unresolved_amt > 0 or covered_active_ops:
                    coverage = "pending_covered"
                else:
                    coverage = "complete"
            else:
                state = "unknown" if gaps[key] else "ok"
                coverage = "complete" if not gaps[key] else "estimated_gaps"

        # Ratio-invariant compatible USD & display fields (Gemini B1 fix!).
        if ccy == "CNY":
            limit_usd = _div(limit_amt, fx)
            accounted_usd = _div(accounted_amt, fx)
            rem_upper_usd = _div(rem_upper, fx)
            if metadata["display_currency"] == "CNY":
                disp_limit = format(limit_amt, "f")
                disp_accounted = format(accounted_amt, "f")
                disp_rem = format(rem_upper, "f")
                disp_limit_basis = "native"
            else:
                disp_limit = format(limit_usd, "f")
                disp_accounted = format(accounted_usd, "f")
                disp_rem = format(rem_upper_usd, "f")
                disp_limit_basis = "fx_converted"
        else:
            limit_usd = limit_amt
            accounted_usd = accounted_amt
            rem_upper_usd = rem_upper
            disp_limit = display(limit_amt, metadata)
            disp_accounted = display(accounted_amt, metadata)
            disp_rem = display(rem_upper, metadata)
            disp_limit_basis = "native" if metadata["display_currency"] == "USD" else "fx_converted"

        window.update(
            state=state,
            coverage=coverage,
            cost_basis=budget.cost_basis,
            budget_currency=ccy,
            limit_amount=format(limit_amt, "f"),
            accounted_amount=format(accounted_amt, "f"),
            grounded_amount=format(grounded_amt, "f"),
            estimated_ungrounded_amount=format(est_ungrounded, "f"),
            ungrounded_warning=bool(use_modern_accounting and (ungrounded_op_count > 0 or window_anon_gaps[key] > 0)),
            **({"ungrounded_estimation_basis": est_basis} if est_basis else {}),
            reserved_amount=format(reserved_amt, "f"),
            unresolved_amount=format(unresolved_amt, "f"),
            available_amount=format(available_amt, "f"),
            remaining_upper_bound_amount=format(rem_upper, "f"),
            usage_fraction=format(usage_fraction, "f"),
            cash_capacity_saturated=bool(exp.capacity_saturated),
            display_limit_basis=disp_limit_basis,
            limit_usd=format(limit_usd, "f"),
            accounted_usd=format(accounted_usd, "f"),
            remaining_upper_bound_usd=format(rem_upper_usd, "f"),
            display_limit=disp_limit,
            display_accounted=disp_accounted,
            display_remaining_upper_bound=disp_rem,
        )
        result[key] = window

    return {
        "basis": "local_api_equivalent",
        "accounting_basis": "channel_adjusted" if has_channels else "legacy_budget",
        "as_of": at_time(now),
        "timezone": zone,
        "price_version": pricing.versions["price_table"]["version"],
        "pricing_versions": pricing.versions,
        "calendar_version": pricing.versions["calendar"]["version"],
        "windows": result,
    }


def _limits(budget: Budget) -> dict[str, CashLimit]:
    return budget.cash_limits()


def cost_budget(
    db: sqlite3.Connection,
    budget: Budget,
    now: datetime,
    *,
    provider: str = "dsh",
    state_root: Path | None = None,
    preferences: PricingPreferences | None = None,
    policy: Policy | None = None,
) -> dict | None:
    """Report inclusive rolling windows and local month to date, at one clock cut."""
    if not (limits := _limits(budget)):
        return None
    eff_prefs = preferences or (policy.pricing if policy is not None else None)
    return _summary(db, budget, now, provider, _pricing(db, state_root, eff_prefs), limits, policy=policy)


def cost_lines(report, provider="dsh"):
    for name, window in report["windows"].items():
        ccy = window.get("budget_currency") or "USD"
        if ccy == "CNY":
            ungr = ""
            if window.get("ungrounded_op_count"):
                ungr = f" (incl. ~CNY {window['estimated_ungrounded_amount']} est. for {window['ungrounded_op_count']} ungrounded ops)"
            yield (
                f"{provider.upper()} {name} {window['state']}  CNY {window['accounted_amount']} accounted "
                f"of {window['limit_amount']}{ungr}, reserved CNY {window.get('reserved_amount', '0')}, "
                f"available CNY {window.get('available_amount', window['remaining_upper_bound_amount'])}"
            )
        else:
            yield (
                f"{provider.upper()} {name} {window['state']}  USD {window['accounted_usd']} accounted "
                f"of {window['limit_usd']}, {window['unpriced_or_unsettled']} unpriced/unsettled, "
                f"remaining <= USD {window['remaining_upper_bound_usd']}  "
                f"{window['display_currency']} {window['display_accounted']} of {window['display_limit']}"
            )


def policy_usage(db, policy, now, *, providers=None, state_root=None, preferences=None, pricing=None):
    selection_cache = preload_selection_context(db)
    usage = modeb_recent_usage(db, now=now, selection_cache=selection_cache)
    if not policy:
        return usage
    pricing = pricing if pricing is not None else _pricing(db, state_root, preferences or policy.pricing)
    for provider in policy.permissions if providers is None else providers:
        budget = policy.budget.get(provider, Budget())
        limits = _limits(budget)
        key = "cost_budget" if limits else "usage_cost"
        summary = _summary(db, budget, now, provider, pricing, limits or {"24h": None},
                           policy=policy, selection_cache=selection_cache)
        if not limits:
            # A rolling summary has no admission cutoff to expose. Keep cached
            # quota replies stable when neither observations nor prices change.
            summary.pop("as_of")
            summary["windows"]["24h"].pop("since")
        usage.setdefault(provider, {})[key] = summary
    return usage
