"""Local provider API-equivalent spend. No probes, account balances or reservations."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from chancery.agents.quota import LOW_REMAINING
from chancery.common import utc_microseconds
from chancery.policy.config import COST_FIELDS, Budget, PricingPreferences
from .modeb import provider_cost_rows
from .pricing import Pricing, _exact, display, display_metadata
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
    with _exact(max(left.adjusted(), right.adjusted()) -
                min(left.as_tuple().exponent, right.as_tuple().exponent) + 2):
        return left + right


def _summary(db: sqlite3.Connection, budget: Budget, now: datetime, provider: str, pricing: Pricing,
             limits: dict[str, Decimal | None]) -> dict:
    now = now.astimezone(UTC)
    zone = budget.timezone or "Asia/Shanghai"
    month = now.astimezone(ZoneInfo(zone)).replace(day=1, hour=0, minute=0, second=0, microsecond=0, fold=0)
    start = {"24h": now - timedelta(hours=24), "7d": now - timedelta(days=7), "month": month.astimezone(UTC)}
    bounds = {key: utc_microseconds(start[key]) for key in limits}
    end = utc_microseconds(now)
    base = dict.fromkeys(limits, Decimal(0))
    adjusted = dict.fromkeys(limits, Decimal(0))
    gaps = dict.fromkeys(limits, 0)
    reasons = {key: set() for key in limits}
    priced = dict.fromkeys(limits, 0)
    metadata = display_metadata(pricing.preferences)
    for stamp, price, scopes in provider_cost_rows(db, provider, pricing, min(bounds.values()), end, detailed=True):
        for key, boundary in bounds.items():
            if stamp is None:
                if scopes and not any(_overlaps(scope, boundary, end) for scope in scopes):
                    continue
            elif not boundary <= stamp <= end:
                continue
            if stamp is None or not price or price["cost_usd"] is None:
                gaps[key] += 1
                reasons[key].update(price["unknown_limits"] if price else ["incomplete_coverage"])
            else:
                priced[key] += 1
                base[key] = _add(base[key], Decimal(price["cost_usd"]))
                adjusted[key] = _add(adjusted[key], Decimal(price["adjusted_cost_usd"]))
    result = {}
    for key, limit in limits.items():
        known = adjusted[key] if budget.cost_basis == "adjusted" else base[key]
        window = {
            "since": at_time(start[key]), "priced_records": priced[key], "unpriced_or_unsettled": gaps[key],
            "unknown_limits": sorted(reasons[key])[:12], "base_accounted_usd": format(base[key], "f"),
            "adjusted_accounted_usd": format(adjusted[key], "f"), **metadata,
        }
        if limit is None:
            window.update(state="unknown" if gaps[key] else "ok",
                          cost_usd=None if gaps[key] else format(base[key], "f"),
                          reported_cost_usd=format(base[key], "f"),
                          adjusted_cost_usd=None if gaps[key] else format(adjusted[key], "f"),
                          reported_adjusted_cost_usd=format(adjusted[key], "f"),
                          display_cost=None if gaps[key] else display(adjusted[key], metadata),
                          reported_display_cost=display(adjusted[key], metadata))
        else:
            remaining = max(Decimal(0), _add(limit, known.copy_negate()))
            with _exact(len(remaining.as_tuple().digits) + 32):
                state = ("exhausted" if not remaining else "low_remaining" if remaining * 100 <= limit * LOW_REMAINING
                         else "unknown" if gaps[key] else "ok")
            window.update(state=state, cost_basis=budget.cost_basis, limit_usd=format(limit, "f"),
                          accounted_usd=format(known, "f"), remaining_upper_bound_usd=format(remaining, "f"),
                          display_limit=display(limit, metadata), display_accounted=display(known, metadata),
                          display_remaining_upper_bound=display(remaining, metadata))
        result[key] = window
    return {"basis": "local_api_equivalent", "as_of": at_time(now), "timezone": zone,
            "price_version": pricing.versions["price_table"]["version"], "pricing_versions": pricing.versions,
            "calendar_version": pricing.versions["calendar"]["version"], "windows": result}


def _limits(budget: Budget) -> dict[str, Decimal]:
    return {key.removeprefix("max_cost_usd_"): value for key in COST_FIELDS
            if (value := getattr(budget, key)) is not None}


def cost_budget(db: sqlite3.Connection, budget: Budget, now: datetime, *, provider: str = "dsh",
                state_root: Path | None = None, preferences: PricingPreferences | None = None) -> dict | None:
    """Report inclusive rolling windows and local month to date, at one clock cut."""
    if not (limits := _limits(budget)):
        return None
    return _summary(db, budget, now, provider, _pricing(db, state_root, preferences), limits)


def cost_lines(report, provider="dsh"):
    for name, window in report["windows"].items():
        yield (f"{provider.upper()} {name} {window['state']}  USD {window['accounted_usd']} accounted "
               f"of {window['limit_usd']}, {window['unpriced_or_unsettled']} unpriced/unsettled, "
               f"remaining <= USD {window['remaining_upper_bound_usd']}  "
               f"{window['display_currency']} {window['display_accounted']} of {window['display_limit']}")


def policy_usage(db, policy, now, *, providers=None, state_root=None, preferences=None):
    usage = modeb_recent_usage(db, now=now)
    if not policy:
        return usage
    pricing = _pricing(db, state_root, preferences or policy.pricing)
    for provider in policy.permissions if providers is None else providers:
        budget = policy.budget.get(provider, Budget())
        limits = _limits(budget)
        key = "cost_budget" if limits else "usage_cost"
        summary = _summary(db, budget, now, provider, pricing, limits or {"24h": None})
        if not limits:
            # A rolling summary has no admission cutoff to expose. Keep cached
            # quota replies stable when neither observations nor prices change.
            summary.pop("as_of")
            summary["windows"]["24h"].pop("since")
        usage.setdefault(provider, {})[key] = summary
    return usage
