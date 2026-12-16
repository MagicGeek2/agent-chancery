"""Local provider API-equivalent spend. No probes, account balances or reservations."""

from datetime import UTC, timedelta
from decimal import Decimal, Inexact, localcontext
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from chancery.agents.quota import LOW_REMAINING
from chancery.common import utc_microseconds
from chancery.policy.config import COST_FIELDS
from .modeb import provider_cost_rows
from .pricing import Pricing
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


def cost_budget(db, budget, now, *, provider="dsh", state_root=None):
    """Report inclusive rolling windows and local month to date, at one clock cut."""
    limits = {key.removeprefix("max_cost_usd_"): value for key in COST_FIELDS
              if (value := getattr(budget, key)) is not None}
    if not limits:
        return None
    now = now.astimezone(UTC)
    zone = budget.timezone or "Asia/Shanghai"
    month = now.astimezone(ZoneInfo(zone)).replace(day=1, hour=0, minute=0, second=0, microsecond=0, fold=0)
    start = {"24h": now - timedelta(hours=24), "7d": now - timedelta(days=7), "month": month.astimezone(UTC)}
    bounds = {key: utc_microseconds(start[key]) for key in limits}
    end = utc_microseconds(now)
    root = state_root if state_root is not None else _database_state_root(db)
    pricing = Pricing.for_state_root(root) if root is not None else Pricing()
    rows = provider_cost_rows(db, provider, pricing, min(bounds.values()), end)
    known = dict.fromkeys(limits, Decimal(0))
    gaps = dict.fromkeys(limits, 0)
    priced = dict.fromkeys(limits, 0)
    result = {}
    with localcontext() as ctx:
        # 64-bit counters * 64-bit row count plus fractional rates and limit scale.
        ctx.prec = 64
        ctx.traps[Inexact] = True
        for stamp, cost, scopes in rows:
            for key, boundary in bounds.items():
                if stamp is None:
                    if not scopes or any(_overlaps(scope, boundary, end) for scope in scopes):
                        gaps[key] += 1
                elif boundary <= stamp <= end:
                    if cost is None:
                        gaps[key] += 1
                    else:
                        priced[key] += 1
                        known[key] += Decimal(cost)
        for key, limit in limits.items():
            remaining = max(Decimal(0), limit - known[key])
            state = ("exhausted" if not remaining else "low_remaining" if remaining * 100 <= limit * LOW_REMAINING
                     else "unknown" if gaps[key] else "ok")
            result[key] = {
                "since": at_time(start[key]), "limit_usd": format(limit, "f"), "state": state,
                "accounted_usd": format(known[key], "f"), "priced_records": priced[key],
                "unpriced_or_unsettled": gaps[key], "remaining_upper_bound_usd": format(remaining, "f"),
            }
    return {"basis": "local_api_equivalent", "as_of": at_time(now), "timezone": zone,
            "price_version": pricing.versions["price_table"]["version"],
            "calendar_version": pricing.versions["calendar"]["version"], "windows": result}


def cost_lines(report, provider="dsh"):
    for name, window in report["windows"].items():
        yield (f"{provider.upper()} {name} {window['state']}  USD {window['accounted_usd']} accounted "
               f"of {window['limit_usd']}, {window['unpriced_or_unsettled']} unpriced/unsettled, "
               f"remaining <= USD {window['remaining_upper_bound_usd']}")


def policy_usage(db, policy, now, *, providers=None, state_root=None):
    usage = modeb_recent_usage(db, now=now)
    permitted = set(providers) if providers is not None else None
    for provider, budget in policy.budget.items() if policy else ():
        if permitted is not None and provider not in permitted:
            continue
        if costs := cost_budget(db, budget, now, provider=provider, state_root=state_root):
            usage.setdefault(provider, {})["cost_budget"] = costs
    return usage
