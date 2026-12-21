"""Bounded, explainable signals for a replay. No wall clock, probes or state reads."""

from datetime import date, timedelta
from decimal import Decimal, localcontext
import math
import re

from chancery.agents.quota import LOW_REMAINING, NATIVE_SOURCES, UNTRUSTED_RATE_STATUSES, agy_quota_group
from chancery.agents.quota_service import QUOTA_TTL_SECONDS
from chancery.feedback.issues import parse_timestamp
from chancery.policy.config import BUDGET_FIELDS, COST_FIELDS


_RESOURCE_POINTS = {"ok": 4, "unknown": 0, "low_remaining": -16, "exhausted": -40, "ordinary_blocked": -40}
_USD = re.compile(r"[0-9]{1,64}(?:\.[0-9]{1,24})?")


def factor(reason, points=0, **evidence):
    return {"reason": reason, "points": points, **evidence}


def _mapping(value):
    return value if isinstance(value, dict) else {}


def _records(value):
    return value if isinstance(value, list) and all(isinstance(item, dict) for item in value) else ()


def preference(roles, scenario, key):
    ordered = dict.fromkeys(rule for role in roles if role.scenario == scenario for rule in role.prefer)
    for position, rule in enumerate(ordered, 1):
        if rule.matches(key.provider, key.model, key.reasoning_effort, key.service_tier):
            return factor("role_preference", {1: 24, 2: 16, 3: 8}.get(position, 4), position=position)
    return factor("no_matching_preference")


def native_quota(key, quota, at):
    # list_delegates belongs to the caller. A different CLI's quota cannot fill a gap here.
    provider = key.provider
    if provider not in NATIVE_SOURCES or _mapping(quota).get("basis") != "native_live":
        return factor("no_native_observation")
    observed = parse_timestamp(quota.get("observed_at"))
    if (quota.get("freshness") != "fresh" or not observed
            or not timedelta() <= at - observed < timedelta(seconds=QUOTA_TTL_SECONDS)):
        return factor("outdated_or_unverified")
    group = agy_quota_group(key.model) if provider == "agy" else "default"
    if not group or provider == "agy" and quota.get("target_group") != group:
        return factor("quota_group_unknown")
    matches = [item for item in _records(quota.get("groups")) if item.get("group") == group]
    if len(matches) != 1:
        return factor("quota_group_unknown")
    state = matches[0].get("state")
    if not isinstance(state, str) or state not in _RESOURCE_POINTS or quota.get("target_state", state) != state:
        return factor("quota_group_unknown")
    windows = _records(matches[0].get("windows"))
    if any(w.get("rate_status") in UNTRUSTED_RATE_STATUSES for w in windows):
        return factor("quota_group_unknown")
    # A native block can be reported independently of any window. A bonus
    # requires at least one usable measurement, even for older replay data.
    if (windows or state == "ok") and not any(
            type(value := w.get("remaining_percent")) in (int, float) and 0 <= value <= 100 for w in windows):
        return factor("quota_group_unknown")
    return factor(state, _RESOURCE_POINTS[state], group=group)


def _state(limit, remaining, missing=0):
    if remaining <= 0:
        return "exhausted"
    if remaining * 100 <= limit * LOW_REMAINING:
        return "low_remaining"
    return "unknown" if missing else "ok"


def _count(value):
    return type(value) is int and value >= 0


def _money(limit, window):
    values = [window.get(field) for field in ("limit_usd", "accounted_usd", "remaining_upper_bound_usd")]
    missing = window.get("unpriced_or_unsettled")
    if not _count(missing) or not all(isinstance(v, str) and _USD.fullmatch(v) for v in values):
        return {"state": "unknown"}
    with localcontext() as context:
        context.prec = 100
        observed, accounted, upper = map(Decimal, values)
        state = _state(limit, upper, missing)
        if observed != limit or upper != max(0, limit - accounted) or window.get("state") != state:
            return {"state": "unknown"}
        return {"state": state, "limit_usd": values[0], "accounted_usd": values[1],
                "unpriced_or_unsettled": missing, "remaining_upper_bound_usd": values[2]}


def local_budget(budget, usage, at):
    if not budget:
        return factor("no_local_budget")
    usage = _mapping(usage)
    windows = {}
    for name in BUDGET_FIELDS:
        limit = getattr(budget, name)
        if limit is not None:
            slot = name.removeprefix("max_")
            used = usage.get(slot)
            windows[slot] = ({"limit": limit, "used": used, "state": _state(limit, limit - used)}
                             if _count(used) else {"state": "unknown"})
    costs = _mapping(usage.get("cost_budget"))
    bound = (costs.get("basis") == "local_api_equivalent" and parse_timestamp(costs.get("as_of")) == at
             and costs.get("timezone") == budget.timezone)
    for name in COST_FIELDS:
        limit = getattr(budget, name)
        if limit is not None:
            slot = name.removeprefix("max_cost_usd_")
            record = _mapping(costs.get("windows")).get(slot) if bound else None
            windows["usd_" + slot] = _money(limit, _mapping(record))
    # Do not add penalties from overlapping windows or the configured quota fallback.
    worst = min((item["state"] for item in windows.values()), key=_RESOURCE_POINTS.get, default="unknown")
    return factor(worst, _RESOURCE_POINTS[worst], windows=windows)


def _route_sample(review, root_id, at, caller, key):
    if not _mapping(review) or not key.model or not key.route_id:
        return None, "missing_scope_or_model"
    stamp = parse_timestamp(review.get("observed_at"))
    if review.get("state_root_id") != root_id or not stamp:
        return None, "unbound_review"
    if not timedelta() <= at - stamp <= timedelta(days=1):
        return None, "stale_review"
    scope = _mapping(review.get("scope"))
    try:
        since = date.fromisoformat(scope["since"])
        until = date.fromisoformat(scope["until"]) if scope.get("until") else stamp.date()
    except (TypeError, ValueError, KeyError):
        return None, "unbounded_review"
    if scope.get("timezone") != "UTC" or not (since <= until <= stamp.date() and (at.date() - since).days < 30):
        return None, "unbounded_review"
    routes = _mapping(review.get("routes"))
    if routes.get("omitted_groups"):
        return None, "partial_review"
    matches = []
    dimensions = ("model", "reasoning_effort", "service_tier")
    for group in _records(routes.get("groups")):
        if (group.get("caller_family"), group.get("provider"), group.get("route_id")) != (
            caller, key.provider, key.route_id,
        ):
            continue
        for sample in _records(group.get("models")):
            if all(sample.get(field) == (getattr(key, field) or "unknown") for field in dimensions):
                matches.append(sample)
    if len(matches) != 1:
        return None, "ambiguous_review" if matches else "no_matching_history"
    sample, = matches
    if any(_mapping(sample.get("sources")).get(field) not in ("confirmed", "effective")
           for field in dimensions if getattr(key, field) is not None):
        return None, "unconfirmed_settings"
    return sample, None


def history(review, root_id, at, caller, key):
    """Use exact route statistics. Never combine percentiles or assume followups mean failure."""
    sample, reason = _route_sample(review, root_id, at, caller, key)
    if reason:
        return factor(reason)
    n, followups, cancels = (sample.get(field) for field in ("count", "followups", "cancellations"))
    outcomes = _mapping(sample.get("outcomes"))
    if (not all(_count(v) for v in (n, followups, cancels, *outcomes.values()))
            or max(followups, cancels) > n or sum(outcomes.values()) != n):
        return factor("invalid_counts")
    if n < 3:
        return factor("small_sample", count=n)
    failed = outcomes.get("failed", 0) + outcomes.get("start_failed", 0)
    points = -(8 * cancels // n) - (6 * failed // n)
    info = {"count": n, "followups": followups, "cancellations": cancels, "failed": failed}
    duration = _mapping(sample.get("duration_ms"))
    median, tail = (duration.get(field) for field in ("p50", "p95"))
    if (duration.get("count") == n and duration.get("missing_evidence") == 0
            and all(type(v) in (int, float) and 0 <= v < 2**63 and math.isfinite(v) for v in (median, tail))
            and median <= tail):
        info.update(p50_ms=median, p95_ms=tail)
        points += (2 if median <= 30_000 and outcomes.get("completed") == n and not cancels else 0)
        points -= 4 if tail > 120_000 else 0
    else:
        info["duration_incomplete"] = True
    return factor("matched_route", points, **info)
