"""A score only consumes observations for the requested time, route and selection."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext

import pytest

from chancery.agents.quota_service import QUOTA_TTL_SECONDS
from chancery.policy.config import Budget
from tools.route_advisor.evidence import RouteKey
from tools.route_advisor.metrics import history, local_budget, native_quota


NOW = datetime(2026, 4, 29, 23, 59, tzinfo=UTC)
KEY = RouteKey("dsh", "review", "vendor/model", "high")


def _quota(state, *, age=0, group="default"):
    return {"basis": "native_live", "freshness": "fresh",
            "observed_at": (NOW - timedelta(seconds=age)).isoformat(),
            "groups": [{"group": group, "state": state, "windows": [{"remaining_percent": 80}]}]}


@pytest.mark.parametrize(("state", "points"), [
    ("ordinary_blocked", -40), ("exhausted", -40), ("low_remaining", -16), ("unknown", 0), ("ok", 4),
    ("no_windows", 0), (None, 0),
])
def test_only_bound_fresh_native_groups_receive_points(state, points):
    key = RouteKey("kimi", "review", "m")
    quota = _quota(state, age=QUOTA_TTL_SECONDS - 1)
    assert native_quota(key, quota, NOW)["points"] == points
    for record in (_quota(state, age=QUOTA_TTL_SECONDS), _quota(state, age=-1), quota | {"groups": None},
                   quota | {"freshness": "stale"}, quota | {"basis": "configured_budget"},
                   quota | {"groups": quota["groups"] * 2}, quota | {"target_state": "unsupported"}):
        assert native_quota(key, record, NOW)["points"] == 0
    assert native_quota(KEY, quota, NOW)["points"] == 0


@pytest.mark.parametrize("status", ["conflict", "clock_reversed", "before_start", "invalid"])
def test_untrusted_sibling_prevents_healthy_quota_bonus(status):
    quota = _quota("ok")
    quota["groups"][0]["windows"].append({"rate_status": status, "remaining_percent": 98})
    assert native_quota(RouteKey("kimi", "review", "m"), quota, NOW)["points"] == 0


@pytest.mark.parametrize("windows", [[], None, [{"remaining_percent": None}], [{"remaining_percent": True}]])
def test_missing_remaining_cannot_earn_quota_points(windows):
    quota = _quota("ok")
    quota["groups"][0]["windows"] = windows
    assert native_quota(RouteKey("kimi", "review", "m"), quota, NOW)["points"] == 0


def test_agy_does_not_borrow_a_different_quota_pool():
    key = RouteKey("agy", "review", "gemini-4-neon")
    quota = _quota("exhausted", group="gemini") | {"target_group": "gemini", "target_state": "exhausted"}
    quota["groups"].append({"group": "claude_gpt", "state": "ok"})
    assert native_quota(key, quota, NOW)["points"] == -40
    assert native_quota(key, quota | {"target_group": "claude_gpt", "target_state": "ok"}, NOW)["points"] == 0
    assert native_quota(RouteKey("agy", "review", "future-model"), quota, NOW)["points"] == 0


def _cost(accounted="0.085", upper="0.015", gaps=0, state="low_remaining"):
    window = {"limit_usd": "0.1", "accounted_usd": accounted, "unpriced_or_unsettled": gaps,
              "remaining_upper_bound_usd": upper, "state": state}
    return {"basis": "local_api_equivalent", "timezone": "UTC", "as_of": NOW.isoformat(),
            "windows": {"24h": window}}


def test_overlapping_windows_and_exact_remaining_upper_bound_are_counted_once():
    budget = Budget(max_cost_usd_24h=Decimal("0.1"), timezone="UTC", max_tokens_5h=100, max_runs_24h=10)
    usage = {"tokens_5h": 92, "runs_24h": 9, "cost_budget": _cost(gaps=2)}
    result = local_budget(budget, usage, NOW)
    assert result["points"] == -16 and len(result["windows"]) == 3
    assert result["windows"]["usd_24h"]["unpriced_or_unsettled"] == 2
    assert local_budget(budget, {**usage, "runs_24h": 11}, NOW)["points"] == -40
    assert local_budget(budget, {**usage, "cost_budget": _cost("0.2", "0", 1, "exhausted")}, NOW)["points"] == -40
    usage.update(tokens_5h=2, runs_24h=1)
    with localcontext() as context:
        context.prec = 3
        usage["cost_budget"] = _cost("0.084999999999", "0.015000000001", state="ok")
        assert local_budget(budget, usage, NOW)["points"] == 4
        usage["cost_budget"] = _cost("0.084999999999", "0.015000000001", 1, "unknown")
        assert local_budget(budget, usage, NOW)["points"] == 0
    assert local_budget(budget, usage | {"tokens_5h": True}, NOW)["windows"]["tokens_5h"]["state"] == "unknown"


@pytest.mark.parametrize("invalid", [
    None, {}, _cost("NaN"), _cost("0.085", "0.014"), _cost("0.085", "0.015", 1, "ok"),
    _cost(gaps=-1), _cost(gaps=True), _cost() | {"timezone": "Asia/Shanghai"},
    _cost() | {"as_of": "2026-04-29T23:59:01Z"}, _cost() | {"basis": "unknown"},
])
def test_missing_or_inconsistent_spend_is_not_a_resource_bonus(invalid):
    result = local_budget(Budget(max_cost_usd_24h=Decimal("0.1"), timezone="UTC"), {"cost_budget": invalid}, NOW)
    assert result == {"points": 0, "reason": "unknown", "windows": {"usd_24h": {"state": "unknown"}}}


def _sample(**overrides):
    return {"model": KEY.model, "reasoning_effort": "high", "service_tier": "unknown",
            "sources": {"model": "confirmed", "reasoning_effort": "effective", "service_tier": "unknown"},
            "count": 4, "cancellations": 0, "followups": 2, "outcomes": {"completed": 4},
            "duration_ms": {"count": 4, "missing_evidence": 0, "p50": 30000, "p95": 120000}, **overrides}


def _review(*models, **fields):
    group = {"provider": "dsh", "route_id": "review", "caller_family": "claude", "models": list(models)}
    return {"state_root_id": "root", "observed_at": NOW.isoformat(), "scope": {"since": "2026-03-31", "timezone": "UTC"},
            "routes": {"groups": [group]}, **fields}


def _history(*models, **fields):
    return history(_review(*models, **fields), "root", NOW, "claude", KEY)


def test_complete_history_uses_percentiles_once_and_never_treats_followups_as_failures():
    assert _history(_sample())["points"] == _history(_sample(followups=4))["points"] == 2
    sample = _sample(cancellations=1, outcomes={"failed": 1, "start_failed": 1, "completed": 1, "cancelled": 1})
    sample["duration_ms"]["p95"] += 1
    result = _history(sample, _sample(model="other"))
    assert result["points"] == -9 and result["count"] == 4 and result["failed"] == 2
    for value in (None, float("nan"), -1, float("inf"), True, 2**64, 100):
        sample["duration_ms"]["p95"] = value
        incomplete = _history(sample)
        assert incomplete["points"] == -5 and incomplete["duration_incomplete"] and "p95_ms" not in incomplete
    assert _history(_sample(), _sample())["reason"] == "ambiguous_review"
    assert _history(_sample(count=2, outcomes={"completed": 2}))["reason"] == "small_sample"
    assert _history(_sample(count=3))["reason"] == "invalid_counts"


@pytest.mark.parametrize("fields", [
    {"state_root_id": "different"}, {"observed_at": (NOW + timedelta(seconds=1)).isoformat()},
    {"observed_at": (NOW - timedelta(days=1, seconds=1)).isoformat()},
    {"scope": {"since": "2026-03-30", "timezone": "UTC"}}, {"scope": {"since": None}},
    {"scope": {"since": "2026-04-15", "until": "2026-04-30", "timezone": "UTC"}},
    {"scope": {"since": "2026-04-15", "timezone": "Asia/Shanghai"}}, {"routes": {"omitted_groups": 1}},
])
def test_foreign_stale_or_unbounded_review_never_influences_scoring(fields):
    assert _history(_sample(), **fields)["points"] == 0


def test_section_without_metadata_or_settings_without_evidence_are_neutral():
    review = _review(_sample())
    routes = {"routes": review["routes"]}
    assert history(routes, "root", NOW, "claude", KEY)["reason"] == "unbound_review"
    assert _history(_sample(sources={"model": "explicit", "reasoning_effort": "effective"}))["points"] == 0
    for key in (RouteKey("dsh", None, KEY.model), RouteKey("dsh", "review", None),
                RouteKey("dsh", "other", KEY.model, "high"), RouteKey("dsh", "review", KEY.model, "low"),
                RouteKey("codex", "review", KEY.model, "high", "fast")):
        assert history(review, "root", NOW, "claude", key)["points"] == 0
    assert history(review, "root", NOW, "codex", KEY)["points"] == 0
