"""Subscription declarations, binding identity and isolated metering."""

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from chancery.agents.quota import parse_codex_quota, public_groups
from chancery.agents.quota_history import History, Sample, US
from chancery.agents.quota_signals import Point
from chancery.agents.subscriptions import plan_evidence, resources
from chancery.common import ToolError
from chancery.policy.capabilities import SelectionRequest
from chancery.policy.config import Budget, InvalidPolicy, parse_policy
from chancery.policy.selection import RouteBinding, check_provider_route
from chancery.usage.capacity import Binding, ExclusiveInterval, Task, calibrate, recommendations


POLICY = b'''schema=1
[defaults.codex]
model="gpt-6.2-sol"
effort="high"
[delegation.pricing.fx]
usd_to_cny="7.25"
[delegation.subscriptions.main]
provider="codex"
plan="pro_200"
account_scope="local-a"
billing_model="subscription"
monthly_fee=200
currency="USD"
quota_groups=["default"]
'''
NOW = 1800000000
STAMP = datetime.fromtimestamp(NOW, UTC)
ROUTE = RouteBinding("primary")


@pytest.mark.parametrize("field,value", [
    ("provider", '"invalid"'), ("plan", '"a\\nb"'), ("plan", '"x"'[:-1] + 'x' * 96 + '"'),
    ("account_scope", '"Bearer private"'), ("billing_model", '"other"'), ("monthly_fee", "inf"),
    ("currency", '"GBP"'), ("source", '"observed"'), ("weight", "nan"), ("weight", "true"),
    ("quota_multiplier", "-3"), ("manual_capacity", "{primary={review=0}}"),
    ("manual_capacity", "{primary=100}"), ("quota_groups", '["a", "a"]'),
])
def test_invalid_policy(field, value):
    lines = [line for line in POLICY.decode().splitlines() if not line.startswith(field + "=")]
    with pytest.raises(InvalidPolicy):
        parse_policy(("\n".join(lines) + f"\n{field}={value}").encode())


def test_no_permissions_or_implicit_fx():
    with pytest.raises(InvalidPolicy):
        parse_policy(POLICY.replace(b'currency="USD"', b""))
    assert not parse_policy(b"schema=1").subscriptions
    policy = parse_policy(POLICY.replace(b"USD", b"CNY") + b'manual_capacity={primary={review=80}}\n'
                          b'[delegation]\ndeny=["codex"]')
    with pytest.raises(ToolError):
        check_provider_route(policy, "codex", ROUTE)
    entry, = resources(policy, {}, {})["subscriptions"]
    assert entry["monthly_fee"]["display_amount"] == "200" and entry["monthly_fee"]["fx"] is None
    assert entry["manual_capacity"]["primary"]["review"] == "80" and not entry["permitted_routes"]


def _snapshot(plan="pro", limit="codex", left=80):
    return parse_codex_quota({"rateLimitsByLimitId": {"codex": {
        "planType": plan, "limitId": limit, "primary": {"remainingPercent": left, "windowDurationMins": 300,
                                                       "resetsAt": NOW + 600}, "secondary": None}},
        "rateLimits": {"planType": "plus", "primary": {"remainingPercent": 0}}}, STAMP.isoformat())


def _report(left=80):
    return {"basis": "native_live", "observed_at": STAMP.isoformat(), "freshness": "fresh",
            "groups": public_groups(_snapshot(left=left), NOW)}


def test_bucket_provenance_and_route_dedup():
    assert _snapshot(limit="foreign") is None
    assert _snapshot("arbitrary-private-string").observed_plan is None
    snap = _snapshot()
    assert snap.observed_plan == "pro" and snap.plan_bucket == "rateLimitsByLimitId.codex"
    assert plan_evidence("pro", "pro")["consistency"] == "confirmed"
    assert plan_evidence("plus", "pro")["consistency"] == "conflict"
    policy = parse_policy(POLICY)
    routes = {("codex", name): _report() for name in ("primary", "secondary")}
    evidence = dict.fromkeys(routes, History(plan=snap.observed_plan, bucket=snap.plan_bucket))
    result = resources(policy, routes, evidence)
    pool, = result["quota_pools"]
    assert pool["route_ids"] == ["primary", "secondary"]
    sub, = result["subscriptions"]
    assert sub["plan"]["source"] == ["configured", "observed"]
    assert sub["plan"]["consistency"] == "compatible_unconfirmed"
    assert sub["monthly_fee"]["display_amount"] == "1450.00"
    assert sub["monthly_fee"]["fx"]["usd_to_cny"] == "7.25"
    policy = replace(policy, subscriptions={**policy.subscriptions, "other": policy.subscriptions["main"]})
    result = resources(policy, routes, evidence)
    assert len(result["binding_conflicts"]) == 2 and not result["quota_pools"]


def test_conditional_advice_uses_existing_hard_gates():
    policy = parse_policy(POLICY)

    def advice(policy=policy, left=80, **kwargs):
        report = _report(left)
        inventory = resources(policy, {("codex", "primary"): report}, {})
        row, = recommendations(policy, ROUTE, {"codex": report}, inventory, {}, STAMP, **kwargs)
        assert row["requires_live_admission"] and row["calibration_basis"] == "shared_unattributed"
        return row

    assert advice()["action"] == "prefer_for_eligible_work"
    assert advice(left=0)["reason"] == "quota_exhausted"
    assert advice(blocked={"codex": "capacity_reached"})["reason"] == "capacity_reached"
    assert advice(caller_origin="openai")["action"] == "avoid"
    capped = replace(policy, budget={"codex": Budget(max_runs_5h=1)})
    inventory = resources(capped, {("codex", "primary"): _report()}, {})
    row, = recommendations(capped, ROUTE, {"codex": _report()}, inventory, {"codex": {"runs_5h": 1}}, STAMP)
    assert row["reason"] == "budget_exhausted"
    assert advice(left=10)["action"] == "conserve"
    assert advice(replace(policy, max_active=0))["action"] == "avoid"
    assert advice(request=SelectionRequest(task_tier="missing"))["reason"] == "unknown_task_tier"
    review = SelectionRequest(purpose="review", author_model_origin="openai", cross_vendor="required")
    assert advice(request=review)["reason"] == "review_isolation_unavailable"
    assert advice(request=review, isolated=True)["action"] == "avoid"
    assert advice(request=SelectionRequest(requested_provider="kimi"))["action"] == "avoid"


BINDING = Binding("codex", "a", "default", 1, 1, "primary", "default")


def _batch(deltas):
    start = NOW - len(deltas) * 300
    history, tasks = [], []
    left = 90
    for i, delta in enumerate([0, *deltas]):
        time = start + i * 300
        left -= delta
        points = tuple(Point("default", slot, time, value, NOW + 900, 300)
                       for slot, value in (("primary", left), ("secondary", left - 20)))
        history.append(Sample(time * US, 1, 1, ("default",), points))
        if i:
            tasks.append(Task("codex", "primary", "model", "high", "normal", "review",
                              (time - 200) * US, (time - 10) * US))
    return History(history[-1], tuple(history)), tasks


def _run(data, tasks, **changes):
    proof = ExclusiveInterval(BINDING, "meter", "verified", (NOW - 6000) * US, NOW * US, NOW * US, True)
    proofs = [replace(proof, since_us=t.start - 100 * US, through_us=t.end + 10 * US,
                      settled_through_us=t.end + US) for t in tasks]
    return calibrate(BINDING, data, tasks, STAMP, issuers=("meter",),
                     proofs=tuple(replace(p, **changes) for p in proofs))


def test_thresholds_nearest_rank_and_weakest_window():
    for n in (2, 3, 9, 10):
        data, tasks = _batch(([0] + [2] * 7 + [4, 5])[:n])
        shared = calibrate(BINDING, data, tasks, STAMP)
        assert shared["basis"] == "shared_unattributed" and shared["estimated_remaining_tasks"] is None
        assert shared["local_task_count"] == shared["excluded"]["shared_pool"] == n
        row = _run(data, tasks)
        assert row["sample_count"] == n and row["windows"][0]["zero_delta_count"] == 1
        if n < 3:
            assert row["estimated_remaining_tasks"] is None
        elif n < 10:
            assert row["uncertainty"] == "small_sample_exploratory"
        else:
            assert row["windows"][0]["range_pp"] == [0, 5]
            assert row["windows"][0]["p90_task_pp"] == 4
            assert row["estimated_remaining_tasks"] == {"typical_remaining_tasks": 23,
                                                        "conservative_remaining_tasks": 11}
    flat = _run(*_batch([0, 0, 1]))
    assert flat["uncertainty"] == "resolution_limited" and flat["estimated_remaining_tasks"] is None


def test_reject_untrustworthy_intervals():
    data, tasks = _batch([2])
    for changes in ({"issuer": "self"}, {"settled_through_us": 0}, {"activity_accounted": False},
                    {"binding": replace(BINDING, epoch=2)}, {"binding": replace(BINDING, account_scope="b")}):
        assert not _run(data, tasks, **changes)["sample_count"]
    first, last = data.samples
    point, second = first.points
    for changed in (replace(first, epoch=2), replace(first, generation=2), replace(first, points=(second,)),
                    replace(first, points=(replace(point, reset=NOW), second)), replace(first, us=last.us + 10)):
        assert not _run(replace(data, samples=(changed, last)), tasks)["sample_count"]
    assert not _run(*_batch([-1]))["sample_count"]
    assert not _run(*_batch([21]))["sample_count"]
    assert not _run(data, [*tasks, replace(tasks[0])])["sample_count"]


def test_overlapping_activity_and_missing_samples():
    data, tasks = _batch([2])
    proof = ExclusiveInterval(BINDING, "meter", "trusted", (NOW - 300) * US, NOW * US, NOW * US, True)
    other = replace(tasks[0], route="secondary")
    row = calibrate(BINDING, data, tasks, STAMP, proofs=(proof,), issuers=("meter",), activity=(other,))
    assert row["excluded"] == {"overlapping_activity": 1}
    missing = replace(data, samples=data.samples[1:])
    assert _run(missing, tasks)["excluded"] == {"missing_interval": 1}
    first, last = data.samples
    start = NOW - 2400
    old = replace(first, us=start * US, points=tuple(replace(p, at=start) for p in first.points))
    gap = replace(data, samples=(old, last))
    assert _run(gap, tasks, since_us=start * US)["excluded"] == {"gap": 1}


def test_physical_pool_dedup_across_generations_and_proof_scope():
    data, tasks = _batch([2])
    routes = {("codex", name): _report() for name in ("primary", "secondary")}
    histories = {key: History(replace(data.latest, generation=i)) for i, key in enumerate(routes, 1)}
    pool, = resources(parse_policy(POLICY), routes, histories)["quota_pools"]
    assert pool["route_ids"] == ["primary", "secondary"]
    assert [b["binding_generation"] for b in pool["bindings"]] == [1, 2]
    proof = ExclusiveInterval(BINDING, "meter", "a", (NOW - 300) * US, NOW * US, NOW * US, True)
    def run(**changes):
        second = replace(proof, binding=replace(BINDING, **changes), reference="b")
        return calibrate(BINDING, data, tasks, STAMP, proofs=(proof, second), issuers=("meter",))
    assert run(account_scope="b")["sample_count"] == 1
    assert run(generation=2, route="secondary")["excluded"] == {"conflicting_or_missing_proof": 1}


def test_abrupt_drop_uses_sliding_ten_minutes_even_before_task_start():
    data, tasks = _batch([1, 10, 10])
    result = _run(data, tasks)
    assert result["excluded"] == {"abrupt_drop": 1}
    assert result["sample_count"] == 2 and not result["estimated_remaining_tasks"]
    spanning = replace(tasks[0], end=tasks[-1].end)
    assert _run(data, [spanning])["excluded"] == {"abrupt_drop": 1}


@pytest.mark.parametrize("model", ["gemini-4-neon", "claude-sonnet-5-5"])
def test_agy_advice_matches_only_the_target_group(model):
    policy = parse_policy(f'''schema=1
[defaults.agy]
model="{model}"
[delegation.subscriptions.ultra]
provider="agy"
billing_model="subscription"
plan="ultra"
'''.encode())
    groups = []
    for name, left in (("gemini", 0), ("claude_gpt", 85)):
        group, = _report(left)["groups"]
        groups.append({**group, "group": name})
    report = {**_report(), "groups": groups}
    inventory = resources(policy, {("agy", "primary"): report}, {})
    gemini, other = recommendations(policy, ROUTE, {"agy": report}, inventory, {}, STAMP)
    assert gemini["action"] == "avoid" and gemini["evidence"]["remaining_percent"] == 0
    assert other["reason"] != "quota_exhausted" and other["evidence"]["remaining_percent"] == 85
    assert other["action"] == ("verify" if model.startswith("gemini") else "prefer_for_eligible_work")


def test_advice_uses_formal_codex_standard_tier_resolution():
    policy = parse_policy(POLICY + b'[delegation]\nallow=[{provider="codex",service_tier="standard"}]')
    inventory = resources(policy, {("codex", "primary"): _report()}, {})
    row, = recommendations(policy, ROUTE, {"codex": _report()}, inventory, {}, STAMP)
    assert row["action"] == "prefer_for_eligible_work" and row["evidence"]["service_tier"] == "standard"
