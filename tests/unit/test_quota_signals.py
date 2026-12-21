"""Pure clock, window, mapping and calibration boundaries for the offline experiment."""

from dataclasses import replace
from decimal import localcontext
import json
import math

import pytest

from tools.quota_signals.calibration import Anchor, Batch, Exclusivity, ExclusivityPolicy, calibrate
from tools.quota_signals.pools import Binding, Route, Trace, capture
from tools.quota_signals.replay import _route, project, rerank
from tools.quota_signals.series import BUCKET, HORIZON, LIMIT, MAX_TIME, Point, Pool, Series, instant


NOW = instant("2026-11-01T01:30:00-05:00")
POOL = Pool("codex", "scope-1", "pool-2", 1)
ROUTE = Route("codex", "default", "fixture-model", "high", "scope-1")
BINDING = Binding(ROUTE, POOL, "restricted-label", ("primary",), NOW - 86400, NOW + 86400, "native_confirmed")
BASE = Point(POOL, "primary", NOW, 50, NOW + 9000, 300)


def _series(*values, step=300, base=BASE):
    result = Series()
    for index, remaining in enumerate(values):
        result = result.add(replace(base, at=base.at - step * (len(values) - 1 - index), remaining=remaining))
    return result


def _window(used=10, reset=NOW + 9000):
    return {"usedPercent": used, "windowDurationMins": 300, "resetsAt": reset}


def _payload(used=10, **fields):
    return {"rateLimits": {"primary": _window(99)},
            "rateLimitsByLimitId": {
                "codex": {"limitId": "codex", "primary": _window(20)},
                BINDING.group: {"primary": _window(used), "secondary": None, **fields},
            }, "accountId": "private-id", "rateLimitUpsell": "private-upsell"}


@pytest.mark.parametrize("value", [False, True, None, -1, 1.0, MAX_TIME + 1, "2026-04-01T12:00:00",
                                   "2026-04-01", "2026-04-01T12:00:00+03:60", "2026-04-01T12:00:00+24:00",
                                   "1969-12-31T23:59:59.999999Z", "0001-01-01T00:00:00+05:00"])
def test_only_utc_or_explicit_offset(value):
    with pytest.raises(ValueError, match="invalid_timestamp"):
        instant(value)


def test_dst_fall_fold_and_spring_gap_use_elapsed_seconds():
    assert instant("9999-12-31T23:59:59.999999Z") == MAX_TIME
    assert instant("1970-01-01T08:00:00+08:00") == 0
    assert NOW == instant("2026-11-01T06:30:00Z")
    assert NOW - instant("2026-11-01T01:30:00-04:00") == 3600
    assert instant("2026-03-08T03:00:00-04:00") - instant("2026-03-08T01:59:59-05:00") == 1
    result = _series(54, 52, 50, step=1800).project("2026-11-01T01:30:00-05:00")
    assert result["sample_span_seconds"] == 3600 and result["burn_pp_per_hour"] == 4
    assert result["pace_ratio"] == 1 and result["elapsed_percent"] == 50
    assert result["seconds_until_reset"] == 9000 and result["pace_state"] == "on_pace"
    assert result["estimated_exhaustion_at"] == NOW + 45000 and result["will_exhaust_before_reset"] is False


@pytest.mark.parametrize("field,value", [
    ("at", True), ("at", NOW + 0.5), ("minutes", 0), ("minutes", True), ("minutes", 527041),
    ("remaining", math.nan), ("remaining", -0.1), ("remaining", 101), ("remaining", True),
    ("remaining", math.inf), ("slot", "foreign"), ("reset", -1), ("kind", "assumed"),
])
def test_point_rejects_malformed_inputs(field, value):
    with pytest.raises(ValueError):
        replace(BASE, **{field: value})


@pytest.mark.parametrize("remaining,pace", [(44.99, "ahead"), (45, "on_pace"), (55, "on_pace"),
                                             (55.01, "behind"), (0, "critical")])
def test_pacing_tolerance_is_in_percentage_points(remaining, pace):
    result = _series(remaining).project(NOW)
    assert result["pace_state"] == pace and result["rate_status"] == "insufficient_samples"
    assert result["burn_pp_per_hour"] is result["will_exhaust_before_reset"] is None


@pytest.mark.parametrize("fields,as_of,reason,remaining", [
    ({"kind": "not_started", "reset": None}, NOW, "not_started", 50),
    ({"kind": "rolling", "reset": None}, NOW, "rolling", 50),
    ({"kind": "unknown"}, NOW, "unknown", 50),
    ({"reset": None}, NOW, "no_reset", 50),
    ({"minutes": None}, NOW, "no_duration", 50),
    ({"reset": NOW + 18001}, NOW, "before_start", None),
    ({"reset": NOW}, NOW, "expired", None),
    ({"remaining": None}, NOW, "no_remaining", None),
    ({}, NOW - 1, "clock_reversed", None),
    ({}, NOW + 300, "stale", None),
])
def test_missing_or_expired_signal_is_never_a_zero_sample(fields, as_of, reason, remaining):
    row = Series().add(replace(BASE, **fields)).project(as_of)
    assert row["rate_status"] == reason and row["pace_state"] == "unknown"
    assert row["remaining_percent"] == remaining
    assert row["pace_ratio"] is row["burn_pp_per_hour"] is row["estimated_exhaustion_at"] is None
    assert row["will_exhaust_before_reset"] is row["elapsed_percent"] is None


def test_initial_boundary_is_not_division_by_zero_and_ttl_is_exclusive():
    row = Series().add(replace(BASE, reset=NOW + 18000, remaining=100)).project(NOW)
    assert row["elapsed_percent"] == 0 and row["pace_ratio"] is None and row["pace_state"] == "unknown"
    assert _series(50).project(NOW + 299)["remaining_percent"] == 50
    with pytest.raises(ValueError, match="empty_series"):
        Series().project(NOW)


def test_rate_is_bounded_deterministic_and_not_extrapolated_from_less_than_one_point():
    base = replace(BASE, minutes=10080)
    series = _series(*([60] * 241), step=120, base=base)
    assert len(series.points) == LIMIT == 73
    assert series.points[0].at == NOW - HORIZON + 240 and series.points[-1].at == NOW
    aligned = _series(*([60] * 90), step=BUCKET, base=base)
    assert aligned.points[0].at == NOW - HORIZON
    assert len({p.at // BUCKET for p in series.points}) == LIMIT
    assert series.add(series.points[-1]) is series
    row = series.project(NOW)
    assert row["rate_status"] == "flat" and row["burn_pp_per_hour"] == 0
    assert row["estimated_exhaustion_at"] is row["will_exhaust_before_reset"] is None
    assert _series(60, 59.5, 59.01).project(NOW)["rate_status"] == "below_resolution"
    assert _series(60, 59.5, 59).project(NOW)["burn_pp_per_hour"] == 6
    assert _series(62, 61, 60, step=299).project(NOW)["rate_status"] == "insufficient_samples"
    with pytest.raises(ValueError, match="invalid_series"):
        Series(series.points + (base,))
    with pytest.raises(ValueError, match="invalid_sequence"):
        Series((BASE, BASE))


def test_tte_ceil_strict_before_reset_and_expired_forecast():
    with localcontext() as ctx:
        ctx.prec = 2
        signal = _series(13, 11, 10).project(NOW)
        assert signal["estimated_exhaustion_at"] == NOW + 2000
        assert signal["will_exhaust_before_reset"] is True and signal["pace_state"] == "critical"
        assert _series(13.01, 11, 10.01).project(NOW)["estimated_exhaustion_at"] == NOW + 2002
        assert _series(12, 11, 10, base=replace(BASE, reset=NOW + 3000)).project(NOW)[
            "will_exhaust_before_reset"] is False
        row = _series(10, 6, 1).project(NOW + 70)
        assert row["rate_status"] == "outside_horizon" and row["estimated_exhaustion_at"] is None
        assert row["will_exhaust_before_reset"] is None and row["burn_pp_per_hour"] == 54


@pytest.mark.parametrize("next_point,reason", [
    (replace(BASE, at=NOW + 300, reset=NOW + 9100), "window_changed"),
    (replace(BASE, at=NOW + 300, minutes=301), "window_changed"),
    (replace(BASE, at=NOW + 1801), "gap"),
    (replace(BASE, at=NOW + 300, remaining=51), "replenished"),
    (replace(BASE, at=NOW + 300, remaining=29), "abrupt_drop"),
    (replace(BASE, at=NOW - 1), "clock_reversed"),
    (replace(BASE, remaining=49), "conflict"),
])
def test_discontinuities_restart_observation_without_bridging(next_point, reason):
    changed = _series(52, 51, 50).add(next_point)
    row = changed.project(max(next_point.at, NOW))
    assert row["rate_status"] == reason and row["sample_count"] == 1
    assert row["burn_pp_per_hour"] is row["estimated_exhaustion_at"] is None
    if reason in ("clock_reversed", "conflict"):
        assert row["remaining_percent"] is None
        assert changed.add(BASE).project(NOW)["remaining_percent"] is None
    assert _series(50, 40, 30).project(NOW)["rate_status"] == "abrupt_drop"


def test_decimal_drop_across_three_points_in_exactly_ten_minutes_restarts_sampling():
    row = _series(70.1, 60.0, 50.1).project(NOW)
    assert row["rate_status"] == "abrupt_drop" and row["sample_count"] == 1
    assert row["burn_pp_per_hour"] is row["estimated_exhaustion_at"] is None
    assert _series(70.1, 60.0, 50.101).project(NOW)["rate_status"] == "estimated"


def test_pool_and_slot_identity_cannot_be_spliced():
    for point in (replace(BASE, pool=replace(POOL, generation=2)), replace(BASE, slot="secondary")):
        with pytest.raises(ValueError, match="different_series"):
            _series(51).add(point)
        with pytest.raises(ValueError, match="unbound_window"):
            project(ROUTE, [Trace(BINDING, (Series().add(point),), observed_at=NOW)], NOW)
    for changes in ({"generation": True}, {"alias": "private-id"}, {"scope": "private-id"}):
        with pytest.raises(ValueError, match="invalid_pool"):
            replace(POOL, **changes)
    with pytest.raises(ValueError, match="invalid_binding"):
        replace(BINDING, route=replace(ROUTE, scope="scope-2"))


def test_codex_binds_only_explicit_bucket_and_drops_identifiers():
    payload = _payload(67, individualLimit={"remainingPercent": 2}, limitName="private-name",
                       normalModelSlug="private-model", planType="private-plan")
    hit = Trace(BINDING).update(payload, status=0, observed_at=NOW)
    assert hit.update(payload, status=0, observed_at=NOW) is hit
    result = project(ROUTE, [hit], NOW)
    assert result["mapping"] == "matched" and result["pool_id"] == POOL.alias
    assert [row["remaining_percent"] for row in result["windows"]] == [33]
    raw = json.dumps(result, allow_nan=False)
    assert not any(label in raw for label in ("private-", BINDING.group, ROUTE.model, POOL.scope))
    assert not capture(BINDING, _payload(limitId="codex"), status=0, observed_at=NOW)[0]
    assert not capture(BINDING, _payload(primary=_window() | {"remainingPercent": 1}),
                       status=0, observed_at=NOW)[0]
    default = replace(BINDING, group="codex")
    assert capture(default, payload, status=0, observed_at=NOW)[0][0].remaining == 80
    del payload["rateLimitsByLimitId"]
    assert capture(default, payload, status=0, observed_at=NOW)[0][0].remaining == 1
    assert not capture(BINDING, payload, status=0, observed_at=NOW)[0]
    payload["rateLimitsByLimitId"] = ["invalid"]
    assert not capture(default, payload, status=0, observed_at=NOW)[0]


def test_codex_checks_decimal_complements_before_rounding_the_reading():
    window = _window(57) | {"remainingPercent": 43.00000000000001}
    assert not capture(BINDING, _payload(primary=window), status=0, observed_at=NOW)[0]
    window = _window(57.1234567) | {"remainingPercent": 42.8765433}
    points, _ = capture(BINDING, _payload(primary=window), status=0, observed_at=NOW)
    assert points[0].remaining == 42.876543


def test_trace_clock_and_native_blocks_do_not_resurrect_previous_readings():
    for payload, lifetime in ((_payload(spendControlReached=True), 9000), ({"ordinaryUsageAllowed": False}, 300)):
        trace = Trace(BINDING).update(payload, status=0, observed_at=NOW)
        assert project(ROUTE, [trace], NOW)["advice"] == "native_block"
        assert project(ROUTE, [trace], NOW + lifetime - 1)["advice"] == "native_block"
        assert project(ROUTE, [trace], NOW + lifetime)["advice"] == "unknown"
    first = Trace(BINDING).update(_payload(), status=0, observed_at=NOW)
    for at, status in ((NOW - 1, "clock_reversed"), (NOW, "conflict")):
        conflict = first.update(_payload(30), status=0, observed_at=at)
        view = project(ROUTE, [conflict], NOW)
        assert view["advice"] == "unknown" and view["windows"][0]["rate_status"] == status
    failed = first.update(_payload(), status=1, observed_at=NOW + 1)
    assert not project(ROUTE, [failed], NOW + 1)["windows"]


def test_kimi_months_have_no_assumed_duration_and_unknown_keys_are_ignored():
    route = replace(ROUTE, provider="kimi")
    binding = Binding(route, replace(POOL, provider="kimi"), "default", ("5h", "7d", "month_total", "month_code"),
                      NOW - 1, NOW + 600, "native_confirmed")
    usage = {"usedRatio": 0.4, "resetAt": "2026-11-01T02:30:00-05:00"}
    usages = {key: usage for key in ("limit5h", "limit7d", "monthCode", "monthTotal", "secret")}
    data = {"code": 0, "data": {"kind": "ok", "quota": {"usages": usages, "extraUsage": {"currency": "private"}}}}
    hit = Trace(binding).update(data, status=200, observed_at=NOW)
    view = project(route, [hit], NOW)
    assert len(view["windows"]) == 4
    assert all(row["remaining_percent"] == 60 and row["seconds_until_reset"] == 3600 for row in view["windows"])
    assert [row["duration_minutes"] for row in view["windows"]] == [300, 10080, None, None]
    rolling = view["windows"][0]
    assert rolling["rate_status"] == "rolling" and rolling["elapsed_percent"] is rolling["pace_ratio"] is None
    assert rolling["burn_pp_per_hour"] is rolling["estimated_exhaustion_at"] is None
    expired = replace(BASE, kind="rolling", reset=NOW)
    assert Series().add(expired).project(NOW)["remaining_percent"] is None
    assert view["advice"] == "unknown" and "private" not in json.dumps(view)
    for code in (1, False):
        assert capture(binding, data | {"code": code}, status=200, observed_at=NOW) == ((), False)
    assert capture(binding, data, status=401, observed_at=NOW) == ((), False)
    usages["monthCode"] = {"usedRatio": True}
    usages["monthTotal"] = usage | {"resetAt": "yesterday"}
    windows, _ = capture(binding, data, status=200, observed_at=NOW)
    assert len(windows) == 3 and windows[-1].kind == "unknown"


def test_kimi_native_ratios_reach_the_exact_weekly_drop_and_monthly_balances():
    route = replace(ROUTE, provider="kimi")
    binding = Binding(route, replace(POOL, provider="kimi"), "default", ("7d", "month_total", "month_code"),
                      NOW - 600, NOW + 1, "native_confirmed")
    trace = Trace(binding)
    for offset, ratio, expected in ((600, 0.37, 63), (300, 0.47, 53), (0, 0.57, 43)):
        usage = {"usedRatio": ratio, "resetAt": "2026-11-02T06:30:00Z"}
        usages = {key: usage for key in ("limit7d", "monthTotal", "monthCode")}
        payload = {"code": 0, "data": {"kind": "ok", "quota": {"usages": usages}}}
        trace = trace.update(payload, status=200, observed_at=NOW - offset)
        assert [s.points[-1].remaining for s in trace.series] == [expected] * 3
    report = project(route, [trace], NOW)
    assert [row["rate_status"] for row in report["windows"]] == ["abrupt_drop", "no_duration", "no_duration"]
    assert report["windows"][0]["sample_count"] == 1


@pytest.mark.parametrize("ratios,status,pace", [
    ((0.57, 0.37), "abrupt_drop", "ahead"),
    ((0.57, 0.57, 0.56), "estimated", "behind"),
    ((0.57, 0.57, 0.561), "below_resolution", "behind"),
    ((0.55,), "insufficient_samples", "on_pace"),
])
def test_agy_native_fractions_preserve_drop_resolution_and_pacing_boundaries(ratios, status, pace):
    route = replace(ROUTE, provider="agy")
    binding = Binding(route, replace(POOL, provider="agy"), "gemini", ("5h",), NOW - 600, NOW + 1, "native_confirmed")
    trace = Trace(binding)
    for index, ratio in enumerate(ratios):
        bucket = {"window": "5h", "id": "gemini-5h", "reset_at": "2026-11-01T09:00:00Z", "remaining_fraction": ratio}
        groups = [{"name": "Gemini Models", "buckets": [bucket]}]
        payload = {"status": "SUCCESS", "command": {"name": "usage", "data": {"groups": groups}}}
        trace = trace.update(payload, status=0, observed_at=NOW - 300 * (len(ratios) - 1 - index))
    row, = project(route, [trace], NOW)["windows"]
    assert (row["elapsed_percent"], row["rate_status"], row["pace_state"]) == (50, status, pace)
    if status == "estimated":
        assert row["burn_pp_per_hour"] == 6


def test_agy_keeps_pools_disjoint_and_prefers_no_mapping_over_prefix_guess():
    route = replace(ROUTE, provider="agy", model="gemini-fictional")
    binding = Binding(route, replace(POOL, provider="agy"), "gemini", ("5h",), NOW, NOW + 600, "native_confirmed")
    bucket = {"window": "5h", "id": "gemini-5h", "reset_at": "2026-11-01T07:00:00Z", "remaining_fraction": 0.9}
    groups = [{"name": "Gemini Models", "buckets": [bucket]},
              {"name": "Claude and GPT models", "buckets": [bucket | {"id": "3p-5h", "remaining_fraction": 0.1}]}]
    payload = {"status": "SUCCESS", "command": {"name": "usage", "data": {"groups": groups}}}
    for group, remaining in (("gemini", 90), ("claude_gpt", 10)):
        hit = Trace(replace(binding, group=group)).update(payload, status=0, observed_at=NOW)
        assert project(route, [hit], NOW)["windows"][0]["remaining_percent"] == remaining
        assert project(replace(route, model="gemini-unknown"), [hit], NOW)["mapping"] == "unmapped"
    groups[0]["buckets"].append(bucket | {"remaining_fraction": 0.5})
    assert not capture(binding, payload, status=0, observed_at=NOW)[0]
    groups[0]["buckets"] = [bucket | {"reset_at": "1970-01-01T00:00:00Z", "remaining_fraction": 1}]
    assert capture(binding, payload, status=0, observed_at=NOW)[0][0].kind == "not_started"


@pytest.mark.parametrize("change", [
    {"since": NOW}, {"through": NOW + 100000}, {"tokens": [100]}, {"tokens": (True,)}, {"excluded": -1},
    {"tokens": (100,) * 257}, {"elapsed_us": -1}, {"tokens": (-1,)}, {"elapsed_us": 10**15},
])
def test_invalid_batch_is_not_an_estimate(change):
    with pytest.raises(ValueError, match="invalid_batch"):
        replace(Batch(BINDING, NOW - 3600, NOW, (100,), 500, 0), **change)


def test_anchors_are_optional_time_bounded_and_never_pooled_between_subscriptions():
    batch = Batch(BINDING, NOW - 3600, NOW, (200, 300, 100), 12_000_000, 1)
    anchor = Anchor(BINDING, "primary", 10000, NOW + 600)
    proof = Exclusivity(BINDING, batch.since, NOW + 1, "actor-1", "proof-1")
    assert calibrate(BINDING, NOW)["state"] == "no_samples"
    assert calibrate(BINDING, NOW, replace(batch, tokens=(100,)))["state"] == "insufficient_tasks"
    assert calibrate(BINDING, NOW, batch, anchor)["state"] == "shared_unattributed"
    assert calibrate(BINDING, NOW, batch, exclusivity=proof)["state"] == "no_anchor"
    for invalid in (replace(anchor, until=NOW), replace(anchor, binding=replace(BINDING, pool=replace(POOL, generation=2)))):
        assert calibrate(BINDING, NOW, batch, invalid, exclusivity=proof)["state"] == "anchor_mismatch"
    assert calibrate(BINDING, NOW, replace(batch, tokens=(0, 0, 0)), anchor, exclusivity=proof)["state"] == "zero_observed"
    row = calibrate(BINDING, NOW, batch, anchor, exclusivity=proof)
    assert row["mean_operation_seconds_per_task"] == 4 and row["mean_tokens"] == 200
    assert row["mean_pp_per_task"] == 2 and row["p90_pp_per_task"] == 3
    for changes in ({"slot": "7d"}, {"tokens": 0}, {"tokens": True}, {"until": BINDING.until + 1}):
        with pytest.raises(ValueError, match="invalid_anchor"):
            replace(anchor, **changes)
    with pytest.raises(ValueError, match="wrong_batch"):
        calibrate(BINDING, NOW - 1, batch)
    with pytest.raises(ValueError, match="invalid_scope"):
        calibrate(BINDING, NOW, batch, shared="no")


@pytest.mark.parametrize("change", [
    {"binding": replace(BINDING, evidence="catalog")}, {"since": BINDING.since - 1},
    {"until": BINDING.until + 1}, {"since": NOW + 1}, {"until": NOW - 60},
    {"since": True}, {"until": NOW + 0.5}, {"responsible": "raw-name"}, {"reference": "raw-id"},
    {"level": "verified"}, {"level": True},
])
def test_exclusivity_requires_a_scoped_interval_and_opaque_responsibility(change):
    declared = Exclusivity(BINDING, NOW - 60, NOW + 1, "actor-1", "proof-1")
    with pytest.raises(ValueError, match="invalid_exclusivity"):
        replace(declared, **change)


def test_exclusivity_must_cover_the_sample_and_match_independent_policy_evidence():
    batch = Batch(BINDING, NOW - 3600, NOW, (200, 300, 100), 12_000_000, 1)
    anchor = Anchor(BINDING, "primary", 10000, NOW + 600)
    proof = Exclusivity(BINDING, batch.since, NOW + 1, "actor-1", "proof-1", "policy_verified")
    policy = ExclusivityPolicy((proof,))
    for change in ({"responsible": "actor-2"}, {"reference": "proof-2"}, {"until": NOW + 2}):
        row = calibrate(BINDING, NOW, batch, anchor, exclusivity=replace(proof, **change), policy=policy)
        assert row["state"] == "shared_unattributed" and row["p90_pp_per_task"] is None
    for claim in (replace(proof, since=batch.since + 1), replace(proof, until=NOW),
                  replace(proof, binding=replace(BINDING, route=replace(ROUTE, effort="low"))),
                  replace(proof, binding=replace(BINDING, pool=replace(POOL, generation=2))),
                  replace(proof, binding=replace(BINDING, group="another-group"))):
        row = calibrate(BINDING, NOW, batch, anchor, exclusivity=claim, policy=ExclusivityPolicy((claim,)))
        assert row["shared_subscription"] and row["state"] == "shared_unattributed"
        assert row["mean_pp_per_task"] is row["p90_pp_per_task"] is None and "exclusivity" not in row
    recognized = calibrate(BINDING, NOW, batch, anchor, exclusivity=proof, policy=policy)
    assert recognized["exclusivity"] == proof.describe() and recognized["state"] == "manual_estimate"
    assert recognized["mean_pp_per_task"] == 2 and recognized["p90_pp_per_task"] == 3
    ambiguous = ExclusivityPolicy((proof, replace(proof, responsible="actor-2", reference="proof-2")))
    assert calibrate(BINDING, NOW, batch, anchor, exclusivity=proof, policy=ambiguous)["shared_subscription"]
    for approvals in ([proof], (proof, proof), (replace(proof, level="caller_declared"),)):
        with pytest.raises(ValueError, match="invalid_exclusivity_policy"):
            ExclusivityPolicy(approvals)
    for value in (False, True, proof.describe()):
        with pytest.raises(ValueError, match="invalid_exclusivity"):
            calibrate(BINDING, NOW, batch, anchor, exclusivity=value)
    with pytest.raises(ValueError, match="invalid_exclusivity_policy"):
        calibrate(BINDING, NOW, batch, anchor, exclusivity=proof, policy=(proof,))


def test_policy_checks_the_entire_sample_to_replay_interval_and_the_no_batch_instant():
    batch = Batch(BINDING, NOW - 60, NOW - 30, (100, 200, 300), 0, 0)
    anchor = Anchor(BINDING, "primary", 1000, NOW + 60)
    proof = Exclusivity(BINDING, batch.since, NOW + 1, "actor-1", "proof-1", "policy_verified")
    other = replace(proof, responsible="actor-2", reference="proof-2", until=NOW)
    for overlap in (other, replace(other, since=batch.through + 1), replace(other, since=NOW, until=NOW + 1)):
        policy = ExclusivityPolicy((proof, overlap))
        row = calibrate(BINDING, NOW, batch, anchor, exclusivity=proof, policy=policy)
        assert row["state"] == "shared_unattributed" and "exclusivity" not in row
        instant_row = calibrate(BINDING, NOW, exclusivity=proof, policy=policy)
        assert instant_row["shared_subscription"] is (overlap.until > NOW)
    for separate in (replace(other, since=batch.since - 1, until=batch.since),
                     replace(other, binding=replace(BINDING, pool=replace(POOL, alias="pool-3")), until=NOW + 1)):
        policy = ExclusivityPolicy((proof, separate))
        assert calibrate(BINDING, NOW, batch, anchor, exclusivity=proof, policy=policy)["state"] == "manual_estimate"
    assert not ExclusivityPolicy((proof,)).recognizes(proof, batch.since - 1, NOW)


@pytest.mark.parametrize("binding", [replace(BINDING, route=replace(ROUTE, effort="low")),
                                     replace(BINDING, group="other-group")])
def test_same_pool_approvals_conflict_in_both_directions(binding):
    high = Exclusivity(BINDING, NOW - 60, NOW + 1, "actor-1", "proof-1", "policy_verified")
    other = replace(high, binding=binding, responsible="actor-2", reference="proof-2")
    policy = ExclusivityPolicy((high, other))
    for proof in policy.approvals:
        batch = Batch(proof.binding, proof.since, NOW, (100, 200, 300), 0, 0)
        anchor = Anchor(proof.binding, "primary", 1000, NOW + 60)
        row = calibrate(proof.binding, NOW, batch, anchor, exclusivity=proof, policy=policy)
        assert row["state"] == "shared_unattributed" and row["p90_pp_per_task"] is None
        assert row["shared_subscription"] and "exclusivity" not in row


def test_pool_conflicts_span_generations_but_proofs_and_samples_do_not():
    new = replace(BINDING, pool=replace(POOL, generation=2), since=NOW - 60)
    proof = Exclusivity(new, new.since, NOW + 1, "actor-2", "proof-2", "policy_verified")
    old = Exclusivity(BINDING, NOW - 120, NOW, "actor-1", "proof-1", "policy_verified")
    assert not ExclusivityPolicy((old, proof)).recognizes(proof, new.since, NOW)
    prior = replace(old, until=new.since, binding=replace(BINDING, until=new.since))
    policy = ExclusivityPolicy((prior, proof))
    assert policy.recognizes(proof, new.since, NOW)
    assert not policy.recognizes(replace(proof, binding=BINDING), new.since, NOW)
    assert not proof.covers(BINDING, new.since, NOW)
    for other in (replace(BINDING, route=replace(ROUTE, scope="scope-2"), pool=replace(POOL, scope="scope-2")),
                  replace(BINDING, route=replace(ROUTE, provider="agy"), pool=replace(POOL, provider="agy"),
                          group="gemini", slots=("5h",))):
        assert ExclusivityPolicy((replace(old, binding=other), proof)).recognizes(proof, new.since, NOW)


def test_calibration_and_point_reject_subclasses_before_reading_their_fields():
    class DerivedPool(Pool):
        pass

    class DerivedBinding(Binding):
        pass

    class DerivedBatch(Batch):
        pass

    class DerivedAnchor(Anchor):
        pass

    binding = DerivedBinding(ROUTE, POOL, BINDING.group, BINDING.slots, NOW - 60, NOW + 60, "native_confirmed")
    with pytest.raises(ValueError, match="invalid_window"):
        replace(BASE, pool=DerivedPool("codex", "scope-1", "pool-2", 1))
    with pytest.raises(ValueError, match="invalid_binding"):
        calibrate(binding, NOW)
    with pytest.raises(ValueError, match="invalid_batch"):
        Batch(binding, NOW - 60, NOW, (), 0, 0)
    with pytest.raises(ValueError, match="invalid_anchor"):
        Anchor(binding, "primary", 100, NOW + 1)
    with pytest.raises(ValueError, match="invalid_exclusivity"):
        Exclusivity(binding, NOW, NOW + 1, "actor-1", "proof-1")
    with pytest.raises(ValueError, match="invalid_batch"):
        calibrate(BINDING, NOW, batch=DerivedBatch(BINDING, NOW - 60, NOW, (), 0, 0))
    with pytest.raises(ValueError, match="invalid_anchor"):
        calibrate(BINDING, NOW, anchor=DerivedAnchor(BINDING, "primary", 100, NOW + 1))


def test_rerank_rejects_invalid_policy_even_without_candidates():
    capture = {"mode": "offline_replay", "requires_live_admission": True, "as_of": NOW,
               "ranked": [], "verify": [], "excluded": []}
    with pytest.raises(ValueError, match="invalid_exclusivity_policy"):
        rerank(capture, [], policy=())


@pytest.mark.parametrize("field", ["route", "model"])
def test_route_and_model_evidence_levels_are_allowlisted(field):
    route = {"provider": ROUTE.provider, "route": {"value": ROUTE.route, "level": "declared"},
             "model": {"value": ROUTE.model, "level": "catalog"}, "reasoning_effort": ROUTE.effort,
             "service_tier": ROUTE.service_tier, "account_scope": {"value": ROUTE.scope, "level": "native_confirmed",
                                                                 "conflict": False, "disagreement": False}}
    row = {"provider": ROUTE.provider, "route": route}
    for level in ("declared", "catalog", "native_confirmed"):
        route[field]["level"] = level
        assert _route(row) == ROUTE
    for level in ("unknown", "invented", None, True):
        route[field]["level"] = level
        assert _route(row) is None


def test_a_real_reading_after_a_missing_one_starts_a_new_segment_with_known_balance():
    for invalid in (Series().add(replace(BASE, remaining=None)), _series(50).invalidate("conflict")):
        resumed = invalid.add(replace(BASE, at=NOW + 300, remaining=42))
        row = resumed.project(NOW + 300)
        assert row["rate_status"] == "insufficient_samples" and row["remaining_percent"] == 42
        assert row["sample_count"] == 1 and row["burn_pp_per_hour"] is None
        assert row["estimated_exhaustion_at"] is row["will_exhaust_before_reset"] is None
