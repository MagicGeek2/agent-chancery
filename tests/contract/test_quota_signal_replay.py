"""Real Mode B accounting and the offline route-advisor JSON boundary."""

from copy import deepcopy
from dataclasses import replace
import json

import pytest

from chancery.state.generation import open_state
from chancery.state.modeb_store import TerminalEvidence, UsageUnit, prepare_answer
from tests.unit.test_modeb_cli_inspectors import DAY, SECOND, _bind, _reserve
from tools.quota_signals.calibration import Anchor, Batch, Exclusivity, ExclusivityPolicy, ledger_batch
from tools.quota_signals.pools import Binding, Route, Trace
from tools.quota_signals.replay import project, rerank
from tools.quota_signals.series import Pool


NOW = DAY // SECOND + 3600
KIMI = Route("kimi", "default", "fixture-model", "high", "scope-1", "normal")
ROUTE = replace(KIMI, provider="codex")
BINDING = Binding(KIMI, Pool("kimi", "scope-1", "pool-1", 1), "default", ("5h",),
                  NOW - 7200, NOW + 7200, "native_confirmed")
CODEX = replace(BINDING, route=ROUTE, pool=replace(BINDING.pool, provider="codex"), group="codex", slots=("primary",))


def _record(state, tmp_path, name, offset, *parts, parent=None, provider="kimi", model="fixture-model",
            status="settled", scan=None, failed=False, source=None):
    start = DAY + offset * SECOND
    event = _reserve(state, name, tmp_path, provider=provider, stamp=start, task=parent)
    with _bind(state, event, sequence=2 if parent else 1) as (ref, native, _), state.write() as tx:
        end = start + 5 * SECOND
        terminal = TerminalEvidence("interrupted" if failed else "completed", native, {"source": "native"}, end)
        if failed:
            tx.record_terminal(ref, terminal, outcome="failed")
        else:
            tx.record_terminal(ref, terminal, outcome="succeeded", answer=prepare_answer("private fixture answer"))
        for index, amounts in enumerate(parts):
            unit = UsageUnit("fixture", f"{name}-{index}", "unit", "fixture", status, 1, amounts,
                             {"provider": source or provider}, ref=ref, model=model, native_us=start + SECOND)
            assert tx.apply_usage(unit).applied
        if scan:
            assert tx.apply_usage(UsageUnit("fixture", name, "scan", "fixture", scan, 1, ref=ref)).applied


def test_read_only_ledger_uses_full_tasks_excludes_unsettled_and_does_not_disclose_turn_ids(tmp_path):
    with open_state(tmp_path / "state") as state:
        _record(state, tmp_path, "private-turn-a", 0, {"total": 100}, {"total": 20}, scan="settled")
        _record(state, tmp_path, "private-turn-b", 15, {"total_tokens": 30}, parent="private-turn-a")
        _record(state, tmp_path, "second", 25, {"total_tokens": 150, "total": 150})
        _record(state, tmp_path, "third", 35, {"total_tokens": 300})
        _record(state, tmp_path, "elsewhere", 45, {"total_tokens": 500}, provider="codex")
        _record(state, tmp_path, "wrong-model", 55, {"total": 1000}, model="other-model")
        _record(state, tmp_path, "incomplete", 65, {"total": 1000}, status="partial")
        _record(state, tmp_path, "missing", 75)
        _record(state, tmp_path, "pending", 85, {"total": 999}, scan="pending")
        _record(state, tmp_path, "bad-total", 95, {"total": 999, "total_tokens": 1000})
        _record(state, tmp_path, "broken-task", 105, {"total": 1000})
        _record(state, tmp_path, "unsettled-followup", 115, {"total": 999}, parent="broken-task", status="observed")
        _record(state, tmp_path, "failed-task", 125, {"total": 999}, failed=True)
        _record(state, tmp_path, "wrong-source", 135, {"total": 999}, source="codex")
        _reserve(state, "active", tmp_path, stamp=DAY + 145 * SECOND)
        with state.read() as db:
            before = db.total_changes
            batch = ledger_batch(db, BINDING, NOW - 3600, NOW)
            assert batch.tokens == (150, 150, 300) and batch.excluded == 9
            assert batch.elapsed_us == 20 * SECOND
            assert ledger_batch(db, BINDING, NOW - 3600, NOW) == batch
            for field in ("route", "model", "effort", "service_tier"):
                other = replace(BINDING, route=replace(KIMI, **{field: "other"}))
                assert not ledger_batch(db, other, NOW - 3600, NOW).tokens
            # Dropping the opening operation must not count its continuation in isolation.
            assert ledger_batch(db, BINDING, NOW - 3590, NOW).tokens == (150, 300)
            for invalid in (replace(BINDING, evidence="catalog"), replace(BINDING, since=NOW - 1)):
                with pytest.raises(ValueError, match="unproven_interval"):
                    ledger_batch(db, invalid, NOW - 3600, NOW)
            assert db.total_changes == before
    view = project(KIMI, [Trace(BINDING)], NOW, batch=batch, anchor=Anchor(BINDING, "5h", 6000, NOW + 30),
                   exclusivity=Exclusivity(BINDING, NOW - 3600, NOW + 1, "actor-1", "proof-1"))
    assert view["advice"] == "unknown"
    assert view["calibration"] == {
        "state": "manual_estimate", "since": NOW - 3600, "through": NOW,
        "tasks": 3, "excluded": 9, "sample_at_capacity": False, "mean_tokens": 200, "p90_tokens": 300,
        "mean_operation_seconds_per_task": 6.666667, "mean_pp_per_task": 3.333333, "p90_pp_per_task": 5,
        "anchor_slot": "5h", "shared_subscription": False,
        "exclusivity": {"since": NOW - 3600, "until": NOW + 1, "responsible": "actor-1",
                        "reference": "proof-1", "level": "caller_declared"},
    }
    assert "private" not in json.dumps(view, allow_nan=False)


def _candidate(route=ROUTE, original="ok", points=4):
    return {
        "provider": route.provider, "score": points + 2, "nested_delegation_suggestion": "deny",
        "factors": {"quota": {"reason": original, "points": points}, "posture": {"reason": "preferred", "points": 2}},
        "route": {"provider": route.provider, "route": {"level": "declared", "value": route.route},
                  "model": {"level": "catalog", "value": route.model}, "reasoning_effort": route.effort,
                  "service_tier": route.service_tier, "account_scope": {"value": route.scope,
                      "level": "native_confirmed", "conflict": False, "disagreement": False}},
    }


def _replay(*rows):
    return {
        "mode": "offline_replay", "as_of": "2026-01-12T01:00:00Z", "requires_live_admission": True,
        "ranked": list(rows), "verify": [{"provider": "agy", "reason": "missing"}],
        "excluded": [{"provider": "dsh", "reason": "policy_deny"}],
    }


def _trace(*used, until=9000, binding=CODEX, blocked=False, now=NOW):
    trace = Trace(binding)
    for index, amount in enumerate(used):
        at = now - 300 * (len(used) - index - 1)
        window = {"usedPercent": amount, "windowDurationMins": 300, "resetsAt": now + until}
        trace = trace.update({"rateLimits": {"primary": window}, "ordinaryUsageAllowed": not blocked},
                             status=0, observed_at=at)
    return trace


def test_replay_replaces_one_factor_once_and_leaves_admission_untouched():
    original = _replay(_candidate(), _candidate(KIMI, "quota_group_unknown", 0))
    previous = deepcopy(original)
    traces = [_trace(40, 45, 50)]
    result = rerank(original, traces)
    assert original == previous
    assert result["requires_live_admission"] is True and result["signals"] == "quota-signals/1"
    assert result["excluded"] == original["excluded"] and result["verify"] == original["verify"]
    assert [(r["provider"], r["score"]) for r in result["ranked"]] == [("kimi", 2), ("codex", -22)]
    for row in result["ranked"]:
        assert row["score"] == sum(factor["points"] for factor in row["factors"].values())
        assert row["nested_delegation_suggestion"] == "deny"
    assert result["ranked"][1]["factors"]["quota"]["replay_delta"] == -28
    assert rerank(original, reversed(traces)) == result
    with pytest.raises(ValueError, match="not_an_offline_replay"):
        rerank(result, traces)
    with pytest.raises(ValueError, match="not_an_offline_replay"):
        rerank(original | {"requires_live_admission": False}, traces)
    with pytest.raises(ValueError, match="inconsistent_candidates"):
        rerank(_replay(_candidate(), _candidate()), traces)
    with pytest.raises(ValueError, match="inconsistent_candidates"):
        rerank(original | {"verify": [{"provider": "codex"}]}, traces)
    with pytest.raises(ValueError, match="inconsistent_factors"):
        rerank(_replay(_candidate() | {"score": 0}), traces)


@pytest.mark.parametrize("trace,reason,points", [
    (_trace(90, 90, 90, until=180), "behind", 4),
    (_trace(90, 90, 90, until=1800), "on_pace", 0),
    (_trace(90, 90, 90, until=9000), "ahead", -16),
    (_trace(80, 90, 91), "critical", -24),
    (_trace(20, 30, 90), "unchanged", -16),
    (_trace(90, until=0), "unchanged", -16),
    (_trace(10, blocked=True), "native_block", -40),
    (_trace(89, binding=replace(CODEX, slots=("primary", "secondary"))), "unchanged", -16),
])
def test_low_threshold_is_lifted_only_with_relevant_pacing_evidence(trace, reason, points):
    row, = rerank(_replay(_candidate(ROUTE, "low_remaining", -16)), [trace])["ranked"]
    assert row["factors"]["quota"]["replay_reason"] == reason
    assert row["score"] == points + 2


def test_task_calibration_affects_only_matching_window_and_explicit_nonshared_account():
    anchor = Anchor(CODEX, "primary", 1000, NOW + 60)
    options = {"batch": Batch(CODEX, NOW - 60, NOW, (100, 200, 300), 12_000_000, 0), "anchor": anchor}
    snapshot = _replay(_candidate(ROUTE, "low_remaining", -16))
    trace = _trace(90, 90, 90, until=180)
    proof = Exclusivity(CODEX, NOW - 60, NOW + 1, "actor-1", "proof-1", "policy_verified")
    policy = ExclusivityPolicy((proof,))
    for shared, expected in ((True, "behind"), (False, "task_may_exceed")):
        result = rerank(snapshot, [trace], policy=policy,
                        calibrations={ROUTE: {**options, "shared": shared, "exclusivity": proof}})
        factor = result["ranked"][0]["factors"]["quota"]
        assert factor["replay_reason"] == expected


def test_ambiguous_mapping_expiry_or_untrusted_account_never_invents_a_candidate():
    trace = _trace(2)
    for alternatives, state in (
        ([], "unmapped"), ([trace, trace], "conflict"),
        ([Trace(replace(CODEX, evidence="declared"))], "unconfirmed"),
        ([trace, Trace(replace(CODEX, pool=replace(CODEX.pool, generation=2)))], "conflict"),
        ([Trace(replace(CODEX, until=NOW))], "unmapped"),
    ):
        view = project(ROUTE, alternatives, NOW)
        assert view["mapping"] == state and not view["windows"] and view["pool_id"] is None
        assert view["calibration"] is None and view["advice"] == "unknown"
    for original, points in (("exhausted", -40), ("ordinary_blocked", -40), ("outdated_or_unverified", 0),
                             ("unknown", 0), ("ok", -10)):
        row, = rerank(_replay(_candidate(ROUTE, original, points)), [trace])["ranked"]
        assert row["factors"]["quota"]["replay_delta"] == 0
    for claim in ({"conflict": True}, {"disagreement": True}, {"level": "catalog"}, {"value": "scope-2"}):
        candidate = _candidate()
        candidate["route"]["account_scope"].update(claim)
        row, = rerank(_replay(candidate), [trace])["ranked"]
        assert row["factors"]["quota"]["replay_delta"] == 0


def test_false_alone_never_attributes_a_subscription_or_penalizes_a_task():
    options = {"batch": Batch(CODEX, NOW - 60, NOW, (100, 200, 300), 12_000_000, 0),
               "anchor": Anchor(CODEX, "primary", 1000, NOW + 60), "shared": False}
    trace = _trace(90, 90, 90, until=180)
    result = rerank(_replay(_candidate()), [trace], calibrations={ROUTE: options})
    factor = result["ranked"][0]["factors"]["quota"]
    assert (factor["replay_reason"], factor["points"]) == ("behind", 4)
    view = project(ROUTE, [trace], NOW, **options)
    assert view["calibration"]["state"] == "shared_unattributed"
    assert view["calibration"]["p90_pp_per_task"] is None


@pytest.mark.parametrize("level,expiry,approved,state,reason,points", [
    ("caller_declared", 1, False, "manual_estimate", "behind", 4),
    ("policy_verified", 1, False, "shared_unattributed", "behind", 4),
    ("policy_verified", 0, True, "shared_unattributed", "behind", 4),
    ("policy_verified", 1, True, "manual_estimate", "task_may_exceed", -18),
])
def test_proof_grade_and_expiry_drive_only_the_matching_quota_factor(level, expiry, approved, state, reason, points):
    proof = Exclusivity(CODEX, NOW - 60, NOW + expiry, "actor-1", "proof-1", level)
    policy = ExclusivityPolicy((proof,) if approved else ())
    options = {"batch": Batch(CODEX, NOW - 60, NOW, (100, 200, 300), 12_000_000, 0),
               "anchor": Anchor(CODEX, "primary", 1000, NOW + 60), "exclusivity": proof}
    trace = _trace(90, 90, 90, until=180)
    view = project(ROUTE, [trace], NOW, policy=policy, **options)
    assert view["advice"] == reason and view["calibration"]["state"] == state
    if state == "manual_estimate":
        assert view["calibration"]["exclusivity"] == proof.describe()
        assert view["calibration"]["p90_pp_per_task"] == 30
        assert view["schema"] == "quota-signals/2"
    else:
        assert view["schema"] == "quota-signals/1" and "exclusivity" not in view["calibration"]
    capture = _replay(_candidate(), _candidate(KIMI, "quota_group_unknown", 0))
    result = rerank(capture, [trace], calibrations={ROUTE: options}, policy=policy)
    assert result["signals"] == view["schema"]
    assert result["verify"] == capture["verify"] and result["excluded"] == capture["excluded"]
    ranked = {row["provider"]: row for row in result["ranked"]}
    assert ranked["kimi"]["factors"]["quota"]["replay_delta"] == 0
    factor = ranked["codex"]["factors"]["quota"]
    assert (factor["replay_reason"], factor["points"], factor["replay_delta"]) == (reason, points, points - 4)
    with pytest.raises(ValueError, match="invalid_calibration_inputs"):
        rerank(capture, [trace], calibrations={ROUTE: {**options, "policy": policy}})


def test_only_an_uncontested_pool_over_the_whole_sample_can_trigger_the_task_penalty():
    high = Exclusivity(CODEX, NOW - 60, NOW + 1, "actor-1", "proof-1", "policy_verified")
    other = replace(high, responsible="actor-2", reference="proof-2")
    low = replace(other, binding=replace(CODEX, route=replace(ROUTE, effort="low")))
    next_generation = replace(other, binding=replace(CODEX, pool=replace(CODEX.pool, generation=2)))
    for proof, approval, contested in (
        (high, replace(other, until=NOW), True),
        (high, low, True), (low, high, True),
        (high, next_generation, True), (next_generation, high, True),
        (next_generation, replace(high, since=high.since - 60, until=high.since), False),
        (high, replace(other, since=high.since - 60, until=high.since), False),
        (high, replace(other, binding=replace(CODEX, pool=replace(CODEX.pool, alias="pool-2"))), False),
    ):
        binding = proof.binding
        policy = ExclusivityPolicy((proof, approval))
        options = {"batch": Batch(binding, proof.since, NOW, (100, 200, 300), 0, 0),
                   "anchor": Anchor(binding, "primary", 1000, NOW + 60), "exclusivity": proof}
        trace = _trace(90, 90, 90, until=180, binding=binding)
        view = project(binding.route, [trace], NOW, policy=policy, **options)
        assert view["calibration"]["state"] == ("shared_unattributed" if contested else "manual_estimate")
        result = rerank(_replay(_candidate(binding.route)), [trace], policy=policy, calibrations={binding.route: options})
        factor = result["ranked"][0]["factors"]["quota"]
        expected = ("behind", 4, 0) if contested else ("task_may_exceed", -18, -22)
        assert (factor["replay_reason"], factor["points"], factor["replay_delta"]) == expected


@pytest.mark.parametrize("field,error", [
    ("exclusivity", "invalid_exclusivity"), ("policy", "invalid_exclusivity_policy"),
    ("shared", "invalid_scope"), ("batch", "invalid_batch"), ("anchor", "invalid_anchor"),
])
def test_unmapped_and_conflicting_routes_still_validate_projection_inputs(field, error):
    for traces in ([], [Trace(CODEX), Trace(CODEX)]):
        with pytest.raises(ValueError, match=error):
            project(ROUTE, traces, NOW, **{field: 0})


def test_calibrations_require_a_plain_dict_before_replay_matches_candidates():
    class DerivedDict(dict):
        pass

    for invalid in ([], False, DerivedDict(), DerivedDict({ROUTE: {}})):
        with pytest.raises(ValueError, match="invalid_calibration_inputs"):
            rerank(_replay(), [], calibrations=invalid)


@pytest.mark.parametrize("field", ["provider", "route_provider", "route", "model"])
def test_string_subclasses_cannot_authorize_a_replay_adjustment(field):
    class DerivedStr(str):
        pass

    candidate = _candidate()
    if field in ("provider", "route_provider"):
        target = candidate if field == "provider" else candidate["route"]
        target["provider"] = DerivedStr(ROUTE.provider)
    else:
        target = candidate["route"][field]
        target["level"] = DerivedStr(target["level"])
    row, = rerank(_replay(candidate), [_trace(40, 45, 50)])["ranked"]
    assert row["factors"]["quota"]["replay_delta"] == 0
    assert row["score"] == candidate["score"]


def test_integrated_route_advisor_preserves_exclusions_and_requires_independent_approval():
    from tests.unit.test_route_replay import NOW as captured_at, _capture
    from tools.quota_signals.series import instant
    from tools.route_advisor.evidence import Observation, RouteKey
    from tools.route_advisor.replay import advise

    fixture = _capture('[defaults.codex]\nmodel="fixture-model"\neffort="high"\n[delegation]\ndeny=["agy"]')
    row = next(r for r in fixture["delegates"]["rows"] if r["provider"] == "codex")
    row["quota"] = {"basis": "native_live", "observed_at": captured_at, "freshness": "fresh",
                    "groups": [{"group": "default", "state": "ok", "windows": [{"remaining_percent": 90}]}]}
    key = RouteKey("codex", "r", "fixture-model", "high")
    fixture["observations"] = [Observation(key, "native_confirmed", "ref-1", account_scope="scope-1")]
    source = advise(**fixture)
    original = deepcopy(source)
    at = instant(captured_at)
    route = replace(ROUTE, route="r", service_tier=None)
    binding = replace(CODEX, route=route, since=at - 7200, until=at + 7200)
    trace = _trace(90, 90, 90, until=180, binding=binding, now=at)
    critical = _trace(40, 45, 50, binding=binding, now=at)
    proof = Exclusivity(binding, at - 3600, at + 5, "actor-1", "proof-1", "policy_verified")
    policy = ExclusivityPolicy((proof,))
    inputs = {"anchor": Anchor(binding, "primary", 1000, at + 60),
              "batch": Batch(binding, at - 60, at, (100, 200, 300), 1_000_000, 0)}
    before = next(row for row in original["ranked"] if row["provider"] == "codex")
    assert before["factors"]["quota"]["points"] == 4 and any(r["provider"] == "agy" for r in original["excluded"])
    for current, claim, expected in ((trace, replace(proof, level="caller_declared"), 4),
                                     (trace, proof, -18), (critical, proof, -24)):
        result = rerank(source, [current], calibrations={route: inputs | {"exclusivity": claim}}, policy=policy)
        assert source == original and result["requires_live_admission"]
        assert result["excluded"] == original["excluded"] and result["verify"] == original["verify"]
        after = next(row for row in result["ranked"] if row["provider"] == "codex")
        assert after["factors"]["quota"]["points"] == expected
        assert after["score"] == before["score"] - 4 + expected
        assert after["remaining_hops"] == before["remaining_hops"] == 0
        assert after["nested_delegation_suggestion"] == "deny"
        assert all(row["score"] == sum(f["points"] for f in row["factors"].values()) for row in result["ranked"])


@pytest.mark.parametrize("named", [True, False])
def test_bound_nondefault_codex_bucket_preserves_samples_and_veto(named):
    from tools.quota_signals.pools import capture

    binding = replace(CODEX, group="codex_other")
    limits = {"limitId": binding.group, "primary": {"remainingPercent": 85, "windowDurationMins": 300,
                                                    "resetsAt": NOW + 600}, "spendControlReached": True}
    payload = {"rateLimitsByLimitId": {binding.group: limits}} if named else {"rateLimits": limits}
    samples, blocked = capture(binding, payload, status=0, observed_at=NOW)
    assert blocked and len(samples) == 1 and samples[0].remaining == 85
    assert not capture(CODEX, payload, status=0, observed_at=NOW)[0]
    limits["limitId"] = "unrelated"
    assert not capture(binding, payload, status=0, observed_at=NOW)[0]


@pytest.mark.parametrize("field,veto", [("spendControlReached", True), ("ordinaryUsageAllowed", False)])
def test_codex_controls_stay_with_verified_bucket_in_gate_and_replay(field, veto):
    from datetime import UTC, datetime

    from chancery.agents.quota import parse_codex_quota, public_groups
    from chancery.policy import gate
    from tools.quota_signals.pools import capture

    target = {"limitId": "codex", field: not veto, "secondary": None,
              "primary": {"remainingPercent": 85, "windowDurationMins": 300, "resetsAt": NOW + 600}}
    other = {**target, "limitId": "codex_other", field: veto}
    payload = {"rateLimitsByLimitId": {"codex": target, "codex_other": other}, "rateLimits": other}
    for source in (None, target, payload):
        target[field] = veto if source is target else not veto
        if source is payload:
            payload[field] = veto
        snapshot = parse_codex_quota(payload, datetime.fromtimestamp(NOW, UTC).isoformat())
        report = {"basis": "native_live", "freshness": "fresh", "groups": public_groups(snapshot, NOW),
                  "ordinary_usage_allowed": snapshot.ordinary_usage_allowed,
                  "spend_control_reached": snapshot.spend_control_reached}
        blocker = gate.candidate("codex", None, None, report, {}, None, now=NOW).effective_blocker()
        points, blocked = capture(CODEX, payload, status=0, observed_at=NOW)
        assert points[0].remaining == snapshot.groups[0].windows[0].remaining_percent == 85
        assert blocked == (blocker is not None) == (source is not None)
        assert capture(replace(CODEX, group="codex_other"), payload, status=0, observed_at=NOW)[1]


@pytest.mark.parametrize("account_veto", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_tied_zero_reset_does_not_expire_an_account_veto(account_veto, reverse):
    zero = {"rateLimits": {"primary": {"remainingPercent": 0, "windowDurationMins": 300,
                                       "resetsAt": NOW + 60}, "secondary": None}}
    other = ({**zero, "ordinaryUsageAllowed": False} if account_veto else
             {"rateLimits": {"primary": {"remainingPercent": 85, "windowDurationMins": 300,
                                         "resetsAt": NOW + 600}, "secondary": None}})
    trace = Trace(CODEX)
    for reply in ((other, zero) if reverse else (zero, other)):
        trace = trace.update(reply, status=0, observed_at=NOW)
    assert project(ROUTE, [trace], NOW + 59)["advice"] == "native_block"
    assert (project(ROUTE, [trace], NOW + 60)["advice"] == "native_block") == account_veto
    assert project(ROUTE, [trace], NOW + 300)["advice"] == "unknown"


@pytest.mark.parametrize("delta,status", [(600000000, "abrupt_drop"), (600000001, "estimated"), (601000000, "estimated")])
@pytest.mark.parametrize("fraction", [0, 765432])
def test_replay_preserves_iso_microseconds_for_drop(delta, status, fraction):
    from datetime import UTC, datetime, timedelta

    from chancery.agents.quota import parse_codex_quota, window_history
    from tools.quota_signals.pools import capture

    start = datetime.fromtimestamp(NOW, UTC).replace(microsecond=fraction)
    trace, history = Trace(CODEX), {}
    for offset, left in ((0, 90), (300000000, 80), (delta, 70)):
        observed = start + timedelta(microseconds=offset)
        payload = {"rateLimits": {"primary": {"remainingPercent": left, "windowDurationMins": 300,
                                              "resetsAt": NOW + 1800}, "secondary": None}}
        history = window_history(parse_codex_quota(payload, observed.isoformat()), history)
        trace = trace.update(payload, status=0, observed_at=observed.isoformat())
        points, _ = capture(CODEX, payload, status=0, observed_at=observed.isoformat())
        assert points[0].microsecond == trace.series[0].points[-1].microsecond == observed.microsecond
    window, = project(ROUTE, [trace], observed.isoformat())["windows"]
    assert window["rate_status"] == history["default", "primary"].project(observed.isoformat())["rate_status"] == status
    assert type(window["observed_at"]) is int


def test_rerank_veto_at_fractional_observation_time():
    from datetime import UTC, datetime

    at = datetime.fromtimestamp(NOW, UTC).replace(microsecond=765432).isoformat()
    trace = Trace(CODEX).update({"ordinaryUsageAllowed": False, "rateLimits": {
        "primary": {"remainingPercent": 85, "windowDurationMins": 300, "resetsAt": NOW + 600},
        "secondary": None}}, status=0, observed_at=at)
    view = project(ROUTE, [trace], at)
    assert view["advice"] == "native_block" and view["as_of"] == NOW
    result = rerank(_replay(_candidate()) | {"as_of": at}, [trace])
    factor = result["ranked"][0]["factors"]["quota"]
    assert (factor["replay_reason"], factor["points"]) == ("native_block", -40)


@pytest.mark.parametrize("microsecond", [0, 765432])
@pytest.mark.parametrize("offset", [-1_000_000, -1, 0, 1])
def test_future_meter_cannot_affect_replay(microsecond, offset):
    from datetime import UTC, datetime, timedelta

    observed = datetime.fromtimestamp(NOW, UTC).replace(microsecond=microsecond)
    as_of = (observed + timedelta(microseconds=offset)).isoformat()
    trace = Trace(CODEX).update({"ordinaryUsageAllowed": False, "rateLimits": {
        "primary": {"remainingPercent": 85, "windowDurationMins": 300, "resetsAt": NOW + 600},
        "secondary": None}}, status=0, observed_at=observed.isoformat())
    view = project(ROUTE, [trace], as_of)
    window, = view["windows"]
    assert view["advice"] == ("unknown" if offset < 0 else "native_block")
    if offset < 0:
        expected = "clock_reversed" if offset <= -1_000_000 else "before_start"
        assert window["rate_status"] == expected and window["pace_state"] == "unknown"
        assert window["remaining_percent"] is window["seconds_until_reset"] is None
    for original, points in (("quota_group_unknown", 0), ("low_remaining", -16)):
        ranked = rerank(_replay(_candidate(ROUTE, original, points)) | {"as_of": as_of}, [trace])
        factor = ranked["ranked"][0]["factors"]["quota"]
        assert (factor["replay_reason"], factor["points"]) == (
            ("unchanged", points) if offset < 0 else ("native_block", -40))
