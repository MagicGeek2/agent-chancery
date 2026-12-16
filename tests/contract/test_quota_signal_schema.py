"""Exercise the published closed JSON shape without adding a validator dependency."""

from dataclasses import replace
import json
from pathlib import Path
import re

import pytest

from tests.contract.test_quota_signal_replay import CODEX, KIMI, BINDING, NOW, ROUTE, _trace
from tools.quota_signals.calibration import Anchor, Batch, Exclusivity, ExclusivityPolicy
from tools.quota_signals.pools import Trace
from tools.quota_signals.replay import project


DESIGN = Path(__file__).resolve().parents[2] / "docs" / "design"
SCHEMA = json.loads((DESIGN / "fine-grained-quota-signals.schema.json").read_text(encoding="utf-8"))


def _matches(value, spec):
    try:
        _check(value, spec)
    except AssertionError:
        return False
    return True


def _check(value, spec=SCHEMA):
    """Evaluate the Draft 2020-12 vocabulary used by these closed, dependency-free fixtures."""
    if type(spec) is bool:
        assert spec
        return
    if "$ref" in spec:
        assert spec["$ref"].startswith("#/$defs/")
        _check(value, SCHEMA["$defs"][spec["$ref"].split("/")[-1]])
    for clause in spec.get("allOf", ()):
        _check(value, clause)
    if "not" in spec:
        assert not _matches(value, spec["not"])
    if "anyOf" in spec:
        assert any(_matches(value, child) for child in spec["anyOf"])
    if "if" in spec:
        branch = "then" if _matches(value, spec["if"]) else "else"
        _check(value, spec.get(branch, {}))
    if "const" in spec:
        same_number_type = type(value) in (int, float) and type(spec["const"]) in (int, float)
        assert (same_number_type or type(value) is type(spec["const"])) and value == spec["const"]
    if "enum" in spec:
        assert any(type(value) is type(item) and value == item for item in spec["enum"])
    if "type" in spec:
        types = spec["type"] if isinstance(spec["type"], list) else [spec["type"]]
        kind = {type(None): "null", dict: "object", list: "array", str: "string", int: "integer",
                float: "number", bool: "boolean"}[type(value)]
        assert kind in types or kind == "integer" and "number" in types
    if type(value) is dict:
        properties = spec.get("properties", {})
        assert set(spec.get("required", ())) <= value.keys()
        if spec.get("additionalProperties") is False:
            assert value.keys() <= properties.keys()
        for key in value.keys() & properties.keys():
            _check(value[key], properties[key])
    elif type(value) is list:
        assert spec.get("minItems", 0) <= len(value) <= spec.get("maxItems", len(value))
        if spec.get("uniqueItems"):
            assert len(value) == len(set(value))
        if "items" in spec:
            for item in value:
                _check(item, spec["items"])
        if "contains" in spec:
            hits = sum(_matches(item, spec["contains"]) for item in value)
            assert spec.get("minContains", 1) <= hits <= spec.get("maxContains", len(value))
    elif type(value) is str and "pattern" in spec:
        assert re.fullmatch(spec["pattern"], value)
    elif type(value) in (int, float):
        assert spec.get("minimum", value) <= value <= spec.get("maximum", value)
        if "exclusiveMinimum" in spec:
            assert value > spec["exclusiveMinimum"]


def test_examples_and_replay_match_closed_schema():
    assert SCHEMA["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    raw = (DESIGN / "fine-grained-quota-signals.md").read_text(encoding="utf-8")
    example, = re.findall(r"```json\n(.*?)\n```", raw, re.DOTALL)
    assert json.loads(example) == project(ROUTE, [_trace(40, 45, 50)], NOW)
    batch = Batch(CODEX, NOW - 3600, NOW, (10, 30, 50), 50_000_000, 253)
    anchor = Anchor(CODEX, "primary", 1000, NOW + 60)
    sample = {"usedRatio": 0.7, "resetAt": "2026-01-12T01:15:00Z"}
    data = {"kind": "ok", "quota": {"usages": {"limit5h": sample, "monthCode": sample}}}
    kimi = Trace(replace(BINDING, slots=("5h", "month_code"))).update(
        {"code": 0, "data": data}, status=200, observed_at=NOW)
    declaration = Exclusivity(CODEX, batch.since, NOW + 1, "actor-1", "proof-1")
    proof = replace(declaration, level="policy_verified")
    for report in (
        project(ROUTE, [], NOW), project(KIMI, [kimi], NOW),
        project(ROUTE, [Trace(CODEX)], NOW), project(ROUTE, [_trace(40, 45, 50)], NOW),
        project(ROUTE, [_trace(10, 10, 10)], NOW, batch=batch, anchor=anchor, shared=False),
        project(ROUTE, [_trace(10, 10, 10)], NOW, batch=batch, anchor=anchor, exclusivity=declaration),
        project(ROUTE, [_trace(99, 99, 99)], NOW, batch=batch, anchor=anchor, exclusivity=proof,
                policy=ExclusivityPolicy((proof,))),
        project(ROUTE, [_trace(30, 90)], NOW), project(ROUTE, [_trace(80)], NOW + 300),
        project(ROUTE, [_trace(70, blocked=True)], NOW),
    ):
        _check(json.loads(json.dumps(report, allow_nan=False)))


@pytest.mark.parametrize("extra", [{"accountId": "private"}, {"requires_live_admission": 1},
                                   {"pool_id": "raw-label"}, {"mapping": "guessed"}, {"generation": False}])
def test_contract_rejects_raw_fields_or_admission_claims(extra):
    with pytest.raises(AssertionError):
        _check(project(ROUTE, [_trace(70)], NOW) | extra)


def test_only_a_versioned_verified_estimate_can_report_task_risk():
    batch = Batch(CODEX, NOW - 60, NOW, (100, 200, 300), 12_000_000, 0)
    anchor = Anchor(CODEX, "primary", 1000, NOW + 60)
    proof = Exclusivity(CODEX, batch.since, NOW + 1, "actor-1", "proof-1", "policy_verified")
    view = project(ROUTE, [_trace(90, 90, 90, until=180)], NOW, batch=batch, anchor=anchor,
                   exclusivity=proof, policy=ExclusivityPolicy((proof,)))
    assert view["schema"] == "quota-signals/2" and view["advice"] == "task_may_exceed"
    _check(view)
    sample = view["calibration"]
    for invalid in (view | {"schema": "quota-signals/1"},
                    view | {"calibration": sample | {"shared_subscription": True}},
                    view | {"calibration": {k: v for k, v in sample.items() if k != "exclusivity"}},
                    view | {"calibration": sample | {"p90_pp_per_task": None}},
                    view | {"calibration": sample | {"exclusivity": proof.describe() | {"level": "caller_declared"}}},
                    view | {"calibration": sample | {"exclusivity": proof.describe() | {"reference": "raw-id"}}}):
        with pytest.raises(AssertionError):
            _check(invalid)


@pytest.mark.parametrize("used,status", [((5, 25), "abrupt_drop"), ((30, 10), "replenished")])
def test_one_discontinuous_window_blocks_pacing_and_task_advice(used, status):
    batch = Batch(CODEX, NOW - 60, NOW, (100, 200, 300), 0, 0)
    proof = Exclusivity(CODEX, batch.since, NOW + 1, "actor-1", "proof-1", "policy_verified")
    report = project(ROUTE, [_trace(*used)], NOW, batch=batch, anchor=Anchor(CODEX, "primary", 300, NOW + 1),
                     exclusivity=proof, policy=ExclusivityPolicy((proof,)))
    row, = report["windows"]
    assert (row["rate_status"], row["pace_state"], report["advice"]) == (status, "behind", "unknown")
    _check(report)
    for advice in ("behind", "on_pace", "ahead", "task_may_exceed"):
        with pytest.raises(AssertionError):
            _check(report | {"advice": advice})


def test_calibration_alone_requires_proof_exactly_for_nonshared_subscriptions():
    spec = SCHEMA["$defs"]["calibration"]
    shared = project(ROUTE, [Trace(CODEX)], NOW)["calibration"]
    proof = Exclusivity(CODEX, NOW, NOW + 1, "actor-1", "proof-1").describe()
    private = shared | {"shared_subscription": False}
    _check(shared, spec)
    _check(private | {"exclusivity": proof}, spec)
    for invalid in (private, shared | {"exclusivity": proof}, shared | {"raw": True}):
        with pytest.raises(AssertionError):
            _check(invalid, spec)


@pytest.mark.parametrize("state,tokens", [
    ("no_samples", ()), ("insufficient_tasks", (1, 2)), ("shared_unattributed", (1, 2, 3)),
    ("no_anchor", (1, 2, 3)), ("anchor_mismatch", (1, 2, 3)), ("zero_observed", (0, 0, 0)),
    ("manual_estimate", (1, 2, 3)),
])
def test_calibration_state_constrains_sample_size_statistics_and_attribution(state, tokens):
    batch = Batch(CODEX, NOW - 60, NOW, tokens, 0, 0)
    proof = Exclusivity(CODEX, batch.since, NOW + 1, "actor-1", "proof-1")
    anchor = Anchor(CODEX, "primary", 1000, NOW if state == "anchor_mismatch" else NOW + 1)
    view = project(ROUTE, [Trace(CODEX)], NOW, batch=batch, anchor=None if state == "no_anchor" else anchor,
                   exclusivity=None if state == "shared_unattributed" else proof)
    sample = view["calibration"]
    assert sample["state"] == state
    _check(view)
    stats = ("mean_tokens", "p90_tokens", "mean_operation_seconds_per_task")
    if state == "no_samples":
        changes = [{"tasks": 5}, *({field: 0} for field in stats)]
    else:
        changes = [{field: None} for field in ("since", "through", *stats)]
        changes.extend([{"tasks": 0}, {"tasks": 10}] if state == "insufficient_tasks" else [{"tasks": 2}])
    if state == "zero_observed":
        changes.extend([{"mean_tokens": 1}, {"p90_tokens": 1}])
    if state == "manual_estimate":
        changes.append({"mean_tokens": 0})
    for change in changes:
        with pytest.raises(AssertionError):
            _check(view | {"calibration": sample | change})
    if len(tokens) >= 3:
        if state == "shared_unattributed":
            invalid = sample | {"shared_subscription": False, "exclusivity": proof.describe()}
            version = "quota-signals/2"
        else:
            invalid = {k: v for k, v in sample.items() if k != "exclusivity"} | {"shared_subscription": True}
            version = "quota-signals/1"
        with pytest.raises(AssertionError):
            _check(view | {"schema": version, "calibration": invalid})


@pytest.mark.parametrize("mapping", ["unmapped", "unconfirmed", "conflict"])
@pytest.mark.parametrize("field", ["pool_id", "generation", "windows", "expected_slots", "advice", "calibration"])
def test_unmatched_projections_cannot_publish_pool_facts(mapping, field):
    empty = project(ROUTE, [], NOW) | {"mapping": mapping}
    _check(empty)
    valid = project(ROUTE, [_trace(40, 45, 50)], NOW)
    with pytest.raises(AssertionError):
        _check(empty | {field: valid[field]})


def test_partial_slot_coverage_can_preserve_risk_but_cannot_assert_sustainable_pacing():
    partial = replace(CODEX, slots=("primary", "secondary"))
    for trace, advice in ((_trace(40, 45, 50, binding=partial), "critical"),
                          (_trace(10, binding=partial), "unknown"),
                          (_trace(10, binding=partial, blocked=True), "native_block")):
        report = project(ROUTE, [trace], NOW)
        assert report["advice"] == advice and len(report["windows"]) == 1
        _check(report)
        with pytest.raises(AssertionError):
            _check(report | {"advice": "behind"})
    valid = project(ROUTE, [_trace(10)], NOW)
    row, = valid["windows"]
    second = row | {"slot": "secondary"}
    both = valid | {"expected_slots": ["secondary", "primary"], "windows": [row, second]}
    _check(both)
    for invalid in ({"windows": [row, row | {"observed_at": NOW - 1}]}, {"windows": [second]},
                    {"expected_slots": []}, {"expected_slots": ["primary", "primary"]},
                    {"expected_slots": ["primary", "7d"], "advice": "unknown"},
                    {"pool_id": None}, {"generation": None}, {"calibration": None}):
        with pytest.raises(AssertionError):
            _check(valid | invalid)


@pytest.mark.parametrize("tasks,excluded,full", [
    (0, 0, False), (0, 255, False), (0, 256, True), (1, 255, True), (123, 132, False), (123, 133, True),
    (255, 1, True), (256, 0, True),
])
def test_sample_capacity_uses_the_sum_of_accepted_and_excluded_tasks(tasks, excluded, full):
    batch = Batch(CODEX, NOW - 60, NOW, (10,) * tasks, 0, excluded)
    report = project(ROUTE, [Trace(CODEX)], NOW, batch=batch)
    sample = report["calibration"]
    assert sample["sample_at_capacity"] is full
    _check(report)
    with pytest.raises(AssertionError):
        _check(report | {"calibration": sample | {"sample_at_capacity": not full}})
    for at_capacity in (True, False):
        with pytest.raises(AssertionError):
            _check(report | {"calibration": sample | {"tasks": 128, "excluded": 129,
                                                       "sample_at_capacity": at_capacity}})


@pytest.mark.parametrize("change", [
    {"remaining_percent": None}, {"burn_pp_per_hour": None}, {"burn_pp_per_hour": 0},
    {"estimated_exhaustion_at": None}, {"will_exhaust_before_reset": None}, {"rate_status": "outside_horizon"},
    {"rate_status": "flat"}, {"rate_status": "gap"}, {"rate_status": "below_resolution"},
])
def test_estimates_require_coherent_observed_rates_and_exhaustion_fields(change):
    report = project(ROUTE, [_trace(40, 45, 50)], NOW)
    row, = report["windows"]
    with pytest.raises(AssertionError):
        _check(report | {"windows": [row | change]})


@pytest.mark.parametrize("reason", ["expired", "stale", "clock_reversed", "conflict", "before_start", "no_remaining"])
def test_invalidated_balance_and_derived_signals_are_unknown_together(reason):
    report = project(ROUTE, [_trace(10)], NOW + 300)
    row = report["windows"][0] | {"rate_status": reason}
    _check(report | {"windows": [row]})
    for field, value in (("remaining_percent", 0), ("burn_pp_per_hour", 0), ("estimated_exhaustion_at", NOW),
                         ("will_exhaust_before_reset", False)):
        with pytest.raises(AssertionError):
            _check(report | {"windows": [row | {field: value}]})


def test_flat_rates_expired_forecasts_and_unmeasured_speed_keep_distinct_nulls():
    for trace, offset, status, burn in ((_trace(10, 10, 10), 0, "flat", 0),
                                        (_trace(90, 94, 99), 70, "outside_horizon", 54),
                                        (_trace(11), 0, "insufficient_samples", None)):
        report = project(ROUTE, [trace], NOW + offset)
        row, = report["windows"]
        assert row["rate_status"] == status and row["burn_pp_per_hour"] == burn
        assert row["estimated_exhaustion_at"] is row["will_exhaust_before_reset"] is None
        _check(report)
        for change in ({"burn_pp_per_hour": None if burn is not None else 0},
                       {"will_exhaust_before_reset": False}, {"estimated_exhaustion_at": NOW + 1}):
            with pytest.raises(AssertionError):
                _check(report | {"windows": [row | change]})


@pytest.mark.parametrize("status", ["rolling", "not_started", "unknown", "no_reset", "no_duration"])
def test_windows_without_fixed_timing_cannot_claim_progress_or_pace(status):
    spec = SCHEMA["$defs"]["window"]
    row = project(ROUTE, [_trace(10)], NOW)["windows"][0] | {
        "rate_status": status, "elapsed_percent": None, "pace_ratio": None, "pace_state": "unknown",
    }
    _check(row, spec)
    _check(row | {"remaining_percent": 0, "pace_state": "critical"}, spec)
    for change in ({"elapsed_percent": 50}, {"pace_ratio": 0}, {"pace_state": "behind"},
                   {"pace_state": "ahead"}, {"pace_state": "on_pace"}):
        with pytest.raises(AssertionError):
            _check(row | change, spec)


def test_below_resolution_requires_a_full_fixed_window_sample():
    view = project(ROUTE, [_trace(10, 10.25, 10.5)], NOW)
    row, = view["windows"]
    assert row["rate_status"] == "below_resolution"
    _check(view)
    for change in ({"remaining_percent": None, "pace_state": "unknown", "elapsed_percent": None, "pace_ratio": None},
                   {"reset_state": "rolling"}, {"resets_at": None}, {"duration_minutes": None},
                   {"sample_count": 2}, {"sample_span_seconds": 599}):
        with pytest.raises(AssertionError):
            _check(row | change, SCHEMA["$defs"]["window"])


def test_critical_pace_is_equivalent_to_zero_balance_or_early_exhaustion():
    spec = SCHEMA["$defs"]["window"]
    for trace, critical in ((_trace(100), True), (_trace(40, 45, 50), True),
                            (_trace(10), False), (_trace(10, 11, 12), False)):
        row, = project(ROUTE, [trace], NOW)["windows"]
        assert (row["pace_state"] == "critical") is critical
        _check(row, spec)
        with pytest.raises(AssertionError):
            _check(row | {"pace_state": "on_pace" if critical else "critical"}, spec)


@pytest.mark.parametrize("used,advice", [
    ((10, 20), "behind"), ((10, 50), "on_pace"), ((50, 70), "ahead"), ((70, 10), "ahead"),
])
def test_advice_is_the_tightest_observed_pace_across_windows(used, advice):
    binding = replace(CODEX, slots=("primary", "secondary"))
    limits = {slot: {"usedPercent": amount, "windowDurationMins": 300, "resetsAt": NOW + 9000}
              for slot, amount in zip(binding.slots, used)}
    trace = Trace(binding).update({"rateLimits": limits}, status=0, observed_at=NOW)
    view = project(ROUTE, [trace], NOW)
    assert view["advice"] == advice
    _check(view)
    for row, amount in zip(view["windows"], used):
        assert row["elapsed_percent"] == 50 and row["pace_ratio"] == amount / 50
    for wrong in {"ahead", "on_pace", "behind"} - {advice}:
        with pytest.raises(AssertionError):
            _check(view | {"advice": wrong})


def test_no_samples_requires_both_batch_bounds_or_no_batch_accounting():
    empty = project(ROUTE, [Trace(CODEX)], NOW)
    sample = empty["calibration"]
    _check(empty)
    for excluded in (0, 1, 256):
        batch = Batch(CODEX, NOW - 60, NOW, (), 0, excluded)
        view = project(ROUTE, [Trace(CODEX)], NOW, batch=batch)
        assert view["calibration"]["since"] < view["calibration"]["through"] <= view["as_of"]
        _check(view)
    for change in ({"since": NOW - 60}, {"through": NOW}, {"excluded": 1},
                   {"excluded": 256, "sample_at_capacity": True}):
        with pytest.raises(AssertionError):
            _check(empty | {"calibration": sample | change})


def test_sample_count_tables_cover_every_integer_boundary():
    # Draft 2020-12 has no sibling arithmetic. Verify the portable finite expansion itself.
    rule = SCHEMA["$defs"]["sampleCounts"]
    assert rule["if"] == {"properties": {"sample_at_capacity": {"const": True}}}
    for branch, bound, op in (("then", 256, "const"), ("else", 255, "maximum")):
        assert rule[branch] == {"anyOf": [
            {"properties": {"tasks": {"const": n}, "excluded": {op: bound - n}}} for n in range(bound + 1)
        ]}


def test_every_advertised_slot_is_unique_and_limited_to_the_expected_set():
    from tools.quota_signals.pools import SLOTS

    example = project(ROUTE, [_trace(10)], NOW)
    for provider, slots in SLOTS.items():
        for slot in slots:
            row = example["windows"][0] | {"slot": slot}
            view = example | {"provider": provider, "expected_slots": [slot], "windows": [row]}
            _check(view)
            for changed in ({"windows": []}, {"windows": [row, row | {"sample_count": 2}]},
                            {"expected_slots": [next(s for s in slots if s != slot)]}):
                with pytest.raises(AssertionError):
                    _check(view | changed)


def test_the_contract_checker_accounts_for_every_validation_keyword():
    def inspect(spec):
        if type(spec) is bool:
            return
        annotations = {"$schema", "$comment", "title", "description"}
        supported = {"$ref", "const", "enum", "type", "required", "additionalProperties", "minimum", "maximum",
                     "exclusiveMinimum", "pattern", "uniqueItems", "minItems", "maxItems", "minContains", "maxContains"}
        mappings = {"$defs", "properties"}
        alternatives = {"allOf", "anyOf"}
        children = {"if", "then", "else", "not", "items", "contains"}
        assert spec.keys() <= annotations | supported | mappings | alternatives | children
        for key in spec.keys() & mappings:
            for child in spec[key].values():
                inspect(child)
        for key in spec.keys() & alternatives:
            for child in spec[key]:
                inspect(child)
        for key in spec.keys() & children:
            inspect(spec[key])

    inspect(SCHEMA)


def test_record_definitions_remain_closed_and_keep_explicit_field_bounds():
    # Conditional fragments can omit a type or a bound. Complete record definitions cannot.
    assert SCHEMA["properties"]["requires_live_admission"]["const"] is True
    records = {name: SCHEMA["$defs"][name] for name in ("window", "calibration", "exclusivity")}
    records["projection"] = SCHEMA
    for name, record in records.items():
        assert record["additionalProperties"] is False
        assert record["type"] == (["object", "null"] if name == "calibration" else "object")
        optional = {"exclusivity"} if name == "calibration" else set()
        assert set(record["required"]) == record["properties"].keys() - optional
        assert optional <= record["properties"].keys()
        for field in record["properties"].values():
            if "$ref" in field:
                assert field["$ref"] in ("#/$defs/calibration", "#/$defs/exclusivity")
            elif "enum" in field:
                assert field["enum"] and all(v is None or type(v) is str for v in field["enum"])
            elif "const" in field:
                assert field["const"] is True
            else:
                kinds = field["type"] if isinstance(field["type"], list) else [field["type"]]
                assert kinds and set(kinds) <= {"integer", "number", "array", "string", "boolean", "null"}
                if "array" in kinds:
                    assert "items" in field and field["maxItems"] == 4
                if "string" in kinds:
                    assert field["pattern"].startswith("^") and field["pattern"].endswith("$")
                if set(kinds) & {"integer", "number"}:
                    assert "minimum" in field
