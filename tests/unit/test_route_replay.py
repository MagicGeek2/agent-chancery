"""Replay decisions preserve hard admission rules before applying any preferences."""

from copy import deepcopy
from dataclasses import replace
from itertools import permutations
import json

import pytest

from chancery.api.identity import CallerIdentity
from chancery.policy.config import parse_policy
from chancery.policy.overrides import restrict
from chancery.policy.presentation import policy_report
from chancery.policy.selection import RouteBinding
from chancery.policy.store import PolicySnapshot
from tools.route_advisor.evidence import Lineage, Observation, RouteKey
from tools.route_advisor.replay import advise


NOW = "2026-04-05T01:00:00Z"


def _rule(idx, kind, provider, **fields):
    return {"kind": kind, "provider": provider, "id": f"{idx:032x}", "status": "active", "created_at": NOW,
            "expires_at": "2026-04-05T02:00:00Z", "remaining_seconds": 3600, **fields}


def _capture(source="", *, rules=(), providers=("kimi", "dsh", "codex", "agy")):
    original = parse_policy(("schema=1\n" + source).encode())
    snapshot = PolicySnapshot(original, "revision", NOW, "policy_edit")
    policy = restrict(original, rules)
    summary = policy_report(replace(snapshot, document=policy, overrides=rules), binding=RouteBinding("r"),
                            view="summary")
    pools = policy.concurrency.providers if policy.concurrency else {}
    slots = {"limit": policy.max_active, "available": policy.max_active, "active": 0, "open": 0,
             "max_open": policy.concurrency.max_open if policy.concurrency else None, "providers": {}}
    delegates = {"scope": "current_connection", "inventory_present": True, "active_overrides": deepcopy(list(rules)),
                 "rows": [], "excluded": [{"provider": "claude", "reason": "caller_only"}]}
    for name in providers:
        rule = pools.get(name)
        limit, burst = (rule.max_active, rule.first_session_burst) if rule else (None, 0)
        slots["providers"][name] = {"active": 0, "limit": limit, "regular_available": limit, "burst": burst,
                                    "burst_available": burst, "eligible_now": limit != 0, "blocked_by": []}
        delegates["rows"].append({"provider": name, "basis": "default_dispatch", "limitations": ["auth_unknown"]})
    if policy.concurrency:
        concurrency = delegates["concurrency"] = deepcopy(slots)
        for row in delegates["rows"]:
            pool = row["capacity"] = concurrency["providers"][row["provider"]]
            pool.update(caller_active=0, caller_granularity="session")
    control = {"state_root_id": "root", "route_id": "r", "as_of": NOW, "policy": summary, "slots": slots}
    return dict(snapshot=snapshot, control=control, delegates=delegates, caller=CallerIdentity("claude", "handshake"),
                lineage=Lineage(("claude",), 1), scenario="proof")


def _reasons(report, field="excluded"):
    return {row["provider"]: row["reason"] for row in report[field]}


def test_roles_exact_preferences_stable_ties_and_no_mutation_or_private_details():
    inputs = _capture("""
[[delegation.roles]]
scenario="proof"
prefer=[{provider="dsh", model="vendor/model", effort="high"}, "kimi"]
note="private text"
[[delegation.roles]]
scenario="other"
prefer=["agy"]
[defaults.dsh]
model="vendor/model"
effort="high"
[delegation.posture.kimi]
tier="workhorse"
""")
    inputs["control"]["tasks"] = [{"instruction": "private text"}]
    inputs["delegates"]["rows"][0]["work_scope"] = "private text"
    original = deepcopy(inputs)
    report = advise(**inputs)
    assert report["requires_live_admission"] and report["connection_pairing"] == "supplied_by_caller"
    assert inputs == original and "private text" not in json.dumps(report, allow_nan=False)
    assert [(row["provider"], row["score"]) for row in report["ranked"]] == [
        ("dsh", 24), ("kimi", 22), ("agy", 0), ("codex", 0)]
    assert report["ranked"][-1]["nested_delegation_suggestion"] == "deny"
    for row in report["ranked"]:
        assert row["remaining_hops"] == 0 and row["score"] == sum(v["points"] for v in row["factors"].values())
    for order in permutations(inputs["delegates"]["rows"]):
        inputs["delegates"]["rows"] = list(order)
        assert advise(**inputs) == report


def test_temporary_rules_apply_together_and_do_not_outlive_the_capture():
    rules = (_rule(1, "deny", "kimi", model="m"), _rule(2, "posture", "dsh", tier="conserve"),
             _rule(3, "concurrency_cap", "agy", max_active=0))
    inputs = _capture('[defaults.kimi]\nmodel="m"', rules=rules)
    claims = inputs["delegates"]["active_overrides"]
    claims.reverse()
    claims[0]["remaining_seconds"] -= 1
    report = advise(**inputs)
    assert _reasons(report) == {"kimi": "delegation_denied", "agy": "capacity_reached", "claude": "caller_only"}
    assert [row["score"] for row in report["ranked"]] == [0, -12]
    assert [row["id"] for row in report["active_overrides"]] == [rule["id"] for rule in rules]
    inputs["control"]["as_of"] = rules[0]["expires_at"]
    with pytest.raises(ValueError, match="capture time"):
        advise(**inputs)
    claims.clear()
    inputs["control"]["policy"].pop("active_overrides")
    inputs["delegates"].pop("concurrency")
    for row in inputs["delegates"]["rows"]:
        row.pop("capacity")
    inputs["control"]["slots"] = _capture()["control"]["slots"]
    assert [row["score"] for row in advise(**inputs)["ranked"]] == [0] * 4


@pytest.mark.parametrize("fault", [
    "absent", "different", "duplicate", "invalid_kind", "extra_field", "wrong_status", "future", "negative_limit",
])
def test_inconsistent_or_illegal_overrides_stop_replay(fault):
    inputs = _capture(rules=(_rule(1, "concurrency_cap", "kimi", max_active=1),))
    claims = inputs["delegates"]["active_overrides"]
    if fault == "absent":
        claims.clear()
    elif fault == "duplicate":
        claims.extend(deepcopy(claims))
    else:
        claims[0].update({"different": {"max_active": 0}, "invalid_kind": {"kind": "allow"}, "extra_field": {"v": 1},
                          "wrong_status": {"status": "revoked"}, "future": {"created_at": "2026-04-05T01:00:00.000001Z"},
                          "negative_limit": {"max_active": -1}}[fault])
    with pytest.raises(ValueError):
        advise(**inputs)


@pytest.mark.parametrize("field,value", [("state_root_id", "another"), ("route_id", "other"),
                                         ("scope", "foreign"), ("policy_revision", "old"), ("rows", None)])
def test_cross_capture_and_malformed_inputs_are_rejected(field, value):
    inputs = _capture()
    inputs["delegates"][field] = value
    with pytest.raises(ValueError):
        advise(**inputs)


def test_mixed_revisions_duplicate_provider_and_foreign_registration_are_rejected():
    inputs = _capture()
    for replacement in ({"revision": "old"}, {"overrides": ({"kind": "deny"},)}):
        with pytest.raises(ValueError, match="permanent snapshot"):
            advise(**(inputs | {"snapshot": replace(inputs["snapshot"], **replacement)}))
    with pytest.raises(ValueError, match="registration"):
        advise(**inputs, binding=RouteBinding("wrong"))
    inputs["delegates"]["excluded"].append({"provider": "kimi", "reason": "same_family"})
    with pytest.raises(ValueError, match="one entry"):
        advise(**inputs)


def test_same_family_stale_row_and_cycle_cannot_be_rescued_by_origin_or_preference():
    inputs = _capture('[[delegation.roles]]\nscenario="proof"\nprefer=["codex", "agy"]')
    inputs.update(caller=CallerIdentity("codex", "handshake"), lineage=Lineage(("agy", "codex"), 2),
                  observations=[Observation(RouteKey("codex", "r", None), "catalog", "label", account_scope="other")])
    inputs["delegates"]["rows"][0]["basis"] = "needs_verification"
    inputs["delegates"]["rows"][1]["limitations"].append("native_observation_expired")
    report = advise(**inputs)
    assert not report["ranked"] and _reasons(report)["codex"] == "same_provider_delegation"
    assert _reasons(report)["agy"] == "delegation_cycle"
    assert _reasons(report, "verify") == {"dsh": "unverified_inventory", "kimi": "needs_verification"}


def test_default_selection_risk_permission_restriction_and_missing_occupation_are_not_ranked():
    inputs = _capture('[delegation]\ndeny=[{provider="codex", service_tier="fast"}, "dsh/m", "agy"]')
    inputs["control"]["slots"]["providers"].pop("kimi")
    report = advise(**inputs)
    assert not report["ranked"] and _reasons(report)["agy"] == "delegation_denied"
    assert _reasons(report, "verify") == {"codex": "delegation_unresolved", "dsh": "delegation_unresolved",
                                          "kimi": "missing_capacity"}
    inputs = _capture(providers=["codex"])
    inputs["control"]["policy"]["permissions"]["codex"]["effective"]["allowed"] = []
    assert _reasons(advise(**inputs), "verify") == {"codex": "inconsistent_permissions"}


def test_only_fresh_and_selectable_catalog_choices_can_supply_explicit_settings():
    inputs = _capture('[delegation]\nallow=[{provider="codex", model="m", effort="high", service_tier="fast"}]',
                      providers=["codex"])
    key = RouteKey("codex", "r", "m", "high", "fast")
    inputs["observations"] = [Observation(key, "catalog", "origin-record", model_origin="vendor")]
    row, = inputs["delegates"]["rows"]
    args = {"provider": "codex", "model": "m", "reasoning_effort": "high"}
    combo = {"selectable": True, "availability": "available", "dispatch": args, "evidence": {"observed_at": NOW}}
    row.update(basis="explicit_dispatch", combination=combo, default_reason="model_configuration_unknown")
    candidate, = advise(**inputs)["ranked"]
    assert candidate["route"]["model"]["level"] == "catalog" and candidate["route"]["service_tier"] == "fast"
    assert candidate["route"]["model_origin"]["value"] == "vendor"
    for change in ({"selectable": False}, {"availability": "unverified"}, {"availability": "stale"},
                   {"dispatch": args | {"provider": "dsh"}}, {"dispatch": args | {"service_tier": "fast"}},
                   {"evidence": {"observed_at": "2026-04-04T00:59:59Z"}}, {"evidence": {"observed_at": "bad"}}):
        row["combination"] = combo | change
        result = advise(**inputs)
        assert not result["ranked"] and result["verify"][0]["provider"] == "codex"
    row["combination"] = combo | {"dispatch": args | {"model": "unknown-choice"}}
    assert _reasons(advise(**inputs))["codex"] == "delegation_not_allowed"


def _occupied(*, rules=()):
    inputs = _capture("""
[delegation]
max_active=3
[delegation.concurrency]
max_open=4
[delegation.concurrency.providers.kimi]
max_active=1
first_session_burst=1
""", rules=rules, providers=["kimi"])
    control, delegates = inputs["control"]["slots"], inputs["delegates"]["concurrency"]
    for view in (control, delegates):
        view.update(open=1, active=1, available=2)
        view["providers"]["kimi"].update(active=1, regular_available=0)
    control["providers"]["kimi"].update(eligible_now=False, blocked_by=["provider_execution"])
    return inputs


def test_only_callers_confirmed_eligible_can_use_burst_and_caps_do_not_allow_burst():
    inputs = _occupied()
    candidate, = advise(**inputs)["ranked"]
    assert candidate["factors"]["slots"] == {"reason": "caller_burst", "points": -10, "extra_slots": 1}
    current = inputs["delegates"]["rows"][0]["capacity"]
    current.update(caller_active=1)
    assert _reasons(advise(**inputs), "verify") == {"kimi": "unverified_burst"}
    current.update(eligible_now=False, blocked_by=["provider_execution"])
    assert _reasons(advise(**inputs))["kimi"] == "capacity_reached"
    capped = _occupied(rules=(_rule(1, "concurrency_cap", "kimi", max_active=1),))
    assert _reasons(advise(**capped))["kimi"] == "capacity_reached"


def test_global_open_and_execution_limits_each_apply_even_when_a_caller_has_burst():
    for change in ({"open": 4}, {"open": 3, "active": 3, "available": 0}):
        inputs = _occupied()
        inputs["control"]["slots"].update(change)
        assert _reasons(advise(**inputs))["kimi"] == "capacity_reached"
    inputs = _occupied()
    inputs["delegates"]["concurrency"]["open"] = 2
    assert _reasons(advise(**inputs), "verify") == {"kimi": "inconsistent_capacity"}
    assert not advise(**_capture("[delegation]\nmax_active=0"))["ranked"]
    last = advise(**_capture("[delegation]\nmax_active=1"))
    assert [row["score"] for row in last["ranked"]] == [-3] * 4


@pytest.mark.parametrize("value", [None, False, -1, [], "invalid object"])
def test_malformed_inputs_cannot_silently_replace_permission_or_burst_evidence(value):
    inputs = _capture()
    for field in ("control", "delegates"):
        with pytest.raises(ValueError, match="JSON objects"):
            advise(**(inputs | {field: value}))
    permissions = inputs["control"]["policy"]["permissions"]
    permissions["dsh"]["effective"] = value
    permissions["kimi"] = value
    report = advise(**inputs)
    assert [item["provider"] for item in report["ranked"]] == ["agy", "codex"]
    assert _reasons(report, "verify") == {"dsh": "inconsistent_permissions", "kimi": "inconsistent_permissions"}
    inputs["control"]["policy"]["permissions"] = value
    assert not advise(**inputs)["ranked"]
    inputs = _occupied()
    inputs["delegates"]["rows"][0]["capacity"]["caller_active"] = value
    assert not advise(**inputs)["ranked"]


def test_registration_route_cannot_be_a_container():
    inputs = _capture()
    inputs["control"]["route_id"] = {}
    with pytest.raises(ValueError, match="registration"):
        advise(**inputs)
