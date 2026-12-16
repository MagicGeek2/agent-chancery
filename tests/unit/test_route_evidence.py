"""Offline route evidence and recursive delegation boundaries."""

from dataclasses import replace
from itertools import permutations

import pytest

from chancery.api.identity import CallerIdentity
from chancery.common import ToolError
from chancery.feedback.identifiers import configuration_identifier
from tools.route_advisor.evidence import Lineage, Observation, RouteKey, describe_route


def caller(name):
    return CallerIdentity(name, "handshake")


def test_unknowns_survive_old_rows_and_no_origin_is_inferred_from_model_spelling():
    legacy = describe_route(RouteKey.from_record({"provider": "agy"}))
    assert legacy["provider"] == legacy["harness"]["value"] == "agy"
    for key in ("model", "route", "model_origin", "account_scope"):
        assert legacy[key] == {"level": "unknown", "value": None}
    key = RouteKey.from_record({"provider": "agy", "model": "vendor/foreign", "route_id": "r1",
                                "reasoning_effort": "unknown", "service_tier": "unknown"})
    report = describe_route(key, catalog_selection=True)
    assert report["model"] == {"value": "vendor/foreign", "level": "catalog"}
    assert report["model_origin"]["level"] == report["account_scope"]["level"] == "unknown"


def test_each_axis_uses_its_own_best_non_conflicting_evidence():
    key = RouteKey("agy", "r1", "vendor/model", "high")
    observations = [
        Observation(key, "declared", "manual", "origin-a", "pool-a"),
        Observation(key, "catalog", "menu", "origin-b"),
        Observation(key, "native_confirmed", "receipt", account_scope="pool-b"),
        Observation(key, "catalog", "mapping", "origin-b"),
    ]
    report = describe_route(key, observations)
    assert all(describe_route(key, order) == report for order in permutations(observations))
    assert report["model_origin"] == {"value": "origin-b", "level": "catalog", "conflict": False,
                                      "references": ["mapping", "menu"], "disagreement": True}
    assert report["account_scope"]["level"] == "native_confirmed"
    assert report["account_scope"]["value"] == "pool-b"
    conflict = describe_route(key, [*observations, Observation(key, "catalog", "other", "origin-c")])
    assert conflict["model_origin"]["conflict"] and conflict["model_origin"]["value"] is None
    assert conflict["model_origin"]["level"] == "unknown"
    assert conflict["account_scope"] == report["account_scope"]


@pytest.mark.parametrize("difference", [
    {"route_id": "r2"}, {"provider": "dsh"}, {"model": "m2"}, {"reasoning_effort": "low"},
    {"service_tier": "fast"},
])
def test_evidence_does_not_move_between_routes_or_settings(difference):
    key = RouteKey("codex", "r1", "m1", "high")
    fact = Observation(key, "native_confirmed", "turn-a", "vendor", "pool")
    report = describe_route(replace(key, **difference), [fact])
    assert report["account_scope"]["value"] is None and report["model_origin"]["value"] is None


def test_nested_lock_is_independent_of_model_and_account():
    path = Lineage(("claude",), 3)
    first = path.extend(caller("claude"), "agy")
    second = first.extend(caller("agy"), "dsh")
    assert second.remaining == 1 and path.remaining == 3
    with pytest.raises(ToolError) as same:
        first.extend(caller("agy"), "agy")
    assert same.value.code == "same_provider_delegation"
    with pytest.raises(ToolError) as cycle:
        second.extend(caller("dsh"), "agy")
    assert cycle.value.code == "delegation_cycle"
    for final in (second.extend(caller("dsh"), "codex"), path.extend(caller("claude"), "codex", deny_nested=True)):
        with pytest.raises(ToolError) as depth:
            final.extend(caller("codex"), "kimi")
        assert depth.value.code == "delegation_depth"
    with pytest.raises(ToolError) as conflict:
        path.extend(CallerIdentity.resolve("claude", {"name": "kimi-code"}), "codex")
    assert conflict.value.code == "caller_identity_conflict"
    with pytest.raises(ToolError) as unverified:
        path.extend(caller("kimi"), "dsh")
    assert unverified.value.code == "unverified_caller_chain"


@pytest.mark.parametrize(("path", "depth"), [
    ((), 1), (("unknown",), 1), (("claude", "agy", "claude"), 3), (("codex",), True), (("agy", "dsh"), 0),
])
def test_invalid_paths_fail_closed(path, depth):
    with pytest.raises(ValueError):
        Lineage(path, depth)


def test_route_labels_and_claims_have_to_be_scoped_and_opaque():
    key = RouteKey("agy", "r", "m")
    for value in ("account name", "private@example.invalid", "../folder", "unknown"):
        with pytest.raises(ValueError):
            Observation(key, "declared", "ref", account_scope=value)
    with pytest.raises(ValueError):
        Observation(replace(key, route_id=None), "native_confirmed", "turn", account_scope="pool")
    with pytest.raises(ValueError):
        Observation(replace(key, model=None), "catalog", "menu", model_origin="origin")
    with pytest.raises(ValueError):
        Observation(key, "inferred", "ref", "vendor")
    with pytest.raises(ValueError):
        RouteKey("dsh", "r", "model", service_tier="fast")
    with pytest.raises(ValueError):
        RouteKey("codex", "r", "private user input")


def test_caller_only_family_can_start_a_chain_but_cannot_appear_as_a_child():
    with pytest.raises(ValueError):
        Lineage(("kimi", "claude"), 1)
    path = Lineage(("claude",), 0)
    with pytest.raises(ToolError) as refused:
        path.extend(caller("claude"), "dsh")
    assert refused.value.code == "delegation_depth"


@pytest.mark.parametrize(("value", "field", "canonical"), [
    ("r" * 128, "route_id", "r" * 128), ("r" * 129, "route_id", None), (5, "model", None),
    ("vendor/model", "model", "vendor/model"), ("a//b", "model", None),
    ('["vendor/x","v2"]', "model", '["vendor/x","v2"]'),
    ('["vendor/x", "v2"]', "model", '["vendor/x","v2"]'),
    ('["vendor/x","v2"]', "route_id", None), ('["x",3]', "model", None),
    ('["x","v2","extra"]', "model", None), ('["vendor/x",".."]', "model", None),
    ('["bad"', "model", None), ("private text", "reasoning_effort", None),
])
def test_route_identifiers_require_the_exact_review_representation(value, field, canonical):
    assert configuration_identifier(value, field) == canonical
    fields = dict(provider="codex", route_id="review", model="m") | {field: value}
    if canonical == value:
        assert getattr(RouteKey(**fields), field) == value
    else:
        with pytest.raises(ValueError, match="Expected a non-sensitive route or selection identifier"):
            RouteKey(**fields)
