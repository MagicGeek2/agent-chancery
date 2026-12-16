import tomllib

import pytest

from chancery.policy.combinations import Combination


def test_shorthand_and_inline_table_compare_the_same_fields():
    parsed = tomllib.loads('allow = [{provider="codex", model="review-model", effort="high"}]')
    combination = Combination.parse(parsed["allow"][0])
    assert combination == Combination.parse("codex/review-model/high")
    assert combination.matches("codex", "review-model", "high")
    assert not combination.matches("agy", "review-model", "high")
    assert not combination.matches("codex", "review-model", "High")
    assert not combination.matches("codex", "review-model", None)


def test_inline_table_keeps_identifier_text_and_matches_the_canonical_model():
    parsed = tomllib.loads(
        '''allow = [{provider="kimi", model="kimi-code/k3", effort="max"},
                    {provider="dsh", model='["native-route","native-model"]'}]'''
    )
    kimi, dsh = map(Combination.parse, parsed["allow"])
    assert (kimi.model, dsh.model) == ("kimi-code/k3", '["native-route","native-model"]')
    assert kimi.matches("kimi", "kimi-code/k3", "max")
    # v0.4.0 (Q2): wire encodings and canonical IDs name the same model.
    assert kimi.matches("kimi", "k3", "max")
    assert not kimi.matches("kimi", "kimi-code/k3.1-pro", "max")
    assert not kimi.matches("kimi", "k3*", "max")
    assert dsh.matches("dsh", '["native-route","native-model"]', "low")
    assert dsh.matches("dsh", '["native-route", "native-model"]', "low")
    assert dsh.matches("dsh", "native-model", "low")
    assert not dsh.matches("dsh", '["native-route","other-model"]', "low")
    assert not dsh.matches("dsh", '["native-route","native-model"', "low")


def test_omitted_fields_match_a_range_without_combining_distinct_values():
    assert Combination.parse("agy").matches("agy", "family", "medium")
    assert Combination.parse("codex/model").matches("codex", "model", "max")
    rule = Combination.parse({"provider": "kimi", "effort": "max"})
    assert rule.matches("kimi", "kimi-code/k3", "max")
    assert not rule.matches("kimi", "kimi-code/k3", "high")


def test_could_match_uses_canonical_identity_none_fields_provider_and_no_glob():
    rule = Combination.parse({"provider": "dsh", "model": '["deepseek-account","deepseek-flash"]', "effort": "high"})
    assert rule.could_match(model="deepseek-flash")
    assert rule.could_match(model="deepseek-flash", effort="high", service_tier=None)
    assert rule.could_match(provider="dsh", model="deepseek-flash")
    assert not rule.could_match(provider="kimi", model="deepseek-flash")
    assert not rule.could_match(model="deepseek-v4-pro")
    assert not rule.could_match(model="deepseek-*")
    assert not rule.could_match(model="deepseek-flash", effort="max")
    assert rule.could_match(model=None, effort=None, service_tier="priority")
    tiered = Combination.parse({"provider": "codex", "service_tier": "standard"})
    assert tiered.could_match(model=None) and tiered.could_match(model="model-a", service_tier="standard")
    assert not tiered.could_match(model="model-a", service_tier="priority")
    assert not tiered.could_match(provider="dsh", model="model-a", service_tier="standard")
    kimi = Combination.parse({"provider": "kimi", "model": "kimi-code/k3.1-pro"})
    assert kimi.could_match(model="k3.1-pro") and not kimi.could_match(model="k3.1-pro-highspeed")
    assert kimi.could_match(model=None) and not kimi.could_match(model="k3.1-pro*")


def test_service_tier_is_an_exact_optional_codex_rule_field():
    rule = Combination.parse({"provider": "codex", "service_tier": "standard"})
    assert rule.matches("codex", None, None, "standard")
    assert not rule.matches("codex", None, None, None)
    assert not rule.matches("codex", None, None, "Standard")
    assert not rule.matches("codex", None, None, "priority")
    assert Combination.parse("codex").matches("codex", None, None, "priority")

@pytest.mark.parametrize("value", [
    "",
    "agy//high",
    "agy/model/",
    "kimi/kimi-code/k3/high",
    "codex/model/high/standard",
    {"provider": "claude"},
    {"provider": "agy", "effort": " "},
    {"provider": "dsh", "model": []},
    {"provider": "agy", "reasoning_effort": "high"},
    {"provider": "codex", "service_tier": ""},
    {"provider": "kimi", "service_tier": "standard"},
    {"provider": "dsh", "service_tier": "priority"},
    {"provider": "agy", "service_tier": "standard"},
    {"model": "m"},
    ["agy", "m", "high"],
])
def test_malformed_combination_is_rejected(value):
    with pytest.raises(ValueError):
        Combination.parse(value)


@pytest.mark.parametrize("revoked_route", ("origin", "operation", "current"))
def test_saved_operation_permissions_require_all_the_bound_routes(revoked_route):
    from chancery.common import ToolError
    from chancery.policy.config import parse_policy
    from chancery.policy.selection import RouteBinding, check_saved_selection

    policy = '''schema=1
[permissions.agy]
allowed=["native","auto-approve"]
default="native"
'''
    for route in ("origin", "operation", "current"):
        allowed = '["native"]' if route == revoked_route else '["native","auto-approve"]'
        policy += f'[routes.{route}.permissions.agy]\nallowed={allowed}\ndefault="native"\n'
    document = parse_policy(policy.encode())
    binding = RouteBinding(route_id="current")
    original = {"model": "gemini-4-neon", "reasoning_effort": "low"}
    check_saved_selection(document, "agy", binding, original, "native",
                          origin_route_id="origin", operation_route_id="operation")
    with pytest.raises(ToolError) as error:
        check_saved_selection(document, "agy", binding, original, "auto-approve",
                              origin_route_id="origin", operation_route_id="operation")
    assert error.value.code == "permission_not_allowed"
    assert error.value.details["allowed_permissions"] == ["native"]


@pytest.mark.parametrize(("dimension", "withdrawn"), (("effort", "high"), ("service_tier", "priority")))
def test_saved_codex_combination_cannot_change_to_an_allowed_dimension(dimension, withdrawn):
    from chancery.common import ToolError
    from chancery.policy.config import parse_policy
    from chancery.policy.selection import RouteBinding, check_saved_selection

    policy = parse_policy(b'''schema=1
[delegation]
allow=[{provider="codex",model="review",effort="low",service_tier="standard"}]
''')
    resolved = {"model": "review", "reasoning_effort": "low", "service_tier": "standard"}
    check_saved_selection(policy, "codex", RouteBinding(), resolved, "native/native")
    field = "reasoning_effort" if dimension == "effort" else dimension
    with pytest.raises(ToolError) as error:
        check_saved_selection(policy, "codex", RouteBinding(), {**resolved, field: withdrawn}, "native/native")
    assert error.value.code == "delegation_not_allowed"
