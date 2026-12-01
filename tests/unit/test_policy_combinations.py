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


def test_inline_table_keeps_a_native_identifier_opaque():
    parsed = tomllib.loads(
        '''allow = [{provider="kimi", model="kimi-code/k3", effort="max"},
                    {provider="dsh", model='["native-route","native-model"]'}]'''
    )
    kimi, dsh = map(Combination.parse, parsed["allow"])
    assert kimi.matches("kimi", "kimi-code/k3", "max")
    assert not kimi.matches("kimi", "k3", "max")
    assert dsh.matches("dsh", '["native-route","native-model"]', "low")
    assert not dsh.matches("dsh", '["native-route", "native-model"]', "low")


def test_omitted_fields_match_a_range_without_combining_distinct_values():
    assert Combination.parse("agy").matches("agy", "family", "medium")
    assert Combination.parse("codex/model").matches("codex", "model", "max")
    rule = Combination.parse({"provider": "kimi", "effort": "max"})
    assert rule.matches("kimi", "kimi-code/k3", "max")
    assert not rule.matches("kimi", "kimi-code/k3", "high")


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
