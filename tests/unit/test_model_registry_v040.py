"""v0.4.0 model identity: canonical and wire IDs, baseline facts, overrides and their consumers."""

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from chancery.agents.catalog import ModelCombination, NativeObservation, public_catalog
from chancery.agents.models import (
    KNOWN_ORIGINS, InvalidModelCatalog, ModelRegistry, canonical_model_id, context_window_tokens,
    is_wire_model_id, load_model_overrides, max_output_tokens, model_catalog_path, model_metadata, model_origin,
    models_match,
    native_model_matches, pricing_family, public_model_id, wire_model_id,
)
from chancery.agents.subject import candidate_subject, subject, turn_subject
from chancery.common import ToolError, utc_now
from chancery.native import Adapter, NativeError
from chancery.policy.combinations import Combination
from chancery.policy.config import parse_policy
from chancery.policy.selection import RouteBinding, resolve_selection
from chancery.usage.pricing import Pricing


FLASH = '["deepseek-account","deepseek-flash"]'
PRO = '["deepseek-account","deepseek-v4-pro"]'
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "native"


# --- canonical and wire identity -------------------------------------------------------------

@pytest.mark.parametrize(("raw", "canonical"), [
    (FLASH, "deepseek-flash"), (PRO, "deepseek-v4-pro"), ('["deepseek-account", "deepseek-flash"]', "deepseek-flash"),
    ("deepseek-flash", "deepseek-flash"), ("kimi-code/k3.1-pro", "k3.1-pro"),
    ("kimi-code/k3.1-pro-highspeed", "k3.1-pro-highspeed"), ("k3.1-pro-highspeed", "k3.1-pro-highspeed"),
    ('["deepseek-account","kimi-code/k3.1-pro"]', "k3.1-pro"), ("gpt-6.3-astra", "gpt-6.3-astra"),
    ("kimi-code/", "kimi-code/"),
    ('["a","b"', None), ('["a","b","c"]', None), ('["a"]', None), ("[]", None), ('["a",4]', None),
    ('["a",null]', None), ('{"a":"b"}', '{"a":"b"}'), ('["a",""]', None), ('["a"," b"]', None), ('["a","../b"]', None),
    ('["a","/etc/models"]', None), ('["a","b/c/d"]', None), (json.dumps(json.loads(FLASH), indent=2), None),
    ("model\nnext", None), ("x" * 257, None), ("", None), (None, None), (["deepseek-flash"], None),
])
def test_canonical_model_id_strips_only_safe_wire_encoding(raw, canonical):
    assert canonical_model_id(raw) == canonical
    assert canonical_model_id(raw, "dsh") == canonical


def test_models_match_is_exact_first_then_canonical_then_glob():
    assert models_match(FLASH, FLASH)  # A bracketed legacy ID is not a glob character class.
    assert models_match("deepseek-flash", FLASH) and models_match(FLASH, "deepseek-flash")
    assert models_match("k3.1-pro-highspeed", "kimi-code/k3.1-pro-highspeed", "kimi")
    assert models_match("deepseek-*", FLASH) and models_match("gpt-6.*-astra", "gpt-6.3-astra")
    assert not models_match("deepseek-*", FLASH, glob=False)
    assert not models_match("deepseek-flash", "deepseek-v4-flash")  # Metadata aliases are not identities.
    assert not models_match(FLASH, PRO) and not models_match(None, FLASH) and not models_match(FLASH, None)


def test_wire_model_id_uses_the_native_menu_and_fails_closed():
    menu = (FLASH, PRO)
    assert wire_model_id("dsh", "deepseek-flash", menu) == FLASH
    assert wire_model_id("dsh", FLASH, menu) == FLASH
    assert wire_model_id("dsh", "deepseek-v4-pro", menu) == PRO
    assert wire_model_id("dsh", "deepseek-v9", menu) == "deepseek-v9"
    ambiguous = (FLASH, '["other-account","deepseek-flash"]')
    assert wire_model_id("dsh", "deepseek-flash", ambiguous) == "deepseek-flash"
    assert wire_model_id("dsh", "deepseek-flash") == FLASH
    assert wire_model_id("dsh", "deepseek-v9") == '["deepseek-account","deepseek-v9"]'
    other = '["other-account","deepseek-flash"]'
    third = '["third-account","deepseek-flash"]'
    assert wire_model_id("dsh", third, (FLASH, other)) == third
    assert wire_model_id("dsh", other, (FLASH, other)) == other
    assert wire_model_id("kimi", "k3.1-pro-highspeed") == "kimi-code/k3.1-pro-highspeed"
    assert wire_model_id("kimi", "k3.1-pro", ("kimi-code/k3", "kimi-code/k3.1-pro")) == "kimi-code/k3.1-pro"
    assert wire_model_id("kimi", "kimi-for-coding") == "kimi-for-coding"
    assert wire_model_id("codex", "gpt-6.3-astra") == "gpt-6.3-astra"
    assert is_wire_model_id("dsh", FLASH) and is_wire_model_id("kimi", "kimi-code/k3")
    assert not is_wire_model_id("dsh", "deepseek-flash")
    assert native_model_matches("dsh", "deepseek-flash", menu) == (FLASH,)
    assert native_model_matches("dsh", FLASH, menu) == (FLASH,)
    assert native_model_matches("dsh", "deepseek-flash", ambiguous) == (
        FLASH, '["other-account","deepseek-flash"]')
    assert native_model_matches("dsh", third, (FLASH, other)) == ()


@pytest.mark.parametrize(("model", "origin"), [
    (FLASH, "deepseek"), (PRO, "deepseek"), ("deepseek-flash", "deepseek"), ("deepseek-v4-flash", "deepseek"),
    ("deepseek-v4.1-flash", "deepseek"), ("deepseek-v4.1-flash-1214", "deepseek"),
    ("deepseek-v4-flash-vision-exp", "deepseek"), ("deepseek-chat", "deepseek"), ("deepseek-reasoner", "deepseek"),
    ("claude-fable-5-2", "anthropic"), ("claude-haiku-5-5-medium", "anthropic"), ("claude-opus-5-5-high", "anthropic"),
    ("claude-sonnet-5-5-low", "anthropic"), ("claude-haiku-5-5-xhigh", None), ("claude-fable-5-20", None),
    ("grok-4.6", "xai"), ("gpt-6.3-astra", "openai"), ("gpt-6-luna", "openai"), ("gpt-4o", "openai"), ("o3", "openai"),
    ("gemini-4-carbon", "google"), ("gemini-4-neon-xhigh", "google"), ("gemini-4-carbon-xhigh", None),
    ("k3", "moonshot"), ("k3-256k", "moonshot"), ("kimi-code/k3.1-pro", "moonshot"),
    ("k3.1-pro-highspeed", "moonshot"), ("kimi-k2.5", "moonshot"), ("kimi-code/unknown", None),
    ('["deepseek-account","deepseek-local"]', None), ('["a","b"', None), (None, None),
])
def test_model_origin_accepts_canonical_and_wire_ids(model, origin):
    assert model_origin(model) == origin
    assert KNOWN_ORIGINS == {"openai", "anthropic", "google", "moonshot", "deepseek", "xai"}


@pytest.mark.parametrize(("model", "context", "output"), [
    ("grok-4.6", 500_000, None),
    (FLASH, 1_000_000, 384_000), ("deepseek-v4.1-flash-1214", 1_000_000, 384_000),
    ("deepseek-v4-flash-vision-exp", 1_000_000, 384_000), (PRO, 1_000_000, None),
    ("claude-fable-5-2", 1_000_000, None), ("claude-opus-5-5", 1_000_000, None),
    ("claude-sonnet-5-5-high", 1_000_000, None), ("claude-haiku-5-5", 1_000_000, None),
    ("gpt-6.3-astra", 1_050_000, 128_000), ("gpt-6.2-astra", 1_050_000, 128_000), ("gpt-6.2-sol", 1_050_000, 128_000),
    ("gpt-6.1-sol", 1_050_000, 128_000), ("gpt-6.1-terra", 1_050_000, 128_000), ("gpt-6-luna", 1_050_000, 128_000),
    ("gemini-4-carbon", 1_000_000, None), ("gemini-4-neon", 1_000_000, None), ("gemini-4-hydrogen-low", 1_000_000, None),
    ("k3.1-pro", 1_048_576, None), ("kimi-code/k3.1-pro-highspeed", 1_048_576, None),
    ("k3-256k", 256_000, None), ("kimi-k2.5", 256_000, None), ("gpt-4o", None, None), ("unknown-model", None, None),
])
def test_baseline_context_windows(model, context, output):
    assert context_window_tokens(model) == context
    assert max_output_tokens(model) == output


@pytest.mark.parametrize("model", ["k3.2-flash", "kimi-code/k3.2-flash"])
def test_kimi_flash_wire_and_catalog_metadata(model):
    assert canonical_model_id(model, "kimi") == pricing_family(model, "kimi") == "k3.2-flash"
    assert wire_model_id("kimi", model) == "kimi-code/k3.2-flash"
    entry = model_metadata(model, "kimi")
    assert entry.origin == "moonshot" and entry.context_window_tokens == 1_048_576
    assert entry.wire_ids == ("kimi-code/k3.2-flash",)
    assert entry.providers == ("kimi",)


def test_pricing_family_and_registry_consistency():
    assert pricing_family(FLASH, "dsh") == pricing_family("deepseek-v4.1-flash") == "deepseek-v4-flash"
    assert pricing_family("kimi-code/k3.1-pro") == "k3.1-pro"
    assert pricing_family("unknown-model") == "unknown-model"
    for entry in ModelRegistry.builtin().entries:
        assert canonical_model_id(entry.id) == entry.id
        assert all(canonical_model_id(wire) == entry.id for wire in entry.wire_ids)
    assert model_metadata(FLASH).to_dict()["wire_ids"] == [FLASH]


# --- external model catalog override ------------------------------------------------------------

_OVERRIDE = '''schema = "agent-chancery-model-catalog/v1"
version = "2027-01-10"

[models."deepseek-v5-flash"]
origin = "deepseek"
providers = ["dsh"]
context_window_tokens = 2000000
max_output_tokens = 512000
aliases = ["deepseek-v5.1-flash"]
wire_ids = ['["deepseek-account","deepseek-v5-flash"]']

[models."deepseek-v4-pro"]
context_window_tokens = 1500000

[models."deepseek-v4.1-flash"]
origin = "deepseek"
context_window_tokens = 512000
'''


def test_model_catalog_override_adds_replaces_and_claims_names(tmp_path):
    path = tmp_path / "model-catalog.toml"
    path.write_text(_OVERRIDE, encoding="utf-8")
    wire = '["deepseek-account","deepseek-v5-flash"]'
    assert model_origin(wire) is None and context_window_tokens(wire) is None
    assert model_origin(wire, "dsh", override_path=path) == "deepseek"
    assert context_window_tokens("deepseek-v5.1-flash", override_path=path) == 2_000_000
    assert max_output_tokens(wire, override_path=path) == 512_000
    assert context_window_tokens(PRO, override_path=path) == 1_500_000
    assert model_metadata(PRO, override_path=path).source == "override"
    assert model_metadata(PRO, override_path=path).wire_ids == (PRO,)
    # The override's own entry now owns a name that the baseline listed as an alias.
    assert context_window_tokens("deepseek-v4.1-flash", override_path=path) == 512_000
    assert context_window_tokens("deepseek-v4.1-flash") == 1_000_000
    assert "deepseek-v4.1-flash" not in model_metadata("deepseek-flash", override_path=path).aliases
    assert wire_model_id("dsh", "deepseek-v5-flash", override_path=path) == wire
    registry = ModelRegistry.for_state_root(tmp_path)
    assert registry.lookup("deepseek-v5-flash").context_window_tokens == 2_000_000
    assert ModelRegistry.for_state_root(tmp_path / "missing") is ModelRegistry.builtin()
    path.write_text(_OVERRIDE.replace("2000000", "3000000"), encoding="utf-8")
    assert context_window_tokens("deepseek-v5-flash", override_path=path) == 3_000_000


@pytest.mark.parametrize("body", [
    "not = [valid",
    'schema = "other"',
    'schema = "agent-chancery-model-catalog/v1"\nextra = 1',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\ncolor = "red"',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\ncontext_window_tokens = 0',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\ncontext_window_tokens = true',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\nmax_output_tokens = 1.5',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\norigin = "Not Valid"',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\nproviders = ["claude"]',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\nwire_ids = [\'["a","other"]\']',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\naliases = ["m"]',
    'schema = "agent-chancery-model-catalog/v1"\n[models."m"]\naliases = ["deepseek-v4-pro"]',
    'schema = "agent-chancery-model-catalog/v1"\n[models."kimi-code/k9"]\norigin = "moonshot"',
    'schema = "agent-chancery-model-catalog/v1"\n[models.\'["a","m"]\']\norigin = "deepseek"',
    'schema = "agent-chancery-model-catalog/v1"\n[models."a"]\naliases = ["x"]\n[models."b"]\naliases = ["x"]',
])
def test_malformed_model_catalog_fails_closed(tmp_path, body):
    path = tmp_path / "model-catalog.toml"
    path.write_text(body, encoding="utf-8")
    with pytest.raises(InvalidModelCatalog):
        ModelRegistry.load(path)
    with pytest.raises(InvalidModelCatalog):
        context_window_tokens("deepseek-flash", override_path=path)


def test_model_catalog_missing_file_fails_closed(tmp_path):
    with pytest.raises(InvalidModelCatalog):
        load_model_overrides(tmp_path / "absent.toml")
    with pytest.raises(InvalidModelCatalog):
        model_origin("deepseek-flash", override_path=tmp_path / "absent.toml")


# --- subjects (Issue #38) -----------------------------------------------------------------------

def test_dsh_wire_subject_is_canonical_with_a_known_origin():
    declared = subject("dsh", "default", FLASH)
    assert declared["model"] == {"value": "deepseek-flash", "level": "declared"}
    assert declared["model_origin"] == {"value": "deepseek", "level": "declared"}
    confirmed = turn_subject("dsh", "route", {"resolved": {"model": "deepseek-flash"}}, PRO)
    assert confirmed["model"] == {"value": "deepseek-v4-pro", "level": "native_confirmed"}
    assert confirmed["model_origin"] == {"value": "deepseek", "level": "native_confirmed"}
    kimi = subject("kimi", None, "kimi-code/k3.1-pro-highspeed")
    assert kimi["model"]["value"] == "kimi-code/k3.1-pro-highspeed"
    assert kimi["model_origin"]["value"] == "moonshot"
    unknown = {"value": None, "level": "unknown"}
    for unsafe in ('["a","b"', '["a","../b"]', '["a","b\\nc"]', json.dumps(json.loads(FLASH), indent=2),
                   "x" * 257, "../model", "private@invalid", 7):
        assert subject("dsh", None, unsafe)["model"] == unknown


def test_dsh_operation_subject_uses_native_wire_readback():
    from chancery.state.modeb_projection import operation_subject

    row = {"selection": json.dumps({"settings": {"resolved": {"model": FLASH}}, "route_id": "A"}),
           "operation_id": "op", "connection_id": "here", "provider": "dsh", "turn_id": "turn"}
    fact = {"value": FLASH, "level": "server_reported", "source": "acp_config_readback",
            "native_ref": {"operation_id": "op", "connection_id": "here"}}
    actual = operation_subject(row, {"effective": {"model": fact}})
    assert actual["model"]["value"] == "deepseek-flash"
    assert actual["model_origin"] == {"value": "deepseek", "level": "native_confirmed"}


def _dsh_menu(**changes):
    items = (*(ModelCombination(FLASH, effort) for effort in ("off", "low", "high", "max")), ModelCombination(PRO))
    fields = dict(combinations=items, complete_effort_menus=frozenset({FLASH}), catalog_source="acp.configOptions",
                  model_names=((FLASH, "DeepSeek-V4.1-Flash"), (PRO, "DeepSeek-V4-Pro")),
                  program=("fixture", "acp", "fixture-program-identity"))
    return NativeObservation(utc_now(), **{**fields, **changes})


def test_candidate_subject_lists_canonical_names_of_wire_menu_entries():
    menu = _dsh_menu()
    assert candidate_subject("dsh", None, "deepseek-flash", menu)["model_origin"]["level"] == "catalog"
    assert candidate_subject("dsh", None, FLASH, menu)["model"] == {"value": "deepseek-flash", "level": "catalog"}
    assert candidate_subject("dsh", None, "deepseek-v9", menu)["model"]["level"] == "declared"


def test_observation_effort_lookups_accept_canonical_ids():
    menu = _dsh_menu(combinations=(*_dsh_menu().combinations, ModelCombination(PRO, "max", usable=False)))
    assert menu.listed_model("deepseek-flash") == FLASH and menu.listed_model("deepseek-v9") == "deepseek-v9"
    assert menu.efforts("deepseek-flash") == menu.efforts(FLASH) == ("off", "low", "high", "max")
    assert menu.efforts("deepseek-v4-pro") is None
    assert menu.rejected("deepseek-v4-pro", "max") and menu.rejected(PRO, "max")
    assert not menu.rejected("deepseek-flash", "max")
    assert menu.model_id("deepseek-flash") == FLASH  # Unique canonical resolves to its native wire ID.
    assert menu.model_id("DeepSeek-V4-Pro") == PRO


def test_observation_effort_lookups_reverse_wire_request_against_canonical_menu():
    dsh = NativeObservation(utc_now(), combinations=(
        ModelCombination("deepseek-flash", "low"),
        ModelCombination("deepseek-flash", "high"),
        ModelCombination("deepseek-flash", "max", usable=False),
    ), complete_effort_menus=frozenset({"deepseek-flash"}))
    assert dsh.listed_model(FLASH, "dsh") == "deepseek-flash"
    assert dsh.efforts(FLASH, "dsh") == ("low", "high", "max")
    assert dsh.rejected(FLASH, "max", "dsh") and not dsh.rejected(FLASH, "high", "dsh")

    kimi = NativeObservation(utc_now(), combinations=(
        ModelCombination("k3.1-pro-highspeed", "high"),
        ModelCombination("k3.1-pro-highspeed", "max", usable=False),
    ), complete_effort_menus=frozenset({"k3.1-pro-highspeed"}))
    assert kimi.listed_model("kimi-code/k3.1-pro-highspeed", "kimi") == "k3.1-pro-highspeed"
    assert kimi.efforts("kimi-code/k3.1-pro-highspeed", "kimi") == ("high", "max")
    assert kimi.rejected("kimi-code/k3.1-pro-highspeed", "max", "kimi")
    assert not kimi.rejected("kimi-code/k3.1-pro-highspeed", "high", "kimi")


def test_listed_model_does_not_cross_match_distinct_explicit_wire_accounts():
    model_a, model_b, model_c = (
        f'["acct-{name}","deepseek-flash"]' for name in ("a", "b", "c")
    )
    menu = NativeObservation(utc_now(), combinations=(
        ModelCombination(model_a, "low", usable=False),
        ModelCombination(model_b, "high"),
    ), complete_effort_menus=frozenset({model_a, model_b}))
    assert menu.listed_model(model_c, "dsh") == model_c
    assert menu.efforts(model_c, "dsh") is None and not menu.rejected(model_c, "low", "dsh")
    assert menu.efforts(model_a, "dsh") == ("low",) and menu.rejected(model_a, "low", "dsh")
    assert menu.efforts(model_b, "dsh") == ("high",) and not menu.rejected(model_b, "low", "dsh")


def test_strict_model_id_keeps_canonical_request_when_pro_display_name_matches(tmp_path):
    observation = NativeObservation(utc_now(), combinations=(ModelCombination(PRO),),
                                    model_names=((PRO, "deepseek-flash"),))
    assert observation.model_id("deepseek-flash", "dsh") == "deepseek-flash"
    resolved = resolve_selection(_policy(""), "dsh", model="deepseek-flash",
                                 observation=observation)["settings"]["resolved"]
    assert resolved["model"] == "deepseek-flash"
    rpc = _scripted([_select_named("model", PRO, ((PRO, "deepseek-flash"),))])
    with pytest.raises(NativeError, match="not a unique native option"):
        Adapter("dsh", {"model": "deepseek-flash"}, str(tmp_path)).open(rpc, None, lambda *_: None)


def test_strict_model_id_keeps_explicit_wire_request_when_other_account_display_matches(tmp_path):
    requested = '["acct-a","deepseek-flash"]'
    other = '["acct-b","deepseek-flash"]'
    observation = NativeObservation(utc_now(), combinations=(ModelCombination(other),),
                                    model_names=((other, requested),))
    assert observation.model_id(requested, "dsh") == requested
    resolved = resolve_selection(_policy(""), "dsh", model=requested,
                                 observation=observation)["settings"]["resolved"]
    assert resolved["model"] == requested
    rpc = _scripted([_select_named("model", other, ((other, requested),))])
    with pytest.raises(NativeError, match="not a unique native option"):
        Adapter("dsh", {"model": requested}, str(tmp_path)).open(rpc, None, lambda *_: None)


def test_strict_model_id_does_not_pick_one_of_two_flash_accounts_by_display_name(tmp_path):
    second = '["other-account","deepseek-flash"]'
    observation = NativeObservation(
        utc_now(), combinations=(ModelCombination(FLASH), ModelCombination(second)),
        model_names=((FLASH, "DeepSeek-V4.1-Flash"), (second, "deepseek-flash")),
    )
    assert observation.model_id("deepseek-flash", "dsh") == "deepseek-flash"
    resolved = resolve_selection(_policy(""), "dsh", model="deepseek-flash",
                                 observation=observation)["settings"]["resolved"]
    assert resolved["model"] == "deepseek-flash"
    rpc = _scripted([_select_named("model", FLASH, ((FLASH, "DeepSeek-V4.1-Flash"),
                                                   (second, "deepseek-flash")))])
    with pytest.raises(NativeError, match="not a unique native option"):
        Adapter("dsh", {"model": "deepseek-flash"}, str(tmp_path)).open(rpc, None, lambda *_: None)


# --- policy read compatibility ------------------------------------------------------------------

def _policy(body):
    return parse_policy(b"schema=1\n" + body.encode())


@pytest.mark.parametrize("rule_model", [FLASH, "deepseek-flash"])
@pytest.mark.parametrize("requested", [FLASH, "deepseek-flash"])
def test_deny_rules_match_either_spelling(rule_model, requested):
    rule = Combination.parse({"provider": "dsh", "model": rule_model, "effort": "max"})
    assert rule.matches("dsh", requested, "max") and not rule.matches("dsh", requested, "high")
    assert rule.could_match(model=requested) and rule.could_match(model=requested, effort="max")
    assert not rule.could_match(model=PRO) and not rule.could_match(effort="high")
    policy = _policy(f"[delegation]\ndeny = [{{provider=\"dsh\", model='{rule_model}', effort=\"max\"}}]\n")
    with pytest.raises(ToolError) as denied:
        resolve_selection(policy, "dsh", model=requested, reasoning_effort="max")
    assert denied.value.details["reason"] == "denied_by_policy"
    resolve_selection(policy, "dsh", model=requested, reasoning_effort="high")


@pytest.mark.parametrize("spelling", [FLASH, "deepseek-flash"])
def test_legacy_wire_ids_in_allow_and_defaults_still_resolve(spelling):
    policy = _policy(f"""[defaults.dsh]
model = '{spelling}'
effort = "max"
[delegation]
allow = [{{provider="dsh", model='{spelling}', effort="max"}}]
""")
    assert policy.defaults["dsh"].model == spelling and policy.allow[0].model == spelling
    resolved = resolve_selection(policy, "dsh")["settings"]["resolved"]
    assert (resolved["model"], resolved["reasoning_effort"]) == (spelling, "max")
    resolved = resolve_selection(policy, "dsh", observation=_dsh_menu())["settings"]["resolved"]
    assert resolved["model"] == FLASH


@pytest.mark.parametrize(("provider", "rule_model", "requested"), [
    ("dsh", FLASH, "deepseek-flash"),
    ("dsh", "deepseek-flash", FLASH),
    ("kimi", "kimi-code/k3.1-pro", "k3.1-pro"),
    ("kimi", "k3.1-pro", "kimi-code/k3.1-pro"),
])
def test_allowlist_matches_canonical_and_wire_ids(provider, rule_model, requested):
    policy = _policy(
        f'[delegation]\nallow = [{{provider = "{provider}", model = \'{rule_model}\'}}]\n'
    )
    resolved = resolve_selection(policy, provider, model=requested)["settings"]["resolved"]
    assert resolved["model"] == requested


def test_kimi_policy_allow_and_deny_compare_wire_and_canonical():
    policy = _policy("""[delegation]
allow = [{provider="kimi", model="kimi-code/k3.1-pro", effort="high"}]
deny = [{provider="kimi", model="k3.1-pro", effort="max"}]
""")
    resolved = resolve_selection(policy, "kimi", model="k3.1-pro", reasoning_effort="high")["settings"]["resolved"]
    assert (resolved["model"], resolved["reasoning_effort"]) == ("k3.1-pro", "high")
    with pytest.raises(ToolError) as denied:
        resolve_selection(policy, "kimi", model="kimi-code/k3.1-pro", reasoning_effort="max")
    assert denied.value.details["reason"] == "denied_by_policy"


@pytest.mark.parametrize(("default_model", "native_model"), [
    ("deepseek-flash", FLASH), (FLASH, "deepseek-flash"),
])
def test_native_default_effort_inherits_across_canonical_and_wire_model(default_model, native_model):
    observation = NativeObservation(utc_now(), default_model=native_model, default_effort="high",
                                    combinations=(ModelCombination(native_model),))
    policy = _policy(f'[defaults.dsh]\nmodel = \'{default_model}\'\n')
    resolved = resolve_selection(policy, "dsh", observation=observation)["settings"]["resolved"]
    assert (resolved["model"], resolved["reasoning_effort"]) == (FLASH, "high")


def test_default_effort_does_not_inherit_across_distinct_explicit_wire_accounts():
    model_a = '["acct-a","deepseek-flash"]'
    model_b = '["acct-b","deepseek-flash"]'
    observation = NativeObservation(
        utc_now(), default_model=model_a, default_effort="max",
        combinations=(ModelCombination(model_a, "max"), ModelCombination(model_b, "high")),
        complete_effort_menus=frozenset({model_a, model_b}),
    )
    resolved = resolve_selection(_policy(""), "dsh", model=model_b,
                                 observation=observation)["settings"]["resolved"]
    assert resolved["model"] == model_b and "reasoning_effort" not in resolved


def test_default_effort_does_not_inherit_from_ambiguous_account_default():
    model_a = '["acct-a","deepseek-flash"]'
    model_b = '["acct-b","deepseek-flash"]'
    observation = NativeObservation(
        utc_now(), default_model=model_a, default_effort="max",
        combinations=(ModelCombination(model_a, "max"), ModelCombination(model_b, "high")),
        complete_effort_menus=frozenset({model_a, model_b}),
    )
    resolved = resolve_selection(_policy(""), "dsh", model="deepseek-flash",
                                 observation=observation)["settings"]["resolved"]
    assert resolved["model"] == "deepseek-flash" and "reasoning_effort" not in resolved


def test_selection_effort_lookup_accepts_canonical_and_wire_spelling():
    policy = _policy("")
    observation = _dsh_menu()
    for model in (FLASH, "deepseek-flash"):
        resolve_selection(policy, "dsh", model=model, reasoning_effort="high", observation=observation)
        with pytest.raises(ToolError) as unsupported:
            resolve_selection(policy, "dsh", model=model, reasoning_effort="ultra", observation=observation)
        assert unsupported.value.details["reason"] == "unsupported_effort"
        assert unsupported.value.details["available_efforts"] == ["off", "low", "high", "max"]


# --- Q11: policy-declared efforts in the public catalog -----------------------------------------

def _declared(catalog):
    return [row for row in catalog["combinations"] if row.get("effort_source") == "policy_declared"]


def test_allowlist_declares_an_effort_the_native_menu_did_not_enumerate():
    policy = _policy("""[delegation]
allow = ["dsh/deepseek-v4-pro/max", {provider="dsh", model='["deepseek-account","deepseek-flash"]', effort="high"}]
""")
    catalog = public_catalog("dsh", _dsh_menu(), policy=policy, binding=RouteBinding())
    [row] = _declared(catalog)
    assert row == {**row, "model": "deepseek-v4-pro", "effort": "max", "native_model": PRO, "selectable": True,
                   "availability": "unverified", "reason": "native_effort_menu_not_observed",
                   "dispatch": {"provider": "dsh", "model": "deepseek-v4-pro", "reasoning_effort": "max"}}
    resolved = resolve_selection(policy, observation=_dsh_menu(), **row["dispatch"])["settings"]["resolved"]
    assert (resolved["model"], resolved["reasoning_effort"]) == (PRO, "max")
    assert [r["effort"] for r in catalog["combinations"] if r["model"] == FLASH and r["selectable"]] == ["high"]


def test_capability_tiers_and_provider_wide_rules_declare_efforts():
    tiers = _policy("""[[capabilities.tiers]]
id = "hard"
qualified = [{model = "deepseek-v4-pro", effort = "max"}, {model = "deepseek-flash", effort = "ultra"},
             {model = "gpt-6.3-astra", effort = "xhigh"}]
""")
    [row] = _declared(public_catalog("dsh", _dsh_menu(), policy=tiers, binding=RouteBinding()))
    assert (row["model"], row["effort"], row["native_model"]) == ("deepseek-v4-pro", "max", PRO)
    wide = _policy('[delegation]\nallow = [{provider="dsh", effort="max"}]\n')
    [row] = _declared(public_catalog("dsh", _dsh_menu(), policy=wide, binding=RouteBinding()))
    assert (row["model"], row["effort"]) == (PRO, "max") and "native_model" not in row


def test_declared_efforts_respect_deny_rejection_blockers_and_menu_scope():
    body = """[[capabilities.tiers]]
id = "hard"
qualified = [{model = "deepseek-v4-pro", effort = "max"}]
"""
    denied = _policy(body + f"[delegation]\ndeny = [{{provider=\"dsh\", model='{PRO}', effort=\"max\"}}]\n")
    assert not _declared(public_catalog("dsh", _dsh_menu(), policy=denied, binding=RouteBinding()))
    policy = _policy(body)
    assert not _declared(public_catalog("dsh", _dsh_menu(), policy=policy, binding=RouteBinding(),
                                        unavailable="same_family"))
    assert not _declared(public_catalog("dsh", _dsh_menu(), policy=policy, binding=RouteBinding(),
                                        include_combinations=False))
    rejected = _dsh_menu(combinations=(*_dsh_menu().combinations, ModelCombination(PRO, "max", usable=False)))
    assert not _declared(public_catalog("dsh", rejected, policy=policy, binding=RouteBinding()))
    complete = _dsh_menu(complete_effort_menus=frozenset({FLASH, PRO}))
    assert not _declared(public_catalog("dsh", complete, policy=policy, binding=RouteBinding()))
    only_flash = _dsh_menu(combinations=_dsh_menu().combinations[:4])
    assert not _declared(public_catalog("dsh", only_flash, policy=policy, binding=RouteBinding()))


@pytest.mark.parametrize(("model_a", "model_b", "canonical", "effort"), [
    ('["acct-a","deepseek-v4-pro"]', '["acct-b","deepseek-v4-pro"]', "deepseek-v4-pro", "max"),
    ('["acct-a","deepseek-flash"]', '["acct-b","deepseek-flash"]', "deepseek-flash", "max"),
])
def test_policy_declared_combination_requires_a_unique_dispatch_target(model_a, model_b, canonical, effort):
    observation = NativeObservation(
        utc_now(), combinations=(ModelCombination(model_a), ModelCombination(model_b)),
        catalog_source="acp.configOptions", model_names=((model_a, "Account A"), (model_b, "Account B")),
        program=("fixture", "acp", "fixture-program-identity"),
    )
    ambiguous = _policy(
        f'[delegation]\nallow = [{{provider="dsh", model="{canonical}", effort="{effort}"}}]\n'
    )
    assert _declared(public_catalog("dsh", observation, policy=ambiguous, binding=RouteBinding())) == []

    explicit = _policy(
        f"[delegation]\nallow = [{{provider=\"dsh\", model='{model_a}', effort=\"{effort}\"}}]\n"
    )
    [row] = _declared(public_catalog("dsh", observation, policy=explicit, binding=RouteBinding()))
    assert (row["model"], row["effort"]) == (model_a, effort)
    assert row["dispatch"] == {"provider": "dsh", "model": model_a, "reasoning_effort": effort}
    assert row["selectable"] is True

    wide = _policy(f'[delegation]\nallow = [{{provider="dsh", effort="{effort}"}}]\n')
    rows = _declared(public_catalog("dsh", observation, policy=wide, binding=RouteBinding()))
    assert {(row["model"], row["effort"]) for row in rows} == {(model_a, effort), (model_b, effort)}


def test_q11_declared_rows_resolve_to_distinct_native_models_when_display_names_collide():
    observation = NativeObservation(
        utc_now(), combinations=(ModelCombination(FLASH), ModelCombination(PRO)),
        catalog_source="acp.configOptions",
        model_names=((PRO, "deepseek-flash"), (FLASH, "DeepSeek-V4.1-Flash")),
        program=("fixture", "acp", "fixture-program-identity"),
    )
    policy = _policy("""[delegation]
allow = [{provider="dsh", model="deepseek-flash", effort="max"},
         {provider="dsh", model='["deepseek-account","deepseek-v4-pro"]', effort="max"}]
""")
    rows = _declared(public_catalog("dsh", observation, policy=policy, binding=RouteBinding()))
    resolved = [
        resolve_selection(policy, observation=observation, **row["dispatch"])["settings"]["resolved"]["model"]
        for row in rows
    ]
    assert len(rows) == 2 and set(resolved) == {FLASH, PRO}


# --- adapter edge -------------------------------------------------------------------------------

def _steps(name):
    recording = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    responses, requests = {}, []
    for frame in recording["frames"]:
        message = frame["message"]
        if frame["direction"] == "client_to_provider":
            if message["method"] == "session/prompt":
                break
            requests.append(message)
        elif "result" in message:
            responses[message["id"]] = message["result"]
    return [(request, responses[request["id"]]) for request in requests]


def test_dsh_canonical_model_is_sent_as_the_native_wire_id(tmp_path):
    calls = iter(_steps("dsh-new"))
    sent = []

    def rpc(method, params):
        request, result = next(calls)
        assert method == request["method"]
        if method == "session/set_config_option":
            assert params == request["params"]
            sent.append(params)
        return result, {"seq": request["id"]}

    configuration = Adapter("dsh", {"model": "deepseek-flash"}, str(tmp_path)).open(rpc, None, lambda *_: None)
    assert sent[0]["configId"] == "model" and sent[0]["value"] == FLASH
    assert configuration["requested_model"] == "deepseek-flash"
    assert configuration["effective_model"] == FLASH


def _scripted(options):
    state = {"configOptions": options}

    def rpc(method, params):
        if method == "initialize":
            return {"protocolVersion": 1, "agentCapabilities": {}}, {"seq": 1}
        if method == "session/new":
            return {"sessionId": "native", **state}, {"seq": 2}
        assert method == "session/set_config_option"
        for option in state["configOptions"]:
            if option["id"] == params["configId"]:
                option["currentValue"] = params["value"]
        rpc.sent.append((params["configId"], params["value"]))
        return dict(state), {"seq": 3 + len(rpc.sent)}

    rpc.sent = []
    return rpc


def _select(option_id, current, values):
    return {"id": option_id, "currentValue": current, "options": [{"value": value} for value in values]}


def test_kimi_canonical_model_is_sent_with_its_wire_prefix(tmp_path):
    rpc = _scripted([_select("mode", "yolo", ["yolo"]),
                     _select("model", "kimi-code/k3", ["kimi-code/k3", "kimi-code/k3.1-pro-highspeed"])])
    configuration = Adapter("kimi", {"model": "k3.1-pro-highspeed"}, str(tmp_path)).open(rpc, None, lambda *_: None)
    assert ("model", "kimi-code/k3.1-pro-highspeed") in rpc.sent
    assert configuration["effective_model"] == "kimi-code/k3.1-pro-highspeed"


def test_dsh_ambiguous_canonical_model_is_not_sent(tmp_path):
    rpc = _scripted([_select("model", FLASH, [FLASH, '["other-account","deepseek-flash"]']),
                     _select("reasoning_effort", "high", ["high"])])
    with pytest.raises(NativeError, match="not a unique native option"):
        Adapter("dsh", {"model": "deepseek-flash"}, str(tmp_path)).open(rpc, None, lambda *_: None)
    assert rpc.sent == []


def _select_named(option_id, current, choices):
    return {"id": option_id, "currentValue": current,
            "options": [{"value": value, **({"name": name} if name is not None else {})}
                        for value, name in choices]}


def test_explicit_wire_id_never_crosses_accounts_or_uses_display_name(tmp_path):
    other = '["other-account","deepseek-flash"]'
    missing = '["third-account","deepseek-flash"]'
    options = [_select_named("model", FLASH, ((FLASH, "DeepSeek-V4.1-Flash"), (other, "DeepSeek-V4.1-Flash")))]
    rpc = _scripted(options)
    with pytest.raises(NativeError, match="not a unique native option"):
        Adapter("dsh", {"model": missing}, str(tmp_path)).open(rpc, None, lambda *_: None)
    assert rpc.sent == []

    rpc = _scripted([_select_named("model", FLASH, ((FLASH, "DeepSeek-V4.1-Flash"),
                                                   (other, "DeepSeek-V4.1-Flash")))])
    configuration = Adapter("dsh", {"model": other}, str(tmp_path)).open(rpc, None, lambda *_: None)
    assert configuration["effective_model"] == other
    assert ("model", other) in rpc.sent


def test_ambiguous_canonical_model_never_uses_display_name_fallback(tmp_path):
    second = '["other-account","deepseek-flash"]'
    rpc = _scripted([_select_named("model", FLASH, ((FLASH, "DeepSeek-V4.1-Flash"),
                                                   (second, "deepseek-flash")))])
    with pytest.raises(NativeError, match="not a unique native option"):
        Adapter("dsh", {"model": "deepseek-flash"}, str(tmp_path)).open(rpc, None, lambda *_: None)
    assert rpc.sent == []


def test_display_fallback_never_maps_a_canonical_model_to_another_family(tmp_path):
    rpc = _scripted([_select_named("model", PRO, ((PRO, "deepseek-flash"),))])
    with pytest.raises(NativeError, match="not a unique native option"):
        Adapter("dsh", {"model": "deepseek-flash"}, str(tmp_path)).open(rpc, None, lambda *_: None)
    assert rpc.sent == []


def test_legacy_display_name_fallback_still_resolves_a_unique_entry(tmp_path):
    rpc = _scripted([_select_named("model", FLASH, ((FLASH, "DeepSeek-V4.1-Flash"),
                                                   (PRO, "DeepSeek-V4-Pro")))])
    configuration = Adapter("dsh", {"model": "DeepSeek-V4.1-Flash"}, str(tmp_path)).open(
        rpc, None, lambda *_: None)
    assert configuration["effective_model"] == FLASH


# --- 2026 pricing -------------------------------------------------------------------------------

AT = "2026-11-13T01:00:00Z"
DSH = {"billing_method": "api_equivalent", "route": "standard"}
GLOBAL = {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}
DSH_PARTS = {"input_tokens": 5612, "total_tokens": 5621, "output_tokens": 9,
             "uncached_input_tokens": 364, "cache_read_tokens": 5248, "cache_write_tokens": 0}


def test_frozen_table_version_and_dsh_wire_ids_price_as_their_family():
    pricing = Pricing()
    assert pricing.versions["price_table"]["version"] == "2026-12-15-v0.4.0"
    assert pricing.retrieved_on == "2026-12-15"
    flash = pricing.price("dsh", "deepseek-v4-flash", AT, DSH_PARTS, DSH)
    assert flash["rates_usd_per_million"] == {"uncached_input_tokens": "0.3", "cache_read_tokens": "0.006",
                                              "output_tokens": "1.2"}
    for model in (FLASH, "deepseek-flash", "deepseek-v4.1-flash", "deepseek-v4.1-flash-1214",
                  "deepseek-v4-flash-vision-exp", '["deepseek-account", "deepseek-flash"]'):
        quote = pricing.price("dsh", model, AT, DSH_PARTS, DSH)
        assert quote["cost_usd"] == flash["cost_usd"] and quote["model"] == model
    pro = pricing.price("dsh", PRO, "2026-11-13T05:00:00Z", DSH_PARTS, DSH)
    assert pro["time_tier"] == "off_peak" and pro["cost_usd"] == "0.000373516"
    assert pricing.price("dsh", '["deepseek-account","deepseek-v9"]', AT, DSH_PARTS, DSH)["unknown_limits"] == [
        "unknown DeepSeek model price"]


@pytest.mark.parametrize(("model", "standard", "long_context"), [
    ("gpt-6.3-astra", ("8", "0.40", "40"), ("16", "0.80", "60")),
    ("gpt-6.2-astra", ("8", "0.40", "40"), ("16", "0.80", "60")),
    ("gpt-6.2-sol", ("2", "0.10", "10"), ("4", "0.20", "15")),
    ("gpt-6.1-sol", ("2", "0.10", "10"), ("4", "0.20", "15")),
    ("gpt-6.1-terra", ("1", "0.05", "5"), ("2", "0.10", "7.50")),
    ("gpt-6-luna", ("0.10", "0.01", "0.50"), ("0.20", "0.02", "0.75")),
])
def test_gpt6_standard_and_long_context_tiers(model, standard, long_context):
    pricing = Pricing()
    keys = ("uncached_input_tokens", "cache_read_tokens", "output_tokens")
    for prompt, expected in ((272_000, standard), (272_001, long_context)):
        parts = {"input_tokens": prompt, "uncached_input_tokens": prompt, "cache_read_tokens": 0, "output_tokens": 10}
        quote = pricing.price("codex", model, AT, parts, GLOBAL)
        assert quote["rates_usd_per_million"] == dict(zip(keys, expected)) and quote["cost_usd"] is not None
    unknown = pricing.price("codex", model, AT, {"uncached_input_tokens": 1, "cache_read_tokens": 0,
                                                 "output_tokens": 1}, GLOBAL)
    assert unknown["cost_usd"] is None and "total prompt size is unknown" in unknown["unknown_limits"]


CLAUDE_PARTS = {"uncached_input_tokens": 10, "cache_creation_input_tokens": 5,
                "cache_write_5m_tokens": 2, "cache_write_1h_tokens": 3,
                "cache_read_tokens": 20, "output_tokens": 7}


def test_gemini_kimi_and_agy_anthropic_rates():
    pricing = Pricing()
    parts = {"input_tokens": 1000, "uncached_input_tokens": 1000, "cache_read_tokens": 0, "output_tokens": 100}
    rates = {model: pricing.price("agy", model, AT, parts, GLOBAL)["rates_usd_per_million"]["output_tokens"]
             for model in ("gemini-4-carbon", "gemini-4-neon-high", "gemini-4-hydrogen")}
    assert rates == {"gemini-4-carbon": "20", "gemini-4-neon-high": "15", "gemini-4-hydrogen": "7.50"}
    for model, output in (("k3.1-pro", "10"), ("kimi-code/k3.1-pro", "10"), ("kimi-code/k3.1-pro-highspeed", "20")):
        quote = pricing.price("kimi", model, AT, parts, GLOBAL)
        assert quote["rates_usd_per_million"]["output_tokens"] == output and quote["cost_usd"] is not None
    agy = pricing.price("agy", "claude-opus-5-5-high", AT, CLAUDE_PARTS, GLOBAL)
    assert agy["cost_usd"] == "0.000218"
    gemini = pricing.price("agy", "gemini-4-carbon", AT, {
        "uncached_input_tokens": 1, "cache_read_tokens": 0, "output_tokens": 1,
    }, GLOBAL)
    assert gemini["cost_usd"] is not None
    assert pricing.price("kimi", "kimi-code/k9", AT, parts, GLOBAL)["unknown_limits"] == ["unknown Moonshot model price"]


def test_agy_anthropic_prompt_size_derivation_and_ttl_consistency():
    pricing = Pricing()
    short = CLAUDE_PARTS | {"uncached_input_tokens": 99_975}
    long = short | {"uncached_input_tokens": 99_976}
    first = pricing.price("agy", "claude-haiku-5-5", AT, short, GLOBAL)
    second = pricing.price("agy", "claude-haiku-5-5", AT, long, GLOBAL)
    assert first["rates_usd_per_million"]["uncached_input_tokens"] == "0.10"
    assert second["rates_usd_per_million"]["uncached_input_tokens"] == "0.50"
    assert first["cost_usd"] is not None and second["cost_usd"] is not None

    conflict = pricing.price("agy", "claude-opus-5-5", AT,
                             CLAUDE_PARTS | {"cache_creation_input_tokens": 4}, GLOBAL)
    assert conflict["cost_usd"] is None
    assert conflict["unknown_limits"] == ["cache creation total contradicts TTL partitions"]
    missing = pricing.price("agy", "claude-opus-5-5", AT,
                            {key: value for key, value in CLAUDE_PARTS.items()
                             if key != "cache_creation_input_tokens"}, GLOBAL)
    assert missing["cost_usd"] is None
    assert missing["unknown_limits"] == ["missing or invalid cache_creation_input_tokens"]


def test_agy_and_claude_code_share_explicit_speed_handling():
    pricing = Pricing()
    dims = {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}
    for provider in ("claude-code", "agy"):
        standard = pricing.price(provider, "claude-opus-5-5", AT, CLAUDE_PARTS,
                                 dims | {"speed": "standard"})
        assert standard["cost_usd"] == "0.000218"
        assert pricing.price(provider, "claude-opus-5-5", AT, CLAUDE_PARTS,
                             dims)["cost_usd"] == "0.000218"
        fast = pricing.price(provider, "claude-opus-5-5", AT, CLAUDE_PARTS,
                             dims | {"speed": "fast"})
        assert fast["cost_usd"] is None
        assert fast["unknown_limits"] == ["explicit non-standard speed requires its own price"]


def _override(root, rates, **extra):
    document = {"schema": "agent-chancery-price-table/v1", "version": "override-1", "retrieved_on": "2027-01-02",
                "sources": {"example": "https://example.com/price"}, "rates": rates, **extra}
    path = root / "pricing-override.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _rate(model, tier, prices, **limits):
    return dict(provider="dsh", model=model, billing_method="api_equivalent", route="standard", tier=tier,
                currency="USD", per_tokens=1_000_000, source="example",
                components=dict(zip(("uncached_input_tokens", "cache_read_tokens", "output_tokens"), prices)), **limits)


def test_pricing_override_adds_and_replaces_rates(tmp_path):
    _override(tmp_path, [_rate("deepseek-v5-flash", "peak", ("1", "0", "0")),
                         _rate("deepseek-v4-pro", "peak", ("2", "0", "0"))],
              model_aliases={"dsh": {"deepseek-v5.1-flash": "deepseek-v5-flash"}})
    pricing = Pricing.for_state_root(tmp_path)
    assert pricing.versions["price_table"]["version"] == "override-1"
    assert pricing.versions["price_table"]["base"]["version"] == "2026-12-15-v0.4.0"
    assert pricing.price("dsh", "deepseek-v5.1-flash", AT, DSH_PARTS, DSH)["cost_usd"] == "0.000364"
    assert pricing.price("dsh", '["deepseek-account","deepseek-v5-flash"]', AT, DSH_PARTS, DSH)["cost_usd"] == "0.000364"
    assert pricing.price("dsh", PRO, AT, DSH_PARTS, DSH)["cost_usd"] == "0.000728"
    # The override replaced every DeepSeek-V4-Pro rate, so its off-peak price is no longer known.
    assert pricing.price("dsh", PRO, "2026-11-13T05:00:00Z", DSH_PARTS, DSH)["cost_usd"] is None
    assert pricing.price("dsh", FLASH, AT, DSH_PARTS, DSH)["cost_usd"] == Pricing().price(
        "dsh", FLASH, AT, DSH_PARTS, DSH)["cost_usd"]
    assert Pricing.for_state_root(tmp_path / "absent").versions == Pricing().versions


def test_pricing_override_for_alias_keys_takes_effect(tmp_path):
    _override(tmp_path, [_rate("deepseek-flash", "peak", ("99", "0", "0"))])
    pricing = Pricing.for_state_root(tmp_path)
    flash_models = (
        "deepseek-flash", FLASH, '["deepseek-account", "deepseek-flash"]', "deepseek-v4-flash",
        "deepseek-v4.1-flash", "deepseek-v4.1-flash-1214", "deepseek-v4-flash-vision-exp",
    )
    for model in flash_models:
        quote = pricing.price("dsh", model, AT, DSH_PARTS, DSH)
        assert quote["rates_usd_per_million"]["uncached_input_tokens"] == "99"
        assert quote["cost_usd"] == "0.036036"

    _override(tmp_path, [_rate("deepseek-v4.1-flash", "peak", ("99", "0", "0"))])
    pricing = Pricing.for_state_root(tmp_path)
    for model in flash_models:
        assert pricing.price("dsh", model, AT, DSH_PARTS, DSH)["cost_usd"] == "0.036036"


def test_pricing_override_rejects_conflicting_alias_and_canonical_rates(tmp_path):
    _override(tmp_path, [_rate("deepseek-flash", "peak", ("99", "0", "0")),
                         _rate("deepseek-v4-flash", "peak", ("50", "0", "0"))])
    with pytest.raises(ValueError, match="conflicting override rates"):
        Pricing.for_state_root(tmp_path)


def test_pricing_override_explicit_alias_rebind_targets_the_new_family(tmp_path):
    _override(tmp_path, [_rate("deepseek-flash", "peak", ("99", "0", "0"))],
              model_aliases={"dsh": {"deepseek-flash": "deepseek-v4-pro"}})
    pricing = Pricing.for_state_root(tmp_path)
    assert pricing.price("dsh", "deepseek-flash", AT, DSH_PARTS, DSH)["cost_usd"] == "0.036036"
    assert pricing.price("dsh", PRO, AT, DSH_PARTS, DSH)["cost_usd"] == "0.036036"
    assert pricing.price("dsh", "deepseek-v4-flash", AT, DSH_PARTS, DSH)["cost_usd"] == "0.000151488"


@pytest.mark.parametrize("change", [
    {"rates": [_rate("m", "peak", ("-1", "0", "0"))]},
    {"rates": [_rate("m", "peak", ("1", "0", "0")) | {"currency": "EUR"}]},
    {"rates": ["not a rate"]},
    {"rates": [], "model_aliases": {"dsh": ["not", "a", "mapping"]}},
    {"rates": [], "dated_model_families": {"dsh": ["unpriced-model"]}},
    {"rates": [], "schema": "agent-chancery-price-table/v0"},
])
def test_invalid_pricing_override_fails_closed(tmp_path, change):
    rates = change.pop("rates")
    path = _override(tmp_path, rates, **change)
    with pytest.raises(ValueError, match="invalid pricing data"):
        Pricing(override_file=path)


def test_for_state_root_rejects_non_file_override_paths(tmp_path):
    catalog = tmp_path / "model-catalog.toml"
    catalog.mkdir()
    with pytest.raises(InvalidModelCatalog, match="not a regular file"):
        ModelRegistry.for_state_root(tmp_path)
    catalog.rmdir()
    catalog.symlink_to(tmp_path / "missing-catalog")
    with pytest.raises(InvalidModelCatalog, match="not a regular file"):
        ModelRegistry.for_state_root(tmp_path)
    catalog.unlink()

    pricing_override = tmp_path / "pricing-override.json"
    pricing_override.mkdir()
    with pytest.raises(ValueError, match="not a regular file"):
        Pricing.for_state_root(tmp_path)


def _usage_unit(ref, key, model="deepseek-flash"):
    from chancery.state.modeb_store import UsageUnit

    now = datetime(2026, 11, 13, 2, tzinfo=UTC)
    return UsageUnit(
        "fixture", key, "unit", "dsh-v4", "settled", 1,
        {"total_tokens": 1, "cache_read_input_tokens": 0, "output_tokens": 0},
        {"billing_dimensions": {"billing_method": "api_equivalent", "route": "standard"}, "provider": "dsh"},
        ref=ref, model=model,
        native_us=(now - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1),
    )


def test_cost_budget_and_policy_usage_use_state_root_pricing_override(tmp_path):
    from chancery.policy.config import Budget, parse_policy
    from chancery.state.generation import open_state
    from chancery.usage.budget import cost_budget, policy_usage
    from test_modeb_cli_inspectors import _bind, _reserve

    now = datetime(2026, 11, 13, 2, tzinfo=UTC)
    budget = Budget(max_cost_usd_month=Decimal("1"), timezone="Asia/Shanghai")
    policy = parse_policy(b"schema=1\n[delegation.budget.dsh]\nmax_cost_usd_month = 1")
    root = tmp_path / "state"
    explicit_root = tmp_path / "explicit-root"
    explicit_root.mkdir()
    with open_state(root) as state:
        task = _reserve(state, "cost", tmp_path, provider="dsh", stamp=(now - datetime(1970, 1, 1, tzinfo=UTC))
                        // timedelta(microseconds=1))
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            tx.apply_usage(_usage_unit(ref, "priced"))
        with state.read() as db:
            assert cost_budget(db, budget, now)["windows"]["month"]["accounted_usd"] == "0.0000003"
        _override(root, [_rate("deepseek-flash", "peak", ("99", "0", "0"))])
        _override(explicit_root, [_rate("deepseek-flash", "peak", ("50", "0", "0"))])
        with state.read() as db:
            assert cost_budget(db, budget, now)["windows"]["month"]["accounted_usd"] == "0.000099"
            assert cost_budget(db, budget, now, state_root=explicit_root)["windows"]["month"][
                "accounted_usd"] == "0.00005"
            auto = policy_usage(db, policy, now)["dsh"]["cost_budget"]["windows"]["month"]["accounted_usd"]
            explicit = policy_usage(db, policy, now, state_root=explicit_root)["dsh"]["cost_budget"]["windows"][
                "month"]["accounted_usd"]
            assert (auto, explicit) == ("0.000099", "0.00005")


def test_usage_cli_ledger_uses_state_root_pricing_override(tmp_path, capsys):
    from chancery.cli import main
    from chancery.state.generation import open_state
    from test_modeb_cli_inspectors import _bind, _reserve

    now = datetime(2026, 11, 13, 2, tzinfo=UTC)
    root = tmp_path / "state"
    with open_state(root) as state:
        task = _reserve(state, "cost", tmp_path, provider="dsh", stamp=(now - datetime(1970, 1, 1, tzinfo=UTC))
                        // timedelta(microseconds=1))
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            tx.apply_usage(_usage_unit(ref, "priced"))
        _override(root, [_rate("deepseek-flash", "peak", ("99", "0", "0"))])
    assert main(["usage", "report", "--state-dir", str(root)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["pricing_versions"]["price_table"]["version"] == "override-1"
    [record] = report["records"]
    assert record["model"] == "deepseek-flash"
    assert record["pricing"]["cost_usd"] == "0.000099"


def test_state_root_reopens_with_override_files_and_applies_budget_override(tmp_path):
    from chancery.policy.config import Budget
    from chancery.state.classify import classify_root
    from chancery.state.generation import open_state
    from chancery.usage.budget import cost_budget
    from test_modeb_cli_inspectors import _bind, _reserve

    now = datetime(2026, 11, 13, 2, tzinfo=UTC)
    budget = Budget(max_cost_usd_month=Decimal("1"), timezone="Asia/Shanghai")
    root = tmp_path / "state"
    with open_state(root) as state:
        task = _reserve(state, "cost", tmp_path, provider="dsh", stamp=(now - datetime(1970, 1, 1, tzinfo=UTC))
                        // timedelta(microseconds=1))
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            tx.apply_usage(_usage_unit(ref, "priced"))

    override_path = _override(root, [_rate("deepseek-flash", "peak", ("99", "0", "0"))])
    override_path.chmod(0o600)
    catalog = root / "model-catalog.toml"
    catalog.write_text('schema = "agent-chancery-model-catalog/v1"\nversion = "test-1"\n', encoding="utf-8")
    catalog.chmod(0o600)

    assert classify_root(root).kind == "mode-b/2"
    with open_state(root) as state, state.read() as db:
        assert cost_budget(db, budget, now)["windows"]["month"]["accounted_usd"] == "0.000099"


def test_override_file_alone_does_not_bootstrap_an_empty_state_root(tmp_path):
    from chancery.state import StateError
    from chancery.state.classify import classify_root
    from chancery.state.generation import open_state

    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    override_path = root / "pricing-override.json"
    override_path.write_text("{}", encoding="utf-8")
    override_path.chmod(0o600)
    classification = classify_root(root)
    assert classification.kind == "abnormal"
    assert "Unrecognized state directory" in (classification.reason or "")
    with pytest.raises(StateError, match="Unrecognized state directory"):
        open_state(root)
    assert not (root / "locks").exists()


@pytest.mark.parametrize("provider,wire,canonical", [
    ("dsh", FLASH, "deepseek-flash"),
    ("kimi", "kimi-code/k3.1-pro-highspeed", "k3.1-pro-highspeed"),
])
def test_reverse_effort_and_rejection_work_when_default_model_is_wire_and_menu_is_canonical(provider, wire, canonical):
    from chancery.agents.catalog import ModelCombination, NativeObservation
    from chancery.common import ToolError
    from chancery.policy.config import parse_policy
    from chancery.policy.selection import resolve_selection

    observation = NativeObservation(
        observed_at="2026-12-15T00:00:00Z",
        combinations=(
            ModelCombination(canonical, "high", usable=True),
            ModelCombination(canonical, "max", usable=False),
        ),
        default_model=wire,
        default_effort="high",
        complete_effort_menus=frozenset({canonical}),
    )
    assert observation.efforts(wire, provider) == ("high", "max")
    assert observation.rejected(wire, "max", provider) is True

    policy = parse_policy(f'schema=1\n[[delegation.allow]]\nprovider="{provider}"\nmodel="{canonical}"\n'.encode())
    with pytest.raises(ToolError) as exc:
        resolve_selection(policy, provider, model=wire, reasoning_effort="max", observation=observation)
    assert exc.value.code == "model_combination_unavailable"
    with pytest.raises(ToolError) as unsupported:
        resolve_selection(policy, provider, model=wire, reasoning_effort="low", observation=observation)
    assert unsupported.value.details["reason"] == "unsupported_effort"


def test_helium_builtin_and_scalar_override(tmp_path):
    from chancery.agents.models import model_quota_group

    entry = model_metadata("gemini-helium")
    assert (entry.origin, entry.context_window_tokens, entry.providers) == ("google", 1_000_000, ("agy",))
    assert entry.aliases == tuple(f"gemini-helium-{level}" for level in ("low", "medium", "high", "xhigh"))
    assert "quota_group" not in entry.to_dict()
    for alias in entry.aliases:
        assert model_metadata(alias) == entry and model_origin(alias) == "google"
    path = tmp_path / "model-catalog.toml"
    path.write_text('schema = "agent-chancery-model-catalog/v1"\n[models.gemini-helium]\nquota_group = "claude_gpt"')
    merged = ModelRegistry.for_state_root(tmp_path).lookup(entry.id)
    assert merged.to_dict()["quota_group"] == "claude_gpt" and merged.aliases == entry.aliases
    assert model_quota_group(entry.aliases[-1], override_path=path) == "claude_gpt"


@pytest.mark.parametrize("value", ["special", "", " ", "Gemini", "a b", "_bad", "a/b", "组", "a" * 65, True, 1, []])
def test_invalid_quota_group_rejects_catalog(tmp_path, value):
    path = tmp_path / "model-catalog.toml"
    path.write_text('schema = "agent-chancery-model-catalog/v1"\n[models.future]\nquota_group = ' + json.dumps(value))
    with pytest.raises(InvalidModelCatalog, match="quota_group"):
        load_model_overrides(path)
    _assert_invalid_catalog_boundary(tmp_path)


def test_oversized_catalog_rejected(tmp_path):
    path = tmp_path / "model-catalog.toml"
    path.write_bytes(b'schema = "agent-chancery-model-catalog/v1"\n#'.ljust((1 << 20) + 1))
    with pytest.raises(InvalidModelCatalog, match="larger than 1 MiB"):
        load_model_overrides(path)
    _assert_invalid_catalog_boundary(tmp_path)


def _assert_invalid_catalog_boundary(root):
    with pytest.raises(InvalidModelCatalog):
        ModelRegistry.for_state_root(root)
    with pytest.raises(ToolError) as error:
        model_catalog_path(root)
    assert error.value.code == "policy_unavailable"
    assert error.value.details["reason"] == "model_catalog_invalid"


def test_catalog_symlink_to_cached_regular_file_is_rejected(tmp_path):
    target = tmp_path / "valid.toml"
    target.write_text(_OVERRIDE)
    assert ModelRegistry.load(target).lookup("deepseek-v5-flash")
    path = tmp_path / "model-catalog.toml"
    path.symlink_to(target)
    for load, arg in ((ModelRegistry.for_state_root, tmp_path), (ModelRegistry.load, path),
                      (load_model_overrides, path)):
        with pytest.raises(InvalidModelCatalog):
            load(arg)
