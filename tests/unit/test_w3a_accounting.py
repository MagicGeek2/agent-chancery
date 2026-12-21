"""Offline normalization, settlement parity, monetary precision and routing."""

from argparse import Namespace
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import json
from unittest.mock import Mock

import pytest

from chancery.agents.quota import Group, QuotaSnapshot, Window, public_groups, window_history
from chancery.common import utc_microseconds
from chancery.policy.capabilities import RouteCandidate, _stage2_rank_key
from chancery.policy.cli import _change
from chancery.policy.config import Budget, InvalidPolicy, parse_policy
from chancery.policy.gate import candidate
from chancery.state.generation import open_state
from chancery.state.modeb_store import UsageUnit
from chancery.usage.budget import policy_usage
from chancery.usage.modeb import grok_prompt_usage, ledger_entries
from chancery.usage.normalization import normalize
from chancery.usage.pricing import Pricing, aggregate
from test_modeb_cli_inspectors import _bind, _reserve


NOW = datetime(2026, 11, 13, 2, tzinfo=UTC)
STAMP = utc_microseconds(NOW)
PARTS = {"total_tokens": 120, "input_tokens": 100, "cache_read_input_tokens": 60,
         "output_tokens": 20, "cache_write_input_tokens": 0}
KIMI = "kimi-code/k3.1-pro"
GPT = "gpt-6.2-sol"
CONFIG = b"""schema=1
[delegation.pricing]
multiplier=1.5
[delegation.pricing.providers.kimi]
multiplier="0.8"
[delegation.pricing.providers.kimi.models."k3.1-pro"]
multiplier=0.650000000001
"""


def quote(provider="kimi", model=KIMI, parts=PARTS, dims=None, *, pricing=None, **kwargs):
    kind = {"codex": "codex_token_usage", "kimi": "kimi-wire", "agy": "acp_prompt_usage", "grok": "grok-acp"}
    return normalize(provider, model, STAMP, "fixture", parts, dims or {}, source_kind=kind[provider],
                     state="settled", **kwargs).quote(pricing or Pricing())


@pytest.mark.parametrize("size,calls,rate", [(272000, 2, "2"), (272001, 1, "4"), (272001, 2, None),
                                              (272001, None, None), (272001, True, None)])
def test_codex_bracket(size, calls, rate):
    parts = {"input_tokens": size, "cached_input_tokens": 1000, "cache_write_input_tokens": 0,
             "output_tokens": 20, "total_tokens": size + 20}
    row = quote("codex", GPT, parts, {"model_calls": calls})
    assert row["token_components"]["uncached_input_tokens"] == size - 1000
    if rate:
        assert row["cost_usd"] and row["rates_usd_per_million"]["uncached_input_tokens"] == rate
    else:
        assert row["cost_usd"] is None and "ambiguous_request_price_bracket" in row["unknown_limits"]
        assert row["component_cost_usd"] == row["rates_usd_per_million"] == {}
    assert quote("codex", GPT, parts, {"request_level": True})["cost_usd"]


@pytest.mark.parametrize("extra", [{"cached_input_tokens": 5}, {"cache_read_input_tokens": 105},
                                   {"reasoning_tokens": 21}, {"cache_write_input_tokens": 1},
                                   {"total": 119}, {"output": -1}])
def test_codex_invalid_partitions(extra):
    assert quote("codex", GPT, PARTS | extra)["cost_usd"] is None


def test_codex_preexisting_import_with_omitted_writes():
    parts = {"input_tokens": 90, "cached_input_tokens": 64, "output_tokens": 10, "total_tokens": 100}
    for kind in ("codex-rollout", "codex_token_usage"):
        evidence = normalize("codex", GPT, STAMP, "fixture", parts, {}, source_kind=kind, state="settled")
        assert evidence.parts["uncached_input_tokens"] == 26
        assert evidence.quote(Pricing())["cost_usd"] == "0.0001584"


def test_bound_model_and_reroute():
    binding = {"operation_id": "op", "connection_id": "connection"}
    fact = {"native_ref": binding, "source": "settings", "level": "server_reported", "value": GPT}
    config = {"effective": {"model": fact}, "requested": {"model": "gpt-6-luna"}}
    assert quote("codex", None, config=config, binding=binding)["cost_usd"]
    assert quote("codex", None, config=config, binding={"operation_id": "other"})["cost_usd"] is None
    fact.update(value=None, reason="model_reroute_conflict")
    assert "model_reroute_conflict" in quote("codex", GPT, config=config, binding=binding)["unknown_limits"]


def test_agy_partitions_and_native_dimensions():
    def price(extra):
        return quote("agy", "claude-opus-5-5", PARTS | extra)
    assert price({})["cost_usd"]
    writes = {"cache_write_input_tokens": 5}
    assert "unknown_cache_creation_ttl" in price(writes)["unknown_limits"]
    split = writes | {"cache_creation_5m_input_tokens": 2, "cache_creation_1h_input_tokens": 3}
    assert price(split)["component_cost_usd"]["cache_write_1h_tokens"] == "0.000024"
    assert price(split | {"input_tokens": 35})["cost_usd"] == price(split)["cost_usd"]
    assert price(split | {"total_tokens": 121})["cost_usd"] is None
    assert quote(dims={"tier": "priority"})["cost_usd"] is None
    assert quote(parts=PARTS | writes)["cost_usd"] is None
    assert quote()["dimension_sources"]["route"] == "reference_assumption"
    assert quote(dims={"route": "global"})["dimension_sources"]["route"] == "native"
    assert quote()["cost_usd"] == "0.000292"


def test_grok_aggregate_and_invalid_totals():
    usage = {"inputTokens": 300000, "cachedReadTokens": 100000, "outputTokens": 100,
             "totalTokens": 300100, "modelCalls": 3, "modelId": "grok-4.6"}
    for patch in ({}, {"totalTokens": 3}, {"modelCalls": False}, {"reasoningTokens": 101}):
        parts, model, dims = grok_prompt_usage({"_meta": {"usage": usage | patch}})
        row = quote("grok", model, parts, dims)
        assert bool(row["cost_usd"]) == (not patch)
        assert parts["total_tokens"] == (None if patch else 300100)


def test_budget_preview_with_legacy_namespace(tmp_path, capsys):
    root = tmp_path / "state"
    with open_state(root):
        pass
    _change(root, Namespace(policy_command="budget", provider="kimi", apply=False, clear=False,
                            json=True, max_runs_5h=10))
    preview = json.loads(capsys.readouterr().out)
    assert not preview["applied"] and preview["proposed"]["delegation"]["budget"]["kimi"]["max_runs_5h"] == 10


@pytest.mark.parametrize("body", ['display_currency="EUR"', 'multiplier=0', 'multiplier=true', 'multiplier=nan',
                                  'multiplier=inf', 'multiplier=1e20', 'multiplier=1e-13', 'fx.usd_to_cny=-1',
                                  'fx.extra=4', 'providers.kimi.models."gpt-6.2-sol".multiplier=2',
                                  'providers.other.multiplier=1', 'providers.kimi.foo=1',
                                  'providers.kimi.models."k3.1-pro".foo=2'])
def test_strict_policy(body):
    with pytest.raises(InvalidPolicy):
        parse_policy(f"schema=1\n[delegation.pricing]\n{body}".encode())


def test_precision_precedence_and_partial_aggregate():
    prefs = parse_policy(CONFIG).pricing
    pricing = Pricing(preferences=prefs)
    with localcontext() as context:
        context.prec = 3
        model = quote(pricing=pricing)
        provider = quote(model="k3.1-pro-highspeed", pricing=pricing)
        global_row = quote("codex", GPT, pricing=pricing)
        total = aggregate([model, provider, global_row])
        partial = aggregate([total, quote(model="missing", pricing=pricing)])
        override = prefs.preview(currency="USD", fx_rate="7", multiplier="2")
        cli = quote(pricing=Pricing(preferences=override))
    assert [r["multiplier_source"] for r in (model, provider, global_row, cli)] == ["model", "provider", "global", "cli"]
    assert model["fx_source"] == "Federal Reserve H.10" and model["fx_as_of"] == "2026-12-11"
    assert Decimal(model["display_cost"]) == Decimal("0.000292") * Decimal("0.650000000001") * Decimal("6.6808")
    assert cli["display_cost"] == cli["adjusted_cost_usd"] == "0.000584"
    assert cli["fx_rate"] == "7" and cli["fx_as_of"] is None and cli["display_basis"] == "native"
    assert total["cost_multiplier"] is None and len(total["multiplier_breakdown"]) == 3
    assert partial["cost_usd"] is partial["display_cost"] is partial["adjusted_cost_usd"] is None
    assert partial["reported_display_cost"] == total["display_cost"]


@pytest.mark.parametrize("basis", ["base", "adjusted"])
def test_report_budget_parity_and_journal_precedence(tmp_path, basis):
    policy = parse_policy(CONFIG + f'\n[delegation.budget.kimi]\nmax_cost_usd_24h="0.00025"\ncost_basis="{basis}"'.encode())
    with open_state(tmp_path / "state") as state:
        task = _reserve(state, "pricing", tmp_path, stamp=STAMP)
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            for key, kind, parts, stamp in (
                ("acp", "acp_prompt_usage", PARTS, STAMP),
                ("journal", "kimi-wire", PARTS, STAMP),
                ("aliases", "kimi-wire", PARTS | {"cache_read": 10}, STAMP),
                ("undated", "kimi-wire", PARTS, None),
            ):
                tx.apply_usage(UsageUnit("stream", key, "unit", kind, "settled", 1, parts,
                                         {"provider": "kimi"}, ref=ref, native_us=stamp, model=KIMI))
            tx.apply_usage(UsageUnit("stream", "incomplete", "scan", "provider", "partial", 1, ref=ref))
        with state.read() as db:
            rows, pending, _, _ = ledger_entries(db, {}, Pricing(preferences=policy.pricing))
            usage = policy_usage(db, policy, NOW, providers=["kimi"], state_root=state.root)["kimi"]
        assert len(rows) == 3 and len(pending) == 1 and usage["tokens_24h"] == 240
        assert rows[1]["pricing"]["cost_usd"] is rows[2]["pricing"]["cost_usd"] is None
        window = usage["cost_budget"]["windows"]["24h"]
        assert window["unpriced_or_unsettled"] == 3
        assert window["base_accounted_usd"] == rows[0]["pricing"]["cost_usd"]
        assert window["adjusted_accounted_usd"] == rows[0]["pricing"]["adjusted_cost_usd"]
        assert window["accounted_usd"] == window[basis + "_accounted_usd"]
        assert window["state"] == ("exhausted" if basis == "base" else "unknown")


def test_headroom_and_risk():
    quota = {"basis": "native_live", "freshness": "fresh",
             "groups": [{"state": "ok", "windows": [{"remaining_percent": 95}]}]}
    target = candidate("codex", GPT, None, quota, {"runs_5h": 9}, Budget(max_runs_5h=10))
    assert target.quota_state == "caution" and target.effective_headroom_percent == 10
    cost = {"state": "ok", "accounted_usd": "2", "limit_usd": "10"}
    usage = {"cost_budget": {"windows": {"24h": cost}}}
    target = candidate("codex", GPT, None, quota, usage, Budget(max_cost_usd_24h=Decimal(10)))
    assert target.effective_headroom_percent == 80
    other = RouteCandidate("other", "test", remaining_percent=60, quota_state="healthy")
    assert _stage2_rank_key(target, None) < _stage2_rank_key(other, None)
    cost.update(state="unknown", unpriced_or_unsettled=1)
    target = candidate("codex", GPT, None, quota, usage, None)
    assert target.quota_state == "unknown" and target.effective_headroom_percent == 80
    cost.update(accounted_usd="9")
    target = candidate("codex", GPT, None, quota, usage, None)
    assert target.quota_state == "caution" and target.effective_headroom_percent == 10
    cost.update(state="exhausted", accounted_usd="10")
    target = candidate("codex", GPT, None, quota, usage, None)
    assert target.blocker == "budget_exhausted" and target.effective_headroom_percent == 0


@pytest.mark.parametrize("offset", [0, -1])
def test_invalid_native_signal_cannot_restore_headroom(offset):
    def snapshot(stamp, remaining):
        return QuotaSnapshot("codex_rate_limits_read", datetime.fromtimestamp(stamp, UTC).isoformat(),
                             (Group("default", (Window("primary", 300, remaining, 1100, "scheduled"),), True),))
    history = window_history(snapshot(1000, 45))
    later = snapshot(1000 + offset, 98)
    groups = public_groups(later, 1000, history=window_history(later, history))
    assert groups[0]["state"] == "unknown" and not groups[0]["complete"]
    assert groups[0]["windows"][0]["remaining_percent"] is None
    assert candidate("codex", GPT, None, {"groups": groups}, {}, None, now=1000).effective_headroom_percent is None


@pytest.mark.parametrize("status", ["invalid", "clock_reversed", "before_start"])
def test_untrusted_projection_cannot_establish_healthy_group(status):
    snapshot = QuotaSnapshot("codex_rate_limits_read", NOW.isoformat(),
                             (Group("default", (Window("primary", 300, 95, 1100, "scheduled"),), True),))
    series = Mock()
    series.project.return_value = {"observed_at": 1000, "rate_status": status, "reset_state": "scheduled",
                                   "pace_state": "unknown"}
    [group] = public_groups(snapshot, 1000, history={("default", "primary"): series})
    assert group["state"] == "unknown" and not group["complete"]
    assert group["windows"][0]["remaining_percent"] is None


def test_codex_configuration_never_supplies_missing_occurrence_time(tmp_path):
    policy = parse_policy(b'schema=1\n[delegation.budget.codex]\nmax_cost_usd_24h=1')
    with open_state(tmp_path / "state") as state:
        task = _reserve(state, "pricing", tmp_path, provider="codex", stamp=STAMP)
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            tx.apply_usage(UsageUnit("stream", "codex", "unit", "codex_token_usage", "settled", 1, PARTS,
                                     {"provider": "codex"}, ref=ref))
            tx._db.execute("UPDATE turn SET config=replace(replace(config, 'fixture-model', ?), 'normal', 'standard')",
                           (GPT,))
        with state.read() as db:
            [record], _, _, _ = ledger_entries(db, {}, Pricing())
            usage = policy_usage(db, policy, NOW, providers=["codex"], state_root=state.root)
        assert record["model"] == GPT and record["native_at"] is None
        assert record["pricing"]["cost_usd"] is None
        assert "missing_usage_time" in record["pricing"]["unknown_limits"]
        assert usage["codex"]["cost_budget"]["windows"]["24h"]["state"] == "unknown"


def test_candidate_group_and_invalid_percentages():
    groups = [{"group": "gemini", "state": "ok", "windows": [{"remaining_percent": 75}]},
              {"group": "claude_gpt", "state": "low_remaining", "windows": [{"remaining_percent": 4}]}]
    quota = {"freshness": "fresh", "basis": "native_live", "groups": groups}
    target = candidate("agy", "gemini-4-neon", None, quota, {"tokens_5h": 30}, Budget(max_tokens_5h=100))
    assert target.effective_headroom_percent == 70 and target.quota_state == "healthy"
    for value in (True, -1, 101, float("nan")):
        groups[0]["windows"][0]["remaining_percent"] = value
        target = candidate("agy", "gemini-4-neon", None, quota, {}, None)
        assert target.effective_headroom_percent is None and target.quota_state == "unknown"
