"""Installed CLI and MCP coverage with isolated Mode B roots."""

from decimal import Decimal
import json

import pytest

from chancery.state.generation import open_state
from chancery.state.modeb_store import UsageUnit
from chancery.policy.store import inspect_policy_state
from chancery.usage.callers import codex
from chancery.usage.pricing import Pricing
from chancery.usage.report import price_unit
from tests.contract.test_dsh_cost import _clock, _json
from tests.contract.test_usage import codex_frontier, codex_header, jsonl
from tests.fixtures.modeb_policy import publish_fixture_policy


def _context(tier, turn="one", model="gpt-6.2-sol"):
    return {"type": "turn_context", "payload": {"turn_id": turn, "model": model, "service_tier": tier}}


@pytest.mark.parametrize("tier", ["default", None])
def test_codex_caller_manifest_and_ledger_share_turn_context(lab, tmp_path, tier):
    from tests.contract.test_usage import cli_json, manifest, manifest_phase, report

    caller = [codex_header(), _context(tier), codex_frontier(90, 10, cache=64), codex_frontier(140, 18, cache=98)]
    manifest(tmp_path, manifest_phase(tmp_path, "price", caller=caller))
    offline = report(lab, tmp_path)["runs"][0]["caller_usage"][0]["pricing"]["records"]
    cli_json(lab, "import", "--manifest", "input.json", "--evidence-root", tmp_path, "--state-dir", lab.root)
    ledger = _json(lab, "usage", "report", "--provider", "codex")["records"]
    for rows in (offline, [record["pricing"] for record in ledger]):
        assert [row["cost_usd"] for row in rows] == ["0.0001584", "0.0001154"]
        assert [row["token_components"]["uncached_input_tokens"] for row in rows] == [26, 16]
        assert all(row["dimension_sources"]["tier"] == "native" for row in rows)


@pytest.mark.parametrize("tier", [True, "", "bad\ntier", "x" * 129, "token=private"])
def test_codex_invalid_tier_cannot_fall_back_to_reference(tier):
    raw = jsonl([codex_header(), _context(tier), codex_frontier(90, 10, cache=64)])
    [unit] = codex(raw, "caller.jsonl").units
    assert unit.dimensions["tier"] is None
    assert price_unit(Pricing(), "codex", unit)["cost_usd"] is None


def test_codex_conflicts_are_scoped_to_one_turn():
    raw = jsonl([codex_header(), _context("default"), _context("priority", model="gpt-6-luna"),
                 _context("default"), codex_frontier(90, 10, cache=64),
                 _context(None, "two", "gpt-6-luna"), codex_frontier(140, 18, cache=98)])
    first, second = codex(raw, "caller.jsonl").units
    assert first.model is first.dimensions["tier"] is None
    assert price_unit(Pricing(), "codex", first)["cost_usd"] is None
    assert second.model == "gpt-6-luna" and second.dimensions["tier"] == "standard"


def test_codex_start_binds_anonymous_context_and_rejects_conflicting_tier_aliases():
    start = {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "one"}}
    context = _context("default")
    del context["payload"]["turn_id"]
    context["payload"]["serviceTier"] = "priority"
    frontier = codex_frontier(90, 10, cache=64)
    frontier["payload"]["turn_id"] = "one"
    [unit] = codex(jsonl([codex_header(), start, context, frontier]), "caller.jsonl").units
    assert unit.model == "gpt-6.2-sol" and unit.dimensions["tier"] is None
    assert price_unit(Pricing(), "codex", unit)["cost_usd"] is None


@pytest.mark.parametrize("boundary", ["task_started", "turn_started", "task_complete", "turn_aborted", "mismatch"])
def test_codex_turn_boundaries_drop_old_context(boundary):
    rows = [codex_header(), _context("default"), codex_frontier(90, 10, cache=64)]
    next_count = codex_frontier(140, 18, cache=98)
    if boundary == "mismatch":
        next_count["payload"]["turn_id"] = "two"
    else:
        rows.append({"type": "event_msg", "payload": {"type": boundary}})
    first, second = codex(jsonl([*rows, next_count]), "caller.jsonl").units
    assert first.model == "gpt-6.2-sol" and first.dimensions["tier"] == "standard"
    assert second.model is None and "tier" not in second.dimensions


@pytest.mark.parametrize("extra", [{"cache_write_input_tokens": 1}, {"cache_write_input_tokens": None},
                                   {"cache_write_tokens": 0, "cache_write_input_tokens": 1},
                                   {"cache_creation_input_tokens": 1}, {"cache_write": 1}, {"cached_input": 63},
                                   {"cache_read_input_tokens": 63}])
def test_codex_explicit_writes_and_conflicting_counters_are_unpriced(extra):
    frontier = codex_frontier(90, 10, cache=64)
    frontier["payload"]["info"]["total_token_usage"].update(extra)
    [unit] = codex(jsonl([codex_header(), _context("default"), frontier]), "caller.jsonl").units
    quote = price_unit(Pricing(), "codex", unit)
    assert quote["cost_usd"] is None
    if len(extra) == 1 and extra.get("cache_write_input_tokens") == 1:
        assert "unsupported_cache_creation" in quote["unknown_limits"]


def test_cold_wal_override_and_read_only_display(default_lab):
    lab = default_lab
    env = _clock(lab)
    policy = b"""schema=1
[delegation.pricing]
multiplier="2"
[delegation.pricing.fx]
usd_to_cny="7.01"
as_of="2026-11-01"
source="fixture"
[delegation.budget.dsh]
max_cost_usd_24h="9"
"""
    publish_fixture_policy(lab.root, policy)
    table = {"schema": "agent-chancery-price-table/v1", "version": "cold-override", "retrieved_on": "2026-11-01",
             "sources": {"test": "https://example.com/price"}, "rates": [{
                 "provider": "dsh", "model": "deepseek-v4-flash", "billing_method": "api_equivalent",
                 "route": "standard", "tier": "peak", "currency": "USD", "per_tokens": 1000000, "source": "test",
                 "components": {"uncached_input_tokens": "3.1", "cache_read_tokens": "0", "output_tokens": "0"},
             }]}
    (lab.root / "pricing-override.json").write_text(json.dumps(table))
    (lab.root / "pricing-override.json").chmod(0o600)
    with open_state(lab.root) as state, state.read() as pinned:
        pinned.execute("SELECT COUNT(*) FROM usage_ledger").fetchone()
        with state.write() as tx:
            tx.apply_usage(UsageUnit("test", "unit", "unit", "dsh-v4", "settled", 1,
                                     {"total": 1000000, "cache_read": 0, "output": 0},
                                     {"provider": "dsh", "billing_dimensions": {
                                         "billing_method": "api_equivalent", "route": "standard"}},
                                     native_us=1794535200000000, model="deepseek-v4-flash"))
            tx.apply_usage(UsageUnit("test", "scope", "scope", "dsh-v4", "settled", 1,
                                     basis={"provider": "dsh", "selected": ["unit:unit"]}))
        path = inspect_policy_state(lab.root, lambda _, db: db.execute("PRAGMA database_list").fetchone()[2])
        assert "ch-state-read." in path
        show = _json(lab, "policy", "show", env=env)
        control = _json(lab, "control", "--json", "--compact", env=env)
        assert control["contract_version"] == "control-plane/1"
        budget = show["cost_budget"]
        assert budget["price_version"] == "cold-override"
        assert control["recent_usage"]["dsh"]["cost_budget"]["windows"]["24h"]["accounted_usd"] == "3.1"
        window = budget["windows"]["24h"]
        assert window["cost_basis"] == "base" and window["adjusted_accounted_usd"] == "6.2"
        assert window["display_accounted"] == "21.731" and window["fx_source"] == "fixture"
        options = ("--currency", "USD", "--multiplier", "3", "--fx-rate", "8")
        preview = _json(lab, "policy", "budget", "dsh", "--cost-basis", "adjusted", "--json", *options, env=env)
        assert not preview["applied"] and preview["cost_budget"]["windows"]["24h"]["state"] == "exhausted"
        read = _json(lab, "policy", "show", *options, env=env)
        assert read["cost_budget"]["windows"]["24h"]["display_accounted"] == "3.1"
        report = _json(lab, "usage", "report", *options, env=env)["totals"]["pricing"]
        assert report["cost_usd"] == "3.1" and report["display_cost"] == "9.3"
        assert report["fx_source"] == "cli" and report["multiplier_source"] == "cli"
        assert _json(lab, "policy", "show", env=env)["cost_budget"] == budget
    assert (lab.root / "policy.toml").read_bytes() == policy


def test_no_limit_usage_cost_and_compact_quota(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    mcp = lab.serve(client_name="claude-code")
    quota = mcp.call("info", section="quota", provider="dsh")["quotas"]["dsh"]
    assert "cost_budget" not in quota and quota["pricing"]["display_currency"] == "CNY"
    cost = quota["usage_cost"]["windows"]["24h"]
    assert cost["fx_rate"] == "6.6808" and Decimal(cost["display_cost"]) == 0
    compact = _json(lab, "quota", "--json", "--compact", "--provider", "dsh")
    assert compact["quotas"]["dsh"]["usage_cost"]["windows"]["24h"]["fx_rate"] == "6.6808"
    assert mcp.close() == 0


def test_kimi_manifest_and_import_share_native_dimensions(lab, tmp_path):
    from tests.contract.test_usage import (
        attach_delegate, caller_call, cli_json, delegate_row, kimi_wire, manifest, manifest_phase, report,
    )

    phase = manifest_phase(tmp_path, "price", [caller_call("kimi", "kimi")])
    wire = kimi_wire(0)
    wire[2]["model"] = "kimi-code/k3.1-pro"
    attach_delegate(tmp_path, phase, "kimi", wire)
    manifest(tmp_path, phase)
    offline = report(lab, tmp_path, "input.json", "--currency", "USD", "--multiplier", "2")
    [unit] = delegate_row(offline["runs"][0], "kimi")["pricing"]["records"]
    assert unit["cost_usd"] == "0.0406532" and unit["dimension_sources"]["tier"] == "reference_assumption"
    assert Decimal(unit["display_cost"]) == Decimal(unit["cost_usd"]) * 2
    cli_json(lab, "import", "--manifest", "input.json", "--evidence-root", tmp_path, "--state-dir", lab.root)
    [row] = _json(lab, "usage", "report", "--provider", "kimi")["records"]
    assert row["pricing"]["cost_usd"] == unit["cost_usd"]
    assert row["pricing"]["display_currency"] == "CNY"


def test_apply_only_persists_budget_options(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    patch = ("policy", "budget", "kimi", "--max-cost-usd-24h", "5", "--cost-basis", "adjusted", "--json")
    overrides = ("--fx-rate", "7.8", "--currency", "USD", "--multiplier", "13")
    preview = _json(lab, *patch, *overrides)
    applied = _json(lab, *patch, *overrides, "--expected-revision", preview["base_revision"], "--apply")
    assert applied["pricing"]["multiplier"] == "13"
    read = _json(lab, "policy", "budget", "kimi", "--currency", "CNY", "--json")
    assert read["pricing"]["multiplier"] == "1.0" and read["pricing"]["fx"]["usd_to_cny"] == "6.6808"
    assert read["cost_budget"]["windows"]["24h"]["cost_basis"] == "adjusted"
    assert read["delegation"]["pricing"]["display_currency"] == "CNY"
    assert b"[delegation.pricing" not in (lab.root / "policy.toml").read_bytes()
