import hashlib
import json
from decimal import Decimal

import pytest

from chancery.usage.pricing import Pricing, aggregate


AT = "2026-11-13T01:00:00Z"
DSH = {"billing_method": "api_equivalent", "route": "standard", "native_time_line": 17}
CLAUDE = {"billing_method": "api_equivalent", "route": "global", "tier": "standard", "speed": "standard"}
DSH_PARTS = {
    "input_tokens": 5612, "total_tokens": 5621, "output_tokens": 9,
    "uncached_input_tokens": 364, "cache_read_tokens": 5248, "cache_write_tokens": 0,
}
CLAUDE_PARTS = {
    "uncached_input_tokens": 10, "cache_creation_input_tokens": 5, "cache_write_5m_tokens": 2,
    "cache_write_1h_tokens": 3, "cache_read_tokens": 20, "output_tokens": 7,
}


@pytest.mark.parametrize("model", ["k3.2-flash", "kimi-code/k3.2-flash"])
def test_kimi_flash_uncached_cached_and_output_price(model):
    parts = {"input_tokens": 3000, "uncached_input_tokens": 1000, "cache_read_tokens": 2000, "output_tokens": 100}
    dims = {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}
    quote = Pricing().price("kimi", model, AT, parts, dims)
    assert quote["rates_usd_per_million"] == {
        "uncached_input_tokens": "0.30", "cache_read_tokens": "0.006", "output_tokens": "1.20",
    }
    assert Decimal(quote["cost_usd"]) == Decimal("0.000432")


@pytest.mark.parametrize(("at", "tier"), [
    ("2026-11-13T00:59:59.999999Z", "off_peak"),
    (AT, "peak"),
    ("2026-11-13T03:59:59.999999Z", "peak"),
    ("2026-11-13T04:00:00Z", "off_peak"),
    ("2026-11-13T14:00:00+08:00", "peak"),
    ("2026-11-13T10:00:00Z", "off_peak"),
    ("2026-11-14T01:00:00Z", "off_peak"),
    ("2026-10-07T01:00:00Z", "off_peak"),
    ("2026-10-08T01:00:00Z", "peak"),
    ("2027-01-01T01:00:00Z", "off_peak"),
    ("2027-01-08T01:00:00Z", "peak"),
    ("2027-02-08T01:00:00Z", "off_peak"),
    ("2028-01-08T01:00:00Z", "unknown"),
])
def test_frozen_dsh_calendar_and_cost(at, tier):
    result = Pricing().price("dsh", "deepseek-v4-pro", at, DSH_PARTS, DSH, time_basis="llm/retry-started")
    assert result["time_tier"] == tier
    assert result["native_time_line"] == 17 and result["native_time_basis"] == "llm/retry-started"
    assert result["cost_usd"] == {"peak": "0.000747032", "off_peak": "0.000373516", "unknown": None}[tier]
    assert bool(result["unknown_limits"]) == (tier == "unknown")


def test_dsh_cache_miss_uses_total_or_native_split_without_double_charging():
    pricing = Pricing()
    total = DSH_PARTS | {"uncached_input_tokens": 300, "cache_write_tokens": None}
    split = DSH_PARTS | {"uncached_input_tokens": 300, "cache_write_tokens": 64, "total_tokens": None}
    def quote(parts):
        return pricing.price("dsh", "deepseek-flash", AT, parts, DSH)

    assert quote(total)["cost_usd"] == quote(split)["cost_usd"] == "0.000151488"
    unknown = quote(total | {"total_tokens": None})
    assert unknown["cost_usd"] is None and "missing or invalid uncached_input_tokens" in unknown["unknown_limits"]
    conflict = quote(total | {"cache_write_tokens": 65})
    assert conflict["cost_usd"] is None and "DeepSeek total contradicts input components" in conflict["unknown_limits"]
    assert aggregate((quote(total), unknown))["native_time_tiers"] == {"peak": 2}


def test_claude_ttl_and_haiku_prompt_boundary():
    pricing = Pricing()
    short = CLAUDE_PARTS | {"uncached_input_tokens": 99_975}
    long = short | {"uncached_input_tokens": 99_976}
    base = pricing.price("claude-code", "claude-opus-5-5-20261113", AT, CLAUDE_PARTS, CLAUDE)
    assert base["cost_usd"] == "0.000218"
    assert base["component_cost_usd"]["cache_write_5m_tokens"] == "0.00001"
    assert base["component_cost_usd"]["cache_write_1h_tokens"] == "0.000024"
    first = pricing.price("claude-code", "claude-haiku-5-5", AT, short, CLAUDE)
    second = pricing.price("claude-code", "claude-haiku-5-5", AT, long, CLAUDE)
    assert first["rates_usd_per_million"]["uncached_input_tokens"] == "0.10"
    assert second["rates_usd_per_million"]["uncached_input_tokens"] == "0.50"
    unregistered = pricing.price("claude-code", "claude-opus-5-500-20261113", AT, CLAUDE_PARTS, CLAUDE)
    assert unregistered["cost_usd"] is None


def test_pricing_issues_leave_settled_neighbor_amount_and_explicit_zero():
    pricing = Pricing()
    def quote(model, at, parts, dims=CLAUDE, **kw):
        return pricing.price("claude-code", model, at, parts, dims, **kw)

    base = quote("claude-opus-5-5", AT, CLAUDE_PARTS)
    unknown = quote("claude-opus-5-5", AT, CLAUDE_PARTS, CLAUDE | {"speed": "fast"})
    assert unknown["cost_usd"] is None
    assert unknown["unknown_limits"] == ["explicit non-standard speed requires its own price"]
    invalid = quote("claude-opus-5-5", AT, CLAUDE_PARTS | {"cache_write_1h_tokens": True})
    assert invalid["unknown_limits"] == ["missing or invalid cache_write_1h_tokens"]
    ttl_conflict = quote("claude-opus-5-5", AT, CLAUDE_PARTS | {"cache_creation_input_tokens": 4})
    assert ttl_conflict["cost_usd"] is None
    assert ttl_conflict["unknown_limits"] == ["cache creation total contradicts TTL partitions"]
    supplied_issue = quote("claude-opus-5-5", AT, CLAUDE_PARTS, issues=["conflicting evidence"])
    assert supplied_issue["cost_usd"] is None and supplied_issue["reported_cost_usd"] == "0"
    zero = quote("local", None, dict.fromkeys(CLAUDE_PARTS, 0))
    assert zero["non_billable"] and zero["cost_usd"] == "0"
    incomplete = aggregate((base, unknown, zero))
    assert incomplete["cost_usd"] is None and incomplete["unpriced_records"] == 1
    assert incomplete["reported_cost_usd"] == "0.000218" and incomplete["reported_credits"] == "0.005450"


def _document(schema, **body):
    return dict(schema="agent-chancery-" + schema + "/v1", version="test-v1", retrieved_on="2026-11-14",
                sources={"example": "https://example.com/price"}, **body)


def _write(path, data):
    raw = json.dumps(data, indent=2).encode("utf-8") + b"\n"
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


def test_custom_files_hashes_calendar_and_half_open_rate_boundaries(tmp_path):
    price_file, calendar_file = tmp_path / "prices.json", tmp_path / "calendar.json"
    components = dict.fromkeys(("uncached_input_tokens", "cache_read_tokens", "output_tokens"), "1")
    start, boundary = "2026-11-13T00:00:00Z", "2026-11-13T01:00:00Z"
    rate = dict(provider="dsh", model="model", billing_method="api_equivalent", route="standard",
                tier="peak", currency="USD", per_tokens=100, valid_from=start, valid_until=boundary,
                components=components, source="example")
    second = rate | {"valid_from": boundary, "valid_until": None, "per_tokens": 10}
    table = _document("price-table", model_aliases={"dsh": {"alias": "model"}}, rates=[rate, second])
    calendar = _document("calendar", timezone="America/Toronto", years=[2026], holidays=[],
                         peak_windows=[{"weekdays": [3], "start": "19:00", "end": "21:00"}])
    price_hash = _write(price_file, table)
    cal_hash = _write(calendar_file, calendar)
    pricing = Pricing(price_file, calendar_file)
    assert pricing.versions == {
        "price_table": {"version": "test-v1", "sha256": price_hash},
        "calendar": {"version": "test-v1", "sha256": cal_hash},
    }
    def quote(at):
        return pricing.price("dsh", "alias", at, DSH_PARTS, DSH)

    assert quote("2026-11-12T23:59:59Z")["cost_usd"] is None
    assert quote(start)["cost_usd"] == "56.21"
    assert quote("2026-11-13T00:59:59.999999Z")["cost_usd"] == "56.21"
    assert quote(boundary)["cost_usd"] == "562.1"
    assert quote("2026-11-13T02:00:00Z")["time_tier"] == "off_peak"

    _write(price_file, table | {"rates": [rate, second, second]})
    overlap = Pricing(price_file, calendar_file).price("dsh", "model", boundary, DSH_PARTS, DSH)
    assert overlap["cost_usd"] is None and overlap["unknown_limits"] == ["multiple matching price rates"]

    _write(price_file, table | {"rates": [rate | {"valid_from": "2026-11-13T00:00:00"}]})
    with pytest.raises(ValueError, match="timezone"):
        Pricing(price_file, calendar_file)


def test_custom_precision_and_billing_method(tmp_path):
    path = tmp_path / "prices.json"
    rate_value = "1000000000000000000000000000001.693"
    rate = dict(provider="kimi", model="example", billing_method="api_equivalent", route="standard",
                tier="standard", currency="USD", per_tokens=10,
                components={"output_tokens": rate_value}, source="example")
    _write(path, _document("price-table", rates=[rate]))
    pricing = Pricing(path)
    dims = {key: rate[key] for key in ("billing_method", "route", "tier")}
    parts = {"output_tokens": 10}
    result = pricing.price("kimi", "example", AT, parts, dims)
    assert Decimal(result["cost_usd"]) == Decimal(rate_value)
    doubled = aggregate((result, result))
    assert Decimal(doubled["cost_usd"]) == Decimal("2000000000000000000000000000003.386")
    assert Decimal(doubled["credits"]) == Decimal("50000000000000000000000000000084.650")
    unknown = pricing.price("kimi", "example", AT, parts, dims | {"billing_method": None})
    assert unknown["unknown_limits"] == ["unknown billing method"]


@pytest.mark.parametrize("suffix", ["", "-low", "-medium", "-high", "-xhigh"])
def test_helium_prices(suffix):
    parts = dict(input_tokens=1000, uncached_input_tokens=900, cache_read_tokens=100, output_tokens=100)
    billing = dict(billing_method="api_equivalent", route="global", tier="standard")
    result = Pricing().price("agy", "gemini-helium" + suffix, AT, parts, billing)
    assert result["rates_usd_per_million"] == {
        "uncached_input_tokens": "1.50", "cache_read_tokens": "0.075", "output_tokens": "7.50",
    }
