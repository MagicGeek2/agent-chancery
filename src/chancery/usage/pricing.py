"""Offline, versioned prices for native settlement records."""

from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import date
from decimal import MAX_EMAX, MIN_EMIN, Decimal, DefaultContext, Inexact, InvalidOperation, localcontext
from pathlib import Path
from zoneinfo import ZoneInfo

from chancery.agents.models import ModelRegistry, canonical_model_id
from chancery.policy.config import PricingPreferences
from chancery.state import CALENDAR_OVERRIDE_FILE, PRICING_OVERRIDE_FILE
from .source import canonical, count, instant, load_json, require, sha, sum_complete, text

_VERSION = "2026-12-15-v0.4.0"
_RETRIEVED = "2026-12-15"
_ANTHROPIC = "https://platform.claude.com/docs/en/about-claude/pricing"
_DEEPSEEK = "https://api-docs.deepseek.com/quick_start/pricing/"
_OPENAI = "https://openai.com/api/pricing/"
_GOOGLE = "https://ai.google.dev/gemini-api/docs/pricing"
_XAI = "https://docs.x.ai/developers/models/grok-4.6"
_MOONSHOT = "https://platform.moonshot.ai/docs/pricing/chat"
_HOLIDAYS = "https://www.beijing.gov.cn/fuwu/bmfw/sy/jrts/202511/t20251104_4258838.html"
_HOLIDAYS_2027 = "https://www.gov.cn/zhengce/content/202611/content_7085101.htm"
_DEEPSEEK_CNY = "https://api-docs.deepseek.com/zh-cn/quick_start/pricing/"
_BASIS = "API-equivalent token cost; account not reconciled"
_PRICE_SCHEMA = "agent-chancery-price-table/v1"
_CNY_PRICE_SCHEMA = "agent-chancery-cny-price-table/v1"
_CALENDAR_SCHEMA = "agent-chancery-calendar/v1"
_CLAUDE = "claude-code"
_METHOD = "api_equivalent"
_TTL_PARTS = ("cache_creation_input_tokens", "cache_write_5m_tokens", "cache_write_1h_tokens")
_CLAUDE_BILLED = ("uncached_input_tokens", *_TTL_PARTS[1:], "cache_read_tokens", "output_tokens")
_DSH_BILLED = ("uncached_input_tokens", "cache_read_tokens", "output_tokens")
_TOKEN_BILLED = _DSH_BILLED
_RATE_KEY = ("provider", "model", "billing_method", "route", "tier")
_FROZEN_SOURCES = {_CLAUDE: _ANTHROPIC, "dsh": _DEEPSEEK, "codex": _OPENAI, "kimi": _MOONSHOT, "grok": _XAI}
_UNKNOWN_MODELS = {_CLAUDE: "unknown Anthropic model price", "dsh": "unknown DeepSeek model price",
                   "codex": "unknown OpenAI model price", "kimi": "unknown Moonshot model price",
                   "grok": "unknown xAI model price", "agy": "unknown agy model price"}
_NO_RATE = "no matching price rate"
_MILLION = 1_000_000
# OpenAI long-context pricing starts above this many prompt tokens.
_GPT6_STANDARD_PROMPT = 272_000


def _is_anthropic(provider, model):
    return provider == _CLAUDE or (
        provider == "agy" and isinstance(model, str) and model.startswith("claude-"))


def _frozen(schema, sources, **body):
    # Canonical UTF-8 bytes keep each embedded version and its reported hash reproducible.
    return canonical(dict(schema=schema, version=_VERSION, retrieved_on=_RETRIEVED, sources=sources, **body)).encode()


def _frozen_rate(provider, model, route, tier, keys, prices, source, *, currency="USD", **limits):
    return dict(provider=provider, model=model, billing_method=_METHOD, route=route, tier=tier,
                valid_from=None, valid_until=None, currency=currency, per_tokens=_MILLION,
                components=dict(zip(keys, prices)), source=source, **limits)


def _registry_aliases(provider, families):
    """Metadata aliases and wire IDs that the model registry assigns to these priced families."""
    aliases = {}
    for entry in ModelRegistry.builtin().entries:
        if entry.family in families and (not entry.providers or provider in entry.providers):
            for name in (entry.id, *entry.aliases, *entry.wire_ids):
                if name != entry.family:
                    aliases[name] = entry.family
    return aliases


def _frozen_prices():
    claude = (
        ("opus-5-5", ("4", "5", "8", ".20", "20"), {}),
        ("sonnet-5-5", ("2", "2.50", "4", ".10", "10"), {}),
        ("fable-5-2", ("8", "10", "16", ".20", "40"), {}),
        ("haiku-5-5", (".10", ".125", ".20", ".01", ".50"), {"max_input_tokens": 100_000}),
        ("haiku-5-5", (".50", ".625", "1", ".05", "2.50"), {"min_input_tokens": 100_001}),
    )
    # Anthropic models cost the same through Claude Code and agy.
    rates = [_frozen_rate(provider, "claude-" + name, "global", "standard", _CLAUDE_BILLED, prices, "anthropic",
                          **limits)
             for provider in (_CLAUDE, "agy") for name, prices, limits in claude]
    dated = {_CLAUDE: sorted({row["model"] for row in rates if row["provider"] == _CLAUDE})}
    for model, peak, off_peak in (("deepseek-v4-flash", (".3", ".006", "1.2"), (".15", ".0030", ".60")),
                                 ("deepseek-v4-pro", ("1.32", ".044", "3.96"), (".660", ".0220", "1.980"))):
        for tier, prices in (("peak", peak), ("off_peak", off_peak)):
            rates.append(_frozen_rate("dsh", model, "standard", tier, _DSH_BILLED, prices, "dsh"))
    # GPT-6 long context doubles input and cache reads and multiplies output by 1.5.
    for model, standard, long_context in (
        ("gpt-6.3-astra", ("8", ".40", "40"), ("16", ".80", "60")),
        ("gpt-6.2-astra", ("8", ".40", "40"), ("16", ".80", "60")),
        ("gpt-6.2-sol", ("2", ".10", "10"), ("4", ".20", "15")),
        ("gpt-6.1-sol", ("2", ".10", "10"), ("4", ".20", "15")),
        ("gpt-6.1-terra", ("1", ".05", "5"), ("2", ".10", "7.50")),
        ("gpt-6-luna", (".10", ".01", ".50"), (".20", ".02", ".75")),
    ):
        rates.append(_frozen_rate("codex", model, "global", "standard", _TOKEN_BILLED, standard, "openai",
                                  max_input_tokens=_GPT6_STANDARD_PROMPT))
        rates.append(_frozen_rate("codex", model, "global", "standard", _TOKEN_BILLED, long_context, "openai",
                                  min_input_tokens=_GPT6_STANDARD_PROMPT + 1))
    for model, prices in (("gemini-4-carbon", ("4", ".20", "20")), ("gemini-4-neon", ("3", ".15", "15")),
                          ("gemini-4-hydrogen", ("1.50", ".075", "7.50")),
                          ("gemini-helium", ("1.50", ".075", "7.50"))):
        rates.append(_frozen_rate("agy", model, "global", "standard", _TOKEN_BILLED, prices, "google"))
    for model, prices in (("k3.1-pro", ("2", ".20", "10")), ("k3.1-pro-highspeed", ("4", ".20", "20")),
                          ("k3.2-flash", (".30", ".006", "1.20"))):
        rates.append(_frozen_rate("kimi", model, "global", "standard", _TOKEN_BILLED, prices, "moonshot"))
    # Grok reports a turn aggregate, never apply a per-request threshold to it.
    rates.append(_frozen_rate("grok", "grok-4.6", "global", "standard", _TOKEN_BILLED, ("2", ".50", "6"), "xai"))
    priced = {}
    for row in rates:
        priced.setdefault(row["provider"], set()).add(row["model"])
    aliases = {provider: dict(sorted(_registry_aliases(provider, models).items()))
               for provider, models in sorted(priced.items())}
    aliases = {provider: names for provider, names in aliases.items() if names}
    sources = {"anthropic": _ANTHROPIC, "dsh": _DEEPSEEK, "openai": _OPENAI, "google": _GOOGLE,
               "moonshot": _MOONSHOT, "xai": _XAI}
    return _frozen(_PRICE_SCHEMA, sources, rates=rates, model_aliases=aliases, dated_model_families=dated)


def _frozen_official_cny_prices():
    """Official native CNY price tables published by vendors (e.g. DeepSeek CN platform)."""
    rates = []
    # Official DeepSeek API CNY prices (yuan per 1M tokens, peak vs off-peak 50% discount):
    #   deepseek-v4-flash: peak 2.00 / 0.04 / 8.00; off_peak 1.00 / 0.02 / 4.00
    #   deepseek-v4-pro:   peak 9.00 / 0.30 / 27.00; off_peak 4.50 / 0.15 / 13.50
    for model, peak, off_peak in (
        ("deepseek-v4-flash", ("2.00", "0.04", "8.00"), ("1.00", "0.02", "4.00")),
        ("deepseek-v4-pro", ("9.00", "0.30", "27.00"), ("4.50", "0.15", "13.50")),
    ):
        for tier, prices in (("peak", peak), ("off_peak", off_peak)):
            rates.append(_frozen_rate("dsh", model, "standard", tier, _DSH_BILLED, prices, "dsh_cny", currency="CNY"))
    aliases = {"dsh": dict(sorted(_registry_aliases("dsh", {"deepseek-v4-flash", "deepseek-v4-pro"}).items()))}
    return _frozen(_CNY_PRICE_SCHEMA, {"dsh_cny": _DEEPSEEK_CNY}, rates=rates, model_aliases=aliases)


_FROZEN_PRICES = _frozen_prices()
_FROZEN_CNY_PRICES = _frozen_official_cny_prices()
_FROZEN_CALENDAR = _frozen(
    _CALENDAR_SCHEMA, {"days": _HOLIDAYS, "days_2027": _HOLIDAYS_2027}, timezone="Asia/Shanghai", years=[2026, 2027],
    holidays=[
        *(dict(start="2026-" + start, end="2026-" + end, source="days") for start, end in (
            ("01-01", "01-03"), ("02-15", "02-23"), ("04-04", "04-06"), ("05-01", "05-05"),
            ("06-19", "06-21"), ("09-25", "09-27"), ("10-01", "10-07"),
        )),
        *(dict(start="2027-" + start, end="2027-" + end, source="days_2027") for start, end in (
            ("01-01", "01-03"), ("02-05", "02-13"), ("04-03", "04-05"), ("05-01", "05-05"),
            ("06-09", "06-09"), ("09-15", "09-15"), ("10-01", "10-07"),
        )),
    ],
    peak_windows=[dict(weekdays=list(range(5)), start=start, end=end)
                  for start, end in (("09:00", "12:00"), ("14:00", "18:00"))],
)


def _day(value):
    parsed = date.fromisoformat(value)
    require(parsed.isoformat() == value, "expected YYYY-MM-DD")
    return parsed


def _minute(value):
    hours, minutes = map(int, value.split(":"))
    require(value == f"{hours:02}:{minutes:02}" and 0 <= minutes < 60
             and 0 <= hours * 60 + minutes <= 1440, "invalid local time")
    return hours * 60 + minutes


def _document(path, frozen, schema):
    raw = frozen if path is None else Path(path).read_bytes()
    doc = load_json(raw.decode("utf-8"))
    require(isinstance(doc, dict) and doc.get("schema") == schema, f"expected {schema}")
    require(text(doc.get("version")), "version is missing")
    _day(doc["retrieved_on"])
    require(_text_mapping(doc["sources"]), "invalid sources mapping")
    return doc, {"version": doc["version"], "sha256": sha(raw)}, raw == frozen


def _text_mapping(value):
    return isinstance(value, dict) and all(text(k) and text(v) for k, v in value.items())


def _merge_tables(base, extra):
    """Apply an override table, resolving alias keys to their priced model family."""
    rates = extra.get("rates", [])
    require(isinstance(rates, list), "override rates must be a list")
    require(all(isinstance(row, dict) for row in rates), "override rates must be objects")
    aliases = extra.get("model_aliases", {})
    require(isinstance(aliases, dict) and all(isinstance(names, dict) for names in aliases.values()),
            "invalid override model aliases")
    base_aliases = base.get("model_aliases", {})
    replaced, resolved, rows = set(), {}, []
    for row in rates:
        provider, model = row.get("provider"), row.get("model")
        if not (text(provider) and text(model)):
            rows.append(row)
            continue
        override_aliases = aliases.get(provider, {})
        target = (override_aliases[model] if model in override_aliases
                  else base_aliases.get(provider, {}).get(model, model))
        if not text(target):
            rows.append(row)
            continue
        models = resolved.setdefault((provider, target), set())
        models.add(model)
        if len(models) > 1:
            raise ValueError(f"conflicting override rates for alias and canonical model {target!r}")
        replaced.update({(provider, model), (provider, target)})
        rows.append(row if target == model else {**row, "model": target})
    merged = dict(base, version=extra["version"], retrieved_on=extra["retrieved_on"],
                  sources={**base["sources"], **extra["sources"]})
    merged["rates"] = [row for row in base["rates"]
                       if (row["provider"], row["model"]) not in replaced] + rows
    merged["model_aliases"] = {provider: {**base_aliases.get(provider, {}), **aliases.get(provider, {})}
                               for provider in sorted({*base_aliases, *aliases})}
    dated = extra.get("dated_model_families", {})
    require(isinstance(dated, dict) and all(isinstance(models, list) for models in dated.values()),
            "invalid override dated model families")
    base_dated = base.get("dated_model_families", {})
    merged["dated_model_families"] = {
        provider: list(dict.fromkeys((*base_dated.get(provider, ()), *dated.get(provider, ()))))
        for provider in sorted({*base_dated, *dated})
    }
    return merged


def _rate(row, sources, *, expected_currency="USD"):
    key = tuple(row[field] for field in _RATE_KEY)
    require(all(map(text, key)) and row["currency"] == expected_currency, "invalid rate identity or currency")
    denom, source = row["per_tokens"], row["source"]
    require(type(denom) is int and denom > 0 and str(denom).rstrip("0") == "1", "per_tokens must be a power of 10")
    require(source in sources, "invalid rate source")
    bounds = [row.get(field) for field in ("valid_from", "valid_until")]
    require(all(bound is None or text(bound) for bound in bounds), "rate bounds must be timestamps with timezone")
    start, end = (instant(bound) if bound is not None else None for bound in bounds)
    require(start is None or end is None or start < end, "rate interval is empty")
    minimum, maximum = row.get("min_input_tokens"), row.get("max_input_tokens")
    require(all(v is None or count(v) is not None for v in (minimum, maximum)) and
             (minimum is None or maximum is None or minimum <= maximum), "invalid prompt-size range")
    speed = row.get("speed", "standard" if _is_anthropic(key[0], key[1]) else None)
    require(speed is None or text(speed), "invalid speed")
    components = row["components"]
    require(isinstance(components, dict) and components and all(text(v) for v in components.values()),
             "rates must be nonempty decimal strings")
    rates = {name: Decimal(value) for name, value in components.items()}
    require(all(v.is_finite() and v >= 0 for v in rates.values()), "rate must be finite and nonnegative")
    return key, (start, end, minimum, maximum, speed, (denom, rates, sources[source]))


def _calendar(doc):
    years = doc["years"]
    require(isinstance(years, list) and all(type(year) is int and 1 <= year <= 9999 for year in years),
             "invalid calendar years")
    for name in ("holidays", "peak_windows"):
        require(isinstance(doc[name], list), f"invalid calendar {name}")
    holidays = [(_day(row["start"]), _day(row["end"])) for row in doc["holidays"]]
    require(all(start <= end for start, end in holidays) and
             all("source" not in row or row["source"] in doc["sources"] for row in doc["holidays"]),
             "invalid holiday or source")
    windows = [(row["weekdays"], _minute(row["start"]), _minute(row["end"])) for row in doc["peak_windows"]]
    require(all(isinstance(days, list) and days and all(type(d) is int and 0 <= d <= 6 for d in days)
                 and start < end for days, start, end in windows), "invalid peak window")
    return ZoneInfo(doc["timezone"]), frozenset(years), holidays, windows


def _dsh_parts(parts, issues):
    uncached, writes, total, reads, output = (parts.get(key) for key in (
        "uncached_input_tokens", "cache_write_tokens", "total_tokens", "cache_read_tokens", "output_tokens"))
    miss = sum_complete((uncached, writes))
    if None not in (total, reads, output):
        remainder = total - reads - output
        if remainder < (uncached or 0) + (writes or 0) or miss is not None and remainder != miss:
            issues.append("DeepSeek total contradicts input components")
            miss = None
        else:
            miss = remainder
    return {**parts, "uncached_input_tokens": miss}


_FAST_EXACT = DefaultContext.copy()
_FAST_EXACT.prec = 64
_FAST_EXACT.Emax = MAX_EMAX
_FAST_EXACT.Emin = MIN_EMIN
_FAST_EXACT.traps[Inexact] = True


@contextmanager
def _exact(precision):
    with localcontext() as ctx:
        ctx.prec = max(28, precision)
        ctx.Emax, ctx.Emin = MAX_EMAX, MIN_EMIN
        ctx.traps[Inexact] = True
        yield


def exact_add(left: Decimal, right: Decimal) -> Decimal:
    try:
        return _FAST_EXACT.add(left, right)
    except Inexact:
        with _exact(max(left.adjusted(), right.adjusted()) -
                    min(left.as_tuple().exponent, right.as_tuple().exponent) + 2):
            return left + right


def exact_sum(values) -> Decimal:
    items = values if isinstance(values, (list, tuple)) else list(values)
    total = Decimal(0)
    try:
        add = _FAST_EXACT.add
        for value in items:
            total = add(total, value)
        return total
    except Inexact:
        precision = (max(v.adjusted() for v in items) - min(v.as_tuple().exponent for v in items)
                     + len(str(len(items))) + 4) if items else 28
        with _exact(precision):
            return sum(items, Decimal(0))


def _scaled(rate, number, denominator):
    # A power-of-ten divisor adds no significant digits.
    try:
        return _FAST_EXACT.divide(_FAST_EXACT.multiply(rate, Decimal(number)), Decimal(denominator))
    except Inexact:
        with _exact(len(rate.as_tuple().digits) + len(str(number))):
            return rate * number / denominator


def _amounts(values, complete, retrieved_on, **metadata):
    items = [v if type(v) is Decimal else Decimal(v) for v in values]
    total = exact_sum(items) if items else Decimal(0)
    usd = format(total, "f")
    credits = format(product(total, Decimal(25)), "f")
    return {"currency": "USD", "basis": _BASIS, **metadata, "retrieved_on": retrieved_on,
            "cost_usd": usd if complete else None, "credits": credits if complete else None,
            "reported_cost_usd": usd, "reported_credits": credits}


def product(amount: Decimal, factor: Decimal) -> Decimal:
    try:
        return _FAST_EXACT.multiply(amount, factor)
    except Inexact:
        with _exact(len(amount.as_tuple().digits) + len(factor.as_tuple().digits)):
            return amount * factor


def display_metadata(preferences: PricingPreferences) -> dict:
    fx = preferences.fx
    return {"quote_currency": "USD", "display_currency": preferences.display_currency,
            "display_basis": "native" if preferences.display_currency == "USD" else "fx_converted",
            "fx_rate": format(fx.usd_to_cny, "f"), "fx_pair": "USD/CNY",
            "fx_as_of": fx.as_of, "fx_source": fx.source, "policy_revision": preferences.revision,
            "normalization_version": 1}


def display(amount: Decimal, metadata: dict) -> str:
    if metadata["display_currency"] == "CNY":
        amount = product(amount, Decimal(metadata["fx_rate"]))
    return format(amount, "f")


def _monetary(base: dict, adjusted: Decimal, metadata: dict) -> dict:
    shown = display(adjusted, metadata)
    complete = base["cost_usd"] is not None
    return {**base, **metadata, "base_cost_usd": base["cost_usd"],
            "adjusted_cost_usd": format(adjusted, "f") if complete else None,
            "reported_adjusted_cost_usd": format(adjusted, "f"),
            "display_cost": shown if complete else None, "reported_display_cost": shown}


class Pricing:
    """Price native records from the frozen table, a replacement table, or the frozen table plus an override.

    An override (``override_file``) uses the price-table schema. Its rates
    replace all base rates for the same provider and model, and its aliases,
    dated families and sources are added. Any invalid file fails closed.
    """

    def __init__(self, price_file=None, calendar_file=None, *, override_file=None, preferences: PricingPreferences | None = None,
                 _snapshot_docs: tuple[dict, dict, dict | None] | None = None):
        self.preferences = preferences or PricingPreferences()
        try:
            if _snapshot_docs is not None:
                table, calendar, cny_table = _snapshot_docs
                price_version = {"version": table["version"], "sha256": sha(canonical(table).encode())}
                calendar_version = {"version": calendar["version"], "sha256": sha(canonical(calendar).encode())}
                self.frozen_table = canonical(table).encode() == _FROZEN_PRICES
                self.frozen_calendar = canonical(calendar).encode() == _FROZEN_CALENDAR
                if cny_table is None:
                    cny_table, cny_version, _ = _document(None, _FROZEN_CNY_PRICES, _CNY_PRICE_SCHEMA)
                else:
                    cny_version = {"version": cny_table["version"], "sha256": sha(canonical(cny_table).encode())}
            else:
                table, price_version, self.frozen_table = _document(price_file, _FROZEN_PRICES, _PRICE_SCHEMA)
                if override_file is not None:
                    extra, override_version, _ = _document(override_file, None, _PRICE_SCHEMA)
                    table = _merge_tables(table, extra)
                    price_version = {**override_version, "base": price_version}
                calendar, calendar_version, self.frozen_calendar = _document(calendar_file, _FROZEN_CALENDAR, _CALENDAR_SCHEMA)
                cny_table, cny_version, _ = _document(None, _FROZEN_CNY_PRICES, _CNY_PRICE_SCHEMA)
            self._table_doc = table
            self._calendar_doc = calendar
            self._cny_table_doc = cny_table
            rates = table["rates"]
            require(isinstance(rates, list), "rates must be a list")
            self.rates = defaultdict(list)
            self.models = defaultdict(set)
            for row in rates:
                key, rate = _rate(row, table["sources"], expected_currency="USD")
                self.rates[key].append(rate)
                self.models[key[0]].add(key[1])
            self.cny_rates = defaultdict(list)
            self.cny_models = defaultdict(set)
            for row in cny_table.get("rates", ()):
                key, rate = _rate(row, cny_table["sources"], expected_currency="CNY")
                self.cny_rates[key].append(rate)
                self.cny_models[key[0]].add(key[1])
            self.cny_aliases = cny_table.get("model_aliases", {})
            self.aliases = table.get("model_aliases", {})
            require(isinstance(self.aliases, dict) and all(
                text(provider) and _text_mapping(aliases) for provider, aliases in self.aliases.items()),
                "invalid model aliases")
            for provider, aliases in self.aliases.items():
                conflict = sorted(name for name in aliases if name in self.models.get(provider, ()))
                require(not conflict, f"model aliases conflict with priced models ({', '.join(conflict)})")
            dated = table.get("dated_model_families", {})
            require(isinstance(dated, dict) and all(text(provider) and isinstance(models, list) and
                     all(text(model) and model in self.models[provider] for model in models)
                     for provider, models in dated.items()), "invalid dated model families")
            self.dated = {provider: frozenset(models) for provider, models in dated.items()}
            self.calendar = _calendar(calendar)
        except (AttributeError, KeyError, TypeError, ValueError, InvalidOperation, OverflowError) as exc:
            raise ValueError(f"invalid pricing data: {exc}") from exc
        self.versions = {"price_table": price_version, "calendar": calendar_version}
        self.cny_version = cny_version
        self.retrieved_on = table["retrieved_on"]
        self._display_metadata = display_metadata(self.preferences)
        self._rates_per_million_cache: dict[tuple[int, int], dict[str, str]] = {}
        self._family_cache: dict[tuple[str, str | None], str | None] = {}
        self._has_cny_cache: dict[tuple[str, str | None], bool] = {}
        self._pref_cache: dict[tuple[str, str | None], tuple[Decimal, str | None]] = {}
        self._holiday_day_cache: dict[date, bool] = {}

    def _rates_per_million(self, denom: int, rates: dict[str, Decimal]) -> dict[str, str]:
        cache_key = (id(rates), denom)
        cached = self._rates_per_million_cache.get(cache_key)
        if cached is None:
            cached = {k: format(_scaled(v, _MILLION, denom), "f") for k, v in rates.items()}
            self._rates_per_million_cache[cache_key] = cached
        return dict(cached)

    def snapshot_payload(self) -> dict:
        """Compact, self-contained retrievable snapshot of active USD table, CNY table, and calendar."""
        return {
            "v": 1,
            "price_table": self._table_doc,
            "cny_price_table": self._cny_table_doc,
            "calendar": self._calendar_doc,
        }

    def snapshot_digest(self) -> str:
        return sha(canonical(self.snapshot_payload()).encode())

    @classmethod
    def from_snapshot_payload(cls, payload: dict, *, preferences: PricingPreferences | None = None) -> "Pricing":
        if not isinstance(payload, dict) or payload.get("v") != 1:
            raise ValueError("invalid pricing snapshot payload")
        return cls(
            preferences=preferences,
            _snapshot_docs=(payload["price_table"], payload["calendar"], payload.get("cny_price_table")),
        )

    def has_official_cny_rate(self, provider: str, model: str | None) -> bool:
        key = (provider, model)
        cached = self._has_cny_cache.get(key)
        if cached is not None:
            return cached
        family = self._family(provider, model)
        result = bool(family and family in self.cny_models.get(provider, ()))
        self._has_cny_cache[key] = result
        return result

    @classmethod
    def for_state_root(cls, root, *, calendar_file=None, preferences=None):
        """Use ``<root>/pricing-override.json`` and optional ``<root>/calendar_override.json`` when present."""
        root_path = Path(root)
        path = root_path / PRICING_OVERRIDE_FILE
        if path.is_file() and not path.is_symlink():
            override = path
        elif path.exists() or path.is_symlink():
            raise ValueError(f"invalid pricing data: pricing override is not a regular file: {path}")
        else:
            override = None
        cal = calendar_file
        if cal is None:
            cal_path = root_path / CALENDAR_OVERRIDE_FILE
            if cal_path.is_file() and not cal_path.is_symlink():
                cal = cal_path
            elif cal_path.exists() or cal_path.is_symlink():
                raise ValueError(f"invalid pricing data: calendar override is not a regular file: {cal_path}")
        return cls(calendar_file=cal, override_file=override, preferences=preferences)

    def _family(self, provider, model):
        if not text(model):
            return None
        key = (provider, model)
        cached = self._family_cache.get(key)
        if cached is not None or key in self._family_cache:
            return cached
        known, aliases = self.models.get(provider, ()), self.aliases.get(provider, {})
        if model in known:
            self._family_cache[key] = model
            return model
        canonical = canonical_model_id(model, provider)
        for name in dict.fromkeys(value for value in (canonical, model) if value):
            if name in known:
                self._family_cache[key] = name
                return name
            if alias := aliases.get(name):
                self._family_cache[key] = alias
                return alias
            family, _, suffix = name.rpartition("-")
            if family in self.dated.get(provider, ()) and len(suffix) == 8 and suffix.isascii() and suffix.isdecimal():
                self._family_cache[key] = family
                return family
        self._family_cache[key] = model
        return model

    def _resolve_multiplier(self, provider: str, model: str | None) -> tuple[Decimal, str | None]:
        key = (provider, model)
        cached = self._pref_cache.get(key)
        if cached is not None:
            return cached
        info = ModelRegistry.builtin().lookup(model, provider)
        resolved = self.preferences.resolve(provider, info.id if info else canonical_model_id(model))
        self._pref_cache[key] = resolved
        return resolved

    def _is_non_holiday(self, day: date, holidays) -> bool:
        cached = self._holiday_day_cache.get(day)
        if cached is not None:
            return cached
        result = not any(start <= day <= end for start, end in holidays)
        self._holiday_day_cache[day] = result
        return result

    def _time_tier_with_year(self, at, issues) -> tuple[str, int | None]:
        zone, years, holidays, windows = self.calendar
        if at is None:
            return "unknown", None
        try:
            local = at.astimezone(zone)
        except (ValueError, OverflowError):
            issues.append("native timestamp is outside the billing calendar")
            return "unknown", None
        day = local.date()
        if day.year not in years:
            issues.append("Chinese public-holiday calendar not supplied for timestamp year" if self.frozen_calendar
                          else "billing calendar not supplied for timestamp year")
            return "unknown", None
        minute = local.hour * 60 + local.minute
        weekday = local.weekday()
        peak = (any(weekday in days and start <= minute < end for days, start, end in windows)
                and self._is_non_holiday(day, holidays))
        return ("peak" if peak else "off_peak"), day.year

    def _time_tier(self, at, issues):
        return self._time_tier_with_year(at, issues)[0]

    def price(self, provider, model, at, parts, dimensions, *, time_basis=None, issues=(), force_time_tier=None,
              compact=False, parts_validated=False):
        if not parts_validated:
            parts = {key: count(value) for key, value in parts.items()}
        reasons = list(issues)
        method, route, tier, speed = (dimensions.get(key) for key in ("billing_method", "route", "tier", "speed"))
        family = self._family(provider, model)
        known_model = family in self.models.get(provider, ())
        anthropic = _is_anthropic(provider, family)
        if anthropic and speed is None:
            speed = "standard"
        multiplier, source_name = self._resolve_multiplier(provider, model)
        extra = {"model": model, "billing_method": method, "cost_multiplier": format(multiplier, "f"),
                 "multiplier_source": source_name}
        if (anthropic and not known_model and method == _METHOD and
                all(parts.get(key) == 0 for key in (*_CLAUDE_BILLED, _TTL_PARTS[0]))):
            free = _MILLION, dict.fromkeys(_CLAUDE_BILLED, Decimal(0)), _ANTHROPIC
            return self._result(parts, free, reasons, multiplier=multiplier, compact=compact, non_billable=True, **extra)
        try:
            parsed = instant(at)
        except (ValueError, OverflowError, OSError) as exc:
            reason = str(exc)
            reasons.append("native timestamp has no timezone" if reason == "timestamp has no timezone" else reason)
            parsed = None
        if provider == "dsh":
            if force_time_tier in ("peak", "off_peak"):
                tier = force_time_tier
                local_year = None
            else:
                tier, local_year = self._time_tier_with_year(parsed, reasons)
            parts = _dsh_parts(parts, reasons)
            if compact:
                extra["time_tier"] = tier
            else:
                extra.update(time_tier=tier, native_at=parsed.isoformat() if parsed else None,
                             native_time_line=dimensions.get("native_time_line"), native_time_basis=time_basis)
                if self.frozen_calendar:
                    if local_year is None and parsed is not None:
                        zone, years, _, _ = self.calendar
                        yr = parsed.astimezone(zone).year
                        cal_year = yr if yr in years else 2026
                    else:
                        cal_year = local_year if local_year is not None else 2026
                    extra.update(peak_windows_utc=["01:00-04:00", "06:00-10:00"],
                                 calendar_source_url=_HOLIDAYS_2027 if cal_year == 2027 else _HOLIDAYS,
                                 calendar_year=cal_year,
                                 calendar_rule="Monday-Friday excluding Chinese public holidays; weekends always off-peak")
        if not text(method):
            reasons.append("unknown billing method")
        key = (provider, family, method, route, tier)
        candidates = self.rates.get(key, ()) if parsed and all(map(text, key)) and tier != "unknown" else ()
        prompt = parts.get("input_tokens")
        if provider == "codex" and family and family.startswith("gpt-6") and prompt is not None:
            calls = dimensions.get("model_calls", dimensions.get("request_count"))
            single = (type(calls) is int and calls == 1 or calls is None and
                      (dimensions.get("request_level") is True or dimensions.get("unit_scope") == "request"))
            if not single:
                bracket = dimensions.get("request_bracket")
                max_req_in = count(dimensions.get("max_request_input_tokens"))
                min_req_in = count(dimensions.get("min_request_input_tokens"))
                if min_req_in is not None and max_req_in is not None and 0 <= min_req_in <= max_req_in <= prompt:
                    if bracket == "standard" and max_req_in <= _GPT6_STANDARD_PROMPT:
                        prompt = max_req_in
                    elif bracket == "long_context" and min_req_in > _GPT6_STANDARD_PROMPT:
                        prompt = min_req_in
        if "ambiguous_request_price_bracket" in reasons or "missing_usage_time" in reasons:
            # No rate or component amount is authoritative for an unresolved bracket or time.
            candidates = ()
        if anthropic:
            created, write_5m, write_1h = map(parts.get, _TTL_PARTS)
            if self.frozen_table and created is None:
                reasons.append("missing or invalid cache_creation_input_tokens")
            elif None not in (created, write_5m, write_1h) and created != write_5m + write_1h:
                reasons.append("cache creation total contradicts TTL partitions")
            if prompt is None:
                prompt = sum_complete((parts.get("uncached_input_tokens"), created, parts.get("cache_read_tokens")))
        matches = []
        for start, end, minimum, maximum, rate_speed, rate in candidates:
            if ((start is not None and parsed < start) or (end is not None and parsed >= end)
                    or (rate_speed is not None and speed != rate_speed)):
                continue
            if ((minimum is not None and (prompt is None or prompt < minimum)) or
                    (maximum is not None and (prompt is None or prompt > maximum))):
                if prompt is None:
                    reasons.append("Haiku total prompt size is unknown" if family == "claude-haiku-5-5"
                                   else "total prompt size is unknown")
                continue
            matches.append(rate)
        source = _FROZEN_SOURCES.get(provider) if self.frozen_table else None
        rate = matches[0] if len(matches) == 1 else (_MILLION, {}, source)
        if len(matches) > 1:
            reasons.append("multiple matching price rates")
        elif not matches and not known_model:
            reasons.append(_UNKNOWN_MODELS.get(provider, _NO_RATE))
        elif not matches and anthropic and self.frozen_table:
            modifiers = ((speed, "standard", "speed"), (route, "global", "inference route"), (tier, "standard", "service tier"))
            reasons.extend(f"explicit non-{standard} {label} requires its own price"
                           for value, standard, label in modifiers if value not in (None, standard))
        if not reasons and len(matches) != 1:
            reasons.append(_NO_RATE)
        return self._result(parts, rate, reasons, multiplier=multiplier, compact=compact, **extra)

    def price_official_cny(self, provider, model, at, parts, dimensions, *, time_basis=None, issues=(),
                           force_time_tier=None, compact=False, parts_validated=False):
        """Price directly against the embedded official CNY price table (zero FX involved)."""
        if not parts_validated:
            parts = {key: count(value) for key, value in parts.items()}
        reasons = list(issues)
        method, route, tier, speed = (dimensions.get(key) for key in ("billing_method", "route", "tier", "speed"))
        family = self._family(provider, model)
        known_model = family in self.cny_models.get(provider, ())
        try:
            parsed = instant(at)
        except (ValueError, OverflowError, OSError) as exc:
            reason = str(exc)
            reasons.append("native timestamp has no timezone" if reason == "timestamp has no timezone" else reason)
            parsed = None
        if provider == "dsh":
            if force_time_tier in ("peak", "off_peak"):
                tier = force_time_tier
            else:
                tier = self._time_tier(parsed, reasons)
            parts = _dsh_parts(parts, reasons)
        if not text(method):
            reasons.append("unknown billing method")
        key = (provider, family, method, route, tier)
        candidates = self.cny_rates.get(key, ()) if (parsed or force_time_tier) and all(map(text, key)) and tier != "unknown" else ()
        if "ambiguous_request_price_bracket" in reasons or "missing_usage_time" in reasons:
            candidates = ()
        matches = []
        prompt = parts.get("input_tokens")
        for start, end, minimum, maximum, rate_speed, rate in candidates:
            if ((parsed is not None and ((start is not None and parsed < start) or (end is not None and parsed >= end)))
                    or (rate_speed is not None and speed != rate_speed)):
                continue
            if ((minimum is not None and (prompt is None or prompt < minimum)) or
                    (maximum is not None and (prompt is None or prompt > maximum))):
                continue
            matches.append(rate)
        rate_info = matches[0] if len(matches) == 1 else (_MILLION, {}, _DEEPSEEK_CNY if provider == "dsh" else None)
        if len(matches) > 1:
            reasons.append("multiple matching official CNY price rates")
        elif not matches:
            reasons.append("no matching official CNY price rate" if known_model else f"no official CNY price table for {provider}/{model}")
        denom, rates, source = rate_info
        if compact and reasons:
            for k in rates:
                if parts.get(k) is None:
                    reasons.append("missing or invalid " + k)
            return {
                "currency": "CNY",
                "cost_cny": None,
                "time_tier": tier,
                "unknown_limits": list(dict.fromkeys(reasons)),
            }
        known = {k: _scaled(r, parts[k], denom) for k, r in rates.items() if parts.get(k) is not None}
        reasons.extend("missing or invalid " + k for k in rates if k not in known)
        complete = not reasons
        if compact:
            cny_val = exact_sum(known.values()) if (complete and known) else Decimal(0)
            return {
                "currency": "CNY",
                "cost_cny": format(cny_val, "f") if complete else None,
                "_cost_cny_dec": cny_val if complete else None,
                "time_tier": tier,
                "unknown_limits": list(dict.fromkeys(reasons)),
            }
        total_cny = exact_sum(known.values()) if (complete and known) else Decimal(0)
        cny_str = format(total_cny, "f")
        return {
            "currency": "CNY",
            "cost_cny": cny_str if complete else None,
            "reported_cost_cny": cny_str,
            "rates_cny_per_million": self._rates_per_million(denom, rates),
            "component_cost_cny": {k: format(v, "f") for k, v in known.items()},
            "time_tier": tier,
            "source_url": source,
            "unknown_limits": list(dict.fromkeys(reasons)),
        }

    def _result(self, parts, rate_info, reasons, *, multiplier: Decimal | None = None, compact=False, **extra):
        denom, rates, source = rate_info
        if compact and reasons:
            for key in rates:
                if parts.get(key) is None:
                    reasons.append("missing or invalid " + key)
            return {
                "cost_usd": None,
                "adjusted_cost_usd": None,
                "unknown_limits": list(dict.fromkeys(reasons)),
                **extra,
            }
        known = {key: _scaled(rate, parts[key], denom) for key, rate in rates.items() if parts.get(key) is not None}
        reasons.extend("missing or invalid " + key for key in rates if key not in known)
        complete = not reasons
        mult = multiplier if multiplier is not None else Decimal(extra["cost_multiplier"])
        if compact:
            if not complete:
                return {
                    "cost_usd": None,
                    "adjusted_cost_usd": None,
                    "unknown_limits": list(dict.fromkeys(reasons)),
                    **extra,
                }
            total = exact_sum(known.values()) if known else Decimal(0)
            usd = format(total, "f")
            adjusted = total if (mult == 1 and mult.as_tuple().exponent == 0) else product(total, mult)
            adj_str = usd if adjusted is total else format(adjusted, "f")
            return {
                "cost_usd": usd,
                "adjusted_cost_usd": adj_str,
                "_cost_usd_dec": total,
                "_adjusted_cost_usd_dec": adjusted,
                "unknown_limits": [],
                **extra,
            }
        base = _amounts(known.values() if complete else (), complete, self.retrieved_on, source_url=source)
        adjusted = product(Decimal(base["reported_cost_usd"]), mult)
        return {**_monetary(base, adjusted, self._display_metadata),
                "rates_usd_per_million": self._rates_per_million(denom, rates),
                "component_cost_usd": {k: format(v, "f") for k, v in known.items()},
                "unknown_limits": list(dict.fromkeys(reasons)), **extra}


def aggregate(prices, *, incomplete=False, preferences=None):
    prices = list(prices)
    unpriced = sum(row["cost_usd"] is None and row.get("cash_cost_cny") is None for row in prices)
    tiers = Counter(row["time_tier"] for row in prices if "time_tier" in row)
    retrieved_on = prices[0]["retrieved_on"] if prices else _RETRIEVED
    complete = not incomplete and not unpriced
    base = _amounts((row["reported_cost_usd"] for row in prices), complete, retrieved_on)
    adjusted = _amounts((row["reported_adjusted_cost_usd"] for row in prices), complete, retrieved_on)
    prefs = preferences or PricingPreferences()
    simulated_cli = bool(getattr(prefs, "simulated", False))
    metadata = display_metadata(prefs)
    if prices and not simulated_cli:
        metadata.update({key: prices[0][key] for key in metadata if key in prices[0]})

    # Order-independent frozen CNY aggregation when any rows carry frozen cash_cost_cny (Codex H6 / P1-6).
    # NEVER overwrite numeric `metadata["fx_rate"]` with a non-numeric string (such as "mixed_frozen")
    # because `_monetary()` converts `metadata["fx_rate"]` via `Decimal(...)`.
    frozen_cny_rows = [row for row in prices if row.get("cash_cost_cny") is not None]
    has_frozen_cny = bool(frozen_cny_rows) and not simulated_cli
    booked_cny: Decimal | None = None
    mixed_display_cny: Decimal | None = None
    if has_frozen_cny:
        cny_vals = [Decimal(str(row["cash_cost_cny"])) for row in frozen_cny_rows]
        precision = (max(v.adjusted() for v in cny_vals) - min(v.as_tuple().exponent for v in cny_vals)
                     + len(str(len(cny_vals))) + 4)
        with _exact(precision):
            booked_cny = sum(cny_vals, Decimal(0))
        fx_rates_seen = {str(row["accounting_fx"]) for row in frozen_cny_rows if row.get("accounting_fx") is not None}
        if len(fx_rates_seen) > 1:
            metadata["fx_policy"] = "mixed_frozen"
            metadata["accounting_fx_mixed"] = True
        else:
            metadata["fx_policy"] = "frozen_per_unit"
        # Compute per-row resolved display CNY order-independently across mixed frozen-CNY and USD rows!
        if metadata["display_currency"] == "CNY":
            disp_fx = prefs.fx.usd_to_cny
            per_row_cny: list[Decimal] = []
            for row in prices:
                if row.get("cash_cost_cny") is not None:
                    per_row_cny.append(Decimal(str(row["cash_cost_cny"])))
                else:
                    row_fx = Decimal(str(row["fx_rate"])) if row.get("fx_rate") not in (None, "mixed_frozen") else disp_fx
                    per_row_cny.append(product(Decimal(str(row["reported_adjusted_cost_usd"])), row_fx))
            if per_row_cny:
                p_prec = (max(v.adjusted() for v in per_row_cny) - min(v.as_tuple().exponent for v in per_row_cny)
                          + len(str(len(per_row_cny))) + 4)
                with _exact(p_prec):
                    mixed_display_cny = sum(per_row_cny, Decimal(0))
        # Ensure metadata["fx_rate"] stays numeric for _monetary() even if row 0 had anything odd.
        metadata["fx_rate"] = format(prefs.fx.usd_to_cny, "f")
    elif simulated_cli:
        metadata["fx_policy"] = "simulated"
        metadata["simulated"] = True

    factors = Counter()
    sources = set()
    for row in prices:
        if row["cost_multiplier"] is not None:
            factors[Decimal(row["cost_multiplier"])] += 1
        for group in row.get("multiplier_breakdown", ()):
            factors[Decimal(group["cost_multiplier"])] += group["records"]
        if row["multiplier_source"]:
            sources.add(row["multiplier_source"])
    if len(factors) > 1:
        metadata["multiplier_breakdown"] = [{"cost_multiplier": format(value, "f"), "records": n}
                                            for value, n in sorted(factors.items())]
    result = {**_monetary(base, Decimal(adjusted["reported_cost_usd"]), metadata),
              "cost_multiplier": format(next(iter(factors)), "f") if len(factors) == 1 else None,
              "multiplier_source": next(iter(sources)) if len(sources) == 1 else "mixed" if sources else None,
              "unpriced_records": unpriced, **({"native_time_tiers": dict(tiers)} if tiers else {})}
    if booked_cny is not None:
        result["booked_cash_cny"] = format(booked_cny, "f")
        if mixed_display_cny is not None and metadata["display_currency"] == "CNY":
            disp_str = format(mixed_display_cny, "f")
            result["reported_display_cost"] = disp_str
            result["display_cost"] = disp_str if complete else None
    return result
