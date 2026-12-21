"""Offline, versioned prices for native settlement records."""

from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import date
from decimal import MAX_EMAX, MIN_EMIN, Decimal, Inexact, InvalidOperation, localcontext
from pathlib import Path
from zoneinfo import ZoneInfo

from chancery.agents.models import ModelRegistry, canonical_model_id
from chancery.policy.config import PricingPreferences
from chancery.state import PRICING_OVERRIDE_FILE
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
_BASIS = "API-equivalent token cost; account not reconciled"
_PRICE_SCHEMA = "agent-chancery-price-table/v1"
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


def _frozen_rate(provider, model, route, tier, keys, prices, source, **limits):
    return dict(provider=provider, model=model, billing_method=_METHOD, route=route, tier=tier,
                valid_from=None, valid_until=None, currency="USD", per_tokens=_MILLION,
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
    for model, prices in (("k3.1-pro", ("2", ".20", "10")), ("k3.1-pro-highspeed", ("4", ".20", "20"))):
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


_FROZEN_PRICES = _frozen_prices()
_FROZEN_CALENDAR = _frozen(
    _CALENDAR_SCHEMA, {"days": _HOLIDAYS}, timezone="Asia/Shanghai", years=[2026],
    holidays=[dict(start="2026-" + start, end="2026-" + end, source="days") for start, end in (
        ("01-01", "01-03"), ("02-15", "02-23"), ("04-04", "04-06"), ("05-01", "05-05"),
        ("06-19", "06-21"), ("09-25", "09-27"), ("10-01", "10-07"),
    )],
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


def _rate(row, sources):
    key = tuple(row[field] for field in _RATE_KEY)
    require(all(map(text, key)) and row["currency"] == "USD", "invalid rate identity or currency")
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


@contextmanager
def _exact(precision):
    with localcontext() as ctx:
        ctx.prec = max(28, precision)
        ctx.Emax, ctx.Emin = MAX_EMAX, MIN_EMIN
        ctx.traps[Inexact] = True
        yield


def _scaled(rate, number, denominator):
    # A power-of-ten divisor adds no significant digits.
    with _exact(len(rate.as_tuple().digits) + len(str(number))):
        return rate * number / denominator


def _amounts(values, complete, retrieved_on, **metadata):
    values = list(map(Decimal, values))
    precision = (max(v.adjusted() for v in values) - min(v.as_tuple().exponent for v in values)
                 + len(str(len(values))) + 4) if values else 28
    with _exact(precision):
        total = sum(values, Decimal(0))
        usd, credits = format(total, "f"), format(total * 25, "f")
    return {"currency": "USD", "basis": _BASIS, **metadata, "retrieved_on": retrieved_on,
            "cost_usd": usd if complete else None, "credits": credits if complete else None,
            "reported_cost_usd": usd, "reported_credits": credits}


def product(amount: Decimal, factor: Decimal) -> Decimal:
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

    def __init__(self, price_file=None, calendar_file=None, *, override_file=None, preferences: PricingPreferences | None = None):
        self.preferences = preferences or PricingPreferences()
        try:
            table, price_version, self.frozen_table = _document(price_file, _FROZEN_PRICES, _PRICE_SCHEMA)
            if override_file is not None:
                extra, override_version, _ = _document(override_file, None, _PRICE_SCHEMA)
                table = _merge_tables(table, extra)
                price_version = {**override_version, "base": price_version}
            calendar, calendar_version, self.frozen_calendar = _document(calendar_file, _FROZEN_CALENDAR, _CALENDAR_SCHEMA)
            rates = table["rates"]
            require(isinstance(rates, list), "rates must be a list")
            self.rates = defaultdict(list)
            self.models = defaultdict(set)
            for row in rates:
                key, rate = _rate(row, table["sources"])
                self.rates[key].append(rate)
                self.models[key[0]].add(key[1])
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
        self.retrieved_on = table["retrieved_on"]

    @classmethod
    def for_state_root(cls, root, *, calendar_file=None, preferences=None):
        """Use ``<root>/pricing-override.json`` over the frozen table when that file exists."""
        path = Path(root) / PRICING_OVERRIDE_FILE
        if path.is_file():
            override = path
        elif path.exists() or path.is_symlink():
            raise ValueError(f"invalid pricing data: pricing override is not a regular file: {path}")
        else:
            override = None
        return cls(calendar_file=calendar_file, override_file=override, preferences=preferences)

    def _family(self, provider, model):
        if not text(model):
            return None
        known, aliases = self.models.get(provider, ()), self.aliases.get(provider, {})
        canonical = canonical_model_id(model, provider)
        if model in known:
            return model
        for name in dict.fromkeys(value for value in (canonical, model) if value):
            if name in known:
                return name
            if alias := aliases.get(name):
                return alias
            family, _, suffix = name.rpartition("-")
            if family in self.dated.get(provider, ()) and len(suffix) == 8 and suffix.isascii() and suffix.isdecimal():
                return family
        return model

    def _time_tier(self, at, issues):
        zone, years, holidays, windows = self.calendar
        if at is None:
            return "unknown"
        try:
            local = at.astimezone(zone)
        except (ValueError, OverflowError):
            issues.append("native timestamp is outside the billing calendar")
            return "unknown"
        day = local.date()
        if day.year not in years:
            issues.append("Chinese public-holiday calendar not supplied for timestamp year" if self.frozen_calendar
                          else "billing calendar not supplied for timestamp year")
            return "unknown"
        minute = local.hour * 60 + local.minute
        peak = (not any(start <= day <= end for start, end in holidays) and
                any(local.weekday() in days and start <= minute < end for days, start, end in windows))
        return "peak" if peak else "off_peak"

    def price(self, provider, model, at, parts, dimensions, *, time_basis=None, issues=()):
        parts = {key: count(value) for key, value in parts.items()}
        reasons = list(issues)
        method, route, tier, speed = (dimensions.get(key) for key in ("billing_method", "route", "tier", "speed"))
        family = self._family(provider, model)
        known_model = family in self.models.get(provider, ())
        anthropic = _is_anthropic(provider, family)
        if anthropic and speed is None:
            speed = "standard"
        info = ModelRegistry.builtin().lookup(model, provider)
        multiplier, source_name = self.preferences.resolve(provider, info.id if info else canonical_model_id(model))
        extra = {"model": model, "billing_method": method, "cost_multiplier": format(multiplier, "f"),
                 "multiplier_source": source_name}
        if (anthropic and not known_model and method == _METHOD and
                all(parts.get(key) == 0 for key in (*_CLAUDE_BILLED, _TTL_PARTS[0]))):
            free = _MILLION, dict.fromkeys(_CLAUDE_BILLED, Decimal(0)), _ANTHROPIC
            return self._result(parts, free, reasons, non_billable=True, **extra)
        try:
            parsed = instant(at)
        except (ValueError, OverflowError, OSError) as exc:
            reason = str(exc)
            reasons.append("native timestamp has no timezone" if reason == "timestamp has no timezone" else reason)
            parsed = None
        if provider == "dsh":
            tier = self._time_tier(parsed, reasons)
            parts = _dsh_parts(parts, reasons)
            extra.update(time_tier=tier, native_at=parsed.isoformat() if parsed else None,
                         native_time_line=dimensions.get("native_time_line"), native_time_basis=time_basis)
            if self.frozen_calendar:
                extra.update(peak_windows_utc=["01:00-04:00", "06:00-10:00"], calendar_source_url=_HOLIDAYS,
                             calendar_year=2026,
                             calendar_rule="Monday-Friday excluding Chinese public holidays; weekends always off-peak")
        if not text(method):
            reasons.append("unknown billing method")
        key = (provider, family, method, route, tier)
        candidates = self.rates.get(key, ()) if parsed and all(map(text, key)) and tier != "unknown" else ()
        prompt = parts.get("input_tokens")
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
        return self._result(parts, rate, reasons, **extra)

    def _result(self, parts, rate_info, reasons, **extra):
        denom, rates, source = rate_info
        known = {key: _scaled(rate, parts[key], denom) for key, rate in rates.items() if parts.get(key) is not None}
        reasons.extend("missing or invalid " + key for key in rates if key not in known)
        complete = not reasons
        base = _amounts(known.values() if complete else (), complete, self.retrieved_on, source_url=source)
        adjusted = product(Decimal(base["reported_cost_usd"]), Decimal(extra["cost_multiplier"]))
        return {**_monetary(base, adjusted, display_metadata(self.preferences)),
                "rates_usd_per_million": {k: format(_scaled(v, _MILLION, denom), "f") for k, v in rates.items()},
                "component_cost_usd": {k: format(v, "f") for k, v in known.items()},
                "unknown_limits": list(dict.fromkeys(reasons)), **extra}


def aggregate(prices, *, incomplete=False, preferences=None):
    prices = list(prices)
    unpriced = sum(row["cost_usd"] is None for row in prices)
    tiers = Counter(row["time_tier"] for row in prices if "time_tier" in row)
    retrieved_on = prices[0]["retrieved_on"] if prices else _RETRIEVED
    complete = not incomplete and not unpriced
    base = _amounts((row["reported_cost_usd"] for row in prices), complete, retrieved_on)
    adjusted = _amounts((row["reported_adjusted_cost_usd"] for row in prices), complete, retrieved_on)
    metadata = display_metadata(preferences or PricingPreferences())
    if prices:
        metadata.update({key: prices[0][key] for key in metadata})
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
    return {**_monetary(base, Decimal(adjusted["reported_cost_usd"]), metadata),
            "cost_multiplier": format(next(iter(factors)), "f") if len(factors) == 1 else None,
            "multiplier_source": next(iter(sources)) if len(sources) == 1 else "mixed" if sources else None,
            "unpriced_records": unpriced, **({"native_time_tiers": dict(tiers)} if tiers else {})}
