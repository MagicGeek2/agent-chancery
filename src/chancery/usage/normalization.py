"""Resolve a single contribution without reading state or mutating the native evidence."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache

from chancery.agents.models import ModelRegistry, canonical_model_id
from chancery.text import contains_credentials
from .pricing import _GPT6_STANDARD_PROMPT
from .source import as_dict, at_time, count

_ALIASES = {
    "total": "total_tokens", "input": "input_tokens", "output": "output_tokens",
    "cache_read": "cache_read_tokens", "cache_write": "cache_write_tokens",
    "cache_read_input_tokens": "cache_read_tokens", "cache_write_input_tokens": "cache_write_tokens",
    "cached_input": "cache_read_tokens", "cached_input_tokens": "cache_read_tokens",
    "reasoning": "reasoning_output_tokens", "reasoning_tokens": "reasoning_output_tokens",
    "cache_creation_5m_input_tokens": "cache_write_5m_tokens",
    "cache_creation_1h_input_tokens": "cache_write_1h_tokens",
}
_FORMATS = {
    "codex": ("codex_token_usage", "codex-rollout"),
    "kimi": ("kimi-wire",), "agy": ("acp_prompt_usage", "agy-acp"), "grok": ("grok-acp",),
}
_REFERENCE = {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}


def counter_names(component: str) -> tuple[str, ...]:
    return (component, *(key for key, name in _ALIASES.items() if name == component))


CODEX_WRITE_COUNTERS = (*counter_names("cache_write_tokens"), "cache_creation_input_tokens")


def reference_dimensions(native: Mapping) -> dict:
    result = dict(native)
    sources = dict(as_dict(result.pop("dimension_sources", None)))
    for name, value in _REFERENCE.items():
        sources.setdefault(name, "native" if name in result else "reference_assumption")
        result.setdefault(name, value)
    return {**result, "dimension_sources": sources}


def native_dimensions(record: Mapping) -> dict:
    """Persist only quote dimensions, never arbitrary provider metadata."""
    values = {}
    nested = as_dict(record.get("billing_dimensions"))
    if "billing_dimensions" in record and not isinstance(record["billing_dimensions"], dict):
        values["billing_method"] = None
    for name in (*_REFERENCE, "speed"):
        if name in nested or name in record:
            value = nested.get(name, record.get(name))
            values[name] = (value if isinstance(value, str) and value == record.get(name, value)
                            and len(value) <= 128 and value.isprintable()
                            and not contains_credentials(value) else None)
    if "serviceTier" in record or "service_tier" in record:
        tier = record.get("serviceTier", record.get("service_tier"))
        values["tier"] = (tier if isinstance(tier, str) and len(tier) <= 128 and tier.isprintable()
                          and not contains_credentials(tier) and values.get("tier", tier) == tier else None)
    return reference_dimensions(values)


def counters(raw: Mapping) -> tuple[dict[str, int], list[str]]:
    parts, issues = {}, []
    for key, value in raw.items():
        if value is None:
            continue
        name = _ALIASES.get(key, key)
        if count(value) is None:
            issues.append("invalid_counter:" + name)
        elif name in parts and parts[name] != value:
            issues.append("conflicting_alias:" + name)
        else:
            parts[name] = value
    for issue in issues:
        parts.pop(issue.partition(":")[2], None)
    return parts, issues


_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)


@lru_cache(maxsize=512)
def _builtin_family(model: str | None, provider: str) -> str | None:
    entry = ModelRegistry.builtin().lookup(model, provider)
    return entry.family if entry else canonical_model_id(model, provider)


def utc_datetime(us: int | None) -> datetime | None:
    if us is None:
        return None
    try:
        return _EPOCH_UTC + timedelta(microseconds=us)
    except OverflowError:
        return None


def timestamp(us: int | None) -> str | None:
    dt = utc_datetime(us)
    return None if dt is None else at_time(dt)


@dataclass(frozen=True)
class PricingEvidence:
    provider: str
    family: str | None
    raw_model: str | None
    occurred_us: int | None
    time_basis: str | None
    parts: Mapping[str, int]
    dimensions: Mapping[str, object]
    dimension_sources: Mapping[str, str]
    issues: tuple[str, ...]
    model_source: str | None
    observed_us: int | None = None

    def quote(self, pricing, *, compact: bool = False) -> dict:
        # Keep the historical diagnostic clock visible, but never settle on it.
        at, basis = utc_datetime(self.occurred_us), self.time_basis
        if at is None and self.observed_us is not None:
            at, basis = utc_datetime(self.observed_us), "codex_config_observed"
        if compact:
            return pricing.price(self.provider, self.raw_model, at, self.parts, self.dimensions,
                                 time_basis=basis, issues=self.issues, compact=True, parts_validated=True)
        result = pricing.price(self.provider, self.raw_model, at, self.parts, self.dimensions,
                               time_basis=basis, issues=self.issues, parts_validated=True)
        if isinstance(result, dict):
            result.update(dimension_sources=dict(self.dimension_sources), model_source=self.model_source,
                          token_components=dict(self.parts),
                          family=self.family, normalization_issues=list(self.issues))
        return result


def _partitions(provider: str, family: str, parts: dict, dims: dict, issues: list[str]) -> None:
    incoming, cached, output, total, writes, created, reasoning = (parts.get(k) for k in (
        "input_tokens", "cache_read_tokens", "output_tokens", "total_tokens", "cache_write_tokens",
        "cache_creation_input_tokens", "reasoning_output_tokens"))
    if writes is not None and created is not None and writes != created:
        issues.append("conflicting_alias:cache_write_tokens")
    writes = writes if writes is not None else created
    if None not in (reasoning, output) and reasoning > output:
        issues.append("reasoning_exceeds_output")
    anthropic = provider == "agy" and family.startswith("claude-")
    if anthropic:
        if writes is not None:
            parts["cache_creation_input_tokens"] = writes
        if writes == 0:
            parts.setdefault("cache_write_5m_tokens", 0)
            parts.setdefault("cache_write_1h_tokens", 0)
        elif writes and not all(k in parts for k in ("cache_write_5m_tokens", "cache_write_1h_tokens")):
            issues.append("unknown_cache_creation_ttl")
    elif writes and provider != "grok":
        issues.append("unsupported_cache_creation")
    if provider == "grok":
        if None in (incoming, cached, output, total):
            issues.append("missing_grok_counters")
        if None not in (created, cached, incoming) and cached + created > incoming:
            issues.append("inconsistent_cache_creation")
        writes = 0  # Creation is informational and already included in input.
    uncached = parts.get("uncached_input_tokens")
    if provider == "agy" and uncached is None and None in (total, output, writes, cached, incoming):
        issues.append("ambiguous_input_partition")
    if provider == "agy" and None not in (incoming, cached, writes, total, output):
        if incoming + cached + writes + output == total:
            incoming += cached + writes
            parts["input_tokens"] = incoming
    if None not in (incoming, total, output) and incoming + output != total:
        issues.append("inconsistent_total")
    if None not in (incoming, cached) and cached > incoming:
        issues.append("inconsistent_cache_partition")
    if writes is None and None not in (incoming, cached, uncached) and incoming != cached + uncached:
        issues.append("inconsistent_cache_partition")
    if None not in (incoming, cached, writes):
        derived = incoming - cached - writes
        if derived < 0 or uncached is not None and uncached != derived:
            issues.append("inconsistent_cache_partition")
        elif provider != "agy" or None not in (total, output):
            parts["uncached_input_tokens"] = derived
    if provider == "codex" and incoming is not None:
        calls = dims.get("model_calls", dims.get("request_count"))
        if "request_count" in dims and (dims["request_count"] != calls or type(dims["request_count"]) is not int):
            issues.append("conflicting_request_count")
        single = (type(calls) is int and calls == 1 or calls is None and
                  (dims.get("request_level") is True or dims.get("unit_scope") == "request"))
        bracket = dims.get("request_bracket")
        max_req_in = count(dims.get("max_request_input_tokens"))
        min_req_in = count(dims.get("min_request_input_tokens"))
        req_bounds_valid = (
            min_req_in is not None and max_req_in is not None
            and 0 <= min_req_in <= max_req_in <= incoming
        )
        if family and family.startswith("gpt-6"):
            if single:
                if (
                    (max_req_in is not None and max_req_in != incoming)
                    or (min_req_in is not None and min_req_in != incoming)
                    or (bracket == "standard" and incoming > _GPT6_STANDARD_PROMPT)
                    or (bracket == "long_context" and incoming <= _GPT6_STANDARD_PROMPT)
                    or (bracket is not None and bracket not in ("standard", "long_context"))
                ):
                    issues.append("ambiguous_request_price_bracket")
            else:
                bracket_proven = req_bounds_valid and (
                    (bracket == "standard" and max_req_in <= _GPT6_STANDARD_PROMPT)
                    or (bracket == "long_context" and min_req_in > _GPT6_STANDARD_PROMPT)
                )
                if incoming > _GPT6_STANDARD_PROMPT and not bracket_proven:
                    issues.append("ambiguous_request_price_bracket")
                elif bracket == "long_context" and incoming <= _GPT6_STANDARD_PROMPT:
                    issues.append("ambiguous_request_price_bracket")


def normalize(provider: str, model: str | None, occurred_us: int | None, time_basis: str | None,
              raw: Mapping, dimensions: Mapping, *, source_kind: str, state: str,
              config: Mapping | None = None, binding: dict | None = None, issues=()) -> PricingEvidence:
    parts, reasons = counters(raw)
    reasons.extend(issues)
    if provider == "codex" and source_kind in _FORMATS["codex"]:
        # Historical rollout imports may predate the explicit zero counter.
        if not any(key in raw for key in CODEX_WRITE_COUNTERS):
            parts["cache_write_tokens"] = 0
        elif any(key in raw and raw[key] is None for key in CODEX_WRITE_COUNTERS):
            reasons.append("invalid_counter:cache_write_tokens")
    if state != "settled":
        reasons.append("unsettled_usage")
    if utc_datetime(occurred_us) is None:
        reasons.append("missing_usage_time")
    if type(dimensions) is dict or isinstance(dimensions, Mapping):
        dims = dict(dimensions)
    else:
        dims = {}
        reasons.append("invalid_billing_dimensions")
    sources = dict(as_dict(dims.pop("dimension_sources", None)))
    for name in (*_REFERENCE, "speed"):
        if name in dims:
            sources.setdefault(name, "native")
    model_source = "native" if model else None
    observed = None
    if provider in ("codex", "agy", "grok") and config and binding:
        effective = as_dict(config.get("effective"))
        for key in ("model", "service_tier"):
            fact = as_dict(effective.get(key))
            if key == "model" and fact.get("reason") in ("model_reroute_conflict", "native_turn_configuration_varies"):
                reasons.append(fact["reason"])
                model = model_source = None
                continue
            if not fact and provider == "codex":
                fact = as_dict(as_dict(config.get("thread_settings")).get(key))
            value = fact.get("value")
            if (not isinstance(value, str) or not value or fact.get("native_ref") != binding
                    or fact.get("level") not in ("server_reported", "native_turn_config")):
                continue
            if key == "model":
                if provider == "codex":
                    observed = count(fact.get("observed_us"))
                if model and canonical_model_id(model) != canonical_model_id(value):
                    reasons.append("conflicting_effective_model")
                elif not model:
                    model, model_source = value, "bound_configuration"
                if fact.get("source") == "model/rerouted" and model == value:
                    model_source = "model/rerouted"
            elif "tier" in dims and dims["tier"] != value and sources.get("tier") == "native":
                reasons.append("conflicting_service_tier")
            else:
                dims["tier"], sources["tier"] = value, "derived"
    if not model:
        reasons.append("missing_model")
    family = _builtin_family(model, provider) if (model is None or type(model) is str) else (
        (e.family if (e := ModelRegistry.builtin().lookup(model, provider)) else canonical_model_id(model, provider))
    )
    if "service_tier" in dims:
        if "tier" in dims and dims["service_tier"] != dims["tier"]:
            reasons.append("conflicting_service_tier")
        else:
            dims["tier"], sources["tier"] = dims["service_tier"], "native"
    if source_kind in _FORMATS.get(provider, ()):
        dims = reference_dimensions({**dims, "dimension_sources": sources})
        sources = dims.pop("dimension_sources")
    if provider in _FORMATS:
        _partitions(provider, family or "", parts, dims, reasons)
        if provider == "kimi" and source_kind == "acp_prompt_usage":
            reasons.append("missing_native_journal")
        for key in _REFERENCE:
            if not dims.get(key):
                reasons.append("missing_dimension:" + key)
    if dims.get("invalid_counters"):
        reasons.append("invalid_native_counters")
    return PricingEvidence(provider, family, model, occurred_us, time_basis, parts, dims, sources,
                           tuple(dict.fromkeys(reasons)), model_source, observed)
