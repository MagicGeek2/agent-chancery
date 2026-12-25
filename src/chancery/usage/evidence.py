"""Unified read-only usage evidence iterator with exact Decimal parity against usage report & policy budget.

Implements Wave 3F (v5 Section 3.1):
  - Reuses Mode B's exact eligibility SQL, scope dedup, and PricingEvidence normalization so
    per-record USD totals match `usage report` and `policy budget` to the last decimal digit.
  - Separates official frozen API anchor pricing (`official_frozen`) from local override/calendar/multiplier
    pricing (`local_override`).
  - Resolves call-level `subscription_tag` through `TagRegistry.resolve_alias()` and fingerprint fallback
    so claimed untagged buckets merge seamlessly without rewriting historical ledger rows.
  - Exposes `usage_mutation_seq` and composite cache fingerprints covering usage writes, in-place conflicts,
    task/operation lifecycle transitions, tag bindings, window bounds, and pricing changes.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from functools import lru_cache
import sqlite3
from typing import Literal

from chancery.agents.api_channels import read_all_claims, read_channel_registry
from chancery.agents.models import canonical_model_id
from chancery.agents.provider_bindings import resolve_operation_billing
from chancery.agents.subscription_tags import TagRegistry, is_untagged, read_registry
from chancery.common import fingerprint, utc_microseconds
from chancery.policy.config import PricingPreferences
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state.modeb_projection import effective_fact
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import read_turn_config, read_usage_basis

from .modeb import _ELIGIBLE, _evidence, _frozen_channel_ops, _scan_gap, _selection
from .normalization import timestamp
from .pricing import Pricing, _GPT6_STANDARD_PROMPT, _dsh_parts
from .source import PROVIDERS, count, instant


USAGE_SEQ_KEY = "probe/qe-usage-seq"
_CORRUPT_COUNTER_ISSUES = frozenset({
    "inconsistent_cache_partition",
    "reasoning_exceeds_output",
    "inconsistent_total",
    "invalid_native_counters",
})


@lru_cache(maxsize=1)
def official_frozen_pricing() -> Pricing:
    """Singleton immutable official frozen API price table (multiplier=1.0, frozen calendar, no local override)."""
    return Pricing(preferences=PricingPreferences())


def is_local_override_pricing(pricing: Pricing) -> bool:
    """Return True when pricing uses a custom table, custom calendar, or local pricing-override.json."""
    table_meta = (pricing.versions or {}).get("price_table") or {}
    return (not pricing.frozen_table) or (not pricing.frozen_calendar) or ("base" in table_meta)


def read_usage_mutation_seq(db: sqlite3.Connection | None) -> int:
    """Read the monotonic usage_ledger mutation sequence (covers inserts, updates, and in-place conflicts)."""
    if db is None:
        return 0
    try:
        rec = read_meta(db, "inventory", USAGE_SEQ_KEY)
    except (ValueError, KeyError, TypeError):
        return 0
    if not isinstance(rec, dict):
        return 0
    seq = (rec.get("settings") or {}).get("seq")
    return seq if type(seq) is int and seq >= 0 else 0


def usage_fingerprint(
    db: sqlite3.Connection | None,
    *,
    providers: tuple[str, ...] | list[str] | None = None,
    pricing: Pricing | None = None,
    policy=None,
    since_us: int | None = None,
    until_us: int | None = None,
) -> str:
    """Deterministic invalidation fingerprint covering usage writes, task/op revisions, tags, bounds & pricing."""
    scope = EXECUTOR_PROVIDERS if providers is None else tuple(providers)
    seq = read_usage_mutation_seq(db)
    count_rows, max_id = 0, 0
    task_count, task_rev_sum = 0, 0
    subreg_gens = {}
    chreg_gens = {}
    if db is not None:
        row = db.execute("SELECT COUNT(*), COALESCE(MAX(id), 0) FROM usage_ledger").fetchone()
        if row is not None:
            count_rows, max_id = int(row[0]), int(row[1])
        trow = db.execute("SELECT COUNT(*), COALESCE(SUM(revision), 0) FROM task").fetchone()
        if trow is not None:
            task_count, task_rev_sum = int(trow[0]), int(trow[1])
        for p in scope:
            reg = read_registry(db, p)
            subreg_gens[p] = (reg.generation, len(reg.tag_aliases))
            creg = read_channel_registry(db, p)
            chreg_gens[p] = (creg.generation, len(read_all_claims(db, p)))
    pricing_sig = None
    if pricing is not None:
        pricing_sig = {
            "versions": pricing.versions,
            "frozen_table": pricing.frozen_table,
            "frozen_calendar": pricing.frozen_calendar,
            "prefs": pricing.preferences.public(),
        }
    declared_sig = None
    if policy is not None:
        declared_sig = sorted(
            (key, sub.provider, sub.plan, sub.route_id)
            for key, sub in policy.subscriptions.items()
            if sub.provider in scope
        )
    return fingerprint({
        "v": 2,
        "seq": seq,
        "count": count_rows,
        "max_id": max_id,
        "task_count": task_count,
        "task_rev_sum": task_rev_sum,
        "subreg": subreg_gens,
        "chreg": chreg_gens,
        "declared": declared_sig,
        "since_us": since_us,
        "until_us": until_us,
        "pricing": pricing_sig,
    })


@dataclass(frozen=True, slots=True)
class EvidenceUnit:
    ledger_id: int
    provider: str
    subscription_tag: str
    tag_source: Literal["operation_stamp", "alias_resolved", "fallback_single", "fallback_default", "imported_untagged"]
    task_id: str | None
    operation_id: str | None
    op_pk: int | None
    turn_id: str | None
    op_kind: str | None
    business_outcome: str | None
    terminal_kind: str | None
    is_active: bool
    route_id: str | None
    task_tier: str | None
    model: str | None
    raw_model: str | None
    effort: str | None
    service_tier: str | None
    occurred_us: int | None
    accepted_us: int | None
    terminal_us: int | None
    elapsed_us: int | None
    uncached_input_tokens: int | None
    cache_read_tokens: int | None
    cache_write_tokens: int | None
    input_tokens: int | None
    output_tokens: int | None
    reasoning_tokens: int | None
    total_tokens: int | None
    long_context: bool
    counters_valid: bool
    state: str
    source_kind: str
    official_cost_usd: Decimal | None
    effective_base_cost_usd: Decimal | None
    effective_adjusted_cost_usd: Decimal | None
    price_basis: Literal["official_frozen", "local_override"]
    unknown_limits: tuple[str, ...]
    in_chancery_ledger: bool
    source_dedup_key: tuple[str, str]
    scope_windows: tuple[dict, ...] = ()
    billing_model: Literal["subscription", "payg"] = "subscription"

    @property
    def priced(self) -> bool:
        return self.effective_base_cost_usd is not None


@dataclass(frozen=True, slots=True)
class EvidenceGap:
    provider: str
    kind: Literal["scan", "scope"]
    occurred_us: int | None
    task_id: str | None
    operation_id: str | None
    subscription_tag: str | None
    scope_windows: tuple[dict, ...] = ()
    reasons: tuple[str, ...] = ()
    billing_model: Literal["subscription", "payg"] = "subscription"


def _declared_tags_for(policy, provider: str) -> list[str]:
    if policy is None:
        return []
    return [key for key, sub in policy.subscriptions.items() if sub.provider == provider]


def _resolve_unit_tag(
    reg: TagRegistry,
    declared: list[str],
    provider: str,
    selection: dict | None,
    info: dict,
    *,
    is_imported: bool,
) -> tuple[str, Literal["operation_stamp", "alias_resolved", "fallback_single", "fallback_default", "imported_untagged"]]:
    source = selection if selection else info
    raw_tag = source.get("subscription_tag")
    acct_fp = source.get("account_fingerprint")

    if isinstance(raw_tag, str) and raw_tag:
        canonical = reg.resolve_alias(raw_tag) or raw_tag
        if canonical != raw_tag:
            return canonical, "alias_resolved"
        # If an untagged bucket alias was evicted under the 8 KiB subreg cap, fall through to fingerprint lookup.
        if is_untagged(canonical) and isinstance(acct_fp, str) and acct_fp in reg.fingerprints:
            fp_tag = reg.resolve_alias(reg.fingerprints[acct_fp]) or reg.fingerprints[acct_fp]
            if not is_untagged(fp_tag):
                return fp_tag, "alias_resolved"
        return canonical, "operation_stamp"

    if isinstance(acct_fp, str) and acct_fp in reg.fingerprints:
        canonical = reg.resolve_alias(reg.fingerprints[acct_fp]) or reg.fingerprints[acct_fp]
        return canonical, "alias_resolved"

    if len(declared) == 1:
        return declared[0], "fallback_single"
    return f"{provider}-default", ("imported_untagged" if is_imported else "fallback_default")


def _thread_setting_value(thread_settings: dict, *keys: str) -> str | None:
    for key in keys:
        item = thread_settings.get(key)
        if isinstance(item, dict):
            val = item.get("value")
            if isinstance(val, str) and val:
                return val
        elif isinstance(item, str) and item:
            return item
    return None


def _extract_effort(row, config: dict, selection: dict | None, *, has_config: bool | None = None) -> str | None:
    if (row["config"] is not None) if has_config is None else has_config:
        fact = effective_fact(row, config, "reasoning_effort")
        val = fact.get("value") if isinstance(fact, dict) else None
        if isinstance(val, str) and val:
            return val
    thread_settings = config.get("thread_settings") if isinstance(config.get("thread_settings"), dict) else {}
    if val := _thread_setting_value(thread_settings, "reasoning_effort", "effort"):
        return val
    resolved = ((selection or {}).get("settings") or {}).get("resolved") or {}
    val = resolved.get("reasoning_effort")
    return val if isinstance(val, str) and val else None


def _extract_service_tier(row, config: dict, selection: dict | None, *, has_config: bool | None = None) -> str | None:
    if (row["config"] is not None) if has_config is None else has_config:
        fact = effective_fact(row, config, "service_tier")
        val = fact.get("value") if isinstance(fact, dict) else None
        if isinstance(val, str) and val:
            return val
    thread_settings = config.get("thread_settings") if isinstance(config.get("thread_settings"), dict) else {}
    if val := _thread_setting_value(thread_settings, "service_tier"):
        return val
    resolved = ((selection or {}).get("settings") or {}).get("resolved") or {}
    val = resolved.get("service_tier")
    return val if isinstance(val, str) and val else None


def _is_long_context(
    provider: str,
    family: str | None,
    input_tokens: int | None,
    *,
    issues: tuple[str, ...] = (),
    state: str = "settled",
    dimensions: dict | None = None,
) -> bool:
    if state == "conflict" or provider == "grok" or "ambiguous_request_price_bracket" in issues:
        return False
    if input_tokens is None or input_tokens <= 0:
        return False
    if provider == "codex" and family and family.startswith("gpt-6"):
        dims = dimensions if isinstance(dimensions, dict) else {}
        calls = dims.get("model_calls", dims.get("request_count"))
        single = (type(calls) is int and calls == 1 or calls is None and
                  (dims.get("request_level") is True or dims.get("unit_scope") == "request"))
        if not single:
            bracket = dims.get("request_bracket")
            max_req_in = count(dims.get("max_request_input_tokens"))
            min_req_in = count(dims.get("min_request_input_tokens"))
            if min_req_in is not None and max_req_in is not None and 0 <= min_req_in <= max_req_in <= input_tokens:
                if bracket == "standard" and max_req_in <= _GPT6_STANDARD_PROMPT:
                    return False
                if bracket == "long_context" and min_req_in > _GPT6_STANDARD_PROMPT:
                    return True
        return input_tokens > _GPT6_STANDARD_PROMPT
    if family == "claude-haiku-5-5":
        return input_tokens > 100_000
    return input_tokens > 200_000


def _cache_write_total(parts: dict) -> int | None:
    created = parts.get("cache_creation_input_tokens")
    if type(created) is int:
        return created
    w = parts.get("cache_write_tokens")
    if type(w) is int:
        return w
    w5 = parts.get("cache_write_5m_tokens")
    w1 = parts.get("cache_write_1h_tokens")
    if type(w5) is int and type(w1) is int:
        return w5 + w1
    return None


def _decimal_or_none(value) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value))


def _window_overlaps(window: object, since_us: int | None, until_us: int | None) -> bool:
    if since_us is None and until_us is None:
        return True
    if not isinstance(window, dict):
        return True
    try:
        if until_us is not None and window.get("since") and utc_microseconds(instant(window["since"])) > until_us:
            return False
        if since_us is not None and window.get("until") and utc_microseconds(instant(window["until"])) < since_us:
            return False
        return True
    except (ValueError, OSError, OverflowError):
        return True


def _in_bounds(ts_us: int | None, since_us: int | None, until_us: int | None) -> bool:
    if ts_us is None:
        return True
    if since_us is not None and ts_us < since_us:
        return False
    if until_us is not None and ts_us > until_us:
        return False
    return True


def _counters_valid(state: str, issues: tuple[str, ...]) -> bool:
    if state == "conflict":
        return False
    for item in issues:
        if item in _CORRUPT_COUNTER_ISSUES or item.startswith(("invalid_counter:", "conflicting_alias:")):
            return False
    return True


def iter_usage_evidence(
    db: sqlite3.Connection,
    pricing: Pricing,
    *,
    policy=None,
    provider: str | None = None,
    providers: tuple[str, ...] | list[str] | None = None,
    subscription_tag: str | None = None,
    billing_model: Literal["subscription", "payg"] | None = None,
    since_us: int | None = None,
    until_us: int | None = None,
) -> tuple[list[EvidenceUnit], list[EvidenceGap]]:
    """Return normalized, priced EvidenceUnits and EvidenceGaps with exact parity vs budget/report."""
    if since_us is not None and until_us is not None and since_us > until_us:
        return [], []

    if provider is not None:
        allowed_providers: tuple[str, ...] | None = (provider,)
    elif providers is not None:
        allowed_providers = tuple(providers)
    else:
        allowed_providers = None

    if allowed_providers is not None and len(allowed_providers) == 0:
        return [], []

    scope_arg: dict = {}
    if provider is not None:
        scope_arg["provider"] = provider
    if since_us is not None and (since_iso := timestamp(since_us)):
        scope_arg["since"] = since_iso
    if until_us is not None and (until_iso := timestamp(until_us)):
        scope_arg["until"] = until_iso
    selected, unsettled_scopes = _selection(db, scope_arg)

    reg_cache: dict[str, TagRegistry] = {}
    declared_cache: dict[str, list[str]] = {}

    def get_reg(p: str) -> TagRegistry:
        if p not in reg_cache:
            reg_cache[p] = read_registry(db, p)
        return reg_cache[p]

    def get_declared(p: str) -> list[str]:
        if p not in declared_cache:
            declared_cache[p] = _declared_tags_for(policy, p)
        return declared_cache[p]

    gaps: list[EvidenceGap] = []
    for info, _state, _members, _key in unsettled_scopes:
        p = info.get("provider")
        if allowed_providers is not None and p not in allowed_providers:
            continue
        scope_billing = resolve_operation_billing(p, evidence_info=info)
        if scope_billing == "unknown" or (billing_model is not None and scope_billing != billing_model):
            continue
        scope_win = info.get("scope", {})
        if not _window_overlaps(scope_win, since_us, until_us):
            continue
        reasons = info.get("reason") or ()
        if isinstance(reasons, str):
            reasons = (reasons,)
        gaps.append(EvidenceGap(
            provider=p or "unknown",
            kind="scope",
            billing_model=scope_billing,
            occurred_us=None,
            task_id=None,
            operation_id=None,
            subscription_tag=None,
            scope_windows=(scope_win,),
            reasons=tuple(str(r) for r in reasons),
        ))

    time_cte_parts = []
    params: list = []
    if since_us is not None and until_us is not None:
        time_cte_parts.append(
            "SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NOT NULL AND native_us BETWEEN ? AND ?"
        )
        params.extend((since_us, until_us))
    elif since_us is not None:
        time_cte_parts.append(
            "SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NOT NULL AND native_us >= ?"
        )
        params.append(since_us)
    elif until_us is not None:
        time_cte_parts.append(
            "SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NOT NULL AND native_us <= ?"
        )
        params.append(until_us)
    else:
        time_cte_parts.append(
            "SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NOT NULL"
        )
    time_cte_parts.append("SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NULL")

    where_clauses = [_ELIGIBLE]
    if provider is not None:
        where_clauses.append("(o.provider=? OR (l.op IS NULL AND l.kind='unit'))")
        params.append(provider)

    sql = f"""
        WITH ledger AS (
            {' UNION ALL '.join(time_cte_parts)}
        )
        SELECT l.*, o.accepted_us, o.operation_id, o.provider AS op_provider, o.kind AS op_kind,
               o.active AS op_active, o.business AS op_business,
               t.task_id, b.turn_id, b.connection_id, b.terminal_us, b.terminal_kind
        FROM ledger l
        LEFT JOIN operation o ON o.id = l.op
        LEFT JOIN task t ON (t.id, t.provider) = (o.task, o.provider)
        LEFT JOIN turn b ON b.op = o.id
        WHERE {' AND '.join(where_clauses)}
        ORDER BY l.id ASC
    """
    rows = db.execute(sql, params).fetchall()
    row_op_ids = {r["op"] for r in rows if r["op"] is not None}
    frozen_ops = _frozen_channel_ops(db, provider, op_ids=row_op_ids) if row_op_ids else set()
    op_blobs: dict[int, tuple[str | None, str | None]] = {}
    if row_op_ids:
        sorted_ops = sorted(row_op_ids)
        for idx in range(0, len(sorted_ops), 500):
            chunk = sorted_ops[idx:idx + 500]
            placeholders = ",".join("?" for _ in chunk)
            for op_row in db.execute(
                f"SELECT o.id, o.selection, b.config FROM operation o LEFT JOIN turn b ON b.op=o.id WHERE o.id IN ({placeholders})",
                chunk,
            ):
                op_blobs[op_row[0]] = (op_row[1], op_row[2])
    selection_cache: dict[int, dict | None] = {}
    config_cache: dict[int, dict] = {}

    official = official_frozen_pricing()
    local_override = is_local_override_pricing(pricing)
    price_basis: Literal["official_frozen", "local_override"] = (
        "local_override" if local_override else "official_frozen"
    )
    units: list[EvidenceUnit] = []

    for row in rows:
        selected_infos = selected.get((row["stream"], row["unit_key"]), ())
        windows = tuple(info.get("scope", {}) for info in selected_infos)
        if row["op"] is None and not windows:
            continue
        if row["op"] is None and row["native_us"] is None and windows:
            if not any(_window_overlaps(w, since_us, until_us) for w in windows):
                continue
        if row["op"] is not None and row["native_us"] is None:
            bound_us = row["terminal_us"] if row["terminal_us"] is not None else row["accepted_us"]
            if not _in_bounds(bound_us, since_us, until_us):
                continue

        stored_parts = load_json(row["parts"])
        raw_provider = row["op_provider"]
        basis = read_usage_basis(row["basis"], stored_parts, row["turn_id"], raw_provider)
        info = basis.get("evidence", {})
        legacy = basis.get("legacy", {})
        scope_provider = next((item.get("provider") for item in selected_infos if item.get("provider")), None)
        eff_provider = raw_provider or info.get("provider") or scope_provider or PROVIDERS.get(row["source_kind"])
        if not eff_provider:
            continue
        if allowed_providers is not None and eff_provider not in allowed_providers:
            continue

        op_pk = row["op"]
        if op_pk is not None:
            raw_selection, raw_config = op_blobs.get(op_pk, (None, None))
            if op_pk not in selection_cache:
                selection_cache[op_pk] = load_json(raw_selection) if raw_selection else None
            selection = selection_cache[op_pk]
        else:
            raw_selection = raw_config = None
            selection = None
        op_billing = resolve_operation_billing(
            eff_provider, selection, info, has_frozen_channel=(op_pk in frozen_ops),
        )
        if op_billing == "unknown" or (billing_model is not None and op_billing != billing_model):
            continue
        reg = get_reg(eff_provider)
        tag, tag_source = _resolve_unit_tag(
            reg, get_declared(eff_provider), eff_provider, selection, info, is_imported=(row["op"] is None),
        )
        if subscription_tag is not None:
            resolved_target = reg.resolve_alias(subscription_tag) or subscription_tag
            if tag != resolved_target:
                continue

        if row["kind"] == "scan":
            if _scan_gap(row):
                gap_us = (
                    row["native_us"] if row["native_us"] is not None
                    else row["terminal_us"] if row["terminal_us"] is not None
                    else row["accepted_us"]
                )
                if not _in_bounds(gap_us, since_us, until_us):
                    continue
                reasons = info.get("reason") or ()
                if isinstance(reasons, str):
                    reasons = (reasons,)
                gaps.append(EvidenceGap(
                    provider=eff_provider,
                    kind="scan",
                    occurred_us=gap_us,
                    task_id=row["task_id"],
                    operation_id=row["operation_id"],
                    subscription_tag=tag,
                    reasons=tuple(str(r) for r in reasons),
                    billing_model=op_billing,
                ))
            continue

        if op_pk is not None:
            if op_pk not in config_cache:
                config_cache[op_pk] = read_turn_config(
                    raw_config, raw_selection, row["operation_id"], row["connection_id"],
                )
            config = config_cache[op_pk]
        else:
            config = read_turn_config(None, None, row["operation_id"], row["connection_id"])
        evidence = _evidence(row, eff_provider, stored_parts, info, legacy, config)
        quote = evidence.quote(pricing)
        eff_base = _decimal_or_none(quote.get("cost_usd"))
        eff_adj = _decimal_or_none(quote.get("adjusted_cost_usd"))
        if not local_override:
            official_usd = eff_base
        else:
            official_quote = evidence.quote(official)
            official_usd = _decimal_or_none(official_quote.get("cost_usd"))

        valid_counters = _counters_valid(row["state"], evidence.issues)
        if not valid_counters:
            input_tok = uncached_tok = cache_read_tok = cache_write_tok = output_tok = reasoning_tok = total_tok = None
        else:
            parts = dict(evidence.parts)
            if eff_provider == "dsh":
                dsh_issues: list[str] = []
                parts = _dsh_parts(parts, dsh_issues)
                if dsh_issues:
                    valid_counters = False
            if not valid_counters:
                input_tok = uncached_tok = cache_read_tok = cache_write_tok = output_tok = reasoning_tok = total_tok = None
            else:
                input_tok = parts.get("input_tokens")
                uncached_tok = parts.get("uncached_input_tokens")
                cache_read_tok = parts.get("cache_read_tokens")
                cache_write_tok = _cache_write_total(parts)
                output_tok = parts.get("output_tokens")
                reasoning_tok = parts.get("reasoning_output_tokens")
                total_tok = parts.get("total_tokens")
                if input_tok is None:
                    if uncached_tok is not None and cache_read_tok is not None:
                        input_tok = uncached_tok + cache_read_tok + (cache_write_tok or 0)
                    elif total_tok is not None and output_tok is not None and total_tok >= output_tok:
                        input_tok = total_tok - output_tok

        canonical_model = evidence.family or (
            canonical_model_id(evidence.raw_model, eff_provider) if evidence.raw_model else None
        ) or evidence.raw_model
        has_cfg = raw_config is not None
        effort = _extract_effort(row, config, selection, has_config=has_cfg)
        service_tier = _extract_service_tier(row, config, selection, has_config=has_cfg)
        cap_meta = ((selection or {}).get("settings") or {}).get("capability") or {}
        task_tier = cap_meta.get("task_tier") if isinstance(cap_meta.get("task_tier"), str) else None
        route_id = (selection or {}).get("route_id")

        accepted_us = row["accepted_us"]
        terminal_us = row["terminal_us"]
        elapsed_us = (
            terminal_us - accepted_us
            if isinstance(accepted_us, int) and isinstance(terminal_us, int) and terminal_us >= accepted_us
            else None
        )

        unit_scope_windows = windows if row["op"] is None else ()
        if row["op"] is not None and row["native_us"] is None:
            bound_us = terminal_us if terminal_us is not None else accepted_us
            if bound_us is not None and (bound_iso := timestamp(bound_us)):
                unit_scope_windows = ({"since": bound_iso, "until": bound_iso},)

        units.append(EvidenceUnit(
            ledger_id=int(row["id"]),
            provider=eff_provider,
            subscription_tag=tag,
            tag_source=tag_source,
            task_id=row["task_id"],
            operation_id=row["operation_id"],
            op_pk=row["op"],
            turn_id=row["turn_id"],
            op_kind=row["op_kind"] if row["op"] is not None else "imported",
            business_outcome=row["op_business"],
            terminal_kind=row["terminal_kind"],
            is_active=bool(row["op_active"]),
            route_id=route_id,
            task_tier=task_tier,
            model=canonical_model,
            raw_model=evidence.raw_model,
            effort=effort,
            service_tier=service_tier,
            occurred_us=row["native_us"],
            accepted_us=accepted_us,
            terminal_us=terminal_us,
            elapsed_us=elapsed_us,
            uncached_input_tokens=uncached_tok,
            cache_read_tokens=cache_read_tok,
            cache_write_tokens=cache_write_tok,
            input_tokens=input_tok,
            output_tokens=output_tok,
            reasoning_tokens=reasoning_tok,
            total_tokens=total_tok,
            long_context=_is_long_context(
                eff_provider, canonical_model, input_tok, issues=evidence.issues, state=row["state"],
                dimensions=evidence.dimensions,
            ) if valid_counters else False,
            counters_valid=valid_counters,
            state=row["state"],
            source_kind=row["source_kind"],
            official_cost_usd=official_usd,
            effective_base_cost_usd=eff_base,
            effective_adjusted_cost_usd=eff_adj,
            price_basis=price_basis,
            unknown_limits=tuple(quote.get("unknown_limits") or ()),
            in_chancery_ledger=(row["op"] is not None),
            source_dedup_key=(row["stream"], row["unit_key"]),
            scope_windows=unit_scope_windows,
            billing_model=op_billing,
        ))

    return units, gaps
