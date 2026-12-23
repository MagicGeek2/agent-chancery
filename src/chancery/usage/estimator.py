"""Empirical Bayes pre-dispatch task budget estimator (v5 Section 3.2).

Uses continuous hierarchical Empirical Bayes smoothing `w(n) = n / (n + 8)` across:
  0. (subscription_tag, provider, model, effort, task_tier, op_kind, context_band)
  1. (subscription_tag, provider, model, effort, task_tier)
  2. (provider, model, effort, task_tier)       [cross-tag]
  3. (provider, model, effort)
  4. (provider, model)
  5. Conservative official-priced synthetic prior baseline

Produces P50/P90 tokens, official API USD & display CNY/USD, estimated & conservative
5h/7d percentage burns (from Wave 3G SlotEconomics), and post-task conservative headroom
after deducting `live_holds + unresolved_exposure`. Never alters ADR-0004 hard-gate inputs.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import sqlite3
from typing import Literal

from chancery.agents.api_channels import ChannelDecision
from chancery.agents.models import canonical_model_id
from chancery.agents.quota import NATIVE_SOURCES, agy_quota_group
from chancery.agents.quota_signals import US
from chancery.common import utc_microseconds

from .evidence import EvidenceUnit, iter_usage_evidence, official_frozen_pricing
from .normalization import PricingEvidence
from .pricing import Pricing, display, display_metadata, product
from .quota_economics import SlotEconomics
from .reservations import ExposureSummary, QuotaJournal, read_journal, summarize_exposure


PRIOR_WEIGHT = Decimal("8")  # w(n) = n / (n + 8)
_DEFAULT_LOOKBACK_DAYS = 28

# Conservative synthetic priors by task_tier when zero local samples exist (input, cached_input, output)
_TIER_PRIOR_TOKENS: dict[str, tuple[int, int, int]] = {
    "T1": (40_000, 25_000, 1_500),
    "T2": (100_000, 70_000, 4_000),
    "T3": (250_000, 180_000, 10_000),
    "T4": (600_000, 450_000, 20_000),
}
_DEFAULT_PRIOR_TOKENS = (200_000, 140_000, 8_000)
_P90_PRIOR_MULTIPLIER = Decimal("2.2")


def context_band(estimated_context_tokens: int | None) -> str:
    """Coarse band strictly for Empirical Bayes smoothing (never replaces hard gate context limit)."""
    if estimated_context_tokens is None:
        return "unknown"
    if estimated_context_tokens <= 64_000:
        return "compact"
    if estimated_context_tokens <= 200_000:
        return "standard"
    return "large"


def _percentile(ordered: list[Decimal], p: float) -> Decimal:
    n = len(ordered)
    if n == 0:
        return Decimal(0)
    if p == 0.5:
        if n % 2 == 1:
            return ordered[(n - 1) // 2]
        return (ordered[n // 2 - 1] + ordered[n // 2]) / Decimal(2)
    idx = min(n - 1, max(0, (int(round(p * 100)) * n - 1) // 100))
    return ordered[idx]


def _smooth(n: int, obs: Decimal, prior: Decimal) -> Decimal:
    if n <= 0:
        return prior
    with localcontext() as ctx:
        ctx.prec = 28
        w = Decimal(n) / (Decimal(n) + PRIOR_WEIGHT)
        return w * obs + (Decimal(1) - w) * prior


def _fmt(val: Decimal | None, digits: int = 6) -> str | None:
    if val is None:
        return None
    return f"{val:.{digits}f}"


@dataclass(frozen=True, slots=True)
class _CellStats:
    count: int
    p50_tokens: Decimal
    p90_tokens: Decimal
    p50_usd: Decimal
    p90_usd: Decimal
    p50_official_cny: Decimal | None = None
    p90_official_cny: Decimal | None = None


@dataclass(frozen=True)
class TaskEstimate:
    provider: str
    subscription_tag: str
    model: str | None
    effort: str | None
    task_tier: str | None
    op_kind: str
    context_band: str
    quota_group: str
    basis: Literal["empirical_bayes", "prior_only"]
    sample_count: int
    effective_weight: float
    censored_task_count: int
    p50_tokens: int
    p90_tokens: int
    p50_usd: Decimal
    p90_usd: Decimal
    estimated_5h_pp: Decimal | None
    conservative_5h_pp: Decimal | None
    estimated_7d_pp: Decimal | None
    conservative_7d_pp: Decimal | None
    effective_remaining_5h_pp: Decimal | None
    effective_remaining_7d_pp: Decimal | None
    post_task_conservative_5h_pp: Decimal | None
    post_task_conservative_7d_pp: Decimal | None
    touches_pause_line: bool
    exceeds_cash_budget: bool
    remaining_cash_7d_usd: Decimal | None
    remaining_cash_month_usd: Decimal | None
    api_channel_tag: str | None = None
    pricing_mode: str | None = None
    cash_p50_cny: Decimal | None = None
    cash_p90_cny: Decimal | None = None
    cash_p50_usd: Decimal | None = None
    cash_p90_usd: Decimal | None = None
    remaining_cash_24h_usd: Decimal | None = None
    cash_budget_currency: str | None = None

    def to_dict(self, pricing: Pricing) -> dict:
        meta = display_metadata(pricing.preferences)

        def disp(v: Decimal | None, digits: int = 4) -> str | None:
            if v is None:
                return None
            return _fmt(Decimal(display(v, meta)), digits)

        if self.cash_p50_cny is not None and meta["display_currency"] == "CNY":
            disp_p50 = _fmt(self.cash_p50_cny, 4)
            disp_p90 = _fmt(self.cash_p90_cny, 4)
        elif self.cash_p50_usd is not None and meta["display_currency"] == "USD":
            disp_p50 = _fmt(self.cash_p50_usd, 4)
            disp_p90 = _fmt(self.cash_p90_usd, 4)
        else:
            disp_p50 = disp(self.p50_usd, 4)
            disp_p90 = disp(self.p90_usd, 4)

        return {
            "provider": self.provider,
            "subscription_tag": self.subscription_tag,
            "api_channel_tag": self.api_channel_tag,
            "pricing_mode": self.pricing_mode,
            "model": self.model,
            "effort": self.effort,
            "task_tier": self.task_tier,
            "op_kind": self.op_kind,
            "context_band": self.context_band,
            "quota_group": self.quota_group,
            "basis": self.basis,
            "sample_count": self.sample_count,
            "effective_weight": round(self.effective_weight, 4),
            "censored_task_count": self.censored_task_count,
            "display_currency": meta["display_currency"],
            "tokens": {"p50": self.p50_tokens, "p90": self.p90_tokens},
            "cost_usd": {"p50": _fmt(self.p50_usd, 6), "p90": _fmt(self.p90_usd, 6)},
            "cost_display": {"p50": disp_p50, "p90": disp_p90},
            "cost_cash_cny": {"p50": _fmt(self.cash_p50_cny, 6), "p90": _fmt(self.cash_p90_cny, 6)},
            "cost_cash_usd": {"p50": _fmt(self.cash_p50_usd, 6), "p90": _fmt(self.cash_p90_usd, 6)},
            "quota_impact_pp": {
                "estimated_5h": _fmt(self.estimated_5h_pp, 4),
                "conservative_5h": _fmt(self.conservative_5h_pp, 4),
                "estimated_7d": _fmt(self.estimated_7d_pp, 4),
                "conservative_7d": _fmt(self.conservative_7d_pp, 4),
            },
            "headroom_pp": {
                "effective_remaining_5h": _fmt(self.effective_remaining_5h_pp, 4),
                "effective_remaining_7d": _fmt(self.effective_remaining_7d_pp, 4),
                "post_task_conservative_5h": _fmt(self.post_task_conservative_5h_pp, 4),
                "post_task_conservative_7d": _fmt(self.post_task_conservative_7d_pp, 4),
            },
            "touches_pause_line": self.touches_pause_line,
            "exceeds_cash_budget": self.exceeds_cash_budget,
            "remaining_cash_usd": {
                "24h": _fmt(self.remaining_cash_24h_usd, 4),
                "7d": _fmt(self.remaining_cash_7d_usd, 4),
                "month": _fmt(self.remaining_cash_month_usd, 4),
            },
        }


def _prior_tokens_and_dims(
    provider: str,
    canon: str | None,
    task_tier: str | None,
    op_kind: str,
    ctx_band: str,
) -> tuple[Decimal, Decimal, dict, dict]:
    inp, cached, out = _TIER_PRIOR_TOKENS.get((task_tier or "").upper(), _DEFAULT_PRIOR_TOKENS)
    scale = Decimal("0.7") if op_kind == "followup" else Decimal("1.0")
    if ctx_band == "compact":
        scale *= Decimal("0.6")
    elif ctx_band == "large":
        scale *= Decimal("1.8")
    eff_inp = max(1_000, int(Decimal(inp) * scale))
    eff_cached = min(eff_inp, int(Decimal(cached) * scale))
    eff_uncached = max(0, eff_inp - eff_cached)
    eff_out = max(500, int(Decimal(out) * scale))
    p50_tok = Decimal(eff_inp + eff_out)
    p90_tok = p50_tok * _P90_PRIOR_MULTIPLIER
    parts = {
        "input_tokens": eff_inp,
        "uncached_input_tokens": eff_uncached,
        "cache_read_tokens": eff_cached,
        "output_tokens": eff_out,
        "total_tokens": eff_inp + eff_out,
    }
    if provider == "agy" and canon and canon.startswith("claude-"):
        parts["cache_write_5m_tokens"] = 0
        parts["cache_write_1h_tokens"] = 0
    dims = {
        "billing_method": "api_equivalent",
        "route": "standard" if provider == "dsh" else "global",
        "tier": "peak" if provider == "dsh" else "standard",
        **({"model_calls": 1} if provider == "codex" else {}),
    }
    return p50_tok, p90_tok, parts, dims


def _prior_baseline_detailed(
    provider: str,
    model: str | None,
    task_tier: str | None,
    op_kind: str,
    ctx_band: str,
    *,
    now_us: int | None = None,
    official: Pricing | None = None,
) -> tuple[Decimal, Decimal, Decimal, Decimal, Decimal | None, Decimal | None]:
    """Compute official-priced synthetic prior with real timestamp & forced-peak DSH P90."""
    eff_official = official or official_frozen_pricing()
    canon = canonical_model_id(model, provider) if model else None
    p50_tok, p90_tok, parts, dims = _prior_tokens_and_dims(provider, canon, task_tier, op_kind, ctx_band)
    eff_now_us = now_us if now_us is not None else utc_microseconds(datetime.now(UTC))
    at_dt = datetime.fromtimestamp(eff_now_us / US, UTC)

    ev = PricingEvidence(
        provider=provider,
        family=canon,
        raw_model=model,
        occurred_us=eff_now_us,
        time_basis="native_utc",
        parts=parts,
        dimensions=dims,
        dimension_sources={"billing_method": "prior", "route": "prior", "tier": "prior"},
        issues=(),
        model_source="prior",
    )
    quote = ev.quote(eff_official)
    raw_usd = quote.get("cost_usd")
    if raw_usd is not None:
        p50_usd = Decimal(str(raw_usd))
    else:
        p50_usd = (
            Decimal(parts["uncached_input_tokens"]) * Decimal("3")
            + Decimal(parts["output_tokens"]) * Decimal("15")
        ) / Decimal(1_000_000)

    # DSH P90 always uses forced peak time-tier so off-peak tasks crossing into peak never underestimate.
    if provider == "dsh" and canon:
        peak_quote = eff_official.price(
            provider, canon, at_dt, parts, dims, time_basis="native_utc", force_time_tier="peak",
        )
        peak_usd_raw = peak_quote.get("cost_usd")
        p90_base_usd = Decimal(str(peak_usd_raw)) if peak_usd_raw is not None else p50_usd
    else:
        p90_base_usd = p50_usd
    p90_usd = max(p50_usd, p90_base_usd * _P90_PRIOR_MULTIPLIER)

    p50_cny = p90_cny = None
    if canon and eff_official.has_official_cny_rate(provider, canon):
        cny_q = eff_official.price_official_cny(
            provider, canon, at_dt, parts, dims, time_basis="native_utc",
        )
        cny_peak_q = eff_official.price_official_cny(
            provider, canon, at_dt, parts, dims, time_basis="native_utc",
            force_time_tier="peak" if provider == "dsh" else None,
        )
        if cny_q.get("cost_cny") is not None:
            p50_cny = Decimal(cny_q["cost_cny"])
        if cny_peak_q.get("cost_cny") is not None:
            p90_cny = Decimal(cny_peak_q["cost_cny"]) * _P90_PRIOR_MULTIPLIER
        elif p50_cny is not None:
            p90_cny = p50_cny * _P90_PRIOR_MULTIPLIER
        if p50_cny is not None and p90_cny is not None:
            p90_cny = max(p50_cny, p90_cny)
    return p50_tok, p90_tok, p50_usd, p90_usd, p50_cny, p90_cny


def _prior_baseline(
    provider: str,
    model: str | None,
    task_tier: str | None,
    op_kind: str,
    ctx_band: str,
    *,
    now_us: int | None = None,
) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """Compute conservative official-priced synthetic prior (p50_tok, p90_tok, p50_usd, p90_usd)."""
    p50_tok, p90_tok, p50_usd, p90_usd, _, _ = _prior_baseline_detailed(
        provider, model, task_tier, op_kind, ctx_band, now_us=now_us,
    )
    return p50_tok, p90_tok, p50_usd, p90_usd


def _derive_channel_cash_costs(
    *,
    provider: str,
    canon_model: str | None,
    p50_usd: Decimal,
    p90_usd: Decimal,
    p50_official_cny: Decimal | None,
    p90_official_cny: Decimal | None,
    channel_decision: ChannelDecision | None,
    pricing: Pricing,
    policy=None,
) -> tuple[Decimal | None, Decimal | None, Decimal | None, Decimal | None]:
    """Compute (cash_p50_cny, cash_p90_cny, cash_p50_usd, cash_p90_usd) strictly per pricing_mode."""
    fx = pricing.preferences.fx.usd_to_cny
    official = official_frozen_pricing()
    has_cny_table = bool(canon_model and official.has_official_cny_rate(provider, canon_model))

    if channel_decision is not None and channel_decision.status in ("matched", "manual", "default"):
        pm = channel_decision.pricing_mode
        if pm == "cny_per_official_usd":
            mult = channel_decision.multiplier_for(canon_model)
            if mult is not None:
                c50 = product(p50_usd, mult)
                c90 = product(p90_usd, mult)
                u50 = (c50 / fx) if fx > 0 else None
                u90 = (c90 / fx) if fx > 0 else None
                return c50, c90, u50, u90
        elif pm == "official_cny_table":
            # Retain forced-peak native CNY P90 independently even if P50 is unavailable (e.g. uncovered year 2028).
            if p50_official_cny is not None or p90_official_cny is not None:
                c90 = p90_official_cny if p90_official_cny is not None else p50_official_cny
                c50 = p50_official_cny if p50_official_cny is not None else c90
                u50 = (c50 / fx) if (c50 is not None and fx > 0) else None
                u90 = (c90 / fx) if (c90 is not None and fx > 0) else None
                return c50, c90, u50, u90
        elif pm == "official_usd":
            eff_fx = channel_decision.accounting_fx if channel_decision.accounting_fx is not None else fx
            c50 = product(p50_usd, eff_fx) if eff_fx > 0 else None
            c90 = product(p90_usd, eff_fx) if eff_fx > 0 else None
            return c50, c90, p50_usd, p90_usd

    # Quarantined / newly switched unbound card: conservative official retail CNY hold!
    # NEVER underestimate at 1.0x when official retail is ~7x CNY/USD.
    if channel_decision is not None and channel_decision.status in ("quarantined", "conflict"):
        if has_cny_table and p50_official_cny is not None and p90_official_cny is not None:
            u50 = (p50_official_cny / fx) if fx > 0 else None
            u90 = (p90_official_cny / fx) if fx > 0 else None
            return p50_official_cny, p90_official_cny, u50, u90
        max_cfg_mult = Decimal(0)
        if policy is not None and (ch_cfg := policy.api_channels.get(provider)) is not None:
            for prof in ch_cfg.profiles.values():
                if prof.multiplier is not None and prof.multiplier > max_cfg_mult:
                    max_cfg_mult = prof.multiplier
                for mv in prof.models.values():
                    if mv > max_cfg_mult:
                        max_cfg_mult = mv
        conservative_rate = max(fx, max_cfg_mult) if fx > 0 else max(Decimal("7.5"), max_cfg_mult)
        c50 = product(p50_usd, conservative_rate)
        c90 = product(p90_usd, conservative_rate)
        return c50, c90, p50_usd, p90_usd

    # Legacy unconfigured PAYG or subscription provider.
    if provider == "dsh" and has_cny_table and p50_official_cny is not None and p90_official_cny is not None:
        budget = policy.budget.get(provider) if policy is not None else None
        if budget and any(lim.currency == "CNY" for lim in budget.cash_limits().values()):
            return p50_official_cny, p90_official_cny, p50_usd, p90_usd
    c50 = product(p50_usd, fx) if fx > 0 else None
    c90 = product(p90_usd, fx) if fx > 0 else None
    return c50, c90, p50_usd, p90_usd


class EstimatorCorpus:
    """Pre-indexed read-only corpus for fast per-tag (subscription) and cross-channel (PAYG) estimation."""

    def __init__(self, units: list[EvidenceUnit]) -> None:
        # Aggregate per-operation settled samples; keep active operations counted as censored only!
        by_op: dict[tuple, list[EvidenceUnit]] = defaultdict(list)
        for u in units:
            key = ("op", u.op_pk) if u.op_pk is not None else ("u", u.ledger_id)
            by_op[key].append(u)

        official = official_frozen_pricing()
        # Subscriptions: strict per-subscription_tag isolation.
        # Tuple: (effort, tier, op_kind, band, total_tok, actual_usd, peak_usd, actual_cny, peak_cny)
        self._samples: dict[tuple[str, str, str | None], list[tuple]] = defaultdict(list)
        self._censored: dict[tuple[str, str, str | None, str | None], int] = defaultdict(int)
        # PAYG: cross-channel workload pooling across (provider, canonical_model).
        self._payg_samples: dict[tuple[str, str | None], list[tuple]] = defaultdict(list)
        self._payg_censored: dict[tuple[str, str | None, str | None], int] = defaultdict(int)

        for batch in by_op.values():
            first = batch[0]
            prov = first.provider
            tag = first.subscription_tag
            model = first.model
            effort = first.effort
            tier = first.task_tier
            op_kind = first.op_kind or "dispatch"

            is_payg = (first.billing_model == "payg") or (prov not in NATIVE_SOURCES)
            if any(u.is_active for u in batch):
                if is_payg:
                    self._payg_censored[(prov, model, effort)] += 1
                else:
                    self._censored[(prov, tag, model, effort)] += 1
                continue
            if any(u.state != "settled" or u.official_cost_usd is None or not u.counters_valid for u in batch):
                continue
            total_tok = sum((u.total_tokens or 0) for u in batch)
            total_usd = sum((u.official_cost_usd for u in batch if u.official_cost_usd is not None), Decimal(0))
            if total_tok <= 0 or total_usd <= 0:
                continue
            in_tok = sum((u.input_tokens or 0) for u in batch)
            uncached_tok = sum((u.uncached_input_tokens or 0) for u in batch)
            cached_tok = sum((u.cache_read_tokens or 0) for u in batch)
            out_tok = sum((u.output_tokens or 0) for u in batch)
            band = context_band(in_tok if in_tok > 0 else None)

            peak_usd = total_usd
            actual_cny: Decimal | None = None
            peak_cny: Decimal | None = None
            if model and (prov == "dsh" or official.has_official_cny_rate(prov, model)):
                sample_parts = {
                    "input_tokens": in_tok,
                    "uncached_input_tokens": uncached_tok,
                    "cache_read_tokens": cached_tok,
                    "output_tokens": out_tok,
                    "total_tokens": total_tok,
                }
                dims = {"billing_method": "api_equivalent", "route": "standard" if prov == "dsh" else "global"}
                sample_us = first.occurred_us or utc_microseconds(datetime.now(UTC))
                sample_dt = datetime.fromtimestamp(sample_us / US, UTC)
                if prov == "dsh":
                    pq = official.price(prov, model, sample_dt, sample_parts, dims, force_time_tier="peak")
                    if pq.get("cost_usd") is not None:
                        peak_usd = max(total_usd, Decimal(pq["cost_usd"]))
                if official.has_official_cny_rate(prov, model):
                    cq = official.price_official_cny(prov, model, sample_dt, sample_parts, dims)
                    cpq = official.price_official_cny(
                        prov, model, sample_dt, sample_parts, dims,
                        force_time_tier="peak" if prov == "dsh" else None,
                    )
                    if cq.get("cost_cny") is not None:
                        actual_cny = Decimal(cq["cost_cny"])
                    if cpq.get("cost_cny") is not None:
                        peak_cny = Decimal(cpq["cost_cny"])
                        if actual_cny is None:
                            actual_cny = peak_cny

            sample_tuple = (effort, tier, op_kind, band, Decimal(total_tok), total_usd, peak_usd, actual_cny, peak_cny)
            if is_payg:
                self._payg_samples[(prov, model)].append(sample_tuple)
            else:
                self._samples[(prov, tag, model)].append(sample_tuple)

    @staticmethod
    def _stats(items: list[tuple[Decimal, Decimal, Decimal, Decimal | None, Decimal | None]]) -> _CellStats:
        if not items:
            return _CellStats(0, Decimal(0), Decimal(0), Decimal(0), Decimal(0), None, None)
        toks = sorted(x[0] for x in items)
        usds_actual = sorted(x[1] for x in items)
        usds_peak = sorted(x[2] for x in items)
        cnys_actual = sorted(x[3] for x in items if x[3] is not None)
        cnys_peak = sorted(x[4] for x in items if x[4] is not None)
        return _CellStats(
            count=len(items),
            p50_tokens=_percentile(toks, 0.5),
            p90_tokens=_percentile(toks, 0.9),
            p50_usd=_percentile(usds_actual, 0.5),
            p90_usd=max(_percentile(usds_actual, 0.9), _percentile(usds_peak, 0.9)),
            p50_official_cny=_percentile(cnys_actual, 0.5) if cnys_actual else None,
            p90_official_cny=_percentile(cnys_peak, 0.9) if cnys_peak else None,
        )

    def estimate(
        self,
        *,
        provider: str,
        subscription_tag: str,
        model: str | None,
        effort: str | None,
        task_tier: str | None,
        op_kind: str = "dispatch",
        estimated_context_tokens: int | None = None,
        slot_5h: SlotEconomics | None = None,
        slot_7d: SlotEconomics | None = None,
        remaining_5h_pp: float | None = None,
        remaining_7d_pp: float | None = None,
        exposure: ExposureSummary | None = None,
        pause_remaining_percent: float = 5.0,
        remaining_cash_24h_usd: Decimal | None = None,
        remaining_cash_7d_usd: Decimal | None = None,
        remaining_cash_month_usd: Decimal | None = None,
        remaining_cash_windows: dict[str, tuple[str, Decimal]] | None = None,
        billing_model: str = "subscription",
        channel_decision: ChannelDecision | None = None,
        pricing: Pricing | None = None,
        policy=None,
        now_us: int | None = None,
        catalog_path=None,
    ) -> TaskEstimate:
        canon_model = canonical_model_id(model, provider) if model else None
        band = context_band(estimated_context_tokens)
        group = (
            (agy_quota_group(canon_model, override_path=catalog_path) or "gemini")
            if provider == "agy" and canon_model else "default"
        )
        eff_pricing = pricing or official_frozen_pricing()

        p50_tok, p90_tok, p50_usd, p90_usd, p50_off_cny, p90_off_cny = _prior_baseline_detailed(
            provider, canon_model, task_tier, op_kind, band, now_us=now_us,
        )

        # PAYG pools empirical workload samples across channels of the same (provider, canonical_model);
        # Subscriptions strictly isolate by (provider, subscription_tag, canonical_model).
        if billing_model == "payg":
            raw_samples = self._payg_samples.get((provider, canon_model), ())
            censored = self._payg_censored.get((provider, canon_model, effort), 0)
        else:
            raw_samples = self._samples.get((provider, subscription_tag, canon_model), ())
            censored = self._censored.get((provider, subscription_tag, canon_model, effort), 0)

        buckets: list[list[tuple]] = [[] for _ in range(5)]
        for s_effort, s_tier, s_op_kind, s_band, s_tok, s_usd, s_peak_usd, s_cny, s_peak_cny in raw_samples:
            item = (s_tok, s_usd, s_peak_usd, s_cny, s_peak_cny)
            if s_effort == effort and s_tier == task_tier and s_op_kind == op_kind and s_band == band:
                buckets[0].append(item)
            elif s_effort == effort and s_tier == task_tier and s_op_kind == op_kind:
                buckets[1].append(item)
            elif s_effort == effort and s_tier == task_tier:
                buckets[2].append(item)
            elif s_effort == effort:
                buckets[3].append(item)
            else:
                buckets[4].append(item)

        # Smooth bottom-up from coarsest disjoint complement (4) to finest leaf (0) with w(n) = n / (n + 8).
        total_n = 0
        finest_n = len(buckets[0])
        prior_mass = Decimal(1)
        for lvl in range(4, -1, -1):
            cell = self._stats(buckets[lvl])
            if cell.count > 0:
                total_n += cell.count
                p50_tok = _smooth(cell.count, cell.p50_tokens, p50_tok)
                p90_tok = _smooth(cell.count, cell.p90_tokens, p90_tok)
                p50_usd = _smooth(cell.count, cell.p50_usd, p50_usd)
                p90_usd = _smooth(cell.count, cell.p90_usd, p90_usd)
                if p50_off_cny is not None and cell.p50_official_cny is not None:
                    p50_off_cny = _smooth(cell.count, cell.p50_official_cny, p50_off_cny)
                if p90_off_cny is not None and cell.p90_official_cny is not None:
                    p90_off_cny = _smooth(cell.count, cell.p90_official_cny, p90_off_cny)
                prior_mass *= PRIOR_WEIGHT / (Decimal(cell.count) + PRIOR_WEIGHT)
        p90_tok = max(p90_tok, p50_tok)
        p90_usd = max(p90_usd, p50_usd)
        if p50_off_cny is not None and p90_off_cny is not None:
            p90_off_cny = max(p90_off_cny, p50_off_cny)

        cash_p50_cny, cash_p90_cny, cash_p50_usd, cash_p90_usd = _derive_channel_cash_costs(
            provider=provider,
            canon_model=canon_model,
            p50_usd=p50_usd,
            p90_usd=p90_usd,
            p50_official_cny=p50_off_cny,
            p90_official_cny=p90_off_cny,
            channel_decision=channel_decision,
            pricing=eff_pricing,
            policy=policy,
        )

        # Effective empirical weight = exact complement of remaining synthetic prior mass.
        eff_weight = float(Decimal(1) - prior_mass) if total_n > 0 else 0.0
        basis: Literal["empirical_bayes", "prior_only"] = "empirical_bayes" if total_n > 0 else "prior_only"
        max_n = total_n

        # Derive 5h / 7d percentage burn from Wave 3G SlotEconomics (only when calibrated!).
        est_5h = cons_5h = est_7d = cons_7d = None
        with localcontext() as ctx:
            ctx.prec = 28
            if slot_5h is not None and slot_5h.maturity != "warming_up":
                if slot_5h.usd_per_1pp and slot_5h.usd_per_1pp > 0:
                    est_5h = p50_usd / slot_5h.usd_per_1pp
                if slot_5h.conservative_usd_per_1pp and slot_5h.conservative_usd_per_1pp > 0:
                    cons_5h = p90_usd / slot_5h.conservative_usd_per_1pp
            if slot_7d is not None and slot_7d.maturity != "warming_up":
                if slot_7d.usd_per_1pp and slot_7d.usd_per_1pp > 0:
                    est_7d = p50_usd / slot_7d.usd_per_1pp
                if slot_7d.conservative_usd_per_1pp and slot_7d.conservative_usd_per_1pp > 0:
                    cons_7d = p90_usd / slot_7d.conservative_usd_per_1pp

        res_5h = exposure.total_5h_pp if exposure is not None else Decimal(0)
        res_7d = exposure.total_7d_pp if exposure is not None else Decimal(0)
        res_usd = exposure.total_usd if exposure is not None else Decimal(0)

        eff_rem_5h = (
            max(Decimal(0), Decimal(f"{remaining_5h_pp:.6f}") - res_5h)
            if remaining_5h_pp is not None else None
        )
        eff_rem_7d = (
            max(Decimal(0), Decimal(f"{remaining_7d_pp:.6f}") - res_7d)
            if remaining_7d_pp is not None else None
        )
        post_5h = (eff_rem_5h - cons_5h) if (eff_rem_5h is not None and cons_5h is not None) else eff_rem_5h
        post_7d = (eff_rem_7d - cons_7d) if (eff_rem_7d is not None and cons_7d is not None) else eff_rem_7d

        pause_d = Decimal(f"{pause_remaining_percent:.6f}")
        touches_pause = False
        if post_5h is not None and post_5h <= pause_d:
            touches_pause = True
        if post_7d is not None and post_7d <= pause_d:
            touches_pause = True

        # Cash budget check across ALL configured windows (24h, 7d, month) in native currency!
        exceeds_cash = False
        cash_budget_currency: str | None = None
        if remaining_cash_windows:
            for _slot, (ccy, avail_amt) in remaining_cash_windows.items():
                cash_budget_currency = cash_budget_currency or ccy
                req_amt = cash_p90_cny if ccy == "CNY" else (cash_p90_usd if cash_p90_usd is not None else p90_usd)
                if req_amt is not None and req_amt > avail_amt:
                    exceeds_cash = True
            adj_24h_cash = remaining_cash_24h_usd
            adj_7d_cash = remaining_cash_7d_usd
            adj_month_cash = remaining_cash_month_usd
        else:
            adj_24h_cash = (
                max(Decimal(0), remaining_cash_24h_usd - res_usd)
                if remaining_cash_24h_usd is not None else None
            )
            adj_7d_cash = (
                max(Decimal(0), remaining_cash_7d_usd - res_usd)
                if remaining_cash_7d_usd is not None else None
            )
            adj_month_cash = (
                max(Decimal(0), remaining_cash_month_usd - res_usd)
                if remaining_cash_month_usd is not None else None
            )
            req_usd = cash_p90_usd if cash_p90_usd is not None else p90_usd
            if adj_24h_cash is not None and req_usd > adj_24h_cash:
                exceeds_cash = True
            if adj_7d_cash is not None and req_usd > adj_7d_cash:
                exceeds_cash = True
            if adj_month_cash is not None and req_usd > adj_month_cash:
                exceeds_cash = True

        return TaskEstimate(
            provider=provider,
            subscription_tag=subscription_tag,
            model=canon_model,
            effort=effort,
            task_tier=task_tier,
            op_kind=op_kind,
            context_band=band,
            quota_group=group,
            basis=basis,
            sample_count=finest_n if finest_n > 0 else max_n,
            effective_weight=eff_weight,
            censored_task_count=censored,
            p50_tokens=int(round(p50_tok)),
            p90_tokens=int(round(p90_tok)),
            p50_usd=p50_usd,
            p90_usd=p90_usd,
            estimated_5h_pp=est_5h,
            conservative_5h_pp=cons_5h,
            estimated_7d_pp=est_7d,
            conservative_7d_pp=cons_7d,
            effective_remaining_5h_pp=eff_rem_5h,
            effective_remaining_7d_pp=eff_rem_7d,
            post_task_conservative_5h_pp=post_5h,
            post_task_conservative_7d_pp=post_7d,
            touches_pause_line=touches_pause,
            exceeds_cash_budget=exceeds_cash,
            remaining_cash_7d_usd=adj_7d_cash,
            remaining_cash_month_usd=adj_month_cash,
            api_channel_tag=channel_decision.tag if channel_decision is not None else None,
            pricing_mode=channel_decision.pricing_mode if channel_decision is not None else None,
            cash_p50_cny=cash_p50_cny,
            cash_p90_cny=cash_p90_cny,
            cash_p50_usd=cash_p50_usd,
            cash_p90_usd=cash_p90_usd,
            remaining_cash_24h_usd=adj_24h_cash,
            cash_budget_currency=cash_budget_currency,
        )


def load_estimator_corpus(
    db: sqlite3.Connection | None,
    pricing: Pricing,
    *,
    policy=None,
    providers: tuple[str, ...] | list[str] | None = None,
    now: datetime | None = None,
    days: int = _DEFAULT_LOOKBACK_DAYS,
) -> EstimatorCorpus:
    """Build a read-only EstimatorCorpus from Mode B usage evidence."""
    if db is None:
        return EstimatorCorpus([])
    ts = now if now is not None else datetime.now(UTC)
    now_us = utc_microseconds(ts)
    since_us = now_us - max(1, min(days, 28)) * 86400 * US
    units, _ = iter_usage_evidence(
        db, pricing, policy=policy, providers=providers, since_us=since_us, until_us=now_us,
    )
    return EstimatorCorpus(units)


def estimate_single_candidate(
    db: sqlite3.Connection | None,
    policy,
    pricing: Pricing,
    *,
    provider: str,
    subscription_tag: str,
    model: str | None,
    effort: str | None,
    task_tier: str | None = None,
    op_kind: str = "dispatch",
    estimated_context_tokens: int | None = None,
    slot_5h: SlotEconomics | None = None,
    slot_7d: SlotEconomics | None = None,
    remaining_5h_pp: float | None = None,
    remaining_7d_pp: float | None = None,
    remaining_cash_7d_usd: Decimal | None = None,
    remaining_cash_month_usd: Decimal | None = None,
    now: datetime | None = None,
    catalog_path=None,
) -> TaskEstimate:
    """Convenience single-candidate read-only estimator."""
    ts = now if now is not None else datetime.now(UTC)
    now_us = utc_microseconds(ts)
    corpus = load_estimator_corpus(db, pricing, policy=policy, providers=(provider,), now=ts)
    journal = read_journal(db, provider, subscription_tag) if db is not None else QuotaJournal(provider, subscription_tag)
    canon = canonical_model_id(model, provider) if model else None
    group = (
        (agy_quota_group(canon, override_path=catalog_path) or "gemini")
        if provider == "agy" and canon else "default"
    )
    exposure = summarize_exposure(journal, group=group, now_us=now_us)
    pause_pct = policy.quota_alert.pause_remaining_percent if policy is not None else 5.0
    return corpus.estimate(
        provider=provider,
        subscription_tag=subscription_tag,
        model=canon,
        effort=effort,
        task_tier=task_tier,
        op_kind=op_kind,
        estimated_context_tokens=estimated_context_tokens,
        slot_5h=slot_5h,
        slot_7d=slot_7d,
        remaining_5h_pp=remaining_5h_pp,
        remaining_7d_pp=remaining_7d_pp,
        exposure=exposure,
        pause_remaining_percent=pause_pct,
        remaining_cash_7d_usd=remaining_cash_7d_usd,
        remaining_cash_month_usd=remaining_cash_month_usd,
        pricing=pricing,
        policy=policy,
        now_us=now_us,
        catalog_path=catalog_path,
    )
