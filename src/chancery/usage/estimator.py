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

from chancery.agents.models import canonical_model_id
from chancery.agents.quota import NATIVE_SOURCES, agy_quota_group
from chancery.agents.quota_signals import US
from chancery.common import utc_microseconds

from .evidence import EvidenceUnit, iter_usage_evidence, official_frozen_pricing
from .normalization import PricingEvidence
from .pricing import Pricing, display, display_metadata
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

    def to_dict(self, pricing: Pricing) -> dict:
        meta = display_metadata(pricing.preferences)

        def disp(v: Decimal | None, digits: int = 4) -> str | None:
            if v is None:
                return None
            return _fmt(Decimal(display(v, meta)), digits)

        return {
            "provider": self.provider,
            "subscription_tag": self.subscription_tag,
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
            "cost_display": {"p50": disp(self.p50_usd, 4), "p90": disp(self.p90_usd, 4)},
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
                "7d": _fmt(self.remaining_cash_7d_usd, 4),
                "month": _fmt(self.remaining_cash_month_usd, 4),
            },
        }


def _prior_baseline(
    provider: str,
    model: str | None,
    task_tier: str | None,
    op_kind: str,
    ctx_band: str,
) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """Compute conservative official-priced synthetic prior (p50_tok, p90_tok, p50_usd, p90_usd)."""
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

    official = official_frozen_pricing()
    canon = canonical_model_id(model, provider) if model else None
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
    ev = PricingEvidence(
        provider=provider,
        family=canon,
        raw_model=model,
        occurred_us=None,
        time_basis="native_utc",
        parts=parts,
        dimensions=dims,
        dimension_sources={"billing_method": "prior", "route": "prior", "tier": "prior"},
        issues=(),
        model_source="prior",
    )
    quote = ev.quote(official)
    raw_usd = quote.get("cost_usd")
    if raw_usd is not None:
        p50_usd = Decimal(str(raw_usd))
    else:
        # Generic fallback rate ~$3/M input, $15/M output when model is unknown to frozen table.
        p50_usd = (Decimal(eff_uncached) * Decimal("3") + Decimal(eff_out) * Decimal("15")) / Decimal(1_000_000)
    p90_usd = p50_usd * _P90_PRIOR_MULTIPLIER
    return p50_tok, p90_tok, p50_usd, p90_usd


class EstimatorCorpus:
    """Pre-indexed read-only corpus for fast per-tag Empirical Bayes estimation."""

    def __init__(self, units: list[EvidenceUnit]) -> None:
        # Aggregate per-operation settled samples; keep active operations counted as censored only!
        by_op: dict[tuple, list[EvidenceUnit]] = defaultdict(list)
        for u in units:
            key = ("op", u.op_pk) if u.op_pk is not None else ("u", u.ledger_id)
            by_op[key].append(u)

        # Strict per-subscription_tag isolation: every sample and every censored count is keyed by subscription_tag.
        self._samples: dict[tuple[str, str, str | None], list[tuple[str | None, str | None, str, str, Decimal, Decimal]]] = defaultdict(list)
        self._censored: dict[tuple[str, str, str | None, str | None], int] = defaultdict(int)

        for batch in by_op.values():
            first = batch[0]
            prov = first.provider
            tag = first.subscription_tag
            model = first.model
            effort = first.effort
            tier = first.task_tier
            op_kind = first.op_kind or "dispatch"

            if any(u.is_active for u in batch):
                self._censored[(prov, tag, model, effort)] += 1
                continue
            if any(u.state != "settled" or u.official_cost_usd is None or not u.counters_valid for u in batch):
                continue
            total_tok = sum((u.total_tokens or 0) for u in batch)
            total_usd = sum((u.official_cost_usd for u in batch if u.official_cost_usd is not None), Decimal(0))
            if total_tok <= 0 or total_usd <= 0:
                continue
            in_tok = sum((u.input_tokens or 0) for u in batch)
            band = context_band(in_tok if in_tok > 0 else None)
            self._samples[(prov, tag, model)].append((effort, tier, op_kind, band, Decimal(total_tok), total_usd))

    @staticmethod
    def _stats(items: list[tuple[Decimal, Decimal]]) -> _CellStats:
        if not items:
            return _CellStats(0, Decimal(0), Decimal(0), Decimal(0), Decimal(0))
        toks = sorted(x[0] for x in items)
        usds = sorted(x[1] for x in items)
        return _CellStats(
            count=len(items),
            p50_tokens=_percentile(toks, 0.5),
            p90_tokens=_percentile(toks, 0.9),
            p50_usd=_percentile(usds, 0.5),
            p90_usd=_percentile(usds, 0.9),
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
        remaining_cash_7d_usd: Decimal | None = None,
        remaining_cash_month_usd: Decimal | None = None,
        catalog_path=None,
    ) -> TaskEstimate:
        canon_model = canonical_model_id(model, provider) if model else None
        band = context_band(estimated_context_tokens)
        group = (
            (agy_quota_group(canon_model, override_path=catalog_path) or "gemini")
            if provider == "agy" and canon_model else "default"
        )

        p50_tok, p90_tok, p50_usd, p90_usd = _prior_baseline(
            provider, canon_model, task_tier, op_kind, band,
        )

        # Partition this (provider, subscription_tag, canon_model)'s samples into 5 DISJOINT
        # specificity buckets so no sample is ever smoothed/counted more than once and no other
        # subscription_tag ever contaminates this estimate.
        buckets: list[list[tuple[Decimal, Decimal]]] = [[] for _ in range(5)]
        for s_effort, s_tier, s_op_kind, s_band, s_tok, s_usd in self._samples.get(
            (provider, subscription_tag, canon_model), ()
        ):
            pair = (s_tok, s_usd)
            if s_effort == effort and s_tier == task_tier and s_op_kind == op_kind and s_band == band:
                buckets[0].append(pair)
            elif s_effort == effort and s_tier == task_tier and s_op_kind == op_kind:
                buckets[1].append(pair)
            elif s_effort == effort and s_tier == task_tier:
                buckets[2].append(pair)
            elif s_effort == effort:
                buckets[3].append(pair)
            else:
                buckets[4].append(pair)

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
                prior_mass *= PRIOR_WEIGHT / (Decimal(cell.count) + PRIOR_WEIGHT)
        p90_tok = max(p90_tok, p50_tok)
        p90_usd = max(p90_usd, p50_usd)

        # Effective empirical weight = exact complement of remaining synthetic prior mass.
        eff_weight = float(Decimal(1) - prior_mass) if total_n > 0 else 0.0
        basis: Literal["empirical_bayes", "prior_only"] = "empirical_bayes" if total_n > 0 else "prior_only"
        censored = self._censored.get((provider, subscription_tag, canon_model, effort), 0)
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

        # Cash budget check (strictly subtracting in-flight live_holds + unresolved_exposure USD!).
        adj_7d_cash = (
            max(Decimal(0), remaining_cash_7d_usd - res_usd)
            if remaining_cash_7d_usd is not None else None
        )
        adj_month_cash = (
            max(Decimal(0), remaining_cash_month_usd - res_usd)
            if remaining_cash_month_usd is not None else None
        )
        exceeds_cash = False
        if adj_7d_cash is not None and p90_usd > adj_7d_cash:
            exceeds_cash = True
        if adj_month_cash is not None and p90_usd > adj_month_cash:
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
        catalog_path=catalog_path,
    )
