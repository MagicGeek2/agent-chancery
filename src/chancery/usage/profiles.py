"""Dual-scope (operation & task_lifecycle) efficiency profiles and bounded qeprof cache.

Implements Wave 3F (v5 Section 3.1):
  - Per-tag `(subscription_tag, provider, model, effort, task_tier)` and cross-tag
    `(provider, model, effort, task_tier)` efficiency views.
  - Operation-level (per turn/unit) and task-lifecycle-level (whole task including
    settled waste from failed/cancelled operations, while censoring tasks whose authoritative
    current operation is still active).
  - Strict numerator/denominator alignment for blended USD/1M and `failed_waste_share`,
    ALL-units completeness for ratio/distribution metrics, and exact `totals.*_usd` parity.
  - Bounded 16 KiB `probe/qeprof-<provider>-<tag_digest>` write-path cache strictly isolated
    to a single `(provider, tag)` inside mode-b/2's `ns='inventory'` metadata namespace.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import sqlite3

from chancery.agents.quota import NATIVE_SOURCES
from chancery.agents.tag_history import tag_digest
from chancery.common import utc_microseconds
from chancery.state.modeb_schema import dump_json, read_meta

from .evidence import EvidenceUnit, is_local_override_pricing, iter_usage_evidence, usage_fingerprint
from .pricing import Pricing, _exact, display, display_metadata


QEPROF_MAX_BYTES = 16384


def qeprof_key(provider: str, tag: str) -> str:
    return f"probe/qeprof-{provider}-{tag_digest(tag)}"


def _add_dec(left: Decimal, right: Decimal) -> Decimal:
    with _exact(max(left.adjusted(), right.adjusted()) -
                min(left.as_tuple().exponent, right.as_tuple().exponent) + 2):
        return left + right


def _ratio(num: int, den: int) -> float | None:
    if den <= 0 or num < 0:
        return None
    return round(num / den, 6)


def _dec_div_float(num: Decimal, den: Decimal | int, *, digits: int = 6) -> float | None:
    den_d = Decimal(den)
    if den_d <= 0:
        return None
    with localcontext() as ctx:
        ctx.prec = 28
        return round(float(num / den_d), digits)


def _int_stats(values: list[int]) -> dict | None:
    if not values:
        return None
    ordered = sorted(values)
    n = len(ordered)
    p50 = ordered[(n - 1) // 2] if n % 2 == 1 else (ordered[n // 2 - 1] + ordered[n // 2]) / 2
    p90 = ordered[min(n - 1, (9 * n - 1) // 10)]
    return {
        "mean": round(sum(ordered) / n, 3),
        "p50": round(float(p50), 3),
        "p90": int(p90),
    }


def _float_stats(values: list[float]) -> dict | None:
    if not values:
        return None
    ordered = sorted(values)
    n = len(ordered)
    p50 = ordered[(n - 1) // 2] if n % 2 == 1 else (ordered[n // 2 - 1] + ordered[n // 2]) / 2
    p90 = ordered[min(n - 1, (9 * n - 1) // 10)]
    return {
        "mean": round(sum(ordered) / n, 6),
        "p50": round(p50, 6),
        "p90": round(p90, 6),
    }


def _dec_stats(values: list[Decimal], *, digits: int = 6) -> dict | None:
    if not values:
        return None
    ordered = sorted(values)
    n = len(ordered)
    with localcontext() as ctx:
        ctx.prec = 28
        mean_d = sum(ordered, Decimal(0)) / Decimal(n)
        p50_d = ordered[(n - 1) // 2] if n % 2 == 1 else (ordered[n // 2 - 1] + ordered[n // 2]) / Decimal(2)
        p90_d = ordered[min(n - 1, (9 * n - 1) // 10)]
    fmt = f"{{:.{digits}f}}"
    return {
        "mean": fmt.format(mean_d),
        "p50": fmt.format(p50_d),
        "p90": fmt.format(p90_d),
    }


@dataclass(slots=True)
class _OpAggregate:
    provider: str
    subscription_tag: str
    billing_model: str
    task_id: str | None
    op_pk: int | None
    model: str | None
    effort: str | None
    task_tier: str | None
    business_outcome: str | None
    is_active: bool
    elapsed_us: int | None
    input_tokens: int
    has_input: bool
    uncached_input_tokens: int
    has_uncached: bool
    cache_read_tokens: int
    has_cache_read: bool
    cache_write_tokens: int
    output_tokens: int
    has_output: bool
    reasoning_tokens: int
    has_reasoning: bool
    total_tokens: int
    has_total: bool
    long_context: bool
    # Complete-op USD (all units priced/official) for unbiased distributions and blended rates
    official_usd: Decimal
    has_official: bool
    effective_base_usd: Decimal
    effective_adjusted_usd: Decimal
    priced: bool
    # Unit-level priced USD totals (matches usage report / policy budget reported totals even on partial ops)
    reported_official_usd: Decimal
    reported_effective_base_usd: Decimal
    reported_effective_adjusted_usd: Decimal
    unit_count: int
    unpriced_units: int


def _aggregate_operations(units: list[EvidenceUnit]) -> list[_OpAggregate]:
    """Combine ledger units belonging to one operation with ALL-units completeness for distributions."""
    grouped: dict[tuple, list[EvidenceUnit]] = defaultdict(list)
    for unit in units:
        key = ("op", unit.op_pk) if unit.op_pk is not None else ("unit", unit.ledger_id)
        grouped[key].append(unit)

    result: list[_OpAggregate] = []
    for batch in grouped.values():
        first = batch[0]
        in_tok = uncached = cache_read = cache_write = out_tok = reasoning = total_tok = 0
        all_valid = all(u.counters_valid for u in batch)
        all_in = all_valid
        all_uncached = all_valid
        all_cache_read = all_valid
        all_out = all_valid
        all_reasoning = all_valid
        all_total = all_valid
        long_ctx = False

        rep_off = Decimal(0)
        rep_eff_base = Decimal(0)
        rep_eff_adj = Decimal(0)
        all_official = True
        all_priced = True
        unpriced_units = 0
        model = first.model
        effort = first.effort

        for u in batch:
            if model is None and u.model is not None:
                model = u.model
            if effort is None and u.effort is not None:
                effort = u.effort
            if u.counters_valid:
                if u.input_tokens is not None:
                    in_tok += u.input_tokens
                else:
                    all_in = False
                if u.uncached_input_tokens is not None:
                    uncached += u.uncached_input_tokens
                else:
                    all_uncached = False
                if u.cache_read_tokens is not None:
                    cache_read += u.cache_read_tokens
                else:
                    all_cache_read = False
                if u.cache_write_tokens is not None:
                    cache_write += u.cache_write_tokens
                if u.output_tokens is not None:
                    out_tok += u.output_tokens
                else:
                    all_out = False
                if u.reasoning_tokens is not None:
                    reasoning += u.reasoning_tokens
                else:
                    all_reasoning = False
                if u.total_tokens is not None:
                    total_tok += u.total_tokens
                else:
                    all_total = False
                if u.long_context:
                    long_ctx = True
            if u.official_cost_usd is not None:
                rep_off = _add_dec(rep_off, u.official_cost_usd)
            else:
                all_official = False
            if u.effective_base_cost_usd is not None and u.effective_adjusted_cost_usd is not None:
                rep_eff_base = _add_dec(rep_eff_base, u.effective_base_cost_usd)
                rep_eff_adj = _add_dec(rep_eff_adj, u.effective_adjusted_cost_usd)
            else:
                all_priced = False
                unpriced_units += 1

        result.append(_OpAggregate(
            provider=first.provider,
            subscription_tag=first.subscription_tag,
            billing_model=first.billing_model,
            task_id=first.task_id,
            op_pk=first.op_pk,
            model=model,
            effort=effort,
            task_tier=first.task_tier,
            business_outcome=first.business_outcome,
            is_active=any(u.is_active for u in batch),
            elapsed_us=first.elapsed_us,
            input_tokens=in_tok if all_in else 0,
            has_input=all_in,
            uncached_input_tokens=uncached if all_uncached else 0,
            has_uncached=all_uncached,
            cache_read_tokens=cache_read if all_cache_read else 0,
            has_cache_read=all_cache_read,
            cache_write_tokens=cache_write if all_valid else 0,
            output_tokens=out_tok if all_out else 0,
            has_output=all_out,
            reasoning_tokens=reasoning if all_reasoning else 0,
            has_reasoning=all_reasoning,
            total_tokens=total_tok if all_total else 0,
            has_total=all_total,
            long_context=long_ctx,
            official_usd=rep_off if all_official else Decimal(0),
            has_official=all_official,
            effective_base_usd=rep_eff_base if all_priced else Decimal(0),
            effective_adjusted_usd=rep_eff_adj if all_priced else Decimal(0),
            priced=all_priced,
            reported_official_usd=rep_off,
            reported_effective_base_usd=rep_eff_base,
            reported_effective_adjusted_usd=rep_eff_adj,
            unit_count=len(batch),
            unpriced_units=unpriced_units,
        ))
    return result


def _summarize_ops(
    samples: list[_OpAggregate],
    *,
    meta_fields: dict,
    metadata: dict,
    price_basis: str,
) -> dict:
    in_sum = uncached_sum = cache_read_sum = out_sum = reasoning_sum = total_sum = 0
    in_out_in = in_out_out = 0
    unc_out_in = unc_out_out = 0
    cache_in = cache_rd = 0
    reas_num = reas_den = 0

    # Dedicated aligned numerators & denominators for blended USD / 1M tokens.
    blended_off_usd = Decimal(0)
    blended_off_tokens = 0
    blended_eff_usd = Decimal(0)
    blended_eff_tokens = 0

    # Unit-level reported USD totals (exact parity with usage report / policy budget).
    off_total = Decimal(0)
    eff_base_total = Decimal(0)
    eff_adj_total = Decimal(0)

    long_ctx_count = 0
    priced_count = 0
    unpriced_count = 0

    tok_dist: list[int] = []
    elapsed_dist: list[float] = []
    off_dist: list[Decimal] = []
    eff_dist: list[Decimal] = []
    disp_dist: list[Decimal] = []

    for s in samples:
        if s.has_input:
            in_sum += s.input_tokens
        if s.has_uncached:
            uncached_sum += s.uncached_input_tokens
        if s.has_cache_read:
            cache_read_sum += s.cache_read_tokens
        if s.has_output:
            out_sum += s.output_tokens
        if s.has_reasoning:
            reasoning_sum += s.reasoning_tokens
        if s.has_total:
            total_sum += s.total_tokens
            tok_dist.append(s.total_tokens)
        if s.has_input and s.has_output:
            in_out_in += s.input_tokens
            in_out_out += s.output_tokens
        if s.has_uncached and s.has_output:
            unc_out_in += s.uncached_input_tokens
            unc_out_out += s.output_tokens
        if s.has_input and s.has_cache_read:
            cache_in += s.input_tokens
            cache_rd += s.cache_read_tokens
        if s.has_reasoning and s.has_output:
            reas_num += s.reasoning_tokens
            reas_den += s.output_tokens
        if s.long_context:
            long_ctx_count += 1
        if s.elapsed_us is not None:
            elapsed_dist.append(s.elapsed_us / 1_000_000.0)

        off_total = _add_dec(off_total, s.reported_official_usd)
        eff_base_total = _add_dec(eff_base_total, s.reported_effective_base_usd)
        eff_adj_total = _add_dec(eff_adj_total, s.reported_effective_adjusted_usd)

        if s.has_official:
            off_dist.append(s.official_usd)
            if s.has_total and s.total_tokens > 0:
                blended_off_usd = _add_dec(blended_off_usd, s.official_usd)
                blended_off_tokens += s.total_tokens
        if s.priced:
            priced_count += 1
            eff_dist.append(s.effective_adjusted_usd)
            disp_dist.append(Decimal(display(s.effective_adjusted_usd, metadata)))
            if s.has_total and s.total_tokens > 0:
                blended_eff_usd = _add_dec(blended_eff_usd, s.effective_adjusted_usd)
                blended_eff_tokens += s.total_tokens
        else:
            unpriced_count += 1

    n = len(samples)
    blended_official = (
        _dec_div_float(blended_off_usd * Decimal(1_000_000), blended_off_tokens, digits=6)
        if blended_off_tokens > 0 else None
    )
    blended_effective = (
        _dec_div_float(blended_eff_usd * Decimal(1_000_000), blended_eff_tokens, digits=6)
        if blended_eff_tokens > 0 else None
    )

    return {
        **meta_fields,
        "price_basis": price_basis,
        "display_currency": metadata["display_currency"],
        "sample_count": n,
        "priced_count": priced_count,
        "unpriced_count": unpriced_count,
        "input_output_ratio": _ratio(in_out_in, in_out_out),
        "uncached_input_output_ratio": _ratio(unc_out_in, unc_out_out),
        "cache_hit_rate": _ratio(cache_rd, cache_in),
        "reasoning_share": _ratio(reas_num, reas_den),
        "long_context_share": round(long_ctx_count / n, 6) if n else None,
        "blended_api_usd_per_1m_tokens": blended_official,
        "effective_usd_per_1m_tokens": blended_effective,
        "tokens": _int_stats(tok_dist),
        "elapsed_seconds": _float_stats(elapsed_dist),
        "official_usd": _dec_stats(off_dist),
        "effective_usd": _dec_stats(eff_dist),
        "display_cost": _dec_stats(disp_dist, digits=4),
        "totals": {
            "input_tokens": in_sum,
            "uncached_input_tokens": uncached_sum,
            "cache_read_tokens": cache_read_sum,
            "output_tokens": out_sum,
            "reasoning_tokens": reasoning_sum,
            "total_tokens": total_sum,
            "official_usd": format(off_total, "f"),
            "effective_base_usd": format(eff_base_total, "f"),
            "effective_adjusted_usd": format(eff_adj_total, "f"),
            "display_cost": display(eff_adj_total, metadata),
        },
    }


def _authoritative_task_states(db: sqlite3.Connection) -> dict[tuple[str, str], tuple[bool, str | None, int]]:
    """Read authoritative current operation active/business state and op count per task."""
    rows = db.execute("""
        SELECT o.provider, t.task_id, o.active, o.business,
               (SELECT COUNT(*) FROM operation o2 WHERE o2.task = t.id) AS total_ops
        FROM task t
        JOIN operation o ON o.task = t.id AND o.is_current = 1
    """).fetchall()
    return {
        (row["provider"], row["task_id"]): (bool(row["active"]), row["business"], int(row["total_ops"]))
        for row in rows
    }


def _build_task_lifecycle_groups(
    ops: list[_OpAggregate],
    *,
    task_states: dict[tuple[str, str], tuple[bool, str | None, int]],
    by_tag: bool,
    metadata: dict,
    price_basis: str,
) -> list[dict]:
    """Aggregate operations into whole-task lifecycles with authoritative censoring, outcome & tag isolation."""
    tasks: dict[tuple, list[_OpAggregate]] = defaultdict(list)
    for op in ops:
        if op.task_id is None:
            continue
        # Per-tag view strictly isolates by subscription_tag so cross-tag followups never mix accounts.
        tkey = (op.subscription_tag, op.provider, op.task_id) if by_tag else (op.provider, op.task_id)
        tasks[tkey].append(op)

    buckets: dict[tuple, list[dict]] = defaultdict(list)
    censored_counts: dict[tuple, int] = defaultdict(int)

    for tkey, task_ops in tasks.items():
        task_ops.sort(key=lambda x: x.op_pk if x.op_pk is not None else -1)
        primary = task_ops[0]
        provider = primary.provider
        task_id = primary.task_id
        key = (
            (primary.subscription_tag, provider, primary.model, primary.effort, primary.task_tier)
            if by_tag else
            (provider, primary.model, primary.effort, primary.task_tier)
        )

        auth = task_states.get((provider, task_id)) if task_id is not None else None
        is_inflight = any(op.is_active for op in task_ops) or (auth is not None and auth[0])
        if is_inflight:
            censored_counts[key] += 1
            continue

        last_outcome = auth[1] if (auth is not None and auth[1] is not None) else task_ops[-1].business_outcome
        task_succeeded = last_outcome == "succeeded"

        rep_off = Decimal(0)
        rep_eff_base = Decimal(0)
        rep_eff_adj = Decimal(0)
        waste_off = Decimal(0)
        waste_eff = Decimal(0)
        tok_total = 0
        elapsed_total = 0
        in_tok = uncached = cache_read = out_tok = reasoning = 0

        all_in = all(op.has_input for op in task_ops)
        all_unc = all(op.has_uncached for op in task_ops)
        all_cr = all(op.has_cache_read for op in task_ops)
        all_out = all(op.has_output for op in task_ops)
        all_reas = all(op.has_reasoning for op in task_ops)
        all_tok = all(op.has_total for op in task_ops)
        all_elapsed = all(op.elapsed_us is not None for op in task_ops)
        all_priced = all(op.priced for op in task_ops)
        all_official = all(op.has_official for op in task_ops)
        long_ctx = any(op.long_context for op in task_ops)

        for op in task_ops:
            if all_in:
                in_tok += op.input_tokens
            if all_unc:
                uncached += op.uncached_input_tokens
            if all_cr:
                cache_read += op.cache_read_tokens
            if all_out:
                out_tok += op.output_tokens
            if all_reas:
                reasoning += op.reasoning_tokens
            if all_tok:
                tok_total += op.total_tokens
            if all_elapsed and op.elapsed_us is not None:
                elapsed_total += op.elapsed_us

            rep_off = _add_dec(rep_off, op.reported_official_usd)
            rep_eff_base = _add_dec(rep_eff_base, op.reported_effective_base_usd)
            rep_eff_adj = _add_dec(rep_eff_adj, op.reported_effective_adjusted_usd)

            op_failed = (not task_succeeded) or (op.business_outcome not in ("succeeded", None))
            if op_failed:
                waste_off = _add_dec(waste_off, op.reported_official_usd)
                waste_eff = _add_dec(waste_eff, op.reported_effective_adjusted_usd)

        ops_count = auth[2] if (auth is not None and not by_tag) else len(task_ops)
        buckets[key].append({
            "agg": _OpAggregate(
                provider=provider,
                subscription_tag=primary.subscription_tag,
                billing_model=primary.billing_model,
                task_id=task_id,
                op_pk=primary.op_pk,
                model=primary.model,
                effort=primary.effort,
                task_tier=primary.task_tier,
                business_outcome=last_outcome,
                is_active=False,
                elapsed_us=elapsed_total if all_elapsed else None,
                input_tokens=in_tok if all_in else 0,
                has_input=all_in,
                uncached_input_tokens=uncached if all_unc else 0,
                has_uncached=all_unc,
                cache_read_tokens=cache_read if all_cr else 0,
                has_cache_read=all_cr,
                cache_write_tokens=0,
                output_tokens=out_tok if all_out else 0,
                has_output=all_out,
                reasoning_tokens=reasoning if all_reas else 0,
                has_reasoning=all_reas,
                total_tokens=tok_total if all_tok else 0,
                has_total=all_tok,
                long_context=long_ctx,
                official_usd=rep_off if all_official else Decimal(0),
                has_official=all_official,
                effective_base_usd=rep_eff_base if all_priced else Decimal(0),
                effective_adjusted_usd=rep_eff_adj if all_priced else Decimal(0),
                priced=all_priced,
                reported_official_usd=rep_off,
                reported_effective_base_usd=rep_eff_base,
                reported_effective_adjusted_usd=rep_eff_adj,
                unit_count=sum(o.unit_count for o in task_ops),
                unpriced_units=sum(o.unpriced_units for o in task_ops),
            ),
            "succeeded": task_succeeded,
            "ops_count": ops_count,
            "waste_off": waste_off,
            "waste_eff": waste_eff,
        })

    rows: list[dict] = []
    all_keys = sorted(buckets.keys() | censored_counts.keys(), key=lambda k: tuple("" if x is None else str(x) for x in k))
    for key in all_keys:
        items = buckets.get(key, [])
        if by_tag:
            tag, provider, model, effort, task_tier = key
            meta = {
                "subscription_tag": tag,
                "provider": provider,
                "model": model,
                "effort": effort,
                "task_tier": task_tier,
            }
        else:
            provider, model, effort, task_tier = key
            meta = {
                "provider": provider,
                "model": model,
                "effort": effort,
                "task_tier": task_tier,
            }
        summary = _summarize_ops([x["agg"] for x in items], meta_fields=meta, metadata=metadata, price_basis=price_basis)
        if not items:
            summary.update({
                "in_flight_censored_tasks": censored_counts[key],
                "succeeded_tasks": 0,
                "failed_or_cancelled_tasks": 0,
                "mean_ops_per_task": None,
                "failed_waste_official_usd": "0",
                "failed_waste_effective_usd": "0",
                "failed_waste_display_cost": display(Decimal(0), metadata),
                "failed_waste_share": None,
            })
            rows.append(summary)
            continue
        succ = sum(1 for x in items if x["succeeded"])
        fail = len(items) - succ
        waste_off_sum = Decimal(0)
        waste_eff_sum = Decimal(0)
        for item in items:
            waste_off_sum = _add_dec(waste_off_sum, item["waste_off"])
            waste_eff_sum = _add_dec(waste_eff_sum, item["waste_eff"])
        total_off_sum = Decimal(summary["totals"]["official_usd"])
        if total_off_sum > 0:
            waste_share = _dec_div_float(waste_off_sum, total_off_sum, digits=6)
        elif summary["unpriced_count"] > 0 or any(not x["agg"].has_official for x in items):
            waste_share = None
        else:
            waste_share = 0.0
        summary.update({
            "in_flight_censored_tasks": censored_counts.get(key, 0),
            "succeeded_tasks": succ,
            "failed_or_cancelled_tasks": fail,
            "mean_ops_per_task": round(sum(x["ops_count"] for x in items) / len(items), 3),
            "failed_waste_official_usd": format(waste_off_sum, "f"),
            "failed_waste_effective_usd": format(waste_eff_sum, "f"),
            "failed_waste_display_cost": display(waste_eff_sum, metadata),
            "failed_waste_share": waste_share,
        })
        rows.append(summary)
    return rows


def build_efficiency_profiles(
    db: sqlite3.Connection,
    pricing: Pricing,
    *,
    policy=None,
    provider: str | None = None,
    providers: tuple[str, ...] | list[str] | None = None,
    subscription_tag: str | None = None,
    billing_model: str | None = None,
    since_us: int | None = None,
    until_us: int | None = None,
    now: datetime | None = None,
) -> dict:
    """Compute dual-scope (operation & task_lifecycle) efficiency profiles across per-tag & cross-tag views."""
    units, gaps = iter_usage_evidence(
        db, pricing, policy=policy, provider=provider, providers=providers,
        subscription_tag=subscription_tag, billing_model=billing_model, since_us=since_us, until_us=until_us,
    )
    ops = _aggregate_operations(units)
    task_states = _authoritative_task_states(db)
    metadata = display_metadata(pricing.preferences)
    price_basis = "local_override" if is_local_override_pricing(pricing) else "official_frozen"

    op_per_tag_buckets: dict[tuple, list[_OpAggregate]] = defaultdict(list)
    op_cross_tag_buckets: dict[tuple, list[_OpAggregate]] = defaultdict(list)
    per_tag_ops: list[_OpAggregate] = []
    for op in ops:
        op_cross_tag_buckets[(op.provider, op.model, op.effort, op.task_tier)].append(op)
        # Keep subscription per-tag views strictly free of mixed-mode PAYG ops on NATIVE_SOURCES.
        if billing_model != "payg" and op.provider in NATIVE_SOURCES and op.billing_model == "payg":
            continue
        per_tag_ops.append(op)
        op_per_tag_buckets[(op.subscription_tag, op.provider, op.model, op.effort, op.task_tier)].append(op)

    op_per_tag = [
        _summarize_ops(
            batch,
            meta_fields={
                "subscription_tag": k[0],
                "provider": k[1],
                "model": k[2],
                "effort": k[3],
                "task_tier": k[4],
            },
            metadata=metadata,
            price_basis=price_basis,
        )
        for k, batch in sorted(op_per_tag_buckets.items(), key=lambda kv: tuple("" if x is None else str(x) for x in kv[0]))
    ]
    op_cross_tag = [
        _summarize_ops(
            batch,
            meta_fields={
                "provider": k[0],
                "model": k[1],
                "effort": k[2],
                "task_tier": k[3],
            },
            metadata=metadata,
            price_basis=price_basis,
        )
        for k, batch in sorted(op_cross_tag_buckets.items(), key=lambda kv: tuple("" if x is None else str(x) for x in kv[0]))
    ]

    lifecycle_per_tag = _build_task_lifecycle_groups(
        per_tag_ops, task_states=task_states, by_tag=True, metadata=metadata, price_basis=price_basis,
    )
    lifecycle_cross_tag = _build_task_lifecycle_groups(
        ops, task_states=task_states, by_tag=False, metadata=metadata, price_basis=price_basis,
    )

    fp_providers = (provider,) if provider is not None else providers
    ts = now if now is not None else datetime.now(UTC)
    return {
        "schema": "agent-chancery-efficiency-profiles/v1",
        "as_of": ts.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "usage_fingerprint": usage_fingerprint(
            db, providers=fp_providers, pricing=pricing, policy=policy,
            since_us=since_us, until_us=until_us,
        ),
        "price_basis": price_basis,
        "pricing": {
            **metadata,
            "versions": pricing.versions,
        },
        "coverage": {
            "ledger_units": len(units),
            "operations": len(ops),
            "gaps": len(gaps),
        },
        "operation": {
            "per_tag": op_per_tag,
            "cross_tag": op_cross_tag,
        },
        "task_lifecycle": {
            "per_tag": lifecycle_per_tag,
            "cross_tag": lifecycle_cross_tag,
        },
    }


def read_profile_cache(
    db: sqlite3.Connection | None,
    provider: str,
    tag: str,
    *,
    expected_fingerprint: str,
) -> dict | None:
    """Read cached compact qeprof record only if its fingerprint matches exactly (never writes)."""
    if db is None:
        return None
    try:
        rec = read_meta(db, "inventory", qeprof_key(provider, tag))
    except (ValueError, KeyError, TypeError):
        return None
    if not isinstance(rec, dict) or rec.get("v") != 1:
        return None
    data = rec.get("settings")
    if (not isinstance(data, dict) or data.get("format") != "qeprof/1"
            or data.get("provider") != provider or data.get("tag") != tag
            or data.get("fingerprint") != expected_fingerprint):
        return None
    payload = data.get("profile")
    return payload if isinstance(payload, dict) else None


def write_profile_cache(
    tx,
    provider: str,
    tag: str,
    profile_payload: dict,
    *,
    fingerprint_value: str,
    observed_us: int | None = None,
) -> bool:
    """Persist compact <= 16 KiB qeprof cache strictly isolated to (provider, tag)."""
    ts = observed_us if observed_us is not None else utc_microseconds(datetime.now(UTC))
    op_rows = [
        r for r in ((profile_payload.get("operation") or {}).get("per_tag") or ())
        if isinstance(r, dict) and r.get("provider") == provider and r.get("subscription_tag") == tag
    ]
    lc_rows = [
        r for r in ((profile_payload.get("task_lifecycle") or {}).get("per_tag") or ())
        if isinstance(r, dict) and r.get("provider") == provider and r.get("subscription_tag") == tag
    ]
    total_rows = len(op_rows) + len(lc_rows)
    op_rows.sort(key=lambda r: (-int(r.get("sample_count", 0)), str(r.get("model") or "")))
    lc_rows.sort(key=lambda r: (-int(r.get("sample_count", 0)), str(r.get("model") or "")))

    def build(ops_slice, lc_slice):
        kept = len(ops_slice) + len(lc_slice)
        omitted = max(0, total_rows - kept)
        return {
            "v": 1,
            "observed_us": ts,
            "settings": {
                "format": "qeprof/1",
                "provider": provider,
                "tag": tag,
                "fingerprint": fingerprint_value,
                "profile": {
                    "price_basis": profile_payload.get("price_basis"),
                    "display_currency": (profile_payload.get("pricing") or {}).get("display_currency"),
                    "truncated": omitted > 0,
                    "omitted_rows": omitted,
                    "operation": ops_slice,
                    "task_lifecycle": lc_slice,
                },
            },
        }

    cap = max(len(op_rows), len(lc_rows))
    record = build(op_rows, lc_rows)
    while len(dump_json(record).encode("utf-8")) > QEPROF_MAX_BYTES and cap > 0:
        cap = cap // 2
        record = build(op_rows[:cap], lc_rows[:cap])
    if len(dump_json(record).encode("utf-8")) > QEPROF_MAX_BYTES:
        return False
    dump_json(record, limit=QEPROF_MAX_BYTES)
    tx.put_meta("inventory", qeprof_key(provider, tag), record)
    return True
