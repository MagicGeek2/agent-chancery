"""Multi-day/week cumulative USD/1% & CNY/1% conversion engine per subscription_tag.

Implements Wave 3G (v5 Section 1.1, 1.3, 3.1.2):
  - Aggregates official frozen API USD (C_cum) and monotonic percentage drop (D_cum) across
    clean non-reset segments of a single `subscription_tag`, smoothing upstream integer
    quantization noise naturally over multi-day/week spans.
  - Preserves multi-segment conservative quantization error bands (E_hat, E_minus, E_plus).
  - Derives single-call percentage consumption directly from official API USD / E_hat.
  - Computes 5h, 7d, and dual 30d API-equivalent capacities (observed delivered pace +
    full-utilization capacity projection) and value multipliers relative to monthly fee.
  - Enforces 3-day advisory / 7-day active maturity gates (`warming_up`, `calibrated_advisory`,
    `calibrated_active`) and conservative lower-bound flags when external usage is detected.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import sqlite3
from statistics import median
from typing import Literal

from chancery.agents.provider_bindings import resolve_operation_billing
from chancery.agents.quota import NATIVE_SOURCES, agy_quota_group
from chancery.agents.quota_history import GROUPS, SLOTS
from chancery.agents.quota_signals import US
from chancery.agents.subscription_tags import is_untagged, read_registry
from chancery.agents.tag_history import TagHistory, read_tag_history
from chancery.common import utc_microseconds
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state.modeb_schema import load_json

from .modeb import _frozen_channel_ops
from .evidence import EvidenceGap, EvidenceUnit, _window_overlaps, iter_usage_evidence
from .pricing import Pricing, _exact, display, display_metadata
from .quota_intervals import (
    QuotaSegment,
    _collect_samples,
    extract_clean_segments,
    infer_slot_duration_minutes,
)


ADVISORY_MIN_DAYS = Decimal("3")
ACTIVE_MIN_DAYS = Decimal("7")
MIN_CUMULATIVE_DELTA_PP = Decimal("10")
MIN_VALID_TASKS = 10
EXTERNAL_RATE_OUTLIER_FACTOR = Decimal("0.35")

MaturityState = Literal["warming_up", "calibrated_advisory", "calibrated_active"]


def _add_dec(left: Decimal, right: Decimal) -> Decimal:
    with _exact(max(left.adjusted(), right.adjusted()) -
                min(left.as_tuple().exponent, right.as_tuple().exponent) + 2):
        return left + right


def _div_dec(num: Decimal, den: Decimal) -> Decimal | None:
    if den <= 0:
        return None
    with localcontext() as ctx:
        ctx.prec = 28
        return num / den


def _fmt(val: Decimal | None, digits: int = 6) -> str | None:
    if val is None:
        return None
    return f"{val:.{digits}f}"


def _monthly_fee_usd(sub, pricing: Pricing) -> Decimal | None:
    if sub is None or sub.monthly_fee is None:
        return None
    if sub.currency == "USD":
        return sub.monthly_fee
    if sub.currency == "CNY":
        fx = pricing.preferences.fx.usd_to_cny
        if fx > 0:
            with localcontext() as ctx:
                ctx.prec = 28
                return sub.monthly_fee / fx
    return None


@dataclass(frozen=True)
class SlotEconomics:
    provider: str
    subscription_tag: str
    group: str
    slot: str
    duration_minutes: int | None
    maturity: MaturityState
    observed_span_days: Decimal
    valid_segment_count: int
    excluded_segments: dict[str, int]
    valid_task_count: int
    cumulative_official_usd: Decimal
    cumulative_delta_pp: Decimal
    cumulative_error_band_pp: Decimal
    external_only_drop_pp: Decimal
    external_usage_suspected: bool
    usd_per_1pp: Decimal | None
    conservative_usd_per_1pp: Decimal | None
    upper_usd_per_1pp: Decimal | None
    latest_remaining_pp: Decimal | None
    window_100pp_api_usd: Decimal | None
    conservative_window_100pp_api_usd: Decimal | None
    remaining_api_usd: Decimal | None
    conservative_remaining_api_usd: Decimal | None
    observed_period_delivered_usd: Decimal
    observed_30d_pace_usd: Decimal | None
    projected_30d_capacity_usd: Decimal | None
    conservative_projected_30d_capacity_usd: Decimal | None
    monthly_fee_usd: Decimal | None
    delivered_30d_value_multiplier: Decimal | None
    capacity_30d_value_multiplier: Decimal | None
    conservative_capacity_30d_value_multiplier: Decimal | None

    def to_dict(self, pricing: Pricing) -> dict:
        meta = display_metadata(pricing.preferences)

        def disp(v: Decimal | None, digits: int = 4) -> str | None:
            if v is None:
                return None
            return _fmt(Decimal(display(v, meta)), digits)

        return {
            "provider": self.provider,
            "subscription_tag": self.subscription_tag,
            "quota_group": self.group,
            "slot": self.slot,
            "duration_minutes": self.duration_minutes,
            "maturity": self.maturity,
            "warmup_progress": {
                "days_observed": float(round(self.observed_span_days, 3)),
                "days_required_advisory": float(ADVISORY_MIN_DAYS),
                "days_required_active": float(ACTIVE_MIN_DAYS),
                "delta_pp_observed": float(round(self.cumulative_delta_pp, 4)),
                "delta_pp_required": float(MIN_CUMULATIVE_DELTA_PP),
                "tasks_observed": self.valid_task_count,
                "tasks_required": MIN_VALID_TASKS,
            },
            "display_currency": meta["display_currency"],
            "fx_rate": meta["fx_rate"],
            "valid_segment_count": self.valid_segment_count,
            "excluded_segments": dict(self.excluded_segments),
            "cumulative_official_usd": _fmt(self.cumulative_official_usd, 6),
            "cumulative_display": disp(self.cumulative_official_usd, 4),
            "cumulative_delta_pp": _fmt(self.cumulative_delta_pp, 4),
            "cumulative_error_band_pp": _fmt(self.cumulative_error_band_pp, 4),
            "external_only_drop_pp": _fmt(self.external_only_drop_pp, 4),
            "external_usage_suspected": self.external_usage_suspected,
            "value_bound_note": (
                "conservative_lower_bound_external_usage_present"
                if self.external_usage_suspected else "local_attributed"
            ),
            "conversion": {
                "usd_per_1pp": _fmt(self.usd_per_1pp, 6),
                "display_per_1pp": disp(self.usd_per_1pp, 4),
                "conservative_usd_per_1pp": _fmt(self.conservative_usd_per_1pp, 6),
                "conservative_display_per_1pp": disp(self.conservative_usd_per_1pp, 4),
                "upper_usd_per_1pp": _fmt(self.upper_usd_per_1pp, 6),
                "upper_display_per_1pp": disp(self.upper_usd_per_1pp, 4),
            },
            "capacity": {
                "latest_remaining_pp": _fmt(self.latest_remaining_pp, 4),
                "window_100pp_api_usd": _fmt(self.window_100pp_api_usd, 4),
                "window_100pp_display": disp(self.window_100pp_api_usd, 2),
                "conservative_window_100pp_api_usd": _fmt(self.conservative_window_100pp_api_usd, 4),
                "conservative_window_100pp_display": disp(self.conservative_window_100pp_api_usd, 2),
                "remaining_api_usd": _fmt(self.remaining_api_usd, 4),
                "remaining_display": disp(self.remaining_api_usd, 2),
                "conservative_remaining_api_usd": _fmt(self.conservative_remaining_api_usd, 4),
                "conservative_remaining_display": disp(self.conservative_remaining_api_usd, 2),
                "observed_period_delivered_usd": _fmt(self.observed_period_delivered_usd, 4),
                "observed_period_delivered_display": disp(self.observed_period_delivered_usd, 2),
                "observed_30d_pace_usd": _fmt(self.observed_30d_pace_usd, 4),
                "observed_30d_pace_display": disp(self.observed_30d_pace_usd, 2),
                "projected_30d_capacity_usd": _fmt(self.projected_30d_capacity_usd, 4),
                "projected_30d_capacity_display": disp(self.projected_30d_capacity_usd, 2),
                "conservative_projected_30d_capacity_usd": _fmt(self.conservative_projected_30d_capacity_usd, 4),
                "conservative_projected_30d_capacity_display": disp(self.conservative_projected_30d_capacity_usd, 2),
            },
            "monthly_value": {
                "monthly_fee_usd": _fmt(self.monthly_fee_usd, 2),
                "monthly_fee_display": disp(self.monthly_fee_usd, 2),
                "delivered_30d_value_multiplier": _fmt(self.delivered_30d_value_multiplier, 3),
                "capacity_30d_value_multiplier": _fmt(self.capacity_30d_value_multiplier, 3),
                "conservative_capacity_30d_value_multiplier": _fmt(self.conservative_capacity_30d_value_multiplier, 3),
            },
        }


def derive_call_quota_impact(
    official_cost_usd: Decimal,
    slot_econ: SlotEconomics,
    pricing: Pricing,
) -> dict:
    """Derive one call's estimated & conservative percentage burn from official API USD / tag conversion."""
    meta = display_metadata(pricing.preferences)
    est_pp = _div_dec(official_cost_usd, slot_econ.usd_per_1pp) if slot_econ.usd_per_1pp else None
    cons_pp = (
        _div_dec(official_cost_usd, slot_econ.conservative_usd_per_1pp)
        if slot_econ.conservative_usd_per_1pp else None
    )
    return {
        "provider": slot_econ.provider,
        "subscription_tag": slot_econ.subscription_tag,
        "quota_group": slot_econ.group,
        "slot": slot_econ.slot,
        "maturity": slot_econ.maturity,
        "official_cost_usd": _fmt(official_cost_usd, 6),
        "display_cost": _fmt(Decimal(display(official_cost_usd, meta)), 4),
        "display_currency": meta["display_currency"],
        "estimated_pp": _fmt(est_pp, 6),
        "conservative_pp": _fmt(cons_pp, 6),
        "usable_for_advisory": slot_econ.maturity != "warming_up" and est_pp is not None,
    }


@dataclass(frozen=True, slots=True)
class OperationInterval:
    """Read-only operation lifespan used to detect in-flight or boundary-straddling calls."""
    provider: str
    subscription_tag: str
    group: str | None
    accepted_us: int
    terminal_us: int | None
    is_active: bool


def _agy_group_or_none(provider: str, model: str | None, *, catalog_path=None) -> str | None:
    if provider != "agy":
        return "default"
    if not model:
        return None
    return agy_quota_group(model, override_path=catalog_path)


def _gap_overlaps_segment(gap: EvidenceGap, seg: QuotaSegment) -> bool:
    if gap.provider != seg.provider:
        return False
    # Unattributed multi-sub fallback scan gaps ('<provider>-default') conservatively taint named tags too.
    if (gap.subscription_tag is not None
            and gap.subscription_tag != seg.subscription_tag
            and gap.subscription_tag != f"{seg.provider}-default"):
        return False
    if gap.occurred_us is not None:
        return seg.start_us <= gap.occurred_us <= seg.end_us
    if gap.scope_windows:
        return any(_window_overlaps(w, seg.start_us, seg.end_us) for w in gap.scope_windows)
    # Scope gaps with no timestamp or scope window conservatively taint overlapping segments.
    return True


def _unit_straddles_segment(u: EvidenceUnit, seg: QuotaSegment) -> bool:
    """Return True if a unit's lifespan crosses seg.start_us or seg.end_us, or remains active across seg."""
    u_start = u.accepted_us if u.accepted_us is not None else u.occurred_us
    if u.terminal_us is not None and u.occurred_us is not None:
        u_end: int | None = max(u.terminal_us, u.occurred_us)
    else:
        u_end = u.terminal_us if u.terminal_us is not None else u.occurred_us
    if u_start is None:
        return False
    # Crosses start boundary: started before start_us and ended after start_us (or still open).
    if u_start < seg.start_us and (u.is_active or u_end is None or u_end > seg.start_us):
        return True
    # Crosses end boundary: started at/before end_us and still active or ends after end_us.
    if u_start <= seg.end_us and (u.is_active or u_end is None or u_end > seg.end_us):
        return True
    return False


def _unit_overlaps_segment(u: EvidenceUnit, seg: QuotaSegment) -> bool:
    """Return True if an unmapped/ambiguous unit overlaps or straddles seg at all."""
    if _unit_straddles_segment(u, seg):
        return True
    if u.occurred_us is not None:
        return seg.start_us < u.occurred_us <= seg.end_us
    return (not u.scope_windows) or any(_window_overlaps(w, seg.start_us, seg.end_us) for w in u.scope_windows)


def _op_straddles_segment(op: OperationInterval, seg: QuotaSegment, group: str) -> bool:
    if op.provider != seg.provider:
        return False
    if op.subscription_tag != seg.subscription_tag and op.subscription_tag != f"{seg.provider}-default":
        return False
    if seg.provider == "agy" and op.group is not None and op.group != group:
        return False
    if op.accepted_us < seg.start_us and (op.is_active or op.terminal_us is None or op.terminal_us > seg.start_us):
        return True
    if op.accepted_us <= seg.end_us and (op.is_active or op.terminal_us is None or op.terminal_us > seg.end_us):
        return True
    return False


def _valid_sample_for_timeline(sample) -> bool:
    return (
        not sample.ordinary_blocked
        and not sample.spend_control_reached
        and sample.break_reason not in ("conflict", "clock_reversed")
    )


def _observed_timeline(
    history: TagHistory,
    group: str,
    slot: str,
    *,
    since_us: int | None = None,
    until_us: int | None = None,
) -> tuple[list, int | None, int | None, int | None, Decimal, Decimal | None]:
    """Return (samples, target_epoch, first_us, last_us, span_days, latest_remaining_pp) scoped to latest epoch."""
    samples = _collect_samples(history, since_us=since_us, until_us=until_us)
    matched: list[tuple[int, int, float]] = []
    for s in samples:
        if not _valid_sample_for_timeline(s):
            continue
        for w in s.windows:
            if w.group == group and w.slot == slot:
                matched.append((s.epoch, s.us, w.remaining_percent))
                break
    if not matched:
        return samples, None, None, None, Decimal(0), None
    target_epoch = matched[-1][0]
    epoch_matched = [(us, rem) for ep, us, rem in matched if ep == target_epoch]
    epoch_samples = [s for s in samples if s.epoch == target_epoch]
    first_us, last_us = epoch_matched[0][0], epoch_matched[-1][0]
    latest_rem = Decimal(f"{epoch_matched[-1][1]:.6f}").normalize()
    if len(epoch_matched) < 2 or last_us <= first_us:
        return epoch_samples, target_epoch, first_us, last_us, Decimal(0), latest_rem
    with localcontext() as ctx:
        ctx.prec = 28
        span_days = Decimal(last_us - first_us) / Decimal(86400 * US)
    return epoch_samples, target_epoch, first_us, last_us, span_days, latest_rem


def compute_slot_economics(
    history: TagHistory,
    units: list[EvidenceUnit],
    gaps: list[EvidenceGap],
    *,
    group: str,
    slot: str,
    pricing: Pricing,
    monthly_fee_usd: Decimal | None = None,
    duration_minutes: int | None = None,
    since_us: int | None = None,
    until_us: int | None = None,
    active_operations: list[OperationInterval] | tuple[OperationInterval, ...] = (),
    catalog_path=None,
    backtest_passed: bool = False,
) -> SlotEconomics:
    """Compute cumulative USD/1% conversion, capacity, and maturity for one (provider, tag, group, slot)."""
    provider = history.provider
    tag = history.tag
    epoch_samples, target_epoch, first_us, last_us, span_days, latest_rem = _observed_timeline(
        history, group, slot, since_us=since_us, until_us=until_us,
    )
    dur_mins = (
        duration_minutes if duration_minutes is not None
        else infer_slot_duration_minutes(provider, slot, epoch_samples, group)
    )
    all_segments = extract_clean_segments(
        history, group=group, slot=slot,
        since_us=since_us, until_us=until_us, duration_minutes=dur_mins,
    )

    # Partition units strictly for this (provider, subscription_tag):
    # for AGY, keep unmapped/model-less units separate so they fail-closed instead of disappearing!
    gaps = [g for g in gaps if g.billing_model == "subscription"]
    provider_tag_units = [
        u for u in units
        if u.billing_model == "subscription" and u.provider == provider and u.subscription_tag == tag
    ]
    tag_units: list[EvidenceUnit] = []
    unmapped_agy_units: list[EvidenceUnit] = []
    for u in provider_tag_units:
        if provider != "agy":
            tag_units.append(u)
        else:
            u_grp = _agy_group_or_none(provider, u.model, catalog_path=catalog_path)
            if u_grp is None:
                unmapped_agy_units.append(u)
            elif u_grp == group:
                tag_units.append(u)

    # Align observed_period_delivered_usd strictly to [first_us, last_us] when >= 2 samples exist.
    # For 0 or 1 sample, stay 0 so future/out-of-window units never leak in.
    total_delivered_usd = Decimal(0)
    if first_us is not None and last_us is not None and last_us > first_us:
        for u in tag_units:
            if u.official_cost_usd is None or u.state != "settled":
                continue
            if u.occurred_us is None or not (first_us < u.occurred_us <= last_us):
                continue
            total_delivered_usd = _add_dec(total_delivered_usd, u.official_cost_usd)

    excluded: dict[str, int] = {}
    if history.diagnostic:
        excluded["diagnostic_history"] = 1
    c_cum = Decimal(0)
    d_cum = Decimal(0)
    err_cum = Decimal(0)
    ext_only_drop = Decimal(0)
    valid_segments = 0
    valid_task_ids: set[tuple] = set()
    # Store (point_rate, upper_rate) for outlier detection robust against quantization noise.
    segment_rate_pairs: list[tuple[Decimal, Decimal]] = []
    external_suspected = False

    untimestamped_units = [u for u in tag_units if u.occurred_us is None]

    for seg in all_segments:
        # Restrict aggregation strictly to the latest install_epoch (v5 Section 3.1.2).
        if target_epoch is not None and seg.epoch != target_epoch:
            excluded["prior_install_epoch"] = excluded.get("prior_install_epoch", 0) + 1
            continue

        # Check for scan/scope gaps overlapping this segment.
        if any(_gap_overlaps_segment(g, seg) for g in gaps):
            excluded["evidence_gap"] = excluded.get("evidence_gap", 0) + 1
            continue
        # Fail closed if an untimestamped unit's scope window overlaps this segment.
        if any(
            (not u.scope_windows) or any(_window_overlaps(w, seg.start_us, seg.end_us) for w in u.scope_windows)
            for u in untimestamped_units
        ):
            excluded["evidence_gap"] = excluded.get("evidence_gap", 0) + 1
            continue
        # Fail closed if an unmapped/model-less AGY unit overlaps or straddles this segment.
        if unmapped_agy_units and any(_unit_overlaps_segment(u, seg) for u in unmapped_agy_units):
            excluded["unmapped_quota_group"] = excluded.get("unmapped_quota_group", 0) + 1
            continue
        # Fail closed if any unit or active operation straddles seg.start_us or seg.end_us.
        if (any(_unit_straddles_segment(u, seg) for u in tag_units)
                or any(_op_straddles_segment(op, seg, group) for op in active_operations)):
            excluded["in_flight_straddle"] = excluded.get("in_flight_straddle", 0) + 1
            continue

        # Causal half-open attribution: a unit settled at/before seg.start_us is already baked into start_remaining.
        seg_units = [
            u for u in tag_units
            if u.occurred_us is not None and seg.start_us < u.occurred_us <= seg.end_us
        ]
        # Exclude segments containing unpriced, conflict, or unsettled local units to avoid underestimating USD/1%.
        if any(u.official_cost_usd is None or u.state != "settled" for u in seg_units):
            excluded["unpriced_or_conflict"] = excluded.get("unpriced_or_conflict", 0) + 1
            continue

        seg_usd = Decimal(0)
        for u in seg_units:
            if u.official_cost_usd is not None:
                seg_usd = _add_dec(seg_usd, u.official_cost_usd)

        # Pure external usage segment: clear quota drop above quantization band with zero local spend.
        if seg_usd == 0:
            if seg.delta_pp > seg.error_band_pp:
                ext_only_drop = _add_dec(ext_only_drop, seg.delta_pp)
                external_suspected = True
                excluded["external_only_burn"] = excluded.get("external_only_burn", 0) + 1
            else:
                excluded["idle_segment"] = excluded.get("idle_segment", 0) + 1
            continue

        # Valid local-spend segment: even if delta_pp == 0 (sub-1pp spend), accumulate it into C_cum & err_cum
        # so multi-segment sums don't bias upward by dropping small-spend turns!
        c_cum = _add_dec(c_cum, seg_usd)
        d_cum = _add_dec(d_cum, seg.delta_pp)
        err_cum = _add_dec(err_cum, seg.error_band_pp)
        valid_segments += 1
        for u in seg_units:
            tid = ("task", u.task_id) if u.task_id is not None else ("op", u.op_pk if u.op_pk is not None else u.ledger_id)
            valid_task_ids.add(tid)
        if seg.delta_pp > seg.error_band_pp:
            pt_rate = _div_dec(seg_usd, seg.delta_pp)
            up_rate = _div_dec(seg_usd, seg.delta_pp - seg.error_band_pp)
            if pt_rate is not None and up_rate is not None:
                segment_rate_pairs.append((pt_rate, up_rate))

    # Detect mixed external usage inside active segments via upper-bound rate outlier (avoids quantization false alarms).
    if len(segment_rate_pairs) >= 3:
        med_rate = Decimal(str(median([p[0] for p in segment_rate_pairs])))
        if med_rate > 0 and any(up < med_rate * EXTERNAL_RATE_OUTLIER_FACTOR for _, up in segment_rate_pairs):
            external_suspected = True

    usd_per_1pp = _div_dec(c_cum, d_cum) if (c_cum > 0 and d_cum > 0) else None
    conservative_usd_per_1pp = (
        _div_dec(c_cum, _add_dec(d_cum, err_cum))
        if (c_cum > 0 and _add_dec(d_cum, err_cum) > 0) else None
    )
    upper_usd_per_1pp = (
        _div_dec(c_cum, d_cum - err_cum)
        if (c_cum > 0 and d_cum > err_cum) else None
    )

    valid_tasks = len(valid_task_ids)
    # Signal must exceed quantization noise (d_cum > err_cum) even for advisory maturity.
    meets_advisory = (
        not history.diagnostic
        and span_days >= ADVISORY_MIN_DAYS
        and d_cum >= MIN_CUMULATIVE_DELTA_PP
        and d_cum > err_cum
        and valid_tasks >= MIN_VALID_TASKS
        and usd_per_1pp is not None
    )
    if meets_advisory and span_days >= ACTIVE_MIN_DAYS and backtest_passed:
        maturity: MaturityState = "calibrated_active"
    elif meets_advisory:
        maturity = "calibrated_advisory"
    else:
        maturity = "warming_up"

    win_100 = (usd_per_1pp * Decimal("100")) if usd_per_1pp is not None else None
    cons_win_100 = (conservative_usd_per_1pp * Decimal("100")) if conservative_usd_per_1pp is not None else None
    rem_usd = (latest_rem * usd_per_1pp) if (latest_rem is not None and usd_per_1pp is not None) else None
    cons_rem_usd = (
        (latest_rem * conservative_usd_per_1pp)
        if (latest_rem is not None and conservative_usd_per_1pp is not None) else None
    )

    observed_30d_pace = (
        _div_dec(total_delivered_usd * Decimal("30"), span_days)
        if span_days >= ADVISORY_MIN_DAYS and total_delivered_usd > 0 else None
    )
    # A monthly allowance already covers one billing cycle, even without an inferred duration.
    proj_30d = cons_proj_30d = None
    if slot in ("month_total", "month_code") or (dur_mins is not None and 40320 <= dur_mins <= 44640):
        proj_30d, cons_proj_30d = win_100, cons_win_100
    elif dur_mins == 10080:
        if win_100 is not None:
            proj_30d = _div_dec(win_100 * Decimal("30"), Decimal("7"))
        if cons_win_100 is not None:
            cons_proj_30d = _div_dec(cons_win_100 * Decimal("30"), Decimal("7"))

    deliv_mult = (
        _div_dec(observed_30d_pace, monthly_fee_usd)
        if (observed_30d_pace is not None and monthly_fee_usd is not None and monthly_fee_usd > 0) else None
    )
    cap_mult = (
        _div_dec(proj_30d, monthly_fee_usd)
        if (proj_30d is not None and monthly_fee_usd is not None and monthly_fee_usd > 0) else None
    )
    cons_cap_mult = (
        _div_dec(cons_proj_30d, monthly_fee_usd)
        if (cons_proj_30d is not None and monthly_fee_usd is not None and monthly_fee_usd > 0) else None
    )

    return SlotEconomics(
        provider=provider,
        subscription_tag=tag,
        group=group,
        slot=slot,
        duration_minutes=dur_mins,
        maturity=maturity,
        observed_span_days=span_days,
        valid_segment_count=valid_segments,
        excluded_segments=excluded,
        valid_task_count=valid_tasks,
        cumulative_official_usd=c_cum,
        cumulative_delta_pp=d_cum,
        cumulative_error_band_pp=err_cum,
        external_only_drop_pp=ext_only_drop,
        external_usage_suspected=external_suspected,
        usd_per_1pp=usd_per_1pp,
        conservative_usd_per_1pp=conservative_usd_per_1pp,
        upper_usd_per_1pp=upper_usd_per_1pp,
        latest_remaining_pp=latest_rem,
        window_100pp_api_usd=win_100,
        conservative_window_100pp_api_usd=cons_win_100,
        remaining_api_usd=rem_usd,
        conservative_remaining_api_usd=cons_rem_usd,
        observed_period_delivered_usd=total_delivered_usd,
        observed_30d_pace_usd=observed_30d_pace,
        projected_30d_capacity_usd=proj_30d,
        conservative_projected_30d_capacity_usd=cons_proj_30d,
        monthly_fee_usd=monthly_fee_usd,
        delivered_30d_value_multiplier=deliv_mult,
        capacity_30d_value_multiplier=cap_mult,
        conservative_capacity_30d_value_multiplier=cons_cap_mult,
    )


def _read_operation_intervals(
    db: sqlite3.Connection,
    policy,
    scope: tuple[str, ...],
    since_us: int,
    until_us: int,
    *,
    catalog_path=None,
) -> list[OperationInterval]:
    """Read-only scan of active and window-overlapping operations to catch boundary straddlers."""
    if not scope:
        return []
    placeholders = ",".join("?" for _ in scope)
    rows = db.execute(
        f"""
        SELECT o.id, o.provider, o.accepted_us, o.active, o.selection, b.terminal_us
        FROM operation o
        LEFT JOIN turn b ON b.op = o.id
        WHERE o.provider IN ({placeholders})
          AND o.accepted_us <= ?
          AND (o.active = 1 OR (b.terminal_us IS NOT NULL AND b.terminal_us >= ?))
        """,
        (*scope, until_us, since_us),
    ).fetchall()
    frozen_ops = _frozen_channel_ops(db, op_ids={row["id"] for row in rows}) if rows else set()

    reg_cache = {p: read_registry(db, p) for p in scope}
    declared_cache = {
        p: [k for k, s in (policy.subscriptions.items() if policy else ()) if s.provider == p]
        for p in scope
    }
    intervals: list[OperationInterval] = []
    for row in rows:
        prov = row["provider"]
        reg = reg_cache[prov]
        sel = load_json(row["selection"]) if row["selection"] else {}
        if resolve_operation_billing(prov, sel, has_frozen_channel=(row["id"] in frozen_ops)) != "subscription":
            continue
        raw_tag = sel.get("subscription_tag")
        acct_fp = sel.get("account_fingerprint")
        if isinstance(raw_tag, str) and raw_tag:
            tag = reg.resolve_alias(raw_tag) or raw_tag
            if is_untagged(tag) and isinstance(acct_fp, str) and acct_fp in reg.fingerprints:
                fp_tag = reg.resolve_alias(reg.fingerprints[acct_fp]) or reg.fingerprints[acct_fp]
                if not is_untagged(fp_tag):
                    tag = fp_tag
        elif isinstance(acct_fp, str) and acct_fp in reg.fingerprints:
            tag = reg.resolve_alias(reg.fingerprints[acct_fp]) or reg.fingerprints[acct_fp]
        elif len(declared_cache[prov]) == 1:
            tag = declared_cache[prov][0]
        else:
            tag = f"{prov}-default"

        resolved_model = ((sel.get("settings") or {}).get("resolved") or {}).get("model")
        group = _agy_group_or_none(prov, resolved_model, catalog_path=catalog_path)
        intervals.append(OperationInterval(
            provider=prov,
            subscription_tag=tag,
            group=group,
            accepted_us=int(row["accepted_us"]),
            terminal_us=int(row["terminal_us"]) if row["terminal_us"] is not None else None,
            is_active=bool(row["active"]),
        ))
    return intervals


def is_backtest_passed(
    passed_tags: set[tuple[str, str] | tuple[str, str, str]] | None,
    provider: str,
    tag: str,
    group: str,
) -> bool:
    """Return True if `(provider, tag, group)` is unlocked by a group-scoped or legacy tag-wide backtest pass."""
    if not passed_tags:
        return False
    return (provider, tag, group) in passed_tags or (provider, tag) in passed_tags


def evaluate_subscription_economics(
    db: sqlite3.Connection,
    policy,
    pricing: Pricing,
    *,
    providers: tuple[str, ...] | list[str] | None = None,
    now: datetime | None = None,
    days: int = 28,
    catalog_path=None,
    backtest_passed_tags: set[tuple[str, str] | tuple[str, str, str]] | None = None,
    precomputed_evidence: tuple[list[EvidenceUnit], list[EvidenceGap]] | None = None,
    precomputed_op_intervals: list[tuple[str, str, int, int, str]] | None = None,
) -> dict:
    """Evaluate multi-day/week cumulative conversion & capacity economics for every authorized subscription tag."""
    if providers is None:
        base_providers = (
            tuple(p for p in EXECUTOR_PROVIDERS if p in policy.permissions)
            if policy is not None and policy.permissions else EXECUTOR_PROVIDERS
        )
    else:
        base_providers = tuple(providers)
    scope = tuple(p for p in base_providers if p in NATIVE_SOURCES)
    ts = now if now is not None else datetime.now(UTC)
    now_us = utc_microseconds(ts)
    since_us = now_us - max(1, min(days, 28)) * 86400 * US

    if not scope:
        return {
            "schema": "agent-chancery-quota-economics/v1",
            "as_of": ts.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "display_currency": pricing.preferences.display_currency,
            "subscriptions": [],
        }

    if precomputed_evidence is not None:
        units, gaps = precomputed_evidence
    else:
        units, gaps = iter_usage_evidence(
            db, pricing, policy=policy, providers=scope, billing_model="subscription", since_us=since_us, until_us=now_us,
        )
    op_intervals = (
        precomputed_op_intervals
        if precomputed_op_intervals is not None
        else _read_operation_intervals(db, policy, scope, since_us, now_us, catalog_path=catalog_path)
    )

    rows: list[dict] = []
    passed = backtest_passed_tags or set()

    for provider in scope:
        reg = read_registry(db, provider)
        declared = {k: s for k, s in (policy.subscriptions.items() if policy else ()) if s.provider == provider}
        ordered_tags = list(declared.keys())
        if reg.active_tag and reg.active_tag not in declared and not is_untagged(reg.active_tag):
            ordered_tags.append(reg.active_tag)
        for route_tag in reg.route_tags.values():
            resolved = reg.resolve_alias(route_tag) or route_tag
            if resolved and resolved not in declared and not is_untagged(resolved):
                ordered_tags.append(resolved)
        if not ordered_tags:
            ordered_tags.append(f"{provider}-default")

        for tag in dict.fromkeys(ordered_tags):
            sub = declared.get(tag)
            if sub is not None and sub.billing_model != "subscription":
                continue
            hist = read_tag_history(db, provider, tag, now_us=now_us, days=days)
            bounded_samples = _collect_samples(hist, since_us=since_us, until_us=now_us)
            fee_usd = _monthly_fee_usd(sub, pricing)
            groups = tuple(sub.quota_groups) if (sub and sub.quota_groups) else GROUPS[provider]
            slot_views: list[dict] = []
            for group in groups:
                if group not in GROUPS[provider]:
                    continue
                for slot in SLOTS[provider]:
                    # Skip slots never observed on this tag in the requested window.
                    has_slot = any(
                        w.group == group and w.slot == slot
                        for s in bounded_samples
                        for w in s.windows
                    )
                    if not has_slot:
                        continue
                    econ = compute_slot_economics(
                        hist, units, gaps,
                        group=group, slot=slot, pricing=pricing,
                        monthly_fee_usd=fee_usd,
                        since_us=since_us, until_us=now_us,
                        active_operations=op_intervals,
                        catalog_path=catalog_path,
                        backtest_passed=is_backtest_passed(passed, provider, tag, group),
                    )
                    slot_views.append(econ.to_dict(pricing))
            rows.append({
                "provider": provider,
                "subscription_tag": tag,
                "display_name": sub.display_name if sub is not None else None,
                "active": reg.active_tag == tag,
                "plan": sub.plan if sub is not None else hist.observed_plan,
                "billing_model": sub.billing_model if sub is not None else "subscription",
                "monthly_fee": format(sub.monthly_fee, "f") if (sub is not None and sub.monthly_fee is not None) else None,
                "currency": sub.currency if (sub is not None and sub.monthly_fee is not None) else None,
                "history_samples": len(bounded_samples),
                "history_pages": hist.page_count,
                "slots": slot_views,
            })

    return {
        "schema": "agent-chancery-quota-economics/v1",
        "as_of": ts.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "display_currency": pricing.preferences.display_currency,
        "subscriptions": rows,
    }
