"""Per-subscription-tag 7d steady-burn pacing & unified budget-headroom candidate ranking.

Implements Wave 3H & unified budget-aware scheduling:
  - 5% running reserve cushion -> immediate `reserve_exhausted` safety stop.
  - 5h burst guard -> whenever any applicable 5h window is missing/expired/stale or <= 20%,
    suppresses 7d positive acceleration (`burst_5h_guard = True`).
  - 7d hysteresis state machine (5pp enter / 2pp exit / 2 consecutive samples / 15m dwell,
    with immediate safety override on degradation).
  - Surplus quota NEVER auto-upgrades model effort (3b-A).
  - Unified 3-layer candidate ranking (billing-model agnostic across budgeted pools):
      Layer 1: ADR-0004 capability hard gate (absolute; unqualified models never enter).
      Layer 2: Hard blocks & budget stop-loss (exhausted/reserve/pause/overflow/cash cap).
      Layer 3: Healthy budgeted pools (subscriptions & budgeted PAYG compete by remaining
               budget percentage) > tight budgeted pools > unbudgeted PAYG fallback.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math
from typing import Literal

from chancery.agents.quota import NATIVE_SOURCES, UNTRUSTED_RATE_STATUSES
from chancery.agents.quota_signals import US, instant
from chancery.policy.capabilities import (
    CapabilityCatalog,
    RouteCandidate,
    SelectionRequest,
    evaluate_capability_gate,
)
from chancery.usage.estimator import TaskEstimate
from chancery.usage.quota_economics import MaturityState
from chancery.usage.reservations import (
    DEFAULT_RESERVE_CUSHION_PP,
    DailyCut,
    ExposureSummary,
    PacingHysteresis,
    QuotaJournal,
    compute_daily_cut_readonly,
    summarize_exposure,
)


RESERVE_CUSHION_PP = DEFAULT_RESERVE_CUSHION_PP  # 5.0%
BURST_5H_GUARD_PP = 20.0
HYSTERESIS_ENTER_PP = 5.0
HYSTERESIS_EXIT_PP = 2.0
HYSTERESIS_MIN_SAMPLES = 2
HYSTERESIS_DWELL_SECONDS = 900  # 15 minutes

PacingState = Literal["behind", "on_pace", "ahead", "reserve_exhausted", "unknown"]


@dataclass(frozen=True)
class TagPacingEvaluation:
    provider: str
    subscription_tag: str
    group: str
    maturity: MaturityState
    pacing_state: PacingState
    raw_deviation_pp: float | None  # positive => ahead (burning too fast); negative => behind (surplus)
    effective_remaining_5h_pp: float | None
    effective_remaining_7d_pp: float | None
    elapsed_7d_percent: float | None
    reserve_exhausted: bool
    burst_5h_guard: bool
    daily_cut: DailyCut | None
    daily_cut_exceeded: bool
    overflow_locked: bool
    acceleration_allowed: bool
    effort_auto_upgrade: bool  # Always False (v5 Principle 3b-A)
    next_hysteresis: PacingHysteresis
    exposure: ExposureSummary
    observed_remaining_pp: float | None = None

    @property
    def is_tight(self) -> bool:
        known_5h_tight = (
            self.effective_remaining_5h_pp is not None
            and self.effective_remaining_5h_pp <= BURST_5H_GUARD_PP
        )
        if self.pacing_state == "unknown" and not self.reserve_exhausted:
            # Cold-start / unobserved / stale subscriptions suppress 7d acceleration without
            # marking themselves tight and spilling traffic onto paid PAYG channels.
            return known_5h_tight
        return (
            self.reserve_exhausted
            or self.overflow_locked
            or known_5h_tight
            or self.daily_cut_exceeded
            or self.pacing_state == "ahead"
        )

    def to_dict(self) -> dict:
        return {
            "provider": self.provider,
            "subscription_tag": self.subscription_tag,
            "quota_group": self.group,
            "maturity": self.maturity,
            "pacing_state": self.pacing_state,
            "raw_deviation_pp": round(self.raw_deviation_pp, 4) if self.raw_deviation_pp is not None else None,
            "effective_remaining_5h_pp": (
                round(self.effective_remaining_5h_pp, 4) if self.effective_remaining_5h_pp is not None else None
            ),
            "effective_remaining_7d_pp": (
                round(self.effective_remaining_7d_pp, 4) if self.effective_remaining_7d_pp is not None else None
            ),
            "elapsed_7d_percent": round(self.elapsed_7d_percent, 4) if self.elapsed_7d_percent is not None else None,
            "reserve_exhausted": self.reserve_exhausted,
            "burst_5h_guard": self.burst_5h_guard,
            "daily_cut": self.daily_cut.to_json() if self.daily_cut is not None else None,
            "daily_cut_exceeded": self.daily_cut_exceeded,
            "overflow_locked": self.overflow_locked,
            "acceleration_allowed": self.acceleration_allowed,
            "effort_auto_upgrade": False,
            "exposure": {
                "live_hold_count": self.exposure.live_hold_count,
                "unresolved_count": self.exposure.unresolved_count,
                "total_usd": format(self.exposure.total_usd, "f"),
                "total_5h_pp": format(self.exposure.total_5h_pp, "f"),
                "total_7d_pp": format(self.exposure.total_7d_pp, "f"),
            },
        }


def advance_hysteresis(
    prev: PacingHysteresis | None,
    *,
    group: str,
    dev_pp: float | None,
    now_us: int,
    reserve_exhausted: bool,
) -> PacingHysteresis:
    """Advance 7d pacing hysteresis (5pp enter / 2pp exit / 2 samples / 15m dwell; safety overrides immediately)."""
    base = prev if prev is not None else PacingHysteresis(group=group, state="on_pace", state_since_us=now_us)

    # Safety degradation breaks hysteresis immediately without waiting for dwell or 2 samples.
    if reserve_exhausted:
        return PacingHysteresis(
            group=group,
            state="reserve_exhausted",
            state_since_us=base.state_since_us if base.state == "reserve_exhausted" else now_us,
            pending_state=None,
            pending_count=0,
            last_observed_us=now_us,
        )

    if dev_pp is None:
        return PacingHysteresis(
            group=group,
            state=base.state if base.state != "reserve_exhausted" else "on_pace",
            state_since_us=base.state_since_us or now_us,
            pending_state=None,
            pending_count=0,
            last_observed_us=now_us,
        )

    # Recovering from reserve_exhausted resets immediately into evaluated band.
    current = "on_pace" if base.state == "reserve_exhausted" else base.state
    state_since = now_us if base.state == "reserve_exhausted" else (base.state_since_us or now_us)

    # Determine desired state with enter/exit deadband.
    desired = current
    if current == "on_pace":
        if dev_pp >= HYSTERESIS_ENTER_PP:
            desired = "ahead"
        elif dev_pp <= -HYSTERESIS_ENTER_PP:
            desired = "behind"
    elif current == "ahead":
        if dev_pp <= -HYSTERESIS_ENTER_PP:
            desired = "behind"
        elif dev_pp <= HYSTERESIS_EXIT_PP:
            desired = "on_pace"
    elif current == "behind":
        if dev_pp >= HYSTERESIS_ENTER_PP:
            desired = "ahead"
        elif dev_pp >= -HYSTERESIS_EXIT_PP:
            desired = "on_pace"

    if desired == current:
        return PacingHysteresis(
            group=group,
            state=current,
            state_since_us=state_since,
            pending_state=None,
            pending_count=0,
            last_observed_us=now_us,
        )

    # Moving to "ahead" (tighter safety posture) still requires 2 samples if non-critical,
    # whereas dwell prevents rapid oscillation across 5pp/2pp boundaries.
    same_pending = base.pending_state == desired
    new_count = (base.pending_count + 1) if same_pending else 1
    dwell_ok = (now_us - state_since) >= HYSTERESIS_DWELL_SECONDS * US

    # Safety-tightening jump into "ahead" does not wait for 15m dwell when >= 15pp over pace.
    urgent_ahead = desired == "ahead" and dev_pp >= 15.0
    if urgent_ahead or (new_count >= HYSTERESIS_MIN_SAMPLES and dwell_ok):
        return PacingHysteresis(
            group=group,
            state=desired,
            state_since_us=now_us,
            pending_state=None,
            pending_count=0,
            last_observed_us=now_us,
        )

    return PacingHysteresis(
        group=group,
        state=current,
        state_since_us=state_since,
        pending_state=desired,
        pending_count=new_count,
        last_observed_us=now_us,
    )


def _extract_group_windows(quota_report: dict, group: str) -> tuple[bool, bool, dict | None, dict | None]:
    """Return `(fresh, complete, win_5h, win_7d)` for one group in a quota snapshot report."""
    fresh = quota_report.get("freshness") == "fresh" and quota_report.get("basis") == "native_live"
    groups = quota_report.get("groups") or ()
    target = next((g for g in groups if g.get("group") == group), None)
    if target is None:
        return fresh, False, None, None
    complete = bool(target.get("complete"))
    win_5h = win_7d = None
    for w in target.get("windows") or ():
        slot = w.get("slot")
        dur = w.get("duration_minutes")
        if slot == "5h" or dur == 300:
            win_5h = w
        elif slot == "7d" or dur == 10080:
            win_7d = w
    return fresh, complete, win_5h, win_7d


_UNTRUSTED_OBSERVED_STATUSES = frozenset((*UNTRUSTED_RATE_STATUSES, "not_started", "expired", "no_remaining"))
_UNTRUSTED_LIVE_STATUSES = frozenset((*UNTRUSTED_RATE_STATUSES, "not_started", "stale", "expired", "no_remaining"))


def _window_reset_seconds(window: dict) -> tuple[bool, float | None]:
    """Return `(valid, reset_epoch_s)` supporting both numeric epochs and ISO timestamps."""
    resets = window.get("resets_at")
    if resets is None:
        return True, None
    if type(resets) in (int, float):
        val = float(resets)
        return (True, val) if math.isfinite(val) else (False, None)
    if isinstance(resets, str):
        try:
            val = float(instant(resets))
            return (True, val) if math.isfinite(val) else (False, None)
        except ValueError:
            return False, None
    return False, None


def _extract_observed_remaining_pp(quota_report: dict, group: str, now_s: float) -> tuple[float | None, bool]:
    """Return `(remaining_pp, is_short_window)` for the tightest non-expired window (long preferred).

    Used strictly as a relative headroom fallback for unified ranking so a subscription whose
    cache aged past 5 minutes or uses monthly windows (e.g. Kimi) is not treated as 0% remaining
    when competing with fresh local PAYG budgets. Does NOT alter fresh-only pacing hysteresis,
    reserve stop, or stale safety blocks.
    """
    if quota_report.get("basis") != "native_live":
        return None, False
    groups = quota_report.get("groups") or ()
    target = next((g for g in groups if g.get("group") == group), None)
    if target is None:
        return None, False
    long_vals: list[float] = []
    short_vals: list[float] = []
    for w in target.get("windows") or ():
        val = w.get("remaining_percent")
        if type(val) not in (int, float) or not (0.0 <= float(val) <= 100.0):
            continue
        if w.get("rate_status") in _UNTRUSTED_OBSERVED_STATUSES:
            continue
        ok_reset, reset_s = _window_reset_seconds(w)
        if not ok_reset or (reset_s is not None and reset_s <= now_s):
            continue
        slot = w.get("slot")
        dur = w.get("duration_minutes")
        if slot == "5h" or dur == 300:
            short_vals.append(float(val))
        else:
            long_vals.append(float(val))
    if long_vals:
        return min(long_vals), False
    if short_vals:
        return min(short_vals), True
    return None, False


def evaluate_tag_pacing(
    provider: str,
    subscription_tag: str,
    *,
    group: str = "default",
    quota_report: dict,
    journal: QuotaJournal,
    maturity: MaturityState = "warming_up",
    now_us: int,
    tz_name: str | None = None,
    reserve_cushion_pp: float = RESERVE_CUSHION_PP,
) -> TagPacingEvaluation:
    """Pure read-only evaluation of 7d steady-burn pacing, 5h burst guard, reserve cushion, and daily cut."""
    exposure = summarize_exposure(journal, group=group, now_us=now_us)
    fresh, complete, win_5h, win_7d = _extract_group_windows(quota_report, group)
    now_s = now_us / US

    def live_rem(w: dict | None) -> float | None:
        if not fresh or w is None:
            return None
        val = w.get("remaining_percent")
        if type(val) not in (int, float) or not (0.0 <= float(val) <= 100.0):
            return None
        if w.get("rate_status") in _UNTRUSTED_LIVE_STATUSES:
            return None
        ok_reset, reset_s = _window_reset_seconds(w)
        if not ok_reset or (reset_s is not None and reset_s <= now_s):
            return None
        return float(val)

    raw_5h = live_rem(win_5h)
    raw_7d = live_rem(win_7d)
    eff_5h = max(0.0, raw_5h - float(exposure.total_5h_pp)) if raw_5h is not None else None
    eff_7d = max(0.0, raw_7d - float(exposure.total_7d_pp)) if raw_7d is not None else None

    # Applicable 5h window guard:
    # - Stale / unobserved cache (`not fresh`) suppresses 7d acceleration via `pacing_state="unknown"`,
    #   and MUST NOT set `burst_5h_guard=True` / `is_tight=True` (which would spill cold-start traffic to PAYG).
    # - Fresh observation with known 5h headroom <= 20% triggers BOTH `burst_5h_guard` and `is_tight`.
    # - Fresh AGY/Kimi missing 5h window or fresh incomplete Codex sets `burst_5h_guard=True` to suppress
    #   7d acceleration, while `is_tight` only triggers on known tight headroom (`eff_5h <= 20%`).
    has_applicable_5h = provider in ("agy", "kimi") or (win_5h is not None) or (not complete)
    burst_5h_guard = False
    if fresh and has_applicable_5h:
        if (not complete) or eff_5h is None or eff_5h <= BURST_5H_GUARD_PP:
            burst_5h_guard = True

    native_block = (
        quota_report.get("ordinary_usage_allowed") is False
        or quota_report.get("spend_control_reached") is True
    )
    reserve_exhausted = (
        native_block
        or (eff_7d is not None and eff_7d <= reserve_cushion_pp)
        or (eff_5h is not None and eff_5h <= reserve_cushion_pp)
    )

    elapsed_7d = None
    dev_pp = None
    if eff_7d is not None and win_7d is not None:
        raw_elapsed = win_7d.get("elapsed_percent")
        if type(raw_elapsed) in (int, float) and 0.0 <= float(raw_elapsed) <= 100.0:
            elapsed_7d = float(raw_elapsed)
            used_7d = 100.0 - eff_7d
            dev_pp = used_7d - elapsed_7d

    prev_hyst = journal.hysteresis.get(group)
    next_hyst = advance_hysteresis(
        prev_hyst, group=group, dev_pp=dev_pp, now_us=now_us, reserve_exhausted=reserve_exhausted,
    )
    pacing_state: PacingState = (
        "unknown" if (eff_7d is None and not reserve_exhausted)
        else next_hyst.state  # type: ignore[assignment]
    )

    daily_cut = None
    daily_cut_exceeded = False
    if raw_7d is not None and win_7d is not None:
        ok_r7, r7_s = _window_reset_seconds(win_7d)
        resets_7d = int(r7_s) if ok_r7 and r7_s is not None else None
        daily_cut = compute_daily_cut_readonly(
            group,
            remaining_7d_pp=raw_7d,
            resets_at=resets_7d,
            now_us=now_us,
            tz_name=tz_name,
            reserve_cushion_pp=reserve_cushion_pp,
            existing=journal.daily_cuts.get(group),
        )
        burned_today = max(0.0, daily_cut.anchor_remaining_7d_pp - (eff_7d if eff_7d is not None else raw_7d))
        daily_cut_exceeded = burned_today > daily_cut.safe_budget_pp + 1e-6

    acceleration_allowed = (
        pacing_state == "behind"
        and maturity == "calibrated_active"
        and not burst_5h_guard
        and not reserve_exhausted
        and not exposure.overflow_locked
        and not daily_cut_exceeded
    )

    raw_observed, observed_is_short = _extract_observed_remaining_pp(quota_report, group, now_s)
    if eff_7d is not None:
        eff_long: float | None = eff_7d
    elif raw_observed is not None:
        deduct = float(exposure.total_5h_pp if observed_is_short else exposure.total_7d_pp)
        eff_long = max(0.0, raw_observed - deduct)
    else:
        eff_long = None
    if fresh and eff_5h is not None and eff_long is not None:
        observed_remaining_pp: float | None = min(eff_5h, eff_long)
    elif eff_long is not None:
        observed_remaining_pp = eff_long
    else:
        observed_remaining_pp = eff_5h

    return TagPacingEvaluation(
        provider=provider,
        subscription_tag=subscription_tag,
        group=group,
        maturity=maturity,
        pacing_state=pacing_state,
        raw_deviation_pp=dev_pp,
        effective_remaining_5h_pp=eff_5h,
        effective_remaining_7d_pp=eff_7d,
        elapsed_7d_percent=elapsed_7d,
        reserve_exhausted=reserve_exhausted,
        burst_5h_guard=burst_5h_guard,
        daily_cut=daily_cut,
        daily_cut_exceeded=daily_cut_exceeded,
        overflow_locked=exposure.overflow_locked,
        acceleration_allowed=acceleration_allowed,
        effort_auto_upgrade=False,
        next_hysteresis=next_hyst,
        exposure=exposure,
        observed_remaining_pp=observed_remaining_pp,
    )


@dataclass(frozen=True)
class RankedDelegateCandidate:
    candidate: RouteCandidate
    estimate: TaskEstimate
    pacing: TagPacingEvaluation | None
    billing_model: Literal["subscription", "payg"]
    eligible: bool
    blocker: str | None
    priority_tier: int  # 1=budget_healthy, 2=budget_tight, 3=payg_unbudgeted, 9=blocked
    spillover_active: bool
    rationale: str


def _candidate_headroom_pp(
    cand: RouteCandidate,
    pac: TagPacingEvaluation | None,
    bm: Literal["subscription", "payg"],
) -> float | None:
    if bm == "subscription" and pac is not None:
        pac_val = (
            pac.observed_remaining_pp
            if pac.observed_remaining_pp is not None
            else pac.effective_remaining_7d_pp
        )
        if pac_val is not None and cand.remaining_percent is not None:
            return min(pac_val, cand.remaining_percent)
        if pac_val is not None:
            return pac_val
    return cand.remaining_percent


def _is_payg_budgeted(cand: RouteCandidate, est: TaskEstimate) -> bool:
    if cand.unbudgeted_payg:
        return False
    return (
        cand.remaining_percent is not None
        or est.remaining_cash_7d_usd is not None
        or est.remaining_cash_month_usd is not None
        or est.remaining_cash_24h_usd is not None
        or est.cash_budget_currency is not None
    )


def rank_candidates_with_pacing(
    catalog: CapabilityCatalog | None,
    items: list[tuple[RouteCandidate, TaskEstimate, TagPacingEvaluation | None, Literal["subscription", "payg"]]],
    request: SelectionRequest,
) -> list[RankedDelegateCandidate]:
    """3-layer unified ranking: ADR-0004 hard gate -> hard stop-loss -> unified budget-headroom ranking."""
    if not items:
        return []

    # Layer 1 (Absolute): check every candidate against ADR-0004 capability gate individually.
    cap_blockers: dict[int, str | None] = {}
    for idx, (cand, _est, _pac, _bm) in enumerate(items):
        if catalog is not None:
            outcome = evaluate_capability_gate(catalog, [cand], request)
            cap_blockers[idx] = cand.effective_blocker() or (None if outcome.selected is not None else outcome.error_code)
        else:
            cap_blockers[idx] = cand.effective_blocker()

    # Layer 2 (Hard blocks & budget stop-loss): check reserve cushion, pause line, overflow lock, and PAYG cash caps.
    hard_blockers: dict[int, str | None] = {}
    for idx, (cand, est, pac, bm) in enumerate(items):
        blk = cap_blockers[idx]
        if blk is None:
            if bm == "subscription":
                if pac is not None and pac.reserve_exhausted:
                    blk = "reserve_exhausted"
                elif pac is not None and pac.overflow_locked:
                    blk = "reservation_overflow"
                elif est.touches_pause_line:
                    blk = "pause_line_breach"
            else:
                if est.exceeds_cash_budget:
                    blk = "budget_exhausted"
        hard_blockers[idx] = blk

    ranked: list[RankedDelegateCandidate] = []
    for idx, (cand, est, pac, bm) in enumerate(items):
        blk = hard_blockers[idx]
        if blk is not None:
            ranked.append(RankedDelegateCandidate(
                candidate=cand, estimate=est, pacing=pac, billing_model=bm,
                eligible=False, blocker=blk, priority_tier=9,
                spillover_active=False, rationale=f"blocked:{blk}",
            ))
            continue

        if bm == "payg" and not _is_payg_budgeted(cand, est):
            ranked.append(RankedDelegateCandidate(
                candidate=cand, estimate=est, pacing=pac, billing_model=bm,
                eligible=True, blocker=None, priority_tier=3,
                spillover_active=False, rationale="payg_unbudgeted_fallback",
            ))
            continue

        headroom = _candidate_headroom_pp(cand, pac, bm)
        if bm == "subscription":
            is_tight = (
                (pac is not None and pac.is_tight)
                or cand.quota_state in ("caution", "critical")
                or cand.exhausts_before_reset
                or (headroom is not None and headroom <= BURST_5H_GUARD_PP)
            )
            if not is_tight:
                tier = 1
                rationale = (
                    "budget_unobserved"
                    if headroom is None and cand.quota_state == "unknown"
                    else "budget_healthy"
                )
            else:
                tier = 2
                rationale = (
                    "subscription_5h_burst_guard" if (
                        pac and pac.effective_remaining_5h_pp is not None
                        and pac.effective_remaining_5h_pp <= BURST_5H_GUARD_PP
                    )
                    else "subscription_daily_cut_exceeded" if (pac and pac.daily_cut_exceeded)
                    else "subscription_ahead_of_7d_pace" if (pac and pac.pacing_state == "ahead")
                    else "budget_tight"
                )
        else:
            is_tight = (
                cand.quota_state in ("caution", "critical")
                or cand.exhausts_before_reset
                or (headroom is not None and headroom <= BURST_5H_GUARD_PP)
            )
            if not is_tight:
                tier = 1
                rationale = (
                    "budget_unobserved"
                    if headroom is None and cand.quota_state == "unknown"
                    else "budget_healthy"
                )
            else:
                tier = 2
                rationale = "budget_tight"

        ranked.append(RankedDelegateCandidate(
            candidate=cand, estimate=est, pacing=pac, billing_model=bm,
            eligible=True, blocker=None, priority_tier=tier,
            spillover_active=False, rationale=rationale,
        ))

    tier_obj = (
        catalog.tiers.get(request.task_tier)
        if catalog is not None and request.task_tier is not None
        else None
    )

    def sort_key(item: RankedDelegateCandidate) -> tuple:
        pac = item.pacing
        cash_key = (
            item.estimate.cash_p50_usd
            if item.estimate.cash_p50_usd is not None
            else item.estimate.p50_usd
        )
        spec_order = (
            tier_obj.spec_rank(item.candidate.model, item.candidate.effort)
            if tier_obj is not None
            else 0
        )
        if item.priority_tier in (1, 2):
            headroom = _candidate_headroom_pp(item.candidate, pac, item.billing_model)
            rem5 = (
                pac.effective_remaining_5h_pp
                if (pac is not None and pac.effective_remaining_5h_pp is not None)
                else None
            )
            return (
                item.priority_tier,
                0 if headroom is not None else 1,
                -round(headroom, 4) if headroom is not None else 0.0,
                0 if rem5 is not None else 1,
                -round(rem5, 4) if rem5 is not None else 0.0,
                spec_order,
                cash_key,
                item.candidate.provider,
                item.candidate.model or "",
                item.candidate.effort or "",
            )
        if item.priority_tier == 3:
            return (
                3,
                spec_order,
                cash_key,
                item.candidate.provider,
                item.candidate.model or "",
                item.candidate.effort or "",
            )
        return (
            item.priority_tier,
            item.candidate.provider,
            item.candidate.model or "",
            item.candidate.effort or "",
        )

    ranked.sort(key=sort_key)
    return ranked
