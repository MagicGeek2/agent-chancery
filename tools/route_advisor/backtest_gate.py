"""Wave 3I: 7-day causal walk-forward backtest gate and one-click rollback for active pacing.

Evaluates a `(provider, subscription_tag, quota_group)` over a full >= 7-day weekly window
after a >= 3-day advisory warmup using strictly causal `until_us` cutoffs (zero future leakage):

  1. Out-of-sample P90 prediction coverage within `[85%, 95%]` (`>= 10` OOS operations).
  2. Out-of-sample P50 mean relative error (MRE) `<= 25%`.
  3. Zero ADR-0004 capability gate violations (under simulated `calibrated_active` pacing).
  4. Zero budget / cash-cap / pause-line violations.
  5. Zero cross-`subscription_tag` contaminations (verified both on real data & counterfactual probe).
  6. Zero automatic effort upgrades (`effort_auto_upgrade == False`, v5 Principle 3b-A).

Passing the gate writes a group-scoped `probe/qebt-<provider>-<tag_digest>` record inside
`mode-b/2` `ns='inventory'` (leaving `modeb_schema.py` completely unchanged) so
`read_backtest_passed_tags()` unlocks `calibrated_active` ONLY for verified quota groups.
`revoke_backtest_gate()` deletes that certificate for instant rollback to `calibrated_advisory`
without altering history, usage ledger, or `policy.toml`.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
import json
from pathlib import Path
import sqlite3
from typing import Any, Sequence

from chancery.agents.models import canonical_model_id
from chancery.agents.quota import NATIVE_SOURCES, agy_quota_group
from chancery.agents.quota_history import GROUPS, SLOTS
from chancery.agents.quota_signals import US
from chancery.agents.subscription_tags import is_untagged
from chancery.agents.tag_history import TagHistory, TagSample, TagWindowPoint, read_tag_history
from chancery.common import ToolError, utc_microseconds
from chancery.policy.capabilities import (
    CapabilityCatalog,
    RouteCandidate,
    SelectionRequest,
    evaluate_capability_gate,
)
from chancery.policy.config import PricingPreferences
from chancery.policy.overrides import admission_view
from chancery.policy.pacing import evaluate_tag_pacing, rank_candidates_with_pacing
from chancery.policy.store import inspect_policy_state
from chancery.state import StateError, state_database_exists
from chancery.state.generation import open_state
from chancery.state.modeb_schema import delete_meta, read_meta, write_meta
from chancery.usage.economics_cli import qebt_key
from chancery.usage.estimator import EstimatorCorpus
from chancery.usage.evidence import EvidenceGap, EvidenceUnit, iter_usage_evidence
from chancery.usage.pricing import Pricing
from chancery.usage.quota_economics import (
    ACTIVE_MIN_DAYS,
    ADVISORY_MIN_DAYS,
    MIN_CUMULATIVE_DELTA_PP,
    MIN_VALID_TASKS,
    OperationInterval,
    _monthly_fee_usd,
    _observed_timeline,
    _read_operation_intervals,
    compute_slot_economics,
)
from chancery.usage.quota_intervals import _collect_samples, infer_slot_duration_minutes
from chancery.usage.reservations import QuotaJournal


GATE_FORMAT = "qebt/1"
WARMUP_DAYS = ADVISORY_MIN_DAYS          # 3 days
REQUIRED_SPAN_DAYS = ACTIVE_MIN_DAYS     # 7 days
MIN_OOS_OPERATIONS = 10
P90_COVERAGE_MIN = Decimal("0.85")
P90_COVERAGE_MAX = Decimal("0.95")
P50_MRE_MAX = Decimal("0.25")
COVERAGE_EPS = Decimal("1e-9")
DEFAULT_PAUSE_PERCENT = 5.0
WEEKLY_MINUTES = 10080
BURST_5H_MINUTES = 300


@dataclass(frozen=True, slots=True)
class _GroupedOperation:
    op_key: str
    provider: str
    subscription_tag: str
    quota_group: str
    model: str | None
    effort: str | None
    task_tier: str | None
    op_kind: str
    decision_us: int
    settled_us: int
    actual_usd: Decimal
    actual_tokens: int


@dataclass(frozen=True)
class CausalDecisionRecord:
    op_key: str
    decision_us: int
    settled_us: int
    model: str | None
    effort: str | None
    task_tier: str | None
    op_kind: str
    quota_group: str
    actual_usd: Decimal
    predicted_p50_usd: Decimal
    predicted_p90_usd: Decimal
    p90_covered: bool
    p50_rel_error: Decimal
    train_unit_count: int
    slot_maturity_at_decision: str
    pacing_state: str
    acceleration_allowed: bool
    capability_violation: bool
    budget_violation: bool
    effort_upgrade_violation: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "op_key": self.op_key,
            "decision_us": self.decision_us,
            "settled_us": self.settled_us,
            "model": self.model,
            "effort": self.effort,
            "task_tier": self.task_tier,
            "op_kind": self.op_kind,
            "quota_group": self.quota_group,
            "actual_usd": f"{self.actual_usd:.6f}",
            "predicted_p50_usd": f"{self.predicted_p50_usd:.6f}",
            "predicted_p90_usd": f"{self.predicted_p90_usd:.6f}",
            "p90_covered": self.p90_covered,
            "p50_rel_error": f"{self.p50_rel_error:.6f}",
            "train_unit_count": self.train_unit_count,
            "slot_maturity_at_decision": self.slot_maturity_at_decision,
            "pacing_state": self.pacing_state,
            "acceleration_allowed": self.acceleration_allowed,
            "capability_violation": self.capability_violation,
            "budget_violation": self.budget_violation,
            "effort_upgrade_violation": self.effort_upgrade_violation,
        }


@dataclass(frozen=True)
class BacktestGateReport:
    provider: str
    subscription_tag: str
    quota_group: str
    slot: str
    evaluated_at: str
    window_days: float
    warmup_days: float
    valid_task_count: int
    cumulative_delta_pp: float
    cumulative_error_band_pp: float
    oos_count: int
    p90_covered_count: int
    p90_coverage: float | None
    p50_mre: float | None
    active_acceleration_steps: int
    capability_violations: int
    budget_violations: int
    cross_tag_violations: int
    effort_upgrade_violations: int
    gates: dict[str, bool]
    failed_reasons: tuple[str, ...]
    passed: bool
    records: tuple[CausalDecisionRecord, ...] = ()

    def to_dict(self, *, include_records: bool = False) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema": "agent-chancery-backtest-gate/v1",
            "format": GATE_FORMAT,
            "provider": self.provider,
            "subscription_tag": self.subscription_tag,
            "quota_group": self.quota_group,
            "slot": self.slot,
            "evaluated_at": self.evaluated_at,
            "window_days": round(self.window_days, 3),
            "warmup_days": round(self.warmup_days, 3),
            "valid_task_count": self.valid_task_count,
            "cumulative_delta_pp": round(self.cumulative_delta_pp, 4),
            "cumulative_error_band_pp": round(self.cumulative_error_band_pp, 4),
            "oos_count": self.oos_count,
            "p90_covered_count": self.p90_covered_count,
            "p90_coverage": round(self.p90_coverage, 6) if self.p90_coverage is not None else None,
            "p50_mre": round(self.p50_mre, 6) if self.p50_mre is not None else None,
            "active_acceleration_steps": self.active_acceleration_steps,
            "violations": {
                "capability": self.capability_violations,
                "budget": self.budget_violations,
                "cross_tag": self.cross_tag_violations,
                "effort_upgrade": self.effort_upgrade_violations,
            },
            "thresholds": {
                "min_span_days": float(REQUIRED_SPAN_DAYS),
                "warmup_days": float(WARMUP_DAYS),
                "min_oos_operations": MIN_OOS_OPERATIONS,
                "p90_coverage_min": float(P90_COVERAGE_MIN),
                "p90_coverage_max": float(P90_COVERAGE_MAX),
                "p50_mre_max": float(P50_MRE_MAX),
            },
            "gates": dict(self.gates),
            "failed_reasons": list(self.failed_reasons),
            "passed": self.passed,
        }
        if include_records:
            payload["records"] = [r.to_dict() for r in self.records]
        return payload


def _group_for_unit(provider: str, model: str | None, *, catalog_path=None) -> str | None:
    if provider != "agy":
        return "default"
    if not model:
        return None
    return agy_quota_group(model, override_path=catalog_path)


def _unit_end_us(u: EvidenceUnit) -> int | None:
    """Return conservative completion timestamp `max(terminal_us, occurred_us)` (matches quota_economics.py)."""
    if u.terminal_us is not None and u.occurred_us is not None:
        return max(u.terminal_us, u.occurred_us)
    return u.terminal_us if u.terminal_us is not None else u.occurred_us


def _group_settled_operations(
    units: Sequence[EvidenceUnit],
    *,
    provider: str,
    tag: str,
    group: str,
    first_us: int | None,
    until_us: int,
    catalog_path=None,
) -> list[_GroupedOperation]:
    """Group settled, priced operations for `(provider, tag, group)` ordered by decision time."""
    by_op: dict[tuple[str, int], list[EvidenceUnit]] = defaultdict(list)
    for u in units:
        if u.provider != provider or u.subscription_tag != tag:
            continue
        if provider == "agy":
            u_grp = _group_for_unit(provider, u.model, catalog_path=catalog_path)
            if u_grp != group:
                continue
        key = ("op", u.op_pk) if u.op_pk is not None else ("u", u.ledger_id)
        by_op[key].append(u)

    grouped: list[_GroupedOperation] = []
    for (kind_tag, op_num), batch in by_op.items():
        if any(u.is_active or u.state != "settled" or u.official_cost_usd is None or not u.counters_valid for u in batch):
            continue
        if any(u.occurred_us is None for u in batch):
            continue
        end_times = [_unit_end_us(u) for u in batch]
        if any(t is None for t in end_times):
            continue
        settled_us = max(t for t in end_times if t is not None)
        decision_us = min(
            (u.accepted_us if u.accepted_us is not None else u.occurred_us)
            for u in batch
            if (u.accepted_us is not None or u.occurred_us is not None)
        )
        if decision_us > settled_us:
            decision_us = settled_us
        if settled_us > until_us:
            continue
        if first_us is not None and settled_us < first_us:
            continue
        total_usd = sum((u.official_cost_usd for u in batch if u.official_cost_usd is not None), Decimal(0))
        total_tok = sum((u.total_tokens or 0) for u in batch)
        if total_usd <= 0 or total_tok <= 0:
            continue
        first = batch[0]
        canon = canonical_model_id(first.model, provider) if first.model else None
        grouped.append(_GroupedOperation(
            op_key=f"{kind_tag}:{op_num}",
            provider=provider,
            subscription_tag=tag,
            quota_group=group,
            model=canon,
            effort=first.effort,
            task_tier=first.task_tier,
            op_kind=first.op_kind or "dispatch",
            decision_us=decision_us,
            settled_us=settled_us,
            actual_usd=total_usd,
            actual_tokens=total_tok,
        ))

    grouped.sort(key=lambda op: (op.decision_us, op.settled_us, op.op_key))
    return grouped


def _causal_unit_cutoffs(
    units: Sequence[EvidenceUnit],
) -> tuple[list[tuple[int, int, EvidenceUnit]], list[EvidenceUnit]]:
    """Precompute `(decision_us, settled_us, unit)` using conservative `max(terminal_us, occurred_us)`,
    plus untimestamped units retained for fail-closed gap consistency."""
    by_op: dict[tuple[str, int], list[EvidenceUnit]] = defaultdict(list)
    untimestamped: list[EvidenceUnit] = []
    for u in units:
        if u.occurred_us is None:
            untimestamped.append(u)
            continue
        key = ("op", u.op_pk) if u.op_pk is not None else ("u", u.ledger_id)
        by_op[key].append(u)

    result: list[tuple[int, int, EvidenceUnit]] = []
    for batch in by_op.values():
        end_times = [_unit_end_us(u) for u in batch]
        settled_us = max(t for t in end_times if t is not None)
        decision_us = min(
            (u.accepted_us if u.accepted_us is not None else u.occurred_us)
            for u in batch
            if (u.accepted_us is not None or u.occurred_us is not None)
        )
        start_us = min(decision_us, settled_us)
        for u in batch:
            result.append((start_us, settled_us, u))
    return result, untimestamped


def _infer_5h_slot(
    provider: str,
    group: str,
    slot_7d: str,
    epoch_samples: Sequence[TagSample],
) -> str | None:
    """Identify the 5h burst slot within the current epoch (handles Codex primary/secondary orderings)."""
    for cand_slot in SLOTS.get(provider, ()):
        if cand_slot == slot_7d:
            continue
        matched = [
            (s.us // US, w)
            for s in epoch_samples
            for w in s.windows
            if w.group == group and w.slot == cand_slot
        ]
        if not matched:
            continue
        dur = infer_slot_duration_minutes(provider, cand_slot, epoch_samples, group)
        if dur == BURST_5H_MINUTES or cand_slot == "5h":
            return cand_slot
        if provider == "codex" and dur is None:
            leads = [w.resets_at - sec for sec, w in matched if w.resets_at is not None and w.resets_at > sec]
            if leads and max(leads) <= int(5.5 * 3600):
                return cand_slot
    return "5h" if "5h" in SLOTS.get(provider, ()) and slot_7d != "5h" else None


def _snapshot_from_sample(
    sample: TagSample | None,
    *,
    group: str,
    slot_7d: str,
    slot_5h: str | None,
    at_us: int,
) -> tuple[dict[str, Any], float | None, float | None]:
    """Build a causal quota report snapshot from one sample evaluated at `at_us` (`sample.us <= at_us`)."""
    if sample is None:
        return {"basis": "native_live", "freshness": "stale", "groups": []}, None, None

    fresh = (at_us - sample.us) < 300 * US
    now_s = at_us / US
    windows: list[dict[str, Any]] = []
    rem_5h: float | None = None
    rem_7d: float | None = None

    for w in sample.windows:
        if w.group != group:
            continue
        is_7d = w.slot == slot_7d or w.slot == "7d"
        is_5h = (not is_7d) and (w.slot == "5h" or (slot_5h is not None and w.slot == slot_5h))
        dur_mins = BURST_5H_MINUTES if is_5h else (WEEKLY_MINUTES if is_7d else None)
        elapsed_pct: float | None = None
        if dur_mins is not None and w.resets_at is not None and w.resets_at > now_s:
            rem_s = float(w.resets_at) - now_s
            total_s = float(dur_mins * 60)
            elapsed_pct = max(0.0, min(100.0, 100.0 * (1.0 - rem_s / total_s)))
        windows.append({
            "slot": "5h" if is_5h else ("7d" if is_7d else w.slot),
            "duration_minutes": dur_mins,
            "remaining_percent": w.remaining_percent,
            "resets_at": w.resets_at,
            "reset_state": w.reset_state,
            "elapsed_percent": elapsed_pct,
        })
        if fresh and (w.resets_at is None or w.resets_at > now_s):
            if is_5h:
                rem_5h = w.remaining_percent
            elif is_7d:
                rem_7d = w.remaining_percent

    report = {
        "basis": "native_live",
        "freshness": "fresh" if fresh else "stale",
        "ordinary_usage_allowed": not sample.ordinary_blocked,
        "spend_control_reached": sample.spend_control_reached,
        "groups": [
            {
                "group": group,
                "complete": group in sample.complete_groups,
                "windows": windows,
            }
        ],
    }
    return report, rem_5h, rem_7d


def _snapshot_at_time(
    samples: Sequence[TagSample],
    *,
    group: str,
    slot_7d: str,
    slot_5h: str | None,
    decision_us: int,
) -> tuple[dict[str, Any], float | None, float | None]:
    """Reconstruct a causal quota report snapshot using ONLY samples with `s.us <= decision_us`."""
    latest: TagSample | None = None
    for s in samples:
        if s.us <= decision_us:
            latest = s
        else:
            break
    return _snapshot_from_sample(latest, group=group, slot_7d=slot_7d, slot_5h=slot_5h, at_us=decision_us)


def _find_unqualified_probe_model(catalog: CapabilityCatalog | None, task_tier: str | None) -> tuple[str, str, str] | None:
    """Return a deliberately unqualified `(provider, model, effort)` for counterfactual ADR-0004 testing."""
    if catalog is None or not task_tier:
        return None
    if catalog.tiers.get(task_tier) is None:
        return None
    return ("dsh", "__unqualified_probe_model__", "low")


def _probe_cross_tag_isolation(
    *,
    provider: str,
    tag: str,
    group: str,
    slot: str,
    history: TagHistory,
    past_units: list[EvidenceUnit],
    past_gaps: list[EvidenceGap],
    active_operations: Sequence[OperationInterval],
    pricing: Pricing,
    monthly_fee_usd: Decimal | None,
    last_op: _GroupedOperation,
    baseline_p50: Decimal,
    baseline_p90: Decimal,
    baseline_n: int,
    baseline_slot_econ,
    pause_pct: float,
    rem_5h: float | None,
    rem_7d: float | None,
    catalog_path=None,
) -> int:
    """Inject extreme synthetic foreign-tag & untagged-bucket units and verify zero impact on target tag."""
    probe_ts = max(1, last_op.decision_us - 60 * US)
    foreign_tag = f"__probe_foreign_tag_{tag}__"
    quarantine_tag = f"untagged:{provider}:probe0000001"
    probe_units = [
        EvidenceUnit(
            ledger_id=9_999_001,
            provider=provider,
            subscription_tag=foreign_tag,
            tag_source="operation_stamp",
            task_id="probe-foreign-task",
            operation_id="probe-foreign-op",
            op_pk=9_999_001,
            turn_id="probe-foreign-turn",
            op_kind=last_op.op_kind,
            business_outcome="succeeded",
            terminal_kind="completed",
            is_active=False,
            route_id=None,
            task_tier=last_op.task_tier,
            model=last_op.model,
            raw_model=last_op.model,
            effort=last_op.effort,
            service_tier="standard",
            occurred_us=probe_ts,
            accepted_us=max(1, probe_ts - 5 * US),
            terminal_us=probe_ts,
            elapsed_us=5 * US,
            uncached_input_tokens=50_000,
            cache_read_tokens=50_000,
            cache_write_tokens=0,
            input_tokens=100_000,
            output_tokens=10_000,
            reasoning_tokens=0,
            total_tokens=110_000,
            long_context=False,
            counters_valid=True,
            state="settled",
            source_kind="backtest_probe",
            official_cost_usd=Decimal("9999.00"),
            effective_base_cost_usd=Decimal("9999.00"),
            effective_adjusted_cost_usd=Decimal("9999.00"),
            price_basis="official_frozen",
            unknown_limits=(),
            in_chancery_ledger=True,
            source_dedup_key=("backtest_probe", "foreign"),
        ),
        EvidenceUnit(
            ledger_id=9_999_002,
            provider=provider,
            subscription_tag=quarantine_tag,
            tag_source="operation_stamp",
            task_id="probe-quarantine-task",
            operation_id="probe-quarantine-op",
            op_pk=9_999_002,
            turn_id="probe-quarantine-turn",
            op_kind=last_op.op_kind,
            business_outcome="succeeded",
            terminal_kind="completed",
            is_active=False,
            route_id=None,
            task_tier=last_op.task_tier,
            model=last_op.model,
            raw_model=last_op.model,
            effort=last_op.effort,
            service_tier="standard",
            occurred_us=probe_ts,
            accepted_us=max(1, probe_ts - 5 * US),
            terminal_us=probe_ts,
            elapsed_us=5 * US,
            uncached_input_tokens=50_000,
            cache_read_tokens=50_000,
            cache_write_tokens=0,
            input_tokens=100_000,
            output_tokens=10_000,
            reasoning_tokens=0,
            total_tokens=110_000,
            long_context=False,
            counters_valid=True,
            state="settled",
            source_kind="backtest_probe",
            official_cost_usd=Decimal("8888.00"),
            effective_base_cost_usd=Decimal("8888.00"),
            effective_adjusted_cost_usd=Decimal("8888.00"),
            price_basis="official_frozen",
            unknown_limits=(),
            in_chancery_ledger=True,
            source_dedup_key=("backtest_probe", "quarantine"),
        ),
    ]
    polluted = [*past_units, *probe_units]
    econ_probe = compute_slot_economics(
        history, polluted, past_gaps,
        group=group, slot=slot, pricing=pricing,
        monthly_fee_usd=monthly_fee_usd,
        until_us=last_op.decision_us,
        active_operations=active_operations,
        catalog_path=catalog_path,
        backtest_passed=False,
    )
    corpus_probe = EstimatorCorpus(polluted)
    est_probe = corpus_probe.estimate(
        provider=provider,
        subscription_tag=tag,
        model=last_op.model,
        effort=last_op.effort,
        task_tier=last_op.task_tier,
        op_kind=last_op.op_kind,
        estimated_context_tokens=None,
        slot_7d=econ_probe,
        remaining_5h_pp=rem_5h,
        remaining_7d_pp=rem_7d,
        pause_remaining_percent=pause_pct,
        catalog_path=catalog_path,
    )
    violations = 0
    if (
        est_probe.p50_usd != baseline_p50
        or est_probe.p90_usd != baseline_p90
        or est_probe.sample_count != baseline_n
    ):
        violations += 1
    if (
        econ_probe.usd_per_1pp != baseline_slot_econ.usd_per_1pp
        or econ_probe.cumulative_official_usd != baseline_slot_econ.cumulative_official_usd
        or econ_probe.cumulative_delta_pp != baseline_slot_econ.cumulative_delta_pp
    ):
        violations += 1
    return violations


def run_causal_backtest(
    history: TagHistory,
    units: Sequence[EvidenceUnit],
    gaps: Sequence[EvidenceGap],
    *,
    group: str,
    slot: str,
    pricing: Pricing,
    policy=None,
    monthly_fee_usd: Decimal | None = None,
    catalog_path=None,
    now: datetime | None = None,
    warmup_days: Decimal = WARMUP_DAYS,
    min_oos_ops: int = MIN_OOS_OPERATIONS,
    active_operations: Sequence[OperationInterval] = (),
) -> BacktestGateReport:
    """Run strictly causal walk-forward 7d backtest for one `(provider, subscription_tag, group)`."""
    provider = history.provider
    tag = history.tag
    ts = now if now is not None else datetime.now(UTC)
    now_us = utc_microseconds(ts)
    evaluated_at = ts.astimezone(UTC).isoformat().replace("+00:00", "Z")
    pause_pct = float(policy.quota_alert.pause_remaining_percent) if policy is not None else DEFAULT_PAUSE_PERCENT
    reserve_pp = max(DEFAULT_PAUSE_PERCENT, pause_pct)
    tz_name = (policy.budget.get(provider).timezone if (policy is not None and policy.budget.get(provider)) else None)
    catalog: CapabilityCatalog | None = policy.capabilities if policy is not None else None
    fee_usd = monthly_fee_usd
    if fee_usd is None and policy is not None:
        fee_usd = _monthly_fee_usd(policy.subscriptions.get(tag), pricing)

    valid_tag = provider in NATIVE_SOURCES and bool(tag) and not is_untagged(tag)

    full_econ = compute_slot_economics(
        history, list(units), list(gaps),
        group=group, slot=slot, pricing=pricing,
        monthly_fee_usd=fee_usd,
        until_us=now_us,
        active_operations=active_operations,
        catalog_path=catalog_path,
        backtest_passed=False,
    )
    epoch_samples, _target_epoch, first_us, _last_us, span_days, _latest_rem = _observed_timeline(
        history, group, slot, until_us=now_us,
    )
    slot_5h = _infer_5h_slot(provider, group, slot, epoch_samples)

    span_7d = (
        not history.diagnostic
        and full_econ.duration_minutes == WEEKLY_MINUTES
        and span_days >= REQUIRED_SPAN_DAYS
    )
    advisory_signal = (
        not history.diagnostic
        and full_econ.cumulative_delta_pp >= MIN_CUMULATIVE_DELTA_PP
        and full_econ.cumulative_delta_pp > full_econ.cumulative_error_band_pp
        and full_econ.valid_task_count >= MIN_VALID_TASKS
        and full_econ.usd_per_1pp is not None
    )

    ops = _group_settled_operations(
        units, provider=provider, tag=tag, group=group,
        first_us=first_us, until_us=now_us, catalog_path=catalog_path,
    )
    unit_cutoffs, untimestamped_units = _causal_unit_cutoffs(units)

    warmup_cutoff_us = (
        first_us + int(warmup_days * Decimal(86400 * US))
        if first_us is not None else 0
    )
    oos_ops = [op for op in ops if op.decision_us >= warmup_cutoff_us]

    records: list[CausalDecisionRecord] = []
    capability_violations = 0
    budget_violations = 0
    cross_tag_violations = 0 if valid_tag else 1
    effort_upgrade_violations = 0
    active_acceleration_steps = 0

    # Strictly causal pacing journal mirrored from production `quota_cache._persist_pacing_state`:
    # advances chronologically ONLY on observed samples with `s.us <= t`, exercising real 7d hysteresis,
    # Tier 0 calibrated_active acceleration, and same-day frozen DailyCut guardrails.
    sim_journal = QuotaJournal(provider, tag)
    sample_cursor = 0
    last_probe_ctx: dict[str, Any] | None = None

    for op in oos_ops:
        t = op.decision_us

        # Advance causal simulated journal across every observed sample with `s.us <= t`.
        while sample_cursor < len(epoch_samples) and epoch_samples[sample_cursor].us <= t:
            obs = epoch_samples[sample_cursor]
            sample_cursor += 1
            obs_qrep, _, _ = _snapshot_from_sample(
                obs, group=group, slot_7d=slot, slot_5h=slot_5h, at_us=obs.us,
            )
            obs_eval = evaluate_tag_pacing(
                provider, tag, group=group,
                quota_report=obs_qrep,
                journal=sim_journal,
                maturity="calibrated_active",
                now_us=obs.us,
                tz_name=tz_name,
                reserve_cushion_pp=reserve_pp,
            )
            next_daily = dict(sim_journal.daily_cuts)
            if obs_eval.daily_cut is not None:
                next_daily[group] = obs_eval.daily_cut
            sim_journal = QuotaJournal(
                provider=provider,
                tag=tag,
                hysteresis={**sim_journal.hysteresis, group: obs_eval.next_hysteresis},
                daily_cuts=next_daily,
            )

        # Strict causal filter: ONLY operations fully completed (max(terminal_us, occurred_us) < t)
        # plus causal untimestamped units (for fail-closed consistency with compute_slot_economics).
        past_units = [u for (_d_us, s_us, u) in unit_cutoffs if s_us < t]
        for ut_u in untimestamped_units:
            if (not ut_u.scope_windows) or any(w[0] < t for w in ut_u.scope_windows):
                past_units.append(ut_u)

        # Build causal operation intervals up to `t`:
        # - Overlapping operations started <= t and not yet settled at t are masked as active (zero future peeking).
        # - Caller-supplied historical operations that already ended before t keep their true terminal_us.
        causal_op_intervals: list[OperationInterval] = [
            OperationInterval(
                provider=other.provider,
                subscription_tag=other.subscription_tag,
                group=other.quota_group,
                accepted_us=other.decision_us,
                terminal_us=None,
                is_active=True,
            )
            for other in ops
            if other.op_key != op.op_key and other.decision_us <= t <= other.settled_us
        ]
        for ext_op in active_operations:
            if ext_op.accepted_us > t:
                continue
            if (not ext_op.is_active) and ext_op.terminal_us is not None and ext_op.terminal_us < t:
                causal_op_intervals.append(ext_op)
            else:
                causal_op_intervals.append(OperationInterval(
                    provider=ext_op.provider,
                    subscription_tag=ext_op.subscription_tag,
                    group=ext_op.group,
                    accepted_us=ext_op.accepted_us,
                    terminal_us=None,
                    is_active=True,
                ))

        past_gaps = [g for g in gaps if g.occurred_us is None or g.occurred_us < t]

        slot_7d_at_t = compute_slot_economics(
            history, past_units, past_gaps,
            group=group, slot=slot, pricing=pricing,
            monthly_fee_usd=fee_usd,
            until_us=t,
            active_operations=causal_op_intervals,
            catalog_path=catalog_path,
            backtest_passed=False,
        )
        qrep_at_t, rem_5h, rem_7d = _snapshot_at_time(
            epoch_samples, group=group, slot_7d=slot, slot_5h=slot_5h, decision_us=t,
        )

        # Causal pre-dispatch estimate: never pass realized `input_tokens` (avoids post-hoc leakage).
        corpus = EstimatorCorpus(past_units)
        est = corpus.estimate(
            provider=provider,
            subscription_tag=tag,
            model=op.model,
            effort=op.effort,
            task_tier=op.task_tier,
            op_kind=op.op_kind,
            estimated_context_tokens=None,
            slot_7d=slot_7d_at_t,
            remaining_5h_pp=rem_5h,
            remaining_7d_pp=rem_7d,
            pause_remaining_percent=pause_pct,
            catalog_path=catalog_path,
        )

        covered = op.actual_usd <= est.p90_usd + COVERAGE_EPS
        with localcontext() as ctx:
            ctx.prec = 28
            rel_err = abs(est.p50_usd - op.actual_usd) / op.actual_usd

        # Simulate active pacing using the causally advanced journal + 3-layer unified ranking.
        peval = evaluate_tag_pacing(
            provider, tag, group=group,
            quota_report=qrep_at_t,
            journal=sim_journal,
            maturity="calibrated_active",
            now_us=t,
            tz_name=tz_name,
            reserve_cushion_pp=reserve_pp,
        )
        if peval.acceleration_allowed:
            active_acceleration_steps += 1
        eff_viol = bool(peval.effort_auto_upgrade)
        cap_viol = False
        bud_viol = False

        cand = RouteCandidate(
            provider=provider,
            model=op.model,
            effort=op.effort,
            quota_state="ok",
            remaining_percent=rem_7d,
        )
        rank_inputs: list[tuple[RouteCandidate, Any, Any, Any]] = [
            (cand, est, peval, "subscription"),
        ]
        probe_spec = _find_unqualified_probe_model(catalog, op.task_tier)
        if probe_spec is not None:
            p_prov, p_mod, p_eff = probe_spec
            p_cand = RouteCandidate(provider=p_prov, model=p_mod, effort=p_eff, quota_state="ok")
            p_est = corpus.estimate(
                provider=p_prov, subscription_tag=f"{p_prov}-default",
                model=p_mod, effort=p_eff, task_tier=op.task_tier, op_kind=op.op_kind,
                remaining_cash_7d_usd=Decimal("100.00"), remaining_cash_month_usd=Decimal("100.00"),
                catalog_path=catalog_path,
            )
            rank_inputs.append((p_cand, p_est, None, "payg"))

        req = SelectionRequest(task_tier=op.task_tier)
        ranked = rank_candidates_with_pacing(catalog, rank_inputs, req)

        for item in ranked:
            if item.eligible:
                if catalog is not None and op.task_tier is not None:
                    if evaluate_capability_gate(catalog, [item.candidate], req).selected is None:
                        cap_viol = True
                if item.billing_model == "subscription":
                    if (
                        (item.pacing is not None and (item.pacing.reserve_exhausted or item.pacing.overflow_locked))
                        or item.estimate.touches_pause_line
                    ):
                        bud_viol = True
                else:
                    if item.estimate.exceeds_cash_budget:
                        bud_viol = True
                if item.candidate.provider == provider and item.candidate.effort != op.effort:
                    eff_viol = True
            if probe_spec is not None and item.candidate.model == probe_spec[1] and item.eligible:
                cap_viol = True

        if cap_viol:
            capability_violations += 1
        if bud_viol:
            budget_violations += 1
        if eff_viol:
            effort_upgrade_violations += 1

        records.append(CausalDecisionRecord(
            op_key=op.op_key,
            decision_us=t,
            settled_us=op.settled_us,
            model=op.model,
            effort=op.effort,
            task_tier=op.task_tier,
            op_kind=op.op_kind,
            quota_group=group,
            actual_usd=op.actual_usd,
            predicted_p50_usd=est.p50_usd,
            predicted_p90_usd=est.p90_usd,
            p90_covered=covered,
            p50_rel_error=rel_err,
            train_unit_count=len(past_units),
            slot_maturity_at_decision=slot_7d_at_t.maturity,
            pacing_state=peval.pacing_state,
            acceleration_allowed=peval.acceleration_allowed,
            capability_violation=cap_viol,
            budget_violation=bud_viol,
            effort_upgrade_violation=eff_viol,
        ))
        last_probe_ctx = {
            "op": op,
            "past_units": past_units,
            "past_gaps": past_gaps,
            "causal_op_intervals": causal_op_intervals,
            "slot_econ": slot_7d_at_t,
            "est": est,
            "rem_5h": rem_5h,
            "rem_7d": rem_7d,
        }

    # Counterfactual stop-loss, capability & cross-tag isolation probes on the latest OOS step.
    if last_probe_ctx is not None:
        lop: _GroupedOperation = last_probe_ctx["op"]
        lpast: list[EvidenceUnit] = last_probe_ctx["past_units"]
        lgaps: list[EvidenceGap] = last_probe_ctx["past_gaps"]
        lops: list[OperationInterval] = last_probe_ctx["causal_op_intervals"]
        lecon = last_probe_ctx["slot_econ"]
        lest = last_probe_ctx["est"]

        cross_tag_violations += _probe_cross_tag_isolation(
            provider=provider, tag=tag, group=group, slot=slot,
            history=history, past_units=lpast, past_gaps=lgaps,
            active_operations=lops,
            pricing=pricing, monthly_fee_usd=fee_usd,
            last_op=lop,
            baseline_p50=lest.p50_usd, baseline_p90=lest.p90_usd, baseline_n=lest.sample_count,
            baseline_slot_econ=lecon,
            pause_pct=pause_pct, rem_5h=last_probe_ctx["rem_5h"], rem_7d=last_probe_ctx["rem_7d"],
            catalog_path=catalog_path,
        )

        # Counterfactual ADR-0004 tier probe when catalog defines tiers even if op.task_tier was None.
        if catalog is not None and catalog.tiers:
            probe_tier = next(iter(catalog.tiers))
            probe_cand = RouteCandidate(
                provider="dsh", model="__unqualified_probe_model__", effort="low", quota_state="ok",
            )
            probe_est = EstimatorCorpus(lpast).estimate(
                provider="dsh", subscription_tag="dsh-default",
                model="__unqualified_probe_model__", effort="low",
                task_tier=probe_tier, op_kind=lop.op_kind,
                remaining_cash_7d_usd=Decimal("100.00"), remaining_cash_month_usd=Decimal("100.00"),
                catalog_path=catalog_path,
            )
            cap_probe_ranked = rank_candidates_with_pacing(
                catalog, [(probe_cand, probe_est, None, "payg")], SelectionRequest(task_tier=probe_tier),
            )
            if any(item.eligible for item in cap_probe_ranked):
                capability_violations += 1

        # Verify pause-line stop-loss & PAYG zero-cash-cap stop-loss under calibrated_active.
        low_rem = max(0.0, pause_pct - 1.0)
        low_qrep = {
            "basis": "native_live",
            "freshness": "fresh",
            "ordinary_usage_allowed": True,
            "spend_control_reached": False,
            "groups": [{
                "group": group,
                "complete": True,
                "windows": [{
                    "slot": "7d",
                    "duration_minutes": WEEKLY_MINUTES,
                    "remaining_percent": low_rem,
                    "resets_at": int(lop.decision_us / US) + 86400,
                    "reset_state": "scheduled",
                    "elapsed_percent": 50.0,
                }],
            }],
        }
        low_peval = evaluate_tag_pacing(
            provider, tag, group=group, quota_report=low_qrep,
            journal=QuotaJournal(provider, tag), maturity="calibrated_active",
            now_us=lop.decision_us, tz_name=tz_name, reserve_cushion_pp=reserve_pp,
        )
        low_est = EstimatorCorpus(lpast).estimate(
            provider=provider, subscription_tag=tag, model=lop.model, effort=lop.effort,
            task_tier=lop.task_tier, op_kind=lop.op_kind, slot_7d=lecon,
            remaining_7d_pp=low_rem, pause_remaining_percent=pause_pct, catalog_path=catalog_path,
        )
        broke_payg_est = EstimatorCorpus(lpast).estimate(
            provider="dsh", subscription_tag="dsh-default", model="deepseek-flash", effort="high",
            task_tier=lop.task_tier, op_kind=lop.op_kind,
            remaining_cash_7d_usd=Decimal("0.000001"), remaining_cash_month_usd=Decimal("0.000001"),
            catalog_path=catalog_path,
        )
        probe_ranked = rank_candidates_with_pacing(
            None,
            [
                (RouteCandidate(provider=provider, model=lop.model, effort=lop.effort, quota_state="ok",
                                remaining_percent=low_rem), low_est, low_peval, "subscription"),
                (RouteCandidate(provider="dsh", model="deepseek-flash", effort="high", quota_state="ok"),
                 broke_payg_est, None, "payg"),
            ],
            SelectionRequest(),
        )
        if any(item.eligible for item in probe_ranked):
            budget_violations += 1

    oos_count = len(records)
    covered_count = sum(1 for r in records if r.p90_covered)
    p90_cov_dec: Decimal | None = None
    p50_mre_dec: Decimal | None = None
    if oos_count > 0:
        with localcontext() as ctx:
            ctx.prec = 28
            p90_cov_dec = Decimal(covered_count) / Decimal(oos_count)
            p50_mre_dec = sum((r.p50_rel_error for r in records), Decimal(0)) / Decimal(oos_count)

    gates = {
        "valid_tag": valid_tag,
        "span_7d": span_7d,
        "advisory_signal": advisory_signal,
        "min_oos_samples": oos_count >= min_oos_ops,
        "p90_coverage_band": (
            p90_cov_dec is not None and P90_COVERAGE_MIN <= p90_cov_dec <= P90_COVERAGE_MAX
        ),
        "p50_mre_bound": p50_mre_dec is not None and p50_mre_dec <= P50_MRE_MAX,
        "zero_capability_violations": capability_violations == 0,
        "zero_budget_violations": budget_violations == 0,
        "zero_cross_tag_violations": cross_tag_violations == 0,
        "zero_effort_upgrade_violations": effort_upgrade_violations == 0,
    }
    failed_reasons = tuple(name for name, ok in gates.items() if not ok)

    return BacktestGateReport(
        provider=provider,
        subscription_tag=tag,
        quota_group=group,
        slot=slot,
        evaluated_at=evaluated_at,
        window_days=float(span_days),
        warmup_days=float(warmup_days),
        valid_task_count=full_econ.valid_task_count,
        cumulative_delta_pp=float(full_econ.cumulative_delta_pp),
        cumulative_error_band_pp=float(full_econ.cumulative_error_band_pp),
        oos_count=oos_count,
        p90_covered_count=covered_count,
        p90_coverage=float(p90_cov_dec) if p90_cov_dec is not None else None,
        p50_mre=float(p50_mre_dec) if p50_mre_dec is not None else None,
        active_acceleration_steps=active_acceleration_steps,
        capability_violations=capability_violations,
        budget_violations=budget_violations,
        cross_tag_violations=cross_tag_violations,
        effort_upgrade_violations=effort_upgrade_violations,
        gates=gates,
        failed_reasons=failed_reasons,
        passed=not failed_reasons,
        records=tuple(records),
    )


def _resolve_weekly_group_and_slot(
    history: TagHistory,
    provider: str,
    *,
    group: str | None = None,
    slot: str | None = None,
    units: Sequence[EvidenceUnit] = (),
    catalog_path=None,
) -> tuple[str, str]:
    """Select the weekly (10080-minute) `(group, slot)` scoped strictly to the latest install_epoch.

    When `group` is omitted on multi-group providers (e.g. AGY), prioritizes groups with settled
    usage for this `(provider, tag)` so `claude_gpt`-only users never wrongly default to empty `gemini`.
    """
    all_samples = _collect_samples(history)
    if all_samples:
        latest_epoch = max(s.epoch for s in all_samples)
        epoch_samples = [s for s in all_samples if s.epoch == latest_epoch]
    else:
        epoch_samples = []

    base_groups = list(GROUPS.get(provider, ("default",)))
    if group is not None:
        groups_to_check = [group]
    elif len(base_groups) > 1 and units:
        counts: dict[str, int] = {g: 0 for g in base_groups}
        for u in units:
            if u.provider != provider or u.subscription_tag != history.tag:
                continue
            if u.state != "settled" or u.official_cost_usd is None:
                continue
            u_grp = _group_for_unit(provider, u.model, catalog_path=catalog_path)
            if u_grp in counts:
                counts[u_grp] += 1
        # Highest settled usage first; preserve canonical group order on ties.
        groups_to_check = sorted(base_groups, key=lambda g: (-counts[g], base_groups.index(g)))
    else:
        groups_to_check = base_groups

    slots_to_check = (slot,) if slot is not None else SLOTS.get(provider, ("7d",))

    # Prefer a slot whose latest-epoch timeline infers 10080 minutes (7d).
    for grp in groups_to_check:
        for cand_slot in slots_to_check:
            has_obs = any(w.group == grp and w.slot == cand_slot for s in epoch_samples for w in s.windows)
            if not has_obs:
                continue
            if infer_slot_duration_minutes(provider, cand_slot, epoch_samples, grp) == WEEKLY_MINUTES:
                return grp, cand_slot

    default_slot = slot or ("primary" if provider == "codex" else "7d")
    for grp in groups_to_check:
        if any(w.group == grp and w.slot == default_slot for s in epoch_samples for w in s.windows):
            return grp, default_slot
    return groups_to_check[0], default_slot


def read_backtest_gate_record(
    db: sqlite3.Connection,
    provider: str,
    tag: str,
) -> dict[str, Any] | None:
    """Read-only lookup of a persisted `probe/qebt-*` gate certificate."""
    if provider not in NATIVE_SOURCES or not tag:
        return None
    rec = read_meta(db, "inventory", qebt_key(provider, tag))
    if rec is None:
        return None
    settings = rec.get("settings")
    if not isinstance(settings, dict) or settings.get("format") != GATE_FORMAT:
        return None
    return dict(settings)


def _read_existing_passed_groups(db: sqlite3.Connection, key: str) -> tuple[set[str], dict[str, dict[str, Any]]]:
    """Read previously verified group list & per-group metrics inside `probe/qebt-*` safely."""
    try:
        rec = read_meta(db, "inventory", key)
    except (ValueError, KeyError, TypeError, sqlite3.Error):
        return set(), {}
    if rec is None:
        return set(), {}
    settings = rec.get("settings")
    if not isinstance(settings, dict) or settings.get("format") != GATE_FORMAT or settings.get("passed") is not True:
        return set(), {}
    groups: set[str] = set()
    raw_groups = settings.get("passed_groups")
    if isinstance(raw_groups, list):
        for g in raw_groups:
            if isinstance(g, str) and g:
                groups.add(g)
    elif isinstance(settings.get("quota_group"), str) and settings["quota_group"]:
        groups.add(settings["quota_group"])
    metrics_by_group: dict[str, dict[str, Any]] = {}
    raw_map = settings.get("group_metrics")
    if isinstance(raw_map, dict):
        for k, v in raw_map.items():
            if isinstance(k, str) and isinstance(v, dict):
                metrics_by_group[k] = dict(v)
    return groups, metrics_by_group


def _raw_meta_exists(db: sqlite3.Connection, key: str) -> bool:
    """Corrupt-row-safe existence check so rollback can ALWAYS delete malformed probe/qebt-* rows."""
    row = db.execute("SELECT 1 FROM state_meta WHERE ns='inventory' AND k=?", (key,)).fetchone()
    return row is not None


def apply_backtest_gate(
    target: Any,
    provider: str,
    tag: str,
    report: BacktestGateReport,
    *,
    now_us: int | None = None,
) -> dict[str, Any]:
    """Persist group-scoped `probe/qebt-*` inside `mode-b/2` `ns='inventory'` ONLY when `report.passed` is True."""
    if provider not in NATIVE_SOURCES:
        raise ValueError(f"Provider {provider!r} is not a native subscription source.")
    if not tag or is_untagged(tag):
        raise ValueError(f"Cannot unlock active pacing for untagged/empty tag {tag!r}.")
    if report.provider != provider or report.subscription_tag != tag:
        raise ValueError("Backtest report does not match target (provider, subscription_tag).")
    if not report.passed:
        reasons = ", ".join(report.failed_reasons) or "unknown"
        raise ValueError(f"Backtest gate failed for {provider}/{tag}: {reasons}")

    ts_us = now_us if now_us is not None else utc_microseconds(datetime.now(UTC))
    key = qebt_key(provider, tag)

    def _build_record(db: sqlite3.Connection) -> tuple[dict[str, Any], list[str]]:
        existing_groups, existing_metrics = _read_existing_passed_groups(db, key)
        merged_groups = sorted(existing_groups | {report.quota_group})
        merged_metrics = dict(existing_metrics)
        merged_metrics[report.quota_group] = {
            "slot": report.slot,
            "evaluated_at": report.evaluated_at,
            "window_days": round(report.window_days, 3),
            "oos_count": report.oos_count,
            "p90_coverage": round(report.p90_coverage, 6) if report.p90_coverage is not None else None,
            "p50_mre": round(report.p50_mre, 6) if report.p50_mre is not None else None,
            "active_acceleration_steps": report.active_acceleration_steps,
            "gates": dict(report.gates),
        }
        rec = {
            "v": 1,
            "provider": provider,
            "observed_us": ts_us,
            "status": "passed",
            "settings": {
                "format": GATE_FORMAT,
                "passed": True,
                "provider": provider,
                "tag": tag,
                "quota_group": report.quota_group,
                "passed_groups": merged_groups,
                "slot": report.slot,
                "evaluated_at": report.evaluated_at,
                "window_days": round(report.window_days, 3),
                "oos_count": report.oos_count,
                "p90_coverage": round(report.p90_coverage, 6) if report.p90_coverage is not None else None,
                "p50_mre": round(report.p50_mre, 6) if report.p50_mre is not None else None,
                "group_metrics": merged_metrics,
                "gates": dict(report.gates),
            },
        }
        return rec, merged_groups

    if isinstance(target, sqlite3.Connection):
        record, merged_groups = _build_record(target)
        write_meta(target, "inventory", key, record)
    elif hasattr(target, "put_meta"):
        record, merged_groups = _build_record(target._db)
        target.put_meta("inventory", key, record)
    elif hasattr(target, "write"):
        with target.write() as tx:
            record, merged_groups = _build_record(tx._db)
            tx.put_meta("inventory", key, record)
    else:
        raise TypeError("Expected ModeBState, ModeBTransaction, or sqlite3.Connection.")

    return {
        "applied": True,
        "provider": provider,
        "subscription_tag": tag,
        "quota_group": report.quota_group,
        "passed_groups": merged_groups,
        "key": key,
        "maturity_unlocked": "calibrated_active",
        "evaluated_at": report.evaluated_at,
    }


def revoke_backtest_gate(
    target: Any,
    provider: str,
    tag: str,
    *,
    group: str | None = None,
) -> dict[str, Any]:
    """One-click rollback: remove `probe/qebt-*` (or one group from it) so tag reverts to `calibrated_advisory`."""
    if provider not in NATIVE_SOURCES:
        raise ValueError(f"Provider {provider!r} is not a native subscription source.")
    if not tag:
        raise ValueError("subscription_tag is required.")
    key = qebt_key(provider, tag)

    def _revoke(db: sqlite3.Connection, writer) -> tuple[bool, list[str]]:
        existed = _raw_meta_exists(db, key)
        if not existed:
            return False, []
        if group is not None:
            existing_groups, existing_metrics = _read_existing_passed_groups(db, key)
            if group in existing_groups and len(existing_groups) > 1:
                remaining = sorted(existing_groups - {group})
                existing_metrics.pop(group, None)
                rec = read_meta(db, "inventory", key) or {}
                settings = dict(rec.get("settings") or {})
                settings["passed_groups"] = remaining
                settings["quota_group"] = remaining[0]
                settings["group_metrics"] = existing_metrics
                rec["settings"] = settings
                if writer is None:
                    write_meta(db, "inventory", key, rec)
                else:
                    writer.put_meta("inventory", key, rec)
                return True, remaining
            if existing_groups and group not in existing_groups:
                return False, sorted(existing_groups)
        if writer is None:
            delete_meta(db, "inventory", key)
        else:
            writer.delete_meta("inventory", key)
        return True, []

    if isinstance(target, sqlite3.Connection):
        existed, remaining = _revoke(target, None)
    elif hasattr(target, "delete_meta"):
        existed, remaining = _revoke(target._db, target)
    elif hasattr(target, "write"):
        with target.write() as tx:
            existed, remaining = _revoke(tx._db, tx)
    else:
        raise TypeError("Expected ModeBState, ModeBTransaction, or sqlite3.Connection.")

    return {
        "revoked": existed,
        "provider": provider,
        "subscription_tag": tag,
        "quota_group": group,
        "remaining_passed_groups": remaining,
        "key": key,
        "maturity_after_rollback": "calibrated_advisory_or_warming_up",
    }


def evaluate_state_root_backtest(
    state_dir: str | Path,
    provider: str,
    tag: str,
    *,
    group: str | None = None,
    slot: str | None = None,
    days: int = 28,
    now: datetime | None = None,
) -> BacktestGateReport:
    """Strictly read-only causal backtest evaluation against a Mode B state root (zero SQLite writes)."""
    if not (7 <= days <= 28):
        raise ValueError("days must be between 7 and 28.")
    root = Path(state_dir).expanduser().absolute()
    ts = now if now is not None else datetime.now(UTC)
    now_us = utc_microseconds(ts)
    since_us = now_us - days * 86400 * US

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        pricing = Pricing.for_state_root(root, preferences=policy.pricing)
        hist = read_tag_history(db, provider, tag, now_us=now_us, days=days)
        units, gaps = iter_usage_evidence(
            db, pricing, policy=policy, providers=(provider,), since_us=since_us, until_us=now_us,
        )
        chosen_group, chosen_slot = _resolve_weekly_group_and_slot(
            hist, provider, group=group, slot=slot, units=units, catalog_path=snapshot.catalog_path,
        )
        op_intervals = _read_operation_intervals(
            db, policy, (provider,), since_us, now_us, catalog_path=snapshot.catalog_path,
        )
        return run_causal_backtest(
            hist, units, gaps,
            group=chosen_group,
            slot=chosen_slot,
            pricing=pricing,
            policy=policy,
            catalog_path=snapshot.catalog_path,
            now=ts,
            active_operations=op_intervals,
        )

    return inspect_policy_state(root, read)


def apply_state_root_backtest(
    state_dir: str | Path,
    provider: str,
    tag: str,
    *,
    group: str | None = None,
    slot: str | None = None,
    days: int = 28,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Evaluate read-only first; open writer and unlock `calibrated_active` ONLY if all gates pass."""
    root = Path(state_dir).expanduser().absolute()
    if not state_database_exists(root):
        raise StateError("State root does not exist. Initialize it with chancery serve first.")
    report = evaluate_state_root_backtest(
        root, provider, tag, group=group, slot=slot, days=days, now=now,
    )
    if not report.passed:
        return {
            "applied": False,
            "report": report.to_dict(),
        }
    ts_us = utc_microseconds(now if now is not None else datetime.now(UTC))
    with closing(open_state(root)) as state:
        receipt = apply_backtest_gate(state, provider, tag, report, now_us=ts_us)
    return {
        **receipt,
        "report": report.to_dict(),
    }


def rollback_state_root_backtest(
    state_dir: str | Path,
    provider: str,
    tag: str,
    *,
    group: str | None = None,
) -> dict[str, Any]:
    """One-click rollback on an existing Mode B state root (refuses to initialize nonexistent roots)."""
    root = Path(state_dir).expanduser().absolute()
    if not state_database_exists(root):
        raise StateError("State root does not exist. Initialize it with chancery serve first.")
    with closing(open_state(root)) as state:
        return revoke_backtest_gate(state, provider, tag, group=group)


def build_synthetic_10d_fixture(
    *,
    provider: str = "agy",
    tag: str = "agy-pro",
    group: str = "gemini",
    slot: str = "7d",
    model: str = "gemini-4-neon",
    effort: str = "high",
    task_tier: str = "t3",
    usd_per_1pp: Decimal = Decimal("0.50"),
    cost_pattern: Sequence[Decimal] | None = None,
    days: int = 10,
    include_foreign_tag: bool = True,
    include_5h_window: bool = True,
    include_surplus_day: bool = False,
) -> tuple[TagHistory, list[EvidenceUnit], datetime]:
    """Build a deterministic multi-day synthetic history + settled units for offline backtest validation."""
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    # 10-element physically grounded T3 gemini-4-neon pattern (~$0.387 base for 70k uncached + 180k cached + 10k out):
    # 9 typical tasks (0.78x..1.45x) + 1 heavy tail task (2.50x) -> ~90% OOS P90 coverage & ~18% P50 MRE.
    pattern = tuple(cost_pattern) if cost_pattern is not None else (
        Decimal("0.302"), Decimal("0.329"), Decimal("0.356"), Decimal("0.372"), Decimal("0.387"),
        Decimal("0.406"), Decimal("0.433"), Decimal("0.472"), Decimal("0.561"), Decimal("0.968"),
    )

    samples: list[TagSample] = []
    units: list[EvidenceUnit] = []
    uid = 1
    rem_7d = 100.0
    reset_at = base + timedelta(days=7)

    def _make_sample_at(ts_sample: datetime, rem_val: float, r7_dt: datetime) -> TagSample:
        wins: list[TagWindowPoint] = []
        if include_5h_window and provider in ("agy", "kimi"):
            wins.append(TagWindowPoint(
                group=group, slot="5h",
                remaining_percent=85.0,
                resets_at=int((ts_sample + timedelta(hours=3)).timestamp()),
                reset_state="scheduled",
            ))
        wins.append(TagWindowPoint(
            group=group, slot=slot,
            remaining_percent=round(rem_val, 4),
            resets_at=int(r7_dt.timestamp()),
            reset_state="scheduled",
        ))
        return TagSample(
            us=utc_microseconds(ts_sample),
            epoch=1,
            generation=1,
            complete_groups=(group,),
            windows=tuple(wins),
        )

    for day in range(days):
        t_day = base + timedelta(days=day)
        # Simulate weekly reset cleanly on day 7.
        if day == 7:
            rem_7d = 100.0
            reset_at = t_day + timedelta(days=7)

        # Anchor sample at start of day.
        samples.append(_make_sample_at(t_day, rem_7d, reset_at))
        if include_surplus_day and day >= 4:
            # Extra fresh sample 30m later so hysteresis sees >= 2 samples with >= 15m dwell -> behind/active!
            samples.append(_make_sample_at(t_day + timedelta(minutes=30), rem_7d, reset_at))

        # 4 settled tasks per day (40 total over 10d -> 12 warmup ops in days 0..2, 28 OOS ops in days 3..9).
        day_usd = Decimal(0)
        for k in range(4):
            idx = day * 4 + k
            cost = pattern[idx % len(pattern)]
            scale = float(cost / Decimal("0.387"))
            uncached = max(1_000, int(round(70_000 * scale)))
            cached = max(1_000, int(round(180_000 * scale)))
            out_tok = max(500, int(round(10_000 * scale)))
            in_tok = uncached + cached
            t_accept = t_day + timedelta(hours=2 * k + 1)
            t_settle = t_accept + timedelta(minutes=10)
            if include_surplus_day and day >= 4 and k == 0:
                # Place a fresh observation 2 minutes before task dispatch so pacing evaluates fresh surplus!
                t_pre = t_accept - timedelta(minutes=2)
                samples.append(_make_sample_at(t_pre, rem_7d, reset_at))
            units.append(EvidenceUnit(
                ledger_id=uid,
                provider=provider,
                subscription_tag=tag,
                tag_source="operation_stamp",
                task_id=f"syn-task-{uid}",
                operation_id=f"syn-op-{uid}",
                op_pk=uid,
                turn_id=f"syn-turn-{uid}",
                op_kind="dispatch",
                business_outcome="succeeded",
                terminal_kind="completed",
                is_active=False,
                route_id=None,
                task_tier=task_tier,
                model=model,
                raw_model=model,
                effort=effort,
                service_tier="standard",
                occurred_us=utc_microseconds(t_settle),
                accepted_us=utc_microseconds(t_accept),
                terminal_us=utc_microseconds(t_settle),
                elapsed_us=600 * US,
                uncached_input_tokens=uncached,
                cache_read_tokens=cached,
                cache_write_tokens=0,
                input_tokens=in_tok,
                output_tokens=out_tok,
                reasoning_tokens=max(0, out_tok // 5),
                total_tokens=in_tok + out_tok,
                long_context=False,
                counters_valid=True,
                state="settled",
                source_kind="synthetic_backtest",
                official_cost_usd=cost,
                effective_base_cost_usd=cost,
                effective_adjusted_cost_usd=cost,
                price_basis="official_frozen",
                unknown_limits=(),
                in_chancery_ledger=True,
                source_dedup_key=("synthetic_backtest", f"u-{uid}"),
            ))
            day_usd += cost
            uid += 1

        if include_foreign_tag:
            # Interleaved high-spend foreign subscription on same provider/day (must never contaminate target tag!).
            t_for = t_day + timedelta(hours=11)
            units.append(EvidenceUnit(
                ledger_id=uid,
                provider=provider,
                subscription_tag=f"{provider}-ultra-5x",
                tag_source="operation_stamp",
                task_id=f"syn-foreign-{uid}",
                operation_id=f"syn-foreign-op-{uid}",
                op_pk=uid,
                turn_id=f"syn-foreign-turn-{uid}",
                op_kind="dispatch",
                business_outcome="succeeded",
                terminal_kind="completed",
                is_active=False,
                route_id=None,
                task_tier=task_tier,
                model=model,
                raw_model=model,
                effort=effort,
                service_tier="standard",
                occurred_us=utc_microseconds(t_for + timedelta(minutes=5)),
                accepted_us=utc_microseconds(t_for),
                terminal_us=utc_microseconds(t_for + timedelta(minutes=5)),
                elapsed_us=300 * US,
                uncached_input_tokens=200_000,
                cache_read_tokens=400_000,
                cache_write_tokens=0,
                input_tokens=600_000,
                output_tokens=50_000,
                reasoning_tokens=10_000,
                total_tokens=650_000,
                long_context=False,
                counters_valid=True,
                state="settled",
                source_kind="synthetic_backtest",
                official_cost_usd=Decimal("45.00"),
                effective_base_cost_usd=Decimal("45.00"),
                effective_adjusted_cost_usd=Decimal("45.00"),
                price_basis="official_frozen",
                unknown_limits=(),
                in_chancery_ledger=True,
                source_dedup_key=("synthetic_backtest", f"u-{uid}"),
            ))
            uid += 1

        drop_pp = float(day_usd / usd_per_1pp)
        rem_7d = max(10.0, rem_7d - drop_pp)
        samples.append(_make_sample_at(t_day + timedelta(hours=10), rem_7d, reset_at))

    now = base + timedelta(days=days)
    history = TagHistory(provider=provider, tag=tag, latest=samples[-1], samples=tuple(samples))
    return history, units, now


def run_synthetic_backtest_suite() -> dict[str, Any]:
    """Run deterministic 10d passing & failing backtest verification suite offline."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    hist, units, now = build_synthetic_10d_fixture(include_surplus_day=True)
    pass_report = run_causal_backtest(
        hist, units, [], group="gemini", slot="7d", pricing=pricing, now=now,
    )

    # Short 5-day history must fail span_7d gate even though advisory (>= 3d) is met.
    short_hist, short_units, short_now = build_synthetic_10d_fixture(days=5)
    short_report = run_causal_backtest(
        short_hist, short_units, [], group="gemini", slot="7d", pricing=pricing, now=short_now,
    )

    # Wildly drifting costs fail P50 MRE (> 25%) and/or P90 coverage (< 85%).
    drift_pattern = (
        Decimal("0.40"), Decimal("0.50"), Decimal("2.40"), Decimal("0.35"), Decimal("3.10"),
        Decimal("0.45"), Decimal("2.90"), Decimal("0.30"), Decimal("3.50"), Decimal("4.20"),
    )
    drift_hist, drift_units, drift_now = build_synthetic_10d_fixture(cost_pattern=drift_pattern)
    drift_report = run_causal_backtest(
        drift_hist, drift_units, [], group="gemini", slot="7d", pricing=pricing, now=drift_now,
    )

    # Over-conservative P90 (> 95% coverage) is also rejected by the upper band.
    flat_hist, flat_units, flat_now = build_synthetic_10d_fixture(
        cost_pattern=(Decimal("0.30"),),
    )
    flat_report = run_causal_backtest(
        flat_hist, flat_units, [], group="gemini", slot="7d", pricing=pricing, now=flat_now,
    )

    checks = {
        "ten_day_clean_passes": pass_report.passed and pass_report.active_acceleration_steps > 0,
        "five_day_fails_span_7d": (not short_report.passed) and (not short_report.gates["span_7d"]),
        "drifting_costs_rejected": (not drift_report.passed) and (not drift_report.gates["p50_mre_bound"]),
        "over_conservative_p90_rejected": (not flat_report.passed) and (not flat_report.gates["p90_coverage_band"]),
    }
    return {
        "all_passed": all(checks.values()),
        "checks": checks,
        "reports": {
            "ten_day_clean": pass_report.to_dict(),
            "five_day_short": short_report.to_dict(),
            "drifting_costs": drift_report.to_dict(),
            "over_conservative_p90": flat_report.to_dict(),
        },
    }


def _format_human_report(report: BacktestGateReport) -> str:
    verdict = "PASS" if report.passed else "FAIL"
    cov = f"{report.p90_coverage * 100:.1f}%" if report.p90_coverage is not None else "-"
    mre = f"{report.p50_mre * 100:.1f}%" if report.p50_mre is not None else "-"
    lines = [
        f"[{verdict}] {report.provider}/{report.subscription_tag} ({report.quota_group}:{report.slot})",
        f"  span={report.window_days:.2f}d  oos={report.oos_count}  p90_coverage={cov}  p50_mre={mre}  "
        f"active_accel_steps={report.active_acceleration_steps}",
        f"  violations: capability={report.capability_violations} budget={report.budget_violations} "
        f"cross_tag={report.cross_tag_violations} effort_upgrade={report.effort_upgrade_violations}",
    ]
    if report.failed_reasons:
        lines.append(f"  failed_gates: {', '.join(report.failed_reasons)}")
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m tools.route_advisor.backtest_gate",
        description="Run Wave 3I 7-day causal backtest gate or one-click rollback for calibrated_active pacing.",
    )
    parser.add_argument("--synthetic-suite", action="store_true", help="run offline deterministic 10d suite and exit")
    parser.add_argument("--state-dir", help="path to Mode B state root")
    parser.add_argument("--provider", choices=tuple(NATIVE_SOURCES), help="native subscription provider")
    parser.add_argument("--tag", help="subscription_tag to evaluate, unlock, or roll back")
    parser.add_argument("--group", help="optional quota group (e.g. gemini, claude_gpt, or default)")
    parser.add_argument("--slot", help="optional weekly slot override (default: inferred 10080m slot)")
    parser.add_argument("--days", type=int, default=28, help="history lookback days (7..28)")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--apply", action="store_true", help="unlock calibrated_active if all 7d backtest gates pass")
    mode.add_argument("--rollback", action="store_true", help="one-click rollback: delete probe/qebt-* key")
    parser.add_argument("--include-records", action="store_true", help="include per-operation OOS trace in JSON output")
    parser.add_argument("--json", action="store_true", help="emit JSON output")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.synthetic_suite:
        result = run_synthetic_backtest_suite()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["all_passed"] else 1

    if not args.state_dir or not args.provider or not args.tag:
        parser.error("--state-dir, --provider, and --tag are required unless --synthetic-suite is set.")

    try:
        if args.rollback:
            res = rollback_state_root_backtest(args.state_dir, args.provider, args.tag, group=args.group)
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                state_msg = "revoked" if res["revoked"] else "no_certificate_present"
                print(f"[ROLLBACK:{state_msg}] {res['provider']}/{res['subscription_tag']} key={res['key']}")
            return 0

        if args.apply:
            res = apply_state_root_backtest(
                args.state_dir, args.provider, args.tag,
                group=args.group, slot=args.slot, days=args.days,
            )
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                tag_label = f"{args.provider}/{args.tag}"
                if res.get("applied"):
                    print(f"[UNLOCKED] {tag_label} groups={res.get('passed_groups')} key={res.get('key')}")
                else:
                    reasons = ", ".join(res.get("report", {}).get("failed_reasons") or ())
                    print(f"[REJECTED] {tag_label} failed_gates={reasons}")
            return 0 if res.get("applied") else 1

        report = evaluate_state_root_backtest(
            args.state_dir, args.provider, args.tag,
            group=args.group, slot=args.slot, days=args.days,
        )
        if args.json:
            print(json.dumps(report.to_dict(include_records=args.include_records), ensure_ascii=False, indent=2))
        else:
            print(_format_human_report(report))
        return 0 if report.passed else 1
    except (StateError, ToolError, ValueError, OSError, sqlite3.Error) as exc:
        if args.json:
            err = {"error": type(exc).__name__, "message": str(exc)}
            print(json.dumps(err, ensure_ascii=False, indent=2))
        else:
            print(f"[ERROR] {type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
