"""Offline simulation and replay harness for Wave 3G multi-day/week cumulative quota economics.

Validates:
  1. Multi-subscription switching (agy-pro vs agy-ultra-5x interleaved same-day runs) -> zero contamination.
  2. Multi-segment integer quantization error bands (1pp Codex readings across 10 segments).
  3. Cross-reset continuity (7d & 5h resets never corrupt cumulative delta).
  4. Pure external usage & mixed external usage -> conservative lower bound & honest flagging.
  5. Rolling 5h window replenishment (Kimi rolling window recovery breaks segment cleanly).
  6. Multi-model mixed runs with varying cache hit rates -> official USD anchor stays invariant.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from chancery.agents.quota_signals import US
from chancery.agents.tag_history import TagHistory, TagSample, TagWindowPoint
from chancery.common import utc_microseconds
from chancery.policy.config import PricingPreferences
from chancery.usage.evidence import EvidenceUnit
from chancery.usage.pricing import Pricing
from chancery.usage.quota_economics import SlotEconomics, compute_slot_economics


@dataclass(frozen=True)
class ReplayScenarioResult:
    name: str
    passed: bool
    details: dict


def _make_sample(
    ts: datetime,
    *,
    group: str,
    slot: str,
    remaining_percent: float,
    resets_at: datetime | None,
    reset_state: str = "scheduled",
    epoch: int = 1,
    generation: int = 1,
    break_reason: str | None = None,
) -> TagSample:
    return TagSample(
        us=utc_microseconds(ts),
        epoch=epoch,
        generation=generation,
        complete_groups=(group,),
        windows=(
            TagWindowPoint(
                group=group,
                slot=slot,
                remaining_percent=remaining_percent,
                resets_at=int(resets_at.timestamp()) if resets_at is not None else None,
                reset_state=reset_state,
            ),
        ),
        break_reason=break_reason,
    )


def _make_unit(
    ledger_id: int,
    *,
    provider: str,
    tag: str,
    model: str,
    ts: datetime,
    official_usd: Decimal,
    total_tokens: int = 100_000,
) -> EvidenceUnit:
    return EvidenceUnit(
        ledger_id=ledger_id,
        provider=provider,
        subscription_tag=tag,
        tag_source="operation_stamp",
        task_id=f"task-{ledger_id}",
        operation_id=f"op-{ledger_id}",
        op_pk=ledger_id,
        turn_id=f"turn-{ledger_id}",
        op_kind="dispatch",
        business_outcome="succeeded",
        terminal_kind="completed",
        is_active=False,
        route_id=None,
        task_tier="T3",
        model=model,
        raw_model=model,
        effort="high",
        service_tier="standard",
        occurred_us=utc_microseconds(ts),
        accepted_us=utc_microseconds(ts) - 10_000_000,
        terminal_us=utc_microseconds(ts),
        elapsed_us=10_000_000,
        uncached_input_tokens=20_000,
        cache_read_tokens=75_000,
        cache_write_tokens=0,
        input_tokens=95_000,
        output_tokens=5_000,
        reasoning_tokens=1_000,
        total_tokens=total_tokens,
        long_context=False,
        counters_valid=True,
        state="settled",
        source_kind="replay",
        official_cost_usd=official_usd,
        effective_base_cost_usd=official_usd,
        effective_adjusted_cost_usd=official_usd,
        price_basis="official_frozen",
        unknown_limits=(),
        in_chancery_ledger=True,
        source_dedup_key=("replay", f"u-{ledger_id}"),
    )


def run_all_scenarios() -> list[ReplayScenarioResult]:
    """Execute the full deterministic Wave 3G simulation matrix."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    results: list[ReplayScenarioResult] = []

    # Scenario 1: Multi-subscription interleaved switching (agy-pro $1/1% vs agy-ultra-5x $5/1% over 4 days).
    pro_samples, ultra_samples, units = [], [], []
    r7 = base + timedelta(days=7)
    uid = 1
    pro_rem = 100.0
    ultra_rem = 100.0
    for day in range(5):
        t_day = base + timedelta(days=day)
        # Morning on agy-pro: 3 tasks spending $2 each = $6 -> 6% drop ($1/1%)
        pro_samples.append(_make_sample(t_day, group="gemini", slot="7d", remaining_percent=pro_rem, resets_at=r7,
                                        break_reason="tag_switched" if day > 0 else None))
        for k in range(3):
            units.append(_make_unit(uid, provider="agy", tag="agy-pro", model="gemini-4-neon",
                                    ts=t_day + timedelta(minutes=15 * (k + 1)), official_usd=Decimal("2.00")))
            uid += 1
        pro_rem -= 6.0
        pro_samples.append(_make_sample(t_day + timedelta(hours=1), group="gemini", slot="7d", remaining_percent=pro_rem, resets_at=r7))

        # Afternoon on agy-ultra-5x: 3 tasks spending $10 each = $30 -> 6% drop ($5/1%)
        ultra_samples.append(_make_sample(t_day + timedelta(hours=4), group="gemini", slot="7d", remaining_percent=ultra_rem, resets_at=r7,
                                          break_reason="tag_switched" if day > 0 else None))
        for k in range(3):
            units.append(_make_unit(uid, provider="agy", tag="agy-ultra-5x", model="gemini-4-neon",
                                    ts=t_day + timedelta(hours=4, minutes=15 * (k + 1)), official_usd=Decimal("10.00")))
            uid += 1
        ultra_rem -= 6.0
        ultra_samples.append(_make_sample(t_day + timedelta(hours=5), group="gemini", slot="7d", remaining_percent=ultra_rem, resets_at=r7))

    pro_econ = compute_slot_economics(
        TagHistory("agy", "agy-pro", latest=pro_samples[-1], samples=tuple(pro_samples)),
        units, [], group="gemini", slot="7d", pricing=pricing, monthly_fee_usd=Decimal("20.00"),
    )
    ultra_econ = compute_slot_economics(
        TagHistory("agy", "agy-ultra-5x", latest=ultra_samples[-1], samples=tuple(ultra_samples)),
        units, [], group="gemini", slot="7d", pricing=pricing, monthly_fee_usd=Decimal("250.00"),
    )
    ok_1 = (
        pro_econ.maturity == "calibrated_advisory"
        and ultra_econ.maturity == "calibrated_advisory"
        and abs(pro_econ.usd_per_1pp - Decimal("1.0")) < Decimal("0.01")
        and abs(ultra_econ.usd_per_1pp - Decimal("5.0")) < Decimal("0.01")
    )
    results.append(ReplayScenarioResult("multi_subscription_switching", ok_1, {
        "pro_usd_per_1pp": str(pro_econ.usd_per_1pp),
        "ultra_usd_per_1pp": str(ultra_econ.usd_per_1pp),
    }))

    # Scenario 2: Codex integer 1pp quantization across 8 days + cross-reset continuity.
    codex_samples, codex_units = [], []
    true_rate = Decimal("4.00")  # $4 per 1% ($400 / 7d window)
    for week in range(2):
        w_start = base + timedelta(days=7 * week)
        w_reset = w_start + timedelta(days=7)
        true_rem = Decimal("100")
        codex_samples.append(_make_sample(w_start, group="default", slot="primary",
                                          remaining_percent=float(int(true_rem)), resets_at=w_reset))
        for step in range(6):
            t_step = w_start + timedelta(days=step, hours=12)
            # Spend $11 across 2 tasks per day (not integer multiple of $4 -> tests floor quantization smoothing!)
            for j in range(2):
                codex_units.append(_make_unit(uid, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                                              ts=t_step + timedelta(minutes=10 * (j + 1)), official_usd=Decimal("5.50")))
                uid += 1
            true_rem -= Decimal("11.00") / true_rate
            quantized = float(int(true_rem))  # integer truncation
            codex_samples.append(_make_sample(t_step + timedelta(hours=1), group="default", slot="primary",
                                              remaining_percent=quantized, resets_at=w_reset))
    codex_econ = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=codex_samples[-1], samples=tuple(codex_samples)),
        codex_units, [], group="default", slot="primary", pricing=pricing,
        monthly_fee_usd=Decimal("200.00"), backtest_passed=True,
    )
    ok_2 = (
        codex_econ.maturity == "calibrated_active"
        and codex_econ.valid_segment_count == 2  # exactly 2 clean weekly segments across the reset!
        and codex_econ.conservative_usd_per_1pp <= true_rate <= codex_econ.upper_usd_per_1pp
        and abs(codex_econ.usd_per_1pp - true_rate) < Decimal("0.20")
    )
    results.append(ReplayScenarioResult("quantization_and_cross_reset", ok_2, {
        "maturity": codex_econ.maturity,
        "segments": codex_econ.valid_segment_count,
        "usd_per_1pp": str(codex_econ.usd_per_1pp),
        "conservative": str(codex_econ.conservative_usd_per_1pp),
        "upper": str(codex_econ.upper_usd_per_1pp),
    }))

    # Scenario 3: Pure external usage segment + mixed external usage conservative flagging.
    ext_samples = [
        _make_sample(base, group="default", slot="primary", remaining_percent=100.0, resets_at=r7),
        # Pure external drop of 20% with zero local spend (followed by break/reset or another segment).
        _make_sample(base + timedelta(hours=12), group="default", slot="primary", remaining_percent=80.0, resets_at=r7),
        _make_sample(base + timedelta(days=1), group="default", slot="primary", remaining_percent=80.0, resets_at=r7, break_reason="gap"),
        _make_sample(base + timedelta(days=4), group="default", slot="primary", remaining_percent=65.0, resets_at=r7),
    ]
    ext_units = [
        _make_unit(uid + i, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                   ts=base + timedelta(days=1, hours=2 * (i + 1)), official_usd=Decimal("6.00"))
        for i in range(10)
    ]
    uid += 10
    ext_econ = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=ext_samples[-1], samples=tuple(ext_samples)),
        ext_units, [], group="default", slot="primary", pricing=pricing,
    )
    ok_3 = (
        ext_econ.external_usage_suspected is True
        and ext_econ.external_only_drop_pp == Decimal("20")
        and ext_econ.valid_segment_count == 1
        and abs(ext_econ.usd_per_1pp - Decimal("4.0")) < Decimal("0.01")
    )
    results.append(ReplayScenarioResult("external_usage_flagging", ok_3, {
        "external_suspected": ext_econ.external_usage_suspected,
        "external_only_drop_pp": str(ext_econ.external_only_drop_pp),
        "usd_per_1pp": str(ext_econ.usd_per_1pp),
    }))

    # Scenario 4: Rolling 5h window replenishment (Kimi) breaks cleanly.
    kimi_samples = [
        _make_sample(base, group="default", slot="5h", remaining_percent=100.0,
                     resets_at=base + timedelta(hours=5), reset_state="rolling"),
        _make_sample(base + timedelta(hours=1), group="default", slot="5h", remaining_percent=85.0,
                     resets_at=base + timedelta(hours=5), reset_state="rolling"),
        # Rolling window recovers back to 95% -> MUST split segment!
        _make_sample(base + timedelta(hours=4), group="default", slot="5h", remaining_percent=95.0,
                     resets_at=base + timedelta(hours=8), reset_state="rolling"),
        _make_sample(base + timedelta(hours=5), group="default", slot="5h", remaining_percent=80.0,
                     resets_at=base + timedelta(hours=8), reset_state="rolling"),
    ]
    kimi_units = [
        _make_unit(uid, provider="kimi", tag="kimi-default", model="k3.1-pro",
                   ts=base + timedelta(minutes=30), official_usd=Decimal("3.00")),
        _make_unit(uid + 1, provider="kimi", tag="kimi-default", model="k3.1-pro",
                   ts=base + timedelta(hours=4, minutes=30), official_usd=Decimal("3.00")),
    ]
    uid += 2
    kimi_econ = compute_slot_economics(
        TagHistory("kimi", "kimi-default", latest=kimi_samples[-1], samples=tuple(kimi_samples)),
        kimi_units, [], group="default", slot="5h", pricing=pricing,
    )
    ok_4 = (
        kimi_econ.valid_segment_count == 2
        and kimi_econ.cumulative_delta_pp == Decimal("30")
        and abs(kimi_econ.usd_per_1pp - Decimal("0.2")) < Decimal("0.001")
    )
    results.append(ReplayScenarioResult("rolling_replenishment", ok_4, {
        "segments": kimi_econ.valid_segment_count,
        "cumulative_delta_pp": str(kimi_econ.cumulative_delta_pp),
        "usd_per_1pp": str(kimi_econ.usd_per_1pp),
    }))

    # Scenario 5: Multi-model mixed run (high-cache Astra + low-cache Sol) — USD anchor stays invariant!
    mix_samples = [
        _make_sample(base, group="default", slot="primary", remaining_percent=100.0, resets_at=r7),
        _make_sample(base + timedelta(days=4), group="default", slot="primary", remaining_percent=80.0, resets_at=r7),
    ]
    mix_units = [
        # 5 cheap Sol tasks (high tokens, low USD: $4 each = $20 total)
        *[_make_unit(uid + i, provider="codex", tag="codex-pro", model="gpt-6.2-sol",
                     ts=base + timedelta(hours=6 * (i + 1)), official_usd=Decimal("4.00"), total_tokens=2_000_000)
          for i in range(5)],
        # 5 heavy Astra tasks (low tokens, high USD: $12 each = $60 total) -> Total $80 / 20% = $4/1% exact!
        *[_make_unit(uid + 5 + i, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                     ts=base + timedelta(days=2, hours=6 * (i + 1)), official_usd=Decimal("12.00"), total_tokens=200_000)
          for i in range(5)],
    ]
    mix_econ = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=mix_samples[-1], samples=tuple(mix_samples)),
        mix_units, [], group="default", slot="primary", pricing=pricing,
    )
    ok_5 = (
        mix_econ.maturity == "calibrated_advisory"
        and abs(mix_econ.usd_per_1pp - Decimal("4.0")) < Decimal("0.001")
    )
    results.append(ReplayScenarioResult("multi_model_usd_anchor_invariance", ok_5, {
        "usd_per_1pp": str(mix_econ.usd_per_1pp),
        "maturity": mix_econ.maturity,
    }))

    return results
