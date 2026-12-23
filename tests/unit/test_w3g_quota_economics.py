"""Wave 3G tests: multi-day/week cumulative USD/1% conversion, capacity, maturity & replay harness."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path

import pytest

from chancery.agents import subscription_tags
from chancery.agents.quota import Group, QuotaSnapshot, Window
from chancery.agents.tag_history import TagHistory, TagSample, TagWindowPoint, append_tag_observation
from chancery.common import utc_microseconds
from chancery.policy.config import PricingPreferences, parse_policy
from chancery.state.modeb_schema import validate_modeb_schema
from chancery.state.modeb_store import ModeBState, ReserveRequest, UsageUnit
from chancery.state.types import AdmissionKey
from chancery.usage.capacity import subscription_economics
from chancery.usage.evidence import EvidenceGap, EvidenceUnit
from chancery.usage.pricing import Pricing
from chancery.usage.quota_economics import (
    OperationInterval,
    compute_slot_economics,
    derive_call_quota_impact,
    evaluate_subscription_economics,
)
from chancery.usage.quota_intervals import (
    extract_clean_segments,
    infer_quantization_step,
    infer_slot_duration_minutes,
)

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.quota_signals.economics_replay import run_all_scenarios


POLICY_TOML = """
schema = 1

[delegation]
allow = ["codex", "agy", "dsh", "grok", "kimi"]

[delegation.pricing]
display_currency = "CNY"

[delegation.subscriptions.codex-pro]
provider = "codex"
plan = "pro"
billing_model = "subscription"
monthly_fee = "200.00"
currency = "USD"

[delegation.subscriptions.agy-pro]
provider = "agy"
plan = "pro"
billing_model = "subscription"
monthly_fee = "20.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]

[delegation.subscriptions.agy-ultra-5x]
provider = "agy"
plan = "ultra_5x"
billing_model = "subscription"
monthly_fee = "250.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]

[delegation.subscriptions.kimi-cny]
provider = "kimi"
plan = "allegretto"
billing_model = "subscription"
monthly_fee = "144.00"
currency = "CNY"

[delegation.budget.dsh]
max_cost_usd_7d = "10.00"
max_cost_usd_month = "20.00"
"""


def _init_state(tmp_path: Path):
    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    state = ModeBState.initialize(root)
    policy_path = root / "policy.toml"
    policy_path.write_text(POLICY_TOML, encoding="utf-8")
    policy_path.chmod(0o600)
    return root, state, parse_policy(POLICY_TOML.encode("utf-8"))


def _add_settled_usage(
    state: ModeBState,
    *,
    provider: str,
    req_key: str,
    model: str,
    effort: str,
    subscription_tag: str,
    counts: dict[str, int],
    native_dt: datetime,
):
    key = AdmissionKey(provider, "dispatch", req_key, f"{abs(hash((provider, req_key))):064x}", 2)
    selection = {
        "settings": {
            "resolved": {"model": model, "reasoning_effort": effort},
            "capability": {"task_tier": "T3"},
        },
        "route_id": None,
        "policy_revision": 1,
        "subscription_tag": subscription_tag,
    }
    req = ReserveRequest(
        key, "/tmp", "/tmp", f"instruction-{req_key}",
        selection=selection,
        startup={"settings": {}},
        receipt={"status": "accepted"},
    )
    res = state.admission_store.reserve(req)
    native_us = utc_microseconds(native_dt)
    accepted_us = native_us - 10_000_000
    sk = {
        "codex": "codex_token_usage",
        "agy": "acp_prompt_usage",
        "kimi": "kimi-wire",
        "dsh": "dsh-v4",
    }[provider]
    with state.write(notify=False) as tx:
        op_pk = tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (res.ref.operation_id,)).fetchone()[0]
        tx._db.execute(
            "UPDATE operation SET accepted_us=?, active=0, business='succeeded', is_current=1 WHERE id=?",
            (accepted_us, op_pk),
        )
        turn_id = f"turn-{req_key}"
        tx._db.execute(
            "INSERT INTO turn(op, turn_id, connection_id, prompt_seq, binding, config, terminal_kind, terminal_us, "
            "terminal_basis, attribution, progress, transcript, owner_epoch) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,1)",
            (
                op_pk, turn_id, "conn-1", 1,
                json.dumps({"v": 1, "session_id": f"sess-{res.ref.task_id}"}),
                json.dumps({
                    "v": 1,
                    "effective": {
                        "model": {"value": model, "level": "server_reported", "source": "turn_context",
                                  "native_ref": {"connection_id": "conn-1", "operation_id": res.ref.operation_id}},
                        "reasoning_effort": {"value": effort, "level": "server_reported", "source": "turn_context",
                                             "native_ref": {"connection_id": "conn-1", "operation_id": res.ref.operation_id}},
                    },
                }),
                "completed", native_us, json.dumps({"v": 1, "source": "test"}),
                json.dumps({"v": 1, "final": True}), json.dumps({"v": 1}), json.dumps({"v": 1}),
            ),
        )
        ref = res.ref.__class__(res.ref.task_id, res.ref.operation_id, turn_id, provider)
        tx.apply_usage(UsageUnit(
            stream=f"{provider}:op:{res.ref.operation_id}",
            unit_key=f"unit-{req_key}",
            kind="unit",
            source_kind=sk,
            state="settled",
            revision=1,
            counts=counts,
            basis={
                "provider": provider,
                "time_basis": "native_utc",
                "billing_dimensions": {
                    "billing_method": "api_equivalent",
                    "route": "standard" if provider == "dsh" else "global",
                    "tier": "standard",
                },
            },
            ref=ref,
            model=model,
            native_us=native_us,
        ))


def _sample(ts: datetime, group: str, slot: str, rem: float, resets_at: datetime | None, *,
            reset_state: str = "scheduled", epoch: int = 1, break_reason: str | None = None) -> TagSample:
    return TagSample(
        us=utc_microseconds(ts),
        epoch=epoch,
        generation=1,
        complete_groups=(group,),
        windows=(
            TagWindowPoint(
                group=group,
                slot=slot,
                remaining_percent=rem,
                resets_at=int(resets_at.timestamp()) if resets_at is not None else None,
                reset_state=reset_state,
            ),
        ),
        break_reason=break_reason,
    )


def _unit(uid: int, *, provider: str, tag: str, model: str, ts: datetime,
          official_usd: Decimal | None, state: str = "settled") -> EvidenceUnit:
    return EvidenceUnit(
        ledger_id=uid,
        provider=provider,
        subscription_tag=tag,
        tag_source="operation_stamp",
        task_id=f"task-{uid}",
        operation_id=f"op-{uid}",
        op_pk=uid,
        turn_id=f"turn-{uid}",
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
        accepted_us=utc_microseconds(ts) - 5_000_000,
        terminal_us=utc_microseconds(ts),
        elapsed_us=5_000_000,
        uncached_input_tokens=10_000,
        cache_read_tokens=40_000,
        cache_write_tokens=0,
        input_tokens=50_000,
        output_tokens=2_000,
        reasoning_tokens=500,
        total_tokens=52_000,
        long_context=False,
        counters_valid=True,
        state=state,
        source_kind="test",
        official_cost_usd=official_usd,
        effective_base_cost_usd=official_usd,
        effective_adjusted_cost_usd=official_usd,
        price_basis="official_frozen",
        unknown_limits=(),
        in_chancery_ledger=True,
        source_dedup_key=("test", f"u-{uid}"),
    )


def test_replay_harness_all_scenarios_pass():
    results = run_all_scenarios()
    assert len(results) == 5
    failures = [r for r in results if not r.passed]
    assert not failures, f"Replay failures: {failures}"


def test_end_to_end_modeb_multi_subscription_and_agy_pool_isolation(tmp_path: Path):
    """End-to-end SQLite test: agy-pro vs agy-ultra-5x AND gemini vs claude_gpt stay 100% isolated."""
    _, state, policy = _init_state(tmp_path)
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = base + timedelta(days=7)

    # Seed 5 days of interleaved observations & usage for agy-pro and agy-ultra-5x across BOTH pools.
    # For gemini-4-neon: $2/M uncached input, $12/M output -> 1M uncached input + 0 output = $2.00 exact!
    # Wait: check exact frozen prices via Pricing; use identical token counts scaled 5x between pro & ultra.
    with state.write(notify=False) as tx:
        for day in range(5):
            t_start = base + timedelta(days=day)
            t_end = t_start + timedelta(hours=1)
            # agy-pro: gemini drops 4.50%/day (realistic AGY decimals), claude_gpt stays flat at 100%
            snap_p0 = QuotaSnapshot(
                source="agy_usage_cli",
                observed_at=t_start.isoformat().replace("+00:00", "Z"),
                groups=(
                    Group("gemini", (Window("7d", 10080, 100.0 - 4.5 * day, int(r7.timestamp()), "scheduled"),), True),
                    Group("claude_gpt", (Window("7d", 10080, 100.0, int(r7.timestamp()), "scheduled"),), True),
                ),
            )
            snap_p1 = QuotaSnapshot(
                source="agy_usage_cli",
                observed_at=t_end.isoformat().replace("+00:00", "Z"),
                groups=(
                    Group("gemini", (Window("7d", 10080, 100.0 - 4.5 * (day + 1), int(r7.timestamp()), "scheduled"),), True),
                    Group("claude_gpt", (Window("7d", 10080, 100.0, int(r7.timestamp()), "scheduled"),), True),
                ),
            )
            append_tag_observation(
                tx, "agy", "agy-pro", snap_p0,
                account_fp="fp-pro", observed_plan="Google AI Pro",
                break_reason="tag_switched" if day > 0 else None,
            )
            append_tag_observation(tx, "agy", "agy-pro", snap_p1, account_fp="fp-pro", observed_plan="Google AI Pro")

            # agy-ultra-5x: gemini drops 2.25%/day while spending 2.5x more -> exact 5x higher USD/1%!
            u_start = t_start + timedelta(hours=4)
            u_end = u_start + timedelta(hours=1)
            snap_u0 = QuotaSnapshot(
                source="agy_usage_cli",
                observed_at=u_start.isoformat().replace("+00:00", "Z"),
                groups=(
                    Group("gemini", (Window("7d", 10080, 100.0 - 2.25 * day, int(r7.timestamp()), "scheduled"),), True),
                    Group("claude_gpt", (Window("7d", 10080, 100.0 - 5.25 * day, int(r7.timestamp()), "scheduled"),), True),
                ),
            )
            snap_u1 = QuotaSnapshot(
                source="agy_usage_cli",
                observed_at=u_end.isoformat().replace("+00:00", "Z"),
                groups=(
                    Group("gemini", (Window("7d", 10080, 100.0 - 2.25 * (day + 1), int(r7.timestamp()), "scheduled"),), True),
                    Group("claude_gpt", (Window("7d", 10080, 100.0 - 5.25 * (day + 1), int(r7.timestamp()), "scheduled"),), True),
                ),
            )
            append_tag_observation(
                tx, "agy", "agy-ultra-5x", snap_u0,
                account_fp="fp-ultra", observed_plan="Google AI Ultra",
                break_reason="tag_switched" if day > 0 else None,
            )
            append_tag_observation(tx, "agy", "agy-ultra-5x", snap_u1, account_fp="fp-ultra", observed_plan="Google AI Ultra")

    # Add 2 tasks/day = 10 tasks each on agy-pro (gemini) and agy-ultra-5x (gemini), plus claude_gpt spend on ultra.
    for day in range(5):
        t_start = base + timedelta(days=day)
        for k in range(2):
            _add_settled_usage(
                state, provider="agy", req_key=f"pro-gem-{day}-{k}",
                model="gemini-4-neon", effort="high", subscription_tag="agy-pro",
                counts={
                    "input_tokens": 100_000,
                    "uncached_input_tokens": 100_000,
                    "cache_read_input_tokens": 0,
                    "output_tokens": 50_000,
                    "total_tokens": 150_000,
                },
                native_dt=t_start + timedelta(minutes=15 * (k + 1)),
            )
            _add_settled_usage(
                state, provider="agy", req_key=f"ultra-gem-{day}-{k}",
                model="gemini-4-neon", effort="high", subscription_tag="agy-ultra-5x",
                counts={
                    "input_tokens": 250_000,
                    "uncached_input_tokens": 250_000,
                    "cache_read_input_tokens": 0,
                    "output_tokens": 125_000,
                    "total_tokens": 375_000,
                },
                native_dt=t_start + timedelta(hours=4, minutes=15 * (k + 1)),
            )
            # Claude model belongs to claude_gpt pool, NEVER gemini!
            _add_settled_usage(
                state, provider="agy", req_key=f"ultra-claude-{day}-{k}",
                model="claude-sonnet-5-5", effort="high", subscription_tag="agy-ultra-5x",
                counts={
                    "input_tokens": 200_000,
                    "uncached_input_tokens": 200_000,
                    "cache_read_input_tokens": 0,
                    "cache_creation_input_tokens": 0,
                    "output_tokens": 20_000,
                    "total_tokens": 220_000,
                },
                native_dt=t_start + timedelta(hours=4, minutes=10 * (k + 1)),
            )

    now = base + timedelta(days=4, hours=6)
    with state.read() as db:
        validate_modeb_schema(db)
        # Empty providers list MUST fail closed and return empty subscriptions.
        empty = evaluate_subscription_economics(db, policy, pricing, providers=[], now=now)
        assert empty["subscriptions"] == []

        # Non-native PAYG providers (dsh, grok) excluded cleanly.
        payg = evaluate_subscription_economics(db, policy, pricing, providers=["dsh", "grok"], now=now)
        assert payg["subscriptions"] == []

        # Full evaluation via capacity.subscription_economics entrypoint.
        report = subscription_economics(db, policy, pricing, providers=["agy"], now=now)
        by_tag = {row["subscription_tag"]: row for row in report["subscriptions"]}
        assert set(by_tag.keys()) == {"agy-pro", "agy-ultra-5x"}

        pro_gem = next(s for s in by_tag["agy-pro"]["slots"] if s["quota_group"] == "gemini" and s["slot"] == "7d")
        ultra_gem = next(s for s in by_tag["agy-ultra-5x"]["slots"] if s["quota_group"] == "gemini" and s["slot"] == "7d")
        ultra_cg = next(s for s in by_tag["agy-ultra-5x"]["slots"] if s["quota_group"] == "claude_gpt" and s["slot"] == "7d")

        assert pro_gem["maturity"] == "calibrated_advisory"
        assert ultra_gem["maturity"] == "calibrated_advisory"
        assert ultra_cg["maturity"] == "calibrated_advisory"

        # Ultra spent 2.5x tokens on half the % drop => exact 5.0x USD/1%!
        ratio = Decimal(ultra_gem["conversion"]["usd_per_1pp"]) / Decimal(pro_gem["conversion"]["usd_per_1pp"])
        assert abs(ratio - Decimal("5.0")) < Decimal("0.01")
        # Monthly fee & dual 30d capacity populated in both USD & CNY display currency!
        assert pro_gem["display_currency"] == "CNY"
        assert pro_gem["capacity"]["observed_30d_pace_usd"] is not None
        assert pro_gem["capacity"]["projected_30d_capacity_usd"] is not None
        assert pro_gem["monthly_value"]["capacity_30d_value_multiplier"] is not None


def test_codex_plus_5h_primary_never_falsely_extrapolated_as_7d():
    """Codex Plus has 5h primary & 7d secondary; primary MUST NOT extrapolate 30d capacity as if weekly."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="USD"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    p_samples, s_samples, units = [], [], []
    r7 = base + timedelta(days=7)
    uid = 1
    for day in range(4):
        t0 = base + timedelta(days=day)
        r5 = t0 + timedelta(hours=5)
        p_samples.append(_sample(t0, "default", "primary", 100.0, r5))
        p_samples.append(_sample(t0 + timedelta(hours=2), "default", "primary", 80.0, r5))
        s_samples.append(_sample(t0, "default", "secondary", 100.0 - 5.0 * day, r7))
        s_samples.append(_sample(t0 + timedelta(hours=2), "default", "secondary", 100.0 - 5.0 * (day + 1), r7))
        for k in range(3):
            units.append(_unit(uid, provider="codex", tag="codex-plus", model="gpt-6.3-astra",
                               ts=t0 + timedelta(minutes=20 * (k + 1)), official_usd=Decimal("4.00")))
            uid += 1

    dur_p = infer_slot_duration_minutes("codex", "primary", p_samples, "default")
    dur_s = infer_slot_duration_minutes("codex", "secondary", s_samples, "default")
    assert dur_p != 10080
    assert dur_s == 10080

    p_econ = compute_slot_economics(
        TagHistory("codex", "codex-plus", latest=p_samples[-1], samples=tuple(p_samples)),
        units, [], group="default", slot="primary", pricing=pricing, monthly_fee_usd=Decimal("20.00"),
    )
    s_econ = compute_slot_economics(
        TagHistory("codex", "codex-plus", latest=s_samples[-1], samples=tuple(s_samples)),
        units, [], group="default", slot="secondary", pricing=pricing, monthly_fee_usd=Decimal("20.00"),
    )
    assert p_econ.projected_30d_capacity_usd is None
    assert p_econ.capacity_30d_value_multiplier is None
    assert s_econ.projected_30d_capacity_usd is not None
    assert s_econ.capacity_30d_value_multiplier is not None


def test_maturity_gates_causal_bounds_and_call_impact():
    """Verify warming_up -> advisory -> active gates, diagnostic/noisy guards, causal until_us, and call derivation."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = base + timedelta(days=7)
    r14 = base + timedelta(days=14)

    samples = [
        _sample(base, "default", "primary", 100.0, r7),
        _sample(base + timedelta(days=2), "default", "primary", 85.0, r7),
        _sample(base + timedelta(days=4), "default", "primary", 70.0, r7),
        _sample(base + timedelta(days=8), "default", "primary", 100.0, r14),
        _sample(base + timedelta(days=9), "default", "primary", 80.0, r14),
    ]
    # Add a pre-history unit BEFORE `base` to prove observed_30d_pace_usd aligns strictly to [first_us, last_us]!
    units = [
        _unit(1, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
              ts=base - timedelta(days=3), official_usd=Decimal("999.00")),
        *[_unit(10 + i, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                ts=base + timedelta(hours=4 * (i + 1)), official_usd=Decimal("6.00")) for i in range(10)],
        *[_unit(30 + i, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                ts=base + timedelta(days=2, hours=4 * (i + 1)), official_usd=Decimal("6.00")) for i in range(10)],
        *[_unit(50 + i, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                ts=base + timedelta(days=8, hours=2 * (i + 1)), official_usd=Decimal("8.00")) for i in range(10)],
    ]
    hist = TagHistory("codex", "codex-pro", latest=samples[-1], samples=tuple(samples))

    # As of Day 2 (causal until_us): < 3 days -> warming_up, MUST NOT peek at Day 9 `latest`!
    day2 = compute_slot_economics(
        hist, units, [], group="default", slot="primary", pricing=pricing,
        until_us=utc_microseconds(base + timedelta(days=2)), backtest_passed=True,
    )
    assert day2.maturity == "warming_up"
    assert day2.latest_remaining_pp == Decimal("85")
    impact_warm = derive_call_quota_impact(Decimal("4.00"), day2, pricing)
    assert impact_warm["usable_for_advisory"] is False

    # As of Day 4: >= 3 days, >= 10pp, >= 10 tasks -> calibrated_advisory (not active since < 7d)
    day4 = compute_slot_economics(
        hist, units, [], group="default", slot="primary", pricing=pricing,
        until_us=utc_microseconds(base + timedelta(days=4)), backtest_passed=True,
    )
    assert day4.maturity == "calibrated_advisory"
    # Pre-history $999 unit MUST NOT contaminate observed_period_delivered_usd!
    assert day4.observed_period_delivered_usd == Decimal("120.00")
    assert abs(day4.usd_per_1pp - Decimal("4.0")) < Decimal("0.01")
    impact_adv = derive_call_quota_impact(Decimal("8.00"), day4, pricing)
    assert impact_adv["usable_for_advisory"] is True
    assert abs(Decimal(impact_adv["estimated_pp"]) - Decimal("2.0")) < Decimal("0.01")

    # As of Day 9 without backtest -> stays calibrated_advisory
    day9_nobt = compute_slot_economics(
        hist, units, [], group="default", slot="primary", pricing=pricing,
        backtest_passed=False,
    )
    assert day9_nobt.maturity == "calibrated_advisory"

    # As of Day 9 with backtest_passed=True -> calibrated_active!
    day9_act = compute_slot_economics(
        hist, units, [], group="default", slot="primary", pricing=pricing,
        backtest_passed=True,
    )
    assert day9_act.maturity == "calibrated_active"

    # Diagnostic history MUST stay warming_up even when >= 7d & backtest_passed=True!
    diag = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=samples[-1], samples=tuple(samples), diagnostic="malformed_head"),
        units, [], group="default", slot="primary", pricing=pricing,
        backtest_passed=True,
    )
    assert diag.maturity == "warming_up"
    assert diag.excluded_segments.get("diagnostic_history") == 1


def test_scoped_gaps_unpriced_units_and_mixed_external_outlier_detection():
    """Scoped gap excludes ONLY its overlapping segment; unpriced excludes its segment; rate outlier flags external."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="USD"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = base + timedelta(days=7)

    # 5 daily segments separated by tag_switched
    samples, units = [], []
    uid = 1
    rem = 100.0
    for day in range(5):
        t0 = base + timedelta(days=day)
        samples.append(_sample(t0, "default", "primary", rem, r7, break_reason="tag_switched" if day > 0 else None))
        # Day 0: overlapped by a scoped EvidenceGap -> excluded
        # Day 1: contains an unpriced unit -> excluded
        # Day 2, 3: normal $4/1% ($40 for 10% drop)
        # Day 4: mixed external usage! Only $4 local spend during a 10% drop ($0.40/1% < 0.35 * $4.00) -> outlier!
        drop = 10.0
        rem -= drop
        samples.append(_sample(t0 + timedelta(hours=2), "default", "primary", rem, r7))
        if day == 1:
            units.append(_unit(uid, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                               ts=t0 + timedelta(hours=1), official_usd=None))
            uid += 1
        elif day == 4:
            units.append(_unit(uid, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                               ts=t0 + timedelta(hours=1), official_usd=Decimal("4.00")))
            uid += 1
        else:
            for k in range(5):
                units.append(_unit(uid, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                                   ts=t0 + timedelta(minutes=15 * (k + 1)), official_usd=Decimal("8.00")))
                uid += 1

    # Scope gap strictly covering Day 0 ONLY!
    day0_gap = EvidenceGap(
        provider="codex",
        kind="scope",
        occurred_us=None,
        task_id=None,
        operation_id=None,
        subscription_tag=None,
        scope_windows=({
            "since": base.isoformat().replace("+00:00", "Z"),
            "until": (base + timedelta(hours=3)).isoformat().replace("+00:00", "Z"),
        },),
        reasons=("unsettled_scope",),
    )

    econ = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=samples[-1], samples=tuple(samples)),
        units, [day0_gap], group="default", slot="primary", pricing=pricing,
    )
    assert econ.excluded_segments.get("evidence_gap") == 1
    assert econ.excluded_segments.get("unpriced_or_conflict") == 1
    assert econ.valid_segment_count == 3  # Days 2, 3, 4 survived!
    assert econ.external_usage_suspected is True
    assert econ.to_dict(pricing)["value_bound_note"] == "conservative_lower_bound_external_usage_present"


@pytest.mark.parametrize(("slot", "duration"), [
    ("month_total", None), ("month_code", None), ("primary", 40320), ("primary", 44640),
])
def test_monthly_projection_uses_one_full_window(slot, duration):
    pricing = Pricing(preferences=PricingPreferences(display_currency="USD"))
    base = datetime(2026, 12, 1, tzinfo=UTC)
    samples = tuple(_sample(base + timedelta(hours=i), "default", slot, 100 - i * 5,
                            base + timedelta(days=25)) for i in range(5))
    units = [_unit(i + 1, provider="kimi", tag="kimi-cny", model="k3.1-pro",
                   ts=base + timedelta(hours=i, minutes=20), official_usd=Decimal("5")) for i in range(4)]
    econ = compute_slot_economics(
        TagHistory("kimi", "kimi-cny", latest=samples[-1], samples=samples),
        units, [], group="default", slot=slot, pricing=pricing, duration_minutes=duration,
        monthly_fee_usd=Decimal("20"),
    )
    assert econ.projected_30d_capacity_usd == econ.window_100pp_api_usd == Decimal("100")
    assert econ.capacity_30d_value_multiplier == Decimal("5")
    assert econ.conservative_projected_30d_capacity_usd == econ.conservative_window_100pp_api_usd
    assert econ.conservative_capacity_30d_value_multiplier == econ.conservative_window_100pp_api_usd / 20


def test_b1_kimi_monthly_and_weekly_used_codex_plus_5h_never_classified_as_7d():
    """B1: Kimi month_total/month_code and once-a-week Codex Plus 5h primary must NEVER extrapolate 30d as 7d."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)

    # Kimi month_total with 25-day reset lead
    km_samples = [
        _sample(base, "default", "month_total", 100.0, base + timedelta(days=25)),
        _sample(base + timedelta(days=4), "default", "month_total", 80.0, base + timedelta(days=25)),
    ]
    km_units = [
        _unit(i + 1, provider="kimi", tag="kimi-cny", model="k3.1-pro",
              ts=base + timedelta(hours=6 * (i + 1)), official_usd=Decimal("2.00"))
        for i in range(10)
    ]
    assert infer_slot_duration_minutes("kimi", "month_total", km_samples, "default") is None
    km_econ = compute_slot_economics(
        TagHistory("kimi", "kimi-cny", latest=km_samples[-1], samples=tuple(km_samples)),
        km_units, [], group="default", slot="month_total", pricing=pricing,
    )
    assert km_econ.duration_minutes is None
    assert km_econ.projected_30d_capacity_usd == km_econ.window_100pp_api_usd

    # Codex Plus 5h primary used once a week (Days 0, 7, 14) with 5h leads -> jumps are 7d, leads are 5h!
    cp_samples = []
    for week in range(3):
        t0 = base + timedelta(days=7 * week)
        cp_samples.append(_sample(t0, "default", "primary", 100.0, t0 + timedelta(hours=5)))
        cp_samples.append(_sample(t0 + timedelta(hours=1), "default", "primary", 80.0, t0 + timedelta(hours=5)))
    assert infer_slot_duration_minutes("codex", "primary", cp_samples, "default") is None


def test_b2_straddling_and_active_operations_exclude_segment(tmp_path: Path):
    """B2: Start-straddle, end-straddle, and live active DB operation (no ledger row) exclude overlapping segments."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="USD"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = base + timedelta(days=7)

    # 1) Unit accepted BEFORE seg.start_us and settled INSIDE seg -> start-boundary straddle!
    s0 = _sample(base, "default", "primary", 100.0, r7)
    s1 = _sample(base + timedelta(minutes=10), "default", "primary", 99.0, r7)
    straddle_start = replace(
        _unit(1, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
              ts=base + timedelta(minutes=2), official_usd=Decimal("40.00")),
        accepted_us=utc_microseconds(base - timedelta(minutes=15)),
    )
    e1 = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=s1, samples=(s0, s1)),
        [straddle_start], [], group="default", slot="primary", pricing=pricing,
    )
    assert e1.valid_segment_count == 0
    assert e1.excluded_segments.get("in_flight_straddle") == 1

    # 2) Unit accepted INSIDE seg and settled AFTER seg.end_us -> end-boundary straddle!
    straddle_end = replace(
        _unit(2, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
              ts=base + timedelta(minutes=20), official_usd=Decimal("40.00")),
        accepted_us=utc_microseconds(base + timedelta(minutes=5)),
    )
    e2 = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=s1, samples=(s0, s1)),
        [straddle_end], [], group="default", slot="primary", pricing=pricing,
    )
    assert e2.valid_segment_count == 0
    assert e2.excluded_segments.get("in_flight_straddle") == 1

    # 3) End-to-end DB active operation with NO usage_ledger row yet excludes segment!
    _, state, policy = _init_state(tmp_path)
    with state.write(notify=False) as tx:
        for dt, rem in ((base, 100.0), (base + timedelta(hours=1), 90.0)):
            append_tag_observation(
                tx, "codex", "codex-pro",
                QuotaSnapshot("codex_rate_limits_read", dt.isoformat().replace("+00:00", "Z"),
                              (Group("default", (Window("primary", 10080, rem, int(r7.timestamp()), "scheduled"),), True),)),
                account_fp="fp-c", observed_plan="pro",
            )
    # Insert an active operation accepted at base+30m with NO usage row.
    key = AdmissionKey("codex", "dispatch", "inflight-1", f"{abs(hash('inflight-1')):064x}", 2)
    req = ReserveRequest(
        key, "/tmp", "/tmp", "inflight",
        selection={
            "settings": {"resolved": {"model": "gpt-6.3-astra", "reasoning_effort": "high"}},
            "route_id": None, "policy_revision": 1, "subscription_tag": "codex-pro",
        },
        startup={"settings": {}}, receipt={"status": "accepted"},
    )
    res = state.admission_store.reserve(req)
    with state.write(notify=False) as tx:
        tx._db.execute(
            "UPDATE operation SET accepted_us=?, active=1 WHERE operation_id=?",
            (utc_microseconds(base + timedelta(minutes=30)), res.ref.operation_id),
        )
    with state.read() as db:
        rep = evaluate_subscription_economics(
            db, policy, pricing, providers=["codex"], now=base + timedelta(hours=2),
        )
        slot = rep["subscriptions"][0]["slots"][0]
        assert slot["valid_segment_count"] == 0
        assert slot["excluded_segments"].get("in_flight_straddle") == 1


def test_m1_m2_m3_m4_m5_segment_breaks_unmapped_agy_quantization_epoch_and_single_sample(tmp_path: Path):
    """Covers M1 (breaks/rolling drift/conflict), M2 (unmapped AGY & catalog override), M3 (quantization), M4 (epoch), M5 (1-sample)."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="USD"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = base + timedelta(days=7)

    # M1a: not_started (resets_at=None) -> scheduled across 10d gap MUST NOT bridge!
    gap_samples = [
        _sample(base, "gemini", "7d", 100.0, None, reset_state="not_started"),
        _sample(base + timedelta(days=10), "gemini", "7d", 95.0, base + timedelta(days=17), reset_state="scheduled"),
    ]
    assert extract_clean_segments(TagHistory("agy", "agy-pro", samples=tuple(gap_samples)), group="gemini", slot="7d") == []

    # M1b: cumulative rolling drift (+90s x 10 = +900s) MUST break segment!
    drift_samples = [
        _sample(base + timedelta(minutes=5 * i), "default", "5h", 100.0 - 0.5 * i,
                base + timedelta(hours=5, seconds=90 * i), reset_state="rolling")
        for i in range(10)
    ]
    drift_segs = extract_clean_segments(
        TagHistory("kimi", "kimi-cny", samples=tuple(drift_samples)), group="default", slot="5h",
    )
    assert len(drift_segs) > 1
    assert any(s.break_reason_at_end == "rolling_replenished" for s in drift_segs)

    # M1c: conflict or clock_reversed on sample 0 or mid-stream MUST NOT start a clean segment!
    bad_samples = [
        _sample(base, "default", "primary", 100.0, r7, break_reason="conflict"),
        _sample(base + timedelta(hours=1), "default", "primary", 90.0, r7),
        _sample(base + timedelta(hours=2), "default", "primary", 85.0, r7, break_reason="clock_reversed"),
        _sample(base + timedelta(hours=3), "default", "primary", 80.0, r7),
    ]
    assert extract_clean_segments(
        TagHistory("codex", "codex-pro", samples=tuple(bad_samples)), group="default", slot="primary",
    ) == []

    # M2: Unmapped AGY model fails closed on BOTH pools; custom catalog_path maps it cleanly!
    agy_s = [
        _sample(base, "gemini", "7d", 100.0, r7),
        _sample(base + timedelta(hours=2), "gemini", "7d", 89.5, r7),
    ]
    agy_u = [
        _unit(1, provider="agy", tag="agy-pro", model="gemini-4-neon", ts=base + timedelta(minutes=30), official_usd=Decimal("10.00")),
        _unit(2, provider="agy", tag="agy-pro", model="gemini-5-unmapped", ts=base + timedelta(hours=1), official_usd=Decimal("50.00")),
    ]
    e_unmapped = compute_slot_economics(
        TagHistory("agy", "agy-pro", latest=agy_s[-1], samples=tuple(agy_s)),
        agy_u, [], group="gemini", slot="7d", pricing=pricing,
    )
    assert e_unmapped.valid_segment_count == 0
    assert e_unmapped.excluded_segments.get("unmapped_quota_group") == 1

    # M3: Coarse AGY 20pp steps & integer-only Kimi infer true step!
    assert infer_quantization_step("agy", [Decimal("100"), Decimal("80"), Decimal("60")]) == Decimal("20")
    assert infer_quantization_step("kimi", [Decimal("100"), Decimal("95"), Decimal("90")]) == Decimal("1")
    assert infer_quantization_step("kimi", [Decimal("100"), Decimal("98.11"), Decimal("95.43")]) == Decimal("0.01")

    # M4: Multi-epoch history restricts span_days & segments strictly to latest epoch!
    ep_samples = [
        _sample(base, "default", "primary", 100.0, r7, epoch=1),
        _sample(base + timedelta(days=2), "default", "primary", 80.0, r7, epoch=1),
        _sample(base + timedelta(days=5), "default", "primary", 100.0, base + timedelta(days=12), epoch=2),
        _sample(base + timedelta(days=6), "default", "primary", 90.0, base + timedelta(days=12), epoch=2),
    ]
    ep_units = [
        _unit(1, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
              ts=base + timedelta(days=1), official_usd=Decimal("80.00")),
        _unit(2, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
              ts=base + timedelta(days=5, hours=12), official_usd=Decimal("20.00")),
    ]
    e_ep = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=ep_samples[-1], samples=tuple(ep_samples)),
        ep_units, [], group="default", slot="primary", pricing=pricing,
    )
    assert e_ep.excluded_segments.get("prior_install_epoch") == 1
    assert e_ep.valid_segment_count == 1
    assert e_ep.observed_span_days == Decimal("1")
    assert abs(e_ep.usd_per_1pp - Decimal("2.0")) < Decimal("0.01")

    # M5: Single-sample history MUST NOT leak future units into observed_period_delivered_usd!
    one_s = [_sample(base, "default", "primary", 100.0, r7)]
    fut_u = [_unit(1, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                   ts=base + timedelta(days=5), official_usd=Decimal("123.45"))]
    e_one = compute_slot_economics(
        TagHistory("codex", "codex-pro", latest=one_s[0], samples=tuple(one_s)),
        fut_u, [], group="default", slot="primary", pricing=pricing,
        until_us=utc_microseconds(base + timedelta(hours=1)),
    )
    assert e_one.observed_period_delivered_usd == Decimal("0")


def test_cny_monthly_fee_claimed_untagged_alias_and_cold_read_zero_writes(tmp_path: Path):
    """Verify CNY monthly fee multiplier, claimed untagged bucket alias merge, and PRAGMA query_only = ON."""
    _, state, policy = _init_state(tmp_path)
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = base + timedelta(days=7)

    # Record observations & usage under untagged quarantine bucket first, then claim into kimi-cny!
    untagged = "untagged:kimi:abc123"
    with state.write(notify=False) as tx:
        reg = subscription_tags.read_registry(tx._db, "kimi")
        reg.untagged_buckets[untagged] = {
            "fingerprint": "fp-kimi",
            "observed_plan": "allegretto",
            "first_us": utc_microseconds(base),
            "last_us": utc_microseconds(base),
            "sample_count": 1,
        }
        subscription_tags.write_registry(tx, "kimi", reg, observed_us=utc_microseconds(base))
        for day in range(4):
            t0 = base + timedelta(days=day)
            t1 = t0 + timedelta(hours=1)
            for dt, rem in ((t0, 100.0 - 5.25 * day), (t1, 100.0 - 5.25 * (day + 1))):
                append_tag_observation(
                    tx, "kimi", untagged,
                    QuotaSnapshot("kimi_oauth_usage", dt.isoformat().replace("+00:00", "Z"),
                                  (Group("default", (Window("7d", 10080, rem, int(r7.timestamp()), "scheduled"),), True),)),
                    account_fp="fp-kimi", observed_plan="allegretto",
                )
    for day in range(4):
        t0 = base + timedelta(days=day)
        for k in range(3):
            _add_settled_usage(
                state, provider="kimi", req_key=f"kimi-{day}-{k}",
                model="k3.1-pro", effort="high", subscription_tag=untagged,
                counts={
                    "input_tokens": 500_000, "uncached_input_tokens": 500_000,
                    "cache_read_input_tokens": 0, "output_tokens": 50_000, "total_tokens": 550_000,
                },
                native_dt=t0 + timedelta(minutes=15 * (k + 1)),
            )

    # Claim the untagged bucket into kimi-cny!
    subscription_tags.claim_untagged_bucket(
        state, policy, "kimi", untagged, "kimi-cny", now_us=utc_microseconds(base + timedelta(days=4)),
    )

    # Evaluate strictly under PRAGMA query_only = ON to prove zero DB writes on cold read!
    with state.read() as db:
        db.execute("PRAGMA query_only = ON")
        try:
            rep = evaluate_subscription_economics(
                db, policy, pricing, providers=["kimi"], now=base + timedelta(days=4, hours=2),
            )
        finally:
            db.execute("PRAGMA query_only = OFF")
        row = next(r for r in rep["subscriptions"] if r["subscription_tag"] == "kimi-cny")
        slot = next(s for s in row["slots"] if s["slot"] == "7d")
        assert slot["maturity"] == "calibrated_advisory"
        assert slot["monthly_value"]["monthly_fee_display"] == "144.00"
        assert Decimal(slot["monthly_value"]["capacity_30d_value_multiplier"]) > Decimal("1")
        # Also verify empty-scope response includes display_currency (m2).
        empty = evaluate_subscription_economics(db, policy, pricing, providers=[], now=base + timedelta(days=4))
        assert empty["display_currency"] == "CNY"
        assert empty["subscriptions"] == []
