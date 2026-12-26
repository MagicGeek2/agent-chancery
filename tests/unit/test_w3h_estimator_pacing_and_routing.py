"""Wave 3H tests: Empirical Bayes estimator, transactional soft reservations, 7d pacing, PAYG spillover & auto routing."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from chancery.agents.quota import Group, QuotaSnapshot, Window
from chancery.agents.tag_history import TagHistory, TagSample, TagWindowPoint, append_tag_observation
from chancery.common import ToolError, utc_microseconds
from chancery.policy.capabilities import RouteCandidate, SelectionRequest
from chancery.policy.config import PricingPreferences, parse_policy
from chancery.policy.pacing import (
    HYSTERESIS_DWELL_SECONDS,
    advance_hysteresis,
    evaluate_tag_pacing,
    rank_candidates_with_pacing,
)
from chancery.state.maintenance import reconcile_quota_journals
from chancery.state.modeb_schema import validate_modeb_schema
from chancery.state.modeb_store import ModeBState, ReserveRequest, UsageUnit
from chancery.state.types import AdmissionKey
from chancery.usage.economics_cli import (
    evaluate_pacing_and_ranking,
    qebt_key,
    read_backtest_passed_tags,
    run_economics_cli,
    run_estimate_cli,
    run_pacing_cli,
)
from chancery.usage.estimator import EstimatorCorpus, PRIOR_WEIGHT, context_band
from chancery.usage.evidence import EvidenceUnit
from chancery.usage.pricing import Pricing
from chancery.usage.quota_economics import compute_slot_economics
from chancery.usage.reservations import (
    QEJOURNAL_MAX_BYTES,
    QuotaJournal,
    compute_daily_cut_readonly,
    compute_local_day_bounds,
    ensure_daily_cut,
    mark_unresolved_exposure,
    qejournal_key,
    read_journal,
    release_soft_hold,
    reserve_soft_hold,
    summarize_exposure,
)


POLICY_TOML = """
schema = 1

[defaults.codex]
model = "gpt-6.3-astra"
effort = "high"

[defaults.agy]
model = "gemini-4-neon"
effort = "high"

[defaults.dsh]
model = "deepseek-v4-pro"
effort = "high"

[defaults.grok]
model = "grok-4.6"
effort = "high"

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

[delegation.budget.dsh]
max_cost_usd_7d = "10.00"
max_cost_usd_month = "20.00"

[delegation.budget.grok]
max_cost_usd_7d = "10.00"
max_cost_usd_month = "20.00"

[[capabilities.tiers]]
id = "t2"
qualified = [
  { model = "gpt-6.3-astra" },
  { model = "gemini-4-neon" },
  { model = "deepseek-v4-pro" },
  { model = "grok-4.6" },
]

[[capabilities.tiers]]
id = "t4"
qualified = [
  { model = "gpt-6.3-astra" },
  { model = "gemini-4-neon" },
]
"""


def _init_state(tmp_path: Path, toml_text: str = POLICY_TOML):
    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    state = ModeBState.initialize(root)
    policy_path = root / "policy.toml"
    policy_path.write_text(toml_text, encoding="utf-8")
    policy_path.chmod(0o600)
    return root, state, parse_policy(toml_text.encode("utf-8"))


def _make_unit(
    uid: int,
    *,
    provider: str,
    tag: str,
    model: str,
    effort: str,
    tier: str,
    usd: Decimal,
    tokens: int = 100_000,
    input_tokens: int = 90_000,
    op_kind: str = "dispatch",
    is_active: bool = False,
    ts: datetime | None = None,
) -> EvidenceUnit:
    dt = ts or datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    return EvidenceUnit(
        ledger_id=uid,
        provider=provider,
        subscription_tag=tag,
        tag_source="operation_stamp",
        task_id=f"task-{uid}",
        operation_id=f"op-{uid}",
        op_pk=uid,
        turn_id=f"turn-{uid}",
        op_kind=op_kind,
        business_outcome="succeeded",
        terminal_kind=None if is_active else "completed",
        is_active=is_active,
        route_id=None,
        task_tier=tier,
        model=model,
        raw_model=model,
        effort=effort,
        service_tier="standard",
        occurred_us=utc_microseconds(dt),
        accepted_us=utc_microseconds(dt) - 5_000_000,
        terminal_us=None if is_active else utc_microseconds(dt),
        elapsed_us=None if is_active else 5_000_000,
        uncached_input_tokens=input_tokens // 4,
        cache_read_tokens=input_tokens - (input_tokens // 4),
        cache_write_tokens=0,
        input_tokens=input_tokens,
        output_tokens=tokens - input_tokens,
        reasoning_tokens=1_000,
        total_tokens=tokens,
        long_context=False,
        counters_valid=True,
        state="settled",
        source_kind="test",
        official_cost_usd=usd,
        effective_base_cost_usd=usd,
        effective_adjusted_cost_usd=usd,
        price_basis="official_frozen",
        unknown_limits=(),
        in_chancery_ledger=True,
        source_dedup_key=("test", f"u-{uid}"),
    )


def test_empirical_bayes_smoothing_censoring_and_quota_impact():
    """Verify w(n)=n/(n+8) continuous hierarchical smoothing, censoring exclusion, and pause/cash checks."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    assert context_band(None) == "unknown"
    assert context_band(50_000) == "compact"
    assert context_band(150_000) == "standard"
    assert context_band(300_000) == "large"

    # Empty corpus -> prior_only with non-zero frozen-priced USD & CNY
    empty_corpus = EstimatorCorpus([])
    prior_est = empty_corpus.estimate(
        provider="codex", subscription_tag="codex-pro",
        model="gpt-6.3-astra", effort="high", task_tier="T3",
    )
    assert prior_est.basis == "prior_only"
    assert prior_est.sample_count == 0
    assert prior_est.p50_usd > Decimal(0)
    assert prior_est.p90_usd >= prior_est.p50_usd
    assert Decimal(prior_est.to_dict(pricing)["cost_display"]["p50"]) > prior_est.p50_usd

    # Populate 8 settled samples ($2.00 each) + 2 active (censored!) operations -> censored must NOT pull USD down!
    units = [
        _make_unit(i + 1, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                   effort="high", tier="T3", usd=Decimal("2.00"), tokens=200_000, input_tokens=150_000)
        for i in range(8)
    ] + [
        _make_unit(100 + i, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                   effort="high", tier="T3", usd=Decimal("0.01"), tokens=100, is_active=True)
        for i in range(2)
    ]
    corpus = EstimatorCorpus(units)

    # Calibrated 7d SlotEconomics: $4.00 / 1%
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = base + timedelta(days=7)
    hist = TagHistory(
        "codex", "codex-pro",
        latest=TagSample(utc_microseconds(base + timedelta(days=4)), 1, 1, ("default",),
                         (TagWindowPoint("default", "primary", 80.0, int(r7.timestamp()), "scheduled"),)),
        samples=(
            TagSample(utc_microseconds(base), 1, 1, ("default",),
                      (TagWindowPoint("default", "primary", 100.0, int(r7.timestamp()), "scheduled"),)),
            TagSample(utc_microseconds(base + timedelta(days=4)), 1, 1, ("default",),
                      (TagWindowPoint("default", "primary", 80.0, int(r7.timestamp()), "scheduled"),)),
        ),
    )
    econ_units = [
        _make_unit(200 + i, provider="codex", tag="codex-pro", model="gpt-6.3-astra",
                   effort="high", tier="T3", usd=Decimal("8.00"),
                   ts=base + timedelta(hours=6 * (i + 1)))
        for i in range(10)
    ]
    slot_7d = compute_slot_economics(
        hist, econ_units, [], group="default", slot="primary", pricing=pricing,
    )
    assert slot_7d.maturity == "calibrated_advisory"

    est = corpus.estimate(
        provider="codex", subscription_tag="codex-pro",
        model="gpt-6.3-astra", effort="high", task_tier="T3",
        estimated_context_tokens=150_000,
        slot_7d=slot_7d, remaining_7d_pp=5.2, pause_remaining_percent=5.0,
    )
    assert est.basis == "empirical_bayes"
    assert est.sample_count == 8
    assert est.censored_task_count == 2
    assert abs(est.effective_weight - float(Decimal(8) / (Decimal(8) + PRIOR_WEIGHT))) < 1e-4
    # Exact non-compounded EB weight check: w(8) = 0.50 -> p50_usd MUST equal 0.5 * $2.00 + 0.5 * prior_p50!
    prior_std = empty_corpus.estimate(
        provider="codex", subscription_tag="codex-pro",
        model="gpt-6.3-astra", effort="high", task_tier="T3",
        estimated_context_tokens=150_000,
    )
    expected_p50 = Decimal("0.5") * Decimal("2.00") + Decimal("0.5") * prior_std.p50_usd
    assert abs(est.p50_usd - expected_p50) < Decimal("0.0001")
    # Strict per-subscription_tag isolation: brand-new tag MUST NOT inherit codex-pro's samples or censored counts!
    isolated_est = corpus.estimate(
        provider="codex", subscription_tag="codex-other-tag",
        model="gpt-6.3-astra", effort="high", task_tier="T3",
        estimated_context_tokens=150_000,
    )
    assert isolated_est.basis == "prior_only"
    assert isolated_est.sample_count == 0
    assert isolated_est.effective_weight == 0.0
    assert isolated_est.censored_task_count == 0
    assert isolated_est.p50_usd == prior_std.p50_usd
    # Post-task remaining dips below 5% pause line -> touches_pause_line = True!
    assert est.estimated_7d_pp is not None and est.conservative_7d_pp is not None
    assert est.touches_pause_line is True

    # PAYG cash budget check: remaining $1.00 < P90 -> exceeds_cash_budget = True!
    payg_est = corpus.estimate(
        provider="dsh", subscription_tag="dsh-default",
        model="deepseek-v4-pro", effort="high", task_tier="T3",
        remaining_cash_7d_usd=Decimal("0.01"), remaining_cash_month_usd=Decimal("10.00"),
    )
    assert payg_est.exceeds_cash_budget is True


def test_transactional_soft_reservations_dst_daily_cut_and_maintenance(tmp_path: Path):
    """Verify 32 KiB journal, replay idempotency, send_unknown retention, overflow lock, DST daily cut & cold-read."""
    _, state, _ = _init_state(tmp_path)
    base = datetime(2026, 3, 8, 10, 0, tzinfo=UTC)  # US spring-forward DST day (23h local day in America/New_York!)
    now_us = utc_microseconds(base)

    # 1) DST-safe local day bounds: America/New_York on 2026-03-08 is strictly 23 hours = 82,800s!
    local_date, tz_name, day_start_us, day_end_us = compute_local_day_bounds(
        now_us, tz_name="America/New_York", resets_at=int((base + timedelta(days=5)).timestamp()),
    )
    assert local_date == "2026-03-08"
    assert tz_name == "America/New_York"
    assert (day_end_us - day_start_us) == 23 * 3600 * 1_000_000

    # Reset clamping before local midnight
    early_reset = int((base + timedelta(hours=2)).timestamp())
    _, _, _, clamped_end = compute_local_day_bounds(now_us, tz_name="America/New_York", resets_at=early_reset)
    assert clamped_end == early_reset * 1_000_000

    # 2) Cold-read daily cut is strictly read-only (PRAGMA query_only = ON)
    with state.read() as db:
        db.execute("PRAGMA query_only = ON")
        try:
            cut_ro = compute_daily_cut_readonly(
                "default", remaining_7d_pp=75.0, resets_at=int((base + timedelta(days=5)).timestamp()),
                now_us=now_us, tz_name="Asia/Shanghai",
            )
            assert cut_ro.safe_budget_pp > 0
            assert read_journal(db, "codex", "codex-pro").daily_cuts == {}
        finally:
            db.execute("PRAGMA query_only = OFF")

    # 3) Write-path frozen daily cut: evening clock progress & normal spend MUST NOT crush safe_budget_pp to 0!
    morning = datetime(2026, 3, 9, 1, 0, tzinfo=UTC)  # 09:00 Asia/Shanghai
    evening = datetime(2026, 3, 9, 14, 0, tzinfo=UTC)  # 22:00 Asia/Shanghai (2h before local midnight)
    morning_us = utc_microseconds(morning)
    evening_us = utc_microseconds(evening)
    r7 = int((morning + timedelta(days=6)).timestamp())
    with state.write(notify=False) as tx:
        cut1 = ensure_daily_cut(
            tx, "codex", "codex-pro", group="default",
            remaining_7d_pp=100.0, resets_at=r7, now_us=morning_us, tz_name="Asia/Shanghai",
        )
        # Normal 5% burn by 22:00 evening MUST preserve cut1.safe_budget_pp (no evening shrinkage!)
        cut_eve = ensure_daily_cut(
            tx, "codex", "codex-pro", group="default",
            remaining_7d_pp=95.0, resets_at=r7, now_us=evening_us, tz_name="Asia/Shanghai",
        )
        assert abs(cut_eve.safe_budget_pp - cut1.safe_budget_pp) < 1e-6
        assert cut_eve.anchor_remaining_7d_pp == 100.0
        burned = cut_eve.anchor_remaining_7d_pp - 95.0
        assert burned <= cut_eve.safe_budget_pp  # 5% burn is safely within ~9.9% daily cut!
        # Even if remaining_7d jumps up artificially mid-day, safe_budget_pp MUST NOT increase!
        cut_up = ensure_daily_cut(
            tx, "codex", "codex-pro", group="default",
            remaining_7d_pp=100.0, resets_at=r7, now_us=evening_us + 60_000_000, tz_name="Asia/Shanghai",
        )
        assert cut_up.safe_budget_pp <= cut1.safe_budget_pp

    # 3b) Hysteresis persistence via quota_cache._persist_pacing_state across spaced observations!
    from chancery.agents.quota import Group, QuotaSnapshot, Window
    from chancery.agents.quota_cache import _persist_pacing_state

    with state.write(notify=False) as tx:
        # First observation at t0: remaining 85%, elapsed 50% -> dev = -35pp (behind pending #1)
        obs1_s = int(base.timestamp())
        resets_h = obs1_s + int(3.5 * 86400)  # 50% elapsed of 7d
        snap1 = QuotaSnapshot(
            source="codex_rate_limits_read", observed_at=base.isoformat().replace("+00:00", "Z"),
            groups=(Group("default", (Window("primary", 10080, 85.0, resets_h, "scheduled"),), True),),
        )
        _persist_pacing_state(tx, "codex", "codex-hyst", snap1, policy=None, obs_us=obs1_s * 1_000_000)
        # Second observation 16m later (past 15m dwell!) -> transitions & persists state='behind'!
        obs2_dt = base + timedelta(minutes=16)
        obs2_s = int(obs2_dt.timestamp())
        snap2 = QuotaSnapshot(
            source="codex_rate_limits_read", observed_at=obs2_dt.isoformat().replace("+00:00", "Z"),
            groups=(Group("default", (Window("primary", 10080, 85.0, resets_h, "scheduled"),), True),),
        )
        _persist_pacing_state(tx, "codex", "codex-hyst", snap2, policy=None, obs_us=obs2_s * 1_000_000)
    with state.read() as db:
        j_hyst = read_journal(db, "codex", "codex-hyst")
        assert j_hyst.hysteresis["default"].state == "behind"

    # 4) Replay-idempotent soft holds, send_unknown -> unresolved_exposure retention, and verified release!
    with state.write(notify=False) as tx:
        j1, created1 = reserve_soft_hold(
            tx, "codex", "codex-pro", "op-1", op_pk=1, request_key="rk-1",
            group="default", usd=Decimal("4.00"), pp_5h=Decimal("2.0"), pp_7d=Decimal("1.0"), now_us=now_us,
        )
        j2, created2 = reserve_soft_hold(
            tx, "codex", "codex-pro", "op-1", op_pk=1, request_key="rk-1",
            group="default", usd=Decimal("4.00"), pp_5h=Decimal("2.0"), pp_7d=Decimal("1.0"), now_us=now_us + 1000,
        )
        assert created1 is True and created2 is False
        assert summarize_exposure(j2, group="default", now_us=now_us).total_7d_pp == Decimal("1.0")

        # Move op-1 to unresolved_exposure on send_unknown
        assert mark_unresolved_exposure(tx, "codex", "codex-pro", "op-1", now_us=now_us + 2000) is True
        j_unk = read_journal(tx._db, "codex", "codex-pro")
        # Even 10 hours later (past TTL!), unresolved_exposure MUST NOT silently expire!
        exp_late = summarize_exposure(j_unk, group="default", now_us=now_us + 10 * 3600 * 1_000_000)
        assert exp_late.unresolved_count == 1
        assert exp_late.total_7d_pp == Decimal("1.0")

        # Unverified release MUST NOT drop unresolved_exposure
        assert release_soft_hold(tx, "codex", "codex-pro", "op-1", verified_settled=False, now_us=now_us + 3000) is False
        # Verified settlement DOES release unresolved_exposure cleanly
        assert release_soft_hold(tx, "codex", "codex-pro", "op-1", verified_settled=True, now_us=now_us + 4000) is True
        assert summarize_exposure(read_journal(tx._db, "codex", "codex-pro"), group="default").total_7d_pp == Decimal("0")

    # 5) Overflow lock persistence when exceeding max holds + long request_key trimming <= 32 KiB
    #    AND verifying overflow_since_op_pk stays locked while an untracked active op >= overflow_since_op_pk exists!
    with state.write(notify=False) as tx:
        # Insert one real active task + operation whose id will sit >= overflow_since_op_pk (op #65+)
        tx._db.execute(
            "INSERT INTO task(task_id, provider, workspace, project_key, created_us, startup, head) "
            "VALUES('t-ov-active', 'codex', '/tmp', '/tmp', ?, '{}', '{}')",
            (now_us,),
        )
        task_pk = tx._db.execute("SELECT id FROM task WHERE task_id='t-ov-active'").fetchone()[0]
        tx._db.execute(
            "INSERT INTO operation(id, operation_id, task, provider, kind, request_key, fingerprint, fingerprint_version, "
            "accepted_us, prompt, context, is_current, active, selection, receipt, business, facts) "
            "VALUES(200, 'op-ov-untracked', ?, 'codex', 'dispatch', 'rk-ov-untracked', ?, 2, ?, 'p', '', 1, 1, '{}', '{}', 'pending', '{}')",
            (task_pk, b"\x01" * 32, now_us),
        )
        for i in range(70):
            reserve_soft_hold(
                tx, "codex", "codex-pro", f"op-ov-{i}", op_pk=100 + i, request_key=("k" * 512) + f"-{i}",
                group="default", usd=Decimal("1.00"), pp_7d=Decimal("0.2"), now_us=now_us + i * 1000,
            )
        j_ov = read_journal(tx._db, "codex", "codex-pro")
        assert j_ov.overflow_since_op_pk is not None
        raw = tx._db.execute(
            "SELECT value FROM state_meta WHERE ns='inventory' AND k=?",
            (qejournal_key("codex", "codex-pro"),),
        ).fetchone()[0]
        assert len(raw.encode("utf-8")) <= QEJOURNAL_MAX_BYTES
        validate_modeb_schema(tx._db)

    # First sweep drains the 64 synthetic holds, BUT op id=200 is still active=1 -> overflow lock MUST STAY LOCKED!
    reconcile_quota_journals(state, now_us=now_us + 100_000)
    with state.read() as db:
        j_still_locked = read_journal(db, "codex", "codex-pro")
        assert not j_still_locked.live_holds
        assert j_still_locked.overflow_since_op_pk is not None

    # Once untracked op id=200 finishes (active=0), maintenance sweep unlocks overflow_since_op_pk cleanly!
    with state.write(notify=False) as tx:
        tx._db.execute("UPDATE operation SET active=0 WHERE id=200")
    reconcile_quota_journals(state, now_us=now_us + 200_000)
    with state.read() as db:
        j_clean = read_journal(db, "codex", "codex-pro")
        assert j_clean.overflow_since_op_pk is None
        assert not j_clean.live_holds


def test_7d_pacing_hysteresis_5h_guard_and_unified_budget_ranking():
    """Verify hysteresis (5pp/2pp/2-sample/15m), 5h guard, reserve stop, no effort upgrade & unified budget ranking."""
    policy = parse_policy(POLICY_TOML.encode("utf-8"))
    base = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    t0 = utc_microseconds(base)

    # 1) Hysteresis: single sample >= 5pp does NOT flip; 2nd sample before 15m dwell does NOT flip; after 15m DOES flip!
    h0 = advance_hysteresis(None, group="default", dev_pp=0.0, now_us=t0, reserve_exhausted=False)
    assert h0.state == "on_pace"
    h1 = advance_hysteresis(h0, group="default", dev_pp=-8.0, now_us=t0 + 60_000_000, reserve_exhausted=False)
    assert h1.state == "on_pace" and h1.pending_state == "behind" and h1.pending_count == 1
    h2_early = advance_hysteresis(h1, group="default", dev_pp=-8.0, now_us=t0 + 120_000_000, reserve_exhausted=False)
    assert h2_early.state == "on_pace"  # < 15m dwell!
    h3_ready = advance_hysteresis(
        h2_early, group="default", dev_pp=-8.0,
        now_us=t0 + (HYSTERESIS_DWELL_SECONDS + 10) * 1_000_000, reserve_exhausted=False,
    )
    assert h3_ready.state == "behind"
    # Exit band: -3pp stays "behind" (must reach >= -2pp to exit!)
    h4_stay = advance_hysteresis(h3_ready, group="default", dev_pp=-3.0, now_us=t0 + 2000 * 1_000_000, reserve_exhausted=False)
    assert h4_stay.state == "behind"
    # Safety override: reserve_exhausted breaks hysteresis IMMEDIATELY without waiting!
    h5_safe = advance_hysteresis(h4_stay, group="default", dev_pp=-3.0, now_us=t0 + 2001 * 1_000_000, reserve_exhausted=True)
    assert h5_safe.state == "reserve_exhausted"

    # 2) 5h burst guard suppresses 7d acceleration whenever 5h <= 20% OR missing on AGY/Kimi!
    r5 = int((base + timedelta(hours=3)).timestamp())
    r7 = int((base + timedelta(days=2)).timestamp())
    agy_low_5h_report = {
        "basis": "native_live", "freshness": "fresh",
        "groups": [{
            "group": "gemini", "complete": True, "state": "ok", "advice": "behind",
            "windows": [
                {"slot": "5h", "duration_minutes": 300, "remaining_percent": 15.0, "resets_at": r5},
                {"slot": "7d", "duration_minutes": 10080, "remaining_percent": 70.0, "elapsed_percent": 60.0, "resets_at": r7},
            ],
        }],
    }
    j_behind = QuotaJournal("agy", "agy-pro", hysteresis={"gemini": h3_ready})
    pe_low5h = evaluate_tag_pacing(
        "agy", "agy-pro", group="gemini", quota_report=agy_low_5h_report,
        journal=j_behind, maturity="calibrated_active", now_us=t0 + 3000 * 1_000_000,
    )
    assert pe_low5h.burst_5h_guard is True
    assert pe_low5h.acceleration_allowed is False
    assert pe_low5h.effort_auto_upgrade is False  # 3b-A invariant!

    # 3) Unified 3-layer ranking:
    # Case A: Subscription tight (ahead / 5h guard) + T2 request -> in-budget PAYG (dsh) spills over to #1!
    corpus = EstimatorCorpus([])
    c_codex = RouteCandidate("codex", "gpt-6.3-astra", "high", "openai", eligible=True, remaining_percent=40.0, quota_state="caution")
    c_dsh = RouteCandidate("dsh", "deepseek-v4-pro", "high", "deepseek", eligible=True, remaining_percent=85.0, quota_state="healthy")
    e_codex = corpus.estimate(provider="codex", subscription_tag="codex-pro", model="gpt-6.3-astra", effort="high", task_tier="T2")
    e_dsh_ok = corpus.estimate(
        provider="dsh", subscription_tag="dsh-default", model="deepseek-v4-pro", effort="high", task_tier="T2",
        remaining_cash_7d_usd=Decimal("8.00"), remaining_cash_month_usd=Decimal("18.00"),
    )
    p_codex_tight = evaluate_tag_pacing(
        "codex", "codex-pro", group="default",
        quota_report={
            "basis": "native_live", "freshness": "fresh",
            "groups": [{"group": "default", "complete": True, "windows": [
                {"slot": "primary", "duration_minutes": 10080, "remaining_percent": 40.0, "elapsed_percent": 20.0, "resets_at": r7},
            ]}],
        },
        journal=QuotaJournal("codex", "codex-pro"), maturity="calibrated_active", now_us=t0,
    )
    assert p_codex_tight.is_tight is True

    ranked_t2 = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_codex, e_codex, p_codex_tight, "subscription"), (c_dsh, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert ranked_t2[0].candidate.provider == "dsh"
    assert ranked_t2[0].priority_tier == 1
    assert ranked_t2[0].spillover_active is False
    assert ranked_t2[0].rationale == "budget_healthy"
    assert ranked_t2[1].candidate.provider == "codex"
    assert ranked_t2[1].priority_tier == 2

    # Case B: Layer 1 ADR-0004 HARD GATE! For t4 (deepseek-v4-pro NOT in t4!), dsh MUST BE BLOCKED even when Codex is tight!
    ranked_t4 = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_codex, e_codex, p_codex_tight, "subscription"), (c_dsh, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t4"),
    )
    assert ranked_t4[0].candidate.provider == "codex"
    dsh_t4 = next(r for r in ranked_t4 if r.candidate.provider == "dsh")
    assert dsh_t4.eligible is False
    assert dsh_t4.blocker is not None

    # Case C: Layer 2 PAYG CASH STOP-LOSS! When DSH remaining 7d cash < P90, DSH MUST BE BLOCKED!
    e_dsh_broke = corpus.estimate(
        provider="dsh", subscription_tag="dsh-default", model="deepseek-v4-pro", effort="high", task_tier="t2",
        remaining_cash_7d_usd=Decimal("0.01"), remaining_cash_month_usd=Decimal("18.00"),
    )
    ranked_broke = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_codex, e_codex, p_codex_tight, "subscription"), (c_dsh, e_dsh_broke, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert ranked_broke[0].candidate.provider == "codex"
    dsh_broke = next(r for r in ranked_broke if r.candidate.provider == "dsh")
    assert dsh_broke.eligible is False
    assert dsh_broke.blocker == "budget_exhausted"

    # Case D: Unified budget-headroom ranking — higher remaining budget % wins regardless of billing model!
    # 1) Subscription burning slower than calendar pace (88% remaining) naturally beats PAYG (70% remaining).
    c_agy = RouteCandidate("agy", "gemini-4-neon", "high", "google", eligible=True, remaining_percent=88.0, quota_state="healthy")
    c_dsh_70 = RouteCandidate("dsh", "deepseek-v4-pro", "high", "deepseek", eligible=True, remaining_percent=70.0, quota_state="healthy")
    e_agy = corpus.estimate(provider="agy", subscription_tag="agy-ultra-5x", model="gemini-4-neon", effort="high", task_tier="t2")
    p_agy_surplus = evaluate_tag_pacing(
        "agy", "agy-ultra-5x", group="gemini",
        quota_report={
            "basis": "native_live", "freshness": "fresh",
            "groups": [{"group": "gemini", "complete": True, "windows": [
                {"slot": "5h", "duration_minutes": 300, "remaining_percent": 90.0, "resets_at": r5},
                {"slot": "7d", "duration_minutes": 10080, "remaining_percent": 88.0, "elapsed_percent": 60.0, "resets_at": r7},
            ]}],
        },
        journal=QuotaJournal("agy", "agy-ultra-5x", hysteresis={"gemini": h3_ready}),
        maturity="calibrated_active", now_us=t0 + 3000 * 1_000_000,
    )
    ranked_surplus = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_agy, e_agy, p_agy_surplus, "subscription"), (c_dsh_70, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert [r.candidate.provider for r in ranked_surplus] == ["agy", "dsh"]
    assert ranked_surplus[0].priority_tier == 1 and ranked_surplus[0].rationale == "budget_healthy"
    assert ranked_surplus[1].priority_tier == 1 and ranked_surplus[1].rationale == "budget_healthy"

    # 2) Healthy PAYG with higher remaining budget % (99%) beats healthy subscription with lower remaining % (64%)!
    c_dsh_99 = RouteCandidate("dsh", "deepseek-v4-pro", "high", "deepseek", eligible=True, remaining_percent=99.0, quota_state="healthy")
    p_agy_64 = evaluate_tag_pacing(
        "agy", "agy-ultra-5x", group="gemini",
        quota_report={
            "basis": "native_live", "freshness": "fresh",
            "groups": [{"group": "gemini", "complete": True, "windows": [
                {"slot": "5h", "duration_minutes": 300, "remaining_percent": 90.0, "resets_at": r5},
                {"slot": "7d", "duration_minutes": 10080, "remaining_percent": 64.0, "elapsed_percent": 40.0, "resets_at": r7},
            ]}],
        },
        journal=QuotaJournal("agy", "agy-ultra-5x"), maturity="calibrated_active", now_us=t0,
    )
    ranked_payg_wins = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_agy, e_agy, p_agy_64, "subscription"), (c_dsh_99, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert [r.candidate.provider for r in ranked_payg_wins] == ["dsh", "agy"]
    assert ranked_payg_wins[0].priority_tier == 1 and ranked_payg_wins[0].rationale == "budget_healthy"
    assert ranked_payg_wins[1].priority_tier == 1 and ranked_payg_wins[1].rationale == "budget_healthy"

    # 3) Tight PAYG (<= 20% budget left) drops to Tier 2 (budget_tight) behind healthy subscription!
    c_dsh_tight = RouteCandidate("dsh", "deepseek-v4-pro", "high", "deepseek", eligible=True, remaining_percent=17.5, quota_state="caution")
    ranked_payg_tight = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_agy, e_agy, p_agy_64, "subscription"), (c_dsh_tight, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert [r.candidate.provider for r in ranked_payg_tight] == ["agy", "dsh"]
    assert ranked_payg_tight[0].priority_tier == 1
    assert ranked_payg_tight[1].priority_tier == 2 and ranked_payg_tight[1].rationale == "budget_tight"

    # 4) Stale non-expired subscription & monthly-window subscription (Kimi) retain observed remaining % vs fresh PAYG,
    # while expired ISO resets_at and untrusted rate_status are rejected!
    p_codex_stale_99 = evaluate_tag_pacing(
        "codex", "codex-pro", group="default",
        quota_report={
            "basis": "native_live", "freshness": "stale",
            "groups": [{"group": "default", "complete": True, "windows": [
                {"slot": "primary", "duration_minutes": 10080, "remaining_percent": 99.0, "rate_status": "stale", "resets_at": r7},
            ]}],
        },
        journal=QuotaJournal("codex", "codex-pro"), maturity="warming_up", now_us=t0,
    )
    assert p_codex_stale_99.effective_remaining_7d_pp is None
    assert p_codex_stale_99.observed_remaining_pp == 99.0
    c_codex_stale = RouteCandidate("codex", "gpt-6.3-astra", "high", "openai", eligible=True, remaining_percent=None, quota_state="unknown")
    ranked_stale = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_codex_stale, e_codex, p_codex_stale_99, "subscription"), (c_dsh_70, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert [r.candidate.provider for r in ranked_stale] == ["codex", "dsh"]

    # Expired ISO timestamp and untrusted conflict status MUST NOT supply observed_remaining_pp!
    p_iso_expired = evaluate_tag_pacing(
        "codex", "codex-pro", group="default",
        quota_report={
            "basis": "native_live", "freshness": "stale",
            "groups": [{"group": "default", "complete": True, "windows": [
                {"slot": "primary", "duration_minutes": 10080, "remaining_percent": 99.0,
                 "resets_at": (base - timedelta(minutes=1)).isoformat()},
                {"slot": "5h", "duration_minutes": 300, "remaining_percent": 95.0,
                 "rate_status": "conflict", "resets_at": (base + timedelta(hours=3)).isoformat()},
            ]}],
        },
        journal=QuotaJournal("codex", "codex-pro"), maturity="warming_up", now_us=t0,
    )
    assert p_iso_expired.observed_remaining_pp is None

    # Tighter local budget on a subscription clamps native headroom in Tier 1/2 sorting!
    c_codex_local_tight = RouteCandidate("codex", "gpt-6.3-astra", "high", "openai", eligible=True, remaining_percent=12.0, quota_state="caution")
    ranked_local_tight = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_codex_local_tight, e_codex, p_codex_stale_99, "subscription"), (c_dsh_tight, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert [r.candidate.provider for r in ranked_local_tight] == ["dsh", "codex"]

    # Exact headroom tie: verified 5h headroom beats unobserved 5h, and 24h-only remaining_cash_windows stays budgeted!
    e_dsh_24h = corpus.estimate(
        provider="dsh", subscription_tag="dsh-default", model="deepseek-v4-pro", effort="high", task_tier="t2",
        remaining_cash_windows={"24h": ("CNY", Decimal("50.00"))},
    )
    c_dsh_88 = RouteCandidate("dsh", "deepseek-v4-pro", "high", "deepseek", eligible=True, remaining_percent=88.0, quota_state="healthy")
    ranked_tie = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_dsh_88, e_dsh_24h, None, "payg"), (c_agy, e_agy, p_agy_surplus, "subscription")],
        SelectionRequest(task_tier="t2"),
    )
    assert [r.candidate.provider for r in ranked_tie] == ["agy", "dsh"]
    assert ranked_tie[1].priority_tier == 1 and ranked_tie[1].rationale == "budget_healthy"

    r_month = int((base + timedelta(days=20)).timestamp())
    p_kimi_month = evaluate_tag_pacing(
        "kimi", "kimi-allegretto", group="default",
        quota_report={
            "basis": "native_live", "freshness": "stale",
            "groups": [{"group": "default", "complete": False, "windows": [
                {"slot": "5h", "duration_minutes": 300, "remaining_percent": None, "resets_at": int((base - timedelta(minutes=5)).timestamp())},
                {"slot": "month_total", "duration_minutes": None, "remaining_percent": 75.0, "resets_at": r_month},
                {"slot": "month_code", "duration_minutes": None, "remaining_percent": 78.0, "resets_at": r_month},
            ]}],
        },
        journal=QuotaJournal("kimi", "kimi-allegretto"), maturity="warming_up", now_us=t0,
    )
    assert p_kimi_month.observed_remaining_pp == 75.0

    # 5) Unbudgeted PAYG (no cash limits configured) falls back to Tier 3 behind budgeted pools!
    c_dsh_unbudgeted = RouteCandidate("dsh", "deepseek-v4-pro", "high", "deepseek", eligible=True, remaining_percent=None, quota_state="healthy")
    e_dsh_unbudgeted = corpus.estimate(provider="dsh", subscription_tag="dsh-default", model="deepseek-v4-pro", effort="high", task_tier="t2")
    ranked_unbudgeted = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_agy, e_agy, p_agy_64, "subscription"), (c_dsh_unbudgeted, e_dsh_unbudgeted, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert [r.candidate.provider for r in ranked_unbudgeted] == ["agy", "dsh"]
    assert ranked_unbudgeted[1].priority_tier == 3 and ranked_unbudgeted[1].rationale == "payg_unbudgeted_fallback"

    # Case E (B4): Cold-start / unobserved subscription MUST NOT trigger burst_5h_guard -> stays Tier 1 (not tight)!
    p_agy_unobs = evaluate_tag_pacing(
        "agy", "agy-pro", group="gemini",
        quota_report={"basis": "native_live", "freshness": "unobserved", "groups": []},
        journal=QuotaJournal("agy", "agy-pro"), maturity="warming_up", now_us=t0,
    )
    assert p_agy_unobs.pacing_state == "unknown"
    assert p_agy_unobs.burst_5h_guard is False
    assert p_agy_unobs.is_tight is False
    ranked_cold = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_agy, e_agy, p_agy_unobs, "subscription"), (c_dsh_70, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert ranked_cold[0].candidate.provider == "agy"
    assert ranked_cold[0].priority_tier == 1
    assert ranked_cold[1].candidate.provider == "dsh"
    assert ranked_cold[1].priority_tier == 1 and ranked_cold[1].spillover_active is False

    # Case F (M1): warming_up / calibrated_advisory surplus still suppresses acceleration_allowed!
    p_agy_advisory = evaluate_tag_pacing(
        "agy", "agy-pro", group="gemini",
        quota_report={
            "basis": "native_live", "freshness": "fresh",
            "groups": [{"group": "gemini", "complete": True, "windows": [
                {"slot": "5h", "duration_minutes": 300, "remaining_percent": 90.0, "resets_at": r5},
                {"slot": "7d", "duration_minutes": 10080, "remaining_percent": 85.0, "elapsed_percent": 60.0, "resets_at": r7},
            ]}],
        },
        journal=QuotaJournal("agy", "agy-pro", hysteresis={"gemini": h3_ready}),
        maturity="calibrated_advisory", now_us=t0 + 3000 * 1_000_000,
    )
    assert p_agy_advisory.acceleration_allowed is False
    ranked_adv = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_agy, e_agy, p_agy_advisory, "subscription"), (c_dsh_70, e_dsh_ok, None, "payg")],
        SelectionRequest(task_tier="t2"),
    )
    assert ranked_adv[0].candidate.provider == "agy"
    assert ranked_adv[0].priority_tier == 1
    assert ranked_adv[0].rationale == "budget_healthy"

    # 6) Exact headroom tie (without 5h observation) follows tier spec_order!
    c_codex_tie = RouteCandidate("codex", "gpt-6.3-astra", "high", "openai", eligible=True, remaining_percent=80.0, quota_state="healthy")
    c_dsh_tie = RouteCandidate("dsh", "deepseek-v4-pro", "high", "deepseek", eligible=True, remaining_percent=80.0, quota_state="healthy")
    ranked_spec = rank_candidates_with_pacing(
        policy.capabilities,
        [(c_dsh_tie, e_dsh_ok, None, "payg"), (c_codex_tie, e_codex, None, "subscription")],
        SelectionRequest(task_tier="t2"),
    )
    # In POLICY_TOML t2, gpt-6.3-astra is declared ahead of deepseek-v4-pro.
    assert [r.candidate.provider for r in ranked_spec] == ["codex", "dsh"]


def test_budgeted_payg_without_cost_budget_blocks_instead_of_tier3_fallback(tmp_path: Path):
    """A PAYG provider with cash budget configured MUST fail closed (budget_unknown) if cost_budget is missing."""
    root, state, policy = _init_state(tmp_path)
    try:
        pricing = Pricing(preferences=policy.pricing)
        now = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
        with state.read() as db:
            res = evaluate_pacing_and_ranking(
                db, policy, pricing,
                quota_reports={"dsh": {}},
                usage={"dsh": {}},  # missing cost_budget despite max_cost_usd_7d/month in POLICY_TOML!
                providers=("dsh",),
                now=now,
                request=SelectionRequest(task_tier="t2"),
            )
        [dsh_row] = res["ranked"]
        assert dsh_row["eligible"] is False
        assert dsh_row["blocker"] == "budget_unknown"
        assert dsh_row["priority_tier"] == 9
    finally:
        state.close()


def test_atomic_double_dispatch_overcommit_and_cold_read_cli(tmp_path: Path):
    """Verify transactional double-dispatch overcommit block + replay idempotency + cold-read CLI commands."""
    tight_toml = POLICY_TOML.replace('max_cost_usd_7d = "10.00"\nmax_cost_usd_month = "20.00"',
                                     'max_cost_usd_7d = "0.50"\nmax_cost_usd_month = "20.00"', 1)
    root, state, policy = _init_state(tmp_path, tight_toml)

    # Seed backtest approval marker (Wave 3I hook) and verify read_backtest_passed_tags
    with state.write(notify=False) as tx:
        tx.put_meta("inventory", qebt_key("codex", "codex-pro"), {
            "v": 1, "observed_us": utc_microseconds(datetime(2026, 12, 10, tzinfo=UTC)),
            "settings": {"format": "qebt/1", "provider": "codex", "tag": "codex-pro", "passed": True},
        })
        validate_modeb_schema(tx._db)
    with state.read() as db:
        assert ("codex", "codex-pro") in read_backtest_passed_tags(db, ("codex",))

    # Exercise cold-read CLI commands directly (`usage economics`, `usage estimate`, `usage pacing`)!
    econ_out = run_economics_cli(SimpleNamespace(
        state_dir=str(root), provider=None, days=28, calendar=None,
        currency=None, multiplier=None, fx_rate=None,
    ))
    assert econ_out["schema"] == "agent-chancery-quota-economics/v1"
    assert econ_out["display_currency"] == "CNY"

    est_out = run_estimate_cli(SimpleNamespace(
        state_dir=str(root), provider="auto", model=None, effort=None, tier="t2",
        op_kind="dispatch", context_tokens=100_000, calendar=None,
        currency=None, multiplier=None, fx_rate=None,
    ))
    assert est_out["schema"] == "agent-chancery-budget-estimate/v1"
    assert len(est_out["candidates"]) >= 1

    pac_out = run_pacing_cli(SimpleNamespace(
        state_dir=str(root), provider=None, calendar=None,
        currency=None, multiplier=None, fx_rate=None,
    ))
    assert pac_out["schema"] == "agent-chancery-quota-pacing/v1"

    # Exercise ModeBTaskService._reserve_operation atomic double-dispatch cash guard on DSH!
    from chancery.policy.store import load_policy_snapshot
    from chancery.tasks.modeb import ModeBTaskService

    svc = ModeBTaskService(state, {})
    try:
        with state.read() as db:
            snap = load_policy_snapshot(root, db)
        sel = {
            "settings": {
                "resolved": {"model": "deepseek-v4-pro", "reasoning_effort": "high", "permissions.mode": "auto-approve"},
                "capability": {"task_tier": "t2"},
            },
            "route_id": None,
            "policy_revision": snap.revision,
        }
        # First DSH dispatch: prior P90 for T2 deepseek-v4-pro (~$0.14) fits under $0.50 cap -> succeeds & writes hold!
        k1 = AdmissionKey("dsh", "dispatch", "dsh-rk-1", "a" * 64, 2)
        r1 = svc._reserve_operation(snap, ReserveRequest(
            k1, str(tmp_path), str(tmp_path), "task 1",
            selection=sel, startup={"settings": {}}, receipt={"status": "accepted"},
        ))
        assert r1.replayed is False

        # Replay of #1 MUST succeed idempotently and NOT double-count hold!
        r1_dup = svc._reserve_operation(snap, ReserveRequest(
            k1, str(tmp_path), str(tmp_path), "task 1",
            selection=sel, startup={"settings": {}}, receipt={"status": "accepted"},
        ))
        assert r1_dup.replayed is True
        from chancery.usage.cash_reservations import read_cash_journal

        with state.read() as db:
            cj = read_cash_journal(db, "dsh")
            assert len(cj.holds) == 1
            assert r1.ref.operation_id in cj.holds

        # Keep dispatching until atomic soft holds exhaust the $0.50 cap -> next dispatch MUST raise budget_exhausted!
        hit_cap = False
        for i in range(2, 10):
            ki = AdmissionKey("dsh", "dispatch", f"dsh-rk-{i}", f"{i:064x}", 2)
            try:
                svc._reserve_operation(snap, ReserveRequest(
                    ki, str(tmp_path), str(tmp_path), f"task {i}",
                    selection=sel, startup={"settings": {}}, receipt={"status": "accepted"},
                ))
            except ToolError as exc:
                assert exc.code == "budget_exhausted"
                hit_cap = True
                break
        assert hit_cap is True

        # Single settled unit while op is still active MUST NOT prematurely release the PAYG cash hold!
        # Full monetary completeness (active=0, capacity='released', settled usage) releases the hold cleanly.
        now_us = utc_microseconds(datetime.now(UTC))
        with state.write(notify=False) as tx:
            op_pk = tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (r1.ref.operation_id,)).fetchone()[0]
            tx._db.execute(
                "INSERT INTO turn(op, turn_id, connection_id, prompt_seq, binding, config, terminal_kind, terminal_us, "
                "terminal_basis, attribution, progress, transcript, owner_epoch) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,1)",
                (op_pk, "turn-1", "c-1", 1, '{"v":1}', '{"v":1}', "completed", now_us,
                 '{"v":1}', '{"v":1,"final":true}', '{"v":1}', '{"v":1}'),
            )
            ref1 = r1.ref.__class__(r1.ref.task_id, r1.ref.operation_id, "turn-1", "dsh")
            tx.apply_usage(UsageUnit(
                stream="dsh:op:1", unit_key="u-1", kind="unit", source_kind="dsh-v4",
                state="settled", revision=1,
                counts={"uncached_input_tokens": 1000, "cache_read_input_tokens": 0, "output_tokens": 100, "total_tokens": 1100},
                basis={"provider": "dsh", "time_basis": "native_utc",
                       "billing_dimensions": {"billing_method": "api_equivalent", "route": "standard", "tier": "peak"}},
                ref=ref1, model="deepseek-v4-pro", native_us=now_us,
            ))
        with state.read() as db:
            # Op #1 is still active -> hold stays protected against mid-turn DSH early release!
            assert r1.ref.operation_id in read_cash_journal(db, "dsh").holds
        with state.write(notify=False) as tx:
            op_pk = tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (r1.ref.operation_id,)).fetchone()[0]
            tx._db.execute("UPDATE operation SET active=0 WHERE id=?", (op_pk,))
            tx._db.execute(
                "UPDATE capacity SET state='released', basis='native_terminal', released_us=?, proof=? WHERE op=?",
                (now_us, '{"v":1}', op_pk),
            )
            from chancery.usage.cash_reservations import release_cash_for_op

            assert release_cash_for_op(tx, op_pk, now_us=now_us) is True
        with state.read() as db:
            cj_after = read_cash_journal(db, "dsh")
            assert r1.ref.operation_id not in cj_after.holds
    finally:
        svc.close()


def test_auto_provider_spillover_routing_replay_and_schema_validation(tmp_path: Path):
    """Verify schema validation for provider='auto', spillover routing to dsh, and replay idempotency."""
    from chancery.api.schema import validate
    from chancery.policy.store import load_policy_snapshot
    from chancery.tasks.modeb import ModeBTaskService

    # Schema validation: provider="auto" accepted cleanly; provider-specific permissions/constraints rejected!
    assert validate("dispatch", {
        "provider": "auto", "workspace": str(tmp_path), "instruction": "run task",
        "request_key": "auto-1", "task_tier": "t2",
    }) is None
    with pytest.raises(ToolError) as exc_perm:
        validate("dispatch", {
            "provider": "auto", "workspace": str(tmp_path), "instruction": "run task",
            "request_key": "auto-1", "permissions": {"mode": "auto-approve"},
        })
    assert exc_perm.value.code == "unsupported_provider"
    with pytest.raises(ToolError) as exc_perm_empty:
        validate("dispatch", {
            "provider": "auto", "workspace": str(tmp_path), "instruction": "run task",
            "request_key": "auto-1", "permissions": {},
        })
    assert exc_perm_empty.value.code == "unsupported_provider"
    with pytest.raises(ToolError) as exc_cons:
        validate("dispatch", {
            "provider": "auto", "workspace": str(tmp_path), "instruction": "run task",
            "request_key": "auto-1", "constraints": "dsh only",
        })
    assert exc_cons.value.code == "unsupported_provider"

    # End-to-end _resolve_auto_provider: when codex & agy are tight/ahead, provider="auto" spills over to dsh!
    root, state, _ = _init_state(tmp_path)
    base = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)
    r7 = int((base + timedelta(days=5)).timestamp())
    r5 = int((base + timedelta(hours=3)).timestamp())

    class _FakeQuotaService:
        def utc_clock(self):
            return base

        def read(self, _policy, _usage, providers, db=None):
            return {
                "codex": {
                    "basis": "native_live", "freshness": "fresh",
                    "groups": [{"group": "default", "complete": True, "state": "ok", "advice": "ahead",
                                "windows": [{"slot": "primary", "duration_minutes": 10080,
                                             "remaining_percent": 35.0, "elapsed_percent": 15.0, "resets_at": r7}]}],
                },
                "agy": {
                    "basis": "native_live", "freshness": "fresh",
                    "groups": [{"group": "gemini", "complete": True, "state": "ok", "advice": "ahead",
                                "windows": [
                                    {"slot": "5h", "duration_minutes": 300, "remaining_percent": 12.0, "resets_at": r5},
                                    {"slot": "7d", "duration_minutes": 10080, "remaining_percent": 40.0, "elapsed_percent": 20.0, "resets_at": r7},
                                ]}],
                },
                "kimi": {
                    "basis": "native_live", "freshness": "fresh",
                    "groups": [{"group": "default", "complete": True, "state": "ok", "advice": "ahead",
                                "windows": [
                                    {"slot": "5h", "duration_minutes": 300, "remaining_percent": 10.0, "resets_at": r5},
                                    {"slot": "7d", "duration_minutes": 10080, "remaining_percent": 40.0, "elapsed_percent": 20.0, "resets_at": r7},
                                ]}],
                },
                "dsh": {"basis": "configured_budget", "freshness": "fresh", "groups": []},
                "grok": {"basis": "configured_budget", "freshness": "fresh", "groups": []},
            }

        def read_snapshot(self, provider, budget=None, usage=None, db=None, policy=None):
            return self.read(policy, {}, [provider], db=db).get(provider, {})

    from chancery.api.identity import CallerIdentity
    from chancery.state.capacity import SchedulingCaller
    svc = ModeBTaskService(state, {"quota_service": _FakeQuotaService()})
    try:
        with state.read() as db:
            snap = load_policy_snapshot(root, db)
        caller = CallerIdentity("claude", "session")
        sched = SchedulingCaller("session", "claude", "sess-test")
        # T2 allows dsh & grok -> subscriptions are all tight -> healthy budgeted dsh/grok wins Tier 1!
        prov_t2, sel_t2 = svc._resolve_auto_provider(
            snap, caller, sched, str(tmp_path), model=None, reasoning_effort=None,
            progress=None, intent={"task_tier": "t2"},
        )
        assert prov_t2 in ("dsh", "grok")
        assert sel_t2["auto_routed_from"] == "auto"
        assert sel_t2["spillover_rationale"] == "budget_healthy"

        # T4 excludes dsh & grok (ADR-0004 hard gate!) -> MUST select codex or agy, NEVER dsh/grok!
        prov_t4, sel_t4 = svc._resolve_auto_provider(
            snap, caller, sched, str(tmp_path), model=None, reasoning_effort=None,
            progress=None, intent={"task_tier": "t4"},
        )
        assert prov_t4 in ("codex", "agy")
        assert sel_t4["auto_routed_from"] == "auto"

        # M3: unknown_task_tier MUST propagate instead of being swallowed as qualified_pool_exhausted!
        with pytest.raises(ToolError) as exc_tier:
            svc._resolve_auto_provider(
                snap, caller, sched, str(tmp_path), model=None, reasoning_effort=None,
                progress=None, intent={"task_tier": "nonexistent_tier_xyz"},
            )
        assert exc_tier.value.code == "unknown_task_tier"

        # B5: atomic cross-provider replay inside _reserve_operation + AdmissionConflict -> request_key_conflict!
        auto_fp = "b" * 64
        auto_sel_dsh = {**sel_t2, "policy_revision": snap.revision}
        k_auto_dsh = AdmissionKey("dsh", "dispatch", "auto-race-rk", auto_fp, 2)
        res_first = svc._reserve_operation(snap, ReserveRequest(
            k_auto_dsh, str(tmp_path), str(tmp_path), "auto prompt",
            selection=auto_sel_dsh, startup={"settings": {}}, receipt={"status": "accepted"},
        ))
        assert res_first.replayed is False
        # Concurrent caller picking a DIFFERENT provider ("grok") with same request_key & auto_fp replays dsh!
        k_auto_grok = AdmissionKey("grok", "dispatch", "auto-race-rk", auto_fp, 2)
        res_race = svc._reserve_operation(snap, ReserveRequest(
            k_auto_grok, str(tmp_path), str(tmp_path), "auto prompt",
            selection={**auto_sel_dsh, "spillover_rationale": "budget_healthy"},
            startup={"settings": {}}, receipt={"status": "accepted"},
        ))
        assert res_race.replayed is True
        assert res_race.ref.provider == "dsh"
        assert res_race.ref.operation_id == res_first.ref.operation_id
        # Different auto_fp with same request_key MUST raise request_key_conflict!
        with pytest.raises(ToolError) as exc_conf:
            svc._replay_auto("auto-race-rk", "c" * 64)
        assert exc_conf.value.code == "request_key_conflict"
        # Matching _replay_auto returns (replay, provider, rationale)
        replay_tuple = svc._replay_auto("auto-race-rk", auto_fp)
        assert replay_tuple is not None
        assert replay_tuple[1] == "dsh"
        assert replay_tuple[2] == "budget_healthy"
    finally:
        svc.close()
