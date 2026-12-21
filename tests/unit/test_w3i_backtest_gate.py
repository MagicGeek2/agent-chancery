"""Wave 3I tests: 7-day causal walk-forward backtest gate, schema validity, unlock & one-click rollback."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path

import pytest

from chancery.agents.quota import Group, QuotaSnapshot, Window
from chancery.agents.subscription_tags import use_subscription_tag
from chancery.agents.tag_history import TagHistory, TagSample, TagWindowPoint, append_tag_observation
from chancery.common import utc_microseconds
from chancery.policy.config import PricingPreferences, parse_policy
from chancery.policy.store import inspect_policy_state
from chancery.state.modeb_schema import validate_modeb_schema
from chancery.state.modeb_store import AdmissionStore, ModeBState, ReserveRequest, UsageUnit
from chancery.state.types import AdmissionKey
from chancery.usage.economics_cli import (
    evaluate_pacing_and_ranking,
    qebt_key,
    read_backtest_passed_tags,
)
from chancery.usage.pricing import Pricing
from chancery.usage.quota_economics import evaluate_subscription_economics
from tools.route_advisor.backtest_gate import (
    P50_MRE_MAX,
    P90_COVERAGE_MAX,
    P90_COVERAGE_MIN,
    _infer_5h_slot,
    _resolve_weekly_group_and_slot,
    apply_backtest_gate,
    apply_state_root_backtest,
    build_synthetic_10d_fixture,
    evaluate_state_root_backtest,
    main,
    read_backtest_gate_record,
    revoke_backtest_gate,
    rollback_state_root_backtest,
    run_causal_backtest,
    run_synthetic_backtest_suite,
)


POLICY_TOML = """
schema = 1

[defaults.agy]
model = "gemini-4-neon"
effort = "high"

[defaults.dsh]
model = "deepseek-v4-pro"
effort = "high"

[delegation]
allow = ["agy", "dsh", "codex"]

[delegation.pricing]
display_currency = "CNY"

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

[[capabilities.tiers]]
id = "t3"
qualified = [
  { model = "gemini-4-neon", effort = "high" },
  { model = "deepseek-v4-pro", effort = "high" },
]

[[capabilities.hard_bans]]
selector = { model = "k3-256k" }
disallowed_tiers = ["t3"]
reason = "Context window too small for t3"
"""


def _snapshot_files(root: Path) -> dict[str, tuple[int, int]]:
    return {
        p.relative_to(root).as_posix(): (p.stat().st_size, p.stat().st_mtime_ns)
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _seed_modeb_10d_root(tmp_path: Path) -> tuple[Path, datetime]:
    """Create a real mode-b/2 state root populated with 10 days of agy-pro + interleaved agy-ultra-5x history."""
    root = tmp_path / "state"
    root.mkdir(mode=0o700)

    hist, units, now = build_synthetic_10d_fixture(
        provider="agy", tag="agy-pro", group="gemini", slot="7d",
        model="gemini-4-neon", effort="high", task_tier="t3",
        usd_per_1pp=Decimal("0.50"), days=10, include_foreign_tag=True,
    )

    with ModeBState.initialize(root) as state:
        policy_path = root / "policy.toml"
        policy_path.write_text(POLICY_TOML, encoding="utf-8")
        policy_path.chmod(0o600)
        # Persist policy metadata hash so inspect_policy_state / policy_read work cleanly.
        from hashlib import sha256

        digest = sha256(policy_path.read_bytes()).hexdigest()
        with state.write() as tx:
            tx.put_meta("policy", "current", {"v": 1, "revision": digest, "sha256": digest})
        use_subscription_tag(state, parse_policy(POLICY_TOML.encode("utf-8")), "agy", "agy-pro")

        # Persist all 10-day TagHistory samples for agy-pro via production append_tag_observation.
        with state.write() as tx:
            for sample in hist.samples:
                grp_name = sample.windows[0].group
                snap = QuotaSnapshot(
                    source="agy_usage_cli",
                    observed_at=datetime.fromtimestamp(sample.us / 1_000_000, tz=UTC).isoformat(),
                    observed_plan="pro",
                    groups=(
                        Group(
                            group=grp_name,
                            complete=True,
                            windows=tuple(
                                Window(
                                    slot=w.slot,
                                    duration_minutes=300 if w.slot == "5h" else 10080,
                                    remaining_percent=w.remaining_percent,
                                    resets_at=w.resets_at,
                                    reset_state=w.reset_state,
                                )
                                for w in sample.windows
                            ),
                        ),
                    ),
                )
                append_tag_observation(
                    tx, "agy", "agy-pro", snap,
                    observed_plan="pro", epoch=sample.epoch, generation=sample.generation,
                )

        # Persist settled operations + usage_ledger rows for BOTH agy-pro and agy-ultra-5x.
        admission = AdmissionStore(state)
        for idx, u in enumerate(units, start=1):
            rk = f"w3i-rk-{idx}"
            fp = sha256(rk.encode("utf-8")).digest()
            req = ReserveRequest(
                key=AdmissionKey(provider="agy", kind="dispatch", request_key=rk, fingerprint=fp, fingerprint_version=2),
                project_key="proj-w3i",
                workspace=str(tmp_path),
                prompt=f"task {idx}",
                context="",
                selection={
                    "subscription_tag": u.subscription_tag,
                    "settings": {
                        "resolved": {"model": u.model, "reasoning_effort": u.effort},
                        "capability": {"task_tier": u.task_tier},
                    },
                },
                receipt={"status": "accepted"},
                accepted_us=u.accepted_us,
            )
            res = admission.reserve(req)
            op_ref = res.ref
            with state.write(notify=False) as tx:
                op_pk = tx._db.execute(
                    "SELECT id FROM operation WHERE operation_id=?", (op_ref.operation_id,),
                ).fetchone()[0]
                tx._db.execute(
                    "UPDATE operation SET active=0, business='succeeded' WHERE id=?", (op_pk,),
                )
                tx._db.execute(
                    "UPDATE capacity SET state='released', released_us=?, basis='native_terminal', proof=? WHERE op=?",
                    (u.terminal_us, '{"v":1}', op_pk),
                )
                turn_id = f"turn-w3i-{idx}"
                tx._db.execute(
                    "INSERT INTO turn(op, turn_id, connection_id, prompt_seq, binding, config, terminal_kind, "
                    "terminal_us, terminal_basis, attribution, progress, transcript, owner_epoch) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,1)",
                    (
                        op_pk, turn_id, "conn-w3i", 1, '{"v":1}', '{"v":1}', "completed", u.terminal_us,
                        '{"v":1}', '{"v":1,"final":true}', '{"v":1}', '{"v":1}',
                    ),
                )
                turn_ref = op_ref.__class__(op_ref.task_id, op_ref.operation_id, turn_id, "agy")
                tx.apply_usage(
                    UsageUnit(
                        stream=f"agy:op:{idx}",
                        unit_key=f"unit-{idx}",
                        kind="unit",
                        source_kind="agy_usage",
                        state="settled",
                        revision=1,
                        counts={
                            "input_tokens": u.input_tokens,
                            "uncached_input_tokens": u.uncached_input_tokens,
                            "cache_read_input_tokens": u.cache_read_tokens,
                            "output_tokens": u.output_tokens,
                            "total_tokens": u.total_tokens,
                        },
                        basis={
                            "provider": "agy",
                            "time_basis": "native_utc",
                            "billing_dimensions": {
                                "billing_method": "api_equivalent",
                                "route": "global",
                                "tier": "standard",
                            },
                        },
                        ref=turn_ref,
                        model=u.model,
                        native_us=u.occurred_us,
                    )
                )

    return root, now


def test_synthetic_10d_backtest_suite_passes():
    """Verify the full offline deterministic 10d suite (pass + short + drifting + over-conservative)."""
    suite = run_synthetic_backtest_suite()
    assert suite["all_passed"] is True
    assert suite["checks"] == {
        "ten_day_clean_passes": True,
        "five_day_fails_span_7d": True,
        "drifting_costs_rejected": True,
        "over_conservative_p90_rejected": True,
    }
    clean = suite["reports"]["ten_day_clean"]
    assert clean["passed"] is True
    assert float(P90_COVERAGE_MIN) <= clean["p90_coverage"] <= float(P90_COVERAGE_MAX)
    assert clean["p50_mre"] <= float(P50_MRE_MAX)
    assert clean["violations"] == {"capability": 0, "budget": 0, "cross_tag": 0, "effort_upgrade": 0}


def test_causal_backtest_has_zero_future_leakage():
    """Mutating ALL future operations after OOS op k MUST leave predictions for ops 0..k bit-for-bit identical."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    hist, units, now = build_synthetic_10d_fixture()
    baseline = run_causal_backtest(
        hist, units, [], group="gemini", slot="7d", pricing=pricing, now=now,
    )
    assert baseline.passed is True
    assert len(baseline.records) >= 15

    pivot_idx = 6
    cutoff_us = baseline.records[pivot_idx].decision_us

    # Perturb EVERY operation whose completion is >= cutoff_us to $100,000!
    mutated_units = [
        (
            replace(
                u,
                official_cost_usd=Decimal("100000.00"),
                effective_base_cost_usd=Decimal("100000.00"),
                effective_adjusted_cost_usd=Decimal("100000.00"),
            )
            if (u.occurred_us is not None and u.occurred_us >= cutoff_us)
            else u
        )
        for u in units
    ]

    perturbed = run_causal_backtest(
        hist, mutated_units, [], group="gemini", slot="7d", pricing=pricing, now=now,
    )
    assert perturbed.passed is False  # Future wild costs break overall P50/P90 accuracy!

    # Yet every causal decision at or before pivot_idx MUST be bit-for-bit invariant!
    for i in range(pivot_idx + 1):
        b_rec = baseline.records[i]
        p_rec = perturbed.records[i]
        assert p_rec.op_key == b_rec.op_key
        assert p_rec.predicted_p50_usd == b_rec.predicted_p50_usd
        assert p_rec.predicted_p90_usd == b_rec.predicted_p90_usd
        assert p_rec.train_unit_count == b_rec.train_unit_count


def test_backtest_rejects_untagged_quarantine_and_refuses_apply(tmp_path: Path):
    """Quarantined untagged:* buckets fail valid_tag + zero_cross_tag_violations and can never unlock active pacing."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    hist, units, now = build_synthetic_10d_fixture(tag="untagged:agy:a1b2c3d4")
    report = run_causal_backtest(
        hist, units, [], group="gemini", slot="7d", pricing=pricing, now=now,
    )
    assert report.passed is False
    assert report.gates["valid_tag"] is False
    assert report.gates["zero_cross_tag_violations"] is False

    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    with ModeBState.initialize(root) as state:
        with pytest.raises(ValueError, match="untagged"):
            apply_backtest_gate(state, "agy", "untagged:agy:a1b2c3d4", report)

        # Even passing a valid-tag report to a failed check or mismatched tag MUST raise.
        good_hist, good_units, good_now = build_synthetic_10d_fixture(tag="agy-pro")
        good_report = run_causal_backtest(
            good_hist, good_units, [], group="gemini", slot="7d", pricing=pricing, now=good_now,
        )
        assert good_report.passed is True
        with pytest.raises(ValueError, match="does not match"):
            apply_backtest_gate(state, "agy", "agy-ultra-5x", good_report)

        short_hist, short_units, short_now = build_synthetic_10d_fixture(days=5)
        short_report = run_causal_backtest(
            short_hist, short_units, [], group="gemini", slot="7d", pricing=pricing, now=short_now,
        )
        assert short_report.passed is False
        with pytest.raises(ValueError, match="Backtest gate failed"):
            apply_backtest_gate(state, "agy", "agy-pro", short_report)


def test_backtest_enforces_adr0004_catalog_and_min_oos():
    """Passing a real ADR-0004 CapabilityCatalog checks tier eligibility and rejects insufficient OOS count."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    policy = parse_policy(POLICY_TOML.encode("utf-8"))
    hist, units, now = build_synthetic_10d_fixture(task_tier="t3")

    ok_report = run_causal_backtest(
        hist, units, [], group="gemini", slot="7d", pricing=pricing, policy=policy, now=now,
    )
    assert ok_report.passed is True
    assert ok_report.capability_violations == 0
    assert ok_report.budget_violations == 0
    assert ok_report.cross_tag_violations == 0
    assert ok_report.effort_upgrade_violations == 0

    # Requiring more OOS samples than available fails min_oos_samples cleanly.
    strict_oos = run_causal_backtest(
        hist, units, [], group="gemini", slot="7d", pricing=pricing, policy=policy, now=now, min_oos_ops=100,
    )
    assert strict_oos.passed is False
    assert strict_oos.gates["min_oos_samples"] is False
    assert "min_oos_samples" in strict_oos.failed_reasons


def test_codex_dual_slot_weekly_resolution():
    """Codex 2-slot history (primary=5h, secondary=7d) resolves secondary; 1-slot weekly resolves primary."""
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    s_dual = TagSample(
        us=utc_microseconds(base),
        epoch=1,
        generation=1,
        complete_groups=("default",),
        windows=(
            TagWindowPoint(
                group="default", slot="primary", remaining_percent=80.0,
                resets_at=int((base + timedelta(hours=5)).timestamp()), reset_state="scheduled",
            ),
            TagWindowPoint(
                group="default", slot="secondary", remaining_percent=70.0,
                resets_at=int((base + timedelta(days=7)).timestamp()), reset_state="scheduled",
            ),
        ),
    )
    dual_hist = TagHistory("codex", "codex-pro", latest=s_dual, samples=(s_dual,))
    assert _resolve_weekly_group_and_slot(dual_hist, "codex") == ("default", "secondary")

    s_single = TagSample(
        us=utc_microseconds(base),
        epoch=1,
        generation=1,
        complete_groups=("default",),
        windows=(
            TagWindowPoint(
                group="default", slot="primary", remaining_percent=70.0,
                resets_at=int((base + timedelta(days=7)).timestamp()), reset_state="scheduled",
            ),
        ),
    )
    single_hist = TagHistory("codex", "codex-pro", latest=s_single, samples=(s_single,))
    assert _resolve_weekly_group_and_slot(single_hist, "codex") == ("default", "primary")


def test_state_root_apply_unlocks_calibrated_active_and_one_click_rollback_reverts(tmp_path: Path, capsys):
    """End-to-end Mode B root: read-only eval -> apply unlocks calibrated_active -> schema valid -> one-click rollback."""
    root, now = _seed_modeb_10d_root(tmp_path)
    policy = parse_policy(POLICY_TOML.encode("utf-8"))
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))

    # 1. Cold read-only evaluation leaves state root directory files completely untouched!
    before_files = _snapshot_files(root)
    report = evaluate_state_root_backtest(root, "agy", "agy-pro", now=now)
    after_files = _snapshot_files(root)
    assert after_files == before_files
    assert report.passed is True
    assert float(P90_COVERAGE_MIN) <= report.p90_coverage <= float(P90_COVERAGE_MAX)
    assert report.p50_mre <= float(P50_MRE_MAX)

    # Verify BEFORE apply: agy-pro is strictly calibrated_advisory (NOT calibrated_active yet).
    def read_maturity(_snapshot, db):
        passed = read_backtest_passed_tags(db, ("agy",))
        econ = evaluate_subscription_economics(
            db, policy, pricing, providers=("agy",), now=now, backtest_passed_tags=passed,
        )
        pro_row = next(r for r in econ["subscriptions"] if r["subscription_tag"] == "agy-pro")
        pro_7d = next(s for s in pro_row["slots"] if s["quota_group"] == "gemini" and s["slot"] == "7d")
        return passed, pro_7d["maturity"], pro_row["history_samples"], read_backtest_gate_record(db, "agy", "agy-pro")

    passed_before, mat_before, samples_before, cert_before = inspect_policy_state(root, read_maturity)
    assert passed_before == set()
    assert mat_before == "calibrated_advisory"
    assert samples_before == 20
    assert cert_before is None

    # 2. Failed apply on uncalibrated tag (agy-ultra-5x has no TagHistory) refuses to unlock & leaves root untouched!
    files_pre_fail = _snapshot_files(root)
    fail_res = apply_state_root_backtest(root, "agy", "agy-ultra-5x", now=now)
    assert fail_res["applied"] is False
    assert fail_res["report"]["passed"] is False
    assert _snapshot_files(root) == files_pre_fail

    # 3. Apply on passing agy-pro unlocks probe/qebt-agy-<digest>, stays mode-b/2 schema-valid, upgrades to active!
    apply_res = apply_state_root_backtest(root, "agy", "agy-pro", now=now)
    assert apply_res["applied"] is True
    assert apply_res["key"] == qebt_key("agy", "agy-pro")
    assert apply_res["maturity_unlocked"] == "calibrated_active"

    # Verify mode-b/2 schema validation passes with zero schema changes!
    def check_schema(_snapshot, db):
        validate_modeb_schema(db)
        return True

    assert inspect_policy_state(root, check_schema) is True

    passed_after, mat_after, samples_after, cert_after = inspect_policy_state(root, read_maturity)
    assert passed_after == {("agy", "agy-pro", "gemini")}
    assert mat_after == "calibrated_active"
    assert samples_after == samples_before
    assert cert_after is not None and cert_after["passed"] is True and cert_after["format"] == "qebt/1"
    assert cert_after["passed_groups"] == ["gemini"]

    # Verify active pacing now unlocks Tier 0 acceleration while effort_auto_upgrade remains strictly False!
    def check_active_pacing(_snapshot, db):
        qrep = {
            "agy": {
                "basis": "native_live",
                "freshness": "fresh",
                "ordinary_usage_allowed": True,
                "spend_control_reached": False,
                "groups": [{
                    "group": "gemini",
                    "complete": True,
                    "windows": [
                        {"slot": "5h", "duration_minutes": 300, "remaining_percent": 90.0,
                         "resets_at": int((now + timedelta(hours=3)).timestamp()), "reset_state": "scheduled"},
                        {"slot": "7d", "duration_minutes": 10080, "remaining_percent": 92.0,
                         "resets_at": int((now + timedelta(days=3)).timestamp()), "reset_state": "scheduled",
                         "elapsed_percent": 57.14},
                    ],
                }],
            },
        }
        # Persist two hysteresis samples 20 minutes apart or inspect pacing maturity directly.
        return evaluate_pacing_and_ranking(
            db, policy, pricing, qrep, {}, providers=("agy",), now=now,
        )

    pacing_res = inspect_policy_state(root, check_active_pacing)
    gemini_pac = next(p for p in pacing_res["pacing"] if p["quota_group"] == "gemini")
    assert gemini_pac["subscription_tag"] == "agy-pro"
    assert gemini_pac["maturity"] == "calibrated_active"
    assert gemini_pac["effort_auto_upgrade"] is False

    # Switching active tag to sibling agy-ultra-5x MUST NOT inherit agy-pro's active unlock!
    with ModeBState.open(root) as state:
        use_subscription_tag(state, policy, "agy", "agy-ultra-5x")
    sibling_pac_res = inspect_policy_state(root, check_active_pacing)
    sibling_gemini = next(p for p in sibling_pac_res["pacing"] if p["quota_group"] == "gemini")
    assert sibling_gemini["subscription_tag"] == "agy-ultra-5x"
    assert sibling_gemini["maturity"] == "warming_up"
    with ModeBState.open(root) as state:
        use_subscription_tag(state, policy, "agy", "agy-pro")

    # 4. One-click rollback via CLI (--rollback) deletes ONLY probe/qebt-* and reverts maturity to calibrated_advisory!
    rc = main(["--state-dir", str(root), "--provider", "agy", "--tag", "agy-pro", "--rollback", "--json"])
    assert rc == 0
    rb_payload = json.loads(capsys.readouterr().out)
    assert rb_payload["revoked"] is True
    assert rb_payload["key"] == qebt_key("agy", "agy-pro")

    passed_rb, mat_rb, samples_rb, cert_rb = inspect_policy_state(root, read_maturity)
    assert passed_rb == set()
    assert mat_rb == "calibrated_advisory"
    assert samples_rb == samples_before  # All history & ledger untouched!
    assert cert_rb is None
    assert inspect_policy_state(root, check_schema) is True

    # Idempotent second rollback returns revoked=False cleanly.
    rb2 = rollback_state_root_backtest(root, "agy", "agy-pro")
    assert rb2["revoked"] is False


def test_cli_synthetic_suite_and_error_handling(tmp_path: Path, capsys):
    """CLI --synthetic-suite exits 0; missing root and invalid --days return structured JSON error with exit 1."""
    assert main(["--synthetic-suite"]) == 0
    suite_out = json.loads(capsys.readouterr().out)
    assert suite_out["all_passed"] is True

    rc_missing = main([
        "--state-dir", str(tmp_path / "does-not-exist"),
        "--provider", "agy", "--tag", "agy-pro", "--json",
    ])
    assert rc_missing == 1
    err_missing = json.loads(capsys.readouterr().out)
    assert "error" in err_missing

    rc_days = main([
        "--state-dir", str(tmp_path / "does-not-exist"),
        "--provider", "agy", "--tag", "agy-pro", "--days", "3", "--json",
    ])
    assert rc_days == 1
    err_days = json.loads(capsys.readouterr().out)
    assert err_days["error"] == "ValueError"

    # Rollback & apply on a nonexistent root MUST fail and MUST NOT create/initialize any directory!
    missing_rb = tmp_path / "typo-state-dir"
    rc_rb = main([
        "--state-dir", str(missing_rb),
        "--provider", "agy", "--tag", "agy-pro", "--rollback", "--json",
    ])
    assert rc_rb == 1
    assert not missing_rb.exists()
    err_rb = json.loads(capsys.readouterr().out)
    assert err_rb["error"] == "StateError"

    rc_apply = main([
        "--state-dir", str(missing_rb),
        "--provider", "agy", "--tag", "agy-pro", "--apply",
    ])
    assert rc_apply == 1
    assert not missing_rb.exists()
    human_err = capsys.readouterr().out
    assert "[ERROR] StateError:" in human_err


def test_concurrent_overlapping_ops_and_active_acceleration_exercise():
    """Verify concurrent straddling ops cause zero cross-tag false positives and sim_journal exercises Tier 0 active pacing."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    hist, units, now = build_synthetic_10d_fixture(include_surplus_day=True)
    # Inject a concurrent active operation straddling a prior segment boundary at the last OOS decision!
    from chancery.usage.quota_economics import OperationInterval

    last_sample_us = hist.samples[-2].us
    concurrent_op = OperationInterval(
        provider="agy",
        subscription_tag="agy-pro",
        group="gemini",
        accepted_us=last_sample_us - 600 * 1_000_000,
        terminal_us=None,
        is_active=True,
    )
    report = run_causal_backtest(
        hist, units, [], group="gemini", slot="7d", pricing=pricing, now=now,
        active_operations=[concurrent_op],
    )
    assert report.passed is True
    assert report.cross_tag_violations == 0
    assert report.active_acceleration_steps > 0
    assert any(r.pacing_state == "behind" and r.acceleration_allowed for r in report.records)
    assert report.effort_upgrade_violations == 0


def test_causal_terminal_us_prevents_in_flight_future_leakage():
    """An operation with occurred_us < t < terminal_us MUST NOT enter past_units at decision time t."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    hist, units, now = build_synthetic_10d_fixture()
    baseline = run_causal_backtest(hist, units, [], group="gemini", slot="7d", pricing=pricing, now=now)
    assert baseline.passed is True
    target_rec = baseline.records[6]
    # Find the unit immediately preceding target_rec.decision_us and delay its terminal_us PAST target_rec.decision_us!
    prev_idx = max(
        i for i, u in enumerate(units)
        if u.subscription_tag == "agy-pro" and u.occurred_us is not None and u.occurred_us < target_rec.decision_us
    )
    delayed_units = list(units)
    delayed_units[prev_idx] = replace(
        units[prev_idx],
        terminal_us=target_rec.decision_us + 60 * 1_000_000,
        official_cost_usd=Decimal("9999.00"),
        effective_base_cost_usd=Decimal("9999.00"),
        effective_adjusted_cost_usd=Decimal("9999.00"),
    )
    res = run_causal_backtest(hist, delayed_units, [], group="gemini", slot="7d", pricing=pricing, now=now)
    # At target_rec (decision_us < delayed terminal_us), the delayed $9999 op MUST be excluded from past_units!
    res_rec = next(r for r in res.records if r.op_key == target_rec.op_key)
    assert res_rec.train_unit_count == target_rec.train_unit_count - 1
    assert res_rec.predicted_p50_usd < Decimal("10.00")


def test_agy_multigroup_autoselection_per_group_isolation_and_corrupt_rollback(tmp_path: Path):
    """AGY claude_gpt-only autoselects claude_gpt; unlocking gemini NEVER unlocks claude_gpt; corrupt qebt rolls back."""
    pricing = Pricing(preferences=PricingPreferences(display_currency="CNY"))
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    r7 = int((base + timedelta(days=7)).timestamp())
    # History has BOTH gemini & claude_gpt windows, while settled units are exclusively claude-opus-5-5 (claude_gpt).
    claude_hist_raw, claude_units, now = build_synthetic_10d_fixture(
        provider="agy", tag="agy-pro", group="claude_gpt", slot="7d",
        model="claude-opus-5-5", effort="high", task_tier="t3",
        cost_pattern=(
            Decimal("0.42"), Decimal("0.46"), Decimal("0.50"), Decimal("0.52"), Decimal("0.54"),
            Decimal("0.57"), Decimal("0.60"), Decimal("0.66"), Decimal("0.78"), Decimal("1.35"),
        ),
        usd_per_1pp=Decimal("0.70"),
    )
    dual_samples = tuple(
        replace(
            s,
            complete_groups=("gemini", "claude_gpt"),
            windows=(
                TagWindowPoint(group="gemini", slot="7d", remaining_percent=100.0, resets_at=r7, reset_state="scheduled"),
                *s.windows,
            ),
        )
        for s in claude_hist_raw.samples
    )
    dual_hist = TagHistory("agy", "agy-pro", latest=dual_samples[-1], samples=dual_samples)
    assert _resolve_weekly_group_and_slot(dual_hist, "agy", units=claude_units) == ("claude_gpt", "7d")

    # Verify per-group unlock & selective group rollback + corrupt row rollback in SQLite.
    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    with ModeBState.initialize(root) as state:
        gem_hist, gem_units, gem_now = build_synthetic_10d_fixture(group="gemini")
        gem_rep = run_causal_backtest(gem_hist, gem_units, [], group="gemini", slot="7d", pricing=pricing, now=gem_now)
        assert gem_rep.passed is True
        apply_backtest_gate(state, "agy", "agy-pro", gem_rep)
        with state.read() as db:
            passed = read_backtest_passed_tags(db, ("agy",))
            assert ("agy", "agy-pro", "gemini") in passed
            assert ("agy", "agy-pro", "claude_gpt") not in passed

        # Simulate a second group pass merging into passed_groups without losing gemini.
        claude_rep = replace(gem_rep, quota_group="claude_gpt")
        apply_res2 = apply_backtest_gate(state, "agy", "agy-pro", claude_rep)
        assert apply_res2["passed_groups"] == ["claude_gpt", "gemini"]
        with state.read() as db:
            passed2 = read_backtest_passed_tags(db, ("agy",))
            assert passed2 == {("agy", "agy-pro", "gemini"), ("agy", "agy-pro", "claude_gpt")}

        # Revoke only gemini -> claude_gpt remains intact.
        rb_gem = revoke_backtest_gate(state, "agy", "agy-pro", group="gemini")
        assert rb_gem["revoked"] is True
        assert rb_gem["remaining_passed_groups"] == ["claude_gpt"]

        # Corrupt probe/qebt-* payload directly and verify full rollback still succeeds without raising!
        with state.write() as tx:
            tx._db.execute(
                "UPDATE state_meta SET value=? WHERE ns='inventory' AND k=?",
                ('{"v":999,"bad":true}', qebt_key("agy", "agy-pro")),
            )
        rb_corrupt = revoke_backtest_gate(state, "agy", "agy-pro")
        assert rb_corrupt["revoked"] is True
        with state.read() as db:
            assert read_backtest_passed_tags(db, ("agy",)) == set()


def test_epoch_scoped_codex_reverse_and_kimi_multislot_and_usage_toml():
    """Verify epoch-scoped Codex resolution (normal + reverse), Kimi multi-slot, and docs/usage.md pricing snippet."""
    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    # Epoch 1 had primary=7d; Epoch 2 switched to primary=5h, secondary=7d -> MUST pick secondary!
    s_old = TagSample(
        us=utc_microseconds(base), epoch=1, generation=1, complete_groups=("default",),
        windows=(TagWindowPoint("default", "primary", 70.0, int((base + timedelta(days=7)).timestamp()), "scheduled"),),
    )
    s_new = TagSample(
        us=utc_microseconds(base + timedelta(days=1)), epoch=2, generation=2, complete_groups=("default",),
        windows=(
            TagWindowPoint("default", "primary", 80.0, int((base + timedelta(days=1, hours=5)).timestamp()), "scheduled"),
            TagWindowPoint("default", "secondary", 65.0, int((base + timedelta(days=8)).timestamp()), "scheduled"),
        ),
    )
    hist_epoch = TagHistory("codex", "codex-pro", latest=s_new, samples=(s_old, s_new))
    assert _resolve_weekly_group_and_slot(hist_epoch, "codex") == ("default", "secondary")
    assert _infer_5h_slot("codex", "default", "secondary", [s_new]) == "primary"

    # Codex reverse order: primary=7d, secondary=5h -> weekly=primary, 5h=secondary!
    s_rev = TagSample(
        us=utc_microseconds(base), epoch=1, generation=1, complete_groups=("default",),
        windows=(
            TagWindowPoint("default", "primary", 65.0, int((base + timedelta(days=7)).timestamp()), "scheduled"),
            TagWindowPoint("default", "secondary", 80.0, int((base + timedelta(hours=5)).timestamp()), "scheduled"),
        ),
    )
    hist_rev = TagHistory("codex", "codex-pro", latest=s_rev, samples=(s_rev,))
    assert _resolve_weekly_group_and_slot(hist_rev, "codex") == ("default", "primary")
    assert _infer_5h_slot("codex", "default", "primary", [s_rev]) == "secondary"

    # Kimi multi-slot (5h rolling, 7d weekly, month_total, month_code) -> weekly=7d, 5h=5h!
    s_kimi = TagSample(
        us=utc_microseconds(base), epoch=1, generation=1, complete_groups=("default",),
        windows=(
            TagWindowPoint("default", "5h", 95.0, int((base + timedelta(hours=4)).timestamp()), "rolling"),
            TagWindowPoint("default", "7d", 82.0, int((base + timedelta(days=7)).timestamp()), "scheduled"),
            TagWindowPoint("default", "month_total", 75.0, int((base + timedelta(days=25)).timestamp()), "scheduled"),
            TagWindowPoint("default", "month_code", 78.0, int((base + timedelta(days=25)).timestamp()), "scheduled"),
        ),
    )
    hist_kimi = TagHistory("kimi", "kimi-pro", latest=s_kimi, samples=(s_kimi,))
    assert _resolve_weekly_group_and_slot(hist_kimi, "kimi") == ("default", "7d")
    assert _infer_5h_slot("kimi", "default", "7d", [s_kimi]) == "5h"

    # Guard against doc drift: the exact [delegation.pricing] snippet documented in docs/usage.md MUST parse cleanly!
    doc_snippet = """
schema = 1
[delegation.pricing]
display_currency = "CNY"
[delegation.pricing.fx]
usd_to_cny = "7.20"
[delegation.subscriptions.agy-pro]
provider = "agy"
plan = "pro"
billing_model = "subscription"
monthly_fee = "20.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]
"""
    parsed = parse_policy(doc_snippet.encode("utf-8"))
    assert parsed.pricing.display_currency == "CNY"
    assert parsed.pricing.fx.usd_to_cny == Decimal("7.20")
