"""Wave 3F tests: unified evidence iterator, zero-delta parity, dual-scope profiles & usage_mutation_seq."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path

import pytest

from chancery.agents import subscription_tags
from chancery.common import utc_microseconds
from chancery.policy.config import Budget, PricingPreferences, parse_policy
from chancery.state.modeb_schema import validate_modeb_schema
from chancery.state.modeb_store import ModeBState, ReserveRequest, UsageUnit
from chancery.state.types import AdmissionKey
from chancery.usage.budget import cost_budget, policy_usage
from chancery.usage.evidence import (
    iter_usage_evidence,
    read_usage_mutation_seq,
    usage_fingerprint,
)
from chancery.usage.modeb import ledger_entries
from chancery.usage.pricing import Pricing
from chancery.usage.profiles import (
    QEPROF_MAX_BYTES,
    build_efficiency_profiles,
    qeprof_key,
    read_profile_cache,
    write_profile_cache,
)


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


def _add_op_and_usage(
    state: ModeBState,
    *,
    provider: str,
    req_key: str,
    model: str,
    effort: str,
    subscription_tag: str,
    task_tier: str,
    counts: dict[str, int],
    native_dt: datetime,
    task_id: str | None = None,
    business: str = "succeeded",
    active: bool = False,
    elapsed_seconds: float = 12.0,
    source_kind: str | None = None,
    unit_key: str | None = None,
):
    kind = "followup" if task_id is not None else "dispatch"
    key = AdmissionKey(provider, kind, req_key, f"{abs(hash((provider, req_key))):064x}", 2)
    selection = {
        "settings": {
            "resolved": {"model": model, "reasoning_effort": effort},
            "capability": {"task_tier": task_tier},
        },
        "route_id": None,
        "policy_revision": 1,
        "subscription_tag": subscription_tag,
    }
    req = ReserveRequest(
        key, "/tmp", "/tmp", f"instruction-{req_key}",
        task_id=task_id,
        selection=selection,
        startup={"settings": {}} if task_id is None else {},
        receipt={"status": "accepted"},
    )
    res = state.admission_store.reserve(req)
    native_us = utc_microseconds(native_dt)
    accepted_us = native_us - int(elapsed_seconds * 1_000_000)
    sk = source_kind or {
        "codex": "codex_token_usage",
        "agy": "acp_prompt_usage",
        "dsh": "dsh-v4",
        "grok": "grok-acp",
        "kimi": "kimi-wire",
    }[provider]
    with state.write(notify=False) as tx:
        op_pk = tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (res.ref.operation_id,)).fetchone()[0]
        tx._db.execute(
            "UPDATE operation SET accepted_us=?, active=?, business=?, is_current=1 WHERE id=?",
            (accepted_us, 1 if active else 0, business, op_pk),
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
                None if active else ("completed" if business == "succeeded" else "failed"),
                None if active else native_us,
                None if active else json.dumps({"v": 1, "source": "test"}),
                json.dumps({"v": 1, "final": not active}),
                json.dumps({"v": 1}),
                json.dumps({"v": 1}),
            ),
        )
        ref = res.ref.__class__(res.ref.task_id, res.ref.operation_id, turn_id, provider)
        tx.apply_usage(UsageUnit(
            stream=f"{provider}:op:{res.ref.operation_id}",
            unit_key=unit_key or f"u-{req_key}",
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
                    **({"model_calls": 1} if provider == "codex" else {}),
                },
            },
            ref=ref,
            model=model,
            native_us=native_us,
        ))
    return ref


def test_zero_delta_decimal_parity_against_usage_report_and_policy_budget(tmp_path):
    """Unified evidence iterator matches usage report and policy budget to the exact last decimal digit."""
    root, state, policy = _init_state(tmp_path)
    try:
        now = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
        # 1) Codex standard context (<272K)
        _add_op_and_usage(
            state, provider="codex", req_key="c1", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3",
            counts={"input_tokens": 100_000, "cached_input_tokens": 80_000,
                    "output_tokens": 5_000, "reasoning_tokens": 2_000, "total_tokens": 105_000},
            native_dt=now - timedelta(hours=3), elapsed_seconds=40.0,
        )
        # 2) Codex long context (>272K prompt -> 2x input, 1.5x output)
        _add_op_and_usage(
            state, provider="codex", req_key="c2", model="gpt-6.3-astra", effort="xhigh",
            subscription_tag="codex-pro", task_tier="T4",
            counts={"input_tokens": 300_000, "cached_input_tokens": 200_000,
                    "output_tokens": 10_000, "reasoning_tokens": 4_000, "total_tokens": 310_000},
            native_dt=now - timedelta(hours=2), elapsed_seconds=90.0,
        )
        # 3) DSH off-peak (Sunday 2026-12-20)
        _add_op_and_usage(
            state, provider="dsh", req_key="d1", model="deepseek-v4-pro", effort="high",
            subscription_tag="dsh-default", task_tier="T2",
            counts={"uncached_input_tokens": 50_000, "cache_read_input_tokens": 150_000,
                    "output_tokens": 4_000, "total_tokens": 204_000},
            native_dt=now - timedelta(hours=1), elapsed_seconds=15.0,
        )
        # 4) AGY on two distinct tags
        _add_op_and_usage(
            state, provider="agy", req_key="a1", model="gemini-4-neon", effort="xhigh",
            subscription_tag="agy-pro", task_tier="T3",
            counts={"input_tokens": 80_000, "cache_read_input_tokens": 60_000,
                    "uncached_input_tokens": 20_000, "output_tokens": 4_000, "total_tokens": 84_000},
            native_dt=now - timedelta(minutes=45), elapsed_seconds=20.0,
        )
        _add_op_and_usage(
            state, provider="agy", req_key="a2", model="gemini-4-neon", effort="xhigh",
            subscription_tag="agy-ultra-5x", task_tier="T3",
            counts={"input_tokens": 120_000, "cache_read_input_tokens": 90_000,
                    "uncached_input_tokens": 30_000, "output_tokens": 6_000, "total_tokens": 126_000},
            native_dt=now - timedelta(minutes=20), elapsed_seconds=25.0,
        )

        pricing = Pricing.for_state_root(root, preferences=policy.pricing)
        since_24h = utc_microseconds(now - timedelta(hours=24))
        until_now = utc_microseconds(now)

        with state.read() as db:
            validate_modeb_schema(db)
            usage = policy_usage(db, policy, now, state_root=root)

            # Check EXACT Decimal zero-delta parity per provider against BOTH policy_usage & ledger_entries!
            for prov in ("codex", "dsh", "agy"):
                units, gaps = iter_usage_evidence(
                    db, pricing, policy=policy, provider=prov, since_us=since_24h, until_us=until_now,
                )
                assert not gaps
                assert all(u.priced for u in units)
                ev_base = sum((u.effective_base_cost_usd for u in units), Decimal(0))
                ev_adj = sum((u.effective_adjusted_cost_usd for u in units), Decimal(0))
                ev_off = sum((u.official_cost_usd for u in units), Decimal(0))
                assert ev_off == ev_base

                # Compare against usage/modeb.py:ledger_entries (`usage report`)
                report_records, _, _, _ = ledger_entries(db, {"provider": prov}, pricing)
                rep_base = sum((Decimal(r["pricing"]["cost_usd"]) for r in report_records), Decimal(0))
                rep_adj = sum((Decimal(r["pricing"]["adjusted_cost_usd"]) for r in report_records), Decimal(0))
                assert ev_base == rep_base
                assert ev_adj == rep_adj

                # Compare against usage/budget.py (`policy budget` / `usage_cost`)
                if prov == "dsh":
                    win = usage["dsh"]["cost_budget"]["windows"]["7d"]
                    assert ev_base == Decimal(win["base_accounted_usd"])
                    assert ev_adj == Decimal(win["adjusted_accounted_usd"])
                else:
                    win = usage[prov]["usage_cost"]["windows"]["24h"]
                    assert ev_base == Decimal(win["base_accounted_usd"])
                    assert ev_adj == Decimal(win["adjusted_accounted_usd"])

            # Verify long_context flag on Codex c2 (>272K) vs c1 (<272K)
            codex_units, _ = iter_usage_evidence(db, pricing, policy=policy, provider="codex")
            by_model_ctx = sorted((u.input_tokens, u.long_context) for u in codex_units)
            assert by_model_ctx == [(100_000, False), (300_000, True)]
    finally:
        state.close()


def test_usage_mutation_seq_covers_inserts_and_inplace_conflicts(tmp_path):
    """usage_mutation_seq increments on both normal usage writes and in-place conflict updates."""
    root, state, policy = _init_state(tmp_path)
    try:
        now = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
        with state.read() as db:
            seq0 = read_usage_mutation_seq(db)
            fp0 = usage_fingerprint(db, providers=("codex",))
            assert seq0 == 0

        ref = _add_op_and_usage(
            state, provider="codex", req_key="conf1", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3",
            counts={"input_tokens": 50_000, "cached_input_tokens": 40_000, "output_tokens": 2_000, "total_tokens": 52_000},
            native_dt=now, unit_key="u-same",
        )
        with state.read() as db:
            seq1 = read_usage_mutation_seq(db)
            fp1 = usage_fingerprint(db, providers=("codex",))
            assert seq1 == seq0 + 1
            assert fp1 != fp0

        # Trigger an in-place UPDATE usage_ledger SET state='conflict' via disagreeing duplicate unit!
        with state.write(notify=False) as tx:
            res = tx.apply_usage(UsageUnit(
                stream=f"codex:op:{ref.operation_id}",
                unit_key="u-same",
                kind="unit",
                source_kind="codex_token_usage",
                state="settled",
                revision=1,
                counts={"input_tokens": 99_999, "cached_input_tokens": 40_000, "output_tokens": 2_000, "total_tokens": 101_999},
                basis={
                    "provider": "codex",
                    "time_basis": "native_utc",
                    "billing_dimensions": {
                        "billing_method": "api_equivalent",
                        "route": "global",
                        "tier": "standard",
                        "model_calls": 1,
                    },
                },
                ref=ref,
                model="gpt-6.3-astra",
                native_us=utc_microseconds(now),
            ))
            assert res.state == "conflict"

        with state.read() as db:
            validate_modeb_schema(db)
            seq2 = read_usage_mutation_seq(db)
            fp2 = usage_fingerprint(db, providers=("codex",))
            assert seq2 == seq1 + 1
            assert fp2 != fp1
    finally:
        state.close()


def test_dual_scope_efficiency_profiles_waste_censoring_aliases_and_override_separation(tmp_path):
    """Per-tag & cross-tag operation/lifecycle profiles handle ratios, waste, censoring, aliases & override pricing."""
    root, state, policy = _init_state(tmp_path)
    try:
        now = datetime(2026, 12, 20, 15, 0, tzinfo=UTC)
        # Task 1 (codex-pro): op 1 succeeds + followup fails (waste tracked in task_lifecycle!)
        ref1 = _add_op_and_usage(
            state, provider="codex", req_key="t1-op1", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3",
            counts={"input_tokens": 100_000, "cached_input_tokens": 80_000,
                    "output_tokens": 5_000, "reasoning_tokens": 2_500, "total_tokens": 105_000},
            native_dt=now - timedelta(minutes=30), elapsed_seconds=30.0, business="succeeded",
        )
        _add_op_and_usage(
            state, provider="codex", req_key="t1-op2", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3", task_id=ref1.task_id,
            counts={"input_tokens": 50_000, "cached_input_tokens": 40_000,
                    "output_tokens": 2_000, "reasoning_tokens": 1_000, "total_tokens": 52_000},
            native_dt=now - timedelta(minutes=25), elapsed_seconds=15.0, business="failed",
        )
        # Task 2 (codex-pro): single successful operation
        _add_op_and_usage(
            state, provider="codex", req_key="t2-op1", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3",
            counts={"input_tokens": 100_000, "cached_input_tokens": 80_000,
                    "output_tokens": 5_000, "reasoning_tokens": 2_500, "total_tokens": 105_000},
            native_dt=now - timedelta(minutes=15), elapsed_seconds=20.0, business="succeeded",
        )
        # Task 3 (codex-pro): in-flight active operation -> MUST be censored from completed lifecycle P50/P90!
        _add_op_and_usage(
            state, provider="codex", req_key="t3-op1", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3",
            counts={"input_tokens": 1_000, "cached_input_tokens": 0,
                    "output_tokens": 100, "reasoning_tokens": 0, "total_tokens": 1_100},
            native_dt=now - timedelta(minutes=1), elapsed_seconds=1.0, business="pending", active=True,
        )
        # Task 4 (agy): stamped with untagged quarantine bucket, then claimed into agy-ultra-5x via alias!
        _add_op_and_usage(
            state, provider="agy", req_key="a-untagged", model="gemini-4-neon", effort="xhigh",
            subscription_tag="untagged:agy:unassigned", task_tier="T3",
            counts={"input_tokens": 100_000, "cache_read_input_tokens": 75_000,
                    "uncached_input_tokens": 25_000, "output_tokens": 5_000, "total_tokens": 105_000},
            native_dt=now - timedelta(minutes=10), elapsed_seconds=18.0, business="succeeded",
        )
        subscription_tags.claim_untagged_bucket(
            state, policy, "agy", "untagged:agy:unassigned", "agy-ultra-5x",
            now_us=utc_microseconds(now - timedelta(minutes=5)),
        )

        # Install a local pricing-override.json (doubling gpt-6.3-astra rates) AND multiplier=2.0!
        override_path = root / "pricing-override.json"
        override_path.write_text(json.dumps({
            "schema": "agent-chancery-price-table/v1",
            "version": "2026-12-20-local-test",
            "retrieved_on": "2026-12-20",
            "sources": {"local": "https://example.invalid/local"},
            "rates": [
                {
                    "provider": "codex", "model": "gpt-6.3-astra",
                    "billing_method": "api_equivalent", "route": "global", "tier": "standard",
                    "valid_from": None, "valid_until": None, "currency": "USD", "per_tokens": 1_000_000,
                    "components": {"uncached_input_tokens": "16", "cache_read_tokens": "0.80", "output_tokens": "80"},
                    "source": "local",
                }
            ],
        }), encoding="utf-8")

        prefs = PricingPreferences(display_currency="CNY", multiplier=Decimal("2.0"))
        pricing = Pricing.for_state_root(root, preferences=prefs)
        assert "base" in pricing.versions["price_table"]

        with state.read() as db:
            prof = build_efficiency_profiles(db, pricing, policy=policy, now=now)
            assert prof["price_basis"] == "local_override"

            # Verify untagged AGY op resolved transparently to agy-ultra-5x via tag_aliases!
            agy_op = next(r for r in prof["operation"]["per_tag"] if r["provider"] == "agy")
            assert agy_op["subscription_tag"] == "agy-ultra-5x"
            assert agy_op["cache_hit_rate"] == 0.75
            assert agy_op["input_output_ratio"] == 20.0
            assert agy_op["uncached_input_output_ratio"] == 5.0

            # Verify Codex operation profile ratios & official vs effective separation:
            codex_op = next(r for r in prof["operation"]["per_tag"] if r["provider"] == "codex")
            assert codex_op["subscription_tag"] == "codex-pro"
            assert codex_op["sample_count"] == 4
            assert codex_op["reasoning_share"] == round(6_000 / 12_100, 6)
            # Effective adjusted USD = 2x (override) * 2x (multiplier) = 4x official frozen USD!
            off_usd = Decimal(codex_op["totals"]["official_usd"])
            eff_adj = Decimal(codex_op["totals"]["effective_adjusted_usd"])
            assert eff_adj == off_usd * Decimal("4")
            assert codex_op["effective_usd_per_1m_tokens"] == pytest.approx(
                codex_op["blended_api_usd_per_1m_tokens"] * 4.0, rel=1e-4,
            )

            # Verify Codex task_lifecycle: 2 completed tasks (1 succeeded, 1 failed), 1 in-flight censored!
            codex_lc = next(r for r in prof["task_lifecycle"]["per_tag"] if r["provider"] == "codex")
            assert codex_lc["sample_count"] == 2
            assert codex_lc["in_flight_censored_tasks"] == 1
            assert codex_lc["succeeded_tasks"] == 1
            assert codex_lc["failed_or_cancelled_tasks"] == 1
            assert codex_lc["mean_ops_per_task"] == 1.5
            assert Decimal(codex_lc["failed_waste_official_usd"]) > 0
            assert 0 < codex_lc["failed_waste_share"] < 1

            # Verify bounded <= 16 KiB qeprof cache write/read/invalidation!
            fp_now = prof["usage_fingerprint"]

        with state.write(notify=False) as tx:
            ok = write_profile_cache(tx, "codex", "codex-pro", prof, fingerprint_value=fp_now)
            assert ok is True

        with state.read() as db:
            validate_modeb_schema(db)
            raw = db.execute(
                "SELECT value FROM state_meta WHERE ns='inventory' AND k=?",
                (qeprof_key("codex", "codex-pro"),),
            ).fetchone()[0]
            assert len(raw.encode("utf-8")) <= QEPROF_MAX_BYTES
            assert read_profile_cache(db, "codex", "codex-pro", expected_fingerprint=fp_now) is not None
            assert read_profile_cache(db, "codex", "codex-pro", expected_fingerprint="stale-fp") is None
    finally:
        state.close()


def test_cli_usage_profiles_is_cold_read_zero_wal_writes(tmp_path, capsys):
    """chancery usage profiles runs via state/readonly.py with zero WAL mutations."""
    from chancery.cli import main

    root, state, policy = _init_state(tmp_path)
    now = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)
    _add_op_and_usage(
        state, provider="codex", req_key="cli-1", model="gpt-6.3-astra", effort="high",
        subscription_tag="codex-pro", task_tier="T3",
        counts={"input_tokens": 100_000, "cached_input_tokens": 80_000, "output_tokens": 5_000, "total_tokens": 105_000},
        native_dt=now,
    )
    state.close()

    db_file = root / "store" / "state.sqlite3"
    wal_file = root / "store" / "state.sqlite3-wal"
    before_db = (db_file.stat().st_mtime_ns, db_file.stat().st_size)
    before_wal = (wal_file.stat().st_mtime_ns, wal_file.stat().st_size) if wal_file.exists() else None

    rc = main([
        "usage", "profiles", "--state-dir", str(root),
        "--provider", "codex", "--subscription-tag", "codex-pro",
        "--currency", "USD", "--multiplier", "1.5",
    ])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema"] == "agent-chancery-efficiency-profiles/v1"
    assert payload["pricing"]["display_currency"] == "USD"
    assert len(payload["operation"]["per_tag"]) == 1
    assert payload["operation"]["per_tag"][0]["subscription_tag"] == "codex-pro"

    after_db = (db_file.stat().st_mtime_ns, db_file.stat().st_size)
    after_wal = (wal_file.stat().st_mtime_ns, wal_file.stat().st_size) if wal_file.exists() else None
    assert after_db == before_db
    assert after_wal == before_wal


def test_r1_review_fixes_cache_isolation_lifecycle_truth_conflicts_and_window_bounds(tmp_path):
    """Verify all 11 R1 review findings: qeprof isolation, task.revision fp, no-unit followups, conflicts & calendar override."""
    root, state, policy = _init_state(tmp_path)
    try:
        now = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)
        pricing = Pricing.for_state_root(root, preferences=policy.pricing)

        # 1) Blocker #3a: Task with settled op1 + ACTIVE followup op2 that has NO usage_ledger row yet -> MUST censor!
        ref_a = _add_op_and_usage(
            state, provider="codex", req_key="inflight-op1", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3",
            counts={"input_tokens": 100_000, "cached_input_tokens": 80_000, "output_tokens": 5_000, "total_tokens": 105_000},
            native_dt=now - timedelta(minutes=20), business="succeeded",
        )
        # Add active followup op2 WITHOUT usage row (marks op1 is_current=0, op2 is_current=1, active=1)
        f_key = AdmissionKey("codex", "followup", "inflight-op2", "b" * 64, 2)
        state.admission_store.reserve(ReserveRequest(
            f_key, "/tmp", "/tmp", "followup still running", task_id=ref_a.task_id,
            selection={"settings": {"resolved": {"model": "gpt-6.3-astra", "reasoning_effort": "high"}},
                       "route_id": None, "policy_revision": 1, "subscription_tag": "codex-pro"},
            startup={}, receipt={"status": "accepted"},
        ))

        # 2) Blocker #3b: Task with settled op1 + FAILED followup op2 WITHOUT usage row -> failed waste = 100% of op1!
        ref_b = _add_op_and_usage(
            state, provider="codex", req_key="fail-op1", model="gpt-6.3-astra", effort="high",
            subscription_tag="codex-pro", task_tier="T3",
            counts={"input_tokens": 50_000, "cached_input_tokens": 40_000, "output_tokens": 2_000, "total_tokens": 52_000},
            native_dt=now - timedelta(minutes=15), business="succeeded",
        )
        f2_key = AdmissionKey("codex", "followup", "fail-op2", "c" * 64, 2)
        f2_res = state.admission_store.reserve(ReserveRequest(
            f2_key, "/tmp", "/tmp", "followup failed early", task_id=ref_b.task_id,
            selection={"settings": {"resolved": {"model": "gpt-6.3-astra", "reasoning_effort": "high"}},
                       "route_id": None, "policy_revision": 1, "subscription_tag": "codex-pro"},
            startup={}, receipt={"status": "accepted"},
        ))
        with state.write(notify=False) as tx:
            tx._db.execute(
                "UPDATE operation SET active=0, business='failed' WHERE operation_id=?",
                (f2_res.ref.operation_id,),
            )

        # 3) Blocker #3c: Cross-tag followup on same task_id (agy-pro op1 + agy-ultra-5x op2) -> strictly isolated in per_tag!
        ref_c = _add_op_and_usage(
            state, provider="agy", req_key="xtag-1", model="gemini-4-neon", effort="xhigh",
            subscription_tag="agy-pro", task_tier="T3",
            counts={"input_tokens": 100_000, "cache_read_input_tokens": 50_000,
                    "uncached_input_tokens": 50_000, "output_tokens": 5_000, "total_tokens": 105_000},
            native_dt=now - timedelta(minutes=12), business="succeeded",
        )
        _add_op_and_usage(
            state, provider="agy", req_key="xtag-2", model="gemini-4-neon", effort="xhigh",
            subscription_tag="agy-ultra-5x", task_tier="T3", task_id=ref_c.task_id,
            counts={"input_tokens": 200_000, "cache_read_input_tokens": 100_000,
                    "uncached_input_tokens": 100_000, "output_tokens": 10_000, "total_tokens": 210_000},
            native_dt=now - timedelta(minutes=10), business="succeeded",
        )

        # 4) Major #5: Conflict unit row MUST NOT leak counters into ratios/totals!
        ref_conf = _add_op_and_usage(
            state, provider="codex", req_key="conf-leak", model="gpt-6.3-astra", effort="low",
            subscription_tag="codex-pro", task_tier="T1",
            counts={"input_tokens": 999_000, "cached_input_tokens": 0, "output_tokens": 1_000, "total_tokens": 1_000_000},
            native_dt=now - timedelta(minutes=8), unit_key="u-conflict",
        )
        with state.write(notify=False) as tx:
            tx.apply_usage(UsageUnit(
                stream=f"codex:op:{ref_conf.operation_id}",
                unit_key="u-conflict", kind="unit", source_kind="codex_token_usage", state="settled", revision=1,
                counts={"input_tokens": 111_000, "cached_input_tokens": 0, "output_tokens": 1_000, "total_tokens": 112_000},
                basis={"provider": "codex", "time_basis": "native_utc",
                       "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard", "model_calls": 1}},
                ref=ref_conf, model="gpt-6.3-astra", native_us=utc_microseconds(now - timedelta(minutes=8)),
            ))

        # 5) Minor #8: Grok >200K aggregate MUST NOT be flagged long_context!
        _add_op_and_usage(
            state, provider="grok", req_key="g1", model="grok-4.6", effort="high",
            subscription_tag="grok-default", task_tier="T2",
            counts={"input_tokens": 250_000, "cache_read_input_tokens": 100_000,
                    "uncached_input_tokens": 150_000, "output_tokens": 5_000, "total_tokens": 255_000},
            native_dt=now - timedelta(minutes=5), business="succeeded",
        )

        with state.read() as db:
            # Major #4: Inverted window returns empty.
            u_inv, g_inv = iter_usage_evidence(db, pricing, since_us=200, until_us=100)
            assert u_inv == [] and g_inv == []

            # Blocker #2: usage_fingerprint changes with window bounds & task.revision!
            fp_all = usage_fingerprint(db, providers=("codex",), pricing=pricing, policy=policy)
            fp_win = usage_fingerprint(db, providers=("codex",), pricing=pricing, policy=policy, since_us=100, until_us=200)
            assert fp_all != fp_win

            prof = build_efficiency_profiles(db, pricing, policy=policy, now=now)
            # Blocker #3a & #3b: codex-pro T3 has 1 censored in-flight task (ref_a) and 1 failed task (ref_b)!
            codex_t3 = next(r for r in prof["task_lifecycle"]["per_tag"]
                            if r["provider"] == "codex" and r["task_tier"] == "T3")
            assert codex_t3["in_flight_censored_tasks"] == 1
            assert codex_t3["succeeded_tasks"] == 0
            assert codex_t3["failed_or_cancelled_tasks"] == 1
            assert codex_t3["failed_waste_share"] == 1.0

            # Blocker #3c: agy-pro and agy-ultra-5x per_tag lifecycles are strictly isolated!
            agy_pro_lc = next(r for r in prof["task_lifecycle"]["per_tag"] if r["subscription_tag"] == "agy-pro")
            agy_ultra_lc = next(r for r in prof["task_lifecycle"]["per_tag"] if r["subscription_tag"] == "agy-ultra-5x")
            assert agy_pro_lc["totals"]["total_tokens"] == 105_000
            assert agy_ultra_lc["totals"]["total_tokens"] == 210_000

            # Major #5: Conflict unit row contributes 0 unverified tokens!
            conf_op = next(r for r in prof["operation"]["per_tag"] if r["provider"] == "codex" and r["effort"] == "low")
            assert conf_op["totals"]["total_tokens"] == 0
            assert conf_op["tokens"] is None
            assert conf_op["long_context_share"] == 0.0

            # Minor #8: Grok aggregate is never flagged long_context.
            grok_op = next(r for r in prof["operation"]["per_tag"] if r["provider"] == "grok")
            assert grok_op["long_context_share"] == 0.0

            # Minor #10: Censored-only lifecycle bucket has uniform complete schema keys!
            ref_only_active = _add_op_and_usage(
                state, provider="kimi", req_key="k-active", model="kimi-code/k3.1-pro", effort="high",
                subscription_tag="kimi-default", task_tier="T2",
                counts={"input_tokens": 10_000, "cache_read_input_tokens": 0,
                        "uncached_input_tokens": 10_000, "output_tokens": 1_000, "total_tokens": 11_000},
                native_dt=now - timedelta(minutes=1), business="pending", active=True,
            )
            del ref_only_active

        # Re-read after adding active kimi task
        with state.read() as db:
            prof2 = build_efficiency_profiles(db, pricing, policy=policy, now=now)
            kimi_lc = next(r for r in prof2["task_lifecycle"]["per_tag"] if r["provider"] == "kimi")
            assert kimi_lc["in_flight_censored_tasks"] == 1
            for req_key in ("priced_count", "unpriced_count", "totals", "failed_waste_display_cost", "cache_hit_rate"):
                assert req_key in kimi_lc

            # Blocker #2: Mutating task.revision without touching usage_ledger MUST change usage_fingerprint!
            fp_before_rev = usage_fingerprint(db, providers=("codex",), pricing=pricing, policy=policy)

        with state.write(notify=False) as tx:
            tx._db.execute("UPDATE task SET revision = revision + 1 WHERE task_id = ?", (ref_a.task_id,))
            # Blocker #1: write_profile_cache MUST strictly filter to (provider, tag)!
            write_profile_cache(tx, "codex", "codex-pro", prof2, fingerprint_value=prof2["usage_fingerprint"])

        with state.read() as db:
            fp_after_rev = usage_fingerprint(db, providers=("codex",), pricing=pricing, policy=policy)
            assert fp_after_rev != fp_before_rev

            cached = read_profile_cache(db, "codex", "codex-pro", expected_fingerprint=prof2["usage_fingerprint"])
            assert cached is not None
            assert all(r["provider"] == "codex" and r["subscription_tag"] == "codex-pro" for r in cached["operation"])
            assert all(r["provider"] == "codex" and r["subscription_tag"] == "codex-pro" for r in cached["task_lifecycle"])
            assert cached["truncated"] is False

        # Major #7: Custom calendar file marks price_basis='local_override'!
        cal_path = root / "custom-calendar.json"
        cal_path.write_text(json.dumps({
            "schema": "agent-chancery-calendar/v1",
            "version": "2026-12-20-custom-cal",
            "retrieved_on": "2026-12-20",
            "sources": {"local": "https://example.invalid/cal"},
            "timezone": "Asia/Shanghai",
            "years": [2026],
            "holidays": [],
            "peak_windows": [{"weekdays": [0, 1, 2, 3, 4, 5, 6], "start": "00:00", "end": "23:59"}],
        }), encoding="utf-8")
        cal_pricing = Pricing.for_state_root(root, calendar_file=cal_path, preferences=policy.pricing)
        with state.read() as db:
            cal_prof = build_efficiency_profiles(db, cal_pricing, policy=policy, now=now)
            assert cal_prof["price_basis"] == "local_override"
    finally:
        state.close()
