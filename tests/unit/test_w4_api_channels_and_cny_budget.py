"""Comprehensive Wave 4 regression tests for PAYG API channels, multiplier accounting,
native CNY budgets, 2027 DeepSeek calendar, missing-log estimation, and shared cash holds.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from chancery.agents import api_channels
from chancery.agents.api_channels import (
    ChannelObservation,
    bind_channel_fingerprint,
    canonical_endpoint_identity,
    channel_fingerprint,
    channel_projection,
    ensure_tariff_and_price_snapshots,
    read_channel_registry,
    record_durable_claim,
    resolve_dispatch_channel,
    state_root_salt,
    switch_channel,
)
from chancery.common import ToolError, utc_microseconds
from chancery.policy import gate
from chancery.policy.capabilities import RouteCandidate, SelectionRequest
from chancery.policy.config import FX, InvalidPolicy, PricingPreferences, parse_policy
from chancery.policy.pacing import rank_candidates_with_pacing
from chancery.policy.store import load_policy_snapshot, publish_policy
from chancery.state.generation import open_state
from chancery.state.maintenance import reconcile_quota_journals
from chancery.state.modeb_schema import load_json, read_meta, schema_digest, validate_modeb_schema
from chancery.state.modeb_store import (
    AdmissionKey,
    ReserveRequest,
    UsageUnit,
    WriteEvidence,
    read_usage_basis,
)
from chancery.tasks.modeb import ModeBTaskService
from chancery.usage.budget import cost_budget, policy_usage
from chancery.usage.cash import resolve_cash_contribution
from chancery.usage.cash_reservations import (
    MAX_CASH_HOLDS,
    cash_journal_key,
    is_operation_monetarily_complete,
    mark_cash_unresolved_for_op,
    read_cash_journal,
    release_cash_for_op,
    reserve_cash_hold,
    resolve_cash_exposure_manually,
    restore_cash_live_for_op,
    summarize_cash_exposure,
)
from chancery.usage.estimator import EstimatorCorpus, _prior_baseline_detailed
from chancery.usage.modeb import provider_cost_rows
from chancery.usage.pricing import Pricing, aggregate


EXPECTED_MODEB2_DIGEST = "8c763e8586e290ec9122ce9269b6afa947c411cf626878564d021f3199a579f5"

BASE_POLICY_TOML = """\
schema = 1

[permissions]
codex = { allowed = ["native/native"], default = "native/native" }
dsh = { allowed = ["auto-approve"], default = "auto-approve" }
grok = { allowed = ["full-access"], default = "full-access" }

[defaults.dsh]
model = "deepseek-v4-flash"

[defaults.grok]
model = "grok-4.6"

[delegation.pricing]
display_currency = "CNY"

[delegation.budget.grok]
max_cost_cny_month = "100.00"
max_cost_cny_7d = "50.00"
cost_basis = "adjusted"
timezone = "Asia/Shanghai"

[delegation.api_channels.grok]
default_tag = "primary"

[delegation.api_channels.grok.profiles.primary]
kind = "third_party"
display_name = "Grok 主力渠道"
pricing_mode = "cny_per_official_usd"
multiplier = "0.03"

[delegation.api_channels.grok.profiles.backup]
kind = "third_party"
display_name = "Grok 备用渠道"
pricing_mode = "cny_per_official_usd"
multiplier = "0.10"

[delegation.budget.dsh]
max_cost_cny_month = "100.00"
max_cost_cny_7d = "50.00"
cost_basis = "adjusted"
timezone = "Asia/Shanghai"

[delegation.api_channels.dsh]
default_tag = "official"

[delegation.api_channels.dsh.profiles.official]
kind = "official"
display_name = "DeepSeek 官方 API"
pricing_mode = "official_cny_table"
"""


def _init_state(tmp_path: Path, policy_text: str = BASE_POLICY_TOML):
    from chancery.policy.store import read_file

    root = tmp_path / "state"
    state = open_state(root)
    existing = read_file(root)
    publish_policy(
        state,
        policy_text.encode("utf-8"),
        expected_revision=existing.revision if existing is not None else None,
        source="test",
    )
    with state.read() as db:
        snap = load_policy_snapshot(root, db)
    return root, state, snap


def _insert_completed_op(
    tx,
    *,
    provider: str,
    op_id: str,
    task_id: str,
    turn_id: str,
    now_us: int,
    selection: dict,
    active: int = 0,
):
    tx._db.execute(
        "INSERT INTO task(task_id, provider, workspace, project_key, created_us, revision, owner_epoch, startup, head) "
        "VALUES(?, ?, '/tmp/ws', '/tmp/ws', ?, 1, 1, '{\"v\":1}', '{\"v\":1}')",
        (task_id, provider, now_us),
    )
    task_pk = tx._db.execute("SELECT id FROM task WHERE task_id=?", (task_id,)).fetchone()[0]
    tx._db.execute(
        "INSERT INTO operation(operation_id, task, provider, kind, request_key, fingerprint, fingerprint_version, "
        "accepted_us, prompt, context, is_current, active, selection, receipt, business, facts) "
        "VALUES(?, ?, ?, 'dispatch', ?, ?, 2, ?, 'p', '', 1, ?, ?, '{\"v\":1}', 'succeeded', '{\"v\":1}')",
        (op_id, task_pk, provider, f"rk-{op_id}", b"\x01" * 32, now_us, active, json.dumps(selection)),
    )
    op_pk = tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (op_id,)).fetchone()[0]
    cap_state = "held" if active else "released"
    tx._db.execute(
        "INSERT INTO capacity(op, started_us, state, released_us, basis, proof, caller_key, granularity) "
        "VALUES(?, ?, ?, ?, ?, ?, 'lead', 'session')",
        (
            op_pk, now_us, cap_state,
            None if active else now_us,
            None if active else "native_terminal",
            None if active else '{"v":1}',
        ),
    )
    tx._db.execute(
        "INSERT INTO turn(op, turn_id, connection_id, owner_epoch, prompt_seq, binding, config, terminal_kind, "
        "terminal_us, terminal_basis, attribution, progress, transcript) "
        "VALUES(?, ?, 'c1', 1, 1, '{\"v\":1,\"session_id\":\"sess-test\"}', '{\"v\":1}', 'completed', ?, '{\"v\":1}', "
        "'{\"v\":1,\"final\":true}', '{\"v\":1}', '{\"v\":1}')",
        (op_pk, turn_id, now_us),
    )
    return op_pk


def test_modeb2_schema_digest_invariance_and_config_validation(tmp_path: Path):
    """mode-b/2 schema_digest MUST NOT change, and strict pricing_mode / currency validation must hold."""
    assert schema_digest() == EXPECTED_MODEB2_DIGEST
    root, state, snap = _init_state(tmp_path)
    try:
        with state.read() as db:
            validate_modeb_schema(db)

        policy = snap.document
        assert policy.billing_model_for("grok") == "payg"
        assert policy.billing_model_for("dsh") == "payg"
        assert policy.billing_model_for("codex") == "subscription"
        assert policy.budget["grok"].max_cost_cny_month == Decimal("100.00")
        assert policy.budget["grok"].max_cost_cny_7d == Decimal("50.00")
        assert policy.budget["grok"].cost_basis == "adjusted"

        # Reject official_cny_table on third_party OR with multiplier.
        with pytest.raises(InvalidPolicy):
            parse_policy(BASE_POLICY_TOML.replace('kind = "official"', 'kind = "third_party"').encode())
        with pytest.raises(InvalidPolicy):
            parse_policy(
                BASE_POLICY_TOML.replace(
                    'pricing_mode = "official_cny_table"',
                    'pricing_mode = "official_cny_table"\nmultiplier = "1.0"',
                ).encode()
            )
        # Reject cost_basis = "base" when CNY budget or api_channels is configured.
        with pytest.raises(InvalidPolicy):
            parse_policy(BASE_POLICY_TOML.replace('cost_basis = "adjusted"', 'cost_basis = "base"', 1).encode())
        # Reject mixing USD and CNY in the same period.
        with pytest.raises(InvalidPolicy):
            parse_policy(
                BASE_POLICY_TOML.replace(
                    'max_cost_cny_month = "100.00"',
                    'max_cost_cny_month = "100.00"\nmax_cost_usd_month = "20.00"',
                    1,
                ).encode()
            )
        # Reject >2 decimal places on CNY budget limit.
        with pytest.raises(InvalidPolicy):
            parse_policy(BASE_POLICY_TOML.replace('max_cost_cny_month = "100.00"', 'max_cost_cny_month = "100.005"', 1).encode())
        # pay_as_you_go normalizes to payg and cross-provider subscription tag collision is prevented.
        cross_toml = """\
schema = 1
[delegation.subscriptions.shared-sub]
provider = "codex"
billing_model = "subscription"
plan = "plus"
[delegation.subscriptions.payg-sub]
provider = "dsh"
billing_model = "pay_as_you_go"
plan = "payg"
"""
        cross_pol = parse_policy(cross_toml.encode())
        assert cross_pol.billing_model_for("dsh", tag="shared-sub") == "payg"
        assert cross_pol.billing_model_for("dsh", tag="payg-sub") == "payg"
        assert cross_pol.billing_model_for("codex", tag="shared-sub") == "subscription"
    finally:
        state.close()


def test_mixed_grok_channels_zero_fx_math_and_immutable_frozen_ledger(tmp_path: Path):
    """Primary 0.03x ($10 -> ¥0.30) + Backup 0.10x ($10 -> ¥1.00) = ¥1.30 (ZERO FX), immutable across edits."""
    root, state, snap = _init_state(tmp_path)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        now = datetime(2026, 12, 21, 8, 0, tzinfo=UTC)
        now_us = utc_microseconds(now)

        # Grok 4.6 official rate: $2/1M uncached input, $10/1M output -> 5M uncached input = $10.00 official USD!
        grok_parts = {"input_tokens": 5_000_000, "uncached_input_tokens": 5_000_000, "cache_read_input_tokens": 0, "output_tokens": 0, "total_tokens": 5_000_000}
        grok_basis = {"provider": "grok", "time_basis": "native_utc",
                      "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}}

        with state.write(notify=False) as tx:
            p_dec = resolve_dispatch_channel(tx._db, policy, "grok", pricing=pricing)
            assert p_dec.tag == "primary" and p_dec.multiplier == Decimal("0.03")
            ensure_tariff_and_price_snapshots(tx, "grok", policy.api_channels["grok"].profiles["primary"], pricing, observed_us=now_us)
            op1_pk = _insert_completed_op(
                tx, provider="grok", op_id="op-g1", task_id="t-g1", turn_id="turn-g1", now_us=now_us,
                selection={"api_channel": p_dec.to_selection_stamp(model="grok-4.6")},
            )
            ref1 = SimpleNamespace(task_id="t-g1", operation_id="op-g1", turn_id="turn-g1", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:s1", unit_key="u1", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=grok_basis, ref=ref1, model="grok-4.6", native_us=now_us,
            ))

            # Switch to backup (0.10 multiplier) and settle Op 2 ($10.00 official -> ¥1.00)!
            reg, err = switch_channel(tx, policy, "grok", "backup", now_us=now_us + 1000)
            assert err is None and reg.active_tag == "backup"
            b_dec = resolve_dispatch_channel(tx._db, policy, "grok", pricing=pricing)
            assert b_dec.tag == "backup" and b_dec.multiplier == Decimal("0.10")
            ensure_tariff_and_price_snapshots(tx, "grok", policy.api_channels["grok"].profiles["backup"], pricing, observed_us=now_us + 1000)
            _insert_completed_op(
                tx, provider="grok", op_id="op-g2", task_id="t-g2", turn_id="turn-g2", now_us=now_us + 2000,
                selection={"api_channel": b_dec.to_selection_stamp(model="grok-4.6")},
            )
            ref2 = SimpleNamespace(task_id="t-g2", operation_id="op-g2", turn_id="turn-g2", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:s2", unit_key="u2", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=grok_basis, ref=ref2, model="grok-4.6", native_us=now_us + 2000,
            ))

            # Replay same revision raw evidence (without `pricing`) MUST return idempotent without conflict!
            replay = tx.apply_usage(UsageUnit(
                stream="grok:s1", unit_key="u1", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=grok_basis, ref=ref1, model="grok-4.6", native_us=now_us,
            ))
            assert replay.state == "settled" and replay.applied is False

            # Conflicting settled pricing evidence at revision + 1 MUST enter conflict!
            conflict = tx.apply_usage(UsageUnit(
                stream="grok:s1", unit_key="u1", kind="unit", source_kind="grok-acp", state="settled",
                revision=2, counts=grok_parts, basis=grok_basis, ref=ref1, model="grok-4.6", native_us=now_us + 9999,
            ))
            assert conflict.state == "conflict"
            # Restore settled state for budget check below (verify original pricing was frozen before conflict).
            tx._db.execute("UPDATE usage_ledger SET state='settled' WHERE op=?", (op1_pk,))

        # Mutate live policy multiplier on primary to 0.50 AND change display FX to 9.9999!
        mutated_toml = BASE_POLICY_TOML.replace('multiplier = "0.03"', 'multiplier = "0.50"')
        mutated_policy = parse_policy(mutated_toml.encode())
        with state.read() as db:
            validate_modeb_schema(db)
            alt_fx_prefs = PricingPreferences(display_currency="CNY", fx=FX(usd_to_cny=Decimal("9.9999")))
            rep = cost_budget(db, mutated_policy.budget["grok"], now + timedelta(seconds=1), provider="grok", preferences=alt_fx_prefs, policy=mutated_policy)
            assert rep is not None
            month = rep["windows"]["month"]
            w7d = rep["windows"]["7d"]
            # Frozen history MUST remain ¥0.30 + ¥1.00 = ¥1.30 despite multiplier edit and FX change!
            assert Decimal(month["grounded_amount"]) == Decimal("1.30")
            assert Decimal(month["accounted_amount"]) == Decimal("1.30")
            assert Decimal(month["limit_amount"]) == Decimal("100.00")
            assert Decimal(w7d["limit_amount"]) == Decimal("50.00")
            assert month["budget_currency"] == "CNY"
            # Ratio-invariance between native CNY and compatible USD fields under ANY display FX!
            cny_ratio = Decimal(month["accounted_amount"]) / Decimal(month["limit_amount"])
            usd_ratio = Decimal(month["accounted_usd"]) / Decimal(month["limit_usd"])
            assert abs(cny_ratio - usd_ratio) < Decimal("0.000001")
            bd = {item["tag"]: Decimal(item["cash_cny"]) for item in month["channel_breakdown"]}
            assert bd == {"primary": Decimal("0.30"), "backup": Decimal("1.00")}

            # Order-independent aggregate() over frozen CNY prices.
            p1 = {"currency": "USD", "retrieved_on": "2026-12-15", "cost_usd": "10", "reported_cost_usd": "10",
                  "adjusted_cost_usd": "10", "reported_adjusted_cost_usd": "10", "cost_multiplier": "1.0",
                  "multiplier_source": "builtin", "cash_cost_cny": "0.30", "cash_currency": "CNY",
                  "fx_rate": "6.6808", "display_currency": "CNY", "unknown_limits": []}
            p2 = {"currency": "USD", "retrieved_on": "2026-12-15", "cost_usd": "10", "reported_cost_usd": "10",
                  "adjusted_cost_usd": "10", "reported_adjusted_cost_usd": "10", "cost_multiplier": "1.0",
                  "multiplier_source": "builtin", "cash_cost_cny": "1.00", "cash_currency": "CNY",
                  "fx_rate": "7.2000", "display_currency": "CNY", "unknown_limits": []}
            agg_fwd = aggregate([p1, p2], preferences=alt_fx_prefs)
            agg_rev = aggregate([p2, p1], preferences=alt_fx_prefs)
            assert Decimal(agg_fwd["booked_cash_cny"]) == Decimal("1.30")
            assert agg_fwd["booked_cash_cny"] == agg_rev["booked_cash_cny"]
    finally:
        state.close()


def test_deepseek_official_cny_table_2027_holidays_and_ungrounded_gap_estimation(tmp_path: Path):
    """DeepSeek official_cny_table uses official CNY rates (2027 holidays 50% off),
    and completed ops with missing native logs use historical op mean without stalling auto dispatch!
    """
    root, state, snap = _init_state(tmp_path)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)

        # 2027-01-04 10:00 CST (workday peak): deepseek-v4-flash 1M uncached input = ¥2.00 exact!
        peak_2027 = datetime(2027, 1, 4, 2, 0, tzinfo=UTC)
        # 2027-02-08 10:00 CST (Spring Festival statutory holiday -> off-peak 50% off): 1M uncached = ¥1.00 exact!
        holiday_2027 = datetime(2027, 2, 8, 2, 0, tzinfo=UTC)
        parts_1m = {"input_tokens": 1_000_000, "uncached_input_tokens": 1_000_000, "cache_read_tokens": 0, "output_tokens": 0, "total_tokens": 1_000_000}
        dims = {"billing_method": "api_equivalent", "route": "standard"}

        q_peak = pricing.price_official_cny("dsh", "deepseek-v4-flash", peak_2027, parts_1m, dims)
        q_hol = pricing.price_official_cny("dsh", "deepseek-v4-flash", holiday_2027, parts_1m, dims)
        assert Decimal(q_peak["cost_cny"]) == Decimal("2.00") and q_peak["time_tier"] == "peak"
        assert Decimal(q_hol["cost_cny"]) == Decimal("1.00") and q_hol["time_tier"] == "off_peak"

        # Seed 4 grounded completed DSH ops (each ¥2.00 at 2027 peak -> ¥8.00 grounded)
        # + 1 completed old DSH op with missing native log (`scan` unknown/no_native_source).
        now = datetime(2027, 1, 4, 3, 0, tzinfo=UTC)
        peak_us = utc_microseconds(peak_2027)
        dsh_basis = {"provider": "dsh", "time_basis": "native_utc",
                     "billing_dimensions": {"billing_method": "api_equivalent", "route": "standard"}}
        with state.write(notify=False) as tx:
            d_dec = resolve_dispatch_channel(tx._db, policy, "dsh", pricing=pricing)
            assert d_dec.kind == "official" and d_dec.pricing_mode == "official_cny_table"
            ensure_tariff_and_price_snapshots(tx, "dsh", policy.api_channels["dsh"].profiles["official"], pricing, observed_us=peak_us)
            for i in range(4):
                _insert_completed_op(
                    tx, provider="dsh", op_id=f"op-d{i}", task_id=f"t-d{i}", turn_id=f"turn-d{i}",
                    now_us=peak_us + i * 1000,
                    selection={"api_channel": d_dec.to_selection_stamp(model="deepseek-v4-flash")},
                )
                ref = SimpleNamespace(task_id=f"t-d{i}", operation_id=f"op-d{i}", turn_id=f"turn-d{i}", provider="dsh")
                dsh_unit_counts = {"input_tokens": 1_000_000, "uncached_input_tokens": 1_000_000, "cache_read_input_tokens": 0, "output_tokens": 0, "total_tokens": 1_000_000}
                tx.apply_usage(UsageUnit(
                    stream=f"dsh:s{i}", unit_key=f"u{i}", kind="unit", source_kind="dsh-v4", state="settled",
                    revision=1, counts=dsh_unit_counts, basis=dsh_basis, ref=ref, model="deepseek-v4-flash", native_us=peak_us + i * 1000,
                ))
            # 5th completed op: missing native log (`scan` unknown/no_native_source)!
            _insert_completed_op(
                tx, provider="dsh", op_id="op-d-missing", task_id="t-d-missing", turn_id="turn-d-missing",
                now_us=peak_us + 9000,
                selection={"api_channel": d_dec.to_selection_stamp(model="deepseek-v4-flash")},
            )
            ref_m = SimpleNamespace(task_id="t-d-missing", operation_id="op-d-missing", turn_id="turn-d-missing", provider="dsh")
            tx.apply_usage(UsageUnit(
                stream="dsh:missing", unit_key="scan-missing", kind="scan", source_kind="dsh-v4", state="unknown",
                revision=1, counts={}, basis={"provider": "dsh", "reason": "no_native_source"}, ref=ref_m, native_us=peak_us + 9000,
            ))

        with state.read() as db:
            rep = cost_budget(db, policy.budget["dsh"], now, provider="dsh", policy=policy)
            assert rep is not None
            m = rep["windows"]["month"]
            assert Decimal(m["grounded_amount"]) == Decimal("8.00")
            assert Decimal(m["estimated_ungrounded_amount"]) == Decimal("2.00")
            assert Decimal(m["accounted_amount"]) == Decimal("10.00")
            assert m["ungrounded_op_count"] == 1
            assert m["ungrounded_warning"] is True
            assert m["ungrounded_estimation_basis"] == "historical_op_mean"
            assert m["state"] == "ok"
            assert m["coverage"] == "estimated_gaps"

            # gate.candidate MUST keep dsh healthy & dispatchable (NOT demoted to "unknown"!).
            usage = policy_usage(db, policy, now, providers=("dsh",), state_root=root)
            cand = gate.candidate("dsh", "deepseek-v4-flash", "medium", {}, usage["dsh"], policy.budget["dsh"], now=now.timestamp())
            assert cand.eligible is True
            assert cand.quota_state == "healthy"
            assert cand.remaining_percent is not None and cand.remaining_percent > 75.0
    finally:
        state.close()


def test_cc_switch_quarantine_conflict_zero_pii_and_two_step_claim(tmp_path: Path):
    """CC Switch fingerprints store ZERO raw card names/IDs; unbound new card quarantines safely;
    conflict fails closed; historical claim NEVER switches active channel.
    """
    root, state, snap = _init_state(tmp_path)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        now_us = utc_microseconds(datetime(2026, 12, 21, 9, 0, tzinfo=UTC))

        # Endpoint canonicalizer strips credentials/query/secrets.
        assert canonical_endpoint_identity("https://API.Relay.Example.com/v1") == "https://api.relay.example.com:443/v1"
        assert canonical_endpoint_identity("https://user:pass@example.com/v1") is None
        assert canonical_endpoint_identity("https://relay.example.com/v1?api_key=sk-123") is None
        assert canonical_endpoint_identity("https://relay.example.com/sk-secret123") is None

        with state.read() as db:
            salt = state_root_salt(db)
        fp_primary = channel_fingerprint(salt, "grok", "cc_switch", "grokbuild:card-secret-primary")
        fp_backup = channel_fingerprint(salt, "grok", "cc_switch", "grokbuild:card-secret-backup")
        fp_new = channel_fingerprint(salt, "grok", "cc_switch", "grokbuild:card-secret-brand-new")
        fp_ep_backup = channel_fingerprint(salt, "grok", "endpoint", "https://backup.relay:443/v1")

        obs_primary = ChannelObservation("cc_switch", fp_primary, fp_primary[:10])
        obs_new = ChannelObservation("cc_switch", fp_new, fp_new[:10])
        obs_ep_backup = ChannelObservation("endpoint", fp_ep_backup, fp_ep_backup[:10])

        with state.write(notify=False) as tx:
            reg, err = bind_channel_fingerprint(tx, policy, "grok", "primary", obs_primary, now_us=now_us)
            assert err is None and reg.generation == 1
            reg, err = bind_channel_fingerprint(tx, policy, "grok", "backup", obs_ep_backup, expected_generation=1, now_us=now_us + 1)
            assert err is None and reg.generation == 2

            # Matching CC Switch card resolves to primary.
            dec_match = resolve_dispatch_channel(tx._db, policy, "grok", observations=[obs_primary], pricing=pricing)
            assert dec_match.status == "matched" and dec_match.tag == "primary"

            # Unbound brand-new CC Switch card -> quarantined (never misattributed to 0.03x primary!).
            dec_new = resolve_dispatch_channel(tx._db, policy, "grok", observations=[obs_new], pricing=pricing)
            assert dec_new.status == "quarantined" and dec_new.tag == f"unchanneled:grok:{fp_new[:10]}"

            # Contradictory CC Switch (primary) vs endpoint (backup) -> conflict!
            dec_conflict = resolve_dispatch_channel(
                tx._db, policy, "grok", observations=[obs_primary, obs_ep_backup], pricing=pricing,
            )
            assert dec_conflict.status == "conflict" and dec_conflict.conflict_reason is not None

            # Verify conservative official retail CNY hold on quarantined channel (NOT 1.0x!).
            corpus = EstimatorCorpus([])
            est_quar = corpus.estimate(
                provider="grok", subscription_tag="grok-default", model="grok-4.6", effort=None,
                task_tier="T2", billing_model="payg", channel_decision=dec_new, pricing=pricing, policy=policy,
                now_us=now_us,
            )
            est_primary = corpus.estimate(
                provider="grok", subscription_tag="grok-default", model="grok-4.6", effort=None,
                task_tier="T2", billing_model="payg", channel_decision=dec_match, pricing=pricing, policy=policy,
                now_us=now_us,
            )
            assert est_quar.cash_p90_cny is not None and est_primary.cash_p90_cny is not None
            # Quarantined hold uses >= FX (~6.68 CNY/USD), which is > 200x higher than 0.03x primary!
            assert est_quar.cash_p90_cny >= est_quar.p90_usd * pricing.preferences.fx.usd_to_cny
            assert est_quar.cash_p90_cny > est_primary.cash_p90_cny * Decimal("100")

            # Historical claim persists in probe/chclaim-* and NEVER changes active_tag!
            switch_channel(tx, policy, "grok", "primary", now_us=now_us + 2)
            gen_before = read_channel_registry(tx._db, "grok").generation
            claim, err = record_durable_claim(
                tx, policy, "grok", dec_new.tag, "backup", expected_generation=gen_before, now_us=now_us + 3,
            )
            assert err is None and claim is not None
            assert read_channel_registry(tx._db, "grok").active_tag == "primary"

            # Zero-PII assertion: raw secret card IDs NEVER appear in state_meta or channel_projection!
            all_meta = json.dumps(
                [r[0] for r in tx._db.execute("SELECT value FROM state_meta WHERE ns='inventory'").fetchall()]
            )
            proj_json = json.dumps(channel_projection(tx._db, policy, pricing=pricing))
            for secret in ("card-secret-primary", "card-secret-backup", "card-secret-brand-new", "backup.relay"):
                assert secret not in all_meta
                assert secret not in proj_json
    finally:
        state.close()


def test_estimator_prior_peak_dsh_and_decimal_cny_spillover_ranking(tmp_path: Path):
    """_prior_baseline uses real timestamp (not $3/$15 fallback), DSH P90 forces peak during off-peak,
    and PAYG spillover ranks by Decimal real cash_p50_cny (Grok 0.03x beats pricier CNY option).
    """
    _, state, snap = _init_state(tmp_path)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)

        # Off-peak Sunday CST (2027-02-07 10:00 CST = 02:00 UTC)
        off_peak_us = utc_microseconds(datetime(2027, 2, 7, 2, 0, tzinfo=UTC))
        _, _, p50_u, p90_u, p50_c, p90_c = _prior_baseline_detailed(
            "dsh", "deepseek-v4-pro", "T2", "dispatch", "standard", now_us=off_peak_us,
        )
        assert p50_c is not None and p90_c is not None
        # P90 uses peak rate (2x off-peak) * 2.2 -> 4.4x P50!
        assert p90_c > p50_c * Decimal("4.0")
        assert p90_u > p50_u * Decimal("4.0")

        # Grok T2 prior uses exact Grok 4.6 pricing (NOT $3/$15 fallback).
        _, _, g50_u, _, _, _ = _prior_baseline_detailed("grok", "grok-4.6", "T2", "dispatch", "standard", now_us=off_peak_us)
        # T2: 30k uncached * $2/M ($0.06) + 70k cached * $0.20/M ($0.014) + 4k out * $10/M ($0.04) = $0.114
        assert Decimal("0.10") < g50_u < Decimal("0.13")

        # Ranking: Grok primary (0.03x -> ~¥0.0034) MUST rank ahead of DSH pro official CNY (~¥0.30+)!
        corpus = EstimatorCorpus([])
        grok_dec = resolve_dispatch_channel(None, policy, "grok", pricing=pricing)
        dsh_dec = resolve_dispatch_channel(None, policy, "dsh", pricing=pricing)
        est_grok = corpus.estimate(
            provider="grok", subscription_tag="grok-default", model="grok-4.6", effort=None,
            task_tier="T2", billing_model="payg", channel_decision=grok_dec, pricing=pricing, policy=policy, now_us=off_peak_us,
        )
        est_dsh = corpus.estimate(
            provider="dsh", subscription_tag="dsh-default", model="deepseek-v4-pro", effort=None,
            task_tier="T2", billing_model="payg", channel_decision=dsh_dec, pricing=pricing, policy=policy, now_us=off_peak_us,
        )
        assert est_grok.cash_p50_cny is not None and est_dsh.cash_p50_cny is not None
        assert est_grok.cash_p50_cny < est_dsh.cash_p50_cny

        c_grok = RouteCandidate("grok", "grok-4.6", None, "xai", eligible=True, quota_state="healthy", remaining_percent=99.0)
        c_dsh = RouteCandidate("dsh", "deepseek-v4-pro", None, "deepseek", eligible=True, quota_state="healthy", remaining_percent=99.0)
        ranked = rank_candidates_with_pacing(None, [(c_dsh, est_dsh, None, "payg"), (c_grok, est_grok, None, "payg")], SelectionRequest())
        assert [r.candidate.provider for r in ranked] == ["grok", "dsh"]
    finally:
        state.close()


def test_cash_reservations_lifecycle_residual_64_cap_and_legacy_migration(tmp_path: Path):
    """Verify send_unknown <-> confirmed, cross-window lifetime residual, 64-hold fail-closed rollback,
    manual exposure resolution, and atomic legacy qejournal migration before sweep.
    """
    root, state, snap = _init_state(tmp_path)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        now = datetime(2026, 12, 31, 23, 55, tzinfo=UTC)
        now_us = utc_microseconds(now)

        # Seed a legacy PAYG qejournal entry for dsh and verify reconcile_quota_journals migrates it FIRST!
        with state.write(notify=False) as tx:
            op_leg = _insert_completed_op(
                tx, provider="dsh", op_id="op-legacy-1", task_id="t-leg-1", turn_id="turn-leg-1",
                now_us=now_us, selection={}, active=1,
            )
            tx.put_meta("inventory", "probe/qejournal-dsh-deadbeef0000", {
                "v": 1, "provider": "dsh", "observed_us": now_us,
                "settings": {
                    "format": "qejournal/1", "provider": "dsh", "tag": "dsh-default",
                    "live_holds": {"op-legacy-1": {"op_pk": op_leg, "rk": "rk-leg", "g": "default", "usd": "0.50", "p5": "0", "p7": "0", "c": now_us}},
                    "unresolved_exposure": {},
                },
            })
        assert reconcile_quota_journals(state, now_us=now_us + 1000) >= 1
        with state.read() as db:
            cj = read_cash_journal(db, "dsh")
            assert cj.legacy_migrated is True
            assert "op-legacy-1" in cj.holds
            # Legacy qejournal live_holds cleared atomically.
            legacy_rec = read_meta(db, "inventory", "probe/qejournal-dsh-deadbeef0000")
            assert legacy_rec["settings"]["live_holds"] == {}

        # Lifecycle transitions on grok: live_held -> unresolved -> live_held -> manual write-off.
        with state.write(notify=False) as tx:
            op_g = _insert_completed_op(
                tx, provider="grok", op_id="op-g-life", task_id="t-g-life", turn_id="turn-g-life",
                now_us=now_us, selection={"api_channel": resolve_dispatch_channel(tx._db, policy, "grok", pricing=pricing).to_selection_stamp(model="grok-4.6")},
                active=1,
            )
            ok, err = reserve_cash_hold(
                tx, "grok", "op-g-life", op_pk=op_g, channel_tag="primary",
                pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("100"),
                cash_p90_cny=Decimal("3.00"), cash_p90_usd=Decimal("0.45"), now_us=now_us,
            )
            assert ok and err is None

            # Partial unit settles ¥0.30 while op is active -> lifetime residual drops from ¥3.00 to ¥2.70!
            ensure_tariff_and_price_snapshots(tx, "grok", policy.api_channels["grok"].profiles["primary"], pricing, observed_us=now_us)
            ref_g = SimpleNamespace(task_id="t-g-life", operation_id="op-g-life", turn_id="turn-g-life", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:life", unit_key="u-part", kind="unit", source_kind="grok-acp", state="settled",
                revision=1,
                counts={"input_tokens": 5_000_000, "uncached_input_tokens": 5_000_000, "cache_read_input_tokens": 0, "output_tokens": 0, "total_tokens": 5_000_000},
                basis={"provider": "grok", "time_basis": "native_utc",
                       "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}},
                ref=ref_g, model="grok-4.6", native_us=now_us,
            ))
            # Hold MUST remain active (not released on mid-turn unit) with residual ¥2.70!
            exp1 = summarize_cash_exposure(tx._db, "grok", currency="CNY", pricing=pricing, policy=policy)
            assert exp1.reserved_amount == Decimal("2.70")
            assert exp1.unresolved_amount == Decimal("0")

            # send_unknown -> moves ¥2.70 from reserved to unresolved.
            assert mark_cash_unresolved_for_op(tx, op_g, now_us=now_us + 10) is True
            exp2 = summarize_cash_exposure(tx._db, "grok", currency="CNY", pricing=pricing, policy=policy)
            assert exp2.reserved_amount == Decimal("0") and exp2.unresolved_amount == Decimal("2.70")

            # confirmed -> restores ¥2.70 back to live_held.
            assert restore_cash_live_for_op(tx, op_g, now_us=now_us + 20) is True
            exp3 = summarize_cash_exposure(tx._db, "grok", currency="CNY", pricing=pricing, policy=policy)
            assert exp3.reserved_amount == Decimal("2.70") and exp3.unresolved_amount == Decimal("0")

            # Audited manual resolution clears orphaned/unresolved obligation (live active hold is refused!).
            ok_live, err_live = resolve_cash_exposure_manually(tx, "grok", "op-g-life", reason="should refuse live", now_us=now_us + 25)
            assert ok_live is False and err_live == "cannot_resolve_live_operation"
            assert mark_cash_unresolved_for_op(tx, op_g, now_us=now_us + 26) is True
            resolved, err = resolve_cash_exposure_manually(tx, "grok", "op-g-life", reason="orphan log lost", now_us=now_us + 30)
            assert resolved and err is None
            assert "op-g-life" not in read_cash_journal(tx._db, "grok").holds

        # 64-hold saturation MUST fail closed and roll back admission without creating leaked rows!
        with state.write(notify=False) as tx:
            for i in range(MAX_CASH_HOLDS):
                op_pk = _insert_completed_op(
                    tx, provider="grok", op_id=f"op-sat-{i}", task_id=f"t-sat-{i}", turn_id=f"turn-sat-{i}",
                    now_us=now_us + i, selection={}, active=1,
                )
                ok, err = reserve_cash_hold(
                    tx, "grok", f"op-sat-{i}", op_pk=op_pk, channel_tag="primary",
                    pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("1"),
                    cash_p90_cny=Decimal("0.03"), cash_p90_usd=Decimal("0.004"), now_us=now_us + i,
                )
                assert ok and err is None
            # 65th hold rejected without evicting any existing hold!
            ok65, err65 = reserve_cash_hold(
                tx, "grok", "op-sat-65", op_pk=None, channel_tag="primary",
                pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.03"), cash_p90_usd=Decimal("0.004"), now_us=now_us + 999,
            )
            assert ok65 is False and err65 == "cash_journal_full"
            assert len(read_cash_journal(tx._db, "grok").holds) == MAX_CASH_HOLDS

        # Admission through ModeBTaskService when saturated MUST raise budget_exhausted & leave zero leaked op!
        svc = ModeBTaskService(state, {})
        try:
            with state.read() as db:
                before_ops = db.execute("SELECT COUNT(*) FROM operation").fetchone()[0]
            k = AdmissionKey("grok", "dispatch", "rk-sat-overflow", "f" * 64, 2)
            sel = {"settings": {"resolved": {"model": "grok-4.6", "permissions.mode": "full-access"}, "capability": {"task_tier": "t2"}}}
            with pytest.raises(ToolError) as exc:
                svc._reserve_operation(snap, ReserveRequest(
                    k, str(tmp_path), str(tmp_path), "overflow", selection=sel, startup={"settings": {}}, receipt={"status": "accepted"},
                ))
            assert exc.value.code == "budget_exhausted"
            with state.read() as db:
                after_ops = db.execute("SELECT COUNT(*) FROM operation").fetchone()[0]
            assert after_ops == before_ops
        finally:
            svc.close()
    finally:
        state.close()


def test_cli_channel_policy_control_compact_and_warm_followup_mismatch(tmp_path: Path, capsys):
    """End-to-end verification of `chancery channel`, `chancery policy budget|channel`,
    `chancery usage report --group-by api-channel`, `control-plane/1` + compaction,
    and warm ACP followup `channel_binding_mismatch` refusal before admission.
    """
    from chancery.api.compact import compact_control_payload
    from chancery.cli import main as cli_main

    root, state, snap = _init_state(tmp_path)
    now = datetime.now(UTC) - timedelta(minutes=5)
    now_us = utc_microseconds(now)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        with state.read() as db:
            salt = state_root_salt(db)
        fp_primary = channel_fingerprint(salt, "grok", "cc_switch", "grokbuild:cli-card-1")
        fp_quar = channel_fingerprint(salt, "grok", "cc_switch", "grokbuild:cli-card-quar")
        obs_quar = ChannelObservation("cc_switch", fp_quar, fp_quar[:10])
        with state.write(notify=False) as tx:
            # Seed 1 quarantined grok op + 1 grounded grok op + 1 live hold for resolve-exposure
            dec_q = resolve_dispatch_channel(tx._db, policy, "grok", observations=[obs_quar], pricing=pricing)
            op_q = _insert_completed_op(
                tx, provider="grok", op_id="op-cli-q", task_id="t-cli-q", turn_id="turn-cli-q",
                now_us=now_us, selection={"api_channel": dec_q.to_selection_stamp(model="grok-4.6")},
            )
            ref_q = SimpleNamespace(task_id="t-cli-q", operation_id="op-cli-q", turn_id="turn-cli-q", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:cliq", unit_key="uq", kind="unit", source_kind="grok-acp", state="settled",
                revision=1,
                counts={"input_tokens": 5_000_000, "uncached_input_tokens": 5_000_000, "cache_read_input_tokens": 0, "output_tokens": 0, "total_tokens": 5_000_000},
                basis={"provider": "grok", "time_basis": "native_utc",
                       "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}},
                ref=ref_q, model="grok-4.6", native_us=now_us,
            ))
            # Seed a warm active session bound to `primary` to test warm followup mismatch!
            dec_p = resolve_dispatch_channel(tx._db, policy, "grok", pricing=pricing)
            op_warm = _insert_completed_op(
                tx, provider="grok", op_id="op-warm-1", task_id="t-warm-1", turn_id="turn-warm-1",
                now_us=now_us + 100, selection={"api_channel": dec_p.to_selection_stamp(model="grok-4.6")},
                active=0,
            )
            tx._db.execute(
                "UPDATE turn SET config=? WHERE op=?",
                (json.dumps({"v": 1, "native": {"api_channel": dec_p.to_selection_stamp(model="grok-4.6")}}), op_warm),
            )
            # Add an orphaned unresolved hold to test `chancery channel resolve-exposure`.
            op_orphan = _insert_completed_op(
                tx, provider="grok", op_id="op-orphan-cli", task_id="t-orphan-cli", turn_id="turn-orphan-cli",
                now_us=now_us + 200, selection={"api_channel": dec_p.to_selection_stamp(model="grok-4.6")},
                active=1,
            )
            reserve_cash_hold(
                tx, "grok", "op-orphan-cli", op_pk=op_orphan, channel_tag="primary",
                pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("10"),
                cash_p90_cny=Decimal("0.30"), cash_p90_usd=Decimal("0.045"), now_us=now_us,
            )
            mark_cash_unresolved_for_op(tx, op_orphan, now_us=now_us + 5)

        # 1. `chancery channel list --json` & `detect --json` & `bind --fingerprint` & `use`
        assert cli_main(["channel", "list", "--state-dir", str(root), "--json"]) == 0
        out_list = json.loads(capsys.readouterr().out)
        assert "grok" in out_list["api_channels"] and "dsh" in out_list["api_channels"]

        assert cli_main([
            "channel", "bind", "grok", "primary",
            "--state-dir", str(root), "--source", "cc_switch", "--fingerprint", fp_primary, "--json",
        ]) == 0
        out_bind = json.loads(capsys.readouterr().out)
        assert out_bind["status"] == "bound" and out_bind["generation"] == 1

        # 2. `chancery channel claim` dry-run preview vs `--apply` (and MUST NOT switch active channel!)
        quar_bucket = f"unchanneled:grok:{fp_quar[:10]}"
        assert cli_main([
            "channel", "claim", "grok", quar_bucket, "backup", "--state-dir", str(root), "--json",
        ]) == 0
        claim_prev = json.loads(capsys.readouterr().out)
        assert claim_prev["applied"] is False and claim_prev["matched_units"] >= 1
        assert cli_main([
            "channel", "claim", "grok", quar_bucket, "backup",
            "--state-dir", str(root), "--expected-generation", str(claim_prev["generation"]), "--apply", "--json",
        ]) == 0
        claim_applied = json.loads(capsys.readouterr().out)
        assert claim_applied["applied"] is True and claim_applied["target_tag"] == "backup"

        # 3. `chancery channel use grok backup` -> then warm ACP followup on task `t-warm-1` (bound to primary)
        # MUST fail closed with `channel_binding_mismatch` BEFORE creating any new operation!
        assert cli_main(["channel", "use", "grok", "backup", "--state-dir", str(root), "--json"]) == 0
        capsys.readouterr()

        from concurrent.futures import Future

        class _WarmController:
            native = object()

            def post(self, fn):
                f = Future()
                try:
                    f.set_result(fn())
                except BaseException as exc:
                    f.set_exception(exc)
                return f

        svc = ModeBTaskService(state, {})
        try:
            svc._controllers["t-warm-1"] = _WarmController()
            with state.read() as db:
                ops_before = db.execute("SELECT COUNT(*) FROM operation").fetchone()[0]
            with pytest.raises(ToolError) as exc:
                svc.followup(None, "t-warm-1", "continue work", "rk-warm-mismatch")
            assert exc.value.code == "channel_binding_mismatch"
            with state.read() as db:
                ops_after = db.execute("SELECT COUNT(*) FROM operation").fetchone()[0]
            assert ops_after == ops_before
        finally:
            svc._controllers.pop("t-warm-1", None)
            svc.close()

        # 4. `chancery channel reconcile` & `resolve-exposure`
        assert cli_main(["channel", "reconcile", "grok", "--state-dir", str(root), "--json"]) == 0
        rec_out = json.loads(capsys.readouterr().out)
        assert rec_out["exposure_summary"]["unresolved_count"] == 1
        assert cli_main([
            "channel", "resolve-exposure", "grok", "op-orphan-cli",
            "--state-dir", str(root), "--reason", "verified lost",
            "--expected-generation", str(rec_out["generation"]), "--apply", "--json",
        ]) == 0
        res_out = json.loads(capsys.readouterr().out)
        assert res_out["applied"] is True

        # 5. `chancery policy budget` CNY↔USD atomic replacement & `--clear-cost-7d`, plus `policy channel set|remove`
        assert cli_main([
            "policy", "budget", "grok", "--state-dir", str(root),
            "--max-cost-usd-24h", "5.00", "--json", "--apply",
        ]) == 0
        capsys.readouterr()
        assert cli_main([
            "policy", "budget", "grok", "--state-dir", str(root),
            "--max-cost-cny-24h", "30.00", "--clear-cost-7d", "--json", "--apply",
        ]) == 0
        bud_out = json.loads(capsys.readouterr().out)
        grok_bud = (bud_out.get("proposed") or bud_out)["delegation"]["budget"]["grok"]
        assert grok_bud["max_cost_cny_24h"] == "30.00"
        assert "max_cost_usd_24h" not in grok_bud
        assert "max_cost_cny_7d" not in grok_bud

        assert cli_main([
            "policy", "channel", "set", "grok", "fallback2",
            "--state-dir", str(root), "--kind", "third_party",
            "--pricing-mode", "cny_per_official_usd", "--multiplier", "0.25",
            "--display-name", "备用二号", "--json", "--apply",
        ]) == 0
        ch_set_out = json.loads(capsys.readouterr().out)
        assert "fallback2" in (ch_set_out.get("proposed") or ch_set_out)["delegation"]["api_channels"]["grok"]["profiles"]
        assert cli_main([
            "policy", "channel", "remove", "grok", "fallback2", "--state-dir", str(root), "--json", "--apply",
        ]) == 0
        ch_rm_out = json.loads(capsys.readouterr().out)
        assert "fallback2" not in (ch_rm_out.get("proposed") or ch_rm_out)["delegation"]["api_channels"]["grok"]["profiles"]

        # 6. `chancery usage report --group-by api-channel`
        assert cli_main([
            "usage", "report", "--state-dir", str(root), "--group-by", "api-channel",
        ]) == 0
        rep_out = json.loads(capsys.readouterr().out)
        assert rep_out["group_by"] == "api_channel"
        assert isinstance(rep_out["selected_groups"], dict) and len(rep_out["selected_groups"]) >= 1

        # 7. `control-plane/1` snapshot + `compact_control_payload` preserves capabilities & cash/channel keys
        assert cli_main(["control", "--state-dir", str(root), "--json"]) == 0
        ctrl = json.loads(capsys.readouterr().out)
        assert ctrl["control_capabilities"]["cny_native_budget"] is True
        assert ctrl["control_capabilities"]["api_channels"] is True
        assert "grok" in ctrl["api_channels"] and "dsh" in ctrl["api_channels"]
        comp = compact_control_payload(ctrl)
        assert comp["control_capabilities"]["cny_native_budget"] is True
        assert "grok" in comp["api_channels"]
        grok_month = comp["recent_usage"]["grok"]["cost_budget"]["windows"]["month"]
        for k in ("budget_currency", "limit_amount", "accounted_amount", "grounded_amount",
                  "estimated_ungrounded_amount", "ungrounded_op_count", "channel_breakdown"):
            assert k in grok_month, f"compact_control_payload dropped key {k}"
    finally:
        state.close()


def test_review_hardening_migration_immutability_conflicts_and_claims(tmp_path: Path, capsys):
    """Regression suite covering every P0/P1/P2 finding from independent cross-vendor review."""
    from chancery.cli import main as cli_main
    from chancery.state import StateError
    from chancery.usage.cash_reservations import migrate_legacy_payg_holds

    root, state, snap = _init_state(tmp_path)
    now = datetime(2026, 12, 21, 8, 0, tzinfo=UTC)
    now_us = utc_microseconds(now)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        grok_parts = {"input_tokens": 5_000_000, "uncached_input_tokens": 5_000_000, "cache_read_input_tokens": 0, "output_tokens": 0, "total_tokens": 5_000_000}
        grok_basis = {"provider": "grok", "time_basis": "native_utc",
                      "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}}

        # 1. P0-1: Oversized legacy migration (>64 holds) MUST abort transaction & preserve ALL legacy holds!
        with state.write(notify=False) as tx:
            holds_batch1 = {f"op-ovf-{i}": {"op_pk": None, "rk": f"rk-{i}", "g": "default", "usd": "1.00", "p5": "0", "p7": "0", "c": now_us} for i in range(40)}
            holds_batch2 = {f"op-ovf-{i}": {"op_pk": None, "rk": f"rk-{i}", "g": "default", "usd": "1.00", "p5": "0", "p7": "0", "c": now_us} for i in range(40, 80)}
            tx.put_meta("inventory", "probe/qejournal-dsh-ovf1", {"v": 1, "provider": "dsh", "observed_us": now_us,
                        "settings": {"format": "qejournal/1", "provider": "dsh", "tag": "dsh-default", "live_holds": holds_batch1, "unresolved_exposure": {}}})
            tx.put_meta("inventory", "probe/qejournal-dsh-ovf2", {"v": 1, "provider": "dsh", "observed_us": now_us,
                        "settings": {"format": "qejournal/1", "provider": "dsh", "tag": "dsh-default", "live_holds": holds_batch2, "unresolved_exposure": {}}})
        with pytest.raises(StateError, match="cash_migration_overflow"):
            with state.write(notify=False) as tx:
                migrate_legacy_payg_holds(tx, "dsh", now_us=now_us + 10)
        # Verify BOTH legacy journals remain 100% intact (0 holds lost!).
        with state.read() as db:
            j1 = read_meta(db, "inventory", "probe/qejournal-dsh-ovf1")["settings"]["live_holds"]
            j2 = read_meta(db, "inventory", "probe/qejournal-dsh-ovf2")["settings"]["live_holds"]
            assert len(j1) == 40 and len(j2) == 40
        # Clean up overflow fixtures so subsequent tests on dsh run cleanly.
        with state.write(notify=False) as tx:
            tx.delete_meta("inventory", "probe/qejournal-dsh-ovf1")
            tx.delete_meta("inventory", "probe/qejournal-dsh-ovf2")

        # 2. P1-1 & P1-2: Injected external `pricing` is stripped; changing settled token counts enters conflict!
        with state.write(notify=False) as tx:
            p_dec = resolve_dispatch_channel(tx._db, policy, "grok", pricing=pricing)
            ensure_tariff_and_price_snapshots(tx, "grok", policy.api_channels["grok"].profiles["primary"], pricing, observed_us=now_us)
            op_imm = _insert_completed_op(
                tx, provider="grok", op_id="op-imm-1", task_id="t-imm-1", turn_id="turn-imm-1",
                now_us=now_us, selection={"api_channel": p_dec.to_selection_stamp(model="grok-4.6")},
            )
            ref_imm = SimpleNamespace(task_id="t-imm-1", operation_id="op-imm-1", turn_id="turn-imm-1", provider="grok")
            # Forged pricing injected on first write MUST be ignored -> real ¥0.30 frozen!
            forged_basis = {**grok_basis, "pricing": {"v": 1, "status": "settled", "cash_cost_cny": "0.0001"}}
            tx.apply_usage(UsageUnit(
                stream="grok:imm", unit_key="u-imm", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=forged_basis, ref=ref_imm, model="grok-4.6", native_us=now_us,
            ))
            # Check grounded is ¥0.30, NOT forged ¥0.0001!
            rep_imm = cost_budget(tx._db, policy.budget["grok"], now + timedelta(seconds=1), provider="grok", policy=policy)
            assert Decimal(rep_imm["windows"]["month"]["grounded_amount"]) == Decimal("0.30")

            # Increasing settled token count from 5M to 10M at revision 2 MUST enter conflict!
            bigger_parts = {**grok_parts, "input_tokens": 10_000_000, "uncached_input_tokens": 10_000_000, "total_tokens": 10_000_000}
            c_res = tx.apply_usage(UsageUnit(
                stream="grok:imm", unit_key="u-imm", kind="unit", source_kind="grok-acp", state="settled",
                revision=2, counts=bigger_parts, basis=grok_basis, ref=ref_imm, model="grok-4.6", native_us=now_us,
            ))
            assert c_res.state == "conflict"

            # P1-3: Conflicted frozen unit MUST fail closed in cost_budget AND gate.candidate!
            rep_conf = cost_budget(tx._db, policy.budget["grok"], now + timedelta(seconds=1), provider="grok", policy=policy)
            assert rep_conf["windows"]["month"]["state"] == "unknown"
            assert rep_conf["windows"]["month"]["coverage"] == "conflict"
            usage_conf = policy_usage(tx._db, policy, now + timedelta(seconds=1), providers=("grok",), state_root=root)
            cand_conf = gate.candidate("grok", "grok-4.6", "medium", {}, usage_conf["grok"], policy.budget["grok"], now=now.timestamp())
            assert cand_conf.eligible is False and cand_conf.quota_state == "unknown"
            # Remove conflict row so remaining tests proceed cleanly.
            tx._db.execute("DELETE FROM usage_ledger WHERE op=?", (op_imm,))

        # 3. P1-3b: Active uncovered scan (no hold!) MUST fail closed (NOT pending_covered / healthy)!
        with state.write(notify=False) as tx:
            op_act = _insert_completed_op(
                tx, provider="grok", op_id="op-act-uncov", task_id="t-act-uncov", turn_id="turn-act-uncov",
                now_us=now_us, selection={}, active=1,
            )
            ref_act = SimpleNamespace(task_id="t-act-uncov", operation_id="op-act-uncov", turn_id="turn-act-uncov", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:act", unit_key="scan-act", kind="scan", source_kind="grok-acp", state="pending",
                revision=1, counts={}, basis={"provider": "grok", "reason": "in_progress"}, ref=ref_act, native_us=now_us,
            ))
            rep_act = cost_budget(tx._db, policy.budget["grok"], now + timedelta(seconds=1), provider="grok", policy=policy)
            assert rep_act["windows"]["month"]["state"] == "unknown"
            assert rep_act["windows"]["month"]["coverage"] == "uncovered_active"
            tx._db.execute("DELETE FROM usage_ledger WHERE op=?", (op_act,))
            tx._db.execute("UPDATE operation SET active=0 WHERE id=?", (op_act,))
            tx._db.execute("UPDATE capacity SET state='released', released_us=?, basis='not_sent', proof='{\"v\":1}' WHERE op=?", (now_us, op_act))

        # 4. P1-4: 64 completed terminal missing-log DSH ops MUST NOT saturate live 64-hold pool!
        with state.write(notify=False) as tx:
            d_dec = resolve_dispatch_channel(tx._db, policy, "dsh", pricing=pricing)
            for i in range(64):
                op_pk = _insert_completed_op(
                    tx, provider="dsh", op_id=f"op-miss-{i}", task_id=f"t-miss-{i}", turn_id=f"turn-miss-{i}",
                    now_us=now_us + i, selection={"api_channel": d_dec.to_selection_stamp(model="deepseek-v4-flash")}, active=0,
                )
                ok_h, _ = reserve_cash_hold(
                    tx, "dsh", f"op-miss-{i}", op_pk=op_pk, channel_tag="official",
                    pricing_mode="official_cny_table", official_p90_usd=Decimal("0.05"),
                    cash_p90_cny=Decimal("0.30"), cash_p90_usd=Decimal("0.05"), now_us=now_us + i,
                )
                assert ok_h is True
                ref_m = SimpleNamespace(task_id=f"t-miss-{i}", operation_id=f"op-miss-{i}", turn_id=f"turn-miss-{i}", provider="dsh")
                tx.apply_usage(UsageUnit(
                    stream=f"dsh:miss-{i}", unit_key=f"s-{i}", kind="scan", source_kind="dsh-v4", state="unknown",
                    revision=1, counts={}, basis={"provider": "dsh", "reason": "no_native_source"}, ref=ref_m, native_us=now_us + i,
                ))
            exp_d = summarize_cash_exposure(tx._db, "dsh", currency="CNY", pricing=pricing, policy=policy)
            assert exp_d.live_hold_count == 0 and exp_d.capacity_saturated is False
            rep_d = cost_budget(tx._db, policy.budget["dsh"], now + timedelta(seconds=1), provider="dsh", policy=policy)
            assert rep_d["windows"]["month"]["ungrounded_op_count"] == 64
            assert rep_d["windows"]["month"]["ungrounded_warning"] is True
            assert rep_d["windows"]["month"]["state"] == "ok"
            # 65th hold succeeds because terminal missing-log ops transitioned to ungrounded estimation!
            ok_65, err_65 = reserve_cash_hold(
                tx, "dsh", "op-live-65", op_pk=None, channel_tag="official",
                pricing_mode="official_cny_table", official_p90_usd=Decimal("0.05"),
                cash_p90_cny=Decimal("0.30"), cash_p90_usd=Decimal("0.05"), now_us=now_us + 999,
            )
            assert ok_65 is True and err_65 is None

        # 5. P1-5: Quarantined Grok op with settled unassigned unit MUST keep conservative hold!
        with state.read() as db:
            salt = state_root_salt(db)
        fp_q = channel_fingerprint(salt, "grok", "cc_switch", "grokbuild:emergency-card")
        obs_q = ChannelObservation("cc_switch", fp_q, fp_q[:10])
        with state.write(notify=False) as tx:
            q_dec = resolve_dispatch_channel(tx._db, policy, "grok", observations=[obs_q], pricing=pricing)
            assert q_dec.status == "quarantined"
            op_q_pk = _insert_completed_op(
                tx, provider="grok", op_id="op-quar-hold", task_id="t-quar-hold", turn_id="turn-quar-hold",
                now_us=now_us, selection={"api_channel": q_dec.to_selection_stamp(model="grok-4.6")}, active=0,
            )
            reserve_cash_hold(
                tx, "grok", "op-quar-hold", op_pk=op_q_pk, channel_tag=q_dec.tag,
                pricing_mode=None, official_p90_usd=Decimal("0.50"),
                cash_p90_cny=Decimal("3.00"), cash_p90_usd=Decimal("0.50"), now_us=now_us,
            )
            ref_qh = SimpleNamespace(task_id="t-quar-hold", operation_id="op-quar-hold", turn_id="turn-quar-hold", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:qh", unit_key="uqh", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=grok_basis, ref=ref_qh, model="grok-4.6", native_us=now_us,
            ))
            # Hold MUST remain until claimed!
            assert is_operation_monetarily_complete(tx._db, op_q_pk) == (True, False)
            assert "op-quar-hold" in read_cash_journal(tx._db, "grok").holds

        # 6. P1-6: Mixed frozen FX (`7.0` and `8.0`) + ordinary USD row MUST NOT crash aggregate()!
        row_fx7 = {"currency": "USD", "retrieved_on": "2026-12-15", "cost_usd": "10", "reported_cost_usd": "10",
                   "adjusted_cost_usd": "10", "reported_adjusted_cost_usd": "10", "cost_multiplier": "1.0",
                   "multiplier_source": "builtin", "cash_cost_cny": "70", "accounting_fx": "7.0",
                   "fx_rate": "7.0", "display_currency": "CNY", "unknown_limits": []}
        row_fx8 = {"currency": "USD", "retrieved_on": "2026-12-15", "cost_usd": "10", "reported_cost_usd": "10",
                   "adjusted_cost_usd": "10", "reported_adjusted_cost_usd": "10", "cost_multiplier": "1.0",
                   "multiplier_source": "builtin", "cash_cost_cny": "80", "accounting_fx": "8.0",
                   "fx_rate": "8.0", "display_currency": "CNY", "unknown_limits": []}
        agg1 = aggregate([row_fx7, row_fx8], preferences=policy.pricing)
        agg2 = aggregate([row_fx8, row_fx7], preferences=policy.pricing)
        assert Decimal(agg1["booked_cash_cny"]) == Decimal("150")
        assert agg1["booked_cash_cny"] == agg2["booked_cash_cny"]
        assert agg1["display_cost"] == agg2["display_cost"] == "150"
        assert agg1["fx_policy"] == "mixed_frozen"

        # 7. P1-8: Conflicting CC Switch observation & single-profile unbound DSH card!
        conflict_obs = ChannelObservation("cc_switch", "0" * 64, "conflict", status="conflict", reason="cc_switch_ambiguous_current_cards")
        dec_c = resolve_dispatch_channel(None, policy, "grok", observations=[conflict_obs], pricing=pricing)
        assert dec_c.status == "conflict" and dec_c.conflict_reason == "cc_switch_ambiguous_current_cards"
        dsh_unbound_fp = channel_fingerprint(salt, "dsh", "cc_switch", "dsh:unknown-card")
        dec_dsh_q = resolve_dispatch_channel(None, policy, "dsh", observations=[ChannelObservation("cc_switch", dsh_unbound_fp, dsh_unbound_fp[:10])], pricing=pricing)
        assert dec_dsh_q.status == "quarantined"

        # 8. P1-10 + P2-4: Immutable operation-set claims, reject reclaim, reject email bucket/reason!
        with state.write(notify=False) as tx:
            bad_claim, bad_err = record_durable_claim(tx, policy, "grok", "alice@example.com", "backup", now_us=now_us)
            assert bad_claim is None and bad_err == "invalid_quarantine_bucket"
            # Claim op-quar-hold once -> succeeds and binds operation_ids = ["op-quar-hold"].
            claim1, err1 = record_durable_claim(tx, policy, "grok", q_dec.tag, "backup", now_us=now_us + 1)
            assert err1 is None and claim1["operation_ids"] == ["op-quar-hold"]
            # Re-claiming same op MUST fail with already_claimed!
            claim2, err2 = record_durable_claim(tx, policy, "grok", q_dec.tag, "primary", now_us=now_us + 2)
            assert claim2 is None and err2 == "already_claimed"
            # New op later reusing the same fingerprint MUST NOT inherit claim1!
            _insert_completed_op(
                tx, provider="grok", op_id="op-quar-future", task_id="t-quar-future", turn_id="turn-quar-future",
                now_us=now_us + 50, selection={"api_channel": q_dec.to_selection_stamp(model="grok-4.6")}, active=0,
            )
            ref_qf = SimpleNamespace(task_id="t-quar-future", operation_id="op-quar-future", turn_id="turn-quar-future", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:qf", unit_key="uqf", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=grok_basis, ref=ref_qf, model="grok-4.6", native_us=now_us + 50,
            ))
            from chancery.usage.normalization import normalize
            ev_qf = normalize("grok", "grok-4.6", now_us + 50, "native_utc", grok_parts, grok_basis["billing_dimensions"], source_kind="grok-acp", state="settled")
            cq_qf = resolve_cash_contribution(
                tx._db, pricing, evidence=ev_qf, evidence_info={},
                selection={"api_channel": q_dec.to_selection_stamp(model="grok-4.6")},
                policy=policy, operation_id="op-quar-future",
            )
            assert cq_qf.status == "unpriced" and "unassigned_billing_channel" in cq_qf.reasons

        # 9. P2-2 + P2-3 + P2-5: Uncovered 2028 forced-peak CNY P90, reject official_cny_table on grok, clear last limit!
        y2028_us = utc_microseconds(datetime(2028, 3, 1, 2, 0, tzinfo=UTC))
        corpus = EstimatorCorpus([])
        est_2028 = corpus.estimate(
            provider="dsh", subscription_tag="dsh-default", model="deepseek-v4-flash", effort=None,
            task_tier="T2", billing_model="payg", channel_decision=resolve_dispatch_channel(None, policy, "dsh", pricing=pricing),
            pricing=pricing, policy=policy, now_us=y2028_us,
        )
        assert est_2028.cash_p90_cny is not None and est_2028.cash_p90_cny < Decimal("0.30")

        with pytest.raises(InvalidPolicy):
            parse_policy(BASE_POLICY_TOML.replace(
                'kind = "third_party"\ndisplay_name = "Grok 主力渠道"\npricing_mode = "cny_per_official_usd"\nmultiplier = "0.03"',
                'kind = "official"\ndisplay_name = "Bad Grok CNY"\npricing_mode = "official_cny_table"',
            ).encode())

        # Clearing ALL cost limits on grok via single-period clears removes the empty budget cleanly!
        assert cli_main([
            "policy", "budget", "grok", "--state-dir", str(root),
            "--clear-cost-7d", "--clear-cost-month", "--json", "--apply",
        ]) == 0
        cleared = json.loads(capsys.readouterr().out)
        assert "grok" not in (cleared.get("proposed") or cleared)["delegation"]["budget"]

        # 10. P1-7: Persisted `fx.source = "cli"` MUST NOT bypass frozen pricing; legacy multiplier MUST NOT distort channel USD budget!
        cli_fx_policy = parse_policy((
            BASE_POLICY_TOML.replace(
                'max_cost_cny_month = "100.00"\nmax_cost_cny_7d = "50.00"',
                'max_cost_usd_month = "100.00"\nmax_cost_usd_7d = "50.00"',
                1,
            ) + '\n[delegation.pricing.fx]\nusd_to_cny = "9.99"\nsource = "cli"\n'
            + '[delegation.pricing.providers.grok]\nmultiplier = "0.001"\n'
        ).encode())
        assert cli_fx_policy.pricing.simulated is False
        assert cli_fx_policy.pricing.preview(currency="USD").simulated is False
        assert cli_fx_policy.pricing.preview(fx_rate="7.5").simulated is True
        with state.write(notify=False) as tx:
            p_dec_usd = resolve_dispatch_channel(tx._db, cli_fx_policy, "grok", pricing=Pricing(preferences=cli_fx_policy.pricing))
            ensure_tariff_and_price_snapshots(
                tx, "grok", cli_fx_policy.api_channels["grok"].profiles["primary"],
                Pricing(preferences=cli_fx_policy.pricing), observed_us=now_us,
            )
            op_usd_pk = _insert_completed_op(
                tx, provider="grok", op_id="op-usd-ch", task_id="t-usd-ch", turn_id="turn-usd-ch",
                now_us=now_us + 200, selection={"api_channel": p_dec_usd.to_selection_stamp(model="grok-4.6")}, active=0,
            )
            ref_u = SimpleNamespace(task_id="t-usd-ch", operation_id="op-usd-ch", turn_id="turn-usd-ch", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:usdch", unit_key="u-usdch", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=grok_basis, ref=ref_u, model="grok-4.6", native_us=now_us + 200,
            ))
            # Channel primary is 0.03 CNY/USD on $10 official -> ¥0.30 cash, NOT legacy 0.001 multiplier ($0.01)!
            from chancery.usage.normalization import normalize
            ev_u = normalize("grok", "grok-4.6", now_us + 200, "native_utc", grok_parts, grok_basis["billing_dimensions"], source_kind="grok-acp", state="settled")
            row_u = tx._db.execute("SELECT basis FROM usage_ledger WHERE op=? AND kind='unit'", (op_usd_pk,)).fetchone()
            ev_u_info = json.loads(row_u["basis"])["evidence"]
            cq_u = resolve_cash_contribution(
                tx._db, Pricing(preferences=cli_fx_policy.pricing), evidence=ev_u, evidence_info=ev_u_info,
                selection={"api_channel": p_dec_usd.to_selection_stamp(model="grok-4.6")},
                policy=cli_fx_policy, operation_id="op-usd-ch",
            )
            assert cq_u.cash_cny == Decimal("0.30")
            assert cq_u.provenance == "frozen_unit"
            # USD budget on channel-enabled provider uses channel cash/FX (~$0.03003), NOT legacy 0.001 multiplier ($0.01)!
            usd_rep = cost_budget(tx._db, cli_fx_policy.budget["grok"], now + timedelta(seconds=1), provider="grok", policy=cli_fx_policy)
            # Clean up op-usd-ch row? No, check grounded_amount directly against channel cash / FX!
            assert usd_rep["windows"]["month"]["budget_currency"] == "USD"
            assert Decimal(usd_rep["windows"]["month"]["grounded_amount"]) > Decimal("0.02")
            # Missing chprice & chtariff snapshots both fail closed instead of falling back to live pricing!
            missing_price_sel = {"api_channel": {**p_dec_usd.to_selection_stamp(model="grok-4.6"), "tariff_digest": None, "price_digest": "f" * 64}}
            cq_miss = resolve_cash_contribution(
                tx._db, Pricing(preferences=cli_fx_policy.pricing), evidence=ev_u, evidence_info={},
                selection=missing_price_sel, policy=cli_fx_policy, operation_id="op-missing-snap",
            )
            assert cq_miss.status == "unpriced" and "missing_price_snapshot" in cq_miss.reasons
            missing_tariff_sel = {"api_channel": {**p_dec_usd.to_selection_stamp(model="grok-4.6"), "tariff_digest": "e" * 64}}
            cq_miss_t = resolve_cash_contribution(
                tx._db, Pricing(preferences=cli_fx_policy.pricing), evidence=ev_u, evidence_info={},
                selection=missing_tariff_sel, policy=cli_fx_policy, operation_id="op-missing-tariff",
            )
            assert cq_miss_t.status == "unpriced" and "missing_tariff_snapshot" in cq_miss_t.reasons

        # 11. P2-3: `calendar_override.json` loaded by `Pricing.for_state_root()` AND accepted by ModeBState.open()!
        from chancery.usage.pricing import _FROZEN_CALENDAR
        cal_doc = json.loads(_FROZEN_CALENDAR.decode("utf-8"))
        cal_doc["years"] = [2026, 2027, 2028]
        cal_doc["holidays"].append({"start": "2028-05-01", "end": "2028-05-05", "source": "days_2027"})
        cal_path = root / "calendar_override.json"
        cal_path.write_text(json.dumps(cal_doc), encoding="utf-8")
        cal_path.chmod(0o600)
        with open_state(root) as reopened:
            assert reopened.root == root
        p_ovr = Pricing.for_state_root(root, preferences=policy.pricing)
        cny_2028 = p_ovr.price_official_cny(
            "dsh", "deepseek-v4-flash",
            datetime(2028, 5, 1, 2, 0, tzinfo=UTC),  # 10:00 CST on overridden 2028 holiday -> off-peak!
            {"total_tokens": 1_000_000, "cache_read_tokens": 0, "output_tokens": 0},
            {"billing_method": "api_equivalent", "route": "standard"},
        )
        assert cny_2028["time_tier"] == "off_peak" and Decimal(cny_2028["cost_cny"]) == Decimal("1.00")

        # 11b. P1-5b: Unpriced settled unit on channel-stamped op (unknown model) MUST retain conservative hold!
        with state.write(notify=False) as tx:
            p_dec_unk = resolve_dispatch_channel(tx._db, policy, "grok", pricing=pricing)
            op_unk_pk = _insert_completed_op(
                tx, provider="grok", op_id="op-unk-hold", task_id="t-unk-hold", turn_id="turn-unk-hold",
                now_us=now_us + 250, selection={"api_channel": p_dec_unk.to_selection_stamp(model="grok-unknown-future")}, active=0,
            )
            reserve_cash_hold(
                tx, "grok", "op-unk-hold", op_pk=op_unk_pk, channel_tag="primary",
                pricing_mode="cny_per_official_usd", official_p90_usd=Decimal("1"),
                cash_p90_cny=Decimal("0.03"), cash_p90_usd=Decimal("0.005"), now_us=now_us + 250,
            )
            ref_unk = SimpleNamespace(task_id="t-unk-hold", operation_id="op-unk-hold", turn_id="turn-unk-hold", provider="grok")
            tx.apply_usage(UsageUnit(
                stream="grok:unk", unit_key="u-unk", kind="unit", source_kind="grok-acp", state="settled",
                revision=1, counts=grok_parts, basis=grok_basis, ref=ref_unk, model="grok-unknown-future", native_us=now_us + 250,
            ))
            assert is_operation_monetarily_complete(tx._db, op_unk_pk) == (True, False)
            assert "op-unk-hold" in read_cash_journal(tx._db, "grok").holds

        # 12. Gemini P1-3: `chancery channel claim` preview for `official_cny_table` target computes non-zero official CNY!
        with state.write(notify=False) as tx:
            dsh_q_fp = channel_fingerprint(salt, "dsh", "cc_switch", "dsh:unknown-preview-card")
            dsh_q_dec = resolve_dispatch_channel(tx._db, policy, "dsh", observations=[ChannelObservation("cc_switch", dsh_q_fp, dsh_q_fp[:10])], pricing=pricing)
            _insert_completed_op(
                tx, provider="dsh", op_id="op-dsh-q-prev", task_id="t-dsh-q-prev", turn_id="turn-dsh-q-prev",
                now_us=now_us + 300, selection={"api_channel": dsh_q_dec.to_selection_stamp(model="deepseek-v4-flash")}, active=0,
            )
            ref_dq = SimpleNamespace(task_id="t-dsh-q-prev", operation_id="op-dsh-q-prev", turn_id="turn-dsh-q-prev", provider="dsh")
            tx.apply_usage(UsageUnit(
                stream="dsh:qprev", unit_key="u-dq", kind="unit", source_kind="dsh-v4", state="settled",
                revision=1,
                counts={"input_tokens": 1_000_000, "uncached_input_tokens": 1_000_000, "cache_read_input_tokens": 0, "output_tokens": 0, "total_tokens": 1_000_000},
                basis={"provider": "dsh", "time_basis": "native_utc",
                       "billing_dimensions": {"billing_method": "api_equivalent", "route": "standard"}},
                ref=ref_dq, model="deepseek-v4-flash", native_us=now_us + 300,
            ))
        assert cli_main(["channel", "claim", "dsh", dsh_q_dec.tag, "official", "--state-dir", str(root), "--json"]) == 0
        dsh_prev = json.loads(capsys.readouterr().out)
        assert dsh_prev["applied"] is False and dsh_prev["matched_units"] == 1
        assert Decimal(dsh_prev["projected_cny"]) > Decimal("0")

        # 13. Unreadable CC Switch DB (OSError/PermissionError) degrades cleanly to status="conflict" (never uncaught crash)!
        from unittest.mock import patch
        from chancery.agents import MODEB_INVENTORY_CONFIG
        from chancery.agents.api_channels import probe_cc_switch_observation
        with state.write(notify=False) as tx:
            tx.put_meta("inventory", MODEB_INVENTORY_CONFIG, {"v": 1, "observed_us": now_us, "settings": {"cc_switch_consent": "yes", "consent_at": "2026-12-21T00:00:00Z"}})
        with state.read() as db, patch("chancery.agents.api_channels.cc_switch_stamps", side_effect=PermissionError("denied")):
            obs_err = probe_cc_switch_observation(db, "grok", state_root_id=salt, force_refresh=True)
            assert obs_err is not None and obs_err.status == "conflict" and obs_err.reason == "cc_switch_unreadable"
    finally:
        state.close()
