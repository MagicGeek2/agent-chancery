"""Wave 5 Phase 2 tests: unified ProviderBinding, dynamic Subscription <-> PAYG mode switching,
hard multiplier gate, cross-mode accounting isolation, native contradiction fail-closed guards,
warm followup / pre-send re-verification, kqueue BindingMonitor, and `policy subscription` CLI.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
import sys
from threading import Event
from types import SimpleNamespace

import pytest

from chancery.agents import api_channels, cc_switch, provider_bindings, quota_cache, subscription_tags
from chancery.agents.api_channels import (
    bind_channel_fingerprint,
    channel_projection,
    ensure_tariff_and_price_snapshots,
    resolve_dispatch_channel,
    state_root_salt,
)
from chancery.agents.provider_bindings import (
    BindingMonitor,
    CCSwitchSnapshot,
    LiveCCSwitchCard,
    build_operation_billing_stamp,
    project_provider_bindings,
    record_account_link,
    resolve_operation_billing,
    resolve_provider_binding,
)
from chancery.agents.quota import parse_agy_quota, parse_codex_quota
from chancery.agents.quota_history import History
from chancery.api import modeb_info
from chancery.cli import main as cli_main
from chancery.common import ToolError, utc_microseconds
from chancery.policy import gate
from chancery.policy.capabilities import RouteCandidate, SelectionRequest
from chancery.policy.config import parse_policy
from chancery.policy.selection import RouteBinding
from chancery.policy.store import load_policy_snapshot, publish_policy, read_file
from chancery.state.generation import open_state
from chancery.state.modeb_schema import schema_digest, validate_modeb_schema
from chancery.state.modeb_store import NativeBinding, ReserveRequest, UsageUnit, WriteEvidence
from chancery.state.types import AdmissionKey
from chancery.tasks.modeb import ModeBTaskService
from chancery.usage.budget import cost_budget
from chancery.usage.economics_cli import evaluate_pacing_and_ranking
from chancery.usage.estimator import EstimatorCorpus
from chancery.usage.evidence import iter_usage_evidence
from chancery.usage.modeb import provider_cost_rows
from chancery.usage.pricing import Pricing
from chancery.usage.profiles import build_efficiency_profiles
from chancery.usage.quota_economics import _read_operation_intervals, evaluate_subscription_economics


EXPECTED_MODEB2_DIGEST = "8c763e8586e290ec9122ce9269b6afa947c411cf626878564d021f3199a579f5"

MIXED_CODEX_POLICY = """\
schema = 1

[delegation]
allow = ["codex", "agy", "kimi", "dsh", "grok"]

[permissions.codex]
default = "native/native"
allowed = ["native/native", "workspace-write/on-request"]

[permissions.agy]
default = "native"
allowed = ["native"]

[permissions.kimi]
default = "default"
allowed = ["default"]

[permissions.dsh]
default = "auto-approve"
allowed = ["auto-approve"]

[permissions.grok]
default = "workspace-write"
allowed = ["workspace-write"]

[defaults.codex]
model = "gpt-6.3-astra"
effort = "high"

[defaults.dsh]
model = "deepseek-v4-flash"

[defaults.grok]
model = "grok-4.6"

[delegation.pricing]
display_currency = "CNY"

[delegation.subscriptions.bonde-james]
provider = "codex"
display_name = "Bonde James"
plan = "pro_200"
billing_model = "subscription"
monthly_fee = "200.00"
currency = "USD"

[delegation.subscriptions.spinningsnail]
provider = "codex"
display_name = "spinningsnail"
plan = "pro_200"
billing_model = "subscription"
monthly_fee = "200.00"
currency = "USD"
"""

MIXED_CODEX_WITH_CHANNEL_POLICY = (
    MIXED_CODEX_POLICY
    + """
[delegation.api_channels.codex]
default_tag = "cist"

[delegation.api_channels.codex.profiles.cist]
kind = "third_party"
display_name = "CIST Codex API"
pricing_mode = "cny_per_official_usd"
multiplier = "0.03"
"""
)

MIXED_CODEX_WITH_CHANNEL_AND_BUDGET_POLICY = (
    MIXED_CODEX_WITH_CHANNEL_POLICY
    + """
[delegation.budget.codex]
max_cost_cny_7d = "10.00"
max_cost_cny_month = "50.00"
cost_basis = "adjusted"
timezone = "Asia/Shanghai"
"""
)


def _init_state(tmp_path: Path, policy_text: str):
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


def _enable_consent(state) -> None:
    with state.write(notify=False) as tx:
        tx.put_meta(
            "inventory",
            "config/settings",
            {
                "v": 1,
                "observed_us": utc_microseconds(datetime.now(UTC)),
                "settings": {
                    "cc_switch_consent": "yes",
                    "cc_switch_consent_scope": cc_switch.CONSENT_SCOPE_V2,
                    "consent_at": "2026-12-22T00:00:00.000000Z",
                },
            },
        )


def _card(
    salt: str,
    provider: str,
    card_id: str,
    name: str,
    *,
    category: str = "official",
    mode_hint: str = "subscription",
    provider_type: str | None = None,
    cost_multiplier_hint: str | None = None,
) -> LiveCCSwitchCard:
    app_type = "grokbuild" if provider == "grok" else provider
    fp = api_channels.channel_fingerprint(salt, provider, "cc_switch", f"{app_type}:{card_id}")
    return LiveCCSwitchCard(
        provider=provider,
        app_type=app_type,
        card_fp=fp,
        card_short_id=fp[:10],
        display_name=name,
        category=category,
        provider_type=provider_type,
        mode_hint=mode_hint,
        cost_multiplier_hint=cost_multiplier_hint,
        is_current=True,
    )


def _cc_snap(
    cards: dict[str, LiveCCSwitchCard],
    *,
    ambiguous: tuple[str, ...] = (),
    db_mtime_us: int | None = None,
) -> CCSwitchSnapshot:
    return CCSwitchSnapshot(
        status="ok",
        consent_at="2026-12-22T00:00:00.000000Z",
        active_cards=cards,
        ambiguous_providers=ambiguous,
        db_mtime_us=db_mtime_us if db_mtime_us is not None else utc_microseconds(datetime(2026, 12, 22, 10, 0, tzinfo=UTC)),
    )


def _codex_quota_snap(
    ts: datetime,
    *,
    rem_5h: float = 80.0,
    rem_7d: float = 70.0,
    account_id: str = "acct-bonde",
    allowed: bool = True,
    reset_5h: int | None = None,
    reset_7d: int | None = None,
):
    r5 = reset_5h if reset_5h is not None else int((ts + timedelta(hours=4)).timestamp())
    r7 = reset_7d if reset_7d is not None else int((ts + timedelta(days=5)).timestamp())
    payload = {
        "rateLimitsByLimitId": {
            "codex": {
                "limitId": "codex",
                "planType": "pro",
                "primary": {"remainingPercent": rem_5h, "windowDurationMins": 300, "resetsAt": r5},
                "secondary": {"remainingPercent": rem_7d, "windowDurationMins": 10080, "resetsAt": r7},
            }
        },
        "ordinaryUsageAllowed": allowed,
        "spendControlReached": not allowed,
        "account": {"id": account_id},
    }
    snap = parse_codex_quota(payload, ts.isoformat().replace("+00:00", "Z"))
    assert snap is not None
    return snap


def _route(provider: str, *, route_id: str | None = None):
    return SimpleNamespace(
        provider=provider,
        family=provider,
        binding=RouteBinding(route_id=route_id),
        entry_id=f"{provider}:default",
        cwd="/tmp",
        context=(),
        program=(f"/usr/bin/{provider}", "v1"),
        path=f"/usr/bin/{provider}",
        home="/tmp",
    )


def _insert_op_with_usage(
    tx,
    *,
    provider: str,
    op_id: str,
    task_id: str,
    turn_id: str,
    now_us: int,
    selection: dict,
    model: str,
    parts: dict,
    basis: dict,
    frozen_pricing: dict | None = None,
    evidence_key_suffix: str = "1",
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
        "VALUES(?, ?, ?, 'dispatch', ?, ?, 2, ?, 'p', '', 1, 0, ?, '{\"v\":1}', 'succeeded', '{\"v\":1}')",
        (op_id, task_pk, provider, f"rk-{op_id}", b"\x02" * 32, now_us, json.dumps(selection)),
    )
    op_pk = tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (op_id,)).fetchone()[0]
    tx._db.execute(
        "INSERT INTO capacity(op, started_us, state, released_us, basis, proof, caller_key, granularity) "
        "VALUES(?, ?, 'released', ?, 'native_terminal', '{\"v\":1}', 'lead', 'session')",
        (op_pk, now_us, now_us + 5_000_000),
    )
    tx._db.execute(
        "INSERT INTO turn(op, turn_id, connection_id, owner_epoch, prompt_seq, binding, config, terminal_kind, "
        "terminal_us, terminal_basis, attribution, progress, transcript) "
        "VALUES(?, ?, 'c1', 1, 1, '{\"v\":1,\"session_id\":\"sess-1\"}', '{\"v\":1}', 'completed', ?, '{\"v\":1}', "
        "'{\"v\":1,\"final\":true}', '{\"v\":1}', '{\"v\":1}')",
        (op_pk, turn_id, now_us + 5_000_000),
    )
    ref = SimpleNamespace(task_id=task_id, operation_id=op_id, turn_id=turn_id, provider=provider)
    tx.apply_usage(UsageUnit(
        stream=f"{provider}:{op_id}",
        unit_key=f"u-{op_id}-{evidence_key_suffix}",
        kind="unit",
        source_kind="codex_token_usage" if provider == "codex" else f"{provider}-native",
        state="settled",
        revision=1,
        counts=parts,
        basis=basis,
        ref=ref,
        model=model,
        native_us=now_us + 5_000_000,
    ))
    return op_pk


def test_schema_digest_invariance_and_mixed_mode_policy_billing_model(tmp_path):
    """mode-b/2 schema_digest is unchanged and mixed-mode codex supports BOTH subscriptions and api_channels."""
    assert schema_digest() == EXPECTED_MODEB2_DIGEST
    policy = parse_policy(MIXED_CODEX_WITH_CHANNEL_POLICY.encode("utf-8"))
    assert "bonde-james" in policy.subscriptions
    assert "codex" in policy.api_channels
    # Mixed-mode codex declaring BOTH subscriptions and api_channels stays subscription by default.
    assert policy.billing_model_for("codex") == "subscription"
    assert policy.billing_model_for("codex", tag="bonde-james") == "subscription"
    assert policy.billing_model_for("codex", tag="cist") == "payg"
    # Live ProviderBinding takes precedence cleanly.
    assert policy.billing_model_for("codex", binding=SimpleNamespace(billing_model="payg")) == "payg"
    assert policy.billing_model_for("codex", binding=SimpleNamespace(billing_model="subscription")) == "subscription"
    assert policy.billing_model_for("codex", binding=SimpleNamespace(billing_model="unknown")) == "unknown"


def test_dynamic_mode_switching_and_hard_multiplier_gate(tmp_path, monkeypatch):
    """Flipping codex from Subscription -> PAYG hides quota, enforces confirmed multiplier gate, and keeps CNY budget optional."""
    root, state, snap = _init_state(tmp_path, MIXED_CODEX_POLICY)
    try:
        _enable_consent(state)
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        with state.read() as db:
            salt = state_root_salt(db)

        sub_card = _card(salt, "codex", "card-bonde", "Bonde James", category="official", mode_hint="subscription")
        payg_card = _card(
            salt,
            "codex",
            "card-cist",
            "CIST Codex",
            category="third_party",
            mode_hint="payg",
            provider_type="openai_api",
            cost_multiplier_hint="0.03",
        )
        # 1) Active subscription card -> subscription mode, multiplier_confirmed=True.
        cc_sub = _cc_snap({"codex": sub_card})
        with state.read() as db:
            b_sub = resolve_provider_binding(db, policy, "codex", cc_snapshot=cc_sub, env={}, pricing=pricing)
            assert b_sub.billing_model == "subscription"
            assert b_sub.billing_source == "cc_switch"
            assert b_sub.multiplier_confirmed is True
            assert b_sub.conflict_reason is None

        # 2) Flip to third-party PAYG card BEFORE api_channels.codex exists -> HARD multiplier gate!
        cc_payg = _cc_snap({"codex": payg_card})
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *_a, **_kw: cc_payg)
        with state.read() as db:
            b_unconf = resolve_provider_binding(db, policy, "codex", cc_snapshot=cc_payg, env={}, pricing=pricing)
            assert b_unconf.billing_model == "payg"
            assert b_unconf.multiplier_confirmed is False  # CC Switch hint "0.03" NEVER auto-confirms!
            assert b_unconf.cash_budget_configured is False
            assert b_unconf.budget_reminder is False

            proj = channel_projection(db, policy, extra_providers={"codex"}, pricing=pricing, probe_cc_switch=False)
            assert proj["codex"]["binding_state"] == "unconfigured"
            assert proj["codex"]["profiles"] == []

            # Pacing/ranking gates codex with `channel_multiplier_required`!
            res = evaluate_pacing_and_ranking(
                db,
                policy,
                pricing,
                {},
                {},
                providers=("codex",),
                now=datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
                request=SelectionRequest(task_tier=None),
            )
            assert len(res["ranked"]) == 1
            assert res["ranked"][0]["provider"] == "codex"
            assert res["ranked"][0]["eligible"] is False
            assert res["ranked"][0]["blocker"] == "channel_multiplier_required"

        # 3) Confirm CIST channel (0.03x) in policy.toml + bind active card, WITH NO cash budget configured!
        publish_policy(
            state,
            MIXED_CODEX_WITH_CHANNEL_POLICY.encode("utf-8"),
            expected_revision=read_file(root).revision,
            source="test",
        )
        with state.read() as db:
            policy_ch = load_policy_snapshot(root, db).document
        with state.write(notify=False) as tx:
            _, err = bind_channel_fingerprint(
                tx, policy_ch, "codex", "cist", b_unconf.to_cc_observation(),
            )
            assert err is None

        with state.read() as db:
            b_conf = resolve_provider_binding(db, policy_ch, "codex", cc_snapshot=cc_payg, env={}, pricing=pricing)
            assert b_conf.billing_model == "payg"
            assert b_conf.api_channel_tag == "cist"
            assert b_conf.multiplier_confirmed is True
            assert b_conf.cash_budget_configured is False
            assert b_conf.budget_reminder is True

            # Confirmed multiplier with NO cash budget succeeds cleanly & suppresses subscription quota gating!
            res_ok = evaluate_pacing_and_ranking(
                db,
                policy_ch,
                pricing,
                {"codex": {"freshness": "fresh", "ordinary_usage_allowed": False, "groups": []}},
                {},
                providers=("codex",),
                now=datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
                request=SelectionRequest(task_tier=None),
            )
            assert len(res_ok["ranked"]) == 1
            assert res_ok["ranked"][0]["provider"] == "codex"
            assert res_ok["ranked"][0]["eligible"] is True
            assert res_ok["ranked"][0]["billing_model"] == "payg"
            assert res_ok["ranked"][0]["budget_reminder"] is True

        # 4) gate.candidate() isolation:
        #    - PAYG mode ignores exhausted subscription quota.
        #    - Subscription mode ignores exhausted PAYG CNY cash budget.
        #    - Unknown mode fails closed with `binding_conflict`.
        exhausted_quota = {"freshness": "fresh", "ordinary_usage_allowed": False, "groups": []}
        exhausted_cny_budget = {
            "cost_budget": {
                "state": "exhausted",
                "windows": {"7d": {"state": "exhausted", "budget_currency": "CNY", "cost_basis": "adjusted"}},
            }
        }
        cand_payg = gate.candidate(
            "codex", "gpt-6.3-astra", "high", exhausted_quota, {}, None, billing_model="payg",
        )
        assert cand_payg.effective_blocker() is None
        cand_sub = gate.candidate(
            "codex", "gpt-6.3-astra", "high", {}, exhausted_cny_budget, policy_ch.budget.get("codex"),
            billing_model="subscription",
        )
        assert cand_sub.effective_blocker() is None
        cand_unk = gate.candidate(
            "codex", "gpt-6.3-astra", "high", {}, {}, None, billing_model="unknown",
        )
        assert cand_unk.effective_blocker() == "binding_conflict"
    finally:
        state.close()


def test_cross_mode_accounting_isolation_subscription_vs_payg(tmp_path):
    """Subscription ops NEVER count against PAYG cash budgets; PAYG ops NEVER pollute subscription economics/profiles/estimator."""
    root, state, snap = _init_state(tmp_path, MIXED_CODEX_WITH_CHANNEL_AND_BUDGET_POLICY)
    try:
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        now = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
        now_us = utc_microseconds(now)
        route = _route("codex")

        # Record 2 subscription quota samples for bonde-james in the SAME 5h/7d reset cycle!
        fixed_r5 = int((now + timedelta(hours=4)).timestamp())
        fixed_r7 = int((now + timedelta(days=5)).timestamp())
        q1_ts = now - timedelta(hours=2)
        q2_ts = now - timedelta(hours=1)
        q1 = _codex_quota_snap(q1_ts, rem_7d=90.0, account_id="acct-bonde", reset_5h=fixed_r5, reset_7d=fixed_r7)
        q2 = _codex_quota_snap(q2_ts, rem_7d=80.0, account_id="acct-bonde", reset_5h=fixed_r5, reset_7d=fixed_r7)
        quota_cache.merge(state, route, q1, policy=policy, clock=lambda: q1_ts)
        with state.read() as db:
            reg = subscription_tags.read_registry(db, "codex")
            bucket = next(iter(reg.untagged_buckets))
        subscription_tags.claim_untagged_bucket(state, policy, "codex", bucket, "bonde-james")
        quota_cache.merge(state, route, q2, policy=policy, clock=lambda: q2_ts)

        # gpt-6.3-astra standard tier (<=272k input): $8/1M uncached input, $40/1M output.
        # 200k uncached input ($1.60) + 210k output ($8.40) = $10.00 official USD!
        # At 0.03x PAYG multiplier -> ¥0.30 cash CNY!
        parts_10usd = {
            "input_tokens": 200_000,
            "uncached_input_tokens": 200_000,
            "cache_read_input_tokens": 0,
            "output_tokens": 210_000,
            "total_tokens": 410_000,
        }
        basis_codex = {
            "provider": "codex",
            "time_basis": "native_utc",
            "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard"},
        }

        with state.write(notify=False) as tx:
            t_snap, p_snap = ensure_tariff_and_price_snapshots(
                tx, "codex", policy.api_channels["codex"].profiles["cist"], pricing, observed_us=now_us,
            )
            # Op 1: Subscription op (`bonde-james`) — $10 official API equivalent, $0 cash PAYG!
            _insert_op_with_usage(
                tx,
                provider="codex",
                op_id="op-sub-1",
                task_id="task-sub-1",
                turn_id="turn-sub-1",
                now_us=utc_microseconds(now - timedelta(hours=1, minutes=30)),
                selection={
                    "v": 1,
                    "provider": "codex",
                    "model": "gpt-6.3-astra",
                    "effort": "high",
                    "subscription_tag": "bonde-james",
                    "billing": {"v": 1, "mode": "subscription", "source": "cc_switch", "binding_generation": 1, "subscription_tag": "bonde-james"},
                },
                model="gpt-6.3-astra",
                parts=parts_10usd,
                basis=basis_codex,
            )
            # Op 2: PAYG op (`cist`, 0.03x -> ¥0.30 cash CNY!) — MUST NOT leak into subscription economics/profiles!
            _insert_op_with_usage(
                tx,
                provider="codex",
                op_id="op-payg-1",
                task_id="task-payg-1",
                turn_id="turn-payg-1",
                now_us=utc_microseconds(now - timedelta(hours=1, minutes=20)),
                selection={
                    "v": 1,
                    "provider": "codex",
                    "model": "gpt-6.3-astra",
                    "effort": "high",
                    "api_channel": {
                        "tag": "cist",
                        "kind": "third_party",
                        "pricing_mode": "cny_per_official_usd",
                        "multiplier": "0.03",
                        "tariff_snapshot_id": t_snap,
                        "price_snapshot_id": p_snap,
                        "binding_state": "matched",
                        "generation": 1,
                    },
                    "billing": {"v": 1, "mode": "payg", "source": "cc_switch", "binding_generation": 2, "api_channel_tag": "cist"},
                },
                model="gpt-6.3-astra",
                parts=parts_10usd,
                basis=basis_codex,
                frozen_pricing={
                    "v": 1,
                    "api_channel_tag": "cist",
                    "channel_kind": "third_party",
                    "pricing_mode": "cny_per_official_usd",
                    "multiplier_applied": "0.03",
                    "tariff_snapshot_id": t_snap,
                    "price_snapshot_id": p_snap,
                    "official_usd": "10.00",
                    "cash_cny": "0.30",
                    "cash_usd": "0.04490480",
                    "fx_rate_used": "6.6808",
                    "settled_us": now_us,
                },
            )

        with state.read() as db:
            # 1. Shared classifier uses immutable admission stamps.
            assert resolve_operation_billing("codex", {"billing": {"mode": "payg"}}, policy=policy) == "payg"
            assert resolve_operation_billing("codex", {"billing": {"mode": "subscription"}}, policy=policy) == "subscription"

            # 2. Evidence filtering separates subscription vs PAYG cleanly.
            sub_units, _ = iter_usage_evidence(db, pricing, policy=policy, provider="codex", billing_model="subscription")
            payg_units, _ = iter_usage_evidence(db, pricing, policy=policy, provider="codex", billing_model="payg")
            assert [u.operation_id for u in sub_units] == ["op-sub-1"]
            assert [u.operation_id for u in payg_units] == ["op-payg-1"]

            # 3. quota_economics `_read_operation_intervals` excludes PAYG ops!
            intervals = _read_operation_intervals(
                db, policy, ("codex",), utc_microseconds(now - timedelta(hours=3)), now_us + 10_000_000,
            )
            assert len(intervals) == 1
            assert intervals[0].subscription_tag == "bonde-james"
            econ = evaluate_subscription_economics(db, policy, pricing, providers=("codex",), now=now)
            bonde_econ = next(s for s in econ["subscriptions"] if s["subscription_tag"] == "bonde-james")
            slot_7d = next(s for s in bonde_econ["slots"] if s["slot"] == "7d" or s.get("duration_minutes") == 10080)
            # Only 1 subscription task ($10), NEVER 2 ($20)!
            assert slot_7d["warmup_progress"]["tasks_observed"] == 1

            # 4. EstimatorCorpus partitions _samples (subscription) vs _payg_samples (PAYG)!
            all_units, _ = iter_usage_evidence(db, pricing, policy=policy, provider="codex")
            corpus = EstimatorCorpus(all_units)
            sub_keys = list(corpus._samples.keys())
            assert len(sub_keys) == 1
            assert sub_keys[0][:2] == ("codex", "bonde-james")
            assert len(corpus._samples[sub_keys[0]]) == 1
            payg_keys = list(corpus._payg_samples.keys())
            assert len(payg_keys) == 1
            assert payg_keys[0][0] == "codex"
            assert len(corpus._payg_samples[payg_keys[0]]) == 1

            # 5. Efficiency profiles exclude PAYG ops from subscription per_tag buckets!
            prof = build_efficiency_profiles(db, pricing, policy=policy, provider="codex")
            per_tag = prof["operation"]["per_tag"]
            assert len(per_tag) == 1
            assert per_tag[0]["subscription_tag"] == "bonde-james"
            assert per_tag[0]["sample_count"] == 1

            # 6. PAYG cash cost_budget counts ONLY the PAYG op (¥0.30), NEVER the subscription op!
            payg_rows = list(provider_cost_rows(
                db, "codex", pricing, utc_microseconds(now - timedelta(days=1)), now_us + 10_000_000,
                detailed=True, policy=policy, payg_only=True,
            ))
            assert len(payg_rows) == 1
            cb = cost_budget(
                db, policy.budget["codex"], now, provider="codex", state_root=root,
                preferences=policy.pricing, policy=policy,
            )
            win_7d = cb["windows"]["7d"]
            assert Decimal(win_7d["accounted_amount"]) == Decimal("0.30")
            assert Decimal(win_7d["limit_amount"]) == Decimal("10.00")
            assert Decimal(win_7d["available_amount"]) == Decimal("9.70")
    finally:
        state.close()


def test_native_contradiction_fail_closed_and_stale_startup_auth_tolerance(tmp_path):
    """Out-of-band env/auth/account contradictions fail closed, while stale startup program/* auth does NOT falsely conflict."""
    root, state, snap = _init_state(tmp_path, MIXED_CODEX_POLICY)
    try:
        _enable_consent(state)
        policy = snap.document
        pricing = Pricing(preferences=policy.pricing)
        with state.read() as db:
            salt = state_root_salt(db)

        cc_mtime_us = utc_microseconds(datetime(2026, 12, 22, 10, 0, tzinfo=UTC))
        sub_card = _card(salt, "codex", "card-bonde", "Bonde James", category="official", mode_hint="subscription")
        cc_sub = _cc_snap({"codex": sub_card}, db_mtime_us=cc_mtime_us)

        # Case A: OPENAI_BASE_URL set while CC Switch says official subscription -> native_mode_mismatch!
        with state.read() as db:
            b_env = resolve_provider_binding(
                db, policy, "codex", cc_snapshot=cc_sub,
                env={"OPENAI_BASE_URL": "https://relay.example.com/v1"}, pricing=pricing,
            )
            assert b_env.billing_model == "unknown"
            assert b_env.conflict_reason == "native_mode_mismatch"

        # Case B: Stale startup program/codex auth_method=api_key (observed BEFORE cc_db_mtime_us) -> NO false conflict!
        with state.write(notify=False) as tx:
            tx.put_meta(
                "inventory",
                "program/codex",
                {
                    "v": 1,
                    "provider": "codex",
                    "observed_us": cc_mtime_us + 90_000_000,
                    "settings": {"auth": {"method": "api_key", "status": "logged_in",
                                          "observed_at": "2026-12-22T09:59:00Z"}},
                },
            )
        with state.read() as db:
            b_stale = resolve_provider_binding(db, policy, "codex", cc_snapshot=cc_sub, env={}, pricing=pricing)
            assert b_stale.billing_model == "subscription"
            assert b_stale.conflict_reason is None

        # Case C: Fresh program/codex auth_method=api_key (observed AFTER cc_db_mtime_us) -> native_mode_mismatch!
        with state.write(notify=False) as tx:
            tx.put_meta(
                "inventory",
                "program/codex",
                {
                    "v": 1,
                    "provider": "codex",
                    "observed_us": cc_mtime_us + 60_000_000,
                    "settings": {"auth": {"method": "api_key", "status": "logged_in",
                                          "observed_at": "2026-12-22T10:01:00Z"}},
                },
            )
        with state.read() as db:
            b_fresh = resolve_provider_binding(db, policy, "codex", cc_snapshot=cc_sub, env={}, pricing=pricing)
            assert b_fresh.billing_model == "unknown"
            assert b_fresh.conflict_reason == "native_mode_mismatch"

        with state.write() as tx:
            provider_bindings.bump_binding_generation(tx, "codex", observed_us=cc_mtime_us,
                                                      cc_card_fp=sub_card.card_fp, billing_model="subscription")
        with state.read() as db:
            unrelated = replace(cc_sub, db_mtime_us=cc_mtime_us + 600_000_000)
            assert resolve_provider_binding(db, policy, "codex", cc_snapshot=unrelated,
                                            env={}).conflict_reason == "native_mode_mismatch"

        # Restore fresh chatgpt auth, then test Case D: out-of-band account switch (native_account_mismatch).
        with state.write(notify=False) as tx:
            tx.put_meta(
                "inventory",
                "program/codex",
                {
                    "v": 1,
                    "provider": "codex",
                    "observed_us": cc_mtime_us + 120_000_000,
                    "settings": {"auth": {"method": "chatgpt", "status": "logged_in"}},
                },
            )
        with state.write(notify=False) as tx:
            # First link card-bonde -> acct_fp_1.
            _, mm1 = record_account_link(
                tx, "codex",
                cc_card_fp=sub_card.card_fp, account_fp="a" * 64,
                billing_model="subscription", observed_us=cc_mtime_us + 130_000_000,
            )
            assert mm1 is None
            # Out-of-band login changes account to acct_fp_2 while CC Switch stays on card-bonde -> mismatch!
            _, mm2 = record_account_link(
                tx, "codex",
                cc_card_fp=sub_card.card_fp, account_fp="b" * 64,
                billing_model="subscription", observed_us=cc_mtime_us + 140_000_000,
            )
            assert mm2 == "native_account_mismatch"
        with state.read() as db:
            b_acct = resolve_provider_binding(db, policy, "codex", cc_snapshot=cc_sub, env={}, pricing=pricing)
            assert b_acct.conflict_reason == "native_account_mismatch"

        # Case E: Ambiguous CC Switch cards -> cc_switch_conflict!
        cc_ambig = _cc_snap({}, ambiguous=("codex",), db_mtime_us=cc_mtime_us)
        with state.read() as db:
            b_amb = resolve_provider_binding(db, policy, "codex", cc_snapshot=cc_ambig, env={}, pricing=pricing)
            assert b_amb.billing_model == "unknown"
            assert b_amb.conflict_reason == "cc_switch_conflict"
    finally:
        state.close()


def test_modeb_admission_reverification_and_warm_followup_guards(tmp_path, monkeypatch):
    """ModeBTaskService enforces hard multiplier gate, stamps immutable selection['billing'], and blocks warm followup drift."""
    root, state, snap = _init_state(tmp_path, MIXED_CODEX_WITH_CHANNEL_POLICY)
    try:
        _enable_consent(state)
        policy = snap.document
        with state.read() as db:
            salt = state_root_salt(db)

        sub_card = _card(salt, "codex", "card-bonde", "Bonde James", category="official", mode_hint="subscription")
        unconf_card = _card(salt, "codex", "card-unconf", "Unconfirmed Relay", category="third_party", mode_hint="payg", cost_multiplier_hint="0.05")
        cist_card = _card(salt, "codex", "card-cist", "CIST Codex", category="third_party", mode_hint="payg", cost_multiplier_hint="0.03")
        with state.write(notify=False) as tx:
            _, err = bind_channel_fingerprint(
                tx,
                policy,
                "codex",
                "cist",
                api_channels.ChannelObservation(
                    source="cc_switch",
                    fingerprint=cist_card.card_fp,
                    short_id=cist_card.card_short_id,
                    category=cist_card.category,
                    consent_at="2026-12-22T00:00:00.000000Z",
                ),
            )
            assert err is None

        active_cc = {"snap": _cc_snap({"codex": unconf_card})}
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *_a, **_kw: active_cc["snap"])
        # Ensure observe_native_binding doesn't pick up host ~/.codex/config.toml during unit tests.
        monkeypatch.setattr(provider_bindings, "probe_native_endpoint_observation", lambda *_a, **_kw: None)

        svc = ModeBTaskService(state, {"route_id": None, "env": {}})

        def _req(rk: str, *, selection_extra: dict | None = None):
            sel = {
                "settings": {"resolved": {"model": "gpt-6.3-astra", "reasoning_effort": "high"}},
                **(selection_extra or {}),
            }
            return SimpleNamespace(
                key=SimpleNamespace(provider="codex", kind="dispatch", request_key=rk),
                selection=sel,
            )

        # 1. Unconfirmed PAYG card -> _prepare_soft_hold raises channel_multiplier_required!
        with pytest.raises(ToolError) as exc_mult:
            svc._prepare_soft_hold(snap, _req("rk-1"))
        assert exc_mult.value.code == "channel_multiplier_required"

        # 2. Switch to confirmed CIST PAYG card (NO cash budget) -> succeeds cleanly with immutable PAYG billing stamp!
        active_cc["snap"] = _cc_snap({"codex": cist_card})
        hold = svc._prepare_soft_hold(snap, _req("rk-2"))
        assert hold is not None
        assert hold["billing_model"] == "payg"
        assert hold["has_cash_cap"] is False
        assert hold["provider_binding"].billing_model == "payg"
        assert hold["channel_decision"].tag == "cist"
        stamp_payg = build_operation_billing_stamp(hold["provider_binding"], api_channel_tag="cist")
        assert stamp_payg["mode"] == "payg"
        assert stamp_payg["api_channel_tag"] == "cist"
        assert "CIST" not in json.dumps(stamp_payg)

        # A switched subscription card needs its own identity before admission.
        active_cc["snap"] = _cc_snap({"codex": sub_card})
        with pytest.raises(ToolError) as pending:
            svc._prepare_soft_hold(snap, _req("rk-3"))
        assert pending.value.details["reason"] == "subscription_identity_reconciliation_required"
        subscription_tags.use_subscription_tag(state, policy, "codex", "bonde-james")
        quota_cache.merge(state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=policy)
        hold_sub = svc._prepare_soft_hold(snap, _req("rk-3"))
        assert hold_sub is not None
        assert hold_sub["billing_model"] == "subscription"
        assert hold_sub["provider_binding"].billing_model == "subscription"
        stamp_sub = build_operation_billing_stamp(hold_sub["provider_binding"], subscription_tag="bonde-james")
        assert stamp_sub["mode"] == "subscription"
        assert stamp_sub["subscription_tag"] == "bonde-james"
        assert "Bonde" not in json.dumps(stamp_sub)

        # 4. Warm followup guard: session started in subscription mode, CC Switch flipped to PAYG -> fail closed!
        from concurrent.futures import Future
        from chancery.api.identity import CallerIdentity

        now_us = utc_microseconds(datetime(2026, 12, 22, 12, 0, tzinfo=UTC))
        with state.write(notify=False) as tx:
            _insert_op_with_usage(
                tx,
                provider="codex",
                op_id="op-warm-1",
                task_id="task-warm-1",
                turn_id="turn-warm-1",
                now_us=now_us,
                selection={
                    "v": 1,
                    "provider": "codex",
                    "billing": stamp_sub,
                    "subscription_tag": "bonde-james",
                    "settings": {"resolved": {"model": "gpt-6.3-astra", "reasoning_effort": "high"}},
                },
                model="gpt-6.3-astra",
                parts={"input_tokens": 100, "uncached_input_tokens": 100, "cache_read_input_tokens": 0, "output_tokens": 50, "total_tokens": 150},
                basis={"provider": "codex", "time_basis": "native_utc", "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}},
            )

        class _WarmController:
            provider = "codex"
            native = object()
            stopping = Event()

            def post(self, fn):
                fut = Future()
                try:
                    fut.set_result(fn())
                except BaseException as exc:
                    fut.set_exception(exc)
                return fut

        svc._controllers["task-warm-1"] = _WarmController()
        active_cc["snap"] = _cc_snap({"codex": cist_card})
        audit = SimpleNamespace(
            caller=CallerIdentity("agy", "test"),
            log=SimpleNamespace(state=state, connection_id="c1"),
            connection_id="c1",
            context_key="ctx-1",
            invocation_id="inv-1",
            claude_process_session_id=None,
            claude_hook_session_id=None,
        )
        with pytest.raises(ToolError) as exc_warm:
            svc.followup(audit, "task-warm-1", "continue", "rk-warm-2")
        assert exc_warm.value.code == "channel_binding_mismatch"
        assert provider_bindings.sync_cc_switch_transitions(state)
        active_cc["snap"] = _cc_snap({"codex": sub_card})
        assert provider_bindings.sync_cc_switch_transitions(state)
        with pytest.raises(ToolError) as aba:
            svc.followup(audit, "task-warm-1", "continue", "rk-warm-3")
        assert aba.value.details["reason"] == "binding_generation_changed"
    finally:
        state.close()


def test_policy_subscription_cli_and_mcp_privacy_projection(tmp_path, capsys, monkeypatch):
    """`chancery policy subscription set|remove` preview -> CAS apply -> remove preserves verbatim names & never leaks local labels over MCP."""
    root, state, snap = _init_state(tmp_path, MIXED_CODEX_POLICY)
    state.close()

    # 1. Preview creating `team-alpha` with literal hyphen and `--currency USD`.
    rc = cli_main([
        "policy", "subscription", "set", "codex", "team-alpha",
        "--state-dir", str(root),
        "--plan", "pro_100",
        "--display-name", "team-alpha",
        "--monthly-fee", "100",
        "--currency", "USD",
        "--json",
    ])
    assert rc == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["schema"] == "policy-preview/1"
    assert preview["operation"] == "subscription"
    assert preview["applied"] is False
    assert preview["changed"] is True
    # Passing --currency USD for subscription monthly fee must NOT hijack pricing.display_currency ("CNY")!
    assert preview["pricing"]["display_currency"] == "CNY"
    base_rev = preview["base_revision"]

    # 2. Stale expected_revision fails with code `stale_revision`.
    rc_stale = cli_main([
        "policy", "subscription", "set", "codex", "team-alpha",
        "--state-dir", str(root),
        "--plan", "pro_100",
        "--expected-revision", "0" * 64,
        "--apply", "--json",
    ])
    assert rc_stale == 1
    stale_out = json.loads(capsys.readouterr().out)
    assert stale_out["error"]["code"] == "stale_revision"

    # 3. Apply with matching revision, plus update `bonde-james` display_name with spaces verbatim.
    rc_apply = cli_main([
        "policy", "subscription", "set", "codex", "team-alpha",
        "--state-dir", str(root),
        "--plan", "pro_100",
        "--display-name", "team-alpha",
        "--monthly-fee", "100",
        "--currency", "USD",
        "--expected-revision", base_rev,
        "--apply", "--json",
    ])
    assert rc_apply == 0
    applied = json.loads(capsys.readouterr().out)
    rev2 = applied["revision"]
    assert rev2 != base_rev

    parsed = parse_policy(read_file(root).data)
    assert parsed.subscriptions["team-alpha"].display_name == "team-alpha"
    assert parsed.subscriptions["team-alpha"].plan == "pro_100"
    assert parsed.subscriptions["team-alpha"].monthly_fee == Decimal("100")
    assert parsed.subscriptions["team-alpha"].currency == "USD"
    assert parsed.subscriptions["bonde-james"].display_name == "Bonde James"

    # 4. Cross-provider overwrite guard: `agy` cannot hijack `codex`'s `team-alpha`.
    rc_hijack = cli_main([
        "policy", "subscription", "set", "agy", "team-alpha",
        "--state-dir", str(root),
        "--plan", "pro",
        "--json",
    ])
    assert rc_hijack != 0
    assert "already belongs to codex" in capsys.readouterr().err

    # 5. Remove `team-alpha`.
    rc_rm = cli_main([
        "policy", "subscription", "remove", "team-alpha",
        "--provider", "codex",
        "--state-dir", str(root),
        "--expected-revision", rev2,
        "--apply", "--json",
    ])
    assert rc_rm == 0
    capsys.readouterr()
    assert "team-alpha" not in parse_policy(read_file(root).data).subscriptions

    # 6. Privacy boundary on MCP `modeb_info.quota_projections()`: raw CC Switch card name NEVER leaks!
    with open_state(root) as st:
        _enable_consent(st)
        with st.read() as db:
            salt = state_root_salt(db)
            secret_card = _card(salt, "grok", "card-priv", "PRIVATE_CC_CARD_LABEL", category="custom", mode_hint="payg")
            cc_priv = _cc_snap({"grok": secret_card})
            monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *_a, **_kw: cc_priv)
            pol = load_policy_snapshot(root, db).document
            fake_svc = SimpleNamespace(
                state=st,
                binding=RouteBinding(route_id=None),
                utc_clock=lambda: datetime(2026, 12, 22, 12, 0, tzinfo=UTC),
                allowed=lambda _p, _prov: True,
                projection_history=lambda *_a, **_kw: History(),
            )
            mcp_proj = modeb_info.quota_projections(
                db, fake_svc, pol, {"codex": {}, "grok": {}}, {}, providers=("codex", "grok"),
            )
            assert "provider_bindings" in mcp_proj
            assert "PRIVATE_CC_CARD_LABEL" not in json.dumps(mcp_proj)
            assert mcp_proj["provider_bindings"]["grok"]["display_name"] is None
            # Authorized local CLI (`include_local_labels=True`) gets verbatim card name.
            local_proj = project_provider_bindings(db, pol, providers=("grok",), cc_snapshot=cc_priv, include_local_labels=True)
            assert local_proj["grok"]["display_name"] == "PRIVATE_CC_CARD_LABEL"
            assert validate_modeb_schema(db).format == "mode-b/2"


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS kqueue BindingMonitor test")
def test_binding_monitor_kqueue_watches_cc_switch_and_stops_cleanly(tmp_path):
    """BindingMonitor detects WAL mutation via kqueue, clears process cache, invokes callback, and stops cleanly."""
    cc_dir = tmp_path / ".cc-switch"
    cc_dir.mkdir()
    db_file = cc_dir / "cc-switch.db"
    wal_file = cc_dir / "cc-switch.db-wal"
    db_file.write_bytes(b"db-init")
    wal_file.write_bytes(b"wal-init")

    fired = Event()
    monitor = BindingMonitor(cc_dir=cc_dir, debounce_seconds=0.05, on_change=fired.set)
    try:
        assert monitor.start() is True
        wal_file.write_bytes(b"wal-mutated-content")
        assert fired.wait(timeout=2.5), "BindingMonitor did not detect WAL mutation via kqueue"
    finally:
        monitor.stop()
    assert monitor._thread is None
    assert monitor._stop_r is None
    assert monitor._stop_w is None


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS guarded reader and kqueue")
@pytest.mark.parametrize("instances", [1, 6])
def test_real_monitor_log_churn_shm_feedback_and_rapid_aba(tmp_path, monkeypatch, instances):
    from contextlib import closing
    from time import monotonic, sleep
    from tests.contract.test_v025_cc_switch import database, save
    from tests.fixtures.platform import require_sandbox_exec

    require_sandbox_exec()
    _, db, writer = database(tmp_path)
    _, state, _ = _init_state(tmp_path, MIXED_CODEX_WITH_CHANNEL_POLICY)
    with closing(writer), closing(state):
        _enable_consent(state)
        for provider in ("codex", "agy", "kimi", "grokbuild", "dsh"):
            save(provider, "a", "Card", 1, writer)
        writer.execute("UPDATE providers SET category='official'")
        writer.commit()
        reads = []
        changed = [Event() for _ in range(instances)]
        launches = []
        command = cc_switch._guard_command

        def record_launch(*args):
            launches.append(args[1])
            return command(*args)

        def wait_for_scans():
            for done in changed:
                assert done.wait(4), reads
                done.clear()

        def observe(**kwargs):
            report = cc_switch.read_cards(**kwargs)
            reads.append(report.get("reason", report["status"]))
            return report

        def generations():
            with state.read() as ro:
                return {p: provider_bindings.read_binding_state(ro, p).binding_generation
                        for p in provider_bindings.EXECUTOR_PROVIDERS}

        def log():
            writer.execute("INSERT INTO credentials VALUES ('unrelated')")
            writer.commit()

        probe = provider_bindings.probe_live_cc_switch

        def isolated_probe(ro, **kwargs):
            return probe(ro, **{**kwargs, "cc_db": db})

        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", isolated_probe)
        assert provider_bindings.sync_cc_switch_transitions(state)
        route = _route("codex")
        quota_cache.merge(state, route, _codex_quota_snap(datetime.now(UTC)))
        initial = generations()
        with state.read() as ro:
            before = provider_bindings.capture_cc_probe_fence(ro, "codex")
            assert provider_bindings.check_quota_binding_invalidation(ro, "codex", quota_cache.cache_key(route)) is None
        monkeypatch.setattr(provider_bindings, "read_cards", observe)
        monkeypatch.setattr(cc_switch, "_guard_command", record_launch)
        monitors = [BindingMonitor(cc_dir=db.parent, state=state, debounce_seconds=0.35, on_change=done.set)
                    for done in changed]
        try:
            for monitor in monitors:
                assert monitor.start()
            children = [m._reader._child for m in monitors]
            assert launches == ["--guarded-monitor"] * instances
            log()
            wait_for_scans()
            count = len(reads)
            assert count >= instances
            shm = db.with_name(db.name + "-shm")
            shm.chmod(0o600)
            (db.parent / "unrelated").touch()
            sleep(0.6)
            assert not any(done.is_set() for done in changed)
            assert len(reads) == count  # No reader-generated NOTE_ATTRIB loop.
            assert generations() == initial
            for _ in range(15):
                log()
                sleep(0.01)
            wait_for_scans()
            writer.execute("UPDATE providers SET id='aborted' WHERE app_type='codex'")
            writer.rollback()
            assert writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
            wait_for_scans()
            assert generations() == initial
            assert not state.leases.pending_bindings(initial)
            for ident in ("b", "a"):
                writer.execute("UPDATE providers SET id=? WHERE app_type='codex'", (ident,))
                writer.commit()
                if ident == "b":
                    deadline = monotonic() + 2
                    while generations()["codex"] == initial["codex"] and monotonic() < deadline:
                        sleep(0.005)
                    assert generations()["codex"] > initial["codex"]
            wait_for_scans()
            assert generations() == {**initial, "codex": initial["codex"] + 2}
            assert launches == ["--guarded-monitor"] * instances
        finally:
            for monitor in monitors:
                monitor.stop()
        assert all(child.poll() is not None for child in children)
        with state.read() as ro:
            after = provider_bindings.capture_cc_probe_fence(ro, "codex")
            assert after.card_fp == before.card_fp and after.binding_generation > before.binding_generation
            assert provider_bindings.check_quota_binding_invalidation(
                ro, "codex", quota_cache.cache_key(route)) == "binding_generation_changed"


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS kqueue")
def test_monitor_stop_timeout_keeps_descriptors_until_owner_exits(tmp_path, monkeypatch):
    import os
    entered, release = Event(), Event()

    def wait_in_callback():
        entered.set()
        release.wait(5)

    db = tmp_path / "cc-switch.db"
    db.touch()
    monitor = BindingMonitor(cc_dir=tmp_path, on_change=wait_in_callback, debounce_seconds=0.05)
    try:
        assert monitor.start()
        thread = monitor._thread
        pipes = monitor._stop_r, monitor._stop_w
        db.write_bytes(b"changed")
        assert entered.wait(2)
        with monkeypatch.context() as patch:
            patch.setattr(thread, "join", lambda timeout: None)
            monitor.stop()
            assert monitor._thread is thread and thread.is_alive()
            assert not monitor.start()
            for fd in pipes:
                os.fstat(fd)
    finally:
        release.set()
        monitor.stop()
    assert monitor._stop_r is monitor._stop_w is monitor._thread is None
    assert monitor.start()
    monitor.stop()


def test_monitor_does_not_publish_recovery_fences_while_stopping(mixed, monkeypatch):
    monitor = BindingMonitor(state=mixed.state)

    def fail_during_shutdown():
        monitor._stopping = True
        raise OSError("shutdown")

    monkeypatch.setattr(mixed.state, "read", fail_during_shutdown)
    monitor._synchronize()
    assert not mixed.state.leases.pending_bindings(provider_bindings.EXECUTOR_PROVIDERS)


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS guarded reader and kqueue")
def test_monitor_rearms_after_atomic_database_replacement_and_wal_creation(tmp_path):
    import sqlite3
    from contextlib import closing
    from tests.contract.test_v025_cc_switch import database, save
    from tests.fixtures.platform import require_sandbox_exec

    require_sandbox_exec()
    _, db, old = database(tmp_path)
    _, replacement, new = database(tmp_path / "replacement")
    for connection, ident in ((old, "a"), (new, "b")):
        with closing(connection):
            save("codex", ident, "Card", 1, connection)
            connection.execute("UPDATE providers SET category='official'")
            connection.commit()
            connection.execute("PRAGMA journal_mode=DELETE")
    _, state, _ = _init_state(tmp_path, MIXED_CODEX_WITH_CHANNEL_POLICY)
    with closing(state):
        _enable_consent(state)
        done = Event()
        monitor = BindingMonitor(cc_dir=db.parent, state=state, debounce_seconds=0.1, on_change=done.set)

        def verify(ident):
            assert done.wait(4)
            done.clear()
            with state.read() as ro:
                card = provider_bindings.read_binding_state(ro, "codex").last_cc_card_fp
                assert card == api_channels.channel_fingerprint(state_root_salt(ro), "codex", "cc_switch",
                                                                f"codex:{ident}")

        try:
            assert monitor.start()
            replacement.replace(db)
            verify("b")
            with closing(sqlite3.connect(db)) as writer:
                writer.execute("PRAGMA journal_mode=WAL")
                for ident in ("c", "d"):
                    writer.execute("UPDATE providers SET id=?", (ident,))
                    writer.commit()
                    verify(ident)
        finally:
            monitor.stop()


@pytest.fixture
def mixed(tmp_path, monkeypatch):
    root, state, snap = _init_state(tmp_path, MIXED_CODEX_WITH_CHANNEL_POLICY)
    _enable_consent(state)
    salt = state.generation.state_root_id
    sub = _card(salt, "codex", "raw-card-private", "Private Card Label")
    relay = _card(salt, "codex", "raw-relay-private", "Private Relay Label",
                  category=None, mode_hint="payg", provider_type=None)
    live = SimpleNamespace(snap=_cc_snap({"codex": sub}))
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *a, **kw: live.snap)
    monkeypatch.setattr(provider_bindings, "probe_native_endpoint_observation", lambda *a, **kw: None)
    try:
        yield SimpleNamespace(root=root, state=state, snap=snap, policy=snap.document, live=live,
                              sub=sub, relay=relay, svc=ModeBTaskService(state, {"env": {}}))
    finally:
        state.close()


def _request(root, key="request"):
    return ReserveRequest(
        AdmissionKey("codex", "dispatch", key, "a" * 64, 2), str(root), str(root), "hello",
        selection={"settings": {"resolved": {"model": "gpt-6.3-astra"}}, "route_id": None},
        startup={"settings": {}}, receipt={"status": "accepted"},
    )


def _bind_relay(m):
    m.live.snap = _cc_snap({"codex": m.relay})
    with m.state.write() as tx:
        obs = resolve_provider_binding(tx._db, m.policy, "codex").to_cc_observation(m.live.snap.consent_at)
        assert bind_channel_fingerprint(tx, m.policy, "codex", "cist", obs)[1] is None


def test_no_card_rejects_deleted_named_binding_but_allows_implicit_default(mixed):
    m = mixed
    m.live.snap = _cc_snap({})
    empty = parse_policy(b"schema = 1\n")
    home = parse_policy(b"""
schema = 1
[delegation.subscriptions.agy-pro]
provider = "agy"
plan = "pro"
billing_model = "subscription"
route_id = "home"
""")
    with m.state.read() as db:
        implicit = resolve_provider_binding(db, empty, "agy", route_id="home")
        assert implicit.subscription_tag == "agy-default" and implicit.admission_blocker is None
    subscription_tags.use_subscription_tag(m.state, home, "agy", "agy-pro", route_id="home")
    with m.state.read() as db:
        assert resolve_provider_binding(db, home, "agy", route_id="home").subscription_tag == "agy-pro"
        for policy, route in [(empty, "home"), (home, "work")]:
            blocked = resolve_provider_binding(db, policy, "agy", route_id=route)
            assert blocked.subscription_tag is None and blocked.needs_identity_reconciliation
            assert blocked.admission_blocker == "subscription_identity_reconciliation_required"


def test_no_card_dispatch_uses_only_current_native_quarantine(mixed):
    m = mixed
    m.live.snap = _cc_snap({})
    route = _route("codex", route_id="home")
    quota_cache.merge(m.state, route, _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "codex")
        tag = reg.route_tags["home"]
        bucket = reg.untagged_buckets[tag]
        assert subscription_tags.valid_fingerprint(bucket["fingerprint"])
        binding = resolve_provider_binding(db, m.policy, "codex", route_id="home")
        assert binding.subscription_tag == tag and binding.account_fp == bucket["fingerprint"]
        assert binding.admission_blocker is None
    for change in ({"history_only": True}, {"route_id": "work"}, {"fingerprint": None},
                   {"fingerprint": "invalid"}, None):
        buckets = {tag: {**bucket, **change}} if change else {}
        with m.state.write() as tx:
            subscription_tags.write_registry(
                tx, "codex", replace(reg, untagged_buckets=buckets), observed_us=bucket["last_us"],
            )
        with m.state.read() as db:
            blocked = resolve_provider_binding(db, m.policy, "codex", route_id="home")
            assert blocked.subscription_tag is None and blocked.needs_identity_reconciliation


@pytest.fixture
def agy_home(mixed):
    m = mixed
    policy = publish_policy(m.state, (MIXED_CODEX_POLICY + """
[delegation.subscriptions.agy-pro]
provider = "agy"
plan = "pro"
billing_model = "subscription"
route_id = "home"
""").encode(), expected_revision=m.snap.revision, source="test")
    card = _card(m.state.generation.state_root_id, "agy", "native", "Fixture", provider_type="agy_oauth")
    m.live.snap = _cc_snap({"agy": card})
    route = _route("agy", route_id="home")
    now = datetime.now(UTC)

    def observe(i, tier, account="native"):
        data = {"account": {"id": account}, "plan_tier": tier, "groups": [
            {"name": "Gemini Models", "buckets": [
                {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.9,
                 "reset_at": (now + timedelta(hours=3)).isoformat()},
            ]},
        ]}
        snap = parse_agy_quota(0, {"status": "SUCCESS", "command": {"name": "usage", "data": data}},
                               (now - timedelta(minutes=60 - i * 5)).isoformat())
        assert snap is not None
        quota_cache.merge(m.state, route, snap, policy=policy.document)

    def reserve(key, **preset):
        request = _request(m.root, key=key)
        selection = {"settings": {"resolved": {"model": "gemini-3.1-pro"}}, "route_id": "home", **preset}
        request = replace(request, key=replace(request.key, provider="agy"), selection=selection)
        result = m.svc._reserve_operation(policy, request)
        with m.state.read() as db:
            row = db.execute("SELECT selection FROM operation WHERE operation_id=?", (result.ref.operation_id,)).fetchone()
            return json.loads(row[0])

    return policy, card, observe, reserve


@pytest.mark.parametrize("with_card", [True, False])
def test_missing_tier_keeps_native_conflict_until_explicit_recovery(mixed, agy_home, with_card):
    from chancery.agents.tag_history import summarize_tag_history

    m = mixed
    _, _, observe, reserve = agy_home
    if not with_card:
        m.live.snap = _cc_snap({})
    observe(0, "pro")
    observe(1, "ultra")
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        fp = reg.fingerprint_for_tag("agy-pro")
        conflict = reg.effective_tag("home")
        assert reg.untagged_buckets[conflict]["observed_plan"] == "ultra"
    observe(2, None)
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.effective_tag("home") == conflict
        assert reg.fingerprint_conflicts == {fp: "ultra"}
        assert summarize_tag_history(db, "agy", "agy-pro").sample_count == 1
        history = summarize_tag_history(db, "agy", conflict)
        assert history.sample_count == 2 and history.observed_plan == "ultra"
    stored = reserve("missing-tier")
    assert stored["subscription_tag"] == conflict and stored["observed_plan"] == "ultra"
    observe(3, "pro")
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert not reg.fingerprint_conflicts and reg.untagged_buckets[conflict]["history_only"]
        assert summarize_tag_history(db, "agy", "agy-pro").sample_count == 2
    restored = reserve("recovered")
    assert restored["subscription_tag"] == "agy-pro" and restored["observed_plan"] == "pro"


@pytest.mark.parametrize("missing_after_eviction", [False, True])
def test_evicted_native_conflict_blocks_returning_card_until_recovery(mixed, agy_home, missing_after_eviction):
    m = mixed
    policy, card, observe, reserve = agy_home
    observe(0, "pro")
    observe(1, "ultra")
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        fp = reg.fingerprint_for_tag("agy-pro")
        conflict = reg.effective_tag("home")
        assert reg.untagged_buckets[conflict]["observed_plan"] == "ultra"
    for i in range(8):
        other = _card(m.state.generation.state_root_id, "agy", f"other-{i}", "Other", provider_type="agy_oauth")
        m.live.snap = _cc_snap({"agy": other})
        observe(i + 2, "pro", account=f"other-{i}")
    m.live.snap = _cc_snap({"agy": card})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert len(reg.untagged_buckets) == 8 and conflict not in reg.untagged_buckets
        blocked = resolve_provider_binding(db, policy.document, "agy", route_id="home")
        assert blocked.needs_identity_reconciliation and blocked.subscription_tag is None
        assert reg.fingerprint_conflicts == {fp: "ultra"}
    with pytest.raises(ToolError) as exc:
        reserve("evicted")
    assert exc.value.details["reason"] == "subscription_identity_reconciliation_required"
    if missing_after_eviction:
        from chancery.agents.tag_history import summarize_tag_history

        observe(10, None)
        observe(11, None)
        with pytest.raises(ToolError) as exc:
            reserve("missing-after-eviction")
        assert exc.value.details["reason"] == "subscription_identity_reconciliation_required"
        with m.state.read() as db:
            reg = subscription_tags.read_registry(db, "agy")
            assert reg.fingerprint_conflicts == {fp: "ultra"}
            assert reg.untagged_buckets[reg.effective_tag("home")]["history_only"]
            assert summarize_tag_history(db, "agy", "agy-pro").sample_count == 1
            assert reg.untagged_buckets[reg.effective_tag("home")]["sample_count"] == 2
    observe(12, "pro")
    restored = reserve("restored")
    assert restored["subscription_tag"] == "agy-pro" and restored["observed_plan"] == "pro"
    with m.state.read() as db:
        assert not subscription_tags.read_registry(db, "agy").fingerprint_conflicts


def test_persisted_conflict_never_dispatches_a_different_legacy_tier(mixed, agy_home):
    _, _, observe, reserve = agy_home
    observe(0, "pro")
    observe(1, "free")
    observe(2, "ultra")
    with mixed.state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        free, = (tag for tag, b in reg.untagged_buckets.items() if b["observed_plan"] == "free")
        ultra = reg.effective_tag("home")
        # Simulate an older registry with a live Free bucket and Ultra evidence on another route.
        reg.untagged_buckets[free].pop("history_only", None)
        reg.untagged_buckets[ultra]["route_id"] = "work"
        subscription_tags.write_registry(tx, "agy", reg, observed_us=3)
    with pytest.raises(ToolError) as exc:
        reserve("wrong-tier")
    assert exc.value.details["reason"] == "subscription_identity_reconciliation_required"
    observe(3, None)
    with pytest.raises(ToolError) as exc:
        reserve("missing-on-home")
    assert exc.value.details["reason"] == "subscription_identity_reconciliation_required"
    with mixed.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.untagged_buckets[ultra]["route_id"] == "work"
        assert not reg.untagged_buckets[ultra].get("history_only")
    observe(4, "ultra")
    stored = reserve("fresh-ultra")
    assert stored["subscription_tag"] == ultra and stored["observed_plan"] == "ultra"


@pytest.mark.parametrize("with_card", [True, False])
def test_missing_tier_before_first_bind_keeps_native_quarantine(mixed, agy_home, with_card):
    from chancery.agents.tag_history import summarize_tag_history

    _, _, observe, reserve = agy_home
    if not with_card:
        mixed.live.snap = _cc_snap({})
    observe(0, "ultra")
    with mixed.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        original = reg.effective_tag("home")
        assert reg.untagged_buckets[original]["observed_plan"] == "ultra"
    observe(1, None)
    stored = reserve("still-unknown")
    assert stored["subscription_tag"] == original and stored["observed_plan"] == "ultra"
    with mixed.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert not reg.fingerprints and not reg.fingerprint_conflicts
        assert summarize_tag_history(db, "agy", "agy-pro").sample_count == 0
        history = summarize_tag_history(db, "agy", original)
        assert history.sample_count == 2 and history.observed_plan == "ultra"
    observe(2, "pro")
    restored = reserve("first-confirmed")
    assert restored["subscription_tag"] == "agy-pro" and restored["observed_plan"] == "pro"


def test_native_conflict_survives_another_cards_observation_until_recovery(mixed, agy_home):
    m = mixed
    _, card, observe, reserve = agy_home
    observe(0, "pro")
    observe(1, "free")
    observe(2, "ultra")
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        fp = reg.fingerprint_for_tag("agy-pro")
        ultra = reg.effective_tag("home")
        assert reg.untagged_buckets[ultra]["observed_plan"] == "ultra"
        assert len(reg.untagged_buckets) == 2
    other = _card(m.state.generation.state_root_id, "agy", "other", "Other", provider_type="agy_oauth")
    m.live.snap = _cc_snap({"agy": other})
    observe(3, "pro", account="other")
    with m.state.read() as db:
        current = subscription_tags.read_registry(db, "agy").effective_tag("home")
        assert current != ultra

    m.live.snap = _cc_snap({"agy": card})
    conflict = reserve("return")
    assert conflict["subscription_tag"] == conflict["billing"]["subscription_tag"] == ultra
    assert conflict["account_fingerprint"] == fp and conflict["observed_plan"] == "ultra"

    observe(4, "pro")
    with m.state.read() as db:
        buckets = subscription_tags.read_registry(db, "agy").untagged_buckets
        assert all(buckets[key]["history_only"] for key in reg.untagged_buckets)
        assert not buckets[current].get("history_only")
    recovered = reserve("recovered")
    assert recovered["subscription_tag"] == recovered["billing"]["subscription_tag"] == "agy-pro"
    assert recovered["account_fingerprint"] == fp and recovered["observed_plan"] == "pro"


@pytest.mark.parametrize("with_card", [True, False])
@pytest.mark.parametrize("recovered", [False, True])
@pytest.mark.parametrize("preselected", [False, True])
def test_native_plan_conflict_and_recovery_stamp_current_ledger(mixed, agy_home, with_card, recovered, preselected):
    m = mixed
    policy, card, observe, reserve = agy_home
    tiers = ("pro", "ultra", "pro") if recovered else ("pro", "ultra")
    for i, tier in enumerate(tiers):
        observe(i, tier)
    if not with_card:
        m.live.snap = _cc_snap({})
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        fp = reg.fingerprint_for_tag("agy-pro")
        assert fp and provider_bindings.read_binding_state(db, "agy").card_to_account[card.card_fp] == fp
        conflict, = reg.untagged_buckets
        assert reg.untagged_buckets[conflict]["observed_plan"] == "ultra"
        expected = "agy-pro" if recovered else conflict
        assert reg.effective_tag("home") == expected
        live = resolve_provider_binding(db, policy.document, "agy", route_id="home")
        assert live.subscription_tag == expected and live.account_fp == fp and live.admission_blocker is None
    preset = {"subscription_tag": expected, "observed_plan": tiers[-2]} if preselected else {}
    stored = reserve("request", **preset)
    assert stored["subscription_tag"] == stored["billing"]["subscription_tag"] == expected
    assert stored["account_fingerprint"] == stored["billing"]["account_fp"] == fp
    assert stored["observed_plan"] == tiers[-1]


def test_first_publication_after_upgrade_remembers_removed_scoped_default(mixed):
    from chancery.state.modeb_schema import read_meta

    m = mixed
    m.live.snap = _cc_snap({})
    previous = publish_policy(m.state, b"""
schema = 1
[delegation.subscriptions.agy-default]
provider = "agy"
plan = "pro"
billing_model = "subscription"
route_id = "home"
""", expected_revision=m.snap.revision, source="test")
    subscription_tags.use_subscription_tag(m.state, previous.document, "agy", "agy-default", route_id="home")
    with m.state.write() as tx:
        key = subscription_tags.subreg_key("agy")
        legacy = read_meta(tx._db, "inventory", key)
        del legacy["settings"]["default_tag_declared"]
        tx.put_meta("inventory", key, legacy)
        assert not subscription_tags.read_registry(tx._db, "agy").default_tag_declared
    empty = publish_policy(m.state, b"schema = 1\n", expected_revision=previous.revision, source="test")
    with m.state.read() as db:
        assert subscription_tags.read_registry(db, "agy").default_tag_declared
        for route in ("home", "work"):
            binding = resolve_provider_binding(db, empty.document, "agy", route_id=route)
            assert binding.needs_identity_reconciliation and binding.subscription_tag is None


def test_published_explicit_default_remains_declared_without_observations(mixed):
    m = mixed
    m.live.snap = _cc_snap({})
    published = publish_policy(m.state, b"""
schema = 1
[delegation.subscriptions.agy-default]
provider = "agy"
plan = "pro"
billing_model = "subscription"
""", expected_revision=m.snap.revision, source="test")
    empty = publish_policy(m.state, b"schema = 1\n", expected_revision=published.revision, source="test")
    with m.state.read() as db:
        assert subscription_tags.read_registry(db, "agy").default_tag_declared
        assert resolve_provider_binding(db, empty.document, "agy").needs_identity_reconciliation
        assert resolve_provider_binding(db, empty.document, "kimi").subscription_tag == "kimi-default"


def test_native_codex_link_wins_over_stale_card_tag_and_still_blocks_mismatch(mixed):
    m = mixed
    subscription_tags.use_subscription_tag(m.state, m.policy, "codex", "bonde-james")
    route = _route("codex")
    now = datetime.now(UTC)
    quota_cache.merge(m.state, route, _codex_quota_snap(now), policy=m.policy)
    with m.state.write() as tx:
        links = provider_bindings.read_account_links(tx._db, "codex")
        provider_bindings.write_account_links(tx, "codex", links, observed_us=1,
                                              tag_links={m.sub.card_fp: "stale-tag"})
    with m.state.read() as db:
        binding = resolve_provider_binding(db, m.policy, "codex")
        assert binding.account_fp == links[m.sub.card_fp]
        assert binding.subscription_tag == "bonde-james"
    with pytest.raises(ToolError) as exc:
        quota_cache.merge(m.state, route, _codex_quota_snap(now + timedelta(seconds=1), account_id="other"),
                          policy=m.policy)
    assert exc.value.details["reason"] == "native_account_mismatch"
    with m.state.read() as db:
        assert resolve_provider_binding(db, m.policy, "codex").conflict_reason == "native_account_mismatch"
        persisted = provider_bindings.read_binding_state(db, "codex")
        assert persisted.card_to_tag == {m.sub.card_fp: "stale-tag"}
        assert persisted.card_to_account == links


def test_mismatch_persists_only_conflict_and_requires_positive_recovery(mixed):
    m = mixed
    route = _route("codex")
    now = datetime.now(UTC)
    quota_cache.merge(m.state, route, _codex_quota_snap(now), policy=m.policy)

    def observations(db):
        return dict(db.execute("SELECT k,value FROM state_meta WHERE ns='inventory' AND k!='probe/ccbind-codex'"))

    with m.state.read() as db:
        before = observations(db)
        assert "probe/acclink-codex" in before
        assert json.loads(before["probe/acclink-codex"])["settings"]["format"] == "acclink/1"
        assert quota_cache.cache_key(route) in before
    for i, account in enumerate(("other-native-account", None), 1):
        q = replace(_codex_quota_snap(now + timedelta(seconds=i), rem_7d=1), observed_account_id=account)
        with pytest.raises(ToolError) as error:
            quota_cache.merge(m.state, route, q, policy=m.policy)
        assert error.value.code == "quota_unobserved"
        assert error.value.details["reason"] == "native_account_mismatch"
        with m.state.read() as db:
            after = observations(db)
            links = json.loads(after.pop("probe/acclink-codex"))["settings"]
            assert links["links"] == json.loads(before["probe/acclink-codex"])["settings"]["links"]
            assert links["mismatch_reason"] == {m.sub.card_fp: "native_account_mismatch"}
            assert after == {k: v for k, v in before.items() if k != "probe/acclink-codex"}
            binding = resolve_provider_binding(db, m.policy, "codex")
            assert binding.billing_model == "unknown"
            assert binding.conflict_reason == "native_account_mismatch"
        with pytest.raises(ToolError) as denied:
            m.svc._prepare_soft_hold(m.snap, _request(m.root))
        assert denied.value.details["reason"] == "native_account_mismatch"
    quota_cache.merge(m.state, route, _codex_quota_snap(now + timedelta(seconds=3)), policy=m.policy)
    with m.state.read() as db:
        assert resolve_provider_binding(db, m.policy, "codex").billing_model == "subscription"


@pytest.mark.parametrize("reason", ["cc_switch_busy_or_locked", "cc_switch_unclassified_card"])
def test_mixed_unreadable_or_unclassified_denies_admission(mixed, reason):
    m = mixed
    m.live.snap = (CCSwitchSnapshot(status="busy_or_locked") if reason.endswith("locked")
                   else _cc_snap({"codex": replace(m.sub, mode_hint="unknown")}))
    with pytest.raises(ToolError) as error:
        m.svc._prepare_soft_hold(m.snap, _request(m.root))
    assert error.value.details["reason"] == reason
    with m.state.read() as db:
        ranked = evaluate_pacing_and_ranking(db, m.policy, Pricing(), {}, {}, providers=("codex",),
                                            now=datetime.now(UTC))["ranked"][0]
        assert not ranked["eligible"] and ranked["blocker"] == reason
        m.live.snap = _cc_snap({})
        clean = resolve_provider_binding(db, m.policy, "codex")
        assert clean.cc_status == "no_active_card" and clean.admission_conflict is None


@pytest.mark.parametrize("pricing_mode,category", [("official_usd", None), ("official_cny_table", "custom")])
def test_third_party_cannot_use_official_tariff(mixed, pricing_mode, category):
    m = mixed
    m.relay = replace(m.relay, category=category)
    _bind_relay(m)
    # Simulate a stale registry whose profile was subsequently replaced by an official tariff.
    channels = m.policy.api_channels["codex"]
    profile = replace(channels.profiles["cist"], kind="official", pricing_mode=pricing_mode, multiplier=None)
    policy = replace(m.policy, api_channels={"codex": replace(channels, profiles={"cist": profile})})
    with m.state.write() as tx:
        binding = resolve_provider_binding(tx._db, policy, "codex")
        obs = binding.to_cc_observation()
        assert binding.conflict_reason == "incompatible_channel_pricing_mode"
        assert binding.multiplier_confirmed is False
        assert bind_channel_fingerprint(tx, policy, "codex", "cist", obs)[1] == binding.conflict_reason
        assert api_channels.switch_channel(tx, policy, "codex", "cist", bind_observation=obs)[1] == binding.conflict_reason
        assert api_channels.read_channel_registry(tx._db, "codex").generation == 1


def test_probe_fence_catches_changes_before_publication(mixed):
    m = mixed
    active, empty = m.live.snap, _cc_snap({})
    for before, after in [(active, empty), (empty, active), (active, replace(active, consent_at="changed")),
                          (active, CCSwitchSnapshot(status="busy_or_locked")), (active, active)]:
        m.live.snap = before
        with m.state.read() as db:
            fence = provider_bindings.capture_cc_probe_fence(db, "codex")
        if before == after:
            subscription_tags.use_subscription_tag(m.state, m.policy, "codex", "bonde-james")
        m.live.snap = after
        with pytest.raises(ToolError) as error:
            quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)),
                              policy=m.policy, expected_cc_fence=fence)
        assert error.value.details["reason"] == "route_mismatch"
    with pytest.raises(ToolError, match="binding changed"):
        quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)),
                          policy=m.policy, expected_cc_card_fp=None)
    with m.state.read() as db:
        assert quota_cache.load(db, _route("codex")) is None


@pytest.mark.parametrize("mode", ["subscription", "payg"])
def test_durable_aba_rejected_at_prompt_bind(mixed, monkeypatch, mode):
    from chancery.tasks.modeb_controller import ModeBController, _Send

    m = mixed
    if mode == "payg":
        _bind_relay(m)
        other = m.sub
    else:
        subscription_tags.use_subscription_tag(m.state, m.policy, "codex", "bonde-james")
        quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
        other = _card("salt", "codex", "unlinked", "Other")
    original = m.live.snap
    res = m.svc._reserve_operation(m.snap, _request(m.root))
    with m.state.read() as db:
        row = db.execute("SELECT selection,owner_epoch FROM operation o JOIN task t ON o.task=t.id "
                         "WHERE o.operation_id=?", (res.ref.operation_id,)).fetchone()
        stamp = json.loads(row[0])["billing"]
        assert stamp["mode"] == mode
        assert stamp["binding_generation"] == provider_bindings.read_binding_state(db, "codex").binding_generation
        live = resolve_provider_binding(db, m.policy, "codex")
        assert provider_bindings.verify_binding_identity(stamp, live) is None
        if mode == "subscription":
            assert stamp["account_fp"] == live.account_fp and live.account_fp
            for changes in ({"account_fp": None}, {"account_fp": "c" * 64}, {"subscription_tag": "other"}):
                assert provider_bindings.verify_binding_identity(stamp, replace(live, **changes))
        else:
            assert provider_bindings.verify_binding_identity(stamp, replace(live, api_channel_tag="other"))
        endpoint = api_channels.ChannelObservation("endpoint", "d" * 64, "d" * 10)
        changed = replace(live, native=replace(live.native, endpoint_obs=endpoint))
        assert provider_bindings.verify_binding_identity(stamp, changed)[1] == "endpoint_changed"

    m.live.snap = _cc_snap({"codex": other})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    assert not provider_bindings.sync_cc_switch_transitions(m.state)
    with m.state.read() as db:
        pending = resolve_provider_binding(db, m.policy, "codex")
        assert pending.needs_identity_reconciliation
        assert pending.subscription_tag is pending.account_fp is None
        service = SimpleNamespace(state=m.state, binding=RouteBinding(), utc_clock=lambda: datetime.now(UTC),
                                  allowed=lambda *_: True, projection_history=lambda *a, **kw: History())
        view = modeb_info.quota_projections(db, service, m.policy, {"codex": {}}, {})
        assert view["subscription_tags"]["codex"]["active_tag"] is None
        assert view["provider_bindings"]["codex"]["conflict_reason"] == "subscription_identity_reconciliation_required"
    with pytest.raises(ToolError) as error:
        m.svc._prepare_soft_hold(m.snap, _request(m.root))
    assert error.value.details["reason"] == "subscription_identity_reconciliation_required"
    m.live.snap = original
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    with m.state.read() as db:
        current = resolve_provider_binding(db, m.policy, "codex")
        assert current.binding_generation == stamp["binding_generation"] + 2
        assert current.billing_model == mode
        assert current.cc_card.card_fp == stamp["cc_card_fp"]
    controller = ModeBController(m.svc, res.ref, str(m.root), None, None, SimpleNamespace(epoch=row[1]))
    monkeypatch.setattr(m.svc, "check_effective", lambda *a, **kw: None)
    send = _Send(res.ref, "prompt", "prompt", native=NativeBinding("home", "session", "c1", row[1], 1))
    with pytest.raises(ToolError) as denied:
        controller._arm(send, b"prompt")
    assert denied.value.details["reason"] == "binding_generation_changed"
    assert send.armed is None


@pytest.mark.parametrize("coverage,state", [("conflict", "ok"), ("uncovered_active", "ok"), ("complete", "unknown")])
def test_locked_cash_budget_recheck_and_uncapped_dispatch(mixed, monkeypatch, coverage, state):
    from chancery.usage import budget

    m = mixed
    _bind_relay(m)
    capped = SimpleNamespace(document=parse_policy(MIXED_CODEX_WITH_CHANNEL_AND_BUDGET_POLICY.encode()), catalog_path=None)
    calls = []

    def usage(*a, **kwargs):
        calls.append(1)
        window = {"state": "ok", "coverage": "complete", "available_amount": "100",
                  "budget_currency": "CNY", "limit_amount": "100"}
        windows = {"7d": window, "month": dict(window)}
        if len(calls) > 1:
            windows["month"].update(coverage=coverage, state=state)
        return {"codex": {"cost_budget": {"windows": windows}}}

    monkeypatch.setattr(budget, "policy_usage", usage)
    request = _request(m.root)
    with pytest.raises(ToolError) as blocked:
        m.svc._reserve_operation(capped, request)
    assert blocked.value.code == "budget_unknown"
    assert blocked.value.details["window"] == "month"
    assert len(calls) == 2
    assert not m.svc._reserve_operation(m.snap, request).replayed
    assert len(calls) == 2


def test_first_profile_creation_and_channel_bind_cas(tmp_path, capsys, monkeypatch):
    root, state, _ = _init_state(tmp_path, MIXED_CODEX_POLICY.split("[delegation.subscriptions.")[0])
    _enable_consent(state)
    relay = _card(state.generation.state_root_id, "codex", "relay-raw-id", "Private  Relay",
                  category="custom", mode_hint="payg")
    state.close()
    common = ["--state-dir", str(root), "--json"]
    for command in [
        ["subscription", "set", "codex", "first", "--plan", "pro_100", "--monthly-fee", "100",
         "--currency", "USD", "--display-name", "First  Plan"],
        ["channel", "set", "codex", "first-relay", "--kind", "third_party",
         "--pricing-mode", "cny_per_official_usd", "--multiplier", "0.03", "--display-name", "First Relay"],
    ]:
        assert cli_main(["policy", *command, *common, "--apply"]) == 0
        assert json.loads(capsys.readouterr().out)["revision"] == read_file(root).revision
    policy = parse_policy(read_file(root).data)
    sub = policy.subscriptions["first"]
    assert (sub.provider, sub.plan, sub.monthly_fee, sub.currency) == ("codex", "pro_100", Decimal(100), "USD")
    assert sub.display_name == "First  Plan"
    channel = policy.api_channels["codex"]
    profile = channel.profiles["first-relay"]
    assert channel.default_tag == "first-relay" and profile.display_name == "First Relay"
    assert (profile.kind, profile.pricing_mode, profile.multiplier) == ("third_party", "cny_per_official_usd", Decimal("0.03"))
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *a, **kw: _cc_snap({"codex": relay}))
    with open_state(root) as state, state.read() as db:
        binding = project_provider_bindings(db, policy, providers=("codex",), env={})["codex"]
        generation = binding["binding_generation"]
        assert binding["cc_card_short_id"] == relay.card_short_id
    cmd = ["channel", "bind", "codex", "first-relay", *common, "--expected-card-short-id"]
    for short_id, expected, error in [
        ("", generation, "cc_switch_card_changed"),
        ("  ", generation, "cc_switch_card_changed"),
        ("wrong", generation, "cc_switch_card_changed"),
        (relay.card_short_id, generation + 1, "stale_binding_generation"),
        (relay.card_short_id, generation, None),
        (relay.card_short_id, generation, "stale_binding_generation"),
    ]:
        with open_state(root) as state, state.read() as db:
            before = api_channels.read_channel_registry(db, "codex")
        rc = cli_main([*cmd, short_id, "--expected-binding-generation", str(expected)])
        out = json.loads(capsys.readouterr().out)
        with open_state(root) as state, state.read() as db:
            after = api_channels.read_channel_registry(db, "codex")
        if error:
            assert rc == 1 and out["error"]["code"] == error
            assert before == after
        else:
            assert rc == 0 and after.generation == before.generation + 1


def test_retry_cooldown_scoped_to_probe_identity(mixed, monkeypatch):
    from chancery.agents.quota import QuotaResult
    from chancery.agents.quota_service import QuotaService

    m = mixed
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    route = _route("codex")
    route.path = sys.executable
    now = datetime.now(UTC)
    service = QuotaService({"codex": route}, RouteBinding(), state=m.state,
                           utc_clock=lambda: now, codex_binary=sys.executable)
    key = service.route_key("codex")
    calls = []

    def failed(*args):
        calls.append(1)
        return QuotaResult(reason="timeout")

    monkeypatch.setattr(service, "_probe", failed)
    assert service.refresh("codex").reason == "timeout"
    assert service.refresh("codex") is None
    quota_cache.record_watch_failure(m.state, key, "binding", now, 30)

    def cooling():
        with m.state.read() as db:
            return quota_cache.watch_cooling(db, key, "binding", m.state.generation.install_epoch,
                                             utc_microseconds(now), 0, 30)
    assert cooling()
    m.live.snap = _cc_snap({"codex": _card("salt", "codex", "new-card", "New")})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    assert not cooling()
    assert service.stale_providers(m.policy, ("codex",)) == ("codex",)
    assert service.refresh("codex").reason == "timeout"
    assert len(calls) == 2
    subscription_tags.use_subscription_tag(m.state, m.policy, "codex", "bonde-james")
    assert service.refresh("codex").reason == "timeout"
    assert len(calls) == 3


def _ten_dollar_op(tx, op, when, selection, *, frozen=False, gap=False):
    pk = _insert_op_with_usage(
        tx, provider="codex", op_id=op, task_id=f"task-{op}", turn_id=f"turn-{op}",
        now_us=utc_microseconds(when), selection={"v": 1, **selection}, model="gpt-6.3-astra",
        parts={"input_tokens": 200_000, "uncached_input_tokens": 200_000, "cache_read_input_tokens": 0,
               "output_tokens": 210_000, "total_tokens": 410_000},
        basis={"provider": "codex", "time_basis": "native_utc",
               "billing_dimensions": {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}},
    )
    if frozen:
        # A migrated operation may have a channel only on its settled unit.
        tx._db.execute("UPDATE usage_ledger SET basis=json_set(basis, '$.evidence.pricing.api_channel_tag', 'cist') "
                       "WHERE op=? AND kind='unit'", (pk,))
    if gap:
        tx.apply_usage(UsageUnit(
            stream=f"codex:{op}", unit_key="scan", kind="scan", source_kind="codex_token_usage",
            state="partial", revision=1, basis={"provider": "codex", "reason": ["incomplete_coverage"]},
            ref=SimpleNamespace(provider="codex", task_id=f"task-{op}", turn_id=f"turn-{op}", operation_id=op),
        ))


def test_payg_ten_dollars_and_scan_gap_do_not_enter_subscription_pacing(mixed):
    from chancery.agents.tag_history import read_tag_history
    from chancery.usage.economics_cli import _slot_economics_index
    from chancery.usage.quota_economics import compute_slot_economics

    m = mixed
    tag = "bonde-james"
    now = datetime(2026, 12, 22, 12, tzinfo=UTC)
    now_us = utc_microseconds(now)
    start = now - timedelta(hours=2)
    pricing = Pricing(preferences=m.policy.pricing)
    subscription_tags.use_subscription_tag(m.state, m.policy, "codex", tag)
    for t, left in ((start, 90), (now, 80)):
        q = _codex_quota_snap(t, rem_7d=left, reset_5h=int(now.timestamp()) + 7200,
                              reset_7d=int(now.timestamp()) + 432000)
        quota_cache.merge(m.state, _route("codex"), q, policy=m.policy, clock=lambda: t)
    with m.state.write() as tx:
        _ten_dollar_op(tx, "only-payg", now - timedelta(hours=1),
                       {"billing": {"mode": "payg"}, "subscription_tag": tag}, gap=True)
    with m.state.read() as db:
        units, gaps = iter_usage_evidence(db, pricing, policy=m.policy, provider="codex")
        assert len(units) == len(gaps) == 1
        assert units[0].official_cost_usd == Decimal("10.00")
        assert units[0].billing_model == gaps[0].billing_model == "payg"
        assert units[0].subscription_tag == gaps[0].subscription_tag == tag
        hist = read_tag_history(db, "codex", tag, now_us=now_us)
        direct = compute_slot_economics(hist, units, gaps, group="default", slot="secondary", pricing=pricing)
        index = _slot_economics_index(db, m.policy, pricing, provider_tags={"codex": tag},
                                      units=units, gaps=gaps, op_intervals=[], now_us=now_us,
                                      since_us=utc_microseconds(start))
        for slot in (direct, index["codex", tag, "default", "7d"]):
            assert slot.observed_span_days > 0
            assert slot.observed_period_delivered_usd == Decimal("0.00")
            assert slot.excluded_segments.get("evidence_gap", 0) == 0
        positive = compute_slot_economics(hist, [replace(units[0], billing_model="subscription")], [],
                                          group="default", slot="secondary", pricing=pricing)
        assert positive.observed_period_delivered_usd == Decimal("10.00")
        tainted = compute_slot_economics(hist, [], [replace(gaps[0], billing_model="subscription")],
                                         group="default", slot="secondary", pricing=pricing)
        assert tainted.excluded_segments["evidence_gap"] == 1


def test_legacy_and_frozen_operations_have_immutable_classification(mixed):
    now = datetime.now(UTC)
    policy = replace(mixed.policy, subscriptions={})
    pricing = Pricing(preferences=policy.pricing)
    assert policy.billing_model_for("codex") == "payg"
    assert resolve_operation_billing("codex", {}, policy=policy) == "subscription"
    with mixed.state.write() as tx:
        _ten_dollar_op(tx, "legacy", now, {})
        _ten_dollar_op(tx, "frozen", now, {}, frozen=True, gap=True)
        _ten_dollar_op(tx, "contradiction", now, {"billing": {"mode": "subscription"}}, frozen=True, gap=True)
    with mixed.state.read() as db:
        units, gaps = iter_usage_evidence(db, pricing, policy=policy)
        assert [(u.operation_id, u.billing_model) for u in units] == [("legacy", "subscription"), ("frozen", "payg")]
        assert [(g.operation_id, g.billing_model) for g in gaps] == [("frozen", "payg")]
        start, end = utc_microseconds(now), utc_microseconds(now + timedelta(minutes=1))
        assert len(_read_operation_intervals(db, policy, ("codex",), start, end)) == 1
        assert len(list(provider_cost_rows(db, "codex", pricing, start, end, payg_only=True))) == 2
    assert resolve_operation_billing("codex", {"billing": {"mode": "subscription"},
                                               "api_channel": {"tag": "cist"}}) == "unknown"


def test_private_card_fields_absent_from_registries_and_public_projection(mixed):
    m = mixed
    quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    _bind_relay(m)
    m.svc._reserve_operation(m.snap, _request(m.root))
    with m.state.read() as db:
        registry = dict(db.execute("SELECT k,value FROM state_meta WHERE ns='inventory'"))
        for prefix in ("probe/acclink-", "probe/ccbind-", "probe/qbind-", "probe/chtariff-", "probe/chreg-"):
            assert any(key.startswith(prefix) for key in registry)
        assert "card_to_account" not in registry["probe/ccbind-codex"]
        projection = project_provider_bindings(db, m.policy, providers=("codex",), include_local_labels=False)
        receipt = db.execute("SELECT selection FROM operation").fetchone()[0]
        public = json.dumps([registry, projection, receipt])
        for marker in ("raw-card-private", "raw-relay-private", "Private Card Label", "Private Relay Label"):
            assert marker not in public


def test_unidentified_reading_after_switch_never_uses_previous_subscription(mixed):
    from chancery.agents.tag_history import summarize_tag_history

    m = mixed
    t = datetime.now(UTC)
    route = _route("codex")
    subscription_tags.use_subscription_tag(m.state, m.policy, "codex", "bonde-james")
    quota_cache.merge(m.state, route, _codex_quota_snap(t), policy=m.policy)
    new_card = _card("salt", "codex", "another-sub", "Other")
    m.live.snap = _cc_snap({"codex": new_card})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    anonymous = replace(_codex_quota_snap(t + timedelta(minutes=1)), observed_account_id=None)
    quota_cache.merge(m.state, route, anonymous, policy=m.policy)
    with m.state.read() as db:
        current = resolve_provider_binding(db, m.policy, "codex")
        assert current.account_fp is None
        assert current.needs_identity_reconciliation and current.subscription_tag is None
        isolated = subscription_tags.read_registry(db, "codex").active_tag
        assert subscription_tags.is_untagged(isolated)
        assert summarize_tag_history(db, "codex", "bonde-james").sample_count == 1
        assert summarize_tag_history(db, "codex", isolated).sample_count == 1
    _assert_reservation_blocked(m, "subscription_identity_reconciliation_required")


def test_new_card_name_blocks_preexisting_mcp_note(tmp_path, monkeypatch):
    from chancery.agents import _set_modeb_user_field, probe
    from chancery.agents.routes import Route
    from chancery.state.modeb_schema import read_meta

    route = Route("codex", "/fixture/home", "", "/fixture/codex", "fixture")
    routes = {"codex": route}
    now = datetime.now(UTC).isoformat()
    with open_state(tmp_path / "state") as state:
        _enable_consent(state)
        probe.record_probes(state, routes, {"codex": probe.Probe("1", "ok", None)}, now, source="service_start")
        key = modeb_info.entry_key(route)
        with state.write() as tx:
            saved = read_meta(tx._db, "inventory", key)
            _set_modeb_user_field(saved["settings"], "note", "Assigned to Private New Label", now)
            tx.put_meta("inventory", key, saved)

        def live(db, *, private_note_labels):
            private_note_labels.append(("Private New Label", "raw-private-id"))
            return _cc_snap({})

        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", live)
        with state.read() as db:
            entry, = modeb_info.inventory(db, routes, include_success=False)["entries"]
            assert entry["note"] is None
            assert "Private New Label" in read_meta(db, "inventory", key)["settings"]["note"]


def test_binding_update_migrates_legacy_links_before_replacing_ccbind(mixed):
    m = mixed
    old_link = {m.sub.card_fp: "b" * 64}
    with m.state.write() as tx:
        tx.put_meta("inventory", "probe/ccbind-codex", {
            "v": 1, "observed_us": 1, "settings": {"format": "ccbind/1", "card_to_account": old_link},
        })
        provider_bindings.bump_binding_generation(tx, "codex", observed_us=2, cc_card_fp=m.sub.card_fp)
    with m.state.read() as db:
        assert provider_bindings.read_account_links(db, "codex") == old_link
        records = dict(db.execute("SELECT k,value FROM state_meta WHERE ns='inventory'"))
        assert "card_to_account" not in records["probe/ccbind-codex"]
        assert json.loads(records["probe/acclink-codex"])["settings"]["links"] == old_link


def _assert_reservation_blocked(m, reason):
    with pytest.raises(ToolError) as denied:
        m.svc._reserve_operation(m.snap, _request(m.root))
    assert denied.value.details["reason"] == reason


@pytest.mark.parametrize("race", ["account", "card", "generation"])
def test_catalog_reconciles_before_publishing_quota(mixed, race):
    from time import monotonic
    from chancery.agents.quota import QuotaResult
    from chancery.agents.quota_service import QuotaService

    m = mixed
    route = _route("codex")
    route.path = sys.executable
    service = QuotaService({"codex": route}, RouteBinding(), state=m.state, codex_binary=sys.executable)
    key = service.route_key("codex")
    now = datetime.now(UTC)
    quota_cache.merge(m.state, key, _codex_quota_snap(now, rem_5h=5), policy=m.policy)
    assert service._visible_entry(key).snapshot.groups[0].windows[0].remaining_percent == 5
    with m.state.read() as db:
        before = provider_bindings.read_account_links(db, "codex")
        original = provider_bindings.read_quota_binding(db, quota_cache.cache_key(key))

    calls = []

    def catalog():
        calls.append(True)
        if race == "card":
            m.live.snap = _cc_snap({})
        elif race == "generation":
            with m.state.write() as tx:
                provider_bindings.bump_binding_generation(tx, "codex", observed_us=1, force=True)
        return QuotaResult(_codex_quota_snap(now + timedelta(seconds=1), rem_5h=99, account_id="other-account"))

    assert service.catalog_quota(key, catalog, monotonic() + 10) is None
    assert calls == [True]
    assert service._visible_entry(key).snapshot is None
    with m.state.read() as db:
        assert provider_bindings.read_account_links(db, "codex") == before
        assert provider_bindings.read_quota_binding(db, quota_cache.cache_key(key)) == original
        assert quota_cache.load(db, key).snapshot.groups[0].windows[0].remaining_percent == 5
        binding = resolve_provider_binding(db, m.policy, "codex")
        assert binding.conflict_reason == ("native_account_mismatch" if race == "account" else None)
    if race == "account":
        _assert_reservation_blocked(m, "native_account_mismatch")
        result = service.catalog_quota(key, lambda: QuotaResult(_codex_quota_snap(now)), monotonic() + 10)
        assert result.snapshot.observed_account_id is None
        with m.state.read() as db:
            assert resolve_provider_binding(db, m.policy, "codex").admission_conflict is None


def test_unresolved_account_conflict_survives_payg_round_trip(mixed):
    m = mixed
    route = _route("codex")
    now = datetime.now(UTC)
    quota_cache.merge(m.state, route, _codex_quota_snap(now), policy=m.policy)
    with pytest.raises(ToolError):
        quota_cache.merge(m.state, route, _codex_quota_snap(now, account_id="other"), policy=m.policy)
    m.live.snap = _cc_snap({"codex": m.relay})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    with m.state.read() as db:
        assert resolve_provider_binding(db, m.policy, "codex").billing_model == "payg"
    m.live.snap = _cc_snap({"codex": m.sub})
    _assert_reservation_blocked(m, "native_account_mismatch")
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    with pytest.raises(ToolError) as err:
        quota_cache.merge(m.state, route, replace(_codex_quota_snap(now), observed_account_id=None), policy=m.policy)
    assert err.value.details["reason"] == "native_account_mismatch"
    _assert_reservation_blocked(m, "native_account_mismatch")
    quota_cache.merge(m.state, route, _codex_quota_snap(now + timedelta(seconds=1)), policy=m.policy)
    with m.state.read() as db:
        assert resolve_provider_binding(db, m.policy, "codex").admission_conflict is None
        assert not provider_bindings.read_binding_state(db, "codex").mismatched_cards


@pytest.mark.parametrize("status", ["busy_or_locked", "error", "unknown", "unreadable"])
def test_payg_subscription_declaration_alone_requires_verified_card(tmp_path, monkeypatch, status):
    policy = MIXED_CODEX_POLICY.replace('billing_model = "subscription"', 'billing_model = "pay_as_you_go"', 1)
    root, state, snap = _init_state(tmp_path, policy)
    with state:
        _enable_consent(state)
        assert not snap.document.api_channels
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch",
                            lambda *a, **kw: CCSwitchSnapshot(status=status))
        with state.read() as db:
            assert resolve_provider_binding(db, snap.document, "codex", env={}).billing_model == "unknown"
        _assert_reservation_blocked(SimpleNamespace(svc=ModeBTaskService(state, {"env": {}}),
                                                    snap=snap, root=root), "cc_switch_" + status)


@pytest.mark.parametrize("category,kind", [
    ("custom", "codex_oauth"), ("third_party", "oauth"), ("official", "openai_api"),
])
def test_conflicting_card_metadata_cannot_override_category(mixed, category, kind):
    m = mixed
    assert provider_bindings._classify_cc_mode_hint("codex", category, kind) == "unknown"
    m.live.snap = _cc_snap({"codex": replace(m.sub, category=category, provider_type=kind)})
    with m.state.read() as db:
        binding = resolve_provider_binding(db, m.policy, "codex")
        assert binding.billing_model == "unknown" and not binding.needs_identity_reconciliation
        assert binding.conflict_reason == "cc_switch_card_classification_conflict"
    _assert_reservation_blocked(m, "cc_switch_card_classification_conflict")
    with pytest.raises(ToolError):
        quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=m.policy)


@pytest.mark.parametrize("legacy", [False, True])
def test_unsynced_card_appearance_does_not_inherit_no_card_identity(mixed, legacy):
    m = mixed
    m.live.snap = _cc_snap({})
    subscription_tags.use_subscription_tag(m.state, m.policy, "codex", "bonde-james")
    quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    if legacy:
        # The subscription registry may predate the monitor's first observation.
        with m.state.write() as tx:
            tx.delete_meta("inventory", provider_bindings.ccbind_key("codex"))
    with m.state.read() as db:
        prior = resolve_provider_binding(db, m.policy, "codex")
        assert prior.account_fp and prior.subscription_tag == "bonde-james"
        m.live.snap = _cc_snap({"codex": m.sub})
        active = resolve_provider_binding(db, m.policy, "codex")
        assert active.account_fp is active.subscription_tag is None
        assert active.needs_identity_reconciliation
        view = project_provider_bindings(db, m.policy, providers=("codex",), include_local_labels=False)["codex"]
        assert view["needs_identity_reconciliation"] is True
        assert view["conflict_reason"] == "subscription_identity_reconciliation_required"
    _assert_reservation_blocked(m, "subscription_identity_reconciliation_required")


@pytest.mark.parametrize("native", [False, True])
def test_dispatch_immediately_after_return_to_claimed_card_uses_live_stamp(mixed, native):
    m = mixed
    now = datetime.now(UTC) - timedelta(minutes=10)
    other = _card("salt", "codex", "other-sub", "Other")
    route = _route("codex")
    for i, (card, tag) in enumerate(((m.sub, "bonde-james"), (other, "spinningsnail"))):
        m.live.snap = _cc_snap({"codex": card})
        snap = _codex_quota_snap(now + timedelta(minutes=i * 4))
        quota_cache.merge(m.state, route, replace(snap, observed_account_id=None), policy=m.policy)
        source = f"untagged:codex:card-{card.card_fp[:12]}-pro"
        subscription_tags.claim_untagged_bucket(m.state, m.policy, "codex", source, tag)
        if native:
            upgraded = _codex_quota_snap(now + timedelta(minutes=i * 4 + 1), account_id=f"native-{i}")
            quota_cache.merge(m.state, route, upgraded, policy=m.policy)

    # No quota refresh or manual tag selection between switching back and admission.
    m.live.snap = _cc_snap({"codex": m.sub})
    with m.state.read() as db:
        assert subscription_tags.resolve_dispatch_tag(db, m.policy, "codex")["subscription_tag"] == "spinningsnail"
        live = resolve_provider_binding(db, m.policy, "codex")
        assert live.subscription_tag == "bonde-james" and live.admission_blocker is None
        assert bool(live.account_fp) == native
    result = m.svc._reserve_operation(m.snap, _request(m.root))
    assert not result.replayed
    with m.state.read() as db:
        row = db.execute("SELECT selection FROM operation WHERE operation_id=?", (result.ref.operation_id,)).fetchone()
        selection = json.loads(row[0])
        stamp = selection["billing"]
        assert selection["subscription_tag"] == stamp["subscription_tag"] == "bonde-james"
        assert selection.get("account_fingerprint") == stamp.get("account_fp") == live.account_fp
        assert selection["observed_plan"] == m.policy.subscriptions["bonde-james"].plan
        assert stamp["cc_card_fp"] == m.sub.card_fp
        assert provider_bindings.verify_binding_identity(stamp, resolve_provider_binding(db, m.policy, "codex")) is None


def test_anonymous_return_to_linked_card_targets_its_own_history(mixed):
    from chancery.agents.tag_history import summarize_tag_history

    m = mixed
    route = _route("codex")
    now = datetime.now(UTC)
    other = _card("salt", "codex", "other-sub", "Other")
    for i, (card, tag) in enumerate(((m.sub, "bonde-james"), (other, "spinningsnail"))):
        m.live.snap = _cc_snap({"codex": card})
        subscription_tags.use_subscription_tag(m.state, m.policy, "codex", tag)
        q = _codex_quota_snap(now + timedelta(minutes=5 * i), account_id="acct-" + tag)
        quota_cache.merge(m.state, route, q, policy=m.policy)
    m.live.snap = _cc_snap({"codex": m.sub})
    anonymous = replace(_codex_quota_snap(now + timedelta(minutes=10)), observed_account_id=None)
    quota_cache.merge(m.state, route, anonymous, policy=m.policy)
    with m.state.read() as db:
        active = resolve_provider_binding(db, m.policy, "codex")
        qbind = provider_bindings.read_quota_binding(db, quota_cache.cache_key(route))
        assert qbind["subscription_tag"] == active.subscription_tag == "bonde-james"
        assert active.account_fp == provider_bindings.read_account_links(db, "codex")[m.sub.card_fp]
        assert summarize_tag_history(db, "codex", "bonde-james").sample_count == 2
        assert summarize_tag_history(db, "codex", "spinningsnail").sample_count == 1
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", quota_cache.cache_key(route)) is None


@pytest.mark.parametrize("event,delta", [("aba", 2), ("busy", 0), ("overflow", 1)])
def test_monitor_synchronizes_inside_debounce(mixed, monkeypatch, event, delta):
    m = mixed
    quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    with m.state.read() as db:
        stamp = build_operation_billing_stamp(resolve_provider_binding(db, m.policy, "codex"))
        changed = provider_bindings.read_binding_state(db, "codex").card_changed_us

    original = m.live.snap
    events = {
        "aba": [(_cc_snap({"codex": m.relay}), 1), (original, 1)],
        "busy": [(CCSwitchSnapshot(status="busy_or_locked"), 1), (original, 1)],
        "overflow": [(replace(original, db_mtime_us=original.db_mtime_us + 60_000_000), 1)],
    }[event]
    callbacks = []
    monitor = BindingMonitor(state=m.state, debounce_seconds=60, on_change=lambda: callbacks.append(True))
    monitor._stop_r = 9
    monkeypatch.setattr(monitor, "_open_watch_fds", lambda: [])

    class Queue:
        def control(self, changes, maximum, timeout):
            if changes:
                return []
            if not events:
                return [SimpleNamespace(ident=9)]
            m.live.snap, count = events.pop(0)
            return [SimpleNamespace(ident=10, flags=4 if event == "overflow" else 0)] * count

        def close(self):
            pass

    _monitor_queue(monkeypatch, Queue)
    monitor._loop()
    assert not events and not callbacks
    with m.state.read() as db:
        live = resolve_provider_binding(db, m.policy, "codex")
        assert live.binding_generation == stamp["binding_generation"] + delta
        drift = provider_bindings.verify_binding_identity(stamp, live)
        if event == "busy":
            assert drift is None  # A retry that confirms A must not evict the warm session.
        else:
            assert drift[1] == "binding_generation_changed"
        if event != "aba":
            assert provider_bindings.read_binding_state(db, "codex").card_changed_us == changed


@pytest.mark.parametrize("status,reason", [
    ("busy_or_locked", "cc_switch_busy_or_locked"),
    ("busy_or_locked", "cc_switch_files_changed_during_read"),
    ("unreadable", "cc_switch_guard_or_reader_unavailable"),
    ("unreadable", "cc_switch_unreadable"),
    ("absent", "cc_switch_missing_database"),
])
def test_observer_failure_never_fences_or_evicts_unchanged_quota(mixed, monkeypatch, status, reason):
    m = mixed
    route = _route("codex")
    key = quota_cache.cache_key(route)
    quota_cache.merge(m.state, route, _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    original = m.live.snap
    monitor = BindingMonitor(state=m.state)
    with m.state.read() as db:
        before = provider_bindings.capture_cc_probe_fence(db, "codex")
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) is None

    def unexpected_fence(*args, **kwargs):
        pytest.fail("An observer failure must never publish a transition marker")

    with monkeypatch.context() as patch:
        patch.setattr(m.state.leases, "fence_bindings", unexpected_fence)
        m.live.snap = replace(original, status=status, active_cards={}, reason=reason)
        for _ in range(3):
            monitor._synchronize()
            assert monitor._retry == (status in ("busy_or_locked", "unreadable"))
        if status != "absent":
            _assert_reservation_blocked(m, reason)
        m.live.snap = replace(original, db_mtime_us=original.db_mtime_us + 60_000_000)
        monitor._synchronize()
        assert not monitor._retry
        with m.state.read() as db:
            assert provider_bindings.capture_cc_probe_fence(db, "codex") == before
            assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) is None
        quota_cache.merge(m.state, route, _codex_quota_snap(datetime.now(UTC)),
                          policy=m.policy, expected_cc_fence=before)
    m.svc._reserve_operation(m.snap, _request(m.root))


@pytest.mark.parametrize("global_conflict", [True, False])
def test_positive_card_conflict_still_invalidates_warm_identity(mixed, global_conflict):
    m = mixed
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    original = m.live.snap
    m.live.snap = (CCSwitchSnapshot(status="conflict") if global_conflict
                   else _cc_snap({}, ambiguous=("codex",)))
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    _assert_reservation_blocked(m, "cc_switch_conflict")
    m.live.snap = original
    with m.state.read() as db:
        current = provider_bindings.read_binding_state(db, "codex")
        assert current.last_cc_card_fp == m.sub.card_fp and current.binding_generation == 2


@pytest.mark.parametrize("status", ["unconsented", "not_installed"])
def test_local_tag_aba_invalidates_quota_even_without_cc_switch(mixed, status):
    m = mixed
    m.live.snap = CCSwitchSnapshot(status=status)
    route = _route("codex")
    key = quota_cache.cache_key(route)
    subscription_tags.use_subscription_tag(m.state, m.policy, "codex", "bonde-james")
    quota_cache.merge(m.state, route, _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    with m.state.read() as db:
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) is None
        assert provider_bindings.read_quota_binding(db, key)["binding_generation"] == 2
    for tag in ("spinningsnail", "bonde-james"):
        subscription_tags.use_subscription_tag(m.state, m.policy, "codex", tag)
    with m.state.read() as db:
        assert provider_bindings.read_binding_state(db, "codex").binding_generation == 4
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) == "binding_generation_changed"
    with m.state.write() as tx:
        tx.delete_meta("inventory", provider_bindings.qbind_key(key))
    with m.state.read() as db:
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) == "cc_switch_binding_missing"


def test_monitor_preserves_fresh_api_key_contradiction(mixed):
    m = mixed
    now = datetime.now(UTC)
    card_time = utc_microseconds(now - timedelta(minutes=2))
    auth_time = now - timedelta(minutes=1)
    m.live.snap = replace(m.live.snap, db_mtime_us=card_time)
    with m.state.write() as tx:
        tx.put_meta("inventory", "program/codex", {
            "v": 1, "provider": "codex", "observed_us": utc_microseconds(now),
            "settings": {"auth": {"method": "api_key", "status": "logged_in",
                                   "observed_at": auth_time.isoformat()}},
        })
    _assert_reservation_blocked(m, "native_mode_mismatch")
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    _assert_reservation_blocked(m, "native_mode_mismatch")
    m.live.snap = replace(m.live.snap, db_mtime_us=utc_microseconds(now))
    assert not provider_bindings.sync_cc_switch_transitions(m.state)
    with m.state.read() as db:
        assert provider_bindings.read_binding_state(db, "codex").card_changed_us == card_time
        assert resolve_provider_binding(db, m.policy, "codex").conflict_reason == "native_mode_mismatch"
    _assert_reservation_blocked(m, "native_mode_mismatch")


def test_consent_without_active_card_requires_quota_binding(mixed):
    m = mixed
    m.live.snap = _cc_snap({})
    route = _route("codex")
    key = quota_cache.cache_key(route)
    quota_cache.merge(m.state, route, _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    with m.state.write() as tx:
        tx.delete_meta("inventory", provider_bindings.qbind_key(key))
        # No prior generation can help detect the missing evidence in a legacy cache.
        tx.delete_meta("inventory", provider_bindings.ccbind_key("codex"))
        tx.delete_meta("inventory", subscription_tags.subreg_key("codex"))
    with m.state.read() as db:
        assert quota_cache.load(db, route) is not None
        assert resolve_provider_binding(db, m.policy, "codex").cc_status == "no_active_card"
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) == "cc_switch_binding_missing"


def test_concurrent_observer_does_not_replay_committed_transition(mixed):
    m = mixed
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    m.live.snap = _cc_snap({"codex": m.relay})
    with m.state.leases.fence_bindings(["codex"]):
        with m.state.write(notify=False) as tx:
            provider_bindings.bump_binding_generation(
                tx, "codex", observed_us=m.live.snap.db_mtime_us, cc_card_fp=m.relay.card_fp,
                billing_model="payg", cc_db_mtime_us=m.live.snap.db_mtime_us,
            )
        # Second observer arrives after COMMIT but before the owner removes its marker.
        assert not provider_bindings.sync_cc_switch_transitions(m.state)
        assert m.state.leases.pending_bindings(["codex"]) == {"codex"}
    with m.state.read() as db:
        assert provider_bindings.read_binding_state(db, "codex").binding_generation == 2


def _monitor_queue(monkeypatch, queue):
    # Each scripted delivery represents a separate commit in the synthetic DB.
    monkeypatch.setattr(BindingMonitor, "_content_stamp", lambda self: object())
    fake_select = SimpleNamespace(kqueue=queue, kevent=lambda *a, **kw: None, KQ_FILTER_READ=1,
                                  KQ_FILTER_VNODE=2, KQ_EV_CLEAR=8,
                                  KQ_EV_ADD=1, KQ_EV_ENABLE=2, KQ_EV_ERROR=4, KQ_NOTE_WRITE=1,
                                  KQ_NOTE_EXTEND=2, KQ_NOTE_DELETE=4, KQ_NOTE_RENAME=8,
                                  KQ_NOTE_ATTRIB=16, KQ_NOTE_REVOKE=32)
    monkeypatch.setattr(provider_bindings, "select", fake_select)


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin WAL_WRITE_LOCK")
def test_monitor_sees_commit_without_second_vnode_event(tmp_path, monkeypatch):
    from contextlib import closing
    from time import sleep
    from tests.contract.test_v025_cc_switch import database, save
    from tests.fixtures.platform import require_sandbox_exec

    require_sandbox_exec()
    _, db, writer = database(tmp_path)
    _, state, _ = _init_state(tmp_path, MIXED_CODEX_WITH_CHANNEL_POLICY)
    with closing(writer), closing(state), closing(cc_switch.GuardedMonitorReader(db)) as reader:
        _enable_consent(state)
        save("codex", "a", "A", 1, writer)
        writer.execute("UPDATE providers SET category='official'")
        writer.commit()
        monitor = BindingMonitor(cc_dir=db.parent, state=state)
        assert monitor._synchronize(reader=reader).changed
        monitor._reader, monitor._stop_r = reader, -1
        monkeypatch.setattr(monitor, "_open_watch_fds", lambda: [])
        writer.execute("PRAGMA cache_size=3")
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("UPDATE providers SET id='b'")
        wal = db.with_name(db.name + "-wal")
        prior = wal.stat().st_size
        writer.execute("INSERT INTO credentials VALUES (zeroblob(100000))")
        assert wal.stat().st_size > prior
        deliveries = []

        class Queue:
            def control(self, changes, maximum, timeout):
                if changes:
                    return []
                deliveries.append(timeout)
                if len(deliveries) == 1:
                    return [SimpleNamespace(ident=10, flags=0, fflags=1)]
                if len(deliveries) == 2:
                    with state.read() as ro:
                        assert provider_bindings.read_binding_state(ro, "codex").binding_generation == 1
                    assert 0 <= timeout <= 0.05
                    writer.commit()
                    sleep(timeout)
                    return []  # The WAL index is mmap'd. No second notification.
                return [SimpleNamespace(ident=-1)]

            def close(self):
                pass

        _monitor_queue(monkeypatch, Queue)
        monitor._loop()
        assert len(deliveries) == 3
        with state.read() as ro:
            current = provider_bindings.read_binding_state(ro, "codex")
            assert current.binding_generation == 2
            assert current.last_cc_card_fp == api_channels.channel_fingerprint(
                state_root_salt(ro), "codex", "cc_switch", "codex:b")


@pytest.mark.parametrize("channel", [False, True])
@pytest.mark.parametrize("force_writer", [False, True])
def test_wal_writer_snapshot_is_readable_but_not_cached(tmp_path, monkeypatch, channel, force_writer):
    module = api_channels if channel else provider_bindings
    ids = iter(["old", "a", "b", "error", "c"])
    stamps = {"db": {"mtime_ns": 1000}}

    def read(**kwargs):
        card_id = next(ids)
        if card_id == "error":
            return {"status": "unknown", "reason": "timeout"}
        return {"status": "ok", "after": stamps, "wal_write_active": card_id == "a",
                "cards": [{"app_type": "codex", "card_id": card_id, "name": "Card",
                           "category": "official", "db_is_current": True}]}

    monkeypatch.setattr(module, "cc_switch_stamps", lambda path: stamps)
    monkeypatch.setattr(module, "read_cards", read)
    provider_bindings.clear_live_cache()
    try:
        with open_state(tmp_path / "state") as state:
            _enable_consent(state)
            with state.read() as db:
                for ident in ("old", "a", "b", "b", "error", "c"):
                    # Non-forced cache miss followed by a return to the old stamp.
                    stamps = {"db": {"mtime_ns": 2000 if ident == "a" and not force_writer else 1000}}
                    force = ident == "error" or (ident == "a" and force_writer)
                    if channel:
                        snap = api_channels.probe_cc_switch_observation(db, "codex", force_refresh=force)
                    else:
                        snap = provider_bindings.probe_live_cc_switch(db, force_refresh=force)
                    if ident == "error":
                        assert snap.reason == "cc_switch_timeout"
                        continue
                    expected = api_channels.channel_fingerprint(state_root_salt(db), "codex", "cc_switch",
                                                                f"codex:{ident}")
                    if channel:
                        assert snap.fingerprint == expected
                    else:
                        assert snap.wal_write_active == (ident == "a")
                        assert snap.active_cards["codex"].card_fp == expected
    finally:
        provider_bindings.clear_live_cache()


def test_writer_flag_survives_conflict(tmp_path, monkeypatch):
    report = {"status": "unknown", "reason": "conflicting_current_cards", "wal_write_active": True}
    monkeypatch.setattr(provider_bindings, "cc_switch_stamps", lambda path: {"db": {}})
    monkeypatch.setattr(provider_bindings, "read_cards", lambda **kwargs: report)
    with open_state(tmp_path / "state") as state:
        _enable_consent(state)
        with state.read() as db:
            snap = provider_bindings.probe_live_cc_switch(db, cc_db=tmp_path / "db")
        assert snap.status == "conflict" and snap.wal_write_active


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS write guard")
def test_monitor_reader_consent_downgrade_and_revocation(tmp_path):
    from contextlib import closing
    from chancery.agents.probe import consent_snapshot
    from tests.contract.test_v025_cc_switch import database, save
    from tests.fixtures.platform import require_sandbox_exec

    require_sandbox_exec()
    _, db, writer = database(tmp_path)
    with closing(writer), open_state(tmp_path / "state") as state, closing(cc_switch.GuardedMonitorReader(db)) as reader:
        save("codex", "a", "A", 1, writer)
        writer.execute("ALTER TABLE providers ADD COLUMN provider_type TEXT DEFAULT 'codex_oauth'")
        for extended in (True, False):
            consent_snapshot(state, "yes", extended=extended)
            with state.read() as ro:
                snap = provider_bindings.probe_live_cc_switch(ro, cc_db=db, monitor_reader=reader)
            assert snap.active_cards["codex"].provider_type == ("codex_oauth" if extended else None)
        child = reader._child
        consent_snapshot(state, "no")
        assert not BindingMonitor(state=state)._synchronize(reader=reader).changed
        assert reader._child is None and child.poll() is not None
        with state.read() as ro:
            assert provider_bindings.probe_live_cc_switch(ro, cc_db=db, monitor_reader=reader).status == "unconsented"
        assert reader._child is None


def _scripted_monitor(monkeypatch, monitor, events, *, until, on_tick=None, stamps=None):
    """Deliver timed vnode events or expire the actual scheduled timeout, whichever is earlier."""
    import os
    clock = SimpleNamespace(now=0.0)
    clock.monotonic = lambda: clock.now
    monkeypatch.setattr(provider_bindings, "time", clock)
    monitor._stop_r = -1
    files = []

    def descriptors():
        files[:] = [os.open(monitor._cc_dir, os.O_RDONLY), os.open(__file__, os.O_RDONLY)]
        return files.copy()

    monkeypatch.setattr(monitor, "_open_watch_fds", descriptors)

    class Queue:
        def control(self, changes, maximum, timeout):
            if changes:
                return []
            deadline = until if timeout is None else clock.now + timeout
            if events and events[0][0] <= deadline:
                clock.now, index = events.pop(0)
                return [SimpleNamespace(ident=files[index], flags=0, fflags=1)]
            if deadline >= until:
                return [SimpleNamespace(ident=-1)]
            clock.now = deadline
            if on_tick:
                on_tick(deadline)
            return []

        def close(self):
            pass

    _monitor_queue(monkeypatch, Queue)
    monkeypatch.setattr(monitor, "_content_stamp", lambda: next(stamps) if stamps is not None else ("same", "same"))
    monitor._loop()


@pytest.mark.parametrize("reason", ["cc_switch_timeout", "cc_switch_guard_or_reader_unavailable"])
def test_transient_guard_failure_retries_without_event_and_detects_aba(mixed, monkeypatch, reason):
    m = mixed
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    original = m.live.snap
    m.live.snap = CCSwitchSnapshot(status="unreadable", reason=reason)
    monitor = BindingMonitor(cc_dir=m.root, state=m.state, debounce_seconds=0.3, on_change=lambda: setattr(m.live, "snap", original))

    def retry(now):
        if now == 0.25:
            assert not m.state.leases.pending_bindings(["codex"])
            with m.state.read() as db:
                assert provider_bindings.read_binding_state(db, "codex").binding_generation == 1
            m.live.snap = _cc_snap({"codex": m.relay})

    _scripted_monitor(monkeypatch, monitor, [(0, 1), (0.4, 1)], until=1, on_tick=retry)
    with m.state.read() as db:
        current = provider_bindings.read_binding_state(db, "codex")
        assert current.binding_generation == 3 and current.last_cc_card_fp == m.sub.card_fp


@pytest.mark.parametrize("reason", ["cc_switch_timeout", "cc_switch_unreadable"])
def test_retry_caps_and_unrelated_events_respect_deadline(mixed, monkeypatch, reason):
    times = []

    def unavailable(*args, **kwargs):
        times.append(provider_bindings.time.monotonic())
        return CCSwitchSnapshot(status="unreadable", reason=reason)

    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", unavailable)
    monitor = BindingMonitor(cc_dir=mixed.root, state=mixed.state)
    _scripted_monitor(monkeypatch, monitor, [(0, 1), (0.01, 1), (0.02, 0), (20, 1)], until=40)
    assert times == [start + delay for start in (0, 20) for delay in (0, 0.25, 0.75, 1.75, 3.75, 7.75)]


def test_fresh_content_interrupts_observer_backoff_and_restarts_fast_retries(mixed, monkeypatch):
    times = []

    def unavailable(*args, **kwargs):
        times.append(provider_bindings.time.monotonic())
        return CCSwitchSnapshot(status="unreadable", reason="cc_switch_timeout")

    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", unavailable)
    monitor = BindingMonitor(cc_dir=mixed.root, state=mixed.state)
    _scripted_monitor(monkeypatch, monitor, [(0, 1), (4, 1), (4.5, 1)], until=5,
                      stamps=iter(["a", "a", "a", "b"]))
    assert times == [0, 0.25, 0.75, 1.75, 3.75, 4.5, 4.75]


def test_long_wal_writer_publishes_without_another_event(mixed, monkeypatch):
    m = mixed
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    m.live.snap = replace(m.live.snap, wal_write_active=True)
    ticks = []

    def publish(now):
        ticks.append(now)
        if len(ticks) == 14:
            with m.state.read() as db:
                assert provider_bindings.read_binding_state(db, "codex").binding_generation == 1
            m.live.snap = _cc_snap({"codex": m.relay})

    monitor = BindingMonitor(cc_dir=m.root, state=m.state)
    _scripted_monitor(monkeypatch, monitor, [(0, 1)], until=40, on_tick=publish)
    assert ticks == pytest.approx([0.05, 0.15, 0.4, 0.9] + [0.9 + i for i in range(1, 9)] + [10.9, 12.9])
    with m.state.read() as db:
        current = provider_bindings.read_binding_state(db, "codex")
        assert current.binding_generation == 2 and current.last_cc_card_fp == m.relay.card_fp


def test_pending_fence_outlasts_observer_retry_limit_and_recovers(mixed, monkeypatch):
    from contextlib import ExitStack

    m = mixed
    quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    original = m.live.snap
    m.live.snap = CCSwitchSnapshot(status="unreadable", reason="cc_switch_timeout")
    ticks = []
    with ExitStack() as owner:
        owner.enter_context(m.state.leases.fence_bindings(["codex"], clear_on_success=False))

        def abandon(now):
            ticks.append(now)
            if len(ticks) == 14:
                m.live.snap = original
                _assert_reservation_blocked(m, "binding_transition_pending")
                owner.close()

        monitor = BindingMonitor(cc_dir=m.root, state=m.state)
        _scripted_monitor(monkeypatch, monitor, [], until=40, on_tick=abandon)
    assert ticks == [0.25, 0.75] + [1.75 + 2 * i for i in range(12)]
    assert not m.state.leases.pending_bindings(["codex"])
    with m.state.read() as db:
        current = resolve_provider_binding(db, m.policy, "codex")
        assert current.admission_conflict is None and current.binding_generation == 2


def test_changing_wal_stamps_cannot_bypass_burst_pacing(mixed, monkeypatch):
    times = []

    def writing(*args, **kwargs):
        times.append(provider_bindings.time.monotonic())
        return replace(mixed.live.snap, wal_write_active=True)

    assert provider_bindings.sync_cc_switch_transitions(mixed.state)
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", writing)
    monitor = BindingMonitor(cc_dir=mixed.root, state=mixed.state)
    events = [(i / 100, 1) for i in range(1, 100)]
    _scripted_monitor(monkeypatch, monitor, events, until=1, stamps=iter(range(100)))
    assert times == pytest.approx([0.01, 0.02, 0.03, 0.28, 0.53, 0.78])


def test_direct_writes_with_equal_stamps_are_paced_and_callbacks_not_starved(mixed, monkeypatch):
    m = mixed
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    scans, callbacks = [], []

    def probe(*args, **kwargs):
        now = provider_bindings.time.monotonic()
        scans.append(now)
        return _cc_snap({"codex": m.relay}) if 0.6 <= now < 1.2 else m.live.snap

    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", probe)
    monitor = BindingMonitor(cc_dir=m.root, state=m.state, debounce_seconds=0.2,
                             on_change=lambda: callbacks.append(provider_bindings.time.monotonic()))
    events = [(0, 0)] + [(i / 100, 1) for i in range(1, 101)] + [(1.5, 1)]
    _scripted_monitor(monkeypatch, monitor, events, until=2)
    assert scans[:3] == [0.01, 0.02, 0.03]  # Unrelated directory event ignored.
    assert len(scans) <= 13 and scans[-1] == 1.5
    assert any(0.6 <= t <= 0.85 for t in scans)
    assert len([t for t in callbacks if t <= 1]) >= 4
    with m.state.read() as db:
        assert provider_bindings.read_binding_state(db, "codex").binding_generation == 3


@pytest.mark.parametrize("retry", ["signal", "poll", "restart"])
def test_monitor_writer_timeout_preserves_aba_fence(mixed, monkeypatch, retry):
    from contextlib import ExitStack
    from time import monotonic
    from chancery.state.readonly import read_snapshot

    m = mixed
    route = _route("codex")
    key = quota_cache.cache_key(route)
    quota_cache.merge(m.state, route, _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    with m.state.read() as db:
        stamp = build_operation_billing_stamp(resolve_provider_binding(db, m.policy, "codex"))
    assert stamp["binding_generation"] == 1
    original = m.live.snap
    stop = SimpleNamespace(ident=9)
    event = SimpleNamespace(ident=10, flags=0)
    deliveries = []

    def check_pending(db):
        binding = resolve_provider_binding(db, m.policy, "codex")
        assert binding.binding_generation == 1
        assert provider_bindings.verify_binding_identity(stamp, binding) == (
            "binding_conflict", "binding_transition_pending",
        )
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) == "binding_transition_pending"
        assert provider_bindings.capture_cc_probe_fence(db, "codex").status == "conflict"
        view = project_provider_bindings(db, m.policy, providers=("codex",), include_local_labels=False)
        assert view["codex"]["conflict_reason"] == "binding_transition_pending"

    class Queue:
        def control(self, changes, maximum, timeout):
            if changes:
                return []
            deliveries.append(monotonic())
            if len(deliveries) == 1:
                m.live.snap = _cc_snap({"codex": m.relay})
                return [event]
            if len(deliveries) == 2:
                # The actual Mode B writer lock was continuously held for the full timeout.
                assert deliveries[1] - deliveries[0] >= 0.49
                m.live.snap = original
                with m.state.read() as db:
                    check_pending(db)
                _assert_reservation_blocked(m, "binding_transition_pending")
                writer.close()
                # Opening another state must not reap the pending marker. Check WAL copies too.
                with open_state(m.root) as other, other.read() as db:
                    check_pending(db)
                read_snapshot(m.root, check_pending, private=True, require_wal=True)
                if retry == "restart":
                    # A separate process has no access to the monitor's in-memory dirty flag.
                    import subprocess

                    subprocess.run([sys.executable, "-c", """
from pathlib import Path
import sys
from chancery.state.modeb_locks import binding_pending
from chancery.state.readonly import read_snapshot
assert read_snapshot(Path(sys.argv[1]), lambda db: binding_pending(db, "codex"), private=True)
""", str(m.root)], check=True, timeout=10)
                    return [stop]
                assert timeout is not None and timeout <= 0.25
                from time import sleep
                sleep(timeout)  # Model the real kqueue deadline before retry.
                return [event] if retry == "signal" else []
            return [stop]

        def close(self):
            pass

    _monitor_queue(monkeypatch, Queue)
    with ExitStack() as writer:
        writer.enter_context(m.state.write(notify=False))
        for _ in range(2 if retry == "restart" else 1):
            monitor = BindingMonitor(state=m.state, debounce_seconds=60)
            monitor._stop_r = stop.ident
            monkeypatch.setattr(monitor, "_open_watch_fds", lambda: [])
            monitor._loop()

    with open_state(m.root) as fresh, fresh.read() as db:
        current = resolve_provider_binding(db, m.policy, "codex")
        assert current.admission_conflict is None
        assert current.binding_generation == 2
        assert provider_bindings.verify_binding_identity(stamp, current)[1] == "binding_generation_changed"
        assert provider_bindings.check_quota_binding_invalidation(db, "codex", key) == "binding_generation_changed"


@pytest.mark.parametrize("action", ["cli", "probe", "monitor_first", "switch", "manual", "missing", "legacy_zero"])
def test_channel_selection_preserves_card_time_and_rejects_stale_auth(mixed, capsys, monkeypatch, action):
    m = mixed
    now = datetime.now(UTC)
    selected = utc_microseconds(now - timedelta(minutes=1))
    m.live.snap = _cc_snap({"codex": m.relay}, db_mtime_us=selected)
    with m.state.write() as tx:
        tx.put_meta("inventory", "program/codex", {
            "v": 1, "provider": "codex", "observed_us": utc_microseconds(now),
            "settings": {"auth": {"method": "chatgpt", "status": "logged_in",
                                   "observed_at": (now - timedelta(minutes=10)).isoformat()}},
        })
    if action == "monitor_first":
        assert provider_bindings.sync_cc_switch_transitions(m.state)
    if action == "missing":
        m.live.snap = replace(m.live.snap, db_mtime_us=None)
    if action in ("switch", "manual"):
        with m.state.write() as tx:
            obs = resolve_provider_binding(tx._db, m.policy, "codex").to_cc_observation()
            assert api_channels.switch_channel(tx, m.policy, "codex", "cist",
                                                bind_observation=obs if action == "switch" else None)[1] is None
            if action == "manual":
                assert provider_bindings.read_binding_state(tx._db, "codex").card_changed_us == selected
                assert bind_channel_fingerprint(tx, m.policy, "codex", "cist", obs)[1] is None
    else:
        flags = ["--expected-card-short-id", m.relay.card_short_id]
        if action == "probe":
            flags = []
            stamps = {"db": {"mtime_ns": 1}, "-wal": {"mtime_ns": selected * 1000},
                      "-shm": {"mtime_ns": utc_microseconds(now) * 1000}}
            monkeypatch.setattr(api_channels, "cc_switch_stamps", lambda path: stamps)
            monkeypatch.setattr(api_channels, "read_cards", lambda **kw: {
                "status": "ok", "after": stamps,
                "cards": [{"app_type": "codex", "card_id": "raw-relay-private", "db_is_current": True}],
            })
        assert cli_main(["channel", "bind", "codex", "cist", "--state-dir", str(m.root), "--json", *flags]) == 0
        assert json.loads(capsys.readouterr().out)["status"] == "bound"
    with m.state.read() as db:
        state = provider_bindings.read_binding_state(db, "codex")
        if action == "missing":
            assert state.card_time_estimated and state.card_changed_us >= utc_microseconds(now)
        else:
            assert not state.card_time_estimated and state.card_changed_us == selected
        assert not resolve_provider_binding(db, m.policy, "codex").native.auth_is_fresh_vs_cc
    if action == "legacy_zero":
        with m.state.write() as tx:
            provider_bindings.write_binding_state(tx, replace(state, card_changed_us=0), observed_us=selected)
    m.live.snap = replace(m.live.snap, db_mtime_us=selected)
    assert provider_bindings.sync_cc_switch_transitions(m.state) == (action in ("missing", "legacy_zero"))
    with m.state.read() as db:
        synced = provider_bindings.read_binding_state(db, "codex")
        assert not synced.card_time_estimated and synced.card_changed_us == selected
        assert not resolve_provider_binding(db, m.policy, "codex").native.auth_is_fresh_vs_cc
    assert m.svc._reserve_operation(m.snap, _request(m.root)).ref.operation_id


def test_monitor_snapshot_failure_keeps_admission_closed_until_retry(mixed, monkeypatch):
    import sqlite3

    m = mixed
    quota_cache.merge(m.state, _route("codex"), _codex_quota_snap(datetime.now(UTC)), policy=m.policy)
    monitor = BindingMonitor(state=m.state)

    def unreadable():
        raise sqlite3.OperationalError("transient read failure")

    with monkeypatch.context() as patch:
        patch.setattr(m.state, "read", unreadable)
        monitor._synchronize()
    _assert_reservation_blocked(m, "binding_transition_pending")
    monitor._synchronize()
    with m.state.read() as db:
        current = resolve_provider_binding(db, m.policy, "codex")
        assert current.admission_conflict is None and current.binding_generation == 2


def test_kimi_marker_does_not_hide_codex_aba_during_snapshot_failure(mixed, monkeypatch):
    import sqlite3
    from chancery.tasks.modeb import _verify_warm_binding
    from chancery.tasks.modeb_controller import ModeBController

    m = mixed
    _bind_relay(m)
    res = m.svc._reserve_operation(m.snap, _request(m.root))
    with m.state.read() as db:
        row = db.execute("SELECT selection, owner_epoch FROM operation o JOIN task t ON o.task=t.id "
                         "WHERE o.operation_id=?", (res.ref.operation_id,)).fetchone()
        selection = json.loads(row[0])
        assert selection["billing"]["binding_generation"] == 1
    controller = ModeBController(m.svc, res.ref, str(m.root), None, None, SimpleNamespace(epoch=row[1]))
    monitor = BindingMonitor(state=m.state)
    kimi = _card("salt", "kimi", "kimi-card", "Kimi")
    original = _cc_snap({"codex": m.relay, "kimi": kimi})
    m.live.snap = original
    with m.state.write(notify=False):
        monitor._synchronize()  # Kimi's transition times out on the actual Mode B writer.
    providers = ("kimi", "codex")
    assert m.state.leases.pending_bindings(providers) == {"kimi"}

    def unreadable():
        raise sqlite3.OperationalError("transient snapshot failure")

    m.live.snap = _cc_snap({"codex": m.sub, "kimi": kimi})
    with monkeypatch.context() as patch:
        patch.setattr(m.state, "read", unreadable)
        monitor._synchronize()
    m.live.snap = original
    assert m.state.leases.pending_bindings(providers) == set(providers)

    def verify_denied(reason):
        with m.state.write(notify=False) as tx:
            binding = resolve_provider_binding(tx._db, m.policy, "codex")
            with pytest.raises(ToolError) as warm:
                _verify_warm_binding(selection, binding, res.ref.task_id)
            with pytest.raises(ToolError) as prompt:
                controller._verify_prompt_binding(tx, selection)
            assert warm.value.details["reason"] == prompt.value.details["reason"] == reason
            return binding.binding_generation

    assert verify_denied("binding_transition_pending") == 1
    monitor._synchronize()
    assert not m.state.leases.pending_bindings(providers)
    assert verify_denied("binding_generation_changed") > 1


@pytest.mark.parametrize("offset_us", [None, 0, 1_000_000])
def test_provisional_bind_cannot_date_auth_from_unrelated_writes(mixed, capsys, offset_us):
    m = mixed
    now = datetime.now(UTC)
    selected = utc_microseconds(now - timedelta(seconds=60))

    def auth(method, at):
        with m.state.write() as tx:
            tx.put_meta("inventory", "program/codex", {
                "v": 1, "provider": "codex", "observed_us": utc_microseconds(at),
                "settings": {"auth": {"method": method, "status": "logged_in", "observed_at": at.isoformat()}},
            })

    auth("chatgpt", now - timedelta(seconds=30))
    m.live.snap = CCSwitchSnapshot(status="unreadable")
    assert cli_main(["channel", "bind", "codex", "cist", "--state-dir", str(m.root), "--json",
                     "--fingerprint", m.relay.card_fp, "--source", "cc_switch"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "bound"
    with m.state.read() as db:
        provisional = provider_bindings.read_binding_state(db, "codex")
        assert provisional.card_time_estimated and provisional.card_changed_us >= utc_microseconds(now)

    # Read-only recovery sees the original switch, then another provider writes before monitor sync.
    m.live.snap = _cc_snap({"codex": m.relay}, db_mtime_us=selected)
    _assert_reservation_blocked(m, "native_mode_mismatch")
    unrelated = provisional.card_changed_us + offset_us if offset_us is not None else None
    m.live.snap = replace(m.live.snap, db_mtime_us=unrelated)
    assert not provider_bindings.sync_cc_switch_transitions(m.state)
    _assert_reservation_blocked(m, "native_mode_mismatch")
    with m.state.read() as db:
        current = provider_bindings.read_binding_state(db, "codex")
        assert current.card_time_estimated and current.card_changed_us == provisional.card_changed_us
    auth("api_key", datetime.now(UTC) + timedelta(seconds=2))
    assert m.svc._reserve_operation(m.snap, _request(m.root)).ref.operation_id


def _agy_anon_snap(at: datetime, *, pct: float = 80.0):
    data = {"groups": [
        {"name": "Gemini Models", "buckets": [
            {"id": "gemini-5h", "window": "5h", "remaining_fraction": pct / 100.0,
             "reset_at": (at + timedelta(hours=3)).isoformat()},
            {"id": "gemini-7d", "window": "weekly", "remaining_fraction": pct / 100.0,
             "reset_at": (at + timedelta(days=5)).isoformat()},
        ]},
    ]}
    snap = parse_agy_quota(0, {"status": "SUCCESS", "command": {"name": "usage", "data": data}}, at.isoformat())
    assert snap is not None
    return snap


def test_active_card_quota_invalidation_and_projections_follow_card_across_routes(mixed):
    m = mixed
    policy = publish_policy(m.state, (MIXED_CODEX_POLICY + """
[delegation.subscriptions.agy-spinningsnail]
provider = "agy"
plan = "ultra_5x"
billing_model = "subscription"
display_name = "SpinningSnail"

[delegation.subscriptions.agy-ozero]
provider = "agy"
plan = "pro"
billing_model = "subscription"
display_name = "ozero"
""").encode(), expected_revision=m.snap.revision, source="test").document
    card_spin = _card(m.state.generation.state_root_id, "agy", "spin", "SpinningSnail", provider_type="agy_oauth")
    card_ozero = _card(m.state.generation.state_root_id, "agy", "ozero", "ozero", provider_type="agy_oauth")
    now = datetime.now(UTC)
    agy_route = _route("agy", route_id="agy-user")
    codex_route = _route("agy", route_id="codex-user")
    shared_key = quota_cache.cache_key(agy_route)
    assert shared_key == quota_cache.cache_key(codex_route)

    # Link both cards and reproduce the historical split: stale active_tag='agy-ozero' while
    # route_tags['agy-user']='agy-spinningsnail' and card_spin is active.
    m.live.snap = _cc_snap({"agy": card_spin})
    with m.state.write(notify=False) as tx:
        ts = utc_microseconds(now - timedelta(minutes=20))
        provider_bindings.write_account_links(
            tx, "agy", {}, observed_us=ts,
            tag_links={card_spin.card_fp: "agy-spinningsnail", card_ozero.card_fp: "agy-ozero"},
            tag_link_us={card_spin.card_fp: ts, card_ozero.card_fp: ts},
        )
        provider_bindings.bump_binding_generation(
            tx, "agy", observed_us=ts, force=True, cc_card_fp=card_spin.card_fp,
            billing_model="subscription", subscription_tag="agy-spinningsnail",
        )
    quota_cache.merge(m.state, agy_route, _agy_anon_snap(now - timedelta(minutes=10), pct=82.0), policy=policy)
    with m.state.write(notify=False) as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        subscription_tags.write_registry(
            tx, "agy", replace(reg, active_tag="agy-ozero", route_tags={"agy-user": "agy-spinningsnail"}),
            observed_us=utc_microseconds(now - timedelta(minutes=9)),
        )

    # Even before any new observation self-heals subreg, BOTH routes and sandboxed readers see valid cache
    # and live projections report the active card's subscription ('agy-spinningsnail').
    with m.state.read() as db:
        for route_id in ("agy-user", "codex-user", None):
            assert provider_bindings.check_quota_binding_invalidation(
                db, "agy", shared_key, route_id=route_id, policy=policy,
            ) is None
            assert provider_bindings.check_quota_binding_invalidation(
                db, "agy", shared_key,
                cc_snapshot=replace(m.live.snap, status="unreadable", active_cards={}),
                route_id=route_id, policy=policy,
            ) is None
            assert subscription_tags.active_tag_map(
                db, ("agy",), route_id=route_id, policy=policy, cc_snapshot=m.live.snap,
            ) == {"agy": "agy-spinningsnail"}
            proj = subscription_tags.project_subscription_tags(
                db, policy, ("agy",), route_id=route_id, cc_snapshot=m.live.snap,
            )
            assert proj["agy"]["active_tag"] == "agy-spinningsnail"

    # Next observation on agy-user self-heals active_tag and drops the redundant route_tags entry
    # without injecting a fake tag_switched discontinuity into agy-spinningsnail history.
    quota_cache.merge(m.state, agy_route, _agy_anon_snap(now - timedelta(minutes=2), pct=80.0), policy=policy)
    with m.state.read() as db:
        from chancery.agents import tag_history

        reg = subscription_tags.read_registry(db, "agy")
        assert reg.active_tag == "agy-spinningsnail"
        assert reg.route_tags == {}
        assert tag_history.summarize_tag_history(db, "agy", "agy-spinningsnail").sample_count == 2
        samples = tag_history.read_tag_history(db, "agy", "agy-spinningsnail").samples
        assert len(samples) == 2 and samples[-1].break_reason is None

    # Switching CC Switch to card_ozero and back automatically moves global active_tag with no route_tags drift.
    m.live.snap = _cc_snap({"agy": card_ozero})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    quota_cache.merge(m.state, agy_route, _agy_anon_snap(now - timedelta(minutes=1), pct=95.0), policy=policy)
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.active_tag == "agy-ozero" and reg.route_tags == {}
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="codex-user", policy=policy,
        ) is None

    # Switching CC Switch back to card_spin automatically moves global active_tag back with no drift,
    # and if route_tags[agy-user] held a different tag while active_tag matched, switches logs from_tag != to_tag.
    m.live.snap = _cc_snap({"agy": card_spin})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    with m.state.write(notify=False) as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        subscription_tags.write_registry(
            tx, "agy", replace(reg, active_tag="agy-spinningsnail", route_tags={"agy-user": "agy-ozero"}),
            observed_us=utc_microseconds(now - timedelta(seconds=30)),
        )
    quota_cache.merge(m.state, agy_route, _agy_anon_snap(now + timedelta(seconds=10), pct=78.0), policy=policy)
    with m.state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.active_tag == "agy-spinningsnail" and reg.route_tags == {}
        assert reg.switches[-1]["from_tag"] == "agy-ozero"
        assert reg.switches[-1]["to_tag"] == "agy-spinningsnail"
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="codex-user", policy=policy,
        ) is None

    # Unlinked, PAYG, unclassified, and conflict cards never inherit the old card's active_tag in live projections.
    card_new = _card(m.state.generation.state_root_id, "agy", "brand-new", "New", provider_type="agy_oauth")
    card_payg = _card(m.state.generation.state_root_id, "agy", "payg", "Relay", category="custom")
    with m.state.read() as db:
        for snap in (
            _cc_snap({"agy": card_new}),
            _cc_snap({"agy": card_payg}),
            CCSwitchSnapshot(status="conflict"),
            _cc_snap({}, ambiguous=("agy",)),
        ):
            assert subscription_tags.active_tag_map(db, ("agy",), policy=policy, cc_snapshot=snap) == {}
            proj = subscription_tags.project_subscription_tags(db, policy, ("agy",), cc_snapshot=snap)
            assert proj["agy"]["active_tag"] is None


def test_claiming_active_card_into_global_subscription_updates_active_tag(mixed):
    m = mixed
    policy = publish_policy(m.state, (MIXED_CODEX_POLICY + """
[delegation.subscriptions.agy-spinningsnail]
provider = "agy"
plan = "ultra_5x"
billing_model = "subscription"

[delegation.subscriptions.agy-ozero]
provider = "agy"
plan = "pro"
billing_model = "subscription"

[delegation.subscriptions.agy-third]
provider = "agy"
plan = "pro"
billing_model = "subscription"
""").encode(), expected_revision=m.snap.revision, source="test").document
    card_spin = _card(m.state.generation.state_root_id, "agy", "spin", "SpinningSnail", provider_type="agy_oauth")
    card_ozero = _card(m.state.generation.state_root_id, "agy", "ozero", "ozero", provider_type="agy_oauth")
    now = datetime.now(UTC)
    agy_route = _route("agy", route_id="agy-user")

    m.live.snap = _cc_snap({"agy": card_spin})
    with m.state.write(notify=False) as tx:
        ts = utc_microseconds(now - timedelta(minutes=10))
        provider_bindings.write_account_links(
            tx, "agy", {}, observed_us=ts, tag_links={card_spin.card_fp: "agy-spinningsnail"},
            tag_link_us={card_spin.card_fp: ts},
        )
        provider_bindings.bump_binding_generation(
            tx, "agy", observed_us=ts, force=True, cc_card_fp=card_spin.card_fp,
            billing_model="subscription", subscription_tag="agy-spinningsnail",
        )
    quota_cache.merge(m.state, agy_route, _agy_anon_snap(now - timedelta(minutes=5)), policy=policy)
    with m.state.read() as db:
        assert subscription_tags.read_registry(db, "agy").active_tag == "agy-spinningsnail"

    m.live.snap = _cc_snap({"agy": card_ozero})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    quota_cache.merge(m.state, agy_route, _agy_anon_snap(now - timedelta(minutes=2)), policy=policy)
    with m.state.read() as db:
        bucket = subscription_tags.read_registry(db, "agy").route_tags["agy-user"]
        assert subscription_tags.is_untagged(bucket)
    # If CC Switch already switched back to card_spin (even before sync_cc_switch_transitions),
    # claiming card_ozero's bucket must NOT overwrite global active_tag with agy-ozero.
    m.live.snap = _cc_snap({"agy": card_spin})
    claimed_inactive = subscription_tags.claim_untagged_bucket(m.state, policy, "agy", bucket, "agy-ozero")
    assert claimed_inactive["active_tag"] == "agy-spinningsnail"

    # Conversely, claiming a genuinely live-active unlinked card updates global active_tag immediately.
    card_third = _card(m.state.generation.state_root_id, "agy", "third", "Third", provider_type="agy_oauth")
    m.live.snap = _cc_snap({"agy": card_third})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    quota_cache.merge(m.state, agy_route, _agy_anon_snap(now - timedelta(minutes=1)), policy=policy)
    with m.state.read() as db:
        bucket3, = subscription_tags.read_registry(db, "agy").untagged_buckets
        assert subscription_tags.is_untagged(bucket3)
    claimed = subscription_tags.claim_untagged_bucket(m.state, policy, "agy", bucket3, "agy-third")
    assert claimed["active_tag"] == "agy-third"
    with m.state.read() as db:
        assert subscription_tags.read_registry(db, "agy").active_tag == "agy-third"


def test_quota_invalidation_enforces_route_scope_for_card_quarantine_and_cardless(mixed):
    m = mixed
    policy = publish_policy(m.state, (MIXED_CODEX_POLICY + """
[delegation.subscriptions.agy-home]
provider = "agy"
plan = "pro"
billing_model = "subscription"
route_id = "home"
""").encode(), expected_revision=m.snap.revision, source="test").document
    card_home = _card(m.state.generation.state_root_id, "agy", "home-card", "Home", provider_type="agy_oauth")
    card_unlinked = _card(m.state.generation.state_root_id, "agy", "unlinked", "New", provider_type="agy_oauth")
    now = datetime.now(UTC)
    home_route = _route("agy", route_id="home")
    shared_key = quota_cache.cache_key(home_route)

    # 1) Active card linked to route-scoped subscription 'agy-home' (route_id='home').
    m.live.snap = _cc_snap({"agy": card_home})
    with m.state.write(notify=False) as tx:
        ts = utc_microseconds(now - timedelta(minutes=15))
        provider_bindings.write_account_links(
            tx, "agy", {}, observed_us=ts, tag_links={card_home.card_fp: "agy-home"},
            tag_link_us={card_home.card_fp: ts},
        )
        provider_bindings.bump_binding_generation(
            tx, "agy", observed_us=ts, force=True, cc_card_fp=card_home.card_fp,
            billing_model="subscription", subscription_tag="agy-home",
        )
    quota_cache.merge(m.state, home_route, _agy_anon_snap(now - timedelta(minutes=10)), policy=policy)
    with m.state.read() as db:
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="home", policy=policy,
        ) is None
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="work", policy=policy,
        ) == "subscription_tag_changed"
        assert subscription_tags.active_tag_map(
            db, ("agy",), route_id="home", policy=policy, cc_snapshot=m.live.snap,
        ) == {"agy": "agy-home"}
        assert subscription_tags.active_tag_map(
            db, ("agy",), route_id="work", policy=policy, cc_snapshot=m.live.snap,
        ) == {}

    # 2) Unlinked (quarantined) card observed on 'home' cannot be reused by 'work'.
    m.live.snap = _cc_snap({"agy": card_unlinked})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    quota_cache.merge(m.state, home_route, _agy_anon_snap(now - timedelta(minutes=5)), policy=policy)
    with m.state.read() as db:
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="home", policy=policy,
        ) is None
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="work", policy=policy,
        ) == "subscription_tag_changed"

    # 3) Cardless route-scoped observation on 'home' cannot leak to 'work' even when active_tag is None,
    #    and evicted cardless quarantine buckets fail closed too.
    m.live.snap = _cc_snap({})
    assert provider_bindings.sync_cc_switch_transitions(m.state)
    subscription_tags.use_subscription_tag(m.state, policy, "agy", "agy-home", route_id="home")
    quota_cache.merge(m.state, home_route, _agy_anon_snap(now), policy=policy)
    with m.state.read() as db:
        assert subscription_tags.read_registry(db, "agy").active_tag is None
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="home", policy=policy,
        ) is None
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="work", policy=policy,
        ) == "subscription_tag_changed"
    # Evicted cardless quarantine bucket must fail closed on every route.
    with m.state.write(notify=False) as tx:
        qbind = provider_bindings.read_quota_binding(tx._db, shared_key)
        provider_bindings.write_quota_binding(
            tx, "agy", shared_key, observed_us=utc_microseconds(now),
            subscription_tag="untagged:agy:evictedbucket",
            cc_card_fp=None, cc_mode_hint=None, consent_at=qbind["consent_at"],
            binding_generation=qbind["binding_generation"], cc_status=qbind["cc_status"],
        )
    with m.state.read() as db:
        assert provider_bindings.check_quota_binding_invalidation(
            db, "agy", shared_key, route_id="work", policy=policy,
        ) == "subscription_tag_changed"
