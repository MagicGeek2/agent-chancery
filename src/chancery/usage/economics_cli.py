"""Cold-read CLI & shared orchestration helpers for quota economics, task budget estimates, and 7d pacing.

Implements Wave 3H CLI & projection surface (v5 Section 3.2, 3.3, 4):
  - `chancery usage economics`: multi-day/week USD/CNY per 1%, 5h/7d/30d capacities & monthly multipliers
  - `chancery usage estimate`: Empirical Bayes pre-dispatch budget estimate + unified budget-headroom ranking
  - `chancery usage pacing`: per-subscription-tag 7d steady-burn pacing, daily cut & live exposure view
All CLI reads strictly use `inspect_policy_state` (`state/readonly.py`) with zero SQLite writes.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
import sqlite3
from typing import Literal

from chancery.agents import api_channels, provider_bindings, subscription_tags
from chancery.agents.models import canonical_model_id
from chancery.agents.quota import NATIVE_SOURCES, agy_quota_group
from chancery.agents.quota_history import GROUPS, SLOTS
from chancery.agents.quota_service import QuotaService
from chancery.agents.quota_signals import US
from chancery.agents.routes import resolve_routes
from chancery.agents.tag_history import read_tag_history, tag_digest
from chancery.common import ToolError, utc_microseconds
from chancery.native.env import clean_child_env
from chancery.policy import gate
from chancery.policy.capabilities import RouteCandidate, SelectionRequest
from chancery.policy.config import preview_pricing, pricing_options
from chancery.policy.overrides import admission_view
from chancery.policy.pacing import (
    RankedDelegateCandidate,
    TagPacingEvaluation,
    evaluate_tag_pacing,
    rank_candidates_with_pacing,
)
from chancery.policy.selection import RouteBinding, check_provider_route, execution_disabled, resolve_selection
from chancery.policy.store import inspect_policy_state
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state.modeb_schema import read_identity, read_meta

from .budget import policy_usage
from .estimator import EstimatorCorpus, TaskEstimate
from .evidence import iter_usage_evidence
from .pricing import Pricing
from .quota_economics import (
    SlotEconomics,
    _monthly_fee_usd,
    _read_operation_intervals,
    compute_slot_economics,
    evaluate_subscription_economics,
    is_backtest_passed,
)
from .reservations import (
    QuotaJournal,
    read_journal,
    summarize_exposure,
)


def qebt_key(provider: str, tag: str) -> str:
    """Backtest gate approval key inside mode-b/2 ns='inventory' (Wave 3I unlocks calibrated_active)."""
    return f"probe/qebt-{provider}-{tag_digest(tag)}"


def read_backtest_passed_tags(
    db: sqlite3.Connection | None,
    providers: tuple[str, ...] | list[str] | None = None,
) -> set[tuple[str, str] | tuple[str, str, str]]:
    """Read-only lookup of backtest-unlocked keys (`(provider, tag, group)` when group-scoped, else `(provider, tag)`)."""
    if db is None:
        return set()
    allowed = set(providers) if providers is not None else set(NATIVE_SOURCES)
    rows = db.execute(
        "SELECT value FROM state_meta WHERE ns='inventory' AND k GLOB 'probe/qebt-*'",
    ).fetchall()
    passed: set[tuple[str, str] | tuple[str, str, str]] = set()
    for (raw,) in rows:
        try:
            from chancery.state.modeb_schema import load_json

            rec = load_json(raw)
            data = rec.get("settings") or {}
            if data.get("format") != "qebt/1" or data.get("passed") is not True:
                continue
            prov, tag = data.get("provider"), data.get("tag")
            if not (isinstance(prov, str) and isinstance(tag, str) and prov in allowed):
                continue
            raw_groups = data.get("passed_groups")
            if isinstance(raw_groups, list):
                for grp in raw_groups:
                    if isinstance(grp, str) and grp:
                        passed.add((prov, tag, grp))
            elif isinstance(data.get("quota_group"), str) and data["quota_group"]:
                passed.add((prov, tag, data["quota_group"]))
            else:
                passed.add((prov, tag))
        except (ValueError, KeyError, TypeError):
            continue
    return passed


def active_tag_for_provider(db: sqlite3.Connection | None, policy, provider: str, route_id: str | None = None) -> str:
    """Resolve current effective subscription_tag for read-only projections without mutating state."""
    if db is not None:
        reg = subscription_tags.read_registry(db, provider)
        eff = reg.effective_tag(route_id)
        if eff:
            return reg.resolve_alias(eff) or eff
    declared = [k for k, s in (policy.subscriptions.items() if policy else ()) if s.provider == provider]
    if len(declared) == 1:
        return declared[0]
    return f"{provider}-default"


def _billing_model_for(policy, provider: str, tag: str, *, route_id: str | None = None) -> Literal["subscription", "payg"]:
    if policy is not None:
        return "payg" if policy.billing_model_for(provider, route_id=route_id, tag=tag) == "payg" else "subscription"
    return "subscription" if provider in NATIVE_SOURCES else "payg"


def _remaining_cash_bounds(usage_entry: dict, quota_report: dict) -> tuple[Decimal | None, Decimal | None]:
    costs = usage_entry.get("cost_budget") or quota_report.get("cost_budget") or {}
    windows = costs.get("windows") or {}

    def rem_for(slot: str) -> Decimal | None:
        w = windows.get(slot)
        if not isinstance(w, dict):
            return None
        raw = w.get("remaining_upper_bound_usd")
        if raw is None:
            limit_raw = w.get("limit_usd")
            acc_raw = w.get("accounted_usd")
            if limit_raw is not None and acc_raw is not None:
                return max(Decimal(0), Decimal(str(limit_raw)) - Decimal(str(acc_raw)))
            return None
        return max(Decimal(0), Decimal(str(raw)))

    return rem_for("7d"), rem_for("month")


def _remaining_cash_windows(usage_entry: dict, quota_report: dict) -> dict[str, tuple[str, Decimal]]:
    """Return {slot: (budget_currency, available_amount_net_of_exposure)} for all configured windows."""
    costs = usage_entry.get("cost_budget") or quota_report.get("cost_budget") or {}
    windows = costs.get("windows") or {}
    out: dict[str, tuple[str, Decimal]] = {}
    for slot in ("24h", "7d", "month"):
        w = windows.get(slot)
        if not isinstance(w, dict):
            continue
        if w.get("available_amount") is not None and w.get("budget_currency") in ("CNY", "USD"):
            out[slot] = (w["budget_currency"], max(Decimal(0), Decimal(str(w["available_amount"]))))
        elif w.get("remaining_upper_bound_usd") is not None:
            out[slot] = ("USD", max(Decimal(0), Decimal(str(w["remaining_upper_bound_usd"]))))
    return out


def _extract_live_window_pcts(quota_report: dict, group: str, now_s: float) -> tuple[float | None, float | None]:
    if quota_report.get("freshness") != "fresh" or quota_report.get("basis") != "native_live":
        return None, None
    target = next((g for g in (quota_report.get("groups") or ()) if g.get("group") == group), None)
    if target is None:
        return None, None
    rem_5h = rem_7d = None
    for w in target.get("windows") or ():
        val = w.get("remaining_percent")
        if type(val) not in (int, float) or not (0.0 <= float(val) <= 100.0):
            continue
        resets = w.get("resets_at")
        if type(resets) in (int, float) and float(resets) <= now_s:
            continue
        slot = w.get("slot")
        dur = w.get("duration_minutes")
        if slot == "5h" or dur == 300:
            rem_5h = float(val)
        elif slot == "7d" or dur == 10080:
            rem_7d = float(val)
    return rem_5h, rem_7d


def _slot_economics_index(
    db: sqlite3.Connection | None,
    policy,
    pricing: Pricing,
    *,
    provider_tags: dict[str, str],
    units,
    gaps,
    op_intervals,
    now_us: int,
    since_us: int,
    days: int = 28,
    catalog_path=None,
    passed_tags: set[tuple[str, str] | tuple[str, str, str]] | None = None,
) -> dict[tuple[str, str, str, str], SlotEconomics]:
    """Build (provider, tag, group, '5h'|'7d') -> SlotEconomics for active native tags."""
    if db is None:
        return {}
    passed = passed_tags or set()
    index: dict[tuple[str, str, str, str], SlotEconomics] = {}
    for provider, tag in provider_tags.items():
        if provider not in NATIVE_SOURCES:
            continue
        sub = policy.subscriptions.get(tag) if policy is not None else None
        if sub is not None and sub.billing_model != "subscription":
            continue
        hist = read_tag_history(db, provider, tag, now_us=now_us, days=days)
        fee_usd = _monthly_fee_usd(sub, pricing)
        groups = tuple(sub.quota_groups) if (sub and sub.quota_groups) else GROUPS[provider]
        for group in groups:
            if group not in GROUPS[provider]:
                continue
            for slot in SLOTS[provider]:
                econ = compute_slot_economics(
                    hist, units, gaps,
                    group=group, slot=slot, pricing=pricing,
                    monthly_fee_usd=fee_usd,
                    since_us=since_us, until_us=now_us,
                    active_operations=op_intervals,
                    catalog_path=catalog_path,
                    backtest_passed=is_backtest_passed(passed, provider, tag, group),
                )
                role = "5h" if (slot == "5h" or econ.duration_minutes == 300) else (
                    "7d" if (slot == "7d" or econ.duration_minutes == 10080) else None
                )
                if role is not None:
                    index[(provider, tag, group, role)] = econ
    return index


def evaluate_pacing_and_ranking(
    db: sqlite3.Connection | None,
    policy,
    pricing: Pricing,
    quota_reports: dict[str, dict],
    usage: dict[str, dict],
    *,
    providers: tuple[str, ...] | list[str],
    now: datetime,
    binding: RouteBinding | None = None,
    request: SelectionRequest | None = None,
    op_kind: str = "dispatch",
    catalog_path=None,
    blocked: dict[str, str] | None = None,
    explicit_candidates: list[tuple[str, str | None, str | None, str | None]] | None = None,
    days: int = 28,
    for_auto: bool = False,
    precomputed_evidence=None,
    precomputed_op_intervals=None,
    cc_snapshot=None,
) -> dict:
    """Read-only unified evaluation returning per-tag pacing, task estimates, and 3-layer budget-headroom ranking.

    `explicit_candidates` optionally overrides per-provider default selection with a list of
    `(provider, model, effort, blocker)` tuples (used by `provider="auto"` and `list_delegates`).
    """
    scope = tuple(providers)
    now_us = utc_microseconds(now)
    since_us = now_us - max(1, min(days, 28)) * 86400 * US
    req = request or SelectionRequest()
    route_id = binding.route_id if binding is not None else None
    blocked_map = dict(blocked or {})

    if not scope:
        return {
            "pacing": [],
            "ranked": [],
            "ranked_objects": [],
            "spillover_active": False,
        }

    if precomputed_evidence is not None:
        units, gaps = precomputed_evidence
    else:
        units, gaps = (
            iter_usage_evidence(db, pricing, policy=policy, providers=scope, since_us=since_us, until_us=now_us)
            if db is not None else ([], [])
        )
    native_scope = tuple(p for p in scope if p in NATIVE_SOURCES)
    if precomputed_op_intervals is not None:
        op_intervals = precomputed_op_intervals
    else:
        op_intervals = (
            _read_operation_intervals(db, policy, native_scope, since_us, now_us, catalog_path=catalog_path)
            if db is not None and native_scope else []
        )
    corpus = EstimatorCorpus(units)
    passed_tags = read_backtest_passed_tags(db, native_scope)

    provider_tags = {p: active_tag_for_provider(db, policy, p, route_id) for p in scope}
    cc_snap = cc_snapshot if cc_snapshot is not None else provider_bindings.probe_live_cc_switch(db)
    bindings_by_provider = {
        p: provider_bindings.resolve_provider_binding(
            db, policy, p, route_id=route_id, cc_snapshot=cc_snap,
            pricing=pricing, quota_report=quota_reports.get(p),
        )
        for p in scope
    }
    for p, binding_info in bindings_by_provider.items():
        if binding_info.subscription_tag:
            provider_tags[p] = binding_info.subscription_tag
    sub_provider_tags = {
        p: provider_tags[p]
        for p in scope
        if bindings_by_provider[p].billing_model == "subscription" and not bindings_by_provider[p].admission_conflict
    }
    slot_idx = _slot_economics_index(
        db, policy, pricing,
        provider_tags=sub_provider_tags,
        units=[u for u in units if u.billing_model == "subscription"],
        gaps=[g for g in gaps if g.billing_model == "subscription"], op_intervals=op_intervals,
        now_us=now_us, since_us=since_us, days=days,
        catalog_path=catalog_path, passed_tags=passed_tags,
    )
    journals = {
        p: (read_journal(db, p, provider_tags[p]) if db is not None else QuotaJournal(p, provider_tags[p]))
        for p in scope
    }

    # Build per-tag pacing summaries across all native subscription providers currently in subscription mode.
    pacing_by_key: dict[tuple[str, str, str], TagPacingEvaluation] = {}
    pacing_views: list[dict] = []
    pause_pct = policy.quota_alert.pause_remaining_percent if policy is not None else 5.0
    for p in scope:
        tag = provider_tags[p]
        if p not in sub_provider_tags or p not in NATIVE_SOURCES:
            continue
        qrep = quota_reports.get(p, {})
        sub = policy.subscriptions.get(tag) if policy is not None else None
        groups = tuple(sub.quota_groups) if (sub and sub.quota_groups) else GROUPS[p]
        tz_name = (policy.budget.get(p).timezone if (policy and policy.budget.get(p)) else None)
        for grp in groups:
            if grp not in GROUPS[p]:
                continue
            s7 = slot_idx.get((p, tag, grp, "7d"))
            maturity = s7.maturity if s7 is not None else "warming_up"
            peval = evaluate_tag_pacing(
                p, tag, group=grp, quota_report=qrep, journal=journals[p],
                maturity=maturity, now_us=now_us, tz_name=tz_name,
                reserve_cushion_pp=max(5.0, pause_pct),
            )
            pacing_by_key[(p, tag, grp)] = peval
            pacing_views.append(peval.to_dict())

    # Assemble candidate tuples for 3-layer ranking.
    if explicit_candidates is not None:
        cand_specs = list(explicit_candidates)
    else:
        cand_specs = []
        for p in scope:
            blk = blocked_map.get(p)
            model = req.requested_model
            effort = req.requested_effort
            if binding is not None and policy is not None:
                try:
                    check_provider_route(policy, p, binding)
                    plan = resolve_selection(
                        policy, p, binding=binding, model=model, reasoning_effort=effort,
                    )
                    resolved = plan["settings"]["resolved"]
                    model = resolved.get("model")
                    effort = resolved.get("reasoning_effort")
                except ToolError as exc:
                    blk = blk or exc.code
            elif policy is not None:
                defaults = policy.defaults.get(p)
                if model is None and defaults is not None:
                    model = defaults.model
                if effort is None and defaults is not None:
                    effort = defaults.effort
            if policy is not None and execution_disabled(policy, p):
                blk = blk or "execution_disabled"
            cand_specs.append((p, model, effort, blk))

    rank_inputs: list[tuple[RouteCandidate, TaskEstimate, TagPacingEvaluation | None, Literal["subscription", "payg"]]] = []
    now_s = now.timestamp()
    for p, model, effort, blk in cand_specs:
        tag = provider_tags[p]
        pbind = bindings_by_provider[p]
        bm = pbind.billing_model
        qrep = quota_reports.get(p, {})
        u_entry = usage.get(p, {})
        budget = policy.budget.get(p) if policy is not None else None
        canon_model = canonical_model_id(model, p) if model else None
        grp = (
            (agy_quota_group(canon_model, override_path=catalog_path) or "gemini")
            if p == "agy" and canon_model else "default"
        )
        ch_decision = None
        if pbind.admission_conflict:
            blk = blk or pbind.admission_conflict
        elif bm == "payg":
            ch_decision = pbind.channel_decision
            if blk is None:
                if ch_decision is not None and ch_decision.status == "conflict":
                    blk = "channel_binding_mismatch"
                elif for_auto and ch_decision is not None and ch_decision.status == "quarantined":
                    blk = "channel_binding_mismatch"
                elif not pbind.multiplier_confirmed:
                    blk = "channel_multiplier_required"
            if blk is None:
                cb_wins = tuple(((u_entry.get("cost_budget") or {}).get("windows") or {}).values())
                if budget is not None and budget.has_cash_limit() and not cb_wins:
                    blk = "budget_unknown"
                else:
                    for cw in cb_wins:
                        if cw.get("cash_capacity_saturated"):
                            blk = "cash_journal_full"
                            break
                        if cw.get("coverage") in ("conflict", "uncovered_active") or cw.get("state") == "unknown":
                            blk = "budget_unknown"
                            break
        cand = gate.candidate(
            p, canon_model, effort, qrep, u_entry, budget,
            blocker=blk,
            now=now_s, override_path=catalog_path, billing_model=bm,
        )
        rank_bm: Literal["subscription", "payg"] = "payg" if bm == "payg" else "subscription"
        rem_5h, rem_7d = _extract_live_window_pcts(qrep, grp, now_s) if bm == "subscription" else (None, None)
        cash_7d, cash_m = _remaining_cash_bounds(u_entry, qrep) if bm == "payg" else (None, None)
        cash_windows = _remaining_cash_windows(u_entry, qrep) if bm == "payg" else None
        exposure = summarize_exposure(journals[p], group=grp, now_us=now_us) if bm == "subscription" else None
        est = corpus.estimate(
            provider=p,
            subscription_tag=tag,
            model=canon_model,
            effort=effort,
            task_tier=req.task_tier,
            op_kind=op_kind,
            estimated_context_tokens=req.estimated_context_tokens,
            slot_5h=slot_idx.get((p, tag, grp, "5h")),
            slot_7d=slot_idx.get((p, tag, grp, "7d")),
            remaining_5h_pp=rem_5h,
            remaining_7d_pp=rem_7d,
            exposure=exposure,
            pause_remaining_percent=pause_pct,
            remaining_cash_7d_usd=cash_7d,
            remaining_cash_month_usd=cash_m,
            remaining_cash_windows=cash_windows,
            billing_model=rank_bm,
            channel_decision=ch_decision,
            pricing=pricing,
            policy=policy,
            now_us=now_us,
            catalog_path=catalog_path,
        )
        peval = pacing_by_key.get((p, tag, grp)) if bm == "subscription" else None
        rank_inputs.append((cand, est, peval, rank_bm))

    ranked_objs: list[RankedDelegateCandidate] = rank_candidates_with_pacing(
        policy.capabilities if policy is not None else None, rank_inputs, req,
    )
    ranked_views = [
        {
            "rank": idx + 1,
            "provider": item.candidate.provider,
            "subscription_tag": item.estimate.subscription_tag if bindings_by_provider[item.candidate.provider].billing_model == "subscription" else None,
            "api_channel_tag": item.estimate.api_channel_tag,
            "pricing_mode": item.estimate.pricing_mode,
            "model": item.candidate.model,
            "effort": item.candidate.effort,
            "billing_model": bindings_by_provider[item.candidate.provider].billing_model,
            "multiplier_confirmed": bindings_by_provider[item.candidate.provider].multiplier_confirmed,
            "budget_reminder": bindings_by_provider[item.candidate.provider].budget_reminder,
            "eligible": item.eligible,
            "blocker": item.blocker,
            "priority_tier": item.priority_tier,
            "spillover_active": item.spillover_active,
            "rationale": item.rationale,
            "estimate": item.estimate.to_dict(pricing),
            "pacing_state": item.pacing.pacing_state if item.pacing is not None else None,
        }
        for idx, item in enumerate(ranked_objs)
    ]
    top_spillover = bool(ranked_objs and ranked_objs[0].eligible and ranked_objs[0].spillover_active)
    return {
        "pacing": pacing_views,
        "ranked": ranked_views,
        "ranked_objects": ranked_objs,
        "spillover_active": top_spillover,
    }


def _cold_quota_service(root: Path, db: sqlite3.Connection, policy):
    env = clean_child_env()
    routes = resolve_routes({}, env=env, include_agy=True)
    binding = RouteBinding.from_settings({})
    generation = read_identity(db)
    service = QuotaService(
        routes, binding, read_policy=lambda: policy, env=env,
        cache_target=(root, generation),
    )
    return service, binding


def run_economics_cli(args) -> dict:
    """Cold-read handler for `chancery usage economics`."""
    state_dir = Path(args.state_dir).expanduser().absolute()
    now = datetime.now(UTC)

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        prefs = preview_pricing(policy.pricing, args)
        pricing = Pricing.for_state_root(state_dir, calendar_file=args.calendar, preferences=prefs)
        providers = [args.provider] if args.provider else None
        passed = read_backtest_passed_tags(db, providers)
        return evaluate_subscription_economics(
            db, policy, pricing,
            providers=providers,
            now=now,
            days=args.days,
            catalog_path=snapshot.catalog_path,
            backtest_passed_tags=passed,
        )

    return inspect_policy_state(state_dir, read)


def run_estimate_cli(args) -> dict:
    """Cold-read handler for `chancery usage estimate`."""
    state_dir = Path(args.state_dir).expanduser().absolute()
    now = datetime.now(UTC)

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        prefs = preview_pricing(policy.pricing, args)
        pricing = Pricing.for_state_root(state_dir, calendar_file=args.calendar, preferences=prefs)
        service, binding = _cold_quota_service(state_dir, db, policy)
        if args.provider and args.provider != "auto":
            providers = [args.provider]
        else:
            providers = [p for p in EXECUTOR_PROVIDERS if p in policy.permissions]
        usage = policy_usage(db, policy, now, providers=providers, state_root=state_dir)
        reports = {
            p: service.read_snapshot(p, policy.budget.get(p), usage.get(p), db=db, policy=policy)
            for p in providers
        }
        req = SelectionRequest(
            task_tier=args.tier,
            requested_model=args.model,
            requested_effort=args.effort,
            estimated_context_tokens=args.context_tokens,
        )
        res = evaluate_pacing_and_ranking(
            db, policy, pricing, reports, usage,
            providers=providers, now=now, binding=binding,
            request=req, op_kind=args.op_kind,
            catalog_path=snapshot.catalog_path,
        )
        return {
            "schema": "agent-chancery-budget-estimate/v1",
            "as_of": now.isoformat().replace("+00:00", "Z"),
            "display_currency": pricing.preferences.display_currency,
            "requested": {
                "provider": args.provider or "auto",
                "model": args.model,
                "effort": args.effort,
                "task_tier": args.tier,
                "op_kind": args.op_kind,
                "estimated_context_tokens": args.context_tokens,
            },
            "spillover_active": res["spillover_active"],
            "candidates": res["ranked"],
            "pacing": res["pacing"],
        }

    return inspect_policy_state(state_dir, read)


def run_pacing_cli(args) -> dict:
    """Cold-read handler for `chancery usage pacing`."""
    state_dir = Path(args.state_dir).expanduser().absolute()
    now = datetime.now(UTC)

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        prefs = preview_pricing(policy.pricing, args)
        pricing = Pricing.for_state_root(state_dir, calendar_file=args.calendar, preferences=prefs)
        service, binding = _cold_quota_service(state_dir, db, policy)
        providers = [args.provider] if args.provider else [p for p in EXECUTOR_PROVIDERS if p in policy.permissions]
        usage = policy_usage(db, policy, now, providers=providers, state_root=state_dir)
        reports = {
            p: service.read_snapshot(p, policy.budget.get(p), usage.get(p), db=db, policy=policy)
            for p in providers
        }
        res = evaluate_pacing_and_ranking(
            db, policy, pricing, reports, usage,
            providers=providers, now=now, binding=binding,
            catalog_path=snapshot.catalog_path,
        )
        return {
            "schema": "agent-chancery-quota-pacing/v1",
            "as_of": now.isoformat().replace("+00:00", "Z"),
            "display_currency": pricing.preferences.display_currency,
            "spillover_active": res["spillover_active"],
            "pacing": res["pacing"],
            "ranked_order": [
                {
                    "rank": c["rank"],
                    "provider": c["provider"],
                    "subscription_tag": c["subscription_tag"],
                    "billing_model": c["billing_model"],
                    "eligible": c["eligible"],
                    "blocker": c["blocker"],
                    "spillover_active": c["spillover_active"],
                    "rationale": c["rationale"],
                }
                for c in res["ranked"]
            ],
        }

    return inspect_policy_state(state_dir, read)


def register_economics_subcommands(commands, handler) -> None:
    """Attach `economics`, `estimate`, and `pacing` subcommands under `chancery usage`."""
    econ = commands.add_parser("economics", help="show cumulative USD/CNY per 1% conversion and 5h/7d/30d capacities")
    econ.add_argument("--state-dir", required=True)
    econ.add_argument("--provider", choices=tuple(NATIVE_SOURCES))
    econ.add_argument("--days", type=int, default=28)
    econ.add_argument("--calendar")
    pricing_options(econ)
    econ.set_defaults(handler=handler)

    est = commands.add_parser("estimate", help="estimate pre-dispatch task budget and show spillover ranking")
    est.add_argument("--state-dir", required=True)
    est.add_argument("--provider", choices=(*EXECUTOR_PROVIDERS, "auto"), default="auto")
    est.add_argument("--model")
    est.add_argument("--effort")
    est.add_argument("--tier", dest="tier")
    est.add_argument("--op-kind", choices=("dispatch", "followup"), default="dispatch")
    est.add_argument("--context-tokens", type=int)
    est.add_argument("--calendar")
    pricing_options(est)
    est.set_defaults(handler=handler)

    pac = commands.add_parser("pacing", help="show per-subscription-tag 7d steady-burn pacing, daily cut and exposure")
    pac.add_argument("--state-dir", required=True)
    pac.add_argument("--provider", choices=EXECUTOR_PROVIDERS)
    pac.add_argument("--calendar")
    pricing_options(pac)
    pac.set_defaults(handler=handler)
