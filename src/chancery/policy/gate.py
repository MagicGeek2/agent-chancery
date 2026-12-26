"""Adapt admission evidence to the shared capability domain without probing a host."""

from contextlib import contextmanager
from fractions import Fraction
import time

from chancery.agents.catalog import observation_stale
from chancery.agents.models import context_window_tokens, model_origin
from chancery.agents.quota import LOW_REMAINING, NATIVE_SOURCES, UNTRUSTED_RATE_STATUSES, agy_quota_group, configured_quota
from chancery.agents.quota_signals import US, instant
from chancery.common import ToolError
from .selection import resolve_selection
from .capabilities import (
    INTENT, RouteCandidate, SelectionRequest, capability_model, declared_origin, evaluate_capability_gate,
    merge_followup_capability_intent, verify_native_selection,
)


_UNAVAILABLE = {"capacity_reached", "delegation_denied", "delegation_not_allowed", "delegation_unresolved",
                "model_combination_unavailable", "provider_unavailable", "same_model_origin", "model_origin_unconfirmed"}


def _missing_author():
    return ToolError("author_origin_required", "Pass reviewed_task_id or author_model_origin for independent review.")


def request_for(tasks, caller, args):
    intent = {k: args[k] for k in INTENT if k in args}
    origin = declared_origin(intent.get("author_model_origin"), "author_model_origin")
    if task_id := intent.get("reviewed_task_id"):
        confirmed = tasks.reviewed_task_origin(task_id)
        if confirmed and origin and origin != confirmed:
            raise ToolError("invalid_params", "The declared author differs from the reviewed task.",
                            field="author_model_origin", reason="author_origin_conflict")
        origin = confirmed or origin
        if not origin:
            raise ToolError("author_origin_unconfirmed", "Supply author_model_origin if the author vendor is known.",
                            reviewed_task_id=task_id)
    if intent.get("purpose") == "review" and not origin:
        context = getattr(tasks, "delegation_context", None)
        if getattr(context, "depth", 0) > 0:
            origin = tasks.confirmed_parent_origin(caller.family, context)
    intent["author_model_origin"] = origin
    request = SelectionRequest(**intent)
    if request.requires_author and not origin:
        raise _missing_author()
    return request


def resolve_plans(policy, provider, request, options):
    observation = options.get("observation")
    tier = policy.capabilities.tiers.get(request.task_tier)
    pinned = options.get("model") is not None or options.get("reasoning_effort") is not None
    if (options.get("followup") or not tier or pinned or observation is None or observation_stale(observation)
            or observation.catalog_status != "observed" or observation.last_refresh_error):
        return [resolve_selection(policy, provider, **options)]

    plans = []
    for item in observation.combinations:
        if not tier.matches(item.model, item.effort):
            continue
        try:
            plan = resolve_selection(policy, provider, **{**options, "model": item.model,
                                                          "reasoning_effort": item.effort})
        except ToolError as exc:
            if exc.code not in _UNAVAILABLE:
                raise
            continue
        plans.append(plan)
    # Default may be outside the published menu. Revalidate it like every explicit choice.
    try:
        plans.insert(0, resolve_selection(policy, provider, **options))
    except ToolError as exc:
        if not plans or exc.code not in _UNAVAILABLE:
            raise
    return plans


def candidate_origin(model, provider=None, *, override_path=None):
    return model_origin(model, provider, override_path=override_path)


def _candidate_context_window(model, provider=None, *, override_path=None):
    return context_window_tokens(model, provider, override_path=override_path)


def native_quota(service, provider, report, *, policy, db=None):
    # A configured budget can hide stale native evidence. Local limits are checked separately.
    if report.get("basis") == "configured_budget" and provider in NATIVE_SOURCES:
        return service.read_snapshot(provider, db=db, policy=policy)
    return report


def _reset_seconds(window):
    reset = window.get("resets_at")
    if type(reset) in (int, float):
        return reset
    try:
        return instant(reset)
    except ValueError:
        return None


def _live_window(window, stale, now):
    reset = _reset_seconds(window)
    return not stale if reset is None else reset > now


def _valid_window(window):
    value = window.get("remaining_percent")
    return (type(value) in (float, int) and 0 <= value <= 100
            and window.get("rate_status") not in (*UNTRUSTED_RATE_STATUSES, "not_started", "stale", "expired", "no_remaining")
            and (window.get("resets_at") is None or _reset_seconds(window) is not None))


def candidate(provider, model, effort, quota, usage, budget, *, blocker=None, now=None,
              override_path=None, billing_model=None):
    now = time.time() if now is None else now
    if billing_model == "unknown":
        blocker = blocker or "binding_conflict"
    group = agy_quota_group(model, override_path=override_path) if provider == "agy" else None
    stale = quota.get("freshness") == "stale"
    windows, states, advice = [], set(), set()
    blocked_windows = []
    if billing_model != "payg":
        groups = quota.get("groups", ())
        if provider == "agy" and quota.get("basis") == "native_live":
            groups = [g for g in groups if g["group"] == group]
        native_block = quota.get("ordinary_usage_allowed") is False or quota.get("spend_control_reached") is True
        # A carried control belongs to the observation that asserted it, even
        # when the newest reply has no live window or a different reset.
        until = quota.get("account_veto_until_us")
        timed = native_block and type(until) is int
        if timed and now < until / US:
            blocker = blocker or "native_block"
            blocked_windows.append({"resets_at": until / US})
        if not timed and not groups and not stale and native_block:
            blocker = blocker or "native_block"
        for g in groups:
            raw = g.get("windows", ())
            live = [w for w in raw if _live_window(w, stale, now)]
            # A fresh account veto has its own lifetime. An expired window
            # cannot clear it, nor can a stale veto outlive its last live reset.
            veto = not timed and (native_block or g.get("state") == "ordinary_blocked"
                                  or g.get("advice") == "native_block")
            if veto and not stale and not live:
                blocker = blocker or "native_block"
            if not live and (raw or stale):
                continue
            zeros = [w for w in live if w.get("remaining_percent") == 0]
            # A positive sibling window must not extend a zero window past its own reset.
            group_exhausted = (not timed and g.get("state") == "exhausted"
                               and not any(w.get("remaining_percent") == 0 for w in raw))
            if zeros or group_exhausted:
                blocker = blocker or "quota_exhausted"
                blocked_windows.extend(live if veto else zeros or live)
            elif veto:
                blocker = blocker or "native_block"
                blocked_windows.extend(live)
            if not stale:
                valid = [w for w in live if _valid_window(w)] if quota.get("freshness", "fresh") == "fresh" else []
                windows.extend(valid)
                if len(valid) != len(live) or g.get("complete") is False:
                    states.add("unknown")
                if valid:
                    states.add(g.get("state"))
                    advice.add(g.get("advice"))
                    if any(w["remaining_percent"] <= LOW_REMAINING for w in valid):
                        states.add("low_remaining")
        if blocker in ("quota_exhausted", "native_block") or quota.get("basis") == "native_live" and not windows:
            states.add("unknown")
    tightest = min(windows, key=lambda w: w["remaining_percent"], default={})
    if stale and blocked_windows:
        # All blocking windows must reset before this candidate can be used again.
        blocked_window = max(blocked_windows, key=_reset_seconds)
        tightest = {"resets_at": blocked_window.get("resets_at")}
        if blocked_window.get("remaining_percent") == 0:
            tightest["remaining_percent"] = 0
    remaining = tightest.get("remaining_percent")
    if budget:
        # A fresh native snapshot does not override a tighter local limit.
        local = configured_quota(budget, usage).groups[0].windows
        for window in local:
            if blocker in ("quota_exhausted", "native_block"):
                continue
            states.add("low_remaining" if window.remaining_percent <= LOW_REMAINING else "ok")
            if not window.remaining_percent:
                blocker = blocker or "budget_exhausted"
            if remaining is None or window.remaining_percent < remaining:
                remaining = window.remaining_percent
                tightest = {}
    costs = usage.get("cost_budget", quota.get("cost_budget", {}))
    # On mixed-mode native providers currently in Subscription mode, a PAYG channel-adjusted/CNY
    # cash budget belongs to API cards and must never block or taint the active subscription.
    ignore_payg_cash_in_sub = (
        billing_model == "subscription"
        and provider in NATIVE_SOURCES
        and (
            costs.get("accounting_basis") == "channel_adjusted"
            or any(
                isinstance(w, dict) and w.get("budget_currency") == "CNY"
                for w in (costs.get("windows") or {}).values()
            )
            or (budget is not None and (
                budget.cost_basis == "adjusted"
                or any(lim.currency == "CNY" for lim in budget.cash_limits().values())
            ))
        )
    )
    if not ignore_payg_cash_in_sub:
        if budget and not costs and budget.has_cash_limit():
            states.add("unknown")
        for cost in costs.get("windows", {}).values():
            if cost["state"] == "exhausted":
                blocker = blocker or "budget_exhausted"
            if cost.get("cash_capacity_saturated"):
                blocker = blocker or "cash_journal_full"
            if cost.get("coverage") in ("conflict", "uncovered_active"):
                blocker = blocker or "budget_unknown"
            if cost.get("available_amount") is not None and cost.get("limit_amount") is not None and Fraction(cost["limit_amount"]) > 0:
                percent = max(0, 100 * Fraction(cost["available_amount"]) / Fraction(cost["limit_amount"]))
            elif cost.get("usage_fraction") is not None:
                percent = max(0, 100 * (1 - Fraction(cost["usage_fraction"])))
            else:
                percent = max(0, 100 * (1 - Fraction(cost["accounted_usd"]) / Fraction(cost["limit_usd"])))
            if percent <= LOW_REMAINING:
                states.add("low_remaining")
            # Modern CNY/channel windows estimate ungrounded missing-log ops into accounted_amount
            # and keep state="ok" with coverage="estimated_gaps" so a few missing logs never stall auto routing.
            # Conflict or uncovered active gaps ALWAYS fail closed into unknown/blocked!
            modern_estimated = (
                cost.get("state") in ("ok", "low_remaining")
                and cost.get("coverage") in ("estimated_gaps", "pending_covered")
                and (cost.get("budget_currency") == "CNY" or costs.get("accounting_basis") == "channel_adjusted")
            )
            if cost["state"] == "unknown" or cost.get("coverage") in ("conflict", "uncovered_active") or (
                cost.get("unpriced_or_unsettled") and not modern_estimated
            ):
                states.add("unknown")
            if remaining is None or percent < remaining:
                remaining = float(percent)
                # A local upper bound cannot change when a stale native block expires.
                if not (stale and blocked_windows):
                    tightest = {}
            states.add(cost["state"])
    elif billing_model == "payg" and not (budget and budget.has_cash_limit()) and blocker is None:
        states.add("ok")
    if billing_model == "payg" and not states and blocker is None and not (budget and budget.has_cash_limit()):
        states.add("ok")
    window_paces = {w.get("pace_state") for w in windows}
    risk = ("critical" if "critical" in advice or "critical" in window_paces else
            "caution" if "low_remaining" in states or "ahead" in advice or "ahead" in window_paces else
            "healthy" if states == {"ok"} else "unknown")
    return RouteCandidate(
        provider, model, effort, candidate_origin(model, provider, override_path=override_path),
        eligible=blocker is None, blocker=blocker,
        max_context_tokens=_candidate_context_window(model, provider, override_path=override_path),
        billing_model=billing_model,
        unbudgeted_payg=(
            billing_model == "payg"
            and not (budget and budget.has_cash_limit())
            and remaining is None
        ),
        remaining_percent=remaining, resets_at=tightest.get("resets_at"), quota_state=risk,
        pacing_ratio=max((w["pace_ratio"] for w in windows if w.get("pace_ratio") is not None), default=None),
        exhausts_before_reset=any(w.get("will_exhaust_before_reset") for w in windows),
        pool_key=group,
    )


def _refusal(code, tier, blocked, **extra):
    candidates = [{"effort": None, "remaining_percent": None, "resets_at": None, **row} for row in blocked]
    return ToolError(code, "No eligible model for this request.", requested_tier=tier,
                     candidates=candidates, **extra)


@contextmanager
def admission_errors(policy, intent, provider, model, effort):
    """Translate route denials and the final atomic capacity race, never a send failure."""
    try:
        yield
    except ToolError as exc:
        if not (policy.capabilities or intent) or exc.code not in _UNAVAILABLE or exc.may_have_sent:
            raise
        defaults = policy.defaults.get(provider)
        blocked = {"provider": provider, "model": model or getattr(defaults, "model", None),
                   "effort": effort or getattr(defaults, "effort", None), "blocker": exc.code}
        raise _refusal("qualified_pool_exhausted", intent.get("task_tier"), [blocked]) from exc


def choose(catalog, candidates, request):
    decision = evaluate_capability_gate(catalog, candidates, request)
    if decision.selected is not None:
        return decision
    if decision.error_code == "author_origin_required":
        raise _missing_author()
    if decision.error_code == "cross_vendor_review_unavailable":
        raise _refusal(decision.error_code, request.task_tier, decision.blocked_qualified,
                       same_vendor_candidates=list(decision.same_vendor_candidates))
    blocked = decision.blocked_qualified or [
        c.summary_dict(override_blocker=decision.error_code if decision.error_code == "unknown_task_tier"
                       else c.blocker or "outside_qualified_tier") for c in candidates
    ]
    raise _refusal("qualified_pool_exhausted", request.task_tier, blocked)


def decision_fields(decision):
    fields = {}
    if decision.review_gap:
        fields["review_gap"] = decision.review_gap
    if decision.caveats:
        fields["caveats"] = list(decision.caveats)
    return fields


def evidence(plan, effective=None, *, failure=None, provider=None, override_path=None, catalog=None):
    if "capability" not in plan:
        return {}
    public = {k: v for k, v in plan["capability"].items()
              if k in ("task_tier", "purpose", "review_gap", "caveats")}
    if failure in ("native_selection_mismatch", "native_settings_mismatch"):
        public["native_selection_mismatch"] = {"code": "native_selection_mismatch", "reasons": [failure]}
    return {**public, **readback(plan, effective, catalog, provider, override_path=override_path)}


_TRUSTED_EFFECTIVE_LEVELS = frozenset({"server_reported", "native_turn_config"})


def _observed_effective_value(effective, name, requested, *, is_model=False):
    """Resolve the observed effective value for mismatch detection without using thread defaults.

    - Prefers concrete per-step summary (`effective["fields"][name]`) or direct top-level value.
    - Scans `effective["steps"]` when the summary value is unknown so any real mid-turn step
      change surfaces its actual value and is never masked by startup readback.
    - Without `fields` (Codex / flat startup readback), never masks an unknown primary fact
      (such as `model_reroute_conflict` or `native_turn_configuration_varies`) with a matching step.
    - Falls back to verified top-level `server_reported`/`native_turn_config` evidence (such as
      `acp_config_readback`) ONLY for structurally omitted `reasoning_effort` on partial/empty
      step logs when neither startup readback nor any recorded step contradicts it.
    """
    def same(a, b):
        return capability_model(a) == capability_model(b) if is_model else a == b

    fields = effective.get("fields")
    has_fields = isinstance(fields, dict)
    primary = fields.get(name) if has_fields else effective.get(name)
    value = primary.get("value") if isinstance(primary, dict) else primary
    if value is not None:
        return value

    steps = effective.get("steps") or ()
    step_values = []
    for step in steps:
        if not isinstance(step, dict):
            continue
        sfields = step.get("fields")
        if not isinstance(sfields, dict):
            continue
        sfact = sfields.get(name)
        sval = sfact.get("value") if isinstance(sfact, dict) else sfact
        if sval is not None:
            step_values.append(sval)

    if requested is not None:
        for sval in step_values:
            if not same(sval, requested):
                return sval

    if not has_fields:
        return None

    top = effective.get(name)
    top_val = (
        top["value"]
        if isinstance(top, dict) and top.get("level") in _TRUSTED_EFFECTIVE_LEVELS and top.get("value") is not None
        else None
    )
    if requested is not None and top_val is not None and not same(top_val, requested):
        return top_val

    if step_values and any(not same(sval, step_values[0]) for sval in step_values[1:]):
        return None

    if is_model and steps:
        return None

    if steps and len(step_values) == len(steps):
        return None

    if step_values and top_val is not None and not same(step_values[0], top_val):
        return step_values[0]

    return top_val


def readback(plan, effective, catalog=None, provider=None, *, override_path=None):
    """Compare only effective fields, never thread defaults or requested values."""
    if "capability" not in plan or not effective:
        return {}
    resolved = plan["resolved"]
    requested_model = resolved.get("model")
    requested_effort = resolved.get("reasoning_effort")
    intent = plan["capability"]
    observed_model = _observed_effective_value(effective, "model", requested_model, is_model=True)
    observed_effort = _observed_effective_value(effective, "reasoning_effort", requested_effort, is_model=False)
    mismatch = verify_native_selection(
        capabilities=catalog, provider=provider,
        model_origin=candidate_origin(observed_model, provider, override_path=override_path),
        max_context_tokens=_candidate_context_window(observed_model, provider, override_path=override_path),
        task_tier=intent.get("task_tier"), estimated_context_tokens=intent.get("estimated_context_tokens"),
        requested_model=requested_model, requested_effort=requested_effort,
        observed_model=observed_model, observed_effort=observed_effort,
    )
    return {"native_selection_mismatch": mismatch} if mismatch else {}
