"""Rank supplied offline captures, without invoking providers or authorizing a dispatch."""

from datetime import timedelta

from chancery.agents import OBSERVATION_AGE
from chancery.api.identity import CallerIdentity
from chancery.common import ToolError
from chancery.feedback.issues import parse_timestamp, safe_identifier
from chancery.policy.selection import (
    RouteBinding, allowed_permissions, check_provider_route, execution_disabled, permission_default, resolve_selection,
)
from chancery.policy.store import PolicySnapshot

from .capture import Capture, Verify, slots
from .evidence import Lineage, RouteKey, describe_route
from .metrics import factor, history, local_budget, native_quota, preference


_POSTURE_POINTS = {"workhorse": 6, "balanced": 0, "conserve": -12}


def _dispatch(row, at):
    if row.get("basis") == "default_dispatch":
        if "combination" in row or row.get("default_reason"):
            raise Verify("inconsistent_defaults")
        return {}
    if row.get("basis") != "explicit_dispatch":
        raise Verify("needs_verification")
    combo = row.get("combination")
    if not isinstance(combo, dict) or combo.get("selectable") is not True or combo.get("availability") != "available":
        raise Verify("unverified_combination")
    evidence = combo.get("evidence")
    stamp = parse_timestamp(evidence.get("observed_at")) if isinstance(evidence, dict) else None
    if not stamp or not timedelta() <= at - stamp <= OBSERVATION_AGE:
        raise Verify("unverified_catalog_time")
    args = combo.get("dispatch")
    if (not isinstance(args, dict) or args.get("provider") != row["provider"]
            or not {"provider", "model"} <= args.keys() <= {"provider", "model", "reasoning_effort"}
            or not all(isinstance(value, str) and value.strip() for value in args.values())):
        raise Verify("unverified_dispatch_fields")
    return {key: value for key, value in args.items() if key != "provider"}


def _selection(capture, control, row):
    name = row["provider"]
    policy, binding = capture.policy, capture.binding
    check_provider_route(policy, name, binding)
    if execution_disabled(policy, name):
        raise ToolError("capacity_reached", "Execution is disabled for this provider")
    allowed, fallback = allowed_permissions(policy, name, binding)
    default = permission_default(policy.permissions[name], allowed, fallback)
    permissions = control["policy"].get("permissions")
    entry = permissions.get(name) if isinstance(permissions, dict) else None
    permission = entry.get("effective") if isinstance(entry, dict) else None
    if (not isinstance(permission, dict) or permission.get("allowed") != list(allowed)
            or permission.get("default") != default):
        raise Verify("inconsistent_permissions")
    args = _dispatch(row, capture.at)
    resolved = resolve_selection(policy, name, binding=binding, **args)["settings"]["resolved"]
    try:
        return RouteKey(name, binding.route_id, resolved.get("model"), resolved.get("reasoning_effort"),
                        resolved.get("service_tier"))
    except ValueError as exc:
        raise Verify("unverifiable_selection") from exc


def _rank(capture, control, delegates, row, caller, lineage, scenario, review, observations):
    name = row["provider"]
    child = lineage.extend(caller, name)
    if row.get("blocker"):
        raise ToolError("connection_blocked", "The connection reports a blocker")
    key = _selection(capture, control, row)
    limits = row.get("limitations", [])
    if not isinstance(limits, list) or not all(safe_identifier(value) for value in limits):
        raise Verify("unverified_limitations")
    if (delegates.get("inventory_present") is not True
            or {"native_observation_expired", "auth_required", "inventory_entry_not_available",
                "inventory_not_available"}.intersection(limits)):
        raise Verify("unverified_inventory")
    policy = capture.policy
    posture = policy.posture.get(name)
    tier = posture.tier if posture else "balanced"
    if "posture" in row and (not isinstance(row["posture"], dict) or row["posture"].get("tier") != tier):
        raise Verify("inconsistent_posture")
    usage = control.get("recent_usage")
    factors = {
        "slots": slots(policy, control, delegates, row),
        "preference": preference(policy.roles, scenario, key),
        "posture": factor(tier, _POSTURE_POINTS[tier]),
        "budget": local_budget(policy.budget.get(name), usage.get(name) if isinstance(usage, dict) else None,
                               capture.at),
        "quota": native_quota(key, row.get("quota"), capture.at),
        "history": history(review, capture.root_id, capture.at, caller.family, key),
    }
    return {
        "provider": name, "basis": row["basis"], "limitations": sorted(set(limits)),
        "score": sum(item["points"] for item in factors.values()), "factors": factors,
        "route": describe_route(key, observations, catalog_selection=row["basis"] == "explicit_dispatch"),
        "remaining_hops": child.remaining,
        **({"nested_delegation_suggestion": "deny"} if name == "codex" and not child.remaining else {}),
    }


def advise(*, snapshot: PolicySnapshot, control: dict, delegates: dict, caller: CallerIdentity, lineage: Lineage,
           scenario: str, review=None, observations=(), binding: RouteBinding | None = None):
    """Replay one registration. The caller supplies matching, previously captured inputs.

    An inconsistent capture raises ValueError. Within a capture, unverified candidates and
    exclusions never enter the ranking. No result here grants permission or reserves a slot.
    """
    capture = Capture.pair(snapshot, control, delegates, binding)
    observations = tuple(observations)
    ranked, verify, excluded = [], [], []
    for name, row in capture.excluded.items():
        reason = row.get("reason")
        excluded.append({"provider": name, "reason": reason if safe_identifier(reason) else "connection_excluded"})
    for name, row in sorted(capture.rows.items()):
        try:
            ranked.append(_rank(capture, control, delegates, row, caller, lineage, scenario, review, observations))
        except Verify as exc:
            verify.append({"provider": name, "reason": str(exc)})
        except ToolError as exc:
            target = verify if exc.code == "delegation_unresolved" else excluded
            target.append({"provider": name, "reason": exc.code})
    return {
        "mode": "offline_replay", "as_of": capture.at.isoformat(), "requires_live_admission": True,
        "connection_pairing": "supplied_by_caller",
        "active_overrides": [{"id": key, "provider": item["provider"], "kind": item["kind"]}
                             for key, item in sorted(capture.active.items())],
        "ranked": sorted(ranked, key=lambda row: (-row["score"], row["provider"])),
        "verify": verify, "excluded": sorted(excluded, key=lambda row: row["provider"]),
    }
