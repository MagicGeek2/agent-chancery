"""Replay only admission evidence. Never load task payloads or contact an agent."""

from dataclasses import asdict, replace
from hashlib import sha256
import json

from chancery.agents.catalog import ModelCombination, NativeObservation
from chancery.agents.subject import model_origin
from chancery.common import ToolError
from .capabilities import RouteCandidate, SelectionRequest, evaluate_capability_gate
from .combinations import Combination, PROVIDERS, RULE_FIELDS
from .config import InvalidPolicy, PERMISSION_MODES, parse_policy
from .overrides import admission_view, restrict, rule_text
from .presentation import same_family_fields
from .selection import RouteBinding, execution_disabled, resolve_selection
from .store import inspect_policy_state


CATEGORIES = ("newly_denied", "newly_unresolved", "unchanged_allowed", "already_blocked", "unknown")
SCOPE = ("Selection, recorded route, permissions and zero execution limits. Reuses known native defaults. "
         "No live catalog, prior route, connection flags, live caller origin, slot occupancy or execution checks.")
_FIELDS = ("model", "reasoning_effort", "service_tier")


def _candidate(args):
    fields = {key: getattr(args, key) for key in RULE_FIELDS if getattr(args, key) is not None}
    if args.policy_file is not None:
        if fields:
            raise InvalidPolicy("Selector fields require --deny-provider.")
        data = args.policy_file.read_bytes()
        return parse_policy(data), {"policy_sha256": sha256(data).hexdigest()}
    try:
        rule = Combination.parse({"provider": args.deny_provider, **fields})
    except ValueError as exc:
        raise InvalidPolicy(str(exc)) from exc
    return rule, {"deny": {k: v for k, v in asdict(rule).items() if v is not None}}


def _inputs(row, snapshot):
    """Preserve explicit/inherited canonical values and re-evaluate policy defaults."""
    provider, route = row["provider"], row["route_id"]
    if (provider not in PROVIDERS or row["route_type"] not in (None, "null", "text")
            or route is not None and not route.strip()):
        return None
    try:
        values, sources = (json.loads(row[key]) for key in ("resolved", "sources"))
    except (ValueError, TypeError, RecursionError):
        return None
    if not isinstance(values, dict) or not isinstance(sources, dict):
        return None
    permissions = ("sandbox", "approval_policy") if provider == "codex" else ("mode",)
    fields = _FIELDS if provider == "codex" else _FIELDS[:2]
    for key in (*fields, *("permissions." + name for name in permissions)):
        if sources.get(key) not in ("explicit", "prior_confirmed", "policy_default", "route_default", "native_default"):
            return None
        if key in values:
            if not isinstance(values[key], str) or not values[key].strip():
                return None
        elif sources[key] != "native_default" or key.startswith("permissions."):
            return None

    args = {"binding": RouteBinding(route_id=route), "followup": row["kind"] == "followup"}
    permission = "/".join(values["permissions." + name] for name in permissions)
    if permission not in PERMISSION_MODES[provider]:
        return None
    if all(sources["permissions." + name] == "prior_confirmed" for name in permissions):
        args["saved_permission"] = permission
    elif any(sources["permissions." + name] == "explicit" for name in permissions):
        args["permission_request"] = {name: values["permissions." + name] for name in permissions}
    pinned = {key: {"value": values[key]} for key in fields if sources[key] in ("explicit", "prior_confirmed")}
    native = {key: values.get(key) for key in fields if sources[key] == "native_default"}
    # A known native effort also proves which model it was observed for.
    model = values.get("model") if native.get("reasoning_effort") else native.get("model")
    # A policy default can itself be a native alias. Only its recorded revision
    # establishes the mapping; do not consult today's catalog or guess another one.
    aliases, names = (), ()
    if sources["model"] == "policy_default" and row["revision"] == snapshot.revision:
        configured = getattr(snapshot.document.defaults.get(provider), "model", None)
        if configured and configured != values["model"]:
            if provider == "agy" and values.get("reasoning_effort"):
                aliases = (ModelCombination(values["model"], values["reasoning_effort"], configured),)
            elif provider == "dsh":
                names = ((values["model"], configured),)
    return dict(args, confirmed=pinned, observation=NativeObservation(
        observed_at="", default_model=model, default_effort=native.get("reasoning_effort"),
        default_service_tier=native.get("service_tier"), combinations=aliases, model_names=names,
    ))


def _decision(policy, provider, args, same_family, intent, catalog_path):
    if same_family and provider not in policy.same_family.allow:
        return {"status": "same_provider_delegation"}
    try:
        # resolve_selection calls the same check_delegation as dispatch and followup.
        resolved = resolve_selection(policy, provider, **args)["settings"]["resolved"]
    except ToolError as exc:
        return {"status": exc.code, **{k: exc.details[k] for k in ("missing_fields", "selected") if k in exc.details}}
    if intent:
        model = resolved.get("model")
        target = RouteCandidate(provider, model, resolved.get("reasoning_effort"),
                                model_origin(model, provider, override_path=catalog_path))
        outcome = evaluate_capability_gate(policy.capabilities, [target], SelectionRequest(**intent))
        if outcome.error_code:
            return {"status": outcome.error_code, "selected": resolved}
    if execution_disabled(policy, provider):
        return {"status": "capacity_reached", "reason": "zero_execution_limit", "selected": resolved}
    return {"status": "allowed", "selected": resolved}


def _compare(before, after, provider, args, *, same_family=False, intent=None, catalog_path=None):
    if args is None:
        return {"classification": "unknown", "reason": "missing_or_invalid_selection"}
    old, new = (_decision(policy, provider, args, same_family, intent, catalog_path) for policy in (before, after))
    if old["status"] != "allowed":
        category = "already_blocked"
    elif new["status"] == "delegation_unresolved":
        category = "newly_unresolved"
    elif new["status"] != "allowed":
        category = "newly_denied"
    elif (before.same_family.max_depth != after.same_family.max_depth
          or same_family and (before.same_family.require_distinct_model_origin
                              or after.same_family.require_distinct_model_origin)):
        # The selection records the caller family, not a live ancestor or effective peer.
        return {"classification": "unknown", "reason": "requires_live_delegation_context"}
    else:
        category = "unchanged_allowed"
    return {"classification": category, "before": old, "after": new, "changed": old != new}


def project_impact(snapshot, db, candidate, description, limit):
    snapshot = admission_view(snapshot, db)
    before = snapshot.document
    after = (replace(before, deny=(*before.deny, candidate)) if isinstance(candidate, Combination)
             else restrict(candidate, snapshot.overrides, catalog_path=snapshot.catalog_path))
    rows = db.execute("""
        SELECT operation_id,provider,kind,accepted_us,
               json_extract(selection,'$.caller_family') AS caller_family,
               json_extract(selection,'$.settings.capability.task_tier') AS task_tier,
               json_extract(selection,'$.settings.capability.estimated_context_tokens') AS estimated_context_tokens,
               json_type(selection,'$.route_id') AS route_type,
               json_extract(selection,'$.route_id') AS route_id,
               json_extract(selection,'$.policy_revision') AS revision,
               CASE WHEN json_type(selection,'$.settings.resolved')='object'
                    THEN json_extract(selection,'$.settings.resolved') END AS resolved,
               CASE WHEN json_type(selection,'$.settings.sources')='object'
                    THEN json_extract(selection,'$.settings.sources') END AS sources
        FROM operation ORDER BY accepted_us DESC,id DESC LIMIT ?
    """, (limit + 1,)).fetchall()
    counts = dict.fromkeys(CATEGORIES, 0)
    unresolved = dict.fromkeys(_FIELDS, 0)
    samples = []
    for row in rows[:limit]:
        sample = {key: row[key] for key in ("operation_id", "provider", "kind", "accepted_us")}
        sample.update(_compare(before, after, row["provider"], _inputs(row, snapshot),
                               catalog_path=snapshot.catalog_path, same_family=row["provider"] == row["caller_family"],
                               intent={k: row[k] for k in ("task_tier", "estimated_context_tokens") if row[k] is not None}))
        counts[sample["classification"]] += 1
        if sample["classification"] == "newly_unresolved":
            for field in sample["after"]["missing_fields"]:
                unresolved[field] += 1
        samples.append(sample)
    bindings = [None, *sorted(before.routes.keys() | after.routes.keys())]
    defaults = [
        {"provider": provider, "route_id": route,
         **_compare(before, after, provider, {"binding": RouteBinding(route_id=route)},
                    catalog_path=snapshot.catalog_path)}
        for route in bindings for provider in PROVIDERS
    ]
    return {
        "revision": snapshot.revision, "candidate": description, "scope": SCOPE,
        "active_overrides": list(snapshot.overrides),
        "capabilities": {"before": before.capabilities.report(), "after": after.capabilities.report(),
                         "changed": before.capabilities != after.capabilities},
        "same_family": {"before": same_family_fields(before), "after": same_family_fields(after),
                        "changed": before.same_family != after.same_family},
        "sample": {"limit": limit, "count": len(samples), "truncated": len(rows) > limit,
                   "oldest_us": samples[-1]["accepted_us"] if samples else None,
                   "newest_us": samples[0]["accepted_us"] if samples else None},
        "counts": counts, "newly_unresolved_by_field": unresolved, "defaults": defaults, "operations": samples,
    }


def _text(report):
    sample = report["sample"]
    yield f"Policy {report['revision']}  candidate {json.dumps(report['candidate'])}"
    yield report["scope"]
    yield "Capabilities " + json.dumps(report["capabilities"], ensure_ascii=False)
    for rule in report["active_overrides"]:
        yield rule_text(rule)
    yield (f"Latest {sample['count']} accepted operations (limit {sample['limit']}, "
           f"truncated={sample['truncated']}, UTC us {sample['oldest_us']}..{sample['newest_us']})")
    yield "  ".join(f"{k}={v}" for k, v in report["counts"].items())
    if report["counts"]["newly_unresolved"]:
        yield "Missing fields in newly unresolved operations (may overlap)  " + "  ".join(
            f"{k}={v}" for k, v in report["newly_unresolved_by_field"].items())
    for row in report["defaults"]:
        yield (f"Default {row['provider']} route={row['route_id'] or '-'}  {row['classification']}  "
               f"{json.dumps(row['before'])} -> {json.dumps(row['after'])}")
    for row in report["operations"]:
        if row.get("changed", True):
            detail = row.get("after", {})
            reason = detail.get("status", row.get("reason", ""))
            missing = ", ".join(detail.get("missing_fields", []))
            yield f"{row['operation_id']} {row['provider']} {row['classification']} {reason} {missing}".rstrip()


def run(args):
    if not 1 <= args.limit <= 1000:
        raise InvalidPolicy("--limit must be between 1 and 1000.")
    candidate, description = _candidate(args)
    report = inspect_policy_state(
        args.state_dir, lambda snapshot, db: project_impact(snapshot, db, candidate, description, args.limit),
    )
    print(json.dumps(report, separators=(",", ":"), ensure_ascii=False) if args.json else "\n".join(_text(report)))
    return 0
