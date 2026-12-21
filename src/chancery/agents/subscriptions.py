"""Join declarations to authorized native quota groups without granting access."""

from collections import defaultdict
from datetime import datetime
from decimal import localcontext

from chancery.common import utc_microseconds
from chancery.policy.presentation import subscription_fields
from chancery.usage.pricing import display, display_metadata
from .quota_history import GROUPS, History


def plan_evidence(configured, observed, bucket=None):
    sources = [key for key, value in (("configured", configured), ("observed", observed)) if value]
    state = "unconfirmed"
    if configured and observed:
        if configured == observed:
            state = "confirmed"
        elif configured.startswith(observed + "_"):
            state = "compatible_unconfirmed"
        else:
            state = "conflict"
    return {"configured": configured, "observed": observed, "source": sources, "consistency": state,
            "observed_bucket": bucket}


def binding_conflict(keys, *, configured=None, observed=None, previous=None, owners=()):
    """The same ownership and plan verdict applies to dashboards, reads and transitions."""
    if len(keys) > 1:
        return "ambiguous_binding"
    if observed and ((previous and previous != observed)
                     or plan_evidence(configured, observed)["consistency"] == "conflict"):
        return "plan_conflict"
    if len(owners) > 1:
        return "multiple_pool_owners"
    return None


def alert_bindings(policy, provider, route, observed, *, active_tags=None):
    """Inspect declarations only. Another route can invalidate ownership but never grant access."""
    from .subscription_tags import is_untagged

    result = {}
    active = (active_tags or {}).get(provider)
    quarantined = is_untagged(active)
    for group in GROUPS[provider]:
        candidates = {key: sub for key, sub in policy.subscriptions.items()
                      if sub.provider == provider and (not sub.quota_groups or group in sub.quota_groups)}
        keys = [key for key, sub in candidates.items() if sub.route_id in (None, route)]
        if len(keys) > 1 and active in keys:
            keys = [active]
        sub = candidates[keys[0]] if len(keys) == 1 else None
        scope = sub.account_scope if sub else None
        owners = [key for key, item in candidates.items() if scope and item.account_scope == scope]
        reason = binding_conflict(keys, configured=sub.plan if sub else None, observed=observed, owners=owners)
        if reason is None and quarantined and len(keys) == 1:
            result[group] = None, "quarantined"
        else:
            result[group] = scope, reason
    return result


def _fee(sub, pricing):
    if sub.monthly_fee is None:
        return None
    metadata = display_metadata(pricing)
    native = sub.currency == pricing.display_currency
    if native:
        shown = format(sub.monthly_fee, "f")
    elif sub.currency == "USD":
        shown = display(sub.monthly_fee, metadata)
    else:
        with localcontext() as context:
            context.prec = 28
            shown = format(sub.monthly_fee / pricing.fx.usd_to_cny, "f")
    return {**metadata, "quote_currency": sub.currency, "amount": format(sub.monthly_fee, "f"),
            "currency": sub.currency, "source": "configured", "display_amount": shown,
            "display_basis": "native" if native else "fx_converted",
            "fx": None if native else pricing.public(())["fx"]}


def resources(policy, routes, histories, *, providers=None, active_tags=None):
    """routes contains only authorized (provider, route_id) pairs for this projection."""
    items = {}
    selectors = defaultdict(list)
    pools, conflicts, unbound = {}, [], []
    active_map = active_tags or {}
    for key, sub in policy.subscriptions.items():
        if providers is not None and sub.provider not in providers:
            continue
        items[key] = {**subscription_fields(sub), "id": key, "plan": plan_evidence(sub.plan, None),
                      "monthly_fee": _fee(sub, policy.pricing), "binding_state": "unbound",
                      "permitted_routes": []}
        for provider, route in routes:
            if sub.provider != provider or sub.route_id not in (None, route):
                continue
            items[key]["permitted_routes"].append(route)
            for group in sub.quota_groups or GROUPS.get(provider, ("default",)):
                selectors[provider, route, group].append(key)

    from .subscription_tags import is_untagged

    for (provider, route), report in routes.items():
        evidence = histories.get((provider, route), History())
        if evidence.latest and not evidence.diagnostic:
            observed = report.get("observed_at")
            if (not observed or utc_microseconds(datetime.fromisoformat(observed)) != evidence.latest.us
                    or report.get("quota_scope") == "process_local"):
                evidence = History(diagnostic="snapshot_mismatch")
        generation = evidence.latest.generation if evidence.latest else None
        groups = GROUPS.get(provider, ("default",))
        active = active_map.get(provider)
        quarantined = is_untagged(active)
        for group in groups:
            keys = selectors[provider, route, group]
            if len(keys) > 1 and active in keys:
                keys = [active]
            ref = {"provider": provider, "route_id": route, "quota_group": group}
            if reason := binding_conflict(keys):
                conflicts.append({**ref, "subscription_ids": keys, "reason": reason})
                for key in keys:
                    items[key]["binding_state"] = "conflict"
                continue
            key = keys[0] if keys else None
            if evidence.diagnostic:
                unbound.append({**ref, "reason": evidence.diagnostic})
            elif key is None:
                unbound.append({**ref, "plan": plan_evidence(None, evidence.plan, evidence.bucket)})
            else:
                item = items[key]
                had_conflict = item["binding_state"] == "conflict"
                if not had_conflict:
                    item["binding_state"] = "matched"
                identity = evidence.plan or evidence.last_observed_plan
                specific_conflict = False
                if identity:
                    old = item["plan"]["observed"] or item["plan"].get("last_observed_plan")
                    configured = policy.subscriptions[key].plan
                    if evidence.plan:
                        item["plan"] = plan_evidence(configured, evidence.plan, evidence.bucket)
                    else:
                        item["plan"]["last_observed_plan"] = identity
                    if reason := binding_conflict(keys, configured=configured, observed=identity, previous=old):
                        item["plan"]["consistency"] = "conflict"
                        item["binding_state"] = "conflict"
                        conflicts.append({**ref, "subscription_ids": keys, "reason": reason})
                        specific_conflict = True
                if quarantined and not specific_conflict and not had_conflict:
                    scope_val = policy.subscriptions[key].account_scope
                    same_scope = [k for k, sub in policy.subscriptions.items()
                                  if sub.provider == provider and scope_val and sub.account_scope == scope_val
                                  and (not sub.quota_groups or group in sub.quota_groups)]
                    if len(same_scope) <= 1:
                        item["binding_state"] = "conflict"
                        conflicts.append({**ref, "subscription_ids": keys, "reason": "quarantined"})
            # The native group is the only pool alias evidenced by these providers.
            scope = policy.subscriptions[key].account_scope if key else None
            owner = ("account", scope) if scope else ("subscription", key) if key else ("route", route)
            identity = provider, owner, group
            pool = pools.setdefault(identity, {
                "provider": provider, "account_scope": scope, "pool_alias": group,
                "binding_generation": generation, "quota_group": group, "subscription_ids": [],
                "install_epoch": evidence.latest.epoch if evidence.latest else None,
                "observation_count": len(evidence.samples),
                "route_ids": [], "bindings": [], "observed_at": None, "windows": [], "binding_state": "unbound",
            })
            pool["route_ids"].append(route)
            if key and key not in pool["subscription_ids"]:
                pool["subscription_ids"].append(key)
            if evidence.diagnostic:
                pool["diagnostic"] = evidence.diagnostic
                continue
            epoch = evidence.latest.epoch if evidence.latest else None
            pool["bindings"].append({"route_id": route, "binding_generation": generation, "install_epoch": epoch})
            if report.get("basis") == "native_live" and report.get("observed_at"):
                if not pool["observed_at"] or (datetime.fromisoformat(report["observed_at"])
                                               > datetime.fromisoformat(pool["observed_at"])):
                    pool.update(observed_at=report["observed_at"], freshness=report["freshness"],
                                install_epoch=epoch, binding_generation=generation, observation_count=len(evidence.samples),
                                windows=next((g["windows"] for g in report["groups"] if g["group"] == group), []))
    for pool in pools.values():
        ids = pool["subscription_ids"]
        if reason := binding_conflict((), owners=ids):
            conflicts.append({"provider": pool["provider"], "quota_group": pool["quota_group"],
                              "subscription_ids": ids, "reason": reason})
            for key in ids:
                items[key]["binding_state"] = "conflict"
    for pool in pools.values():
        if pool["bindings"] and pool["subscription_ids"]:
            pool["binding_state"] = items[pool["subscription_ids"][0]]["binding_state"]
    unbound.extend({"subscription_id": key, "provider": sub["provider"]} for key, sub in items.items()
                   if sub["binding_state"] == "unbound")
    return {"subscriptions": list(items.values()), "quota_pools": list(pools.values()),
            "unbound_resources": unbound, "binding_conflicts": conflicts}
