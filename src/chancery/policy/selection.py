"""Resolve the permission and model settings for one new operation."""

from dataclasses import dataclass

from chancery.agents.models import is_wire_model_id, models_match
from chancery.codex_permissions import permission_refusal
from chancery.common import ToolError
from chancery.state.types import AdmissionSelection, SettingsPlan
from .combinations import RULE_FIELDS
from .config import ModelDefaults, legacy_route_permissions


@dataclass(frozen=True)
class RouteBinding:
    route_id: str | None = None
    codex_pairs: tuple[str, ...] | None = None
    kimi_mode: str | None = None
    dsh_policy: str | None = None

    @classmethod
    def from_settings(cls, settings):
        pairs = settings.get("codex_allow_permission")
        return cls(
            settings.get("route_id"), tuple(pairs) if pairs is not None else None,
            settings.get("kimi_permission_mode"), settings.get("dsh_permission_policy"),
        )

    def restriction(self, provider):
        configured = {
            "codex": self.codex_pairs is not None,
            "kimi": self.kimi_mode is not None,
            "dsh": self.dsh_policy is not None,
        }
        if configured.get(provider):
            return legacy_route_permissions(
                codex_pairs=self.codex_pairs or (), kimi_mode=self.kimi_mode, dsh_policy=self.dsh_policy,
            )[provider]
        return None


def _routed_permissions(policy, route_id, provider):
    if route_id in policy.routes:
        return policy.routes[route_id].get(provider)
    if policy.routes:
        raise ToolError("policy_route_required", "Bind this registration to its saved policy route with --route-id.",
                        provider=provider, reason="unknown_policy_route" if route_id else "missing_policy_route")
    return None


def allowed_permissions(policy, provider, binding, *, original_route_id=None, operation_route_id=None):
    allowed = policy.permissions[provider].allowed
    route = _routed_permissions(policy, binding.route_id, provider)
    routes = [route]
    for saved_id in dict.fromkeys((original_route_id, operation_route_id)):
        if saved_id is not None and saved_id != binding.route_id:
            routes.append(_routed_permissions(policy, saved_id, provider))
    restriction = binding.restriction(provider)
    for bound in routes:
        if bound is not None:
            allowed = tuple(value for value in allowed if value in bound.allowed)
    if restriction is not None:
        allowed = tuple(value for value in allowed if value in restriction["allowed"])
    fallback = route.default if route else restriction["default"] if restriction else None
    return allowed, fallback


def permission_default(rule, allowed, fallback):
    if rule.default in allowed:
        return rule.default
    return fallback if fallback in allowed else None


def permission_fields(provider, value):
    if provider == "codex":
        sandbox, approval = value.split("/", 1)
        return {"permissions.sandbox": sandbox, "permissions.approval_policy": approval}
    return {"permissions.mode": value}


def resolve_permissions(policy, provider, binding, request=None, previous=None, original_route_id=None, *,
                        operation_route_id=None):
    allowed, fallback = allowed_permissions(policy, provider, binding, original_route_id=original_route_id,
                                            operation_route_id=operation_route_id)
    if previous is not None:
        choice, source = previous, "prior_confirmed"
    elif request:
        choice = (f"{request.get('sandbox', 'native')}/{request.get('approval_policy', 'native')}"
                  if provider == "codex" else request["mode"])
        source = "explicit"
    else:
        choice, source = policy.permissions[provider].default, "policy_default"
        if choice not in allowed and fallback is not None:
            choice, source = fallback, "route_default"
    if choice not in allowed:
        restriction = binding.restriction(provider) if not allowed else None
        default = permission_default(policy.permissions[provider], allowed, fallback)
        if restriction is not None and set(policy.permissions[provider].allowed).isdisjoint(restriction["allowed"]):
            raise permission_refusal(
                provider, choice, allowed, default, reason="legacy_permission_not_approved",
                message="The legacy permission flag restricts this connection to values the current policy has not approved.",
            )
        raise permission_refusal(provider, choice, allowed, default, saved=previous is not None)
    return permission_fields(provider, choice), source


_PLAN_FIELDS = {"model": "model", "effort": "reasoning_effort", "service_tier": "service_tier"}


def _could_match(rule, values, provider=None):
    return rule.could_match(provider=provider, **values)


def check_provider_delegation(policy, provider):
    """Reject a provider-wide block before any native setup for a new selection."""
    if any(rule.matches(provider, None, None) for rule in policy.deny):
        raise ToolError("delegation_denied", "The provider is explicitly denied by policy.",
                        provider=provider, reason="denied_by_policy")
    if policy.allow is not None and not any(rule.provider == provider for rule in policy.allow):
        raise ToolError("delegation_not_allowed", "The provider is outside the policy allowlist.",
                        provider=provider, reason="not_in_allowlist")


def check_provider_route(policy, provider, binding):
    """Check whether the registration permits any execution for this provider."""
    check_provider_delegation(policy, provider)
    allowed, _ = allowed_permissions(policy, provider, binding)
    if not allowed:
        resolve_permissions(policy, provider, binding)


def execution_disabled(policy, provider):
    """A zero ceiling blocks admission regardless of live occupancy or caller identity."""
    pool = policy.concurrency.providers.get(provider) if policy.concurrency is not None else None
    return policy.max_active == 0 or pool is not None and pool.max_active == 0


def check_delegation(policy, provider, model, effort, service_tier=None):
    values = dict(zip(RULE_FIELDS, (model, effort, service_tier)))
    allowed = tuple(rule for rule in policy.allow or () if rule.provider == provider)
    denied = tuple(rule for rule in policy.deny if rule.provider == provider)
    if any(rule.matches(provider, model, effort, service_tier) for rule in denied):
        raise ToolError("delegation_denied", "This model combination is explicitly denied by policy.",
                        provider=provider, reason="denied_by_policy")
    if policy.allow is not None and not any(_could_match(rule, values, provider) for rule in allowed):
        raise ToolError("delegation_not_allowed", "This model combination is outside the policy allowlist.",
                        provider=provider, reason="not_in_allowlist")
    missing = [_PLAN_FIELDS[field] for field, value in values.items()
               if value is None and any(getattr(rule, field) is not None for rule in (*allowed, *denied))]
    if model is None and "model" not in missing and any(getattr(rule, "model_origin", None) for rule in denied):
        missing.insert(0, "model")
    if missing:
        raise ToolError("delegation_unresolved", "The policy requires values that could not be resolved before admission.",
                        provider=provider, reason="model_configuration_unknown", missing_fields=missing,
                        selected={_PLAN_FIELDS[field]: value for field, value in values.items() if value is not None})


def check_saved_selection(policy, provider, binding, settings, permission, *, origin_route_id=None,
                          operation_route_id=None, check_selection=True):
    """Keep the operation's selected values and both saved route restrictions."""
    resolve_permissions(policy, provider, binding, previous=permission, original_route_id=origin_route_id,
                        operation_route_id=operation_route_id if permission is not None else None)
    if permission is None and operation_route_id != origin_route_id:
        # Legacy records may only prove what each saved route would default to.
        resolve_permissions(policy, provider, binding, original_route_id=operation_route_id)
    if check_selection:
        check_delegation(policy, provider, settings.get("model"), settings.get("reasoning_effort"),
                         settings.get("service_tier"))
    else:
        check_provider_delegation(policy, provider)


def _select_field(field, requested, confirmed, default, native, plan):
    evidence = confirmed.get(field) or {}
    prior = evidence.get("value") if evidence.get("level") != "unknown" else None
    if requested is not None:
        value, source = requested, "explicit"
        plan["explicit"][field] = requested
    elif prior is not None:
        value, source = prior, "prior_confirmed"
        plan["inherited"][field] = prior
    elif default is not None:
        value, source = default, "policy_default"
    else:
        value, source = native, "native_default"
    if value is not None:
        plan["resolved"][field] = value
    plan["sources"][field] = source
    return value


def _policy_tier(policy, model, effort):
    # A compatible wildcard or multiple tiers do not select a native setting.
    tiers = {rule.service_tier for rule in policy.allow or ()
             if rule.provider == "codex"
             and _could_match(rule, {"model": model, "effort": effort}, "codex")}
    return next(iter(tiers)) if len(tiers) == 1 else None


def resolve_selection(
    policy, provider, *, binding=RouteBinding(), permission_request=None, saved_permission=None,
    original_route_id=None, model=None, reasoning_effort=None, confirmed=None,
    observation=None, progress_interval_seconds=None, followup=False,
) -> AdmissionSelection:
    """Plan a new admission without writing state or contacting the provider.

    An agy alias is resolved only from the bound catalog. The native adapter
    must treat the resolved model as an exact family, without another alias
    lookup that could change the fields checked against policy.
    """
    plan: SettingsPlan = {"explicit": {}, "inherited": {}, "resolved": {}, "sources": {}}
    permissions, source = resolve_permissions(policy, provider, binding, permission_request, saved_permission, original_route_id)
    plan["resolved"].update(permissions)
    plan["sources"].update(dict.fromkeys(permissions, source))
    if source == "explicit":
        plan["explicit"].update({f"permissions.{name}": value for name, value in permission_request.items()})
        for field in permissions.keys() - plan["explicit"].keys():
            plan["sources"][field] = "native_default"
    elif saved_permission is not None:
        plan["inherited"].update(permissions)

    default = policy.defaults.get(provider, ModelDefaults())
    confirmed = confirmed or {}
    native_model = observation.default_model if observation is not None else None
    selected_model = _select_field("model", model, confirmed, default.model, native_model, plan)
    if provider == "dsh" and selected_model is not None:
        canonical = observation.model_id(selected_model, provider) if observation is not None else selected_model
        if canonical != selected_model:
            plan["resolved"]["model"] = selected_model = canonical
        elif selected_model == model and all(
            rule.model is None for rule in (*(policy.allow or ()), *policy.deny) if rule.provider == provider
        ):
            # A v0.2.5 display name can be resolved at session negotiation only
            # when changing its spelling cannot bypass any admitted model rule.
            plan["normalize_native_model_name"] = True
    native_effort = None
    if observation is not None:
        if selected_model == native_model:
            native_effort = observation.default_effort
        elif not (is_wire_model_id(provider, selected_model)
                  and is_wire_model_id(provider, native_model)):
            if models_match(selected_model, native_model, provider, glob=False) and (
                    is_wire_model_id(provider, selected_model)
                    or observation.listed_model(selected_model, provider) == native_model):
                native_effort = observation.default_effort
    alias = observation.alias(selected_model) if observation is not None and provider == "agy" else None
    if alias is not None:
        if reasoning_effort is not None and reasoning_effort != alias.effort:
            raise ToolError("model_combination_unavailable", "The agy combination ID selects a different effort.",
                            provider=provider, reason="conflicting_combination_effort",
                            available_efforts=[alias.effort])
        plan["resolved"]["model"] = selected_model = alias.model
        if reasoning_effort is not None:
            plan["explicit"]["reasoning_effort"] = reasoning_effort
        selected_effort = alias.effort
        plan["resolved"]["reasoning_effort"] = selected_effort
        plan["sources"]["reasoning_effort"] = "explicit" if reasoning_effort is not None else plan["sources"]["model"]
    else:
        selected_effort = _select_field("reasoning_effort", reasoning_effort, confirmed, default.effort, native_effort, plan)
    tier = None
    if provider == "codex":
        native_tier = observation.default_service_tier if observation is not None else None
        tier = _select_field("service_tier", None, confirmed, _policy_tier(policy, selected_model, selected_effort),
                             native_tier, plan)
    check_delegation(policy, provider, selected_model, selected_effort, tier)
    if observation is not None:
        efforts = observation.efforts(selected_model, provider)
        if selected_effort is not None and efforts is not None and selected_effort not in efforts:
            raise ToolError("model_combination_unavailable", "This model does not offer the selected effort.",
                            provider=provider, reason="unsupported_effort", available_efforts=list(efforts))
        if observation.rejected(selected_model, selected_effort, provider):
            raise ToolError("model_combination_unavailable", "The bound native route rejected this combination.",
                            provider=provider, reason="native_model_unavailable",
                            **({"available_efforts": list(efforts)} if efforts is not None else
                               {"available_efforts_reason": "native_effort_menu_not_observed_for_model"}))
    if progress_interval_seconds is None and not followup:
        progress_interval_seconds = policy.progress_interval_seconds
    return {"settings": plan, "progress_interval_seconds": progress_interval_seconds}
