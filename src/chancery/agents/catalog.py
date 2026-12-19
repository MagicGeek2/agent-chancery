"""Native observations belong to one service connection and one executable route."""

from dataclasses import dataclass, field, replace
from threading import Lock
from typing import Literal

from chancery.common import ToolError, utc_now
from chancery.policy.selection import resolve_selection
from . import _cutoff, _expired
from .models import (
    canonical_model_id, is_wire_model_id, model_metadata, models_match, native_model_matches,
)
from .quota import QuotaSnapshot
from .routes import program_file_identity


@dataclass(frozen=True)
class ModelCombination:
    model: str
    effort: str | None = None
    combination_id: str | None = None
    usable: bool | None = None

    def dispatch_arguments(self, provider):
        arguments = {"provider": provider, "model": self.model}
        if self.effort is not None:
            arguments["reasoning_effort"] = self.effort
        return arguments


@dataclass(frozen=True)
class NativeObservation:
    observed_at: str
    auth: Literal["unknown", "authenticated", "auth_required"] = "unknown"
    combinations: tuple[ModelCombination, ...] = ()
    default_model: str | None = None
    default_effort: str | None = None
    complete_effort_menus: frozenset[str] = frozenset()
    default_service_tier: str | None = None
    catalog_source: str | None = None
    catalog_status: Literal["observed", "unverified", "unsupported"] = "observed"
    catalog_reason: str | None = None
    model_names: tuple[tuple[str, str | None], ...] = ()
    # Private provenance for matching persisted execution to the menu's program.
    program: tuple[str, str, str | None] | None = None
    auth_observed_at: str | None = None
    quota_hint: dict | None = None
    quota_snapshot: QuotaSnapshot | None = None
    quota_reason: str | None = None
    catalog_timing: dict | None = None
    catalog_error_stage: str | None = None
    last_refresh_error: dict | None = None
    accepts_unlisted_models: bool = False

    @property
    def program_identity(self):
        return self.program[2] if self.program is not None else None

    @property
    def auth_stamp(self):
        return self.auth_observed_at or self.observed_at

    def model_id(self, identifier, provider=None):
        if identifier is None or provider == "grok":
            return identifier
        listed = tuple(dict.fromkeys(
            (*(model for model, _ in self.model_names), *(item.model for item in self.combinations))
        ))
        if identifier in listed:
            return identifier
        if is_wire_model_id(provider, identifier):
            return identifier
        matches = native_model_matches(provider, identifier, listed)
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            return identifier
        if model_metadata(identifier, provider) is not None:
            return identifier
        matches = {model for model, name in self.model_names if name == identifier}
        return next(iter(matches)) if len(matches) == 1 else identifier

    def alias(self, identifier):
        if identifier is None:
            return None
        matches = [item for item in self.combinations if item.combination_id == identifier]
        if len(matches) == 1 and matches[0].effort is not None:
            return matches[0]
        return None

    def listed_model(self, model, provider=None):
        """The menu's own ID for a model named by its listed, canonical or wire ID.

        An exact menu entry wins. Otherwise the single entry with the same
        canonical ID is used, so ``deepseek-flash`` finds the DSH menu's
        ``["deepseek-account","deepseek-flash"]``. Unknown or ambiguous names
        are returned unchanged.
        """
        listed = dict.fromkeys(item.model for item in self.combinations)
        if provider == "grok" or model is None or model in listed:
            return model
        matches = (native_model_matches(provider, model, listed) if provider is not None
                   else [item for item in listed if models_match(model, item, glob=False)])
        if len(matches) == 1:
            return matches[0]
        if provider is not None and not matches and is_wire_model_id(provider, model):
            canonical = canonical_model_id(model, provider)
            reverse = ([item for item in listed
                        if not is_wire_model_id(provider, item)
                        and canonical_model_id(item, provider) == canonical]
                       if canonical is not None else [])
            if len(reverse) == 1:
                return reverse[0]
        return model

    def efforts(self, model, provider=None):
        model = self.listed_model(model, provider)
        if model not in self.complete_effort_menus:
            return None
        return tuple(dict.fromkeys(
            item.effort for item in self.combinations if item.model == model and item.effort is not None
        ))

    def rejected(self, model, effort, provider=None):
        if provider == "grok" and model is not None:
            listed = {key for key, _ in self.model_names} | {item.model for item in self.combinations}
            if listed and model not in listed and (self.accepts_unlisted_models is not True
                                                   or any(name == model for _, name in self.model_names)):
                return True
        model = self.listed_model(model, provider)
        return any(item.model == model and item.effort == effort and item.usable is False
                   for item in self.combinations)


def with_newer_auth(native, probe):
    """Use a conclusive, newer auth result for the same executable."""
    if native is None:
        return probe
    if (probe is not None and native.program_identity and native.program == probe.program
            and probe.auth != "unknown" and (native.auth == "unknown" or probe.auth_stamp > native.auth_stamp)):
        return replace(native, auth=probe.auth, auth_observed_at=probe.auth_stamp)
    return native


class AgentObservations:
    def __init__(self):
        self._routes = {}
        self._lock = Lock()
        self.agy_auth_lookup = None

    def record(self, provider, native_binding, observation, *, launch_identity=None):
        """Record evidence with the actual launch's route reference, never its environment."""
        if native_binding is None:
            return
        key = (provider, native_binding["entry_id"], native_binding["path"])
        if not launch_identity or program_file_identity(native_binding["path"]) != launch_identity:
            return
        observation = replace(observation, program=(native_binding["path"], "acp", launch_identity))
        with self._lock:
            previous = self._routes.get(key)
            if previous is not None and previous[0] == launch_identity:
                prior = previous[1]
                latest = (prior.last_refresh_error or {}).get("observed_at") or prior.observed_at
                if observation.observed_at <= latest:
                    return
                if provider == "grok" and observation.auth == "unknown" and prior.auth == "auth_required":
                    observation = with_newer_auth(observation, prior)
                if (provider == "grok" and observation.catalog_status != "observed"
                        and prior.catalog_status == "observed" and prior.combinations):
                    # Keep the menu's original age and bind new auth evidence independently.
                    prior = with_newer_auth(prior, observation)
                    observation = replace(prior, last_refresh_error={
                        "reason": observation.catalog_reason, "stage": observation.catalog_error_stage,
                        "observed_at": observation.observed_at,
                    })
            self._routes[key] = (launch_identity, observation)

    def record_unsupported_combination(self, program, model, effort):
        """Scope a structured endpoint refusal to its verified program and option pair."""
        if not program or not model or not effort:
            return
        key = ("agy", program["entry_id"], program["path"])
        with self._lock:
            entry = self._routes.get(key)
            if not entry or entry[0] != program["identity"]:
                return
            launch, menu = entry
            choices = tuple(replace(item, usable=False) if (item.model, item.effort) == (model, effort) else item
                            for item in menu.combinations)
            self._routes[key] = launch, replace(menu, combinations=choices)

    def record_acp_menu(self, route, program, adapter):
        """Publish a negotiated menu only for this connection's original executable."""
        if (route.entry_id, route.path) != (program["entry_id"], program["path"]):
            return
        previous = self.get(route)
        if route.family == "agy":
            defaults, current, menu, complete = adapter.agy_catalog()
            combinations = {(item.model, item.effort): item for item in previous.combinations} if previous else {}
            known = set(previous.complete_effort_menus) if previous else set()
            if menu:
                offered = {(model, effort) for model, effort, _ in menu}
                combinations = {key: item for key, item in combinations.items()
                                if key[0] != current or key in offered}
                for model, effort, native_id in menu:
                    prior = combinations.get((model, effort))
                    combinations[model, effort] = ModelCombination(model, effort, native_id, prior.usable if prior else None)
            if current:
                known.discard(current)
                if complete:
                    known.add(current)
            observation = NativeObservation(
                utc_now(), auth="authenticated", combinations=tuple(combinations.values()),
                default_model=defaults[0], default_effort=defaults[1],
                complete_effort_menus=frozenset(known), catalog_source="acp.configOptions",
            )
        else:
            current, names, efforts = adapter.session_model_menu()
            if not names:
                return
            models = tuple(dict.fromkeys(model for model, _ in names))
            known = set(previous.complete_effort_menus).intersection(models) if previous else set()
            known.discard(current)
            choices = [item for item in previous.combinations if item.model in known] if previous else []
            if current in models and efforts:
                known.add(current)
                choices.extend(ModelCombination(current, effort) for effort in efforts)
            choices.extend(ModelCombination(model) for model in models if model not in known)
            observation = NativeObservation(
                utc_now(), combinations=tuple(choices), complete_effort_menus=frozenset(known),
                catalog_source="acp.configOptions", model_names=names,
                accepts_unlisted_models=route.family == "grok" and adapter.accepts_unlisted_models,
                auth="authenticated" if route.family == "grok" else "unknown",
            )
        self.record(route.family, program, observation, launch_identity=program["identity"])

    def get(self, route, *, include_stale=False):
        with self._lock:
            entry = self._routes.get((route.family, route.entry_id, route.path))
        native = None
        if entry is not None and entry[0] == program_file_identity(route.path):
            native = entry[1]
        if route.family == "agy" and self.agy_auth_lookup is not None:
            probe = self.agy_auth_lookup(route)
            if native is not None and observation_stale(native) and probe is not None:
                return probe
            native = with_newer_auth(native, probe)
        if native is not None and (include_stale or not observation_stale(native)):
            return native
        return None


def observation_stale(observation):
    return _expired(observation.observed_at, _cutoff())


def catalog_read(provider):
    return {"tool": "info", "arguments": {"section": "agents", "provider": provider}}


def configuration_repair(provider, missing_fields):
    repair = {"read": catalog_read(provider)}
    if missing_fields == ["service_tier"]:
        repair["policy"] = {"tool": "info", "arguments": {"section": "policy", "provider": provider}}
    return repair


def _unselectable(reason, program_reason, **details):
    return {"availability": "unavailable", "reason": reason, "selectable": False,
            **({"program_reason": program_reason} if program_reason and program_reason != reason else {}),
            **details}


@dataclass
class RouteEffectiveness:
    complete: bool = True
    program: tuple[str, str, str | None] | None = None
    latest: dict | None = None
    verified: dict = field(default_factory=dict)
    tier_pending: dict = field(default_factory=dict)

    def observe(self, business, actual, partial_tiers):
        if self.latest is None or business["observed_at"] > self.latest["observed_at"]:
            self.latest = business
        model = actual.get("model")
        effort = actual.get("reasoning_effort")
        if model is None or effort is None:
            return
        pair = model["value"], effort["value"]
        use = {"business_outcome": business, "configuration_evidence": {
            name: {key: fact[key] for key in ("value", "source", "level", "observed_at")}
            for name, fact in actual.items()
        }}
        self._latest(self.verified, (*pair, None), use)
        if tier := actual.get("service_tier"):
            self._latest(self.verified, (*pair, tier["value"]), use)
        elif len(partial_tiers) <= 1:
            self._latest(self.tier_pending, (*pair, next(iter(partial_tiers), None)), use)

    @staticmethod
    def _latest(index, key, evidence):
        previous = index.get(key)
        if (previous is None or evidence["business_outcome"]["observed_at"]
                > previous["business_outcome"]["observed_at"]):
            index[key] = evidence

    def combination(self, model, effort, tier):
        key = model, effort, tier
        if evidence := self.verified.get(key):
            return {"availability": "available", **evidence}
        if tier is not None:
            missing = (self.tier_pending.get(key), self.tier_pending.get((model, effort, None)))
            if evidence := max((entry for entry in missing if entry),
                               key=lambda entry: entry["business_outcome"]["observed_at"], default=None):
                return {"availability": "unverified", "reason": "service_tier_unverified", **evidence}
        return None


def _combination_fields(combination, provider, *, policy, binding, observation, unavailable, program_reason, stale,
                        effectiveness):
    if unavailable is not None:
        return _unselectable(unavailable, program_reason)
    try:
        selection = resolve_selection(policy, provider, binding=binding, model=combination.model,
                                      reasoning_effort=combination.effort, observation=None if stale else observation)
    except ToolError as exc:
        details = exc.details
        missing = details.get("missing_fields")
        return _unselectable(
            details.get("reason", exc.code), program_reason,
            **({"missing_fields": missing, "selected": details["selected"],
                "repair": configuration_repair(provider, missing)} if missing else {}),
        )
    if program_reason is not None:
        return _unselectable(program_reason, program_reason)
    fields = {"selectable": True}
    resolved = selection["settings"]["resolved"]
    tier = resolved.get("service_tier")
    if tier is not None:
        fields["service_tier"] = tier
    if stale:
        return {**fields, "availability": "stale", "reason": "native_observation_expired"}
    if effectiveness is not None:
        if observed := effectiveness.combination(resolved.get("model"), resolved.get("reasoning_effort"), tier):
            return {**fields, **observed}
    elif provider != "codex" and observation.program_identity and combination.usable is True:
        return {**fields, "availability": "available"}
    if not observation.program_identity or effectiveness is None or not effectiveness.complete:
        return {**fields, "availability": "unverified", "reason": "success_scope_unknown",
                "business_outcome": {"state": "unknown"}}
    if combination.effort is None and observation.efforts(combination.model, provider) is None:
        return {**fields, "availability": "unverified", "reason": "native_effort_menu_not_observed"}
    reason = "no_success_for_combination" if effectiveness and effectiveness.latest else "no_success_on_this_route"
    return {**fields, "availability": "unverified", "reason": reason}


def _catalog_readback(provider, reason):
    if provider == "codex" and reason == "native_catalog_not_requested":
        return catalog_read(provider)
    if provider == "codex":
        return "Check the app-server on this registration, then read info(section=\"agents\", provider=\"codex\")."
    return "Check the native model menu on this route, or read this catalog after Chancery negotiates a session."


def _declared_efforts(provider, policy):
    """(model selector or None, effort) pairs named by the allowlist and the capability tiers."""
    for rule in getattr(policy, "allow", None) or ():
        if rule.provider == provider and rule.effort is not None:
            yield rule.model, rule.effort
    tiers = getattr(getattr(policy, "capabilities", None), "tiers", None) or {}
    for tier in tiers.values():
        for spec in tier.qualified:
            if spec.effort is not None:
                yield spec.model, spec.effort


def _policy_declared(provider, observation, policy):
    """Policy-declared efforts for listed models whose native effort menu was not observed.

    The model must be on this route's menu. A rule's own spelling (canonical or
    wire) is kept for dispatch so the same rule admits it; a provider-wide rule
    uses the menu's ID. Combinations the menu already lists are not repeated.
    """
    listed = tuple(dict.fromkeys(item.model for item in observation.combinations))
    open_models = [model for model in listed if observation.efforts(model, provider) is None]
    seen = {(item.model, item.effort) for item in observation.combinations}
    for selector, effort in _declared_efforts(provider, policy):
        candidates = (list(open_models) if selector is None else
                      [native for native in open_models
                       if models_match(selector, native, provider, glob=False)])
        for native in candidates:
            item_model = selector if selector is not None else native
            # The published dispatch must resolve to exactly one native option.
            # A canonical ID shared by multiple accounts is ambiguous and must
            # not be bound to the first account.
            dispatch = native_model_matches(provider, item_model, listed)
            if len(dispatch) != 1:
                continue
            target = dispatch[0]
            if target not in open_models:
                continue
            key = target, effort
            if key in seen:
                continue
            seen.add(key)
            yield ModelCombination(item_model, effort), target


def public_catalog(provider, observation, *, policy, binding, unavailable=None, program_reason=None,
                   include_combinations=True, effectiveness=None):
    blocked = unavailable or program_reason
    stale = observation is not None and observation_stale(observation)
    if (effectiveness is not None and observation is not None and observation.program is not None
            and effectiveness.program != observation.program):
        effectiveness = RouteEffectiveness(complete=False)
    evidence = {}
    if observation is not None:
        observed_reason = ("auth_required" if observation.auth == "auth_required" else observation.catalog_reason)
        native = {"observed_at": observation.observed_at, "source": observation.catalog_source,
                  "status": observation.catalog_status, "stale": stale}
        if provider == "grok":
            native["accepts_unlisted_models"] = observation.accepts_unlisted_models
        if observed_reason:
            native["reason"] = observed_reason
        if observation.catalog_timing is not None:
            native["timing"] = observation.catalog_timing
        if observation.catalog_error_stage is not None:
            native["error_stage"] = observation.catalog_error_stage
        if observation.last_refresh_error is not None:
            native.update(stale=True, last_refresh_error=observation.last_refresh_error)
        evidence = {"observation": native, "observed_at": native["observed_at"], "source": native["source"],
                    "auth": "unknown" if stale else observation.auth}
        for field in ("timing", "error_stage", "last_refresh_error"):
            if field in native:
                evidence[field] = native[field]
        if observation.last_refresh_error is not None:
            evidence["stale"] = True
        if observation.auth_observed_at is not None:
            evidence["auth_observed_at"] = observation.auth_observed_at
    if effectiveness is not None and effectiveness.latest:
        evidence["business_outcome"] = effectiveness.latest
    if observation is None or not observation.combinations or observation.catalog_status != "observed":
        status = "unavailable" if blocked else "unverified"
        reason = blocked or ("native_catalog_not_requested" if provider == "codex" else "native_catalog_requires_session")
        if observation is not None and not blocked:
            if stale:
                status = "stale"
            elif observation.catalog_status != "observed":
                status = observation.catalog_status
            reason = observed_reason or "native_catalog_empty"
        return {**evidence, "status": status, "reason": reason, "next_step": _catalog_readback(provider, reason)}
    rows = []
    for item in observation.combinations if include_combinations else ():
        parameters = item.dispatch_arguments(provider)
        availability = _combination_fields(item, provider, policy=policy, binding=binding, observation=observation,
                                           unavailable=unavailable, program_reason=program_reason, stale=stale,
                                           effectiveness=effectiveness)
        row = {"model": item.model, "effort": item.effort, "dispatch": parameters, **availability}
        if provider == "agy" and not stale and item.combination_id is not None and observation.alias(item.combination_id) == item:
            row["combination_dispatch"] = {"provider": provider, "model": item.combination_id}
        rows.append(row)
    for item, native_model in (_policy_declared(provider, observation, policy)
                               if include_combinations and not blocked else ()):
        availability = _combination_fields(item, provider, policy=policy, binding=binding, observation=observation,
                                           unavailable=None, program_reason=None, stale=stale,
                                           effectiveness=effectiveness)
        if not availability["selectable"]:
            continue
        if availability.get("availability") not in ("available", "stale"):
            availability.update(availability="unverified", reason="native_effort_menu_not_observed")
        row = {"model": item.model, "effort": item.effort, "dispatch": item.dispatch_arguments(provider),
               **availability, "effort_source": "policy_declared"}
        if native_model != item.model:
            row["native_model"] = native_model
        rows.append(row)
    return {**evidence, "status": "stale" if stale else "observed", "combinations": rows,
            **({"reason": blocked} if blocked else {})}
