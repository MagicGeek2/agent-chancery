"""Native observations belong to one service connection and one executable route."""

from dataclasses import dataclass
from threading import Lock
from typing import Literal

from chancery.common import ToolError
from chancery.policy.selection import resolve_selection
from . import _cutoff, _expired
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

    def model_id(self, identifier):
        if identifier is None or any(model == identifier for model, _ in self.model_names):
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

    def efforts(self, model):
        if model not in self.complete_effort_menus:
            return None
        return tuple(dict.fromkeys(
            item.effort for item in self.combinations if item.model == model and item.effort is not None
        ))

    def rejected(self, model, effort):
        return any(item.model == model and item.effort == effort and item.usable is False
                   for item in self.combinations)


class AgentObservations:
    def __init__(self):
        self._routes = {}
        self._lock = Lock()

    def record(self, provider, native_binding, observation, *, launch_identity=None):
        """Record evidence with the actual launch's route reference, never its environment."""
        if native_binding is None:
            return
        key = (provider, native_binding["entry_id"], native_binding["path"])
        identity = program_file_identity(native_binding["path"])
        if identity is None or launch_identity is not None and identity != launch_identity:
            return
        with self._lock:
            previous = self._routes.get(key)
            if previous is None or observation.observed_at >= previous[1].observed_at:
                self._routes[key] = (identity, observation)

    def get(self, route, *, include_stale=False):
        with self._lock:
            entry = self._routes.get((route.family, route.entry_id, route.path))
        if entry is not None and entry[0] == program_file_identity(route.path):
            observation = entry[1]
            if include_stale or not observation_stale(observation):
                return observation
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


def _combination_fields(combination, provider, *, policy, binding, observation, unavailable, program_reason, stale):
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
    if tier := selection["settings"]["resolved"].get("service_tier"):
        fields["service_tier"] = tier
    if stale:
        return {**fields, "availability": "stale", "reason": "native_observation_expired"}
    if combination.usable is True:
        return {**fields, "availability": "available"}
    if combination.effort is None and observation.efforts(combination.model) is None:
        return {**fields, "availability": "unverified", "reason": "native_effort_menu_not_observed"}
    return {**fields, "availability": "unverified", "reason": "no_success_on_this_route"}


def _catalog_readback(provider, reason):
    if provider == "codex" and reason == "native_catalog_not_requested":
        return catalog_read(provider)
    if provider == "codex":
        return "Check the app-server on this registration, then read info(section=\"agents\", provider=\"codex\")."
    return "Check the native model menu on this route, or read this catalog after Chancery negotiates a session."


def public_catalog(provider, observation, *, policy, binding, unavailable=None, program_reason=None,
                   include_combinations=True):
    blocked = unavailable or program_reason
    stale = observation is not None and observation_stale(observation)
    evidence = {}
    if observation is not None:
        observed_reason = ("auth_required" if observation.auth == "auth_required" else observation.catalog_reason)
        native = {"observed_at": observation.observed_at, "source": observation.catalog_source,
                  "status": observation.catalog_status, "stale": stale}
        if observed_reason:
            native["reason"] = observed_reason
        evidence = {"observation": native, "observed_at": native["observed_at"], "source": native["source"],
                    "auth": "unknown" if stale else observation.auth}
    if observation is None or not observation.combinations:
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
                                           unavailable=unavailable, program_reason=program_reason, stale=stale)
        row = {"model": item.model, "effort": item.effort, "dispatch": parameters, **availability}
        if provider == "agy" and not stale and item.combination_id is not None and observation.alias(item.combination_id) == item:
            row["combination_dispatch"] = {"provider": provider, "model": item.combination_id}
        rows.append(row)
    return {**evidence, "status": "stale" if stale else "observed", "combinations": rows,
            **({"reason": blocked} if blocked else {})}
