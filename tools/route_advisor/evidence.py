"""Route observations bound to one selection, independent of permission to delegate."""

from dataclasses import dataclass

from chancery.api.identity import CALLER_FAMILIES, CallerIdentity
from chancery.common import ToolError
from chancery.feedback.identifiers import configuration_identifier
from chancery.feedback.issues import safe_identifier
from chancery.policy.combinations import PROVIDERS


LEVELS = ("unknown", "declared", "catalog", "native_confirmed")


@dataclass(frozen=True, slots=True)
class RouteKey:
    provider: str
    route_id: str | None
    model: str | None
    reasoning_effort: str | None = None
    service_tier: str | None = None

    def __post_init__(self):
        if self.provider not in PROVIDERS:
            raise ValueError("Unknown execution harness")
        if self.service_tier is not None and self.provider != "codex":
            raise ValueError("Only Codex supports a service tier")
        for field in ("route_id", "model", "reasoning_effort", "service_tier"):
            value = getattr(self, field)
            if value is not None and (value == "unknown" or configuration_identifier(value, field) != value):
                raise ValueError("Expected a non-sensitive route or selection identifier")

    @classmethod
    def from_record(cls, row):
        """Accept legacy provider-only records without inventing missing dimensions."""
        return cls(row["provider"], *(row.get(field) if row.get(field) != "unknown" else None
                                      for field in ("route_id", "model", "reasoning_effort", "service_tier")))


@dataclass(frozen=True, slots=True)
class Observation:
    """A supplied assertion. The reference is a local, opaque evidence label."""

    key: RouteKey
    level: str
    reference: str
    model_origin: str | None = None
    account_scope: str | None = None

    def __post_init__(self):
        if self.level not in LEVELS[1:] or not safe_identifier(self.reference):
            raise ValueError("A sourced observation needs a level and an opaque reference")
        if self.key.route_id is None or (self.model_origin is not None and self.key.model is None):
            raise ValueError("Bind an observation to a route and any origin claim to a specific model")
        if self.model_origin is None and self.account_scope is None:
            raise ValueError("An observation must state an origin or account scope")
        for value in (self.model_origin, self.account_scope):
            if value is not None and (value == "unknown" or not safe_identifier(value)):
                raise ValueError("Use opaque origin and account labels")


def _fact(value, level):
    return {"value": value, "level": level if value is not None else "unknown"}


def _resolve(observations, field):
    known = [item for item in observations if getattr(item, field) is not None]
    if not known:
        return _fact(None, "unknown")
    strongest = max((item.level for item in known), key=LEVELS.index)
    peers = [item for item in known if item.level == strongest]
    values = {getattr(item, field) for item in peers}
    value = next(iter(values)) if len(values) == 1 else None
    return {**_fact(value, strongest), "references": sorted({item.reference for item in peers}),
            "conflict": len(values) > 1,
            "disagreement": len({getattr(item, field) for item in known}) > 1}


def describe_route(key: RouteKey, observations=(), *, catalog_selection=False):
    """Keep origin, account and selection evidence distinct, even on the same harness."""
    bound = [item for item in observations if item.key == key]
    return {
        "provider": key.provider, "harness": _fact(key.provider, "declared"),
        "route": _fact(key.route_id, "declared"),
        "model": _fact(key.model, "catalog" if catalog_selection else "declared"),
        "reasoning_effort": key.reasoning_effort, "service_tier": key.service_tier,
        "model_origin": _resolve(bound, "model_origin"), "account_scope": _resolve(bound, "account_scope"),
    }


@dataclass(frozen=True, slots=True)
class Lineage:
    """Simulate a trusted path ending at the current caller. Hops count delegations."""

    path: tuple[str, ...]
    max_hops: int
    closed: bool = False

    def __post_init__(self):
        if (type(self.path) is not tuple or not self.path or self.path[0] not in CALLER_FAMILIES
                or any(name not in PROVIDERS for name in self.path[1:]) or len(set(self.path)) != len(self.path)
                or type(self.max_hops) is not int or self.max_hops < len(self.path) - 1
                or type(self.closed) is not bool):
            raise ValueError("Invalid caller chain or delegation depth")

    @property
    def remaining(self):
        return 0 if self.closed else self.max_hops - len(self.path) + 1

    def extend(self, caller: CallerIdentity, provider: str, *, deny_nested=False):
        """Never relax the live caller check. A child cannot reset its inherited limit."""
        caller.check_write({"provider": provider})
        caller.check_delegation(provider)
        if (not caller.initialized or caller.family != self.path[-1] or caller.source == "conflict"
                or provider not in PROVIDERS):
            raise ToolError("unverified_caller_chain", "Caller and lineage must match.")
        if provider in self.path:
            raise ToolError("delegation_cycle", "The execution harness already appears in the caller chain.")
        if not self.remaining:
            raise ToolError("delegation_depth", "The parent allows no further delegation.")
        return Lineage((*self.path, provider), self.max_hops, deny_nested)
