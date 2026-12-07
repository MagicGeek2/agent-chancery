"""Validate the complete policy document before any operation can use it."""

from dataclasses import dataclass
import tomllib

from chancery.codex_permissions import POLICY_PERMISSION_PAIRS, legacy_allowed_pairs
from .combinations import Combination, PROVIDERS


PERMISSION_MODES = {
    "codex": POLICY_PERMISSION_PAIRS,
    "kimi": ("yolo", "default", "auto"),
    "dsh": ("auto-approve", "reject"),
    "agy": ("native", "auto-approve", "skip"),
}
DEFAULT_PERMISSIONS = {provider: modes[0] for provider, modes in PERMISSION_MODES.items()}
INITIAL_POLICY = b"schema = 1\n"
MIN_PROGRESS_SECONDS = 300
POSTURE_TIERS = ("workhorse", "balanced", "conserve")
BUDGET_FIELDS = ("max_tokens_5h", "max_tokens_24h", "max_runs_5h", "max_runs_24h")
IGNORED_AGY = "This version does not support agy. Its policy and preference entries were ignored."


class InvalidPolicy(ValueError):
    """A safe, field-specific policy diagnostic."""


@dataclass(frozen=True)
class Permissions:
    allowed: tuple[str, ...]
    default: str
    source: str


@dataclass(frozen=True)
class Role:
    scenario: str
    prefer: tuple[Combination, ...]
    note: str | None


@dataclass(frozen=True)
class ModelDefaults:
    model: str | None = None
    effort: str | None = None


@dataclass(frozen=True)
class Posture:
    tier: str
    note: str | None = None


@dataclass(frozen=True)
class Budget:
    max_tokens_5h: int | None = None
    max_tokens_24h: int | None = None
    max_runs_5h: int | None = None
    max_runs_24h: int | None = None
    note: str | None = None


@dataclass(frozen=True)
class ProviderConcurrency:
    max_active: int
    first_session_burst: int = 0


@dataclass(frozen=True)
class Concurrency:
    max_open: int
    providers: dict[str, ProviderConcurrency]


@dataclass(frozen=True)
class Policy:
    permissions: dict[str, Permissions]
    routes: dict[str, dict[str, Permissions]]
    defaults: dict[str, ModelDefaults]
    allow: tuple[Combination, ...] | None
    deny: tuple[Combination, ...]
    roles: tuple[Role, ...]
    max_active: int | None
    progress_interval_seconds: int | None
    posture: dict[str, Posture]
    budget: dict[str, Budget]
    diagnostics: tuple[str, ...] = ()
    concurrency: Concurrency | None = None


def _table(value, field, keys=None):
    if not isinstance(value, dict):
        raise InvalidPolicy(f"{field} must be a table")
    if keys is not None and value.keys() - set(keys):
        raise InvalidPolicy(f"{field} contains an unknown field")
    return value


def _text(value, field):
    if not isinstance(value, str) or not value.strip():
        raise InvalidPolicy(f"{field} must be a nonempty string")
    return value


def _integer(value, field, minimum):
    if type(value) is not int or value < minimum:
        raise InvalidPolicy(f"{field} must be an integer of at least {minimum}")
    return value


def _array(value, field):
    if not isinstance(value, list):
        raise InvalidPolicy(f"{field} must be an array")
    return value


def _permissions(value, field, *, providers, routed=False):
    table = _table(value, field, providers)
    parsed = {}
    for provider in table if routed else providers:
        name = f"{field}.{provider}"
        entry = _table(table.get(provider, {}), name, ("allowed", "default"))
        if routed and entry.keys() != {"allowed", "default"}:
            raise InvalidPolicy(f"{name} must preserve allowed and default")
        default = entry.get("default", DEFAULT_PERMISSIONS[provider])
        allowed = _array(entry.get("allowed", [DEFAULT_PERMISSIONS[provider]]), f"{name}.allowed")
        if any(pair not in PERMISSION_MODES[provider] for pair in allowed):
            raise InvalidPolicy(f"{name}.allowed contains an unsupported permission combination")
        if default not in allowed:
            raise InvalidPolicy(f"{name}.default must be in {name}.allowed")
        source = "route_default" if routed else "policy_default" if "default" in entry else "product_default"
        if source == "product_default" and provider in {"codex", "agy"}:
            source = "native_default"
        parsed[provider] = Permissions(tuple(dict.fromkeys(allowed)), default, source)
    return parsed


def _combinations(value, field):
    result = []
    for index, item in enumerate(_array(value, field)):
        try:
            result.append(Combination.parse(item))
        except ValueError as exc:
            raise InvalidPolicy(f"{field}[{index}]: {exc}") from exc
    return tuple(result)


def _roles(value):
    roles = []
    for index, item in enumerate(_array(value, "delegation.roles")):
        field = f"delegation.roles[{index}]"
        role = _table(item, field, ("scenario", "prefer", "note"))
        roles.append(Role(
            _text(role.get("scenario"), f"{field}.scenario"),
            _combinations(role.get("prefer", []), f"{field}.prefer"),
            _text(role["note"], f"{field}.note") if "note" in role else None,
        ))
    return tuple(roles)


def _posture(value, providers):
    entries = {}
    for provider, item in _table(value, "delegation.posture", providers).items():
        field = f"delegation.posture.{provider}"
        entry = _table(item, field, ("tier", "note"))
        tier = entry.get("tier")
        if tier not in POSTURE_TIERS:
            raise InvalidPolicy(f"{field}.tier must be workhorse, balanced or conserve")
        note = _text(entry["note"], f"{field}.note") if "note" in entry else None
        entries[provider] = Posture(tier, note)
    return entries


def _budget(value, providers):
    entries = {}
    for provider, item in _table(value, "delegation.budget", providers).items():
        field = f"delegation.budget.{provider}"
        entry = _table(item, field, (*BUDGET_FIELDS, "note"))
        limits = {key: _integer(entry[key], f"{field}.{key}", 1) for key in BUDGET_FIELDS if key in entry}
        if not limits:
            raise InvalidPolicy(f"{field} must contain at least one limit")
        entries[provider] = Budget(**limits, note=_text(entry["note"], f"{field}.note") if "note" in entry else None)
    return entries


def _concurrency(value, providers):
    field = "delegation.concurrency"
    table = _table(value, field, ("max_open", "providers"))
    max_open = _integer(table.get("max_open"), f"{field}.max_open", 1)
    pools = {}
    for provider, item in _table(table.get("providers", {}), f"{field}.providers", providers).items():
        name = f"{field}.providers.{provider}"
        entry = _table(item, name, ("max_active", "first_session_burst"))
        limit = _integer(entry.get("max_active"), f"{name}.max_active", 0)
        burst = _integer(entry.get("first_session_burst", 0), f"{name}.first_session_burst", 0)
        if limit == 0 and burst:
            raise InvalidPolicy(f"{name}.first_session_burst must be 0 when max_active is 0")
        pools[provider] = ProviderConcurrency(limit, burst)
    return Concurrency(max_open, pools)


def _agy_selector(value):
    if isinstance(value, str):
        return value.split("/", 1)[0] == "agy"
    return isinstance(value, dict) and value.get("provider") == "agy"


def filter_agy_entries(parsed):
    """Filter disabled entries before validation while retaining the allowlist boundary."""
    ignored = False

    def omit_entry(table):
        nonlocal ignored
        if isinstance(table, dict) and "agy" in table:
            del table["agy"]
            ignored = True

    def omit_selectors(table, key):
        nonlocal ignored
        values = table.get(key)
        if not isinstance(values, list):
            return False
        remaining = [value for value in values if not _agy_selector(value)]
        if len(remaining) == len(values):
            return False
        table[key] = remaining
        ignored = True
        return True

    omit_entry(parsed.get("permissions"))
    omit_entry(parsed.get("defaults"))
    routes = _table(parsed.get("routes", {}), "routes")
    for route in routes.values():
        if isinstance(route, dict):
            omit_entry(route.get("permissions"))
    delegation = _table(parsed.get("delegation", {}), "delegation")
    omit_entry(delegation.get("posture"))
    omit_entry(delegation.get("budget"))
    if isinstance(concurrency := delegation.get("concurrency"), dict):
        omit_entry(concurrency.get("providers"))
    omit_selectors(delegation, "allow")
    omit_selectors(delegation, "deny")
    if isinstance(roles := delegation.get("roles"), list):
        delegation["roles"] = [
            role for role in roles
            if not (isinstance(role, dict) and omit_selectors(role, "prefer") and not role["prefer"])
        ]
    return (IGNORED_AGY,) if ignored else ()


def parse_policy(data, *, include_agy=True):
    try:
        parsed = tomllib.loads(data.decode("utf-8"))
    except (UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise InvalidPolicy("policy.toml must be valid UTF-8 TOML") from exc
    _table(parsed, "policy.toml", ("schema", "permissions", "routes", "defaults", "delegation", "notifications"))
    if type(parsed.get("schema")) is not int or parsed["schema"] != 1:
        raise InvalidPolicy("schema must be 1")
    diagnostics = () if include_agy else filter_agy_entries(parsed)
    providers = PROVIDERS if include_agy else tuple(name for name in PROVIDERS if name != "agy")
    routes = {}
    for route_id, item in _table(parsed.get("routes", {}), "routes").items():
        _text(route_id, "route ID")
        route = _table(item, "route", ("permissions",))
        routes[route_id] = _permissions(route.get("permissions", {}), "route.permissions", providers=providers, routed=True)
    defaults = {}
    for provider, item in _table(parsed.get("defaults", {}), "defaults", providers).items():
        field = f"defaults.{provider}"
        values = _table(item, field, ("model", "effort"))
        defaults[provider] = ModelDefaults(**{
            key: _text(value, f"{field}.{key}") for key, value in values.items()
        })
    delegation = _table(parsed.get("delegation", {}), "delegation",
                        ("allow", "deny", "roles", "max_active", "posture", "budget", "concurrency"))
    notifications = _table(parsed.get("notifications", {}), "notifications", ("progress_interval_seconds",))
    progress = notifications.get("progress_interval_seconds", 0)
    _integer(progress, "notifications.progress_interval_seconds", MIN_PROGRESS_SECONDS if progress else 0)
    return Policy(
        _permissions(parsed.get("permissions", {}), "permissions", providers=providers),
        routes,
        defaults,
        _combinations(delegation["allow"], "delegation.allow") if "allow" in delegation else None,
        _combinations(delegation.get("deny", []), "delegation.deny"),
        _roles(delegation.get("roles", [])),
        _integer(delegation["max_active"], "delegation.max_active", 0) if "max_active" in delegation else None,
        progress or None,
        _posture(delegation.get("posture", {}), providers),
        _budget(delegation.get("budget", {}), providers),
        diagnostics,
        _concurrency(delegation["concurrency"], providers) if "concurrency" in delegation else None,
    )


def legacy_route_permissions(*, codex_pairs=(), kimi_mode=None, dsh_policy=None):
    """Return the exact effective permission rules of a v0.2.5 registration."""
    permissions = {
        "codex": {"allowed": legacy_allowed_pairs(codex_pairs), "default": "native/native"},
    }
    for provider, value in (("kimi", kimi_mode), ("dsh", dsh_policy)):
        mode = DEFAULT_PERMISSIONS[provider] if value is None else value
        if mode not in PERMISSION_MODES[provider]:
            raise InvalidPolicy(f"Unsupported legacy permission mode for {provider}")
        permissions[provider] = {"allowed": [mode], "default": mode}
    return permissions
