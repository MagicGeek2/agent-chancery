"""Validate the complete policy document before any operation can use it."""

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import re
import tomllib
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from chancery.codex_permissions import POLICY_PERMISSION_PAIRS, legacy_allowed_pairs
from chancery.release import VERSION_NAME
from chancery.state.policy_file import INITIAL_POLICY as INITIAL_POLICY
from .capabilities import CapabilityCatalog
from .errors import InvalidPolicy
from .combinations import Combination, PROVIDERS, RULE_FIELDS


PERMISSION_MODES = {
    "codex": POLICY_PERMISSION_PAIRS,
    "kimi": ("yolo", "default", "auto"),
    "dsh": ("auto-approve", "reject"),
    "agy": ("native", "auto-approve", "skip"),
    "grok": ("workspace-write", "read-only", "full-access", "ask"),
}
DEFAULT_PERMISSIONS = {provider: modes[0] for provider, modes in PERMISSION_MODES.items()}
MIN_PROGRESS_SECONDS = 300
POSTURE_TIERS = ("workhorse", "balanced", "conserve")
BUDGET_FIELDS = ("max_tokens_5h", "max_tokens_24h", "max_runs_5h", "max_runs_24h")
COST_FIELDS = ("max_cost_usd_24h", "max_cost_usd_7d", "max_cost_usd_month")
IGNORED_AGY = "This version does not support agy. Its policy and preference entries were ignored."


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
    max_cost_usd_24h: Decimal | None = None
    max_cost_usd_7d: Decimal | None = None
    max_cost_usd_month: Decimal | None = None
    timezone: str | None = None


@dataclass(frozen=True)
class ProviderConcurrency:
    max_active: int
    first_session_burst: int = 0


@dataclass(frozen=True)
class Concurrency:
    max_open: int | None  # A temporary pool can exist without a permanent open limit.
    providers: dict[str, ProviderConcurrency]


@dataclass(frozen=True)
class SameFamily:
    allow: tuple[str, ...] = ()
    max_depth: int = 1
    require_distinct_model_origin: bool = False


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
    same_family: SameFamily = SameFamily()
    capabilities: CapabilityCatalog = field(default_factory=CapabilityCatalog)


def _table(value, field, keys=None):
    if not isinstance(value, dict):
        raise InvalidPolicy(f"{field or 'policy.toml'} must be a table")
    unknown = sorted(value.keys() - set(keys)) if keys is not None else []
    if unknown:
        paths = [f"{field}.{key}" if field else key for key in unknown]
        label = "an unknown field" if len(paths) == 1 else "unknown fields"
        raise InvalidPolicy(f"{field or 'policy.toml'} contains {label} ({', '.join(paths)})", unknown_fields=paths)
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
        name = f"{field}[{index}]"
        if isinstance(item, dict):
            _table(item, name, ("provider", *RULE_FIELDS))
        try:
            result.append(Combination.parse(item))
        except ValueError as exc:
            raise InvalidPolicy(f"{name}: {exc}") from exc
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


def _usd(value, field):
    # Preserve the original decimal, including TOML numeric literals. Bound both
    # sides of the point before rendering a user-supplied exponent in fixed form.
    if (type(value) not in (str, int, Decimal)
            or isinstance(value, str) and not re.fullmatch(r"(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)", value)):
        raise InvalidPolicy(f"{field} must be a positive USD decimal")
    try:
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise InvalidPolicy(f"{field} must be a positive USD decimal") from exc
    if not amount.is_finite() or amount <= 0 or amount.adjusted() >= 18 or amount.as_tuple().exponent < -12:
        raise InvalidPolicy(f"{field} must be positive with at most 18 integer and 12 fractional digits")
    return amount


def _budget(value, providers):
    entries = {}
    for provider, item in _table(value, "delegation.budget", providers).items():
        field = f"delegation.budget.{provider}"
        entry = _table(item, field, (*BUDGET_FIELDS, *COST_FIELDS, "timezone", "note"))
        limits = {key: _integer(entry[key], f"{field}.{key}", 1) for key in BUDGET_FIELDS if key in entry}
        costs = {key: _usd(entry[key], f"{field}.{key}") for key in COST_FIELDS if key in entry}
        if costs or "timezone" in entry:
            if not costs:
                raise InvalidPolicy(f"{field} requires a cost limit for USD or timezone settings")
            zone = _text(entry.get("timezone", "Asia/Shanghai"), f"{field}.timezone")
            try:
                ZoneInfo(zone)
            except (ValueError, ZoneInfoNotFoundError, OSError) as exc:
                raise InvalidPolicy(f"{field}.timezone must name a valid IANA timezone") from exc
            limits.update(costs, timezone=zone)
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


def _same_family(value, providers):
    field = "delegation.same_family"
    table = _table(value, field, ("allow", "max_depth", "require_distinct_model_origin"))
    allow = _array(table.get("allow", []), f"{field}.allow")
    if any(not isinstance(name, str) or name not in providers for name in allow) or len(set(allow)) != len(allow):
        raise InvalidPolicy(f"{field}.allow must contain distinct executor provider names")
    depth = _integer(table.get("max_depth", 1), f"{field}.max_depth", 1)
    if depth > 3:
        raise InvalidPolicy(f"{field}.max_depth must be between 1 and 3")
    distinct = table.get("require_distinct_model_origin", False)
    if type(distinct) is not bool:
        raise InvalidPolicy(f"{field}.require_distinct_model_origin must be a boolean")
    return SameFamily(tuple(allow), depth, distinct)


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
    if isinstance(same := delegation.get("same_family"), dict):
        omit_selectors(same, "allow")
    omit_selectors(delegation, "allow")
    omit_selectors(delegation, "deny")
    if isinstance(roles := delegation.get("roles"), list):
        delegation["roles"] = [
            role for role in roles
            if not (isinstance(role, dict) and omit_selectors(role, "prefer") and not role["prefer"])
        ]
    return (IGNORED_AGY,) if ignored else ()


def policy_writer_version(parsed):
    version = parsed.get("written_by_version")
    if isinstance(version, str) and VERSION_NAME.fullmatch(version):
        return version
    return None


def parse_policy(data, *, include_agy=True):
    try:
        parsed = tomllib.loads(data.decode("utf-8"), parse_float=Decimal)
    except (UnicodeError, tomllib.TOMLDecodeError, InvalidOperation) as exc:
        raise InvalidPolicy("policy.toml must be valid UTF-8 TOML") from exc
    except (ValueError, OverflowError, RecursionError) as exc:
        # Integer conversion and nested arrays can exceed interpreter limits
        # before tomllib has a chance to produce a TOMLDecodeError.
        raise InvalidPolicy("policy.toml exceeds the supported numeric or nesting limits.") from exc
    version = policy_writer_version(parsed)
    try:
        return _parse_document(parsed, include_agy=include_agy)
    except InvalidPolicy as exc:
        if version is not None:
            exc.details["written_by_version"] = version
        raise


def _parse_document(parsed, *, include_agy):
    _table(parsed, "", ("schema", "permissions", "routes", "defaults", "delegation", "notifications",
                        "written_by_version", "extensions", "capabilities"))
    if type(parsed.get("schema")) is not int or parsed["schema"] != 1:
        raise InvalidPolicy("schema must be 1")
    if "written_by_version" in parsed and policy_writer_version(parsed) is None:
        raise InvalidPolicy("written_by_version must be a version string")
    # Extensions are opaque information. Admission rules belong in the strict core tables.
    _table(parsed.get("extensions", {}), "extensions")
    diagnostics = () if include_agy else filter_agy_entries(parsed)
    providers = PROVIDERS if include_agy else tuple(name for name in PROVIDERS if name != "agy")
    routes = {}
    for route_id, item in _table(parsed.get("routes", {}), "routes").items():
        _text(route_id, "route ID")
        field = f"routes.{route_id}"
        route = _table(item, field, ("permissions",))
        routes[route_id] = _permissions(route.get("permissions", {}), f"{field}.permissions",
                                        providers=providers, routed=True)
    defaults = {}
    for provider, item in _table(parsed.get("defaults", {}), "defaults", providers).items():
        field = f"defaults.{provider}"
        values = _table(item, field, ("model", "effort"))
        defaults[provider] = ModelDefaults(**{
            key: _text(value, f"{field}.{key}") for key, value in values.items()
        })
    delegation = _table(parsed.get("delegation", {}), "delegation",
                        ("allow", "deny", "roles", "max_active", "posture", "budget", "concurrency", "same_family"))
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
        _same_family(delegation.get("same_family", {}), providers),
        CapabilityCatalog.parse(parsed.get("capabilities")),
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
