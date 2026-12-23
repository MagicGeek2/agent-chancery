"""Validate the complete policy document before any operation can use it."""

from dataclasses import dataclass, field, replace
from datetime import date
from hashlib import sha256
from decimal import Decimal, InvalidOperation
import re
import tomllib
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from chancery.codex_permissions import POLICY_PERMISSION_PAIRS, legacy_allowed_pairs
from chancery.release import VERSION_NAME
from chancery.text import contains_credentials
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
COST_FIELDS_USD = ("max_cost_usd_24h", "max_cost_usd_7d", "max_cost_usd_month")
COST_FIELDS_CNY = ("max_cost_cny_24h", "max_cost_cny_7d", "max_cost_cny_month")
COST_FIELDS = COST_FIELDS_USD
ALL_COST_FIELDS = (*COST_FIELDS_USD, *COST_FIELDS_CNY)
COST_PERIODS = ("24h", "7d", "month")
API_CHANNEL_KINDS = ("official", "third_party")
API_CHANNEL_PRICING_MODES = ("cny_per_official_usd", "official_cny_table", "official_usd")
API_CHANNEL_BINDING_SOURCES = ("cc_switch", "endpoint", "native_provider")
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
class CashLimit:
    period: str
    currency: str
    amount: Decimal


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
    max_cost_cny_24h: Decimal | None = None
    max_cost_cny_7d: Decimal | None = None
    max_cost_cny_month: Decimal | None = None
    timezone: str | None = None
    cost_basis: str = "base"

    def cash_limits(self) -> dict[str, CashLimit]:
        limits: dict[str, CashLimit] = {}
        for period in COST_PERIODS:
            cny = getattr(self, f"max_cost_cny_{period}")
            usd = getattr(self, f"max_cost_usd_{period}")
            if cny is not None:
                limits[period] = CashLimit(period, "CNY", cny)
            elif usd is not None:
                limits[period] = CashLimit(period, "USD", usd)
        return limits

    def has_cash_limit(self) -> bool:
        return any(getattr(self, key) is not None for key in ALL_COST_FIELDS)


@dataclass(frozen=True)
class ApiChannelBinding:
    source: str
    fingerprint: str
    route_id: str | None = None


@dataclass(frozen=True)
class ApiChannelProfile:
    tag: str
    kind: str
    pricing_mode: str
    display_name: str | None = None
    multiplier: Decimal | None = None
    models: dict[str, Decimal] = field(default_factory=dict)
    bindings: tuple[ApiChannelBinding, ...] = ()

    def multiplier_for(self, model: str | None) -> Decimal | None:
        if self.pricing_mode != "cny_per_official_usd":
            return None
        if model and model in self.models:
            return self.models[model]
        return self.multiplier


@dataclass(frozen=True)
class ProviderApiChannels:
    provider: str
    default_tag: str | None = None
    profiles: dict[str, ApiChannelProfile] = field(default_factory=dict)


def normalize_billing_model(value: str | None) -> str:
    if value in ("pay_as_you_go", "payg"):
        return "payg"
    return "subscription"


@dataclass(frozen=True)
class FX:
    usd_to_cny: Decimal = Decimal("6.6808")
    as_of: str | None = "2026-12-11"
    source: str | None = "Federal Reserve H.10"


@dataclass(frozen=True)
class ProviderPricing:
    multiplier: Decimal | None = None
    models: dict[str, Decimal] = field(default_factory=dict)


@dataclass(frozen=True)
class PricingPreferences:
    display_currency: str = "CNY"
    multiplier: Decimal = Decimal("1.0")
    fx: FX = FX()
    providers: dict[str, ProviderPricing] = field(default_factory=dict)
    revision: str | None = field(default=None, compare=False)
    cli_multiplier: Decimal | None = None
    multiplier_source: str = "builtin"
    simulated: bool = False

    def resolve(self, provider: str, model: str | None) -> tuple[Decimal, str]:
        if self.cli_multiplier is not None:
            return self.cli_multiplier, "cli"
        if entry := self.providers.get(provider):
            if model and model in entry.models:
                return entry.models[model], "model"
            if entry.multiplier is not None:
                return entry.multiplier, "provider"
        return self.multiplier, self.multiplier_source

    def preview(self, *, currency: str | None = None, multiplier: str | None = None,
                fx_rate: str | None = None) -> "PricingPreferences":
        is_sim = self.simulated or multiplier is not None or fx_rate is not None
        return replace(self, display_currency=currency or self.display_currency,
                       cli_multiplier=_decimal(multiplier, "--multiplier") if multiplier is not None else None,
                       fx=FX(_decimal(fx_rate, "--fx-rate"), None, "cli") if fx_rate is not None else self.fx,
                       simulated=is_sim)

    def public(self, providers=None) -> dict[str, object]:
        return {
            "display_currency": self.display_currency, "multiplier": format(self.cli_multiplier or self.multiplier, "f"),
            "multiplier_source": "cli" if self.cli_multiplier else self.multiplier_source,
            "fx": {"usd_to_cny": format(self.fx.usd_to_cny, "f"), "as_of": self.fx.as_of, "source": self.fx.source},
            "providers": {
                name: {**({"multiplier": format(entry.multiplier, "f")} if entry.multiplier else {}),
                       "models": {model: {"multiplier": format(value, "f")} for model, value in entry.models.items()}}
                for name, entry in self.providers.items() if providers is None or name in providers
            },
            "policy_revision": self.revision,
        }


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
class Subscription:
    provider: str
    plan: str
    billing_model: str
    display_name: str | None = None
    monthly_fee: Decimal | None = None
    currency: str | None = None
    quota_multiplier: Decimal | None = None
    weight: Decimal | None = None
    account_scope: str | None = None
    route_id: str | None = None
    quota_groups: tuple[str, ...] = ()
    note: str | None = None
    # Declared tasks per full window, indexed by slot and task class.
    manual_capacity: dict[str, dict[str, Decimal]] = field(default_factory=dict)


@dataclass(frozen=True)
class QuotaAlert:
    enabled: bool = True
    warn_remaining_percent: float = 10
    pause_remaining_percent: float = 5
    windows: tuple[str, ...] = ("5h", "7d")


def _quota_alert(raw):
    name = "notifications.quota_alert"
    data = _table(raw, name, QuotaAlert.__dataclass_fields__)
    enabled = data.get("enabled", True)
    warn = data.get("warn_remaining_percent", 10)
    pause = data.get("pause_remaining_percent", 5)
    windows = data.get("windows", ["5h", "7d"])
    if type(enabled) is not bool:
        raise InvalidPolicy(f"{name}.enabled must be a boolean")
    if (not all(type(n) is int or isinstance(n, Decimal) and n.is_finite() for n in (pause, warn))
            or not 0 <= pause < warn <= 100 or float(pause) >= float(warn)):
        raise InvalidPolicy(f"{name} requires 0 <= pause_remaining_percent < warn_remaining_percent <= 100")
    if (not isinstance(windows, list) or not windows or any(w not in ("5h", "7d") for w in windows)
            or len(set(windows)) != len(windows)):
        raise InvalidPolicy(f"{name}.windows must contain unique 5h or 7d windows")
    return QuotaAlert(enabled, float(warn), float(pause), tuple(windows))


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
    pricing: PricingPreferences = field(default_factory=PricingPreferences)
    subscriptions: dict[str, Subscription] = field(default_factory=dict)
    quota_alert: QuotaAlert = QuotaAlert()
    codex_session_hygiene: str = "archive_on_idle"
    api_channels: dict[str, ProviderApiChannels] = field(default_factory=dict)

    def billing_model_for(
        self,
        provider: str,
        *,
        route_id: str | None = None,
        tag: str | None = None,
        binding=None,
    ) -> str:
        from chancery.agents.quota import NATIVE_SOURCES

        if binding is not None:
            bm = getattr(binding, "billing_model", None)
            if bm in ("subscription", "payg", "unknown"):
                return bm
        if provider not in NATIVE_SOURCES:
            return "payg"
        if tag is not None:
            sub = self.subscriptions.get(tag)
            if sub is not None and sub.provider == provider and (route_id is None or sub.route_id in (None, route_id)):
                return normalize_billing_model(sub.billing_model)
            ch_cfg = self.api_channels.get(provider)
            if ch_cfg is not None and tag in ch_cfg.profiles:
                return "payg"
        matching = [
            sub for sub in self.subscriptions.values()
            if sub.provider == provider and (route_id is None or sub.route_id in (None, route_id))
        ]
        if provider in self.api_channels and not matching:
            return "payg"
        if matching:
            models = {normalize_billing_model(sub.billing_model) for sub in matching}
            if len(models) == 1:
                return next(iter(models))
        return "subscription"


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


def _decimal(value: object, field: str, *, max_fraction: int = 12) -> Decimal:
    # Preserve the original decimal, including TOML numeric literals. Bound both
    # sides of the point before rendering a user-supplied exponent in fixed form.
    if (type(value) not in (str, int, Decimal)
            or isinstance(value, str) and not re.fullmatch(r"(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)", value)):
        raise InvalidPolicy(f"{field} must be a positive decimal")
    try:
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise InvalidPolicy(f"{field} must be a positive decimal") from exc
    if not amount.is_finite() or amount <= 0 or amount.adjusted() >= 18 or amount.as_tuple().exponent < -max_fraction:
        raise InvalidPolicy(
            f"{field} must be positive with at most 18 integer and {max_fraction} fractional digits"
        )
    return amount


def _safe_label(item, path, limit=96):
    from .presentation import _contains_credential

    text = _text(item, path)
    if (len(text) > limit or not text.isprintable() or text != text.strip()
            or "@" in text or contains_credentials(text) or _contains_credential(text)):
        raise InvalidPolicy(f"{path} requires a short printable label without credentials")
    return text


def _safe_alias(item, label_name):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_+.~-]*", _safe_label(item, label_name)):
        raise InvalidPolicy(f"Invalid {label_name}")
    return item


def _api_channels(value, providers):
    from chancery.agents.models import ModelRegistry

    result = {}
    for provider, raw in _table(value, "delegation.api_channels", providers).items():
        path = f"delegation.api_channels.{provider}"
        table = _table(raw, path, ("default_tag", "profiles"))
        profiles_raw = _table(table.get("profiles", {}), f"{path}.profiles")
        if not profiles_raw:
            raise InvalidPolicy(f"{path}.profiles must declare at least one API channel profile")
        profiles = {}
        seen_bindings: dict[tuple[str, str, str | None], str] = {}
        for tag, item in profiles_raw.items():
            tag_id = _safe_alias(tag, "channel tag")
            p_path = f"{path}.profiles.{tag_id}"
            row = _table(item, p_path, ("kind", "pricing_mode", "display_name", "multiplier", "models", "bindings"))
            kind = row.get("kind")
            if kind not in API_CHANNEL_KINDS:
                raise InvalidPolicy(f"{p_path}.kind must be official or third_party")
            pricing_mode = row.get("pricing_mode")
            if pricing_mode not in API_CHANNEL_PRICING_MODES:
                raise InvalidPolicy(
                    f"{p_path}.pricing_mode must be cny_per_official_usd, official_cny_table or official_usd"
                )
            display_name = _safe_label(row["display_name"], f"{p_path}.display_name", 64) if "display_name" in row else None
            multiplier = None
            models = {}
            if pricing_mode == "cny_per_official_usd":
                if "multiplier" not in row:
                    raise InvalidPolicy(f"{p_path}.multiplier is required when pricing_mode is cny_per_official_usd")
                multiplier = _decimal(row["multiplier"], f"{p_path}.multiplier")
                for name, model_row in _table(row.get("models", {}), f"{p_path}.models").items():
                    selector = f"{p_path}.models.{name}"
                    info = ModelRegistry.builtin().lookup(name, provider)
                    if (not info or provider not in (info.providers or ("codex",))
                            or name not in (info.id, *info.aliases, *info.wire_ids) or info.id in models):
                        raise InvalidPolicy(f"{selector} must identify a unique model for {provider}")
                    m_entry = _table(model_row, selector, ("multiplier",))
                    models[info.id] = _decimal(m_entry.get("multiplier"), f"{selector}.multiplier")
            else:
                if kind != "official":
                    raise InvalidPolicy(f"{p_path}.kind must be official when pricing_mode is {pricing_mode}")
                if "multiplier" in row or "models" in row:
                    raise InvalidPolicy(
                        f"{p_path} cannot set multiplier or models when pricing_mode is {pricing_mode}"
                    )
                if pricing_mode == "official_cny_table":
                    from chancery.usage.pricing import Pricing

                    if not Pricing().cny_models.get(provider):
                        raise InvalidPolicy(
                            f"{p_path}.pricing_mode cannot be official_cny_table because {provider} has no official CNY price table"
                        )
            bindings = []
            for idx, b_item in enumerate(_array(row.get("bindings", []), f"{p_path}.bindings")):
                b_path = f"{p_path}.bindings[{idx}]"
                b_row = _table(b_item, b_path, ("source", "fingerprint", "route_id"))
                source = b_row.get("source")
                if source not in API_CHANNEL_BINDING_SOURCES:
                    raise InvalidPolicy(f"{b_path}.source must be cc_switch, endpoint or native_provider")
                fp = _text(b_row.get("fingerprint"), f"{b_path}.fingerprint")
                if not re.fullmatch(r"[0-9a-f]{64}", fp):
                    raise InvalidPolicy(f"{b_path}.fingerprint must be a 64-character lowercase hex digest")
                route_id = _safe_label(b_row["route_id"], f"{b_path}.route_id", 96) if "route_id" in b_row else None
                b_key = (source, fp, route_id)
                if b_key in seen_bindings and seen_bindings[b_key] != tag_id:
                    raise InvalidPolicy(
                        f"{b_path} conflicts with channel profile '{seen_bindings[b_key]}' on the same binding"
                    )
                seen_bindings[b_key] = tag_id
                bindings.append(ApiChannelBinding(source, fp, route_id))
            profiles[tag_id] = ApiChannelProfile(
                tag=tag_id, kind=kind, pricing_mode=pricing_mode, display_name=display_name,
                multiplier=multiplier, models=models, bindings=tuple(bindings),
            )
        default_tag = None
        if "default_tag" in table:
            default_tag = _safe_alias(table["default_tag"], f"{path}.default_tag")
            if default_tag not in profiles:
                raise InvalidPolicy(f"{path}.default_tag '{default_tag}' must name a declared profile")
        result[provider] = ProviderApiChannels(provider=provider, default_tag=default_tag, profiles=profiles)
    return result


def _subscriptions(value, providers):
    from .presentation import _contains_credential

    def label(item, path, limit=96):
        text = _text(item, path)
        if (len(text) > limit or not text.isprintable() or text != text.strip()
                or "@" in text or re.search(r"https?://", text, re.IGNORECASE)
                or contains_credentials(text) or _contains_credential(text)):
            raise InvalidPolicy(f"{path} requires a short printable label without credentials")
        return text

    def alias(item):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_+.~-]*", label(item, "subscription ID")):
            raise InvalidPolicy("Invalid subscription identifier")
        return item

    result = {}
    for key, raw in _table(value, "delegation.subscriptions").items():
        path = f"delegation.subscriptions.{alias(key)}"
        row = dict(_table(raw, path, Subscription.__dataclass_fields__))
        if row.get("provider") not in PROVIDERS:
            raise InvalidPolicy(f"{path}.provider requires an executor")
        if row.get("billing_model") not in ("subscription", "pay_as_you_go"):
            raise InvalidPolicy(f"{path}.billing_model requires subscription or pay_as_you_go")
        label(row.get("plan"), f"{path}.plan")
        if ("currency" in row or "monthly_fee" in row) and row.get("currency") not in ("USD", "CNY"):
            raise InvalidPolicy(f"{path}.currency requires USD or CNY")
        for name in ("monthly_fee", "quota_multiplier", "weight"):
            if name in row:
                row[name] = _decimal(row[name], f"{path}.{name}")
        for name in ("display_name", "account_scope", "route_id", "note"):
            if name in row:
                limit = 240 if name == "note" else (64 if name == "display_name" else 96)
                label(row[name], f"{path}.{name}", limit)
        if "quota_groups" in row:
            groups = tuple(alias(g) for g in _array(row["quota_groups"], f"{path}.quota_groups"))
            if not groups or len(set(groups)) != len(groups):
                raise InvalidPolicy(f"{path}.quota_groups requires distinct groups")
            row["quota_groups"] = groups
        if "manual_capacity" in row:
            field_name = f"{path}.manual_capacity"
            windows = _table(row["manual_capacity"], field_name)
            if not windows or any(not _table(tasks, field_name) for tasks in windows.values()):
                raise InvalidPolicy(f"{field_name} requires window and task tables")
            row["manual_capacity"] = {
                alias(slot): {alias(task): _decimal(amount, field_name) for task, amount in tasks.items()}
                for slot, tasks in windows.items()
            }
        if row["provider"] in providers:
            result[key] = Subscription(**row)
    return result


def pricing_options(parser):
    parser.add_argument("--currency", choices=("CNY", "USD"), help="display currency for this invocation")
    parser.add_argument("--fx-rate", metavar="DEC", help="offline USD/CNY display rate for this invocation")
    parser.add_argument("--multiplier", metavar="DEC", help="reporting multiplier for this invocation")


def preview_pricing(preferences: PricingPreferences, args) -> PricingPreferences:
    return preferences.preview(currency=getattr(args, "currency", None), multiplier=getattr(args, "multiplier", None),
                               fx_rate=getattr(args, "fx_rate", None))


def _pricing(value, providers) -> PricingPreferences:
    from chancery.agents.models import ModelRegistry

    path = "delegation.pricing"
    table = _table(value, path, ("display_currency", "multiplier", "fx", "providers"))
    currency = table.get("display_currency", "CNY")
    if currency not in ("CNY", "USD"):
        raise InvalidPolicy(f"{path}.display_currency must be CNY or USD")
    fx = FX()
    if "fx" in table:
        raw = _table(table["fx"], f"{path}.fx", ("usd_to_cny", "as_of", "source"))
        stamp = raw.get("as_of")
        if stamp is not None:
            try:
                if not isinstance(stamp, str) and type(stamp) is not date:
                    raise ValueError
                stamp = date.fromisoformat(str(stamp)).isoformat()
            except (TypeError, ValueError) as exc:
                raise InvalidPolicy(f"{path}.fx.as_of must be a date") from exc
        source = _text(raw["source"], f"{path}.fx.source") if "source" in raw else None
        fx = FX(_decimal(raw.get("usd_to_cny"), f"{path}.fx.usd_to_cny"), stamp, source)
    entries = {}
    for provider, item in _table(table.get("providers", {}), f"{path}.providers", providers).items():
        key = f"{path}.providers.{provider}"
        entry = _table(item, key, ("multiplier", "models"))
        models = {}
        for name, model in _table(entry.get("models", {}), f"{key}.models").items():
            selector = f"{key}.models.{name}"
            info = ModelRegistry.builtin().lookup(name, provider)
            if (not info or provider not in (info.providers or ("codex",))
                    or name not in (info.id, *info.aliases, *info.wire_ids) or info.id in models):
                raise InvalidPolicy(f"{selector} must identify a unique model for {provider}")
            row = _table(model, selector, ("multiplier",))
            models[info.id] = _decimal(row.get("multiplier"), f"{selector}.multiplier")
        factor = _decimal(entry["multiplier"], f"{key}.multiplier") if "multiplier" in entry else None
        entries[provider] = ProviderPricing(factor, models)
    return PricingPreferences(currency, _decimal(table.get("multiplier", "1.0"), f"{path}.multiplier"),
                              fx, entries, multiplier_source="global" if "multiplier" in table else "builtin")


def _budget(value, providers, *, api_channels=None):
    api_channels = api_channels or {}
    entries = {}
    for provider, item in _table(value, "delegation.budget", providers).items():
        field = f"delegation.budget.{provider}"
        entry = _table(item, field, (*BUDGET_FIELDS, *ALL_COST_FIELDS, "timezone", "note", "cost_basis"))
        limits = {key: _integer(entry[key], f"{field}.{key}", 1) for key in BUDGET_FIELDS if key in entry}
        costs_usd = {key: _decimal(entry[key], f"{field}.{key}") for key in COST_FIELDS_USD if key in entry}
        costs_cny = {
            key: _decimal(entry[key], f"{field}.{key}", max_fraction=2) for key in COST_FIELDS_CNY if key in entry
        }
        for period in COST_PERIODS:
            if f"max_cost_usd_{period}" in costs_usd and f"max_cost_cny_{period}" in costs_cny:
                raise InvalidPolicy(
                    f"{field} cannot configure both max_cost_usd_{period} and max_cost_cny_{period}"
                )
        costs = {**costs_usd, **costs_cny}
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
        requires_adjusted = bool(costs_cny) or (bool(costs) and provider in api_channels)
        default_basis = "adjusted" if requires_adjusted else "base"
        basis = entry.get("cost_basis", default_basis)
        if basis not in ("base", "adjusted"):
            raise InvalidPolicy(f"{field}.cost_basis must be base or adjusted")
        if requires_adjusted and basis == "base":
            raise InvalidPolicy(
                f"{field}.cost_basis cannot be base when CNY budgets or api_channels are configured; use adjusted"
            )
        entries[provider] = Budget(**limits, cost_basis=basis, note=_text(entry["note"], f"{field}.note") if "note" in entry else None)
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
    omit_entry(delegation.get("api_channels"))
    if isinstance(pricing := delegation.get("pricing"), dict):
        omit_entry(pricing.get("providers"))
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
        policy = _parse_document(parsed, include_agy=include_agy)
        return replace(policy, pricing=replace(policy.pricing, revision=sha256(data).hexdigest()))
    except InvalidPolicy as exc:
        if version is not None:
            exc.details["written_by_version"] = version
        raise


def _parse_document(parsed, *, include_agy):
    _table(parsed, "", ("schema", "permissions", "routes", "defaults", "delegation", "notifications",
                        "written_by_version", "extensions", "capabilities", "codex"))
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
                        ("allow", "deny", "roles", "max_active", "posture", "budget", "pricing", "subscriptions",
                         "api_channels", "concurrency", "same_family"))
    notifications = _table(parsed.get("notifications", {}), "notifications", ("progress_interval_seconds", "quota_alert"))
    progress = notifications.get("progress_interval_seconds", 0)
    _integer(progress, "notifications.progress_interval_seconds", MIN_PROGRESS_SECONDS if progress else 0)
    codex = _table(parsed.get("codex", {}), "codex", ("session_hygiene",))
    hygiene = _table(codex.get("session_hygiene", {}), "codex.session_hygiene", ("mode",))
    mode = hygiene.get("mode", "archive_on_idle")
    if mode not in ("off", "archive_on_close", "archive_on_idle"):
        raise InvalidPolicy("codex.session_hygiene.mode must be off, archive_on_close or archive_on_idle")
    api_channels = _api_channels(delegation.get("api_channels", {}), providers)
    pricing = _pricing(delegation.get("pricing", {}), providers)
    extra_diagnostics = tuple(
        f"Legacy delegation.pricing.providers.{prov} is shadowed by delegation.api_channels.{prov}."
        for prov in sorted(api_channels) if prov in pricing.providers
    )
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
        _budget(delegation.get("budget", {}), providers, api_channels=api_channels),
        (*diagnostics, *extra_diagnostics),
        _concurrency(delegation["concurrency"], providers) if "concurrency" in delegation else None,
        _same_family(delegation.get("same_family", {}), providers),
        CapabilityCatalog.parse(parsed.get("capabilities")),
        pricing,
        _subscriptions(delegation.get("subscriptions", {}), providers),
        _quota_alert(notifications.get("quota_alert", {})), mode,
        api_channels,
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
