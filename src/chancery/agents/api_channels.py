"""Zero-credential PAYG API channel registry, CC Switch tracking, immutable tariffs, and claims.

Stores strictly inside mode-b/2's registered `ns="inventory"` `probe/<segment>` metadata
without altering `modeb_schema.py` DDL or `schema_digest`:
  - `probe/chreg-<provider>`    : <= 8 KiB active tag, bindings, quarantine buckets, switch audit
  - `probe/chtariff-<digest>`   : content-addressed immutable channel commercial terms (never evicted)
  - `probe/chprice-<digest>`    : content-addressed immutable official USD/CNY price & calendar snapshot (never evicted)
  - `probe/chclaim-<digest>`    : durable historical quarantine/legacy claims (never evicted)
  - `probe/chmig-<provider>`    : one-time upgrade/gap resolution records

Never persists API keys, credentials, raw URLs, or raw CC Switch card names/IDs.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
from threading import Lock
import time
from urllib.parse import urlsplit

from chancery.agents import MODEB_INVENTORY_CONFIG
from chancery.agents.cc_switch import current_card_ids, read_cards, stamps as cc_switch_stamps
from chancery.agents.quota import NATIVE_SOURCES
from chancery.agents.quota_signals import US
from chancery.policy.config import ApiChannelProfile, Policy, ProviderApiChannels
from chancery.providers import CC_SWITCH_APP_TYPES
from chancery.state.modeb_schema import dump_json, load_json, read_identity, read_meta
from chancery.text import contains_credentials
from chancery.usage.pricing import Pricing
from chancery.usage.source import canonical


CHREG_MAX_BYTES = 8192
MAX_SWITCHES = 16
MAX_QUARANTINED = 32
MAX_BINDINGS = 64
UNBOUND_PREFIX = "unchanneled:"
_FINGERPRINT_DOMAIN = "chancery-api-channel/v1"
_SECRET_SEGMENT = re.compile(r"(?i)(?:sk-|key|token|secret|auth|bearer|apikey|password|pat_)")

# Lightweight in-process mtime-guarded cache for read-only CC Switch current-card probing.
_CC_SWITCH_CACHE_LOCK = Lock()
_CC_SWITCH_CACHE: dict[str, object] = {"ts": 0.0, "stamps": None, "result": None}
_CC_SWITCH_CACHE_TTL = 5.0


def clear_cc_switch_cache() -> None:
    """Clear process-local CC Switch observation cache (called on consent change & BindingMonitor events)."""
    with _CC_SWITCH_CACHE_LOCK:
        _CC_SWITCH_CACHE.update(ts=0.0, stamps=None, result=None)


def chreg_key(provider: str) -> str:
    return f"probe/chreg-{provider}"


def chtariff_key(digest: str) -> str:
    return f"probe/chtariff-{digest[:32]}"


def chprice_key(digest: str) -> str:
    return f"probe/chprice-{digest[:32]}"


def chclaim_key(digest: str) -> str:
    return f"probe/chclaim-{digest[:32]}"


def chmig_key(provider: str) -> str:
    return f"probe/chmig-{provider}"


def is_unchanneled(tag: str | None) -> bool:
    return isinstance(tag, str) and tag.startswith(UNBOUND_PREFIX)


_BUCKET_RE = re.compile(r"^unchanneled:[a-z0-9_-]+:[0-9a-f]{10}$")


def is_valid_quarantine_bucket(bucket: object, provider: str | None = None) -> bool:
    if not isinstance(bucket, str) or not _BUCKET_RE.fullmatch(bucket):
        return False
    if provider is not None and not bucket.startswith(f"{UNBOUND_PREFIX}{provider}:"):
        return False
    return True


def _valid_route_id(route_id: str | None) -> bool:
    if route_id is None:
        return True
    from chancery.policy.presentation import _contains_credential

    if (not isinstance(route_id, str) or not route_id or len(route_id) > 96
            or not route_id.isprintable() or route_id != route_id.strip()
            or "@" in route_id or contains_credentials(route_id) or _contains_credential(route_id)):
        return False
    return True


def state_root_salt(db: sqlite3.Connection | None) -> str:
    if db is None:
        return "ephemeral-no-db"
    return read_identity(db).state_root_id


def channel_fingerprint(state_root_id: str, executor: str, source: str, canonical_nonsecret_identity: str) -> str:
    """Domain-separated salted SHA-256 fingerprint. Never reversible without salt and input."""
    payload = f"{_FINGERPRINT_DOMAIN}\n{state_root_id}\n{executor}\n{source}\n{canonical_nonsecret_identity}"
    return sha256(payload.encode("utf-8")).hexdigest()


def canonical_endpoint_identity(raw_url: str | None) -> str | None:
    """Extract canonical non-secret scheme+host+port+safe-prefix; reject credentials/query/secrets."""
    if not isinstance(raw_url, str) or not raw_url.strip():
        return None
    text = raw_url.strip()
    if contains_credentials(text):
        return None
    try:
        parsed = urlsplit(text)
    except ValueError:
        return None
    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        return None
    if parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment:
        return None
    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    default_port = 443 if scheme == "https" else 80
    eff_port = port if port is not None else default_port
    segments = [seg for seg in (parsed.path or "").split("/") if seg]
    safe_segments: list[str] = []
    for seg in segments[:4]:
        if len(seg) > 48 or _SECRET_SEGMENT.search(seg):
            return None
        safe_segments.append(seg)
    path_prefix = "/" + "/".join(safe_segments) if safe_segments else ""
    return f"{scheme}://{host}:{eff_port}{path_prefix}"


@dataclass(frozen=True)
class ChannelObservation:
    source: str          # "cc_switch" | "endpoint" | "native_provider"
    fingerprint: str     # 64-hex salted fingerprint
    short_id: str        # 10-hex opaque UI label
    category: str | None = None
    consent_at: str | None = None
    status: str = "ok"   # "ok" | "conflict" | "unavailable"
    reason: str | None = None
    cc_db_mtime_us: int | None = None


@dataclass
class ChannelRegistry:
    provider: str
    generation: int = 0
    active_tag: str | None = None
    active_since_us: int = 0
    route_tags: dict[str, str] = field(default_factory=dict)
    # Local learned bindings: "source:fingerprint[:route_id]" -> profile tag
    bindings: dict[str, str] = field(default_factory=dict)
    quarantined: dict[str, dict] = field(default_factory=dict)
    switches: list[dict] = field(default_factory=list)

    def effective_tag(self, route_id: str | None = None) -> str | None:
        if route_id and route_id in self.route_tags:
            return self.route_tags[route_id]
        return self.active_tag


@dataclass(frozen=True)
class ChannelDecision:
    provider: str
    tag: str
    kind: str | None                 # "official" | "third_party" | None (quarantined/legacy)
    display_name: str | None
    pricing_mode: str | None         # "cny_per_official_usd" | "official_cny_table" | "official_usd" | None
    multiplier: Decimal | None       # CNY per $1 official USD (only for cny_per_official_usd)
    model_multipliers: dict[str, Decimal]
    generation: int
    status: str                      # "matched" | "manual" | "default" | "quarantined" | "conflict" | "unconfigured"
    binding_source: str | None
    binding_fingerprint: str | None
    tariff_digest: str | None
    price_digest: str | None
    accounting_fx: Decimal | None    # Only populated for official_usd when CNY budget requires conversion
    fx_as_of: str | None
    conflict_reason: str | None = None
    consent_at: str | None = None

    def multiplier_for(self, model: str | None) -> Decimal | None:
        if self.pricing_mode != "cny_per_official_usd":
            return None
        if model and model in self.model_multipliers:
            return self.model_multipliers[model]
        return self.multiplier

    def to_selection_stamp(self, *, model: str | None = None) -> dict:
        eff_mult = self.multiplier_for(model)
        return {
            "v": 1,
            "tag": self.tag,
            "kind": self.kind,
            "display_name": self.display_name,
            "pricing_mode": self.pricing_mode,
            "generation": self.generation,
            "status": self.status,
            "binding_source": self.binding_source,
            "binding_fingerprint": self.binding_fingerprint,
            "tariff_digest": self.tariff_digest,
            "price_digest": self.price_digest,
            "model": model,
            "multiplier": format(eff_mult, "f") if eff_mult is not None else None,
            "accounting_fx": format(self.accounting_fx, "f") if self.accounting_fx is not None else None,
            "fx_as_of": self.fx_as_of,
            **({"consent_at": self.consent_at} if self.consent_at is not None else {}),
        }


def read_channel_registry(db: sqlite3.Connection | None, provider: str) -> ChannelRegistry:
    reg = ChannelRegistry(provider=provider)
    if db is None:
        return reg
    try:
        rec = read_meta(db, "inventory", chreg_key(provider))
    except (ValueError, KeyError, TypeError):
        return reg
    if not isinstance(rec, dict) or rec.get("v") != 1:
        return reg
    data = rec.get("settings")
    if not isinstance(data, dict) or data.get("format") != "chreg/1":
        return reg
    reg.generation = int(data.get("generation", 0)) if type(data.get("generation")) is int else 0
    reg.active_tag = data.get("active_tag") if isinstance(data.get("active_tag"), str) else None
    reg.active_since_us = int(data.get("active_since_us", 0)) if type(data.get("active_since_us")) is int else 0
    reg.route_tags = {
        k: v for k, v in (data.get("route_tags") or {}).items()
        if isinstance(k, str) and isinstance(v, str)
    }
    reg.bindings = {
        k: v for k, v in (data.get("bindings") or {}).items()
        if isinstance(k, str) and isinstance(v, str)
    }
    reg.quarantined = {
        k: dict(v) for k, v in (data.get("quarantined") or {}).items()
        if isinstance(k, str) and isinstance(v, dict)
    }
    reg.switches = [dict(s) for s in (data.get("switches") or []) if isinstance(s, dict)][-MAX_SWITCHES:]
    return reg


def write_channel_registry(tx, provider: str, reg: ChannelRegistry, *, observed_us: int) -> None:
    switches = list(reg.switches)[-MAX_SWITCHES:]
    quarantined = dict(sorted(
        reg.quarantined.items(), key=lambda kv: kv[1].get("last_us", 0), reverse=True,
    )[:MAX_QUARANTINED])
    bindings = dict(list(reg.bindings.items())[-MAX_BINDINGS:])

    def build(sw, qt, bd):
        return {
            "v": 1,
            "provider": provider,
            "observed_us": observed_us,
            "settings": {
                "format": "chreg/1",
                "provider": provider,
                "generation": reg.generation,
                "active_tag": reg.active_tag,
                "active_since_us": reg.active_since_us,
                "route_tags": dict(reg.route_tags),
                "bindings": bd,
                "quarantined": qt,
                "switches": sw,
            },
        }

    record = build(switches, quarantined, bindings)
    for shrink_sw in (switches, switches[-6:], switches[-2:], []):
        record = build(shrink_sw, quarantined, bindings)
        if len(dump_json(record).encode("utf-8")) <= CHREG_MAX_BYTES:
            break
    while len(dump_json(record).encode("utf-8")) > CHREG_MAX_BYTES and quarantined:
        oldest = min(quarantined, key=lambda k: quarantined[k].get("last_us", 0))
        quarantined.pop(oldest, None)
        record = build([], quarantined, bindings)
    dump_json(record, limit=CHREG_MAX_BYTES)
    tx.put_meta("inventory", chreg_key(provider), record)


def build_tariff_payload(
    provider: str,
    profile: ApiChannelProfile,
    *,
    price_digest: str,
    accounting_fx: Decimal | None = None,
    fx_as_of: str | None = None,
) -> tuple[str, dict]:
    payload = {
        "v": 1,
        "provider": provider,
        "tag": profile.tag,
        "kind": profile.kind,
        "display_name": profile.display_name,
        "pricing_mode": profile.pricing_mode,
        "multiplier": format(profile.multiplier, "f") if profile.multiplier is not None else None,
        "models": {m: format(v, "f") for m, v in sorted(profile.models.items())},
        "price_digest": price_digest,
        "accounting_fx": format(accounting_fx, "f") if accounting_fx is not None else None,
        "fx_as_of": fx_as_of,
    }
    digest = sha256(canonical(payload).encode("utf-8")).hexdigest()
    return digest, payload


def ensure_tariff_and_price_snapshots(
    tx,
    provider: str,
    profile: ApiChannelProfile | None,
    pricing: Pricing,
    *,
    observed_us: int,
    accounting_fx: Decimal | None = None,
    fx_as_of: str | None = None,
) -> tuple[str | None, str]:
    """Idempotently store content-addressed price snapshot and channel tariff (never evicted)."""
    price_payload = pricing.snapshot_payload()
    p_digest = pricing.snapshot_digest()
    p_key = chprice_key(p_digest)
    if read_meta(tx._db, "inventory", p_key) is None:
        rec = {"v": 1, "observed_us": observed_us, "sha256": p_digest, "settings": price_payload}
        dump_json(rec)
        tx.put_meta("inventory", p_key, rec)
    if profile is None:
        return None, p_digest
    t_digest, t_payload = build_tariff_payload(
        provider, profile, price_digest=p_digest, accounting_fx=accounting_fx, fx_as_of=fx_as_of,
    )
    t_key = chtariff_key(t_digest)
    if read_meta(tx._db, "inventory", t_key) is None:
        rec = {"v": 1, "provider": provider, "observed_us": observed_us, "sha256": t_digest, "settings": t_payload}
        dump_json(rec)
        tx.put_meta("inventory", t_key, rec)
    return t_digest, p_digest


def read_tariff(db: sqlite3.Connection | None, digest: str | None) -> dict | None:
    if db is None or not digest:
        return None
    try:
        rec = read_meta(db, "inventory", chtariff_key(digest))
    except (ValueError, KeyError, TypeError):
        return None
    if isinstance(rec, dict) and isinstance(rec.get("settings"), dict):
        return rec["settings"]
    return None


def read_price_snapshot(db: sqlite3.Connection | None, digest: str | None) -> dict | None:
    if db is None or not digest:
        return None
    try:
        rec = read_meta(db, "inventory", chprice_key(digest))
    except (ValueError, KeyError, TypeError):
        return None
    if isinstance(rec, dict) and isinstance(rec.get("settings"), dict):
        return rec["settings"]
    return None


def read_all_claims(db: sqlite3.Connection | None, provider: str | None = None) -> list[dict]:
    if db is None:
        return []
    rows = db.execute(
        "SELECT k, value FROM state_meta WHERE ns='inventory' AND k GLOB 'probe/chclaim-*'",
    ).fetchall()
    claims = []
    for _k, raw in rows:
        try:
            rec = load_json(raw)
        except ValueError:
            continue
        settings = rec.get("settings")
        if not isinstance(settings, dict) or settings.get("format") != "chclaim/1":
            continue
        if provider is not None and settings.get("provider") != provider:
            continue
        claims.append(settings)
    claims.sort(key=lambda c: int(c.get("claimed_at_us", 0)))
    return claims


def read_migration_state(db: sqlite3.Connection | None, provider: str) -> dict:
    if db is None:
        return {}
    try:
        rec = read_meta(db, "inventory", chmig_key(provider))
    except (ValueError, KeyError, TypeError):
        return {}
    if isinstance(rec, dict) and isinstance(rec.get("settings"), dict):
        return rec["settings"]
    return {}


def write_migration_state(tx, provider: str, settings: dict, *, observed_us: int) -> None:
    rec = {"v": 1, "provider": provider, "observed_us": observed_us, "settings": settings}
    dump_json(rec)
    tx.put_meta("inventory", chmig_key(provider), rec)


_OFFICIAL_ENDPOINT_HOSTS = {
    "codex": frozenset({"api.openai.com", "chatgpt.com"}),
    "agy": frozenset({"generativelanguage.googleapis.com", "api.anthropic.com"}),
    "kimi": frozenset({"api.moonshot.cn", "api.kimi.com"}),
    "dsh": frozenset({"api.deepseek.com"}),
    "grok": frozenset({"api.x.ai"}),
}


def is_official_endpoint_identity(provider: str, canonical_identity: str | None) -> bool:
    if not canonical_identity:
        return False
    host = urlsplit(canonical_identity if "://" in canonical_identity else "//" + canonical_identity).hostname
    return host in _OFFICIAL_ENDPOINT_HOSTS.get(provider, ())


def is_third_party_observation(provider: str, observation: ChannelObservation | None) -> bool:
    """True when an observation proves a non-official / third-party API card or endpoint."""
    if observation is None:
        return False
    cat = (observation.category or "").strip().lower()
    if observation.source == "cc_switch":
        if cat in ("custom", "third_party"):
            return True
        if provider in NATIVE_SOURCES and cat != "official":
            return True
        return False
    if observation.source == "endpoint":
        return cat == "custom"
    return False


def validate_channel_observation_compatibility(
    provider: str,
    profile: ApiChannelProfile,
    observation: ChannelObservation | None,
) -> str | None:
    """Reject binding a third-party card or endpoint to an official/multiplier-free profile."""
    if observation is None:
        return None
    if is_third_party_observation(provider, observation):
        if profile.kind == "official" or profile.pricing_mode != "cny_per_official_usd" or profile.multiplier is None:
            return "incompatible_channel_pricing_mode"
    return None


def _cc_switch_consent_details(db: sqlite3.Connection | None) -> tuple[bool, str | None, str | None]:
    if db is None:
        return False, None, None
    try:
        rec = read_meta(db, "inventory", MODEB_INVENTORY_CONFIG)
    except (ValueError, KeyError, TypeError):
        return False, None, None
    if not isinstance(rec, dict):
        return False, None, None
    settings = rec.get("settings") or {}
    scope = settings.get("cc_switch_consent_scope")
    return (
        settings.get("cc_switch_consent") == "yes",
        settings.get("consent_at"),
        scope if isinstance(scope, str) else None,
    )


def _cc_switch_consent(db: sqlite3.Connection | None) -> tuple[bool, str | None]:
    consented, consent_at, _ = _cc_switch_consent_details(db)
    return consented, consent_at


def probe_cc_switch_observation(
    db: sqlite3.Connection | None,
    provider: str,
    *,
    state_root_id: str | None = None,
    cc_db: Path | None = None,
    force_refresh: bool = False,
) -> ChannelObservation | None:
    """Read-only, mtime-cached CC Switch active card fingerprint (zero credentials, zero raw card names)."""
    app_type = CC_SWITCH_APP_TYPES.get(provider)
    if not app_type:
        return None
    if force_refresh and cc_db is None:
        clear_cc_switch_cache()
    consented, consent_at = _cc_switch_consent(db)
    if not consented:
        return None
    target_db = cc_db if cc_db is not None else Path.home() / ".cc-switch" / "cc-switch.db"
    now = time.monotonic()
    try:
        cur_stamps = cc_switch_stamps(target_db)
    except OSError:
        return ChannelObservation(
            source="cc_switch", fingerprint="0" * 64, short_id="conflict",
            consent_at=consent_at, status="conflict", reason="cc_switch_unreadable",
        )
    if cur_stamps.get("db") is None:
        return None
    report = None
    if not force_refresh and cc_db is None:
        with _CC_SWITCH_CACHE_LOCK:
            cached_result = _CC_SWITCH_CACHE.get("result")
            if (cached_result is not None
                    and _CC_SWITCH_CACHE.get("stamps") == cur_stamps
                    and now - float(_CC_SWITCH_CACHE.get("ts") or 0.0) < _CC_SWITCH_CACHE_TTL):
                report = cached_result
    if report is None:
        try:
            report = read_cards(timeout=3.0, db=target_db)
        except OSError:
            return ChannelObservation(
                source="cc_switch", fingerprint="0" * 64, short_id="conflict",
                consent_at=consent_at, status="conflict", reason="cc_switch_unreadable",
            )
        if (cc_db is None and isinstance(report, dict) and report.get("status") == "ok"
                and not report.get("wal_write_active")):
            # Cache against post-read stamp to eliminate pre-read race windows.
            with _CC_SWITCH_CACHE_LOCK:
                _CC_SWITCH_CACHE.update(ts=now, stamps=report.get("after") or cur_stamps, result=report)
        elif cc_db is None and isinstance(report, dict) and report.get("wal_write_active"):
            clear_cc_switch_cache()
    if not isinstance(report, dict):
        return ChannelObservation(
            source="cc_switch", fingerprint="0" * 64, short_id="conflict",
            consent_at=consent_at, status="conflict", reason="cc_switch_unreadable",
        )
    if report.get("status") != "ok":
        reason = str(report.get("reason") or report.get("status") or "cc_switch_error")
        if reason in ("missing", "not_found", "absent"):
            return None
        return ChannelObservation(
            source="cc_switch", fingerprint="0" * 64, short_id="conflict",
            consent_at=consent_at, status="conflict", reason=f"cc_switch_{reason}",
        )
    family_cards = [c for c in report.get("cards", ()) if c.get("app_type") == app_type]
    current_ids = current_card_ids(family_cards)
    if not current_ids:
        return None
    if len(current_ids) > 1:
        return ChannelObservation(
            source="cc_switch", fingerprint="0" * 64, short_id="conflict",
            consent_at=consent_at, status="conflict", reason="cc_switch_ambiguous_current_cards",
        )
    active_id = next(iter(current_ids))
    active_card = next((c for c in family_cards if c.get("card_id") == active_id), None)
    salt = state_root_id or state_root_salt(db)
    fp = channel_fingerprint(salt, provider, "cc_switch", f"{app_type}:{active_id}")
    cat = active_card.get("category") if isinstance(active_card, dict) and isinstance(active_card.get("category"), str) else None
    from .provider_bindings import _max_stamp_mtime_us

    return ChannelObservation(source="cc_switch", fingerprint=fp, short_id=fp[:10], category=cat,
                              consent_at=consent_at, cc_db_mtime_us=_max_stamp_mtime_us(report.get("after") or cur_stamps))


def probe_native_endpoint_observation(
    provider: str,
    *,
    state_root_id: str,
    env: dict[str, str] | None = None,
) -> ChannelObservation | None:
    """Read non-secret endpoint host/prefix from native CLI config/env (never reads API keys)."""
    eff_env = env if env is not None else os.environ
    raw_url: str | None = None
    if provider == "grok":
        raw_url = eff_env.get("GROK_BASE_URL") or eff_env.get("XAI_BASE_URL") or eff_env.get("OPENAI_BASE_URL")
        if not raw_url:
            grok_home = Path(eff_env.get("GROK_HOME") or Path(eff_env.get("HOME") or Path.home()) / ".grok")
            for rel in ("settings.json", "config.json"):
                cfg_path = grok_home / rel
                try:
                    if cfg_path.is_file():
                        data = json.loads(cfg_path.read_text("utf-8"))
                        if isinstance(data, dict):
                            for key in ("baseUrl", "base_url", "apiBaseUrl", "endpoint"):
                                if isinstance(data.get(key), str) and data[key].strip():
                                    raw_url = data[key].strip()
                                    break
                except (OSError, ValueError):
                    pass
                if raw_url:
                    break
    elif provider == "dsh":
        raw_url = eff_env.get("DEEPSEEK_BASE_URL") or eff_env.get("DSH_BASE_URL")
    elif provider == "codex":
        raw_url = eff_env.get("OPENAI_BASE_URL") or eff_env.get("CODEX_BASE_URL")
        if not raw_url:
            import tomllib

            codex_home = Path(eff_env.get("CODEX_HOME") or Path(eff_env.get("HOME") or Path.home()) / ".codex")
            cfg_path = codex_home / "config.toml"
            try:
                if cfg_path.is_file():
                    data = tomllib.loads(cfg_path.read_text("utf-8"))
                    if isinstance(data, dict):
                        if isinstance(data.get("base_url"), str) and data["base_url"].strip():
                            raw_url = data["base_url"].strip()
                        else:
                            mp_name = data.get("model_provider")
                            mp_map = data.get("model_providers")
                            if (isinstance(mp_name, str) and isinstance(mp_map, dict)
                                    and isinstance(mp_entry := mp_map.get(mp_name), dict)
                                    and isinstance(mp_entry.get("base_url"), str)
                                    and mp_entry["base_url"].strip()):
                                raw_url = mp_entry["base_url"].strip()
            except (OSError, ValueError):
                pass
    elif provider == "agy":
        raw_url = eff_env.get("AGY_BASE_URL") or eff_env.get("ANTHROPIC_BASE_URL") or eff_env.get("GEMINI_API_BASE_URL")
    elif provider == "kimi":
        raw_url = eff_env.get("KIMI_BASE_URL")
    canon = canonical_endpoint_identity(raw_url)
    if not canon:
        return None
    fp = channel_fingerprint(state_root_id, provider, "endpoint", canon)
    cat = "official" if is_official_endpoint_identity(provider, canon) else "custom"
    return ChannelObservation(source="endpoint", fingerprint=fp, short_id=fp[:10], category=cat)


def _binding_key(source: str, fp: str, route_id: str | None = None) -> str:
    return f"{source}:{fp}:{route_id}" if route_id else f"{source}:{fp}"


def _match_observation(
    obs: ChannelObservation,
    channels: ProviderApiChannels,
    reg: ChannelRegistry,
    route_id: str | None,
) -> list[str]:
    matched: list[str] = []
    # Check policy-declared bindings first (route-specific then global).
    for tag, prof in channels.profiles.items():
        for b in prof.bindings:
            if b.source == obs.source and b.fingerprint == obs.fingerprint and b.route_id in (None, route_id):
                if tag not in matched:
                    matched.append(tag)
    # Check local learned bindings in chreg.
    for key in (_binding_key(obs.source, obs.fingerprint, route_id), _binding_key(obs.source, obs.fingerprint, None)):
        target = reg.bindings.get(key)
        if target and target in channels.profiles and target not in matched:
            matched.append(target)
    return matched


def _profile_to_decision(
    provider: str,
    profile: ApiChannelProfile,
    *,
    generation: int,
    status: str,
    binding_source: str | None,
    binding_fingerprint: str | None,
    pricing: Pricing | None,
    needs_cny_fx: bool,
) -> ChannelDecision:
    accounting_fx: Decimal | None = None
    fx_as_of: str | None = None
    if profile.pricing_mode == "official_usd" and needs_cny_fx and pricing is not None:
        accounting_fx = pricing.preferences.fx.usd_to_cny
        fx_as_of = pricing.preferences.fx.as_of
    p_digest = pricing.snapshot_digest() if pricing is not None else None
    t_digest = None
    if p_digest is not None:
        t_digest, _ = build_tariff_payload(
            provider, profile, price_digest=p_digest, accounting_fx=accounting_fx, fx_as_of=fx_as_of,
        )
    return ChannelDecision(
        provider=provider,
        tag=profile.tag,
        kind=profile.kind,
        display_name=profile.display_name,
        pricing_mode=profile.pricing_mode,
        multiplier=profile.multiplier,
        model_multipliers=dict(profile.models),
        generation=generation,
        status=status,
        binding_source=binding_source,
        binding_fingerprint=binding_fingerprint,
        tariff_digest=t_digest,
        price_digest=p_digest,
        accounting_fx=accounting_fx,
        fx_as_of=fx_as_of,
    )


def resolve_dispatch_channel(
    db: sqlite3.Connection | None,
    policy: Policy | None,
    provider: str,
    *,
    route_id: str | None = None,
    observations: tuple[ChannelObservation, ...] | list[ChannelObservation] | None = None,
    pricing: Pricing | None = None,
    probe_cc_switch: bool = False,
) -> ChannelDecision:
    """Resolve the active PAYG API channel with strict conflict detection & CC Switch tracking."""
    reg = read_channel_registry(db, provider)
    channels = policy.api_channels.get(provider) if policy is not None else None
    budget = policy.budget.get(provider) if policy is not None else None
    needs_cny_fx = bool(budget and any(lim.currency == "CNY" for lim in budget.cash_limits().values()))

    if channels is None or not channels.profiles:
        p_digest = pricing.snapshot_digest() if pricing is not None else None
        return ChannelDecision(
            provider=provider, tag=f"{provider}-legacy", kind=None, display_name=None,
            pricing_mode=None, multiplier=None, model_multipliers={}, generation=reg.generation,
            status="unconfigured", binding_source=None, binding_fingerprint=None,
            tariff_digest=None, price_digest=p_digest, accounting_fx=None, fx_as_of=None,
        )

    obs_list = list(observations) if observations is not None else []
    if observations is None and probe_cc_switch:
        cc_obs = probe_cc_switch_observation(db, provider)
        if cc_obs is not None:
            obs_list.append(cc_obs)

    # Evaluate every observation and detect contradictions (never silently swallow a conflict!).
    resolved_by_obs: list[tuple[ChannelObservation, str]] = []
    unbound_obs: list[ChannelObservation] = []
    for obs in obs_list:
        if obs.status == "conflict":
            return ChannelDecision(
                provider=provider, tag=f"{UNBOUND_PREFIX}{provider}:{obs.short_id}",
                kind=None, display_name=None, pricing_mode=None, multiplier=None, model_multipliers={},
                generation=reg.generation, status="conflict", binding_source=obs.source,
                binding_fingerprint=None, tariff_digest=None,
                price_digest=pricing.snapshot_digest() if pricing else None,
                accounting_fx=None, fx_as_of=None,
                conflict_reason=obs.reason or "observation_conflict",
                consent_at=obs.consent_at,
            )
        if obs.status != "ok":
            continue
        hits = _match_observation(obs, channels, reg, route_id)
        if len(hits) > 1:
            return ChannelDecision(
                provider=provider, tag=f"{UNBOUND_PREFIX}{provider}:{obs.short_id}",
                kind=None, display_name=None, pricing_mode=None, multiplier=None, model_multipliers={},
                generation=reg.generation, status="conflict", binding_source=obs.source,
                binding_fingerprint=obs.fingerprint, tariff_digest=None,
                price_digest=pricing.snapshot_digest() if pricing else None,
                accounting_fx=None, fx_as_of=None,
                conflict_reason=f"ambiguous_binding:{','.join(sorted(hits))}",
                consent_at=obs.consent_at,
            )
        elif len(hits) == 1:
            resolved_by_obs.append((obs, hits[0]))
        else:
            unbound_obs.append(obs)

    distinct_tags = {tag for _, tag in resolved_by_obs}
    if len(distinct_tags) > 1:
        lead_obs = resolved_by_obs[0][0]
        return ChannelDecision(
            provider=provider, tag=f"{UNBOUND_PREFIX}{provider}:{lead_obs.short_id}",
            kind=None, display_name=None, pricing_mode=None, multiplier=None, model_multipliers={},
            generation=reg.generation, status="conflict", binding_source=lead_obs.source,
            binding_fingerprint=lead_obs.fingerprint, tariff_digest=None,
            price_digest=pricing.snapshot_digest() if pricing else None,
            accounting_fx=None, fx_as_of=None,
            conflict_reason=f"conflicting_evidence:{','.join(sorted(distinct_tags))}",
            consent_at=lead_obs.consent_at,
        )

    # An active observed CC Switch card with no binding MUST ALWAYS quarantine — even if only
    # one profile is configured and no bindings exist yet — so a new/unverified card never
    # silently inherits an unrelated profile's pricing terms!
    unbound_cc = next((obs for obs in unbound_obs if obs.source == "cc_switch"), None)
    if unbound_cc is not None:
        return ChannelDecision(
            provider=provider, tag=f"{UNBOUND_PREFIX}{provider}:{unbound_cc.short_id}",
            kind=None, display_name=None, pricing_mode=None, multiplier=None, model_multipliers={},
            generation=reg.generation, status="quarantined", binding_source=unbound_cc.source,
            binding_fingerprint=unbound_cc.fingerprint, tariff_digest=None,
            price_digest=pricing.snapshot_digest() if pricing else None,
            accounting_fx=None, fx_as_of=None,
            consent_at=unbound_cc.consent_at,
        )

    if len(distinct_tags) == 1:
        obs, tag = resolved_by_obs[0]
        dec = _profile_to_decision(
            provider, channels.profiles[tag], generation=reg.generation, status="matched",
            binding_source=obs.source, binding_fingerprint=obs.fingerprint,
            pricing=pricing, needs_cny_fx=needs_cny_fx,
        )
        return ChannelDecision(**{**dec.__dict__, "consent_at": obs.consent_at})

    # Any other unbound active observation (e.g. non-secret custom endpoint URL) also quarantines
    # whenever it does not match a known binding!
    if unbound_obs:
        obs = unbound_obs[0]
        return ChannelDecision(
            provider=provider, tag=f"{UNBOUND_PREFIX}{provider}:{obs.short_id}",
            kind=None, display_name=None, pricing_mode=None, multiplier=None, model_multipliers={},
            generation=reg.generation, status="quarantined", binding_source=obs.source,
            binding_fingerprint=obs.fingerprint, tariff_digest=None,
            price_digest=pricing.snapshot_digest() if pricing else None,
            accounting_fx=None, fx_as_of=None,
            consent_at=obs.consent_at,
        )

    # Fallback: manual chreg selection -> policy default_tag -> sole declared profile.
    manual_tag = reg.effective_tag(route_id)
    if manual_tag and manual_tag in channels.profiles:
        return _profile_to_decision(
            provider, channels.profiles[manual_tag], generation=reg.generation, status="manual",
            binding_source="manual", binding_fingerprint=None, pricing=pricing, needs_cny_fx=needs_cny_fx,
        )
    if channels.default_tag and channels.default_tag in channels.profiles:
        return _profile_to_decision(
            provider, channels.profiles[channels.default_tag], generation=reg.generation, status="default",
            binding_source="policy_default", binding_fingerprint=None, pricing=pricing, needs_cny_fx=needs_cny_fx,
        )
    if len(channels.profiles) == 1:
        sole = next(iter(channels.profiles.values()))
        return _profile_to_decision(
            provider, sole, generation=reg.generation, status="default",
            binding_source="sole_profile", binding_fingerprint=None, pricing=pricing, needs_cny_fx=needs_cny_fx,
        )
    return ChannelDecision(
        provider=provider, tag=f"{UNBOUND_PREFIX}{provider}:unassigned",
        kind=None, display_name=None, pricing_mode=None, multiplier=None, model_multipliers={},
        generation=reg.generation, status="quarantined", binding_source=None, binding_fingerprint=None,
        tariff_digest=None, price_digest=pricing.snapshot_digest() if pricing else None,
        accounting_fx=None, fx_as_of=None,
    )


def record_quarantine_hit(tx, decision: ChannelDecision, *, now_us: int) -> None:
    if decision.status not in ("quarantined", "conflict"):
        return
    reg = read_channel_registry(tx._db, decision.provider)
    bucket = reg.quarantined.get(decision.tag) or {
        "first_us": now_us, "last_us": now_us, "count": 0,
        "source": decision.binding_source, "fingerprint": decision.binding_fingerprint,
        "status": decision.status, "reason": decision.conflict_reason,
    }
    bucket["last_us"] = max(int(bucket.get("last_us", 0)), now_us)
    bucket["count"] = int(bucket.get("count", 0)) + 1
    reg.quarantined[decision.tag] = bucket
    write_channel_registry(tx, decision.provider, reg, observed_us=now_us)


def _sync_channel_binding(tx, provider, tag, observation, observed_us):
    from .provider_bindings import bump_binding_generation, probe_live_cc_switch

    card_fp = observation.fingerprint if observation and observation.source == "cc_switch" else None
    mtime = observation.cc_db_mtime_us if card_fp else None
    if not mtime and (card_fp or observation is None):
        # A manually supplied fingerprint does not prove which card the DB timestamp belongs to.
        live = probe_live_cc_switch(tx._db, force_refresh=True)
        card = live.active_cards.get(provider)
        if (live.status == "ok" and provider not in live.ambiguous_providers and card
                and (card.card_fp == card_fp or (observation is None and card.mode_hint == "payg"))):
            card_fp, mtime = card.card_fp, live.db_mtime_us
    card_fields = {"cc_card_fp": card_fp, "cc_db_mtime_us": mtime} if card_fp else {}
    bump_binding_generation(tx, provider, observed_us=observed_us, billing_model="payg",
                            api_channel_tag=tag, **card_fields)


def switch_channel(
    tx,
    policy: Policy,
    provider: str,
    target_tag: str,
    *,
    expected_generation: int | None = None,
    route_id: str | None = None,
    bind_observation: ChannelObservation | None = None,
    now_us: int | None = None,
) -> tuple[ChannelRegistry, str | None]:
    """Update active manual channel and/or bind a fingerprint; returns (registry, error_code)."""
    if not _valid_route_id(route_id):
        return read_channel_registry(tx._db, provider), "invalid_route_id"
    channels = policy.api_channels.get(provider)
    if channels is None or target_tag not in channels.profiles:
        return read_channel_registry(tx._db, provider), "unknown_channel_tag"
    profile = channels.profiles[target_tag]
    if compat_err := validate_channel_observation_compatibility(provider, profile, bind_observation):
        return read_channel_registry(tx._db, provider), compat_err
    reg = read_channel_registry(tx._db, provider)
    if expected_generation is not None and reg.generation != expected_generation:
        return reg, "stale_generation"
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    prev = reg.effective_tag(route_id)
    reg.generation += 1
    if route_id:
        reg.route_tags[route_id] = target_tag
    else:
        reg.active_tag = target_tag
        reg.active_since_us = ts
    if bind_observation is not None:
        reg.bindings[_binding_key(bind_observation.source, bind_observation.fingerprint, route_id)] = target_tag
    reg.switches.append({
        "at_us": ts, "from": prev, "to": target_tag, "route_id": route_id,
        "bound_source": bind_observation.source if bind_observation else None,
    })
    write_channel_registry(tx, provider, reg, observed_us=ts)
    _sync_channel_binding(tx, provider, target_tag, bind_observation, ts)
    return reg, None


def bind_channel_fingerprint(
    tx,
    policy: Policy,
    provider: str,
    target_tag: str,
    observation: ChannelObservation,
    *,
    expected_generation: int | None = None,
    route_id: str | None = None,
    now_us: int | None = None,
) -> tuple[ChannelRegistry, str | None]:
    """Bind a detected CC Switch / endpoint fingerprint to a declared channel profile."""
    if not _valid_route_id(route_id):
        return read_channel_registry(tx._db, provider), "invalid_route_id"
    if observation.status != "ok":
        return read_channel_registry(tx._db, provider), "observation_conflict"
    channels = policy.api_channels.get(provider)
    if channels is None or target_tag not in channels.profiles:
        return read_channel_registry(tx._db, provider), "unknown_channel_tag"
    profile = channels.profiles[target_tag]
    if compat_err := validate_channel_observation_compatibility(provider, profile, observation):
        return read_channel_registry(tx._db, provider), compat_err
    # Re-verify CC Switch consent & consent_at inside write tx when binding a live CC Switch observation!
    if observation.source == "cc_switch" and observation.consent_at is not None:
        consented, live_consent_at = _cc_switch_consent(tx._db)
        if not consented or live_consent_at != observation.consent_at:
            return read_channel_registry(tx._db, provider), "cc_switch_consent_changed"
    reg = read_channel_registry(tx._db, provider)
    if expected_generation is not None and reg.generation != expected_generation:
        return reg, "stale_generation"
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    reg.generation += 1
    reg.bindings[_binding_key(observation.source, observation.fingerprint, route_id)] = target_tag
    reg.switches.append({
        "at_us": ts, "action": "bind", "to": target_tag, "route_id": route_id,
        "bound_source": observation.source, "short_id": observation.short_id,
    })
    write_channel_registry(tx, provider, reg, observed_us=ts)
    _sync_channel_binding(tx, provider, target_tag, observation, ts)
    return reg, None


def record_durable_claim(
    tx,
    policy: Policy,
    provider: str,
    bucket: str,
    target_tag: str,
    *,
    multiplier_override: Decimal | None = None,
    expected_generation: int | None = None,
    pricing: Pricing | None = None,
    now_us: int | None = None,
) -> tuple[dict | None, str | None]:
    """Persist an immutable historical claim scoped to verified existing quarantined operations.

    NEVER changes active channel, NEVER retroactively covers future operations reusing the same
    fingerprint, and rejects re-claiming operations that already have an immutable claim!
    """
    if not is_valid_quarantine_bucket(bucket, provider):
        return None, "invalid_quarantine_bucket"
    channels = policy.api_channels.get(provider)
    if channels is None or target_tag not in channels.profiles:
        return None, "unknown_channel_tag"
    reg = read_channel_registry(tx._db, provider)
    if expected_generation is not None and reg.generation != expected_generation:
        return None, "stale_generation"
    prof = channels.profiles[target_tag]
    ts = now_us if now_us is not None else int(datetime.now(UTC).timestamp() * US)
    eff_mult = multiplier_override if multiplier_override is not None else prof.multiplier
    if prof.pricing_mode == "cny_per_official_usd" and eff_mult is None:
        return None, "missing_multiplier"

    # Determine the exact immutable set of currently existing unclaimed quarantined operations for this bucket!
    existing_claims = read_all_claims(tx._db, provider)
    already_claimed_ops: set[str] = set()
    legacy_claimed_bucket = False
    for c in existing_claims:
        if c.get("bucket") != bucket:
            continue
        c_ops = c.get("operation_ids")
        if isinstance(c_ops, list):
            already_claimed_ops.update(str(x) for x in c_ops)
        else:
            legacy_claimed_bucket = True
    if legacy_claimed_bucket:
        return None, "already_claimed"

    op_rows = tx._db.execute(
        "SELECT operation_id FROM operation WHERE provider=? AND json_extract(selection, '$.api_channel.tag')=?",
        (provider, bucket),
    ).fetchall()
    all_bucket_ops = [str(r[0]) for r in op_rows]
    unclaimed_ops = sorted(op_id for op_id in all_bucket_ops if op_id not in already_claimed_ops)
    if all_bucket_ops and not unclaimed_ops:
        return None, "already_claimed"

    eff_pricing = pricing or Pricing(preferences=policy.pricing)
    _, p_digest = ensure_tariff_and_price_snapshots(tx, provider, None, eff_pricing, observed_us=ts)
    acc_fx = eff_pricing.preferences.fx.usd_to_cny if prof.pricing_mode == "official_usd" else None
    models_map = (
        {m: format(v, "f") for m, v in sorted(prof.models.items())}
        if (prof.pricing_mode == "cny_per_official_usd" and multiplier_override is None and prof.models)
        else {}
    )
    claim_body = {
        "format": "chclaim/1",
        "provider": provider,
        "bucket": bucket,
        "target_tag": target_tag,
        "kind": prof.kind,
        "display_name": prof.display_name,
        "pricing_mode": prof.pricing_mode,
        "multiplier": format(eff_mult, "f") if eff_mult is not None else None,
        **({"models": models_map} if models_map else {}),
        **({"accounting_fx": format(acc_fx, "f")} if acc_fx is not None else {}),
        "price_digest": p_digest,
        "operation_ids": unclaimed_ops,
        "cutoff_us": ts,
        "claimed_at_us": ts,
    }
    digest = sha256(canonical(claim_body).encode("utf-8")).hexdigest()
    rec = {"v": 1, "provider": provider, "observed_us": ts, "sha256": digest, "settings": claim_body}
    dump_json(rec)
    tx.put_meta("inventory", chclaim_key(digest), rec)
    # Advance registry generation & mark bucket claimed (does NOT switch active_tag!).
    reg.generation += 1
    if bucket in reg.quarantined:
        reg.quarantined[bucket] = {**reg.quarantined[bucket], "claimed_to": target_tag, "claim_digest": digest}
    write_channel_registry(tx, provider, reg, observed_us=ts)
    return {**claim_body, "digest": digest, "generation": reg.generation}, None


def channel_projection(
    db: sqlite3.Connection | None,
    policy: Policy | None,
    *,
    providers: tuple[str, ...] | list[str] | None = None,
    extra_providers: tuple[str, ...] | list[str] | set[str] | None = None,
    pricing: Pricing | None = None,
    probe_cc_switch: bool = False,
) -> dict[str, dict]:
    """Read-only public projection for control-plane/1 `api_channels`."""
    if policy is None:
        return {}
    extras = set(extra_providers or ())
    base_scope = list(providers) if providers is not None else list(policy.api_channels.keys())
    for ep in sorted(extras):
        if ep not in base_scope:
            base_scope.append(ep)
    out: dict[str, dict] = {}
    for prov in base_scope:
        channels = policy.api_channels.get(prov)
        if channels is None:
            if prov not in extras:
                continue
            reg = read_channel_registry(db, prov)
            cc_obs = probe_cc_switch_observation(db, prov) if probe_cc_switch else None
            claims = read_all_claims(db, prov)
            claimed_buckets = {c.get("bucket") for c in claims}
            quarantined_list = [
                {
                    "bucket": b_key,
                    "count": int(b_val.get("count", 0)),
                    "source": b_val.get("source"),
                    "status": b_val.get("status", "quarantined"),
                    "reason": b_val.get("reason"),
                }
                for b_key, b_val in reg.quarantined.items()
                if b_key not in claimed_buckets
            ]
            out[prov] = {
                "generation": reg.generation,
                "active_tag": (
                    f"{UNBOUND_PREFIX}{prov}:{cc_obs.short_id}"
                    if (cc_obs is not None and cc_obs.status == "ok")
                    else f"{prov}-unconfigured"
                ),
                "active_kind": None,
                "active_display_name": None,
                "active_pricing_mode": None,
                "active_multiplier": None,
                "binding_state": "conflict" if (cc_obs is not None and cc_obs.status == "conflict") else "unconfigured",
                "binding_source": cc_obs.source if cc_obs is not None else None,
                "conflict_reason": cc_obs.reason if (cc_obs is not None and cc_obs.status == "conflict") else None,
                "profiles": [],
                "quarantined": quarantined_list,
            }
            continue
        reg = read_channel_registry(db, prov)
        decision = resolve_dispatch_channel(db, policy, prov, pricing=pricing, probe_cc_switch=probe_cc_switch)
        claims = read_all_claims(db, prov)
        claimed_buckets = {c.get("bucket") for c in claims}
        quarantined_list = [
            {
                "bucket": b_key,
                "count": int(b_val.get("count", 0)),
                "source": b_val.get("source"),
                "status": b_val.get("status", "quarantined"),
                "reason": b_val.get("reason"),
            }
            for b_key, b_val in reg.quarantined.items()
            if b_key not in claimed_buckets
        ]
        profiles_list = []
        for tag, prof in channels.profiles.items():
            bound = bool(prof.bindings) or any(v == tag for v in reg.bindings.values())
            profiles_list.append({
                "tag": tag,
                "kind": prof.kind,
                "display_name": prof.display_name,
                "pricing_mode": prof.pricing_mode,
                "multiplier": format(prof.multiplier, "f") if prof.multiplier is not None else None,
                "bound": bound,
                "is_default": channels.default_tag == tag,
            })
        out[prov] = {
            "generation": reg.generation,
            "active_tag": decision.tag,
            "active_kind": decision.kind,
            "active_display_name": decision.display_name,
            "active_pricing_mode": decision.pricing_mode,
            "active_multiplier": format(decision.multiplier, "f") if decision.multiplier is not None else None,
            "binding_state": decision.status,
            "binding_source": decision.binding_source,
            "conflict_reason": decision.conflict_reason,
            "profiles": profiles_list,
            "quarantined": quarantined_list,
        }
    return out
