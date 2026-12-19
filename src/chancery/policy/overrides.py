"""Temporary restrictions for new operations and admission previews only."""

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import time

from chancery.agents.subject import KNOWN_ORIGINS, model_origin
from chancery.common import ToolError, utc_microseconds
from chancery.state.modeb_schema import load_json, validate_meta
from .presentation import quote_excerpt
from .combinations import Combination, PROVIDERS
from .config import Concurrency, InvalidPolicy, POSTURE_TIERS, Posture, ProviderConcurrency


EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MAX_US = utc_microseconds(datetime.max.replace(tzinfo=UTC))
KINDS = ("deny", "posture", "concurrency_cap")


def clock_us():
    return time.time_ns() // 1000


def _stamp(value):
    return (EPOCH + timedelta(microseconds=value)).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class OriginDeny(Combination):
    model_origin: str = ""
    catalog_path: Path | None = None

    def matches(self, provider, model, effort, service_tier=None):
        return (super().matches(provider, model, effort, service_tier)
                and model_origin(model, provider, override_path=self.catalog_path) == self.model_origin)


def validate_rule(value):
    """Additional kind-specific invariants for the Mode B metadata registry."""
    kind = value["kind"]
    across = kind == "deny" and "model_origin" in value and value["provider"] == "*"
    if (kind not in KINDS or not across and value["provider"] not in PROVIDERS
            or not value["created_us"] < value["expires_us"] <= MAX_US
            or "revoked_us" in value and not value["created_us"] <= value["revoked_us"] <= MAX_US):
        raise ValueError("Invalid override kind, provider or interval")
    fields = value.keys() - {"kind", "provider", "v", "created_us", "expires_us", "revoked_us"}
    if kind == "deny":
        if "model_origin" in value and value["model_origin"] not in KNOWN_ORIGINS:
            raise ValueError("Unknown model origin")
        if "note" in value and not value["note"].strip():
            raise ValueError("Empty note")
        selectors = {k: value[k] for k in fields - {"model_origin", "note"}}
        Combination.parse({"provider": PROVIDERS[0] if across else value["provider"], **selectors})
    elif kind == "posture":
        if fields != {"tier"} or value["tier"] not in POSTURE_TIERS[1:]:
            raise ValueError("A posture override requires --tier balanced or conserve")
    elif fields != {"max_active"}:
        raise ValueError("A concurrency_cap override requires only --max-active N")


def describe(key, value, now):
    revoked = value.get("revoked_us")
    status = "revoked" if revoked is not None else "active" if now < value["expires_us"] else "expired"
    return {
        "id": key.removeprefix("override/"), "status": status,
        **{k: v for k, v in value.items() if not k.endswith("_us") and k != "v"},
        **({"note": quote_excerpt(value["note"], 240, quoted=False)} if "note" in value else {}),
        "created_at": _stamp(value["created_us"]), "expires_at": _stamp(value["expires_us"]),
        "remaining_seconds": (value["expires_us"] - now + 999_999) // 1_000_000 if status == "active" else 0,
        **({"revoked_at": _stamp(revoked)} if revoked is not None else {}),
    }


def rule_text(rule):
    selection = " ".join(f"{key}={json.dumps(rule[key], ensure_ascii=False)}"
                         for key in ("model", "effort", "tier", "max_active", "model_origin", "note") if key in rule)
    return (f"{rule.get('id', '-')} {rule['status']} {rule['kind']} {rule['provider']} {selection} "
            f"until {rule['expires_at']} ({rule['remaining_seconds']}s remaining)")


def rules(db, now, *, history=False):
    query = "SELECT k,value FROM state_meta WHERE ns='policy' AND k GLOB 'override/*'"
    if not history:
        query += " AND json_extract(value,'$.revoked_us') IS NULL AND json_extract(value,'$.expires_us')>?"
    try:
        return tuple(describe(key, validate_meta("policy", key, load_json(raw)), now)
                     for key, raw in db.execute(query + " ORDER BY k", () if history else (now,)))
    except ValueError as exc:
        raise ToolError("policy_unavailable", "Invalid temporary rule metadata.", reason="invalid_override") from exc


def _rank(posture):
    return POSTURE_TIERS.index(posture.tier if posture else "balanced")


def check_tightening(policy, rule):
    """Check the effective policy under the same lease as publication/admission."""
    name = rule["provider"]
    if rule["kind"] == "posture":
        if POSTURE_TIERS.index(rule["tier"]) <= _rank(policy.posture.get(name)):
            raise InvalidPolicy("Choose a stricter posture than the current tier (unspecified means balanced).")
    if rule["kind"] == "concurrency_cap":
        config = policy.concurrency
        pool = config.providers.get(name) if config else None
        bounds = (policy.max_active, config.max_open if config else None, pool.max_active if pool else None)
        if any(bound is not None and rule["max_active"] > bound for bound in bounds):
            raise InvalidPolicy("--max-active cannot exceed the current limit.")


def restrict(policy, active, *, catalog_path=None):
    """Intersect with current permanent settings, even if they changed after add."""
    if not active:
        return policy
    denied, posture, config = list(policy.deny), dict(policy.posture), policy.concurrency
    for rule in active:
        name = rule["provider"]
        if rule["kind"] == "deny":
            if origin := rule.get("model_origin"):
                denied.extend(OriginDeny(provider, rule.get("model"), rule.get("effort"), model_origin=origin,
                                         catalog_path=catalog_path)
                              for provider in (PROVIDERS if name == "*" else (name,)))
            else:
                denied.append(Combination(name, rule.get("model"), rule.get("effort")))
        elif rule["kind"] == "posture":
            previous = posture.get(name)
            if POSTURE_TIERS.index(rule["tier"]) > _rank(previous):
                posture[name] = Posture(rule["tier"], previous.note if previous else None)
        else:
            config = config or Concurrency(None, {})
            pool = config.providers.get(name)
            limit = rule["max_active"]
            if pool is not None:
                limit = min(limit, pool.max_active)
            # Burst must not let the next caller exceed this temporary ceiling.
            config = replace(config, providers={**config.providers, name: ProviderConcurrency(limit)})
    return replace(policy, deny=tuple(dict.fromkeys(denied)), posture=posture, concurrency=config)


def admission_view(snapshot, db, *, now=None):
    active = rules(db, clock_us() if now is None else now)
    if not active:
        return snapshot
    document = restrict(snapshot.document, active, catalog_path=snapshot.catalog_path)
    return replace(snapshot, document=document, overrides=active)
