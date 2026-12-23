"""Multi-subscription tag identity, salted fingerprinting, quarantine & claim.

Implements v5 Section 2.2-2.3 on mode-b/2 without modifying modeb_schema.py:
  - Registry persisted at ns='inventory', k='probe/subreg-<provider>' (<= 8 KiB)
  - Zero PII persisted: raw account identifiers are hashed locally with state_root_id salt
  - Three-layer isolation:
      1) Salted native account_fingerprint auto-match
      2) Explicit manual / route active tag switching
      3) Unrecognized fingerprint or conflicting plan_tier -> untagged:<provider>:<short> quarantine
         with lossless bucket claim + alias resolution for historical call records
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from hashlib import sha256
import re

from chancery.common import ToolError, utc_microseconds
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state.modeb_schema import dump_json, read_meta

from . import tag_history


SUBREG_MAX_BYTES = 8192
MAX_SWITCHES = 16
MAX_UNTAGGED = 8
MAX_ALIASES = 32
MAX_FINGERPRINTS = 24

UNTAGGED_PREFIX = "untagged:"
TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_+.~-]{0,63}$")
UNTAGGED_RE = re.compile(r"^untagged:[a-z0-9_-]{1,24}:[A-Za-z0-9_.-]{1,32}$")
_SLUG_RE = re.compile(r"[^a-z0-9]+")


def subreg_key(provider: str) -> str:
    return f"probe/subreg-{provider}"


def is_untagged(tag: str | None) -> bool:
    return isinstance(tag, str) and tag.startswith(UNTAGGED_PREFIX)


def validate_tag(tag: str, *, allow_untagged: bool = False) -> str:
    if not isinstance(tag, str) or not tag:
        raise ToolError("invalid_subscription_tag", "Subscription tag must be a non-empty string.")
    if allow_untagged and UNTAGGED_RE.fullmatch(tag):
        return tag
    if TAG_RE.fullmatch(tag):
        return tag
    raise ToolError("invalid_subscription_tag", f"Invalid subscription tag: {tag!r}")


def slugify_subscription_tag(display_name: str) -> str:
    """Derive a valid backend tag slug from a human display_name without mangling literal hyphens.

    Note: slugification is strictly one-way (storage key only). UI/CLI must always render the
    configured `display_name` verbatim (or fall back to `tag` verbatim) and never reverse `-` to spaces.
    """
    if not isinstance(display_name, str) or not display_name.strip():
        raise ToolError("invalid_subscription_tag", "Display name must be a non-empty string.")
    # Collapse whitespace runs into a single hyphen while keeping existing hyphens intact.
    collapsed = re.sub(r"\s+", "-", display_name.strip())
    cleaned = re.sub(r"[^A-Za-z0-9_+.~-]+", "-", collapsed)
    cleaned = re.sub(r"-{2,}", "-", cleaned).strip("-.+_~")
    if not cleaned:
        raise ToolError(
            "invalid_subscription_tag",
            f"Cannot derive an ASCII subscription tag slug from {display_name!r}; specify an explicit tag ID.",
        )
    slug = cleaned[:64]
    return validate_tag(slug, allow_untagged=False)


def account_fingerprint(state_root_id: str | None, provider: str, raw_account_id: str | None) -> str | None:
    """Compute a non-reversible, state-root-salted account fingerprint (never persists raw PII)."""
    if not state_root_id or not isinstance(raw_account_id, str):
        return None
    normalized = raw_account_id.strip().lower()
    if not normalized:
        return None
    return sha256(f"chancery-acct-fp/v1\0{state_root_id}\0{provider}\0{normalized}".encode("utf-8")).hexdigest()


def _normalize_plan(raw: object) -> str | None:
    if not isinstance(raw, str):
        return None
    text = raw.strip().lower()
    if not text or len(text) > 64:
        return None
    for prefix in ("google ai ", "chatgpt ", "chatgpt-"):
        if text.startswith(prefix):
            text = text.removeprefix(prefix).strip()
    slug = _SLUG_RE.sub("_", text).strip("_")
    return slug or None


def plan_compatible(configured: str | None, observed: str | None) -> bool:
    """Match subscriptions.plan_evidence(): configured plan may refine generic observed tier (e.g. ultra_5x >= ultra)."""
    cfg = _normalize_plan(configured)
    obs = _normalize_plan(observed)
    if not cfg or not obs:
        return True
    return cfg == obs or cfg.startswith(obs + "_")


def _first_nonempty_str(mapping: object, keys: tuple[str, ...]) -> str | None:
    if not isinstance(mapping, dict):
        return None
    for key in keys:
        val = mapping.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def extract_native_identity(
    provider: str,
    payload: object,
    *,
    selected_limits: dict | None = None,
) -> tuple[str | None, str | None]:
    """Extract ephemeral (raw_account_id, observed_tier) from a native quota response.

    raw_account_id is ephemeral and must ONLY be passed to account_fingerprint() — never logged or stored.
    """
    if not isinstance(payload, dict):
        return None, None

    if provider == "codex":
        acct = payload.get("account") if isinstance(payload.get("account"), dict) else {}
        limits_map = payload.get("rateLimitsByLimitId") if isinstance(payload.get("rateLimitsByLimitId"), dict) else {}
        by_codex = limits_map.get("codex") if isinstance(limits_map.get("codex"), dict) else {}
        fallback = payload.get("rateLimits") if isinstance(payload.get("rateLimits"), dict) else {}
        limits = selected_limits if isinstance(selected_limits, dict) and selected_limits else (by_codex or fallback)
        raw_id = (
            _first_nonempty_str(limits, ("accountId", "account_id"))
            or _first_nonempty_str(payload, ("accountId", "account_id", "userId", "user_id", "email", "orgId"))
            or _first_nonempty_str(acct, ("id", "accountId", "email", "orgId"))
        )
        tier = _normalize_plan(
            _first_nonempty_str(limits, ("planType", "plan_type", "plan"))
            or _first_nonempty_str(payload, ("planType", "plan_type", "plan"))
        )
        return raw_id, tier

    if provider == "agy":
        cmd = payload.get("command") if isinstance(payload.get("command"), dict) else {}
        data = cmd.get("data") if isinstance(cmd.get("data"), dict) else {}
        acct = data.get("account") if isinstance(data.get("account"), dict) else (
            data.get("user") if isinstance(data.get("user"), dict) else {}
        )
        raw_id = (
            _first_nonempty_str(acct, ("id", "account_id", "email", "user_id"))
            or _first_nonempty_str(data, ("account_id", "accountId", "email", "user_id", "user_email"))
        )
        tier = _normalize_plan(
            _first_nonempty_str(data, ("plan_tier", "planTier", "tier", "plan", "subscription_tier"))
            or _first_nonempty_str(acct, ("plan_tier", "tier", "plan"))
        )
        return raw_id, tier

    if provider == "kimi":
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        user = data.get("user") if isinstance(data.get("user"), dict) else {}
        raw_id = (
            _first_nonempty_str(user, ("id", "userId", "uid", "email"))
            or _first_nonempty_str(data, ("accountId", "account_id", "userId", "uid"))
        )
        tier = _normalize_plan(
            _first_nonempty_str(data, ("plan", "tier", "membership"))
            or _first_nonempty_str(user, ("plan", "tier", "membership"))
        )
        return raw_id, tier

    return None, None


@dataclass(frozen=True)
class TagRegistry:
    provider: str
    generation: int = 0
    active_tag: str | None = None
    active_since_us: int | None = None
    route_tags: dict[str, str] = field(default_factory=dict)
    fingerprints: dict[str, str] = field(default_factory=dict)
    untagged_buckets: dict[str, dict] = field(default_factory=dict)
    tag_aliases: dict[str, str] = field(default_factory=dict)
    switches: list[dict] = field(default_factory=list)

    def resolve_alias(self, tag: str | None) -> str | None:
        if not tag:
            return None
        seen = set()
        current = tag
        while current in self.tag_aliases and current not in seen:
            seen.add(current)
            current = self.tag_aliases[current]
        return current

    def fingerprint_for_tag(self, tag: str) -> str | None:
        for fp, bound_tag in self.fingerprints.items():
            if bound_tag == tag:
                return fp
        return None

    def effective_tag(self, route_id: str | None = None) -> str | None:
        if route_id is not None and route_id in self.route_tags:
            return self.route_tags[route_id]
        return self.active_tag or self.route_tags.get("default")


def read_registry(db, provider: str) -> TagRegistry:
    if db is None:
        return TagRegistry(provider=provider)
    try:
        rec = read_meta(db, "inventory", subreg_key(provider))
    except (ValueError, KeyError, TypeError):
        return TagRegistry(provider=provider)
    if not isinstance(rec, dict) or rec.get("v") != 1:
        return TagRegistry(provider=provider)
    data = rec.get("settings")
    if not isinstance(data, dict) or data.get("format") != "subreg/1" or data.get("provider") != provider:
        return TagRegistry(provider=provider)
    return TagRegistry(
        provider=provider,
        generation=int(data.get("generation", 0)) if type(data.get("generation")) is int else 0,
        active_tag=data.get("active_tag") if isinstance(data.get("active_tag"), str) else None,
        active_since_us=data.get("active_since_us") if type(data.get("active_since_us")) is int else None,
        route_tags={k: v for k, v in (data.get("route_tags") or {}).items()
                    if isinstance(k, str) and isinstance(v, str)},
        fingerprints={k: v for k, v in (data.get("fingerprints") or {}).items()
                      if isinstance(k, str) and isinstance(v, str)},
        untagged_buckets={k: dict(v) for k, v in (data.get("untagged_buckets") or {}).items()
                          if isinstance(k, str) and isinstance(v, dict)},
        tag_aliases={k: v for k, v in (data.get("tag_aliases") or {}).items()
                     if isinstance(k, str) and isinstance(v, str)},
        switches=[dict(s) for s in (data.get("switches") or []) if isinstance(s, dict)][-MAX_SWITCHES:],
    )


def write_registry(tx, provider: str, registry: TagRegistry, *, observed_us: int) -> None:
    switches = list(registry.switches)[-MAX_SWITCHES:]
    untagged = dict(sorted(
        registry.untagged_buckets.items(),
        key=lambda kv: kv[1].get("last_us", 0),
        reverse=True,
    )[:MAX_UNTAGGED])
    aliases = dict(list(registry.tag_aliases.items())[-MAX_ALIASES:])
    fingerprints = dict(list(registry.fingerprints.items())[-MAX_FINGERPRINTS:])

    def build(sw, ut, al, fp):
        return {
            "v": 1,
            "observed_us": observed_us,
            "settings": {
                "format": "subreg/1",
                "provider": provider,
                "generation": registry.generation,
                "active_tag": registry.active_tag,
                "active_since_us": registry.active_since_us,
                "route_tags": dict(registry.route_tags),
                "fingerprints": fp,
                "untagged_buckets": ut,
                "tag_aliases": al,
                "switches": sw,
            },
        }

    record = build(switches, untagged, aliases, fingerprints)
    # Progressively compact optional audit/quarantine/alias history before enforcing the 8 KiB ceiling.
    for shrink_switches in (switches, switches[-8:], switches[-2:], []):
        record = build(shrink_switches, untagged, aliases, fingerprints)
        if len(dump_json(record).encode("utf-8")) <= SUBREG_MAX_BYTES:
            break
    while len(dump_json(record).encode("utf-8")) > SUBREG_MAX_BYTES and untagged:
        oldest_key = min(untagged, key=lambda k: untagged[k].get("last_us", 0))
        untagged.pop(oldest_key, None)
        record = build([], untagged, aliases, fingerprints)
    while len(dump_json(record).encode("utf-8")) > SUBREG_MAX_BYTES and aliases:
        aliases.pop(next(iter(aliases)), None)
        record = build([], untagged, aliases, fingerprints)
    dump_json(record, limit=SUBREG_MAX_BYTES)
    tx.put_meta("inventory", subreg_key(provider), record)


def _policy_subscriptions_for(policy, provider: str, route_id: str | None = None) -> dict[str, object]:
    if policy is None:
        return {}
    return {
        key: sub for key, sub in policy.subscriptions.items()
        if sub.provider == provider and (route_id is None or sub.route_id in (None, route_id))
    }


def _quarantine_tag(
    provider: str,
    account_fp: str | None,
    observed_plan: str | None,
    *,
    plan_conflict: bool = False,
) -> str:
    slug = _normalize_plan(observed_plan)
    if plan_conflict and account_fp:
        suffix = f"{account_fp[:8]}-{(slug or 'chg')[:20]}"
        return f"{UNTAGGED_PREFIX}{provider}:{suffix}"
    if account_fp:
        return f"{UNTAGGED_PREFIX}{provider}:{account_fp[:12]}"
    return f"{UNTAGGED_PREFIX}{provider}:plan-{(slug or 'unknown')[:20]}"


@dataclass(frozen=True)
class TagDecision:
    tag: str
    switched: bool
    quarantined: bool
    reason: str
    registry: TagRegistry


def _with_quarantine(
    registry: TagRegistry,
    tag: str,
    *,
    account_fp: str | None,
    observed_plan: str | None,
    observed_us: int,
    reason: str,
    route_id: str | None = None,
) -> TagDecision:
    buckets = dict(registry.untagged_buckets)
    prior = buckets.get(tag, {})
    buckets[tag] = {
        "fingerprint": account_fp or prior.get("fingerprint"),
        "observed_plan": observed_plan or prior.get("observed_plan"),
        "first_us": prior.get("first_us", observed_us),
        "last_us": observed_us,
        "sample_count": int(prior.get("sample_count", 0)) + 1,
    }
    route_scoped = route_id is not None and route_id in registry.route_tags
    prev_tag = registry.route_tags[route_id] if route_scoped else registry.active_tag
    switched = prev_tag != tag
    switches = list(registry.switches)
    if switched:
        switches.append({"at_us": observed_us, "from_tag": prev_tag, "to_tag": tag, "reason": reason})
    route_tags = dict(registry.route_tags)
    active_tag = registry.active_tag
    active_since = registry.active_since_us
    if route_scoped:
        route_tags[route_id] = tag
    else:
        active_tag = tag
        active_since = observed_us if switched else (registry.active_since_us or observed_us)
    updated = replace(
        registry,
        generation=registry.generation + (1 if switched else 0),
        active_tag=active_tag,
        active_since_us=active_since,
        route_tags=route_tags,
        untagged_buckets=buckets,
        switches=switches[-MAX_SWITCHES:],
    )
    return TagDecision(tag=tag, switched=switched, quarantined=True, reason=reason, registry=updated)


def _with_active(
    registry: TagRegistry,
    tag: str,
    *,
    observed_us: int,
    reason: str,
    bind_fp: str | None = None,
    route_id: str | None = None,
) -> TagDecision:
    fps = dict(registry.fingerprints)
    bound_new = False
    if bind_fp and fps.get(bind_fp) != tag:
        fps[bind_fp] = tag
        bound_new = True
    route_scoped = route_id is not None and route_id in registry.route_tags
    prev_tag = registry.route_tags[route_id] if route_scoped else registry.active_tag
    switched = prev_tag != tag
    switches = list(registry.switches)
    if switched:
        switches.append({"at_us": observed_us, "from_tag": prev_tag, "to_tag": tag, "reason": reason})
    route_tags = dict(registry.route_tags)
    active_tag = registry.active_tag
    active_since = registry.active_since_us
    if route_scoped:
        route_tags[route_id] = tag
    else:
        active_tag = tag
        active_since = observed_us if switched else (registry.active_since_us or observed_us)
    updated = replace(
        registry,
        generation=registry.generation + (1 if (switched or bound_new) else 0),
        active_tag=active_tag,
        active_since_us=active_since,
        route_tags=route_tags,
        fingerprints=fps,
        switches=switches[-MAX_SWITCHES:],
    )
    return TagDecision(tag=tag, switched=switched, quarantined=False, reason=reason, registry=updated)


def resolve_observation_tag(
    registry: TagRegistry,
    policy,
    provider: str,
    *,
    route_id: str | None,
    account_fp: str | None,
    observed_plan: str | None,
    observed_us: int,
    unlinked_card_fp: str | None = None,
) -> TagDecision:
    """Resolve the isolated subscription_tag for an incoming native quota observation."""
    declared = _policy_subscriptions_for(policy, provider, route_id)
    obs_plan = _normalize_plan(observed_plan)
    current = registry.effective_tag(route_id)

    # Layer 1: Native salted account_fingerprint auto-matching.
    if account_fp:
        bound_tag = registry.resolve_alias(registry.fingerprints.get(account_fp))
        if bound_tag and not is_untagged(bound_tag):
            sub = declared.get(bound_tag) or (policy.subscriptions.get(bound_tag) if policy else None)
            if sub is not None and not plan_compatible(sub.plan, obs_plan):
                # Same fingerprint but plan changed (e.g. upgraded Pro -> Ultra 5x) -> distinct tier quarantine!
                q_tag = _quarantine_tag(provider, account_fp, obs_plan, plan_conflict=True)
                return _with_quarantine(
                    registry, q_tag, account_fp=account_fp, observed_plan=obs_plan,
                    observed_us=observed_us, reason="plan_conflict_quarantine", route_id=route_id,
                )
            return _with_active(
                registry, bound_tag, observed_us=observed_us, reason="fingerprint_match", route_id=route_id,
            )

        # New unbound fingerprint: only auto-bind on first observation of an explicitly chosen or
        # unique configured subscription that has NO other fingerprint bound AND has compatible plan.
        candidate = current if (current and not is_untagged(current)) else (
            next(iter(declared)) if len(declared) == 1 else None
        )
        if candidate and candidate in declared:
            existing_fp = registry.fingerprint_for_tag(candidate)
            sub = declared[candidate]
            if existing_fp is None and plan_compatible(sub.plan, obs_plan):
                return _with_active(
                    registry, candidate, observed_us=observed_us, reason="initial_fingerprint_bind",
                    bind_fp=account_fp, route_id=route_id,
                )
        if not declared:
            default_tag = candidate or f"{provider}-default"
            if registry.fingerprint_for_tag(default_tag) is None:
                return _with_active(
                    registry, default_tag, observed_us=observed_us, reason="implicit_default_fingerprint_bind",
                    bind_fp=account_fp, route_id=route_id,
                )
        # Unrecognized fingerprint or conflicting plan -> isolate in untagged quarantine!
        q_tag = _quarantine_tag(provider, account_fp, obs_plan)
        return _with_quarantine(
            registry, q_tag, account_fp=account_fp, observed_plan=obs_plan,
            observed_us=observed_us, reason="unrecognized_fingerprint_quarantine", route_id=route_id,
        )

    if unlinked_card_fp:
        # An account-less reading on a newly selected card cannot identify the previous subscription.
        return _with_quarantine(
            registry, f"{UNTAGGED_PREFIX}{provider}:card-{unlinked_card_fp[:12]}",
            account_fp=None, observed_plan=obs_plan, observed_us=observed_us,
            reason="unlinked_card", route_id=route_id,
        )

    # Layer 2: No native account fingerprint available — use route/manual active tag with plan guard.
    candidate = current
    if candidate and is_untagged(candidate):
        bucket = registry.untagged_buckets.get(candidate, {})
        if obs_plan and bucket.get("observed_plan") and not plan_compatible(bucket.get("observed_plan"), obs_plan):
            q_tag = _quarantine_tag(provider, None, obs_plan)
            return _with_quarantine(
                registry, q_tag, account_fp=None, observed_plan=obs_plan,
                observed_us=observed_us, reason="plan_conflict_quarantine", route_id=route_id,
            )
        return _with_quarantine(
            registry, candidate, account_fp=bucket.get("fingerprint"), observed_plan=obs_plan,
            observed_us=observed_us, reason="quarantine_continued", route_id=route_id,
        )

    if not candidate and len(declared) == 1:
        candidate = next(iter(declared))

    if candidate:
        sub = declared.get(candidate) or (policy.subscriptions.get(candidate) if policy else None)
        if sub is not None and not plan_compatible(sub.plan, obs_plan):
            q_tag = _quarantine_tag(provider, None, obs_plan)
            return _with_quarantine(
                registry, q_tag, account_fp=None, observed_plan=obs_plan,
                observed_us=observed_us, reason="plan_conflict_quarantine", route_id=route_id,
            )
        return _with_active(registry, candidate, observed_us=observed_us, reason="active_tag", route_id=route_id)

    if len(declared) > 1:
        # Multiple subscriptions declared, none selected yet -> quarantine rather than guessing.
        q_tag = _quarantine_tag(provider, None, obs_plan or "unassigned")
        return _with_quarantine(
            registry, q_tag, account_fp=None, observed_plan=obs_plan,
            observed_us=observed_us, reason="ambiguous_subscription_quarantine", route_id=route_id,
        )

    # No subscriptions declared in policy for this provider: use deterministic default bucket.
    return _with_active(registry, f"{provider}-default", observed_us=observed_us, reason="implicit_default",
                        route_id=route_id)


def resolve_dispatch_tag(db, policy, provider: str, *, route_id: str | None = None) -> dict[str, str]:
    """Read-only call-level subscription_tag stamp for operation.selection (never writes)."""
    registry = read_registry(db, provider)
    declared = _policy_subscriptions_for(policy, provider, route_id)

    tag = registry.effective_tag(route_id)
    if not tag:
        if len(declared) == 1:
            tag = next(iter(declared))
        elif len(declared) > 1:
            tag = f"{UNTAGGED_PREFIX}{provider}:unassigned"
        else:
            tag = f"{provider}-default"

    tag = registry.resolve_alias(tag) or tag
    result = {"subscription_tag": tag}
    if is_untagged(tag):
        bucket = registry.untagged_buckets.get(tag, {})
        if fp := bucket.get("fingerprint"):
            result["account_fingerprint"] = fp
        if plan := bucket.get("observed_plan"):
            result["observed_plan"] = plan
    else:
        if fp := registry.fingerprint_for_tag(tag):
            result["account_fingerprint"] = fp
        sub = declared.get(tag) or (policy.subscriptions.get(tag) if policy else None)
        if sub is not None and getattr(sub, "plan", None):
            result["observed_plan"] = sub.plan
    return result


def use_subscription_tag(state, policy, provider: str, tag: str, *, route_id: str | None = None,
                         now_us: int | None = None) -> dict:
    """Explicitly switch active subscription_tag for a provider (or bind a specific route_id)."""
    if provider not in EXECUTOR_PROVIDERS:
        raise ToolError("invalid_provider", f"Unknown provider: {provider!r}")
    validate_tag(tag, allow_untagged=False)
    all_declared = _policy_subscriptions_for(policy, provider)
    route_declared = _policy_subscriptions_for(policy, provider, route_id)
    if all_declared and tag not in route_declared:
        available = ", ".join(sorted(route_declared)) or "none for this route"
        raise ToolError(
            "unknown_subscription_tag",
            f"Subscription tag {tag!r} is not declared for {provider}"
            f"{f' (route_id={route_id!r})' if route_id is not None else ''} in policy.toml "
            f"(available: {available}).",
        )
    ts = now_us if now_us is not None else utc_microseconds(datetime.now(UTC))
    with state.write(notify=False) as tx:
        reg = read_registry(tx._db, provider)
        route_tags = dict(reg.route_tags)
        if route_id is not None:
            previous = reg.route_tags.get(route_id)
            route_tags[route_id] = tag
            active_tag = reg.active_tag
            active_since = reg.active_since_us
        else:
            previous = reg.active_tag
            active_tag = tag
            active_since = ts
        switched = previous != tag
        switches = list(reg.switches)
        if switched:
            switches.append({
                "at_us": ts, "from_tag": previous, "to_tag": tag,
                "reason": "manual_route_switch" if route_id is not None else "manual_switch",
            })
        updated = replace(
            reg,
            generation=reg.generation + 1,
            active_tag=active_tag,
            active_since_us=active_since,
            route_tags=route_tags,
            switches=switches[-MAX_SWITCHES:],
        )
        write_registry(tx, provider, updated, observed_us=ts)
        if switched:
            from .provider_bindings import bump_binding_generation

            bump_binding_generation(tx, provider, observed_us=ts, subscription_tag=tag,
                                    account_fp=updated.fingerprint_for_tag(tag), force=True)
    return {
        "provider": provider,
        "active_tag": tag,
        "previous_tag": previous,
        "route_id": route_id,
        "generation": updated.generation,
        "switched": switched,
    }


def claim_untagged_bucket(state, policy, provider: str, untagged_tag: str, target_tag: str, *,
                          now_us: int | None = None) -> dict:
    """Losslessly claim a quarantined untagged bucket into target_tag and merge its binary history."""
    if provider not in EXECUTOR_PROVIDERS:
        raise ToolError("invalid_provider", f"Unknown provider: {provider!r}")
    validate_tag(untagged_tag, allow_untagged=True)
    if not is_untagged(untagged_tag):
        raise ToolError(
            "invalid_subscription_tag",
            f"Source tag {untagged_tag!r} must be an untagged quarantine bucket; "
            f"use 'chancery subscription rename {provider} {untagged_tag} {target_tag}' "
            f"to migrate an implicit default or named tag.",
        )
    validate_tag(target_tag, allow_untagged=False)
    declared = _policy_subscriptions_for(policy, provider)
    if declared and target_tag not in declared:
        raise ToolError(
            "unknown_subscription_tag",
            f"Target subscription tag {target_tag!r} is not declared for {provider} in policy.toml.",
        )

    ts = now_us if now_us is not None else utc_microseconds(datetime.now(UTC))
    unassigned_sentinel = f"{UNTAGGED_PREFIX}{provider}:unassigned"
    with state.write(notify=False) as tx:
        reg = read_registry(tx._db, provider)
        if untagged_tag not in reg.untagged_buckets:
            if untagged_tag != unassigned_sentinel:
                raise ToolError(
                    "untagged_bucket_not_found",
                    f"Quarantine bucket {untagged_tag!r} not found for {provider}.",
                )
            bucket = {}
        else:
            bucket = reg.untagged_buckets[untagged_tag]
        fp = bucket.get("fingerprint")
        obs_plan = bucket.get("observed_plan")

        # Prevent cross-account and incompatible-plan contamination before merging any history!
        target_sub = declared.get(target_tag)
        if target_sub is not None and obs_plan and not plan_compatible(target_sub.plan, obs_plan):
            raise ToolError(
                "plan_conflict",
                f"Quarantine bucket {untagged_tag!r} (plan={obs_plan!r}) is incompatible with "
                f"{target_tag!r} (plan={target_sub.plan!r}).",
            )
        existing_fp = reg.fingerprint_for_tag(target_tag)
        if fp and existing_fp and existing_fp != fp:
            raise ToolError(
                "fingerprint_conflict",
                f"Target tag {target_tag!r} is already bound to a different account fingerprint; "
                f"create or claim into a distinct subscription tag instead.",
            )

        merged_samples = tag_history.merge_tag_history(
            tx, provider, untagged_tag, target_tag, account_fp=fp, observed_plan=obs_plan,
        )

        fps = dict(reg.fingerprints)
        if fp:
            fps[fp] = target_tag
        aliases = dict(reg.tag_aliases)
        aliases[untagged_tag] = target_tag
        buckets = {k: v for k, v in reg.untagged_buckets.items() if k != untagged_tag}
        route_tags = {rk: (target_tag if rv == untagged_tag else rv) for rk, rv in reg.route_tags.items()}
        active = target_tag if reg.active_tag == untagged_tag else (reg.active_tag or target_tag)
        switches = list(reg.switches)
        switches.append({"at_us": ts, "from_tag": untagged_tag, "to_tag": target_tag, "reason": "claim_bucket"})
        updated = replace(
            reg,
            generation=reg.generation + 1,
            active_tag=active,
            active_since_us=ts if active == target_tag else reg.active_since_us,
            route_tags=route_tags,
            fingerprints=fps,
            untagged_buckets=buckets,
            tag_aliases=aliases,
            switches=switches[-MAX_SWITCHES:],
        )
        write_registry(tx, provider, updated, observed_us=ts)

    return {
        "provider": provider,
        "claimed_bucket": untagged_tag,
        "target_tag": target_tag,
        "merged_samples": merged_samples,
        "fingerprint_bound": bool(fp),
        "active_tag": updated.active_tag,
        "generation": updated.generation,
    }


def rename_subscription_tag(
    state,
    policy,
    provider: str,
    source_tag: str,
    target_tag: str,
    *,
    now_us: int | None = None,
) -> dict:
    """Losslessly migrate an implicit default (e.g. codex-default) or existing tag into a declared target tag."""
    if provider not in EXECUTOR_PROVIDERS:
        raise ToolError("invalid_provider", f"Unknown provider: {provider!r}")
    if is_untagged(source_tag):
        raise ToolError(
            "invalid_subscription_tag",
            f"Source tag {source_tag!r} is an untagged quarantine bucket; "
            f"use 'chancery subscription claim {provider} {source_tag} {target_tag}' instead.",
        )
    validate_tag(source_tag, allow_untagged=False)
    validate_tag(target_tag, allow_untagged=False)
    if source_tag == target_tag:
        raise ToolError("invalid_subscription_tag", "Source and target subscription tags must differ.")

    declared = _policy_subscriptions_for(policy, provider)
    if declared and target_tag not in declared:
        available = ", ".join(sorted(declared))
        raise ToolError(
            "unknown_subscription_tag",
            f"Target subscription tag {target_tag!r} is not declared for {provider} in policy.toml "
            f"(available: {available}).",
        )

    ts = now_us if now_us is not None else utc_microseconds(datetime.now(UTC))
    with state.write(notify=False) as tx:
        reg = read_registry(tx._db, provider)
        if source_tag in reg.tag_aliases:
            raise ToolError(
                "source_tag_already_aliased",
                f"Source tag {source_tag!r} is already aliased to {reg.resolve_alias(source_tag)!r}.",
            )
        if target_tag in reg.tag_aliases and reg.resolve_alias(target_tag) != target_tag:
            raise ToolError(
                "alias_conflict",
                f"Target tag {target_tag!r} is itself aliased to {reg.resolve_alias(target_tag)!r}.",
            )

        src_fps = [fp for fp, bound in reg.fingerprints.items() if bound == source_tag]
        dst_fps = [fp for fp, bound in reg.fingerprints.items() if bound == target_tag]
        src_hist = tag_history.summarize_tag_history(tx._db, provider, source_tag)
        src_has_history = src_hist.sample_count > 0 or src_hist.latest_observed_us is not None
        src_in_active = reg.active_tag == source_tag
        src_in_routes = any(rv == source_tag for rv in reg.route_tags.values())
        if not (src_fps or src_has_history or src_in_active or src_in_routes):
            raise ToolError(
                "source_tag_not_found",
                f"Source subscription tag {source_tag!r} has no history, fingerprint, or active binding for {provider}.",
            )

        # Fail closed against cross-account or incompatible-plan merges before touching any pages.
        if src_fps and dst_fps and set(src_fps) != set(dst_fps):
            raise ToolError(
                "fingerprint_conflict",
                f"Target tag {target_tag!r} is already bound to a different account fingerprint than {source_tag!r}.",
            )
        target_sub = declared.get(target_tag)
        if target_sub is not None and target_sub.route_id is not None:
            incompatible_routes = sorted(
                rk for rk, rv in reg.route_tags.items()
                if rv == source_tag and rk != target_sub.route_id
            )
            if incompatible_routes:
                raise ToolError(
                    "route_conflict",
                    f"Target tag {target_tag!r} is restricted to route {target_sub.route_id!r}, "
                    f"incompatible with source route binding(s): {', '.join(incompatible_routes)}.",
                )
        obs_plan = src_hist.observed_plan
        if target_sub is not None and obs_plan and not plan_compatible(target_sub.plan, obs_plan):
            raise ToolError(
                "plan_conflict",
                f"Source tag {source_tag!r} (plan={obs_plan!r}) is incompatible with "
                f"{target_tag!r} (plan={target_sub.plan!r}).",
            )

        from chancery.usage import reservations

        src_journal_raw = read_meta(tx._db, "inventory", reservations.qejournal_key(provider, source_tag))
        if src_journal_raw is not None:
            src_journal = reservations.read_journal(tx._db, provider, source_tag)
            if src_journal.live_holds or src_journal.unresolved_exposure:
                raise ToolError(
                    "active_holds_conflict",
                    f"Source tag {source_tag!r} has active or unresolved pacing holds; "
                    f"wait for in-flight operations to settle before renaming.",
                )

        primary_fp = src_fps[0] if src_fps else (dst_fps[0] if dst_fps else None)
        merged_samples = tag_history.merge_tag_history(
            tx, provider, source_tag, target_tag, account_fp=primary_fp, observed_plan=obs_plan,
        )

        if src_journal_raw is not None:
            dst_key = reservations.qejournal_key(provider, target_tag)
            if read_meta(tx._db, "inventory", dst_key) is None:
                migrated_journal = replace(src_journal, tag=target_tag)
                reservations.write_journal(tx, migrated_journal, observed_us=ts)
            tx.delete_meta("inventory", reservations.qejournal_key(provider, source_tag))

        fps = {fp: (target_tag if bound == source_tag else bound) for fp, bound in reg.fingerprints.items()}
        aliases = {
            k: (target_tag if v == source_tag else v)
            for k, v in reg.tag_aliases.items()
        }
        aliases[source_tag] = target_tag
        route_tags = {rk: (target_tag if rv == source_tag else rv) for rk, rv in reg.route_tags.items()}
        active_switched = reg.active_tag == source_tag
        active = target_tag if active_switched else reg.active_tag
        switches = list(reg.switches)
        switches.append({"at_us": ts, "from_tag": source_tag, "to_tag": target_tag, "reason": "rename_tag"})
        updated = replace(
            reg,
            generation=reg.generation + 1,
            active_tag=active,
            active_since_us=ts if active_switched else reg.active_since_us,
            route_tags=route_tags,
            fingerprints=fps,
            tag_aliases=aliases,
            switches=switches[-MAX_SWITCHES:],
        )
        write_registry(tx, provider, updated, observed_us=ts)

    return {
        "provider": provider,
        "source_tag": source_tag,
        "target_tag": target_tag,
        "merged_samples": merged_samples,
        "fingerprints_rebound": len(src_fps),
        "active_tag": updated.active_tag,
        "active_switched": active_switched,
        "generation": updated.generation,
    }


def active_tag_map(
    db,
    providers=None,
    *,
    include_quarantined: bool = False,
    route_id: str | None = None,
) -> dict[str, str]:
    """Return {provider: canonical_active_tag}; optionally includes untagged:* for fail-closed checks."""
    if db is None:
        return {}
    scope = EXECUTOR_PROVIDERS if providers is None else providers
    result = {}
    for provider in scope:
        reg = read_registry(db, provider)
        tag = reg.resolve_alias(reg.effective_tag(route_id))
        if tag and (include_quarantined or not is_untagged(tag)):
            result[provider] = tag
    return result


def project_subscription_tags(
    db,
    policy,
    providers=None,
    *,
    now_us: int | None = None,
    route_id: str | None = None,
) -> dict[str, dict]:
    """Read-only O(1)-decode projection of per-provider multi-subscription tag state for CLI/MCP/MenuBar."""
    del now_us  # kept in signature for caller compatibility; summary reads head + SQL count without decoding pages
    scope = EXECUTOR_PROVIDERS if providers is None else providers
    result = {}
    for provider in scope:
        reg = read_registry(db, provider)
        declared = _policy_subscriptions_for(policy, provider, route_id)
        effective = reg.effective_tag(route_id)
        if effective:
            effective = reg.resolve_alias(effective) or effective
        tags_summary = []
        seen = set()
        ordered_tags = list(declared.keys())
        if effective and effective not in declared and not is_untagged(effective):
            ordered_tags.append(effective)
        # Surface orphaned undeclared tags that still hold a bound fingerprint or implicit default history.
        for bound_raw in reg.fingerprints.values():
            resolved = reg.resolve_alias(bound_raw) or bound_raw
            if resolved and resolved not in ordered_tags and not is_untagged(resolved):
                ordered_tags.append(resolved)
        implicit_default = f"{provider}-default"
        if (implicit_default not in ordered_tags
                and reg.resolve_alias(implicit_default) == implicit_default
                and tag_history.summarize_tag_history(db, provider, implicit_default).sample_count > 0):
            ordered_tags.append(implicit_default)
        for tag in ordered_tags:
            if tag in seen:
                continue
            seen.add(tag)
            summary = tag_history.summarize_tag_history(db, provider, tag)
            sub = declared.get(tag)
            tags_summary.append({
                "tag": tag,
                "display_name": sub.display_name if sub is not None else None,
                "active": effective == tag,
                "declared": sub is not None,
                "plan": sub.plan if sub is not None else summary.observed_plan,
                "billing_model": sub.billing_model if sub is not None else None,
                "monthly_fee": format(sub.monthly_fee, "f") if (sub is not None and sub.monthly_fee is not None) else None,
                "currency": sub.currency if (sub is not None and sub.monthly_fee is not None) else None,
                "fingerprint_bound": reg.fingerprint_for_tag(tag) is not None,
                "sample_count": summary.sample_count,
                "page_count": summary.page_count,
                "latest_observed_us": summary.latest_observed_us,
            })
        untagged = [
            {
                "bucket": bucket_tag,
                "observed_plan": meta.get("observed_plan"),
                "has_fingerprint": bool(meta.get("fingerprint")),
                "first_us": meta.get("first_us"),
                "last_us": meta.get("last_us"),
                "sample_count": meta.get("sample_count", 0),
                "active": effective == bucket_tag,
            }
            for bucket_tag, meta in sorted(reg.untagged_buckets.items())
        ]
        active_sub = (
            (declared.get(effective) or (policy.subscriptions.get(effective) if policy else None))
            if (effective and not is_untagged(effective))
            else None
        )
        result[provider] = {
            "active_tag": effective,
            "active_display_name": active_sub.display_name if active_sub is not None else None,
            "quarantined": is_untagged(effective),
            "generation": reg.generation,
            "route_tags": dict(reg.route_tags),
            "tags": tags_summary,
            "untagged_buckets": untagged,
            "alias_count": len(reg.tag_aliases),
        }
    return result
