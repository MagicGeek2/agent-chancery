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
_CARD_KEY = r"card-([0-9a-f]{12})(?:-[a-z0-9_]{1,14})?(?:-r[0-9a-f]{8})?"
UNTAGGED_RE = re.compile(r"^untagged:[a-z0-9_-]{1,24}:(?:[A-Za-z0-9_.-]{1,32}|" + _CARD_KEY + r")$")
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


def valid_fingerprint(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-fA-F]{64}", value) is not None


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
    default_tag_declared: bool = False
    fingerprint_conflicts: dict[str, str] = field(default_factory=dict)

    def with_policy(self, policy) -> TagRegistry:
        if self.default_tag_declared:
            return self
        default = f"{self.provider}-default"
        if default in _policy_subscriptions_for(policy, self.provider):
            return replace(self, default_tag_declared=True)
        return self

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

    def active_account_buckets(self, account_fp: str, route_id: str | None) -> dict[str, dict]:
        return {
            tag: bucket for tag, bucket in self.untagged_buckets.items()
            if is_untagged(tag) and bucket.get("fingerprint") == account_fp
            and not bucket.get("history_only") and bucket.get("route_id") in (None, route_id)
        }

    def account_conflict(self, account_fp: str, sub, route_id: str | None) -> tuple[str | None, str | None]:
        """Return the conflicting plan and its route's ledger, which may have been evicted."""
        plan = self.fingerprint_conflicts.get(account_fp)
        if plan and sub is not None and plan_compatible(sub.plan, plan):
            return None, None
        buckets = self.active_account_buckets(account_fp, route_id)
        if plan:
            candidates = (tag for tag, b in buckets.items() if b.get("observed_plan") == plan)
        elif sub is not None:
            candidates = (tag for tag, b in buckets.items() if not plan_compatible(sub.plan, b.get("observed_plan")))
        else:
            return None, None
        tag = max(candidates, key=lambda key: buckets[key].get("last_us") or 0, default=None)
        # Legacy registries may only have the bucket. New records retain the plan without it.
        return plan or buckets.get(tag, {}).get("observed_plan"), tag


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
    fingerprints = {k: v for k, v in (data.get("fingerprints") or {}).items()
                    if isinstance(k, str) and isinstance(v, str)}
    conflicts = data.get("fingerprint_conflicts", {})
    if not isinstance(conflicts, dict):
        conflicts = {}
    return TagRegistry(
        provider=provider,
        default_tag_declared=data.get("default_tag_declared") is True,
        generation=int(data.get("generation", 0)) if type(data.get("generation")) is int else 0,
        active_tag=data.get("active_tag") if isinstance(data.get("active_tag"), str) else None,
        active_since_us=data.get("active_since_us") if type(data.get("active_since_us")) is int else None,
        route_tags={k: v for k, v in (data.get("route_tags") or {}).items()
                    if isinstance(k, str) and isinstance(v, str)},
        fingerprints=fingerprints,
        fingerprint_conflicts={fp: plan for fp, raw in conflicts.items()
                               if fp in fingerprints and (plan := _normalize_plan(raw))},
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
    conflicts = {fp: plan for fp, plan in registry.fingerprint_conflicts.items() if fp in fingerprints}

    def build(sw, ut, al, fp):
        return {
            "v": 1,
            "observed_us": observed_us,
            "settings": {
                "format": "subreg/1",
                "provider": provider,
                "default_tag_declared": registry.default_tag_declared,
                "generation": registry.generation,
                "active_tag": registry.active_tag,
                "active_since_us": registry.active_since_us,
                "route_tags": dict(registry.route_tags),
                "fingerprints": fp,
                "fingerprint_conflicts": conflicts,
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


def card_tag_allowed(policy, provider: str, tag: str, route_id: str | None) -> bool:
    if policy is None:
        return True
    sub = policy.subscriptions.get(tag)
    return (sub is not None and sub.provider == provider and sub.billing_model == "subscription"
            and sub.route_id in (None, route_id))


def remember_declared_default(tx, provider: str, observed_us: int) -> None:
    registry = read_registry(tx._db, provider)
    if not registry.default_tag_declared:
        write_registry(tx, provider, replace(registry, default_tag_declared=True), observed_us=observed_us)


def subscription_tag_allowed(policy, registry: TagRegistry, tag: str, route_id: str | None) -> bool:
    """A route with no matching declarations does not imply an unconfigured provider."""
    if policy is None:
        return True
    provider = registry.provider
    if tag == f"{UNTAGGED_PREFIX}{provider}:unassigned":
        # This is the unselected multi-subscription ledger, not a named binding.
        return len(_policy_subscriptions_for(policy, provider, route_id)) > 1
    if _policy_subscriptions_for(policy, provider):
        return card_tag_allowed(policy, provider, tag, route_id)
    return tag == f"{provider}-default" and tag not in policy.subscriptions and not registry.default_tag_declared


def _card_history_matches(db, provider: str, tag: str, plan: str | None) -> bool:
    # The history head outlives the registry bucket. A missing tier is its own
    # timeline, not a wildcard as it would be in a subscription plan check.
    history = tag_history.summarize_tag_history(db, provider, tag)
    return history.latest_observed_us is None or _normalize_plan(history.observed_plan) == plan


def _card_bucket_tag(registry: TagRegistry, card_fp: str, plan: str | None, route_id: str | None, db) -> str:
    base = f"{UNTAGGED_PREFIX}{registry.provider}:card-{card_fp[:12]}"
    route_suffix = "" if route_id is None else "-r" + sha256(route_id.encode()).hexdigest()[:8]

    def reusable(tag: str) -> bool:
        bucket = registry.untagged_buckets.get(tag)
        if bucket is not None and (bucket.get("card_fp") != card_fp or bucket.get("observed_plan") != plan
                                   or bucket.get("route_id") != route_id):
            return False
        return _card_history_matches(db, registry.provider, tag, plan)

    # Keep compatible legacy or collision-resolved buckets until claimed or evicted.
    for tag in registry.untagged_buckets:
        if reusable(tag):
            return tag
    primary = (f"{base}-{plan[:14]}" if plan else base) + route_suffix
    if reusable(primary):
        return primary
    digest = sha256(f"{card_fp}:{plan}".encode()).hexdigest()
    alternate = f"{base}-{digest[:14]}{route_suffix}"
    if not reusable(alternate):
        raise ToolError("plan_conflict", "Card history belongs to another plan.")
    return alternate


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


def mark_card_history(registry: TagRegistry, card_fp: str, event_us: int, *,
                      current_tag: str | None = None, incompatible_plan: str | None = None) -> TagRegistry:
    """Keep supersession on the bucket itself even if the bounded link ledger rotates."""
    buckets = dict(registry.untagged_buckets)
    for tag, bucket in registry.untagged_buckets.items():
        if tag == current_tag or bucket.get("card_fp") != card_fp or (bucket.get("last_us") or 0) > event_us:
            continue
        if incompatible_plan and plan_compatible(bucket.get("observed_plan"), incompatible_plan):
            continue
        if event_us > (bucket.get("history_only_us") or 0):
            buckets[tag] = {**bucket, "history_only": True, "history_only_us": event_us}
    return replace(registry, untagged_buckets=buckets) if buckets != registry.untagged_buckets else registry


def _with_quarantine(
    registry: TagRegistry,
    tag: str,
    *,
    account_fp: str | None,
    observed_plan: str | None,
    observed_us: int,
    reason: str,
    route_id: str | None = None,
    card_fp: str | None = None,
    card_evidence_us: int = 0,
    history_only: bool = False,
) -> TagDecision:
    prior = registry.untagged_buckets.get(tag, {})
    if history_only and account_fp and prior.get("route_id") not in (None, route_id):
        # A missing tier cannot extend another route's live evidence to this route.
        tag = f"{UNTAGGED_PREFIX}{registry.provider}:{account_fp[:12]}-missing"
        prior = registry.untagged_buckets.get(tag, {})
    if prior.get("card_fp"):
        # A selection is not evidence that this observation came from the same card.
        if not valid_fingerprint(card_fp) or card_fp != prior["card_fp"]:
            tag = _quarantine_tag(registry.provider, None, observed_plan)
            prior = registry.untagged_buckets.get(tag, {})
            account_fp = card_fp = None
        elif observed_us <= (prior.get("last_us") or 0):
            return TagDecision(tag=tag, switched=False, quarantined=True, reason=reason, registry=registry)
    if card_fp and observed_plan:
        registry = mark_card_history(registry, card_fp, observed_us, current_tag=tag, incompatible_plan=observed_plan)
    buckets = dict(registry.untagged_buckets)
    if account_fp and not history_only and reason in ("plan_conflict_quarantine", "unrecognized_fingerprint_quarantine"):
        for other, bucket in registry.untagged_buckets.items():
            if other != tag and bucket.get("fingerprint") == account_fp and (bucket.get("last_us") or 0) <= observed_us:
                buckets[other] = {**bucket, "history_only": True}
    buckets[tag] = {
        "fingerprint": account_fp or prior.get("fingerprint"),
        "observed_plan": observed_plan or prior.get("observed_plan"),
        "first_us": prior.get("first_us", observed_us),
        "last_us": observed_us,
        "sample_count": int(prior.get("sample_count", 0)) + 1,
    }
    if history_only or (prior.get("history_only") and reason == "quarantine_continued"):
        buckets[tag]["history_only"] = True
    # A shared bucket (or one observed without a route) cannot be claimed into one route.
    buckets[tag]["route_id"] = route_id if not prior or prior.get("route_id") == route_id else None
    if valid_fingerprint(card_fp):
        buckets[tag]["card_fp"] = card_fp
        newer = max((b.get("last_us") or 0 for k, b in buckets.items()
                     if k != tag and b.get("card_fp") == card_fp), default=0)
        cutoff = max(card_evidence_us, newer, prior.get("history_only_us") or 0)
        if prior.get("history_only"):
            cutoff = max(cutoff, prior.get("last_us") or 0)
        if observed_us < cutoff or (prior.get("history_only") and observed_us == cutoff):
            buckets[tag].update(history_only=True, history_only_us=cutoff)
        buckets[tag]["last_us"] = max(observed_us, prior.get("last_us") or 0)
    route_scoped = route_id is not None
    prev_tag = registry.route_tags.get(route_id) if route_scoped else registry.active_tag
    # An unverified card must not replace a route's explicit subscription selection.
    preserve_route = route_scoped and prev_tag is not None and reason in ("unlinked_card", "subscription_scope_conflict")
    switched = not preserve_route and prev_tag != tag
    switches = list(registry.switches)
    if switched:
        switches.append({"at_us": observed_us, "from_tag": prev_tag, "to_tag": tag, "reason": reason})
    route_tags = dict(registry.route_tags)
    active_tag = registry.active_tag
    active_since = registry.active_since_us
    if route_scoped:
        if not preserve_route:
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
        tag_aliases={k: v for k, v in registry.tag_aliases.items() if k != tag},
        switches=switches[-MAX_SWITCHES:],
    )
    return TagDecision(tag=tag, switched=switched, quarantined=True, reason=reason, registry=updated)


def _clear_account_conflict(buckets: dict[str, dict], conflicts: dict[str, str], account_fp: str) -> None:
    """Retire superseded evidence on the caller's private registry copies."""
    conflicts.pop(account_fp, None)
    for tag, bucket in buckets.items():
        if bucket.get("fingerprint") == account_fp:
            buckets[tag] = {**bucket, "history_only": True}


def _with_active(
    registry: TagRegistry,
    tag: str,
    *,
    observed_us: int,
    reason: str,
    bind_fp: str | None = None,
    route_id: str | None = None,
    route_only: bool = False,
    global_evidence: bool = False,
) -> TagDecision:
    fps = dict(registry.fingerprints)
    buckets = dict(registry.untagged_buckets)
    conflicts = dict(registry.fingerprint_conflicts)
    bound_new = False
    if bind_fp:
        _clear_account_conflict(buckets, conflicts, bind_fp)
        if registry.resolve_alias(fps.get(bind_fp)) != tag:
            fps[bind_fp] = tag
            bound_new = True
    route_scoped = route_id is not None and (route_only or (not global_evidence and route_id in registry.route_tags))
    prev_tag = registry.route_tags.get(route_id) if route_scoped else registry.active_tag
    effective_prev = registry.resolve_alias(registry.effective_tag(route_id)) or registry.effective_tag(route_id)
    switched = (effective_prev != tag) if global_evidence else (prev_tag != tag)
    active_changed = (not route_scoped) and (registry.active_tag != tag)
    switches = list(registry.switches)
    from_tag = prev_tag if (active_changed or not global_evidence) else effective_prev
    if (switched or active_changed) and from_tag != tag:
        switches.append({"at_us": observed_us, "from_tag": from_tag, "to_tag": tag, "reason": reason})
    route_tags = dict(registry.route_tags)
    active_tag = registry.active_tag
    active_since = registry.active_since_us
    if route_scoped:
        route_tags[route_id] = tag
    else:
        active_tag = tag
        active_since = observed_us if active_changed else (registry.active_since_us or observed_us)
        if global_evidence and route_id is not None and route_id in route_tags:
            route_tags.pop(route_id, None)
    registry_changed = switched or active_changed or bound_new or route_tags != registry.route_tags
    updated = replace(
        registry,
        generation=registry.generation + (1 if registry_changed else 0),
        active_tag=active_tag,
        active_since_us=active_since,
        route_tags=route_tags,
        fingerprints=fps,
        fingerprint_conflicts=conflicts,
        untagged_buckets=buckets,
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
    confirmed_card_tag: str | None = None,
    active_card_fp: str | None = None,
    card_evidence_us: int = 0,
    history_db=None,
) -> TagDecision:
    """Resolve the isolated subscription_tag for an incoming native quota observation."""
    registry = registry.with_policy(policy)
    declared = _policy_subscriptions_for(policy, provider, route_id)
    obs_plan = _normalize_plan(observed_plan)
    confirmed_card_tag = registry.resolve_alias(confirmed_card_tag)
    if confirmed_card_tag and not card_tag_allowed(policy, provider, confirmed_card_tag, route_id):
        if not active_card_fp:
            raise ToolError("fingerprint_conflict", "Card subscription is not valid for this route.")
        confirmed_card_tag = None
        unlinked_card_fp = active_card_fp
    current = confirmed_card_tag or registry.effective_tag(route_id)

    # Layer 1: Native salted account_fingerprint auto-matching.
    if account_fp:
        bound_tag = registry.resolve_alias(registry.fingerprints.get(account_fp))
        if bound_tag and not is_untagged(bound_tag):
            sub = declared.get(bound_tag) or (policy.subscriptions.get(bound_tag) if policy else None)
            if not subscription_tag_allowed(policy, registry, bound_tag, route_id):
                return _with_quarantine(
                    registry, _quarantine_tag(provider, account_fp, obs_plan),
                    account_fp=account_fp, observed_plan=obs_plan, observed_us=observed_us,
                    reason="subscription_scope_conflict", route_id=route_id,
                )
            active_plan, active_bucket = registry.account_conflict(account_fp, sub, route_id)
            # An absent tier or policy cannot establish that the original plan has returned.
            inferred = bool(active_plan and (not obs_plan or sub is None))
            if inferred:
                obs_plan = active_plan
            if (sub is not None and not plan_compatible(sub.plan, obs_plan)) or (sub is None and active_plan):
                registry = replace(registry, fingerprint_conflicts={**registry.fingerprint_conflicts, account_fp: obs_plan})
                q_tag = active_bucket if inferred else None
                return _with_quarantine(
                    registry, q_tag or _quarantine_tag(provider, account_fp, obs_plan, plan_conflict=True),
                    account_fp=account_fp, observed_plan=obs_plan, history_only=inferred and active_bucket is None,
                    observed_us=observed_us, reason="plan_conflict_quarantine", route_id=route_id,
                )
            route_only = sub is not None and sub.route_id is not None
            return _with_active(
                registry, bound_tag, observed_us=observed_us, reason="fingerprint_match", route_id=route_id,
                bind_fp=account_fp, route_only=route_only,
                global_evidence=bool(active_card_fp) and not route_only,
            )

        # New unbound fingerprint: only auto-bind on first observation of an explicitly chosen or
        # unique configured subscription that has NO other fingerprint bound AND has compatible plan.
        candidate = current if (current and not is_untagged(current)) else (
            next(iter(declared)) if len(declared) == 1 else None
        )
        if not obs_plan:
            sub = declared.get(candidate)
            pending = registry.untagged_buckets
            incompatible = (tag for tag, b in pending.items() if b.get("fingerprint") == account_fp
                            and not b.get("history_only") and b.get("observed_plan")
                            and (sub is None or not plan_compatible(sub.plan, b["observed_plan"])))
            previous = max(incompatible, key=lambda tag: pending[tag].get("last_us") or 0, default=None)
            if previous:
                return _with_quarantine(
                    registry, previous, account_fp=account_fp, observed_plan=pending[previous]["observed_plan"],
                    history_only=pending[previous].get("route_id") not in (None, route_id),
                    observed_us=observed_us, reason="quarantine_continued", route_id=route_id,
                )
        if candidate and candidate in declared and card_tag_allowed(policy, provider, candidate, route_id):
            existing_fp = registry.fingerprint_for_tag(candidate)
            sub = declared[candidate]
            if existing_fp is None and plan_compatible(sub.plan, obs_plan):
                route_only = sub.route_id is not None
                return _with_active(
                    registry, candidate, observed_us=observed_us, reason="initial_fingerprint_bind",
                    bind_fp=account_fp, route_id=route_id, route_only=route_only,
                    global_evidence=bool(active_card_fp) and not route_only,
                )
        if not declared:
            default_tag = f"{provider}-default"
            if (registry.fingerprint_for_tag(default_tag) is None
                    and subscription_tag_allowed(policy, registry, default_tag, route_id)):
                return _with_active(
                    registry, default_tag, observed_us=observed_us, reason="implicit_default_fingerprint_bind",
                    bind_fp=account_fp, route_id=route_id,
                )
        # Unrecognized fingerprint or conflicting plan -> isolate in untagged quarantine!
        q_tag = _quarantine_tag(provider, account_fp, obs_plan)
        prior_plan = registry.untagged_buckets.get(q_tag, {}).get("observed_plan")
        if prior_plan and obs_plan and prior_plan != obs_plan:
            q_tag = _quarantine_tag(provider, account_fp, obs_plan, plan_conflict=True)
        return _with_quarantine(
            registry, q_tag, account_fp=account_fp, observed_plan=obs_plan,
            observed_us=observed_us, reason="unrecognized_fingerprint_quarantine", route_id=route_id,
        )

    if unlinked_card_fp:
        # An account-less reading on a newly selected card cannot identify the previous subscription.
        if not valid_fingerprint(unlinked_card_fp):
            raise ToolError("fingerprint_conflict", "Invalid subscription card fingerprint.")
        # Repeated probes must stay in the same unresolved card/plan bucket.
        return _with_quarantine(
            registry, _card_bucket_tag(registry, unlinked_card_fp, obs_plan, route_id, history_db),
            account_fp=None, observed_plan=obs_plan, observed_us=observed_us,
            reason="unlinked_card", route_id=route_id, card_fp=unlinked_card_fp, card_evidence_us=card_evidence_us,
        )

    # Layer 2: No native account fingerprint available — use route/manual active tag with plan guard.
    candidate = current
    if candidate and is_untagged(candidate):
        bucket = registry.untagged_buckets.get(candidate, {})
        if not bucket.get("card_fp") and quarantine_card_prefix(provider, candidate):
            # A legacy short prefix alone cannot establish card ownership.
            candidate = _quarantine_tag(provider, None, obs_plan)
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
            card_fp=active_card_fp if bucket.get("card_fp") else None, card_evidence_us=card_evidence_us,
        )

    if not candidate and len(declared) == 1:
        candidate = next(iter(declared))

    if not candidate and len(declared) > 1:
        return _with_quarantine(
            registry, _quarantine_tag(provider, None, obs_plan or "unassigned"),
            account_fp=None, observed_plan=obs_plan, observed_us=observed_us,
            reason="ambiguous_subscription_quarantine", route_id=route_id,
        )
    reason = "confirmed_card_tag" if confirmed_card_tag else ("active_tag" if candidate else "implicit_default")
    candidate = candidate or f"{provider}-default"
    if not subscription_tag_allowed(policy, registry, candidate, route_id):
        return _with_quarantine(
            registry, _quarantine_tag(provider, None, obs_plan), account_fp=None, observed_plan=obs_plan,
            observed_us=observed_us, reason="subscription_scope_conflict", route_id=route_id,
        )
    sub = declared.get(candidate)
    if sub is not None and not plan_compatible(sub.plan, obs_plan):
        card_fp = active_card_fp if confirmed_card_tag else None
        q_tag = (_card_bucket_tag(registry, card_fp, obs_plan, route_id, history_db)
                 if valid_fingerprint(card_fp) else _quarantine_tag(provider, None, obs_plan))
        return _with_quarantine(
            registry, q_tag, account_fp=None, observed_plan=obs_plan, card_fp=card_fp, card_evidence_us=card_evidence_us,
            observed_us=observed_us, reason="plan_conflict_quarantine", route_id=route_id,
        )
    route_only = sub is not None and sub.route_id is not None
    return _with_active(
        registry, candidate, observed_us=observed_us, reason=reason, route_id=route_id,
        route_only=route_only,
        global_evidence=bool(confirmed_card_tag) and not route_only,
    )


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
    return dispatch_tag_stamp(registry, policy, tag)


def dispatch_tag_stamp(registry: TagRegistry, policy, tag: str, account_fp: str | None = None) -> dict[str, str]:
    """Project the selected identity without resolving a different route or global tag."""
    result = {"subscription_tag": tag}
    if is_untagged(tag):
        bucket = registry.untagged_buckets.get(tag, {})
        if fp := account_fp or bucket.get("fingerprint"):
            result["account_fingerprint"] = fp
        if plan := bucket.get("observed_plan"):
            result["observed_plan"] = plan
    else:
        if fp := account_fp or registry.fingerprint_for_tag(tag):
            result["account_fingerprint"] = fp
        sub = policy.subscriptions.get(tag) if policy else None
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
        write_registry(tx, provider, updated.with_policy(policy), observed_us=ts)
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


def quarantine_card_prefix(provider: str, source: str) -> str | None:
    match = re.fullmatch(rf"untagged:{re.escape(provider)}:{_CARD_KEY}", source)
    return match[1] if match else None


def _cards_for_tags(reg, binding, *tags: str) -> set[str]:
    cards = {card for card, tag in binding.card_to_tag.items() if reg.resolve_alias(tag) in tags}
    cards.update(card for card, fp in binding.card_to_account.items()
                 if reg.resolve_alias(reg.fingerprints.get(fp)) in tags)
    return cards


def _card_snapshot(state, provider: str, source: str, target: str, *, rename: bool = False):
    """Probe only when needed, on a query-only connection before acquiring the writer."""
    from . import provider_bindings as bindings

    with state.read() as db:
        reg = read_registry(db, provider)
        binding = bindings.read_binding_state(db, provider)
        if rename:
            if len(_cards_for_tags(reg, binding, source, target)) < 2:
                return None
        else:
            if reg.resolve_alias(target) != target:
                raise ToolError("target_tag_aliased", "Claim into the current subscription tag.")
            bucket = reg.untagged_buckets.get(source)
            if bucket is None or bucket.get("history_only"):
                return None
            card_fp = bucket.get("card_fp")
            if card_fp is None and not quarantine_card_prefix(provider, source):
                return None
            needs_active_check = bool(
                card_fp and card_fp == binding.last_cc_card_fp
                and reg.active_tag not in (None, source, target)
            )
            if (
                card_fp
                and not needs_active_check
                and not (_cards_for_tags(reg, binding, target) - {card_fp})
            ):
                return None
        return reg, binding, bindings.probe_live_cc_switch(db)


def _checked_inventory(snapshot, reg, binding):
    if snapshot is None:
        return None
    prior_reg, prior_binding, live = snapshot
    if prior_reg != reg or prior_binding != binding:
        raise ToolError("fingerprint_conflict", "Card evidence changed. Refresh and retry.")
    return live


def _retired_cards(provider, owners, live, *, claiming=None) -> set[str]:
    """Enforce one installed card per subscription before moving any history."""
    if len(owners) < 2:
        return set()
    if live is None or live.status != "ok" or provider in live.ambiguous_providers:
        raise ToolError("fingerprint_conflict", "Cannot verify the previous card for this subscription.")
    present = {card.card_fp for card in live.all_cards.get(provider, ())}
    if active := live.active_cards.get(provider):
        present.add(active.card_fp)
    if claiming:
        present.add(claiming)
    if len(present & owners) > 1:
        raise ToolError("fingerprint_conflict", "Another installed card already uses this subscription.")
    return owners - present


def _migrate_card_tags(tx, reg: TagRegistry, state, source: str, target: str, ts: int, *,
                       native: bool, retired: set[str]) -> None:
    """Native ownership supersedes anonymous links on either side of the merge."""
    from . import provider_bindings as bindings

    tags = {}
    for card, tag in state.card_to_tag.items():
        resolved = reg.resolve_alias(tag)
        if card in retired or (native and resolved in (source, target)):
            continue
        tags[card] = target if resolved == source else tag
    if tags == state.card_to_tag:
        return
    bindings.write_account_links(tx, reg.provider, observed_us=ts, mismatches=state.mismatched_cards, tag_links=tags)
    last = state.last_subscription_tag
    bindings.bump_binding_generation(
        tx, reg.provider, observed_us=ts, force=True, subscription_tag=target if last == source else last,
    )


def _claim_card_link(tx, reg: TagRegistry, bucket: dict, source: str, target: str, ts: int,
                     snapshot) -> tuple[bool, TagRegistry, bool]:
    """Return `(history_only, updated_registry, claimed_active_card)`."""
    from . import provider_bindings as bindings

    provider = reg.provider
    latest_plan = reg.fingerprint_conflicts.get(bucket.get("fingerprint"))
    if bucket.get("history_only") or (latest_plan and bucket.get("observed_plan") != latest_plan):
        return True, reg, False
    card_fp = bucket.get("card_fp")
    prefix = quarantine_card_prefix(provider, source)
    if card_fp is None and not prefix:
        if bucket.get("fingerprint"):
            state = bindings.read_binding_state(tx._db, provider)
            _migrate_card_tags(tx, reg, state, source, target, ts, native=True, retired=set())
        return False, reg, False

    state = bindings.read_binding_state(tx._db, provider)
    live = _checked_inventory(snapshot, reg, state)
    active = live.active_cards.get(provider) if live and live.status == "ok" else None
    active_fp = active.card_fp if active else None
    if card_fp is None:
        # Old buckets carry only a short hint. Never bind the current card by position.
        if live is None:
            raise ToolError("fingerprint_conflict", "Card evidence changed during claim. Refresh and retry.")
        matches = {candidate for candidate in (active_fp, state.last_cc_card_fp)
                   if valid_fingerprint(candidate) and candidate.startswith(prefix)}
        if len(matches) != 1:
            raise ToolError("fingerprint_conflict", "Select the original subscription card and refresh quota.")
        card_fp = matches.pop()
    if not valid_fingerprint(card_fp) or (prefix and not card_fp.startswith(prefix)):
        raise ToolError("fingerprint_conflict", "Invalid quarantine card fingerprint.")

    fp = bucket.get("fingerprint")
    linked = state.card_to_account.get(card_fp)
    expected = reg.fingerprint_for_tag(target)
    if (card_fp in state.mismatched_cards
            or (fp and not valid_fingerprint(fp))
            or (linked and fp and fp != linked)
            or (linked and expected and expected != linked)):
        raise ToolError("fingerprint_conflict", "Card and subscription account evidence conflict.")
    bucket_last_us = int(bucket.get("last_us") or 0)
    if state.card_tag_us.get(card_fp, 0) > bucket_last_us or (linked and not fp):
        return True, reg, False
    owners = _cards_for_tags(reg, state, target) | {card_fp}
    retired = _retired_cards(provider, owners, live, claiming=card_fp)
    bound_tag = reg.resolve_alias(reg.fingerprints.get(linked))
    if (bound_tag and bound_tag != target) or (not (fp or linked) and expected):
        raise ToolError("fingerprint_conflict", "Card and subscription account evidence conflict.")

    links = dict(state.card_to_account)
    if fp:
        links[card_fp] = fp
    tags = {key: tag for key, tag in state.card_to_tag.items() if key not in retired}
    times = dict(state.card_tag_us)
    if fp or linked:
        tags.pop(card_fp, None)
    else:
        tags[card_fp] = target
        times[card_fp] = bucket_last_us or ts
    bindings.write_account_links(tx, provider, links, observed_us=ts, mismatches=state.mismatched_cards,
                                 tag_links=tags, tag_link_us=times)
    live_active_card_claimed = bool(active and active.mode_hint == "subscription" and card_fp == active_fp)
    if (
        live_active_card_claimed
        or (live is None and state.last_cc_card_fp == card_fp and state.last_billing_model == "subscription")
    ):
        bindings.bump_binding_generation(tx, provider, observed_us=ts, force=True, cc_card_fp=card_fp,
                                         billing_model="subscription", account_fp=fp or linked,
                                         subscription_tag=target)
    else:
        bindings.bump_binding_generation(tx, provider, observed_us=ts, force=True)
    return False, mark_card_history(reg, card_fp, bucket_last_us or ts, current_tag=source), live_active_card_claimed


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
    snapshot = _card_snapshot(state, provider, untagged_tag, target_tag)
    target_sub = _policy_subscriptions_for(policy, provider).get(target_tag)
    if target_sub is None or target_sub.billing_model != "subscription":
        raise ToolError("unknown_subscription_tag", "The target must be a declared subscription for this provider.")

    ts = now_us if now_us is not None else utc_microseconds(datetime.now(UTC))
    unassigned_sentinel = f"{UNTAGGED_PREFIX}{provider}:unassigned"
    with state.write(notify=False) as tx:
        reg = read_registry(tx._db, provider)
        if reg.resolve_alias(target_tag) != target_tag:
            raise ToolError("target_tag_aliased", "Claim into the current subscription tag.")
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
        if (quarantine_card_prefix(provider, untagged_tag)
                and not _card_history_matches(tx._db, provider, untagged_tag, obs_plan)):
            raise ToolError("plan_conflict", "Quarantined card history and bucket plans differ.")

        # Prevent cross-account and incompatible-plan contamination before merging any history!
        routes = {rk for rk, tag in reg.route_tags.items() if reg.resolve_alias(tag) == untagged_tag}
        if "route_id" in bucket:
            routes.add(bucket["route_id"])
        elif reg.active_tag == untagged_tag or not routes:
            routes.add(None)
        if any(target_sub.route_id not in (None, rk) for rk in routes):
            raise ToolError("unknown_subscription_tag", "The target subscription does not cover all bucket routes.")
        if obs_plan and not plan_compatible(target_sub.plan, obs_plan):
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

        history_only, reg, active_card_claimed = _claim_card_link(
            tx, reg, bucket, untagged_tag, target_tag, ts, snapshot,
        )
        merged_samples = tag_history.merge_tag_history(
            tx, provider, untagged_tag, target_tag, account_fp=fp, observed_plan=obs_plan,
        )

        fps = dict(reg.fingerprints)
        conflicts = dict(reg.fingerprint_conflicts)
        buckets = {k: v for k, v in reg.untagged_buckets.items() if k != untagged_tag}
        if fp and not history_only:
            fps[fp] = target_tag
            _clear_account_conflict(buckets, conflicts, fp)
        aliases = dict(reg.tag_aliases)
        aliases[untagged_tag] = target_tag
        route_tags = dict(reg.route_tags)
        active = reg.active_tag
        active_since = reg.active_since_us
        if history_only:
            # Aliases carry historical attribution, never a live selection.
            route_tags = {rk: rv for rk, rv in route_tags.items() if rv != untagged_tag}
            if active == untagged_tag:
                active = None
                active_since = None
        else:
            route_tags.update({rk: target_tag for rk, rv in reg.route_tags.items() if rv == untagged_tag})
            if target_sub.route_id is not None:
                route_tags[target_sub.route_id] = target_tag
                if active == untagged_tag:
                    active = None
                    active_since = None
            elif active in (None, untagged_tag, target_tag) or active_card_claimed:
                active = target_tag
                active_since = ts
        switches = list(reg.switches)
        switches.append({"at_us": ts, "from_tag": untagged_tag, "to_tag": target_tag, "reason": "claim_bucket"})
        updated = replace(
            reg,
            generation=reg.generation + 1,
            active_tag=active,
            active_since_us=active_since,
            route_tags=route_tags,
            fingerprints=fps,
            fingerprint_conflicts=conflicts,
            untagged_buckets=buckets,
            tag_aliases=aliases,
            switches=switches[-MAX_SWITCHES:],
        )
        write_registry(tx, provider, updated.with_policy(policy), observed_us=ts)

    return {
        "provider": provider,
        "claimed_bucket": untagged_tag,
        "target_tag": target_tag,
        "merged_samples": merged_samples,
        "fingerprint_bound": bool(fp) and not history_only,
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

    snapshot = _card_snapshot(state, provider, source_tag, target_tag, rename=True)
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
        from . import provider_bindings

        state_binding = provider_bindings.read_binding_state(tx._db, provider)
        live = _checked_inventory(snapshot, reg, state_binding)
        owners = _cards_for_tags(reg, state_binding, source_tag, target_tag)
        retired = _retired_cards(provider, owners, live)
        has_card = any(reg.resolve_alias(tag) == source_tag for tag in state_binding.card_to_tag.values())
        if not (src_fps or src_has_history or src_in_active or src_in_routes or has_card):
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
        write_registry(tx, provider, updated.with_policy(policy), observed_us=ts)
        _migrate_card_tags(tx, reg, state_binding, source_tag, target_tag, ts,
                           native=bool(primary_fp), retired=retired)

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


def _effective_live_tag(
    db,
    provider: str,
    reg: TagRegistry,
    *,
    policy=None,
    cc_snapshot=None,
    route_id: str | None = None,
) -> str | None:
    if cc_snapshot is not None:
        from . import provider_bindings as bindings

        handled, card_tag = bindings.live_card_subscription_tag(
            db, provider, reg, policy, cc_snapshot=cc_snapshot, route_id=route_id,
        )
        if handled:
            return card_tag
    return reg.resolve_alias(reg.effective_tag(route_id))


def active_tag_map(
    db,
    providers=None,
    *,
    include_quarantined: bool = False,
    route_id: str | None = None,
    policy=None,
    cc_snapshot=None,
) -> dict[str, str]:
    """Return {provider: canonical_active_tag}; optionally includes untagged:* for fail-closed checks."""
    if db is None:
        return {}
    scope = EXECUTOR_PROVIDERS if providers is None else providers
    result = {}
    for provider in scope:
        reg = read_registry(db, provider)
        tag = _effective_live_tag(db, provider, reg, policy=policy, cc_snapshot=cc_snapshot, route_id=route_id)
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
    cc_snapshot=None,
) -> dict[str, dict]:
    """Read-only O(1)-decode projection of per-provider multi-subscription tag state for CLI/MCP/MenuBar."""
    del now_us  # kept in signature for caller compatibility; summary reads head + SQL count without decoding pages
    scope = EXECUTOR_PROVIDERS if providers is None else providers
    result = {}
    for provider in scope:
        reg = read_registry(db, provider)
        declared = _policy_subscriptions_for(policy, provider, route_id)
        effective = _effective_live_tag(
            db, provider, reg, policy=policy, cc_snapshot=cc_snapshot, route_id=route_id,
        )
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
