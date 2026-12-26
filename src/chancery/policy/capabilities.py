"""Machine-readable model capability gates and zero-silent-downgrade routing.

Capabilities are keyed by underlying model + effort (independent of harness),
enforce hard competence/ban/review gates before any quota optimization, and
never silently downgrade to a weaker model, lower effort, or same-vendor review.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import re

from chancery.agents.models import KNOWN_ORIGINS, canonical_model_id, models_match
from chancery.common import ToolError
from .combinations import PROVIDERS
from .errors import InvalidPolicy


_IDENTIFIER_RE = re.compile(r"^[a-z0-9][a-z0-9_.:-]{0,63}$")
_REVIEW_MODES = ("none", "prefer", "required")
_PURPOSES = ("execute", "review")
_QUOTA_RISK = {
    "healthy": 0,
    "unknown": 1,
    "caution": 2,
    "critical": 3,
}
_BLOCKING_QUOTA_STATES = frozenset({"blocked", "exhausted"})
_UNKNOWN_ORIGINS = {"unknown", "unconfirmed", "none"}


def capability_model(model: str | None) -> str | None:
    """Normalize harness wire IDs for policy comparisons only. Keep the native dispatch ID."""
    if not isinstance(model, str):
        return model
    canonical = canonical_model_id(model)
    return canonical if canonical is not None else model


def declared_origin(value, field):
    if value is not None and (not isinstance(value, str) or value not in KNOWN_ORIGINS):
        raise ToolError("invalid_params", f"{field} must be one of {', '.join(sorted(KNOWN_ORIGINS))}.",
                        field=field, reason="invalid_model_origin")
    return value


def _nonempty_str(value, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise InvalidPolicy(f"{field} must be a nonempty string")
    return value.strip()


def _identifier(value, field: str) -> str:
    text = _nonempty_str(value, field)
    if not _IDENTIFIER_RE.fullmatch(text):
        raise InvalidPolicy(f"{field} must match {_IDENTIFIER_RE.pattern}")
    return text


def _table(value, field: str, allowed_keys: Sequence[str]) -> Mapping:
    if not isinstance(value, Mapping):
        raise InvalidPolicy(f"{field} must be a table")
    unknown = sorted(set(value.keys()) - set(allowed_keys))
    if unknown:
        raise InvalidPolicy(f"{field} contains unknown fields ({', '.join(unknown)})")
    return value


def _str_tuple(value, field: str, *, require_nonempty: bool = False) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise InvalidPolicy(f"{field} must be an array")
    items = tuple(dict.fromkeys(_nonempty_str(item, f"{field}[{idx}]") for idx, item in enumerate(value)))
    if require_nonempty and not items:
        raise InvalidPolicy(f"{field} must contain at least one item")
    return items


@dataclass(frozen=True)
class ModelSpec:
    """Harness-independent model + effort target."""

    model: str
    effort: str | None = None

    @classmethod
    def parse(cls, value, field: str) -> ModelSpec:
        table = _table(value, field, ("model", "effort"))
        model = _nonempty_str(table.get("model"), f"{field}.model")
        effort = _nonempty_str(table["effort"], f"{field}.effort") if "effort" in table else None
        return cls(model=model, effort=effort)

    def matches(self, model: str, effort: str | None) -> bool:
        if capability_model(self.model) != capability_model(model):
            return False
        return self.effort is None or self.effort == effort

    def to_compact_dict(self) -> dict:
        data = {"model": self.model}
        if self.effort is not None:
            data["effort"] = self.effort
        return data


@dataclass(frozen=True)
class Selector:
    """Matches candidates by provider, model (exact or glob), effort, or model_origin."""

    provider: str | None = None
    model: str | None = None
    effort: str | None = None
    model_origin: str | None = None

    @classmethod
    def parse(cls, value, field: str) -> Selector:
        table = _table(value, field, ("provider", "model", "effort", "model_origin"))
        if not table:
            raise InvalidPolicy(f"{field} must specify at least one selector field")
        provider = None
        if "provider" in table:
            provider = _nonempty_str(table["provider"], f"{field}.provider")
            if provider not in PROVIDERS:
                raise InvalidPolicy(f"{field}.provider must be one of {', '.join(PROVIDERS)}")
        model = _nonempty_str(table["model"], f"{field}.model") if "model" in table else None
        effort = _nonempty_str(table["effort"], f"{field}.effort") if "effort" in table else None
        origin = _identifier(table["model_origin"], f"{field}.model_origin") if "model_origin" in table else None
        return cls(provider=provider, model=model, effort=effort, model_origin=origin)

    def matches(
        self,
        *,
        provider: str | None,
        model: str | None,
        effort: str | None,
        model_origin: str | None = None,
    ) -> bool:
        if self.provider is not None and self.provider != provider:
            return False
        if self.model is not None and not models_match(self.model, model, self.provider, glob=True):
            return False
        if self.effort is not None and self.effort != effort:
            return False
        if self.model_origin is not None and self.model_origin != model_origin:
            return False
        return True

    def to_compact_dict(self) -> dict:
        out = {}
        if self.provider is not None:
            out["provider"] = self.provider
        if self.model is not None:
            out["model"] = self.model
        if self.effort is not None:
            out["effort"] = self.effort
        if self.model_origin is not None:
            out["model_origin"] = self.model_origin
        return out


@dataclass(frozen=True)
class CapabilityTier:
    """Qualified model configurations for a named task competence tier."""

    id: str
    qualified: tuple[ModelSpec, ...]
    note: str | None = None

    def matches(self, model: str, effort: str | None) -> bool:
        return any(spec.matches(model, effort) for spec in self.qualified)

    def spec_rank(self, model: str, effort: str | None) -> int:
        for idx, spec in enumerate(self.qualified):
            if spec.matches(model, effort):
                return idx
        return len(self.qualified)

    def to_compact_dict(self) -> dict:
        out = {
            "id": self.id,
            "qualified": [spec.to_compact_dict() for spec in self.qualified],
        }
        if self.note is not None:
            out["note"] = self.note
        return out


@dataclass(frozen=True)
class HardBan:
    """Unconditional safety/competence ban enforced before quota ranking."""

    selector: Selector
    reason: str
    disallowed_tiers: tuple[str, ...] = ()
    max_context_tokens: int | None = None

    def triggers(
        self,
        *,
        provider: str | None,
        model: str | None,
        effort: str | None,
        model_origin: str | None,
        task_tier: str | None,
        estimated_context_tokens: int | None,
    ) -> bool:
        if not self.selector.matches(
            provider=provider,
            model=model,
            effort=effort,
            model_origin=model_origin,
        ):
            return False
        tier_hit = bool(self.disallowed_tiers and task_tier in self.disallowed_tiers)
        ctx_hit = bool(
            self.max_context_tokens is not None
            and estimated_context_tokens is not None
            and estimated_context_tokens > self.max_context_tokens
        )
        return tier_hit or ctx_hit

    def to_compact_dict(self) -> dict:
        out: dict = {
            "selector": self.selector.to_compact_dict(),
            "reason": self.reason,
        }
        if self.disallowed_tiers:
            out["disallowed_tiers"] = list(self.disallowed_tiers)
        if self.max_context_tokens is not None:
            out["max_context_tokens"] = self.max_context_tokens
        return out


@dataclass(frozen=True)
class Caveat:
    """Non-blocking known weakness surfaced on matching candidates."""

    selector: Selector
    code: str
    note: str
    conditions: tuple[str, ...] = ()

    def applies(
        self,
        *,
        provider: str | None,
        model: str | None,
        effort: str | None,
        model_origin: str | None,
        conditions: Sequence[str],
    ) -> bool:
        if not self.selector.matches(
            provider=provider,
            model=model,
            effort=effort,
            model_origin=model_origin,
        ):
            return False
        if not self.conditions:
            return True
        return bool(set(self.conditions).intersection(conditions))

    def to_compact_dict(self) -> dict:
        out: dict = {
            "selector": self.selector.to_compact_dict(),
            "code": self.code,
            "note": self.note,
        }
        if self.conditions:
            out["conditions"] = list(self.conditions)
        return out


@dataclass(frozen=True)
class CapabilityCatalog:
    """Validated machine-readable [capabilities] policy table."""

    tiers: dict[str, CapabilityTier] = field(default_factory=dict)
    hard_bans: tuple[HardBan, ...] = ()
    caveats: tuple[Caveat, ...] = ()

    @classmethod
    def parse(cls, value):
        return parse_capabilities(value)

    def report(self):
        return {"tiers": [], "hard_bans": [], "caveats": [], **self.to_compact_dict()}

    def __bool__(self):
        return bool(self.tiers or self.hard_bans or self.caveats)

    @classmethod
    def empty(cls) -> Capabilities:
        return cls(tiers={}, hard_bans=(), caveats=())

    def to_compact_dict(self) -> dict:
        out: dict = {}
        if self.tiers:
            out["tiers"] = [tier.to_compact_dict() for tier in self.tiers.values()]
        if self.hard_bans:
            out["hard_bans"] = [ban.to_compact_dict() for ban in self.hard_bans]
        if self.caveats:
            out["caveats"] = [caveat.to_compact_dict() for caveat in self.caveats]
        return out


Capabilities = CapabilityCatalog  # Preserve the original domain API.


def parse_capabilities(value: Mapping | None) -> Capabilities:
    """Parse and validate an optional [capabilities] table from policy.toml."""
    if value is None:
        return Capabilities.empty()
    table = _table(value, "capabilities", ("tiers", "hard_bans", "caveats"))

    tiers: dict[str, CapabilityTier] = {}
    raw_tiers = table.get("tiers", [])
    if not isinstance(raw_tiers, list):
        raise InvalidPolicy("capabilities.tiers must be an array")
    for idx, item in enumerate(raw_tiers):
        field = f"capabilities.tiers[{idx}]"
        entry = _table(item, field, ("id", "qualified", "note"))
        tier_id = _identifier(entry.get("id"), f"{field}.id")
        if tier_id in tiers:
            raise InvalidPolicy(f"Duplicate capability tier id: {tier_id}")
        raw_qualified = entry.get("qualified")
        if not isinstance(raw_qualified, list) or not raw_qualified:
            raise InvalidPolicy(f"{field}.qualified must be a nonempty array")
        specs = tuple(
            dict.fromkeys(
                ModelSpec.parse(spec, f"{field}.qualified[{sidx}]")
                for sidx, spec in enumerate(raw_qualified)
            )
        )
        note = _nonempty_str(entry["note"], f"{field}.note") if "note" in entry else None
        tiers[tier_id] = CapabilityTier(id=tier_id, qualified=specs, note=note)

    hard_bans: list[HardBan] = []
    raw_bans = table.get("hard_bans", [])
    if not isinstance(raw_bans, list):
        raise InvalidPolicy("capabilities.hard_bans must be an array")
    for idx, item in enumerate(raw_bans):
        field = f"capabilities.hard_bans[{idx}]"
        entry = _table(item, field, ("selector", "disallowed_tiers", "max_context_tokens", "reason"))
        selector = Selector.parse(entry.get("selector"), f"{field}.selector")
        reason = _nonempty_str(entry.get("reason"), f"{field}.reason")
        disallowed = (
            _str_tuple(entry["disallowed_tiers"], f"{field}.disallowed_tiers", require_nonempty=True)
            if "disallowed_tiers" in entry
            else ()
        )
        max_ctx = None
        if "max_context_tokens" in entry:
            raw_max = entry["max_context_tokens"]
            if type(raw_max) is not int or raw_max < 1:
                raise InvalidPolicy(f"{field}.max_context_tokens must be a positive integer")
            max_ctx = raw_max
        if not disallowed and max_ctx is None:
            raise InvalidPolicy(f"{field} must declare disallowed_tiers or max_context_tokens")
        hard_bans.append(HardBan(selector=selector, reason=reason, disallowed_tiers=disallowed, max_context_tokens=max_ctx))

    caveats: list[Caveat] = []
    raw_caveats = table.get("caveats", [])
    if not isinstance(raw_caveats, list):
        raise InvalidPolicy("capabilities.caveats must be an array")
    for idx, item in enumerate(raw_caveats):
        field = f"capabilities.caveats[{idx}]"
        entry = _table(item, field, ("selector", "conditions", "code", "note"))
        selector = Selector.parse(entry.get("selector"), f"{field}.selector")
        code = _identifier(entry.get("code"), f"{field}.code")
        note = _nonempty_str(entry.get("note"), f"{field}.note")
        conditions = (
            _str_tuple(entry["conditions"], f"{field}.conditions", require_nonempty=True)
            if "conditions" in entry
            else ()
        )
        caveats.append(Caveat(selector=selector, code=code, note=note, conditions=conditions))

    return Capabilities(tiers=tiers, hard_bans=tuple(hard_bans), caveats=tuple(caveats))


@dataclass(frozen=True)
class RouteCandidate:
    """Observable runtime candidate entering the two-stage routing funnel."""

    provider: str
    model: str | None
    effort: str | None = None
    model_origin: str | None = None
    model_origin_confirmed: bool = True
    eligible: bool = True
    blocker: str | None = None
    session_isolated: bool = True
    quota_state: str = "unknown"
    remaining_percent: float | None = None
    resets_at: int | float | str | None = None
    pacing_ratio: float | None = None
    exhausts_before_reset: bool = False
    cost_rank: float | None = None
    pool_key: str | None = None
    max_context_tokens: int | None = None
    billing_model: str | None = None
    unbudgeted_payg: bool = False

    @property
    def effective_headroom_percent(self) -> float | None:
        return self.remaining_percent

    @property
    def confirmed_origin(self):
        if self.model_origin_confirmed and self.model_origin not in _UNKNOWN_ORIGINS:
            return self.model_origin
        return None

    def effective_blocker(self) -> str | None:
        if not self.eligible:
            return self.blocker or "policy_or_route_unavailable"
        if self.quota_state in _BLOCKING_QUOTA_STATES:
            return self.blocker or f"quota_{self.quota_state}"
        return None

    def summary_dict(self, *, override_blocker: str | None = None) -> dict:
        out: dict = {"provider": self.provider, "model": self.model}
        if self.effort is not None:
            out["effort"] = self.effort
        if self.model_origin is not None:
            out["model_origin"] = self.model_origin
        if self.max_context_tokens is not None:
            out["max_context_tokens"] = self.max_context_tokens
        blocker = override_blocker or self.effective_blocker()
        if blocker is not None:
            out["blocker"] = blocker
        if self.remaining_percent is not None:
            out["remaining_percent"] = self.remaining_percent
        if self.resets_at is not None:
            out["resets_at"] = self.resets_at
        if self.pool_key is not None:
            out["pool_key"] = self.pool_key
        return out


@dataclass(frozen=True)
class SelectionRequest:
    """Routing intent evaluated against Capabilities and live candidate availability."""

    task_tier: str | None = None
    requested_provider: str | None = None
    requested_model: str | None = None
    requested_effort: str | None = None
    estimated_context_tokens: int | None = None
    conditions: tuple[str, ...] = ()
    purpose: str = "execute"
    author_model_origin: str | None = None
    cross_vendor: str = "prefer"
    allow_same_vendor_fallback: bool = False
    reviewed_task_id: str | None = None

    def __post_init__(self):
        if self.purpose not in _PURPOSES:
            raise ValueError(f"Unsupported purpose: {self.purpose}")
        if self.cross_vendor not in _REVIEW_MODES:
            raise ValueError(f"Unsupported cross_vendor mode: {self.cross_vendor}")

    @property
    def requires_author(self):
        return self.purpose == "review" and not (self.cross_vendor == "none" and self.allow_same_vendor_fallback)

    def intent(self):
        return {
            "task_tier": self.task_tier, "purpose": self.purpose, "cross_vendor": self.cross_vendor,
            "allow_same_vendor_fallback": self.allow_same_vendor_fallback,
            "estimated_context_tokens": self.estimated_context_tokens, "conditions": list(self.conditions),
            "reviewed_task_id": self.reviewed_task_id, "author_model_origin": self.author_model_origin,
        }


INTENT = tuple(SelectionRequest().intent())


def _stricter_tier(old, new):
    # Tier IDs and declaration order carry no rank. An effort-free spec covers all efforts.
    def covers(broad, narrow):
        return all(broad.matches(spec.model, spec.effort) for spec in narrow.qualified)

    return old and new and covers(old, new) and not covers(new, old)


def merge_followup_capability_intent(initial, override, capabilities):
    """Only carry intent across turns. Recompute caveats and fallback evidence on admission."""
    previous = {k: initial[k] for k in INTENT if k in initial}
    merged = {**previous, **override}
    old = SelectionRequest(**previous)
    new = SelectionRequest(**merged)

    def reject(field):
        raise ToolError("capability_contract_downgrade", f"Followup cannot relax {field}.", field=field)

    if old.purpose == "review":
        if new.purpose != "review":
            reject("purpose")
        if _REVIEW_MODES.index(new.cross_vendor) < _REVIEW_MODES.index(old.cross_vendor):
            reject("cross_vendor")
        if not old.allow_same_vendor_fallback and new.allow_same_vendor_fallback:
            reject("allow_same_vendor_fallback")
    if old.estimated_context_tokens is not None and (
        new.estimated_context_tokens is None or new.estimated_context_tokens < old.estimated_context_tokens
    ):
        reject("estimated_context_tokens")
    if not set(old.conditions).issubset(new.conditions):
        reject("conditions")
    for field in ("author_model_origin", "reviewed_task_id"):
        if previous.get(field) is not None and merged.get(field) != previous[field]:
            reject(field)
    if old.task_tier and old.task_tier != new.task_tier and not _stricter_tier(
        capabilities.tiers.get(old.task_tier), capabilities.tiers.get(new.task_tier)
    ):
        reject("task_tier")
    return new.intent()


@dataclass(frozen=True)
class SelectionOutcome:
    """Deterministic result of Stage-1 hard gates + Stage-2 intra-pool ranking."""

    status: str
    selected: RouteCandidate | None = None
    ranked_qualified: tuple[RouteCandidate, ...] = ()
    error_code: str | None = None
    review_gap: str | None = None
    caveats: tuple[dict, ...] = ()
    blocked_qualified: tuple[dict, ...] = ()
    same_vendor_candidates: tuple[dict, ...] = ()
    requested_tier: str | None = None

    def to_compact_dict(self) -> dict:
        out: dict = {"status": self.status}
        if self.requested_tier is not None:
            out["requested_tier"] = self.requested_tier
        if self.selected is not None:
            out["selected"] = self.selected.summary_dict()
        if self.error_code is not None:
            out["error_code"] = self.error_code
        if self.review_gap is not None:
            out["review_gap"] = self.review_gap
        if self.caveats:
            out["caveats"] = list(self.caveats)
        if self.blocked_qualified:
            out["blocked_qualified"] = list(self.blocked_qualified)
        if self.same_vendor_candidates:
            out["same_vendor_candidates"] = list(self.same_vendor_candidates)
        return out


def _is_cross_vendor(candidate: RouteCandidate, author_origin: str | None) -> bool:
    return bool(author_origin and candidate.confirmed_origin and candidate.model_origin != author_origin)


def matching_caveats(capabilities: Capabilities, candidate: RouteCandidate, conditions: Sequence[str]) -> tuple[dict, ...]:
    matched = []
    for caveat in capabilities.caveats:
        if caveat.applies(
            provider=candidate.provider,
            model=candidate.model,
            effort=candidate.effort,
            model_origin=candidate.model_origin,
            conditions=conditions,
        ):
            matched.append({"code": caveat.code, "note": caveat.note})
    return tuple(matched)


def _stage2_rank_key(candidate: RouteCandidate, tier: CapabilityTier | None) -> tuple:
    unbudgeted_flag = 1 if (
        candidate.unbudgeted_payg
        or (
            candidate.billing_model == "payg"
            and candidate.remaining_percent is None
            and candidate.quota_state == "healthy"
        )
    ) else 0
    risk = _QUOTA_RISK.get(candidate.quota_state, _QUOTA_RISK["unknown"])
    exhaust_flag = 1 if candidate.exhausts_before_reset else 0
    headroom = candidate.effective_headroom_percent
    pacing_key = candidate.pacing_ratio if candidate.pacing_ratio is not None else 1.0
    spec_order = tier.spec_rank(candidate.model, candidate.effort) if tier is not None else 0
    # Unified budget-health ranking independent of billing model across budgeted pools:
    # budgeted/subscribed pools before unbudgeted PAYG fallback, non-exhausting before
    # exhausting, healthier budget state before tight/unknown, higher remaining budget
    # percentage first, then gentler pace and capability preference.
    return (unbudgeted_flag, exhaust_flag, risk, int(headroom is None),
            -headroom if headroom is not None else 0, pacing_key, spec_order)


def evaluate_capability_gate(
    capabilities: Capabilities,
    candidates: Sequence[RouteCandidate],
    request: SelectionRequest,
) -> SelectionOutcome:
    """Run Stage-1 hard competence/ban/review gates, then Stage-2 quota ranking."""
    if request.requires_author and not request.author_model_origin:
        return SelectionOutcome(status="blocked", error_code="author_origin_required",
                                requested_tier=request.task_tier)
    tier: CapabilityTier | None = None
    if request.task_tier is not None:
        tier = capabilities.tiers.get(request.task_tier)
        if tier is None:
            return SelectionOutcome(
                status="blocked",
                error_code="unknown_task_tier",
                requested_tier=request.task_tier,
            )

    # 1. Match requested competence scope (explicit target or tier qualified set).
    in_scope: list[RouteCandidate] = []
    for candidate in candidates:
        if request.requested_provider is not None and candidate.provider != request.requested_provider:
            continue
        if (request.requested_model is not None
                and capability_model(candidate.model) != capability_model(request.requested_model)):
            continue
        if request.requested_effort is not None and candidate.effort != request.requested_effort:
            continue
        if tier is not None and not tier.matches(candidate.model, candidate.effort):
            continue
        in_scope.append(candidate)

    if not in_scope:
        return SelectionOutcome(
            status="blocked",
            error_code="qualified_pool_exhausted",
            requested_tier=request.task_tier,
        )

    # 2. Enforce hard bans (competence & context-window safety).
    unbanned: list[RouteCandidate] = []
    banned_receipts: list[dict] = []
    for candidate in in_scope:
        if (request.estimated_context_tokens is not None and candidate.max_context_tokens is not None
                and request.estimated_context_tokens > candidate.max_context_tokens):
            banned_receipts.append(candidate.summary_dict(override_blocker="context_window_exceeded"))
            continue
        ban = next(
            (
                item
                for item in capabilities.hard_bans
                if item.triggers(
                    provider=candidate.provider,
                    model=candidate.model,
                    effort=candidate.effort,
                    model_origin=candidate.model_origin,
                    task_tier=request.task_tier,
                    estimated_context_tokens=request.estimated_context_tokens,
                )
            ),
            None,
        )
        if ban is not None:
            receipt = candidate.summary_dict(override_blocker="capability_banned")
            receipt["ban_reason"] = ban.reason
            if ban.max_context_tokens is not None:
                receipt["max_context_tokens"] = min(ban.max_context_tokens,
                                                     candidate.max_context_tokens or ban.max_context_tokens)
            banned_receipts.append(receipt)
        else:
            unbanned.append(candidate)

    if not unbanned:
        return SelectionOutcome(
            status="blocked",
            error_code="capability_banned",
            blocked_qualified=tuple(banned_receipts),
            requested_tier=request.task_tier,
        )

    # 3. For independent review, enforce session/lineage isolation as a hard gate.
    qualified_pool = unbanned
    blocked_receipts = list(banned_receipts)
    if request.purpose == "review":
        isolated = []
        for candidate in unbanned:
            if candidate.session_isolated:
                isolated.append(candidate)
            else:
                blocked_receipts.append(candidate.summary_dict(override_blocker="review_session_not_isolated"))
        if not isolated:
            return SelectionOutcome(
                status="blocked",
                error_code="review_isolation_unavailable",
                blocked_qualified=tuple(blocked_receipts),
                requested_tier=request.task_tier,
            )
        qualified_pool = isolated

    # 4. Separate live-eligible candidates from blocked qualified candidates.
    eligible_pool: list[RouteCandidate] = []
    for candidate in qualified_pool:
        blocker = candidate.effective_blocker()
        if blocker is None:
            eligible_pool.append(candidate)
        else:
            blocked_receipts.append(candidate.summary_dict(override_blocker=blocker))

    if not eligible_pool:
        return SelectionOutcome(
            status="blocked",
            error_code="qualified_pool_exhausted",
            blocked_qualified=tuple(blocked_receipts),
            requested_tier=request.task_tier,
        )

    # 5. Enforce cross-vendor review gate without silent same-vendor fallback.
    review_gap: str | None = None
    stage2_pool = eligible_pool
    if request.requires_author:
        stage2_pool, same = [], []
        for candidate in eligible_pool:
            if not candidate.confirmed_origin:
                blocked_receipts.append(candidate.summary_dict(override_blocker="model_origin_unconfirmed"))
            elif _is_cross_vendor(candidate, request.author_model_origin):
                stage2_pool.append(candidate)
            else:
                same.append(candidate)
        if stage2_pool:
            blocked_receipts.extend(c.summary_dict(override_blocker="same_model_origin") for c in same)
        elif request.cross_vendor == "prefer" and request.allow_same_vendor_fallback:
            stage2_pool = same
        if not stage2_pool:
            same_vendor = tuple(c.summary_dict() for c in sorted(same, key=lambda c: _stage2_rank_key(c, tier)))
            return SelectionOutcome(
                status="blocked",
                error_code="cross_vendor_review_unavailable",
                blocked_qualified=tuple(blocked_receipts),
                same_vendor_candidates=same_vendor,
                requested_tier=request.task_tier,
            )

    # 6. Stage 2: Optimize quota & cost strictly inside the qualified eligible pool.
    ranked = tuple(sorted(stage2_pool, key=lambda c: _stage2_rank_key(c, tier)))
    chosen = ranked[0]
    if request.purpose == "review" and not _is_cross_vendor(chosen, request.author_model_origin):
        review_gap = "same_vendor_fallback"
    return SelectionOutcome(
        status="selected",
        selected=chosen,
        ranked_qualified=ranked,
        review_gap=review_gap,
        caveats=matching_caveats(capabilities, chosen, request.conditions),
        blocked_qualified=tuple(blocked_receipts),
        requested_tier=request.task_tier,
    )


evaluate_selection = evaluate_capability_gate


def verify_native_selection(
    *,
    requested_model: str | None,
    requested_effort: str | None,
    observed_model: str | None,
    observed_effort: str | None,
    provider: str | None = None,
    model_origin: str | None = None,
    capabilities: Capabilities | None = None,
    task_tier: str | None = None,
    estimated_context_tokens: int | None = None,
    max_context_tokens: int | None = None,
) -> dict | None:
    """Detect silent host-level model/effort downgrade or policy drift after dispatch."""
    reasons: list[str] = []
    if requested_model is not None:
        if observed_model is None:
            reasons.append("model_unverified")
        elif capability_model(observed_model) != capability_model(requested_model):
            reasons.append("model_changed")
    if requested_effort is not None:
        if observed_effort is None:
            reasons.append("effort_unverified")
        elif observed_effort != requested_effort:
            reasons.append("effort_changed")
    if (estimated_context_tokens is not None and max_context_tokens is not None
            and estimated_context_tokens > max_context_tokens):
        reasons.append("context_window_exceeded")
    if capabilities is not None and observed_model is not None:
        if task_tier is not None and task_tier in capabilities.tiers:
            if not capabilities.tiers[task_tier].matches(observed_model, observed_effort):
                reasons.append("outside_qualified_tier")
        for ban in capabilities.hard_bans:
            if ban.triggers(
                provider=provider,
                model=observed_model,
                effort=observed_effort,
                model_origin=model_origin,
                task_tier=task_tier,
                estimated_context_tokens=estimated_context_tokens,
            ):
                reasons.append("capability_banned")
                break
    if not reasons:
        return None
    out: dict = {
        "code": "native_selection_mismatch",
        "reasons": reasons,
    }
    if requested_model is not None:
        out["requested_model"] = requested_model
    if requested_effort is not None:
        out["requested_effort"] = requested_effort
    if observed_model is not None:
        out["observed_model"] = observed_model
    if observed_effort is not None:
        out["observed_effort"] = observed_effort
    return out
