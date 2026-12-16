"""Opt-in, exact model bindings and allowlisted extraction from captured native replies."""

from dataclasses import dataclass
from fractions import Fraction

from chancery.agents.quota import parse_agy_quota, parse_codex_quota, parse_kimi_quota

from .series import Point, Pool, Series, instant


SLOTS = {"codex": ("primary", "secondary"), "kimi": ("5h", "7d", "month_total", "month_code"), "agy": ("5h", "7d")}


@dataclass(frozen=True, slots=True)
class Route:
    provider: str
    route: str
    model: str
    effort: str
    scope: str
    service_tier: str | None = None

    def __post_init__(self):
        labels = (self.route, self.model, self.effort, self.scope)
        if self.service_tier is not None:
            labels += (self.service_tier,)
        if self.provider not in SLOTS or any(not isinstance(s, str) or not s.strip() or s == "unknown"
                                             or len(s) > 128 for s in labels):
            raise ValueError("incomplete_route")


@dataclass(frozen=True, slots=True)
class Binding:
    route: Route
    pool: Pool
    group: str
    slots: tuple[str, ...]
    since: int
    until: int
    evidence: str = "unknown"

    def __post_init__(self):
        name = self.pool.provider
        if (self.route.provider != name or self.route.scope != self.pool.scope
                or not isinstance(self.group, str) or not self.group or len(self.group) > 128
                or name == "agy" and self.group not in ("gemini", "claude_gpt")
                or name == "kimi" and self.group != "default"
                or type(self.slots) is not tuple or not self.slots or len(set(self.slots)) != len(self.slots)
                or not set(self.slots) <= set(SLOTS[name])
                or self.evidence not in ("unknown", "declared", "catalog", "native_confirmed")
                or type(self.since) is not int or type(self.until) is not int or instant(self.since) >= instant(self.until)):
            raise ValueError("invalid_binding")


def resolve(route, bindings, as_of):
    """No guessing from model prefixes, client labels or unrelated account observations."""
    now = instant(as_of)
    live = {item for item in bindings if item.route == route and item.since <= now < item.until}
    if len(live) != 1:
        return None, "conflict" if live else "unmapped"
    item = live.pop()
    if item.evidence != "native_confirmed":
        return None, "unconfirmed"
    return item, "matched"


def _record(value):
    return value if type(value) is dict else {}


def _codex(payload, group):
    if payload.get("rateLimitsByLimitId") is not None and type(payload["rateLimitsByLimitId"]) is not dict:
        return None
    named = _record(payload.get("rateLimitsByLimitId"))
    limits = _record(named.get(group))
    if not named:
        legacy = _record(payload.get("rateLimits"))
        if legacy.get("limitId") == group or legacy.get("limitId") is None and group == "codex":
            limits = legacy
    if not limits or limits.get("limitId") not in (None, group):
        return None
    for slot in SLOTS["codex"]:
        window = _record(limits.get(slot))
        if "remainingPercent" in window and "usedPercent" in window:
            pair = (window["remainingPercent"], window["usedPercent"])
            if (any(type(p) not in (float, int) or not 0 <= p <= 100 for p in pair)
                    or sum(Fraction(str(p)) for p in pair) != 100):
                return None
    # Feed exactly one bucket to the existing normalizer. Never fold individualLimit into primary.
    return parse_codex_quota({"rateLimits": limits, "ordinaryUsageAllowed": payload.get("ordinaryUsageAllowed")}, "")


def capture(binding, payload, *, status, observed_at):
    """Consume one authorized fixture; no I/O, raw payload persistence or native labels in outputs."""
    at = instant(observed_at)
    payload = _record(payload)
    pool = binding.pool
    name = pool.provider
    if type(status) is not int or not binding.since <= at < binding.until or binding.evidence != "native_confirmed":
        return (), False
    if name == "codex":
        snapshot = _codex(payload, binding.group) if status == 0 else None
    elif name == "agy":
        snapshot = parse_agy_quota(status, payload, "")
    else:
        snapshot = parse_kimi_quota(status, payload, "")
    windows = {}
    blocked = name == "codex" and status == 0 and payload.get("ordinaryUsageAllowed") is False
    if snapshot:
        blocked = snapshot.ordinary_usage_allowed is False or snapshot.spend_control_reached is True
        for group in snapshot.groups:
            if name == "agy" and group.group != binding.group:
                continue
            for item in group.windows:
                if item.duration_minutes is not None and item.duration_minutes > 527040:
                    continue
                windows[item.slot] = Point(pool, item.slot, at, item.remaining_percent, item.resets_at,
                                           item.duration_minutes, item.reset_state)
    return tuple(windows[k] for k in binding.slots if k in windows), blocked


@dataclass(frozen=True, slots=True)
class Trace:
    binding: Binding
    series: tuple[Series, ...] = ()
    blocked: bool = False
    observed_at: int | None = None

    def __post_init__(self):
        if type(self.series) is not tuple or len(self.series) > len(self.binding.slots) or type(self.blocked) is not bool:
            raise ValueError("invalid_trace")
        if self.observed_at is not None:
            if type(self.observed_at) is not int:
                raise ValueError("invalid_timestamp")
            instant(self.observed_at)
        if self.blocked and self.observed_at is None:
            raise ValueError("missing_timestamp")
        for item in self.series:
            if (not item.points or item.points[-1].at != self.observed_at
                    or not self.binding.since <= item.points[0].at <= item.points[-1].at < self.binding.until):
                raise ValueError("unbound_series")

    def update(self, payload, *, status, observed_at):
        at = instant(observed_at)
        points, blocked = capture(self.binding, payload, status=status, observed_at=at)
        previous = {item.points[-1].slot: item for item in self.series}
        # A missing slot is an evidence gap. Do not reuse a different snapshot's last good window.
        if self.observed_at is not None and at <= self.observed_at:
            if at == self.observed_at and blocked == self.blocked and points == tuple(
                    item.points[-1] for item in self.series):
                return self
            reason = "clock_reversed" if at < self.observed_at else "conflict"
            blanks = tuple(item.invalidate(reason) for item in self.series)
            return Trace(self.binding, blanks, False, self.observed_at)
        return Trace(self.binding, tuple(previous.get(p.slot, Series()).add(p) for p in points), blocked, at)
