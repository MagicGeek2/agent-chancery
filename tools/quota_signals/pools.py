"""Opt-in, exact model bindings and allowlisted extraction from captured native replies."""

from dataclasses import dataclass, field, replace
from fractions import Fraction

from chancery.agents.quota import (
    Window, disputed_windows, normalize_codex_bucket, parse_agy_quota, parse_kimi_quota, select_codex_bucket,
)
from chancery.agents.quota_signals import QUOTA_TTL_SECONDS, US, AccountVetoes, block_deadline_us, instant_us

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
    now_us = instant_us(as_of)
    live = {item for item in bindings if item.route == route and item.since * US <= now_us < item.until * US}
    if len(live) != 1:
        return None, "conflict" if live else "unmapped"
    item = live.pop()
    if item.evidence != "native_confirmed":
        return None, "unconfirmed"
    return item, "matched"


def _record(value):
    return value if type(value) is dict else {}


def _codex(payload, group):
    _, limits = select_codex_bucket(payload, group)
    for slot in SLOTS["codex"]:
        window = _record(limits.get(slot))
        if "remainingPercent" in window and "usedPercent" in window:
            pair = (window["remainingPercent"], window["usedPercent"])
            if (any(type(p) not in (float, int) or not 0 <= p <= 100 for p in pair)
                    or sum(Fraction(str(p)) for p in pair) != 100):
                # Reject the window evidence without discarding a verified veto.
                limits = {k: v for k, v in limits.items() if k not in SLOTS["codex"]}
                break
    # Feed exactly one bucket to the existing normalizer. Never fold individualLimit into primary.
    return normalize_codex_bucket(limits, "", account=payload)


@dataclass(frozen=True, slots=True)
class _Reading:
    windows: tuple[Window, ...] = ()
    ordinary_usage_allowed: bool | None = None
    spend_control_reached: bool | None = None

    @property
    def account(self):
        return self.ordinary_usage_allowed is False or self.spend_control_reached is True

    def merge(self, other, at_us):
        windows = disputed_windows(at_us, ((self.account, self.windows), (other.account, other.windows)))
        ordinary = (self.ordinary_usage_allowed, other.ordinary_usage_allowed)
        spend = (self.spend_control_reached, other.spend_control_reached)
        return _Reading(windows, False if False in ordinary else True if True in ordinary else None,
                        True if True in spend else False if False in spend else None)

    def points(self, pool, at_us):
        at, microsecond = divmod(at_us, US)
        return tuple(Point(pool, w.slot, at, w.remaining_percent, w.resets_at,
                           w.duration_minutes, w.reset_state, microsecond) for w in self.windows)

    def zero_deadline(self, at_us):
        deadlines = [block_deadline_us(at_us, account=False, zero=w.remaining_percent == 0, reset=w.resets_at)
                     for w in self.windows]
        return max(filter(None, deadlines), default=None)

    def deadline_us(self, at_us, vetoes):
        return max(*vetoes.deadlines_at(at_us), self.zero_deadline(at_us) or 0)


def capture(binding, payload, *, status, observed_at):
    """Consume one authorized fixture; no I/O, raw payload persistence or native labels in outputs."""
    at_us = instant_us(observed_at)
    reading = _capture(binding, payload, status, at_us)
    return reading.points(binding.pool, at_us), reading.account


def _capture(binding, payload, status, at_us):
    at = at_us // US
    payload = _record(payload)
    pool = binding.pool
    name = pool.provider
    if type(status) is not int or not binding.since <= at < binding.until or binding.evidence != "native_confirmed":
        return _Reading()
    if name == "codex":
        if status != 0:
            return _Reading()
        snapshot = _codex(payload, binding.group)
    elif name == "agy":
        snapshot = parse_agy_quota(status, payload, "")
    else:
        snapshot = parse_kimi_quota(status, payload, "")
    windows = {}
    if snapshot:
        for group in snapshot.groups:
            if name == "agy" and group.group != binding.group:
                continue
            for item in group.windows:
                if item.duration_minutes is not None and item.duration_minutes > 527040:
                    continue
                windows[item.slot] = item
        return _Reading(tuple(windows[k] for k in binding.slots if k in windows),
                        snapshot.ordinary_usage_allowed, snapshot.spend_control_reached)
    return _Reading()


@dataclass(frozen=True, slots=True)
class Trace:
    binding: Binding
    series: tuple[Series, ...] = ()
    blocked: bool = False
    observed_at: int | None = None
    blocked_until: int | None = None
    microsecond: int = 0
    _reading: _Reading | None = field(default=None, repr=False)
    _vetoes: AccountVetoes = field(default=AccountVetoes(), repr=False)

    def __post_init__(self):
        if type(self.series) is not tuple or len(self.series) > len(self.binding.slots) or type(self.blocked) is not bool:
            raise ValueError("invalid_trace")
        if type(self.microsecond) is not int or not 0 <= self.microsecond < US:
            raise ValueError("invalid_timestamp")
        if self.observed_at is not None:
            if type(self.observed_at) is not int:
                raise ValueError("invalid_timestamp")
            instant(self.observed_at)
        if self.blocked_until is not None:
            if not self.blocked or self.observed_at is None or instant(self.blocked_until) <= self.observed_at:
                raise ValueError("invalid_block_reset")
        if self.blocked and self.observed_at is None:
            raise ValueError("missing_timestamp")
        for item in self.series:
            if (not item.points or item.points[-1].at != self.observed_at
                    or not self.binding.since <= item.points[0].at <= item.points[-1].at < self.binding.until):
                raise ValueError("unbound_series")

    @property
    def observed_us(self):
        return self.observed_at * US + self.microsecond if self.observed_at is not None else None

    @property
    def deadline_us(self):
        if not self.blocked:
            return None
        if self._reading is not None:
            return self._reading.deadline_us(self.observed_us, self._vetoes)
        return self.blocked_until * US if self.blocked_until is not None else self.observed_us + QUOTA_TTL_SECONDS * US

    def update(self, payload, *, status, observed_at):
        at_us = instant_us(observed_at)
        at, microsecond = divmod(at_us, US)
        reading = _capture(self.binding, payload, status, at_us)
        if self.observed_us is not None and at_us < self.observed_us:
            return replace(self, series=tuple(s.invalidate("clock_reversed") for s in self.series))
        vetoes = self._vetoes.observe(at_us, reading.ordinary_usage_allowed,
                                       reading.spend_control_reached, reading.windows)
        if at_us == self.observed_us:
            if self._reading == reading:
                return self
            prior = self._reading or _Reading()
            reading = prior.merge(reading, at_us)
            series = tuple(Series((point,)).invalidate("conflict")
                           for point in reading.points(self.binding.pool, at_us))
        else:
            # Failed probes and missing evidence cannot release an earlier veto.
            if self.blocked and reading == _Reading():
                return self
            previous = {item.points[-1].slot: item for item in self.series}
            series = tuple(previous.get(p.slot, Series()).add(p) for p in reading.points(self.binding.pool, at_us))
        deadline = reading.deadline_us(at_us, vetoes)
        until = deadline // US if deadline and deadline % US == 0 else None
        return Trace(self.binding, series, bool(deadline), at, until, microsecond, reading, vetoes)
