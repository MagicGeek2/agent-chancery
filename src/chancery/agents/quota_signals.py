"""One immutable, bounded window series. UTC seconds on the wire, microsecond precision for drop detection."""

from collections.abc import Hashable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from fractions import Fraction
from math import ceil
import re

QUOTA_TTL_SECONDS = 300
BUCKET = 300
PAGE_SECONDS = 6 * 3600
HORIZON = PAGE_SECONDS
LIMIT = HORIZON // BUCKET + 1
US = 1_000_000
DROP_SECONDS = 600
DROP_US = DROP_SECONDS * US
DROP_PP = 20
PP_SCALE = 1_000_000
MAX_GAP = 1800
MAX_TIME = 253402300799
SLOTS = ("primary", "secondary", "5h", "7d", "month_code", "month_total")
BUDGET_SLOTS = ("runs_5h", "runs_24h", "tokens_5h", "tokens_24h")
KINDS = ("scheduled", "rolling", "not_started", "unknown")
_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?"
    r"(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", re.I,
)


def instant_us(value):
    """Normalize an explicit offset or integer epoch without rounding the remainder."""
    microsecond = 0
    if isinstance(value, str) and _TIMESTAMP.fullmatch(value):
        try:
            dt = datetime.fromisoformat(value.upper())
            age = dt.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
            value = age.days * 86400 + age.seconds
            microsecond = age.microseconds
        except (ValueError, OverflowError):
            pass
    if type(value) is not int or not 0 <= value <= MAX_TIME:
        raise ValueError("invalid_timestamp")
    return value * US + microsecond


def instant(value):
    return instant_us(value) // US


def block_deadline_us(at_us, *, account, zero, reset):
    """A fresh account veto survives expired windows. Only its own reset can extend it."""
    fresh_until = at_us + QUOTA_TTL_SECONDS * US
    if account:
        return fresh_until if reset is None else max(fresh_until, reset * US)
    if zero and (reset is None or reset * US > at_us):
        return fresh_until if reset is None else reset * US
    return None


@dataclass(frozen=True, slots=True)
class AccountVetoes:
    """Last explicit (observed_us, until_us) per control. Zero records a release.

    Expiry never removes a watermark. Lexicographic maximum selects the
    newest assertion, then the longest veto over a simultaneous release.
    """
    ordinary: tuple[int, int] | None = None
    spend: tuple[int, int] | None = None

    def deadlines_at(self, at_us):
        """Return the active ordinary and spend deadlines, zero if inactive."""
        def live(value):
            return value[1] if value and value[0] <= at_us < value[1] else 0

        return live(self.ordinary), live(self.spend)

    def merge(self, other):
        def latest(a, b):
            return max(a, b) if a and b else a or b

        return AccountVetoes(latest(self.ordinary, other.ordinary), latest(self.spend, other.spend))

    def observe(self, at_us, ordinary, spend, windows):
        reset = max((w.resets_at for w in windows if w.resets_at is not None), default=None)
        until = block_deadline_us(at_us, account=True, zero=False, reset=reset)

        def evidence(value, veto):
            return None if value is None else (at_us, until if value is veto else 0)

        return self.merge(AccountVetoes(evidence(ordinary, False), evidence(spend, True)))


def number(value):
    if value is None:
        return None
    return round(float(value), 6)


@dataclass(frozen=True, slots=True)
class Point:
    pool: Hashable
    slot: str
    at: int
    remaining: int | float | None
    reset: int | None
    minutes: int | None
    kind: str = "scheduled"
    # Keep legacy bucket identity while retaining exact observation boundaries.
    microsecond: int = field(default=0, compare=False)

    @property
    def at_us(self):
        return self.at * US + self.microsecond

    def __post_init__(self):
        if self.slot not in SLOTS + BUDGET_SLOTS or self.kind not in KINDS:
            raise ValueError("invalid_window")
        if type(self.at) is not int or (self.reset is not None and type(self.reset) is not int):
            raise ValueError("invalid_timestamp")
        instant(self.at)
        if type(self.microsecond) is not int or not 0 <= self.microsecond < US:
            raise ValueError("invalid_timestamp")
        if self.reset is not None:
            instant(self.reset)
        if self.minutes is not None and (type(self.minutes) is not int or not 1 <= self.minutes <= 527040):
            raise ValueError("invalid_duration")
        value = self.remaining
        if value is not None and (type(value) not in (int, float) or not 0 <= value <= 100):
            raise ValueError("invalid_percentage")

    def boundary(self, *, now_us):
        if now_us < self.at_us:
            # Preserve the existing diagnosis for reads at least one second before observation.
            return "clock_reversed" if self.at_us - now_us >= US else "before_start"
        if self.reset is not None and self.reset * US <= now_us:
            return "expired"
        if self.kind != "scheduled":
            return self.kind
        if self.reset is None:
            return "no_reset"
        if self.minutes is None:
            return "no_duration"
        if self.at < self.reset - self.minutes * 60:
            return "before_start"
        if self.remaining is None:
            return "no_remaining"
        return None


def discontinuity(old, new):
    if old is None:
        return "insufficient_samples"
    if new.at < old.at:
        return "clock_reversed"
    if new.at == old.at:
        return "conflict"
    if (new.minutes, new.reset, new.kind) != (old.minutes, old.reset, old.kind):
        return "window_changed"
    if new.at - old.at > MAX_GAP:
        return "gap"
    if new.remaining is None:
        return "no_remaining"
    if old.remaining is None or old.boundary(now_us=old.at_us):
        return "insufficient_samples"
    drop = Fraction(str(old.remaining)) - Fraction(str(new.remaining))
    if drop < 0:
        return "replenished"
    if drop >= DROP_PP and new.at_us - old.at_us <= DROP_US:
        return "abrupt_drop"
    return None


def advance_peaks(queue, elapsed_us, point):
    """Maximum candidates, newest last. Keep ages relative to the latest observation."""
    level = round(point.remaining * PP_SCALE)
    live = [(age + elapsed_us, v) for age, v in queue if age + elapsed_us <= DROP_US]
    dropped = bool(live and live[0][1] - level >= DROP_PP * PP_SCALE)
    if dropped:
        live.clear()
    while live and live[-1][1] <= level:
        live.pop()
    return (*live, (0, level)), dropped


@dataclass(frozen=True, slots=True)
class Series:
    points: tuple[Point, ...] = ()
    reason: str = "insufficient_samples"
    # This queue is persisted only in qhead. The legacy samples stay whole seconds.
    peaks: tuple[tuple[int, int], ...] = field(default=(), compare=False, repr=False)

    def __post_init__(self):
        if (type(self.points) is not tuple or len(self.points) > LIMIT
                or self.reason not in ("insufficient_samples", "clock_reversed", "conflict", "window_changed",
                                       "gap", "no_remaining", "replenished", "abrupt_drop")):
            raise ValueError("invalid_series")
        if self.points and self.points[-1].at - self.points[0].at > HORIZON:
            raise ValueError("invalid_span")
        for p, q in zip(self.points, self.points[1:]):
            if ((p.pool, p.slot, p.reset, p.minutes, p.kind) != (q.pool, q.slot, q.reset, q.minutes, q.kind)
                    or p.at // BUCKET >= q.at // BUCKET or p.boundary(now_us=p.at_us) or q.boundary(now_us=q.at_us)
                    or q.at - p.at > MAX_GAP or p.remaining < q.remaining):
                raise ValueError("invalid_sequence")

    def add(self, point):
        last = self.points[-1] if self.points else None
        if last == point and point.microsecond <= last.microsecond:
            return self
        if last and (last.pool, last.slot) != (point.pool, point.slot):
            raise ValueError("different_series")
        reason = discontinuity(last, point) if last != point else None
        if reason in ("clock_reversed", "conflict"):
            return self.invalidate(reason)
        if reason or point.boundary(now_us=point.at_us):
            return Series((point,), reason or "insufficient_samples")
        queue = self.peaks or tuple((last.at_us - p.at_us, round(p.remaining * PP_SCALE)) for p in self.points)
        peaks, dropped = advance_peaks(queue, point.at_us - last.at_us, point)
        if dropped:
            return Series((point,), "abrupt_drop", peaks)
        points = tuple(p for p in self.points if p.at >= point.at - HORIZON and p.at // BUCKET != point.at // BUCKET)
        # Replacing the current bucket can move its timestamp past the gap
        # limit relative to the preceding *retained* point.
        if points and point.at - points[-1].at > MAX_GAP:
            return Series((point,), "gap")
        return Series((*points, point), self.reason, peaks)

    def invalidate(self, reason):
        # Retain the high-water time. Conflicts cannot be repaired by replaying either value.
        last = self.points[-1]
        blank = replace(last, remaining=None)
        return Series((blank,), reason)

    def _burn(self, now):
        last = self.points[-1]
        span = last.at - self.points[0].at
        if len(self.points) < 3 or span < 600:
            return self.reason, None, None
        delta = Fraction(str(self.points[0].remaining)) - Fraction(str(last.remaining))
        if not delta:
            return "flat", 0, None
        if delta < 1:
            return "below_resolution", None, None
        rate = delta * 3600 / span
        at = last.at + ceil(Fraction(str(last.remaining)) * 3600 / rate)
        if at > MAX_TIME or at < now:
            return "outside_horizon", rate, None
        return "estimated", rate, at

    def project(self, as_of, *, stale=None):
        return self.project_us(instant_us(as_of), stale=stale)

    def project_us(self, now_us, *, stale=None):
        now = now_us // US
        if not self.points:
            raise ValueError("empty_series")
        latest = self.points[-1]
        gap = latest.boundary(now_us=now_us)
        if now_us >= latest.at_us:
            if stale or (stale is None and now_us - latest.at_us >= QUOTA_TTL_SECONDS * US):
                gap = "stale"
            if self.reason in ("conflict", "clock_reversed") and latest.remaining is None:
                gap = self.reason
        remaining = latest.remaining
        if gap in {"expired", "clock_reversed", "stale", "conflict", "before_start"}:
            remaining = None
        seconds = elapsed = ratio = rate = at = before = None
        pace = "unknown"
        status = gap
        if latest.kind in ("scheduled", "rolling") and latest.reset is not None and now_us >= latest.at_us:
            seconds = max(0, latest.reset - now)
        if gap is None:
            elapsed = 100 - Fraction(seconds * 100, latest.minutes * 60)
            used = 100 - Fraction(str(remaining))
            status, rate, at = self._burn(now)
            before = None if at is None else at < latest.reset
            if elapsed:
                ratio = used / elapsed
                pace = "ahead" if used - elapsed > 5 else "behind" if elapsed - used > 5 else "on_pace"
            if before:
                pace = "critical"
        if remaining == 0:
            pace = "critical"
        return {
            "slot": latest.slot, "observed_at": latest.at, "duration_minutes": latest.minutes,
            "reset_state": latest.kind, "resets_at": latest.reset, "remaining_percent": number(remaining),
            "elapsed_percent": number(elapsed), "seconds_until_reset": seconds, "pace_ratio": number(ratio),
            "pace_state": pace, "rate_status": status, "sample_count": len(self.points),
            "sample_span_seconds": latest.at - self.points[0].at, "burn_pp_per_hour": number(rate),
            "estimated_exhaustion_at": at, "will_exhaust_before_reset": before,
        }
