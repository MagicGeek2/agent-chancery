"""A private, versioned projection in rc4's existing inventory probe namespace."""

from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta

from chancery.common import fingerprint, utc_microseconds
from chancery.state.modeb_schema import read_meta

from .quota import NATIVE_SOURCES, Group, QuotaSnapshot, Window, window_history
from .quota_signals import LIMIT, Point, Series, instant


ROUTES_PER_PROVIDER = 8
_GROUPS = {"codex": ("default",), "kimi": ("default",), "agy": ("gemini", "claude_gpt")}
_SLOTS = {"codex": ("primary", "secondary"), "kimi": ("5h", "7d", "month_total", "month_code"),
          "agy": ("5h", "7d")}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Observation:
    snapshot: QuotaSnapshot
    history: dict[tuple[str, str], Series]

    @property
    def at(self):
        return datetime.fromisoformat(self.snapshot.observed_at)


def cache_key(route):
    # entry_id includes the native home. The resolved executable and registration
    # matter across invocations, the local lookup PATH and launch cwd do not.
    context = {name: value for name, value in route.context if name != "PATH"}
    scope = fingerprint([route.entry_id, asdict(route.binding), route.program, context])
    return f"probe/quota-{route.provider}-{scope}"


def _encode(observation):
    snap = observation.snapshot
    groups = []
    for group in snap.groups:
        windows = []
        for w in group.windows:
            series = observation.history[group.group, w.slot]
            windows.append({
                "slot": w.slot, "reset": w.resets_at, "kind": w.reset_state, "minutes": w.duration_minutes,
                "left": w.remaining_percent, "reason": series.reason,
                "samples": [[p.at, p.remaining] for p in series.points],
            })
        groups.append({"group": group.group, "complete": group.complete, "windows": windows})
    return {"v": 1, "observed_us": utc_microseconds(observation.at),
            "settings": {"groups": groups, "ordinary": snap.ordinary_usage_allowed,
                         "spend": snap.spend_control_reached, "reset": snap.legacy_reset}}


def _restore(provider, record):
    """Check even nested data. The common metadata validator only knows settings is an object."""
    us, settings = record["observed_us"], record["settings"]
    at = _EPOCH + timedelta(microseconds=us)
    ordinary, spend, reset = settings["ordinary"], settings["spend"], settings["reset"]
    if any(v is not None and type(v) is not bool for v in (ordinary, spend)):
        raise ValueError("invalid_native_control")
    if reset is not None:
        if type(reset) is not int:
            raise ValueError("invalid_legacy_reset")
        instant(reset)
    if provider != "codex" and (ordinary, spend, reset) != (None, None, None):
        raise ValueError("unexpected_native_control")
    groups, history = [], {}
    for name, group in zip(_GROUPS[provider], settings["groups"], strict=True):
        if group["group"] != name or type(group["complete"]) is not bool:
            raise ValueError("invalid_quota_group")
        windows = []
        for row in group["windows"]:
            slot, samples = row["slot"], row["samples"]
            if (slot not in _SLOTS[provider] or (name, slot) in history or not 1 <= len(samples) <= LIMIT):
                raise ValueError("invalid_quota_slot")

            def point(t, value):
                return Point(name, slot, t, value, row["reset"], row["minutes"], row["kind"])

            latest = point(us // 1_000_000, row["left"])
            series = Series(tuple(point(t, left) for t, left in samples), row["reason"])
            if (latest.remaining is None or (series.points[-1] != latest and
                    not (series.reason in ("clock_reversed", "conflict") and series.points[-1].remaining is None))):
                raise ValueError("invalid_quota_sample")
            history[name, slot] = series
            windows.append(Window(slot, latest.minutes, latest.remaining, latest.reset, latest.kind))
        groups.append(Group(name, tuple(windows), group["complete"]))
    stamp = at.isoformat(timespec="microseconds").replace("+00:00", "Z")
    snapshot = QuotaSnapshot(NATIVE_SOURCES[provider], stamp, tuple(groups),
                             ordinary_usage_allowed=ordinary, spend_control_reached=spend, legacy_reset=reset)
    result = Observation(snapshot, history)
    if _encode(result) != record:
        raise ValueError("unexpected_quota_fields")
    return result


def load(db, route):
    if route is None or not all(route.program):
        return None
    record = read_meta(db, "inventory", cache_key(route))
    if record is not None:
        try:
            return _restore(route.provider, record)
        except (KeyError, TypeError, ValueError, OverflowError):
            # An unreadable optional probe cannot grant a provider any privileges.
            return None
    return None


def merge(state, route, snapshot, *, clock=lambda: datetime.now(UTC)):
    """The policy lease is held. Read, merge and replace exactly one bounded series set."""
    with state.write(notify=False) as tx:
        saved = load(tx._db, route)
        if saved and saved.at > datetime.fromisoformat(snapshot.observed_at):
            # An older probe can finish after a newer one. Check the wall clock
            # *inside* this transaction to distinguish that from a clock step.
            if saved.at <= clock():
                return saved
            snapshot = saved.snapshot
            history = {key: series.invalidate("clock_reversed") for key, series in saved.history.items()}
        else:
            history = window_history(snapshot, saved.history if saved else None)
        result = Observation(snapshot, history)
        record = _encode(result)
        _restore(route.provider, record)
        tx.put_meta("inventory", cache_key(route), record)
        # Version churn must not leave an unbounded number of route keys.
        stale = tx._db.execute("""
            SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ?
            ORDER BY json_extract(value, '$.observed_us') DESC, k LIMIT 1 OFFSET ?
        """, (f"probe/quota-{route.provider}-*", ROUTES_PER_PROVIDER)).fetchone()
        if stale:
            tx.delete_meta("inventory", stale[0])
    return result
