"""Directed quota observations. Only append() owns writes, under the cache writer lease."""

from dataclasses import dataclass, replace
from datetime import datetime
import json
import re

from chancery.common import ToolError, fingerprint, utc_microseconds
from chancery.state.modeb_schema import dump_json, read_identity, read_meta

from .quota import CODEX_PLANS, window_history
from .quota_signals import (
    BUCKET, DROP_SECONDS, DROP_US, PAGE_SECONDS, PP_SCALE, US, AccountVetoes, Point, advance_peaks, discontinuity, instant,
)


PAGE = PAGE_SECONDS
RETENTION = 28 * 86400
PAGES = RETENTION // PAGE + 1  # The oldest and newest UTC pages can both be partial.
_BREAKS = ("window_changed", "replenished", "abrupt_drop", "gap", "conflict", "clock_reversed",
           "missing_window", "insufficient_samples", "no_remaining", "binding_changed")
ROUTES = 8
GROUPS = {"codex": ("default",), "kimi": ("default",), "agy": ("gemini", "claude_gpt")}
SLOTS = {"codex": ("primary", "secondary"), "kimi": ("5h", "7d", "month_total", "month_code"),
         "agy": ("5h", "7d")}
_ERRORS = (TypeError, ValueError, KeyError, IndexError, OverflowError, RecursionError)


@dataclass(frozen=True)
class Scope:
    binding: str
    epoch: int
    generation: int = 0  # Zero is reserved for stateless observations.
    plan: str | None = None
    plan_us: int | None = None

    def matches(self, other):
        return (other is not None and self.binding == other.binding and self.epoch == other.epoch
                and self.generation == other.generation)

    def plan_changed(self, plan):
        return self.plan is not None and plan not in (None, self.plan)


@dataclass(frozen=True)
class Sample:
    us: int
    epoch: int
    generation: int
    complete: tuple[str, ...]
    points: tuple[Point, ...]
    # Most recent discontinuity per native group. Carry the watermark through
    # unsampled refreshes until a retained observation records the new segment.
    breaks: tuple[tuple[str, int, str], ...] = ()

    def encode(self):
        raw = [self.us, self.epoch, self.generation, list(self.complete),
               [[p.pool, p.slot, p.remaining, p.reset, p.minutes, p.kind] for p in self.points]]
        if self.breaks:
            raw.append([list(marker) for marker in self.breaks])
        return raw


@dataclass(frozen=True)
class History:
    latest: Sample | None = None
    samples: tuple[Sample, ...] = ()
    plan: str | None = None
    bucket: str | None = None
    diagnostic: str | None = None
    last_observed_plan: str | None = None


def binding_id(policy, route):
    # A route digest already covers program identity and native home. A change
    # of configured account on that same route also ends the observation run.
    return fingerprint(sorted((key, sub.account_scope, sorted(sub.quota_groups))
                              for key, sub in (policy.subscriptions.items() if policy else ())
                              if sub.provider == route.provider and sub.route_id in (None, route.binding.route_id)))


def _require(ok):
    if not ok:
        raise ValueError("invalid_quota_history")


def _sample(provider, raw):
    _require(type(raw) is list)
    us, epoch, generation, complete, rows = raw[:5]
    _require(len(raw) in (5, 6))
    _require(all(type(i) is int and 0 < i < 2**63 for i in (us, epoch, generation)))
    at = instant(us // US)
    _require(type(complete) is list and all(g in GROUPS[provider] for g in complete)
             and len(set(complete)) == len(complete) and type(rows) is list and len(rows) <= 4)
    points = []
    seen = set()
    for row in rows:
        _require(type(row) is list)
        group, slot, left, reset, minutes, kind = row
        _require(group in GROUPS[provider] and slot in SLOTS[provider] and left is not None
                 and (group, slot) not in seen)
        seen.add((group, slot))
        points.append(Point(group, slot, at, left, reset, minutes, kind, us % US))
    _require(all(any(p.pool == g for p in points) for g in complete))
    markers = {}
    if len(raw) == 6:
        _require(type(raw[5]) is list)
        for group, when, reason in raw[5]:
            _require(group in GROUPS[provider] and group not in markers and type(when) is int
                     and 0 < when <= us and reason in _BREAKS)
            markers[group] = (group, when, reason)
    return Sample(us, epoch, generation, tuple(complete), tuple(points), tuple(markers.values()))


def page_record(provider, start, samples):
    # Fixed arity guarantees no split for v1. Even 72 samples with four
    # windows apiece, maximal timestamps and escaped labels fit in 64 KiB.
    value = {"v": 1, "observed_us": samples[-1].us, "settings": {
        "format": "quota-history/1", "page_start": start,
        "samples": dump_json([s.encode() for s in samples])}}
    dump_json(value, limit=65535)
    decode_page(provider, start, value)
    return value


def decode_page(provider, start, record):
    data = record["settings"]
    _require(set(record) == {"v", "settings", "observed_us"} and record["v"] == 1)
    _require(set(data) == {"format", "page_start", "samples"} and data["format"] == "quota-history/1"
             and type(start) is int and start % PAGE == 0 and data["page_start"] == start
             and isinstance(data["samples"], str))
    raw = json.loads(data["samples"])
    _require(type(raw) is list and 1 <= len(raw) <= PAGE // BUCKET)
    samples = tuple(_sample(provider, row) for row in raw)
    _require(record["observed_us"] == samples[-1].us)
    last = None
    for item in samples:
        _require(item.us // US // PAGE * PAGE == start)
        if last:
            _require(item.us // US // BUCKET > last.us // US // BUCKET and item.generation >= last.generation
                     and (item.epoch == last.epoch or item.generation > last.generation))
        last = item
    return samples


def _peak_queues(data, sample):
    """One decreasing maximum queue per native window, including unsampled refreshes.

    Ages in microseconds and levels in millionths of a percentage point keep
    even four full 601-point queues inside the head's 64 KiB budget. A second
    different value in one native second breaks continuity (discontinuity()).
    """
    levels = {f"{p.pool}/{p.slot}": round(p.remaining * PP_SCALE) for p in sample.points}
    if "peaks" not in data:
        return {key: [[0, level]] for key, level in levels.items()}
    queues = json.loads(data["peaks"])
    _require(type(queues) is dict and queues.keys() == levels.keys())
    for key, rows in queues.items():
        _require(type(rows) is list and 1 <= len(rows) <= DROP_SECONDS + 1 and rows[-1] == [0, levels[key]])
        age, level = DROP_US + 1, 100 * PP_SCALE + 1
        for a, v in rows:
            _require(type(a) is int and type(v) is int and 0 <= a < age and 0 <= v < level)
            age, level = a, v
    return queues


def _vetoes(data, provider, us):
    raw = data.get("account_vetoes")
    if raw is None:
        return None
    _require(provider == "codex" and type(raw) is dict and set(raw) <= {"ordinary", "spend"})
    for value in raw.values():
        _require(type(value) is list and len(value) == 2 and all(type(t) is int for t in value)
                 and 0 < value[0] <= us and (value[1] == 0 or value[0] < value[1] < 2**63))
    return AccountVetoes(**{field: tuple(value) for field, value in raw.items()})


def _store_vetoes(data, snap):
    if snap.vetoes is not None:
        data["account_vetoes"] = {k: list(v) for k, v in (("ordinary", snap.vetoes.ordinary),
                                                         ("spend", snap.vetoes.spend)) if v}


def _decode_head(provider, record):
    data = record["settings"]
    _require(set(record) == {"v", "settings", "observed_us"} and record["v"] == 1)
    _require(set(data) <= {"format", "binding", "latest", "install_epoch", "binding_generation",
                           "observed_plan", "last_observed_plan", "last_observed_plan_us",
                           "plan_bucket", "alerts", "diagnostic", "peaks", "account_vetoes"})
    _require(type(data["install_epoch"]) is int and type(data["binding_generation"]) is int)
    _require(data["format"] == "quota-head/1" and re.fullmatch("[0-9a-f]{64}", data["binding"])
             and type(data.get("alerts", {})) is dict)
    sample = _sample(provider, data["latest"])
    _require((record["observed_us"], data["install_epoch"], data["binding_generation"])
             == (sample.us, sample.epoch, sample.generation))
    plan, bucket = data["observed_plan"], data["plan_bucket"]
    _require((plan is None and bucket is None) or (provider == "codex" and plan in CODEX_PLANS
             and bucket in ("rateLimits", "rateLimitsByLimitId.codex")))
    last = data.get("last_observed_plan", plan)
    _require(last is None or provider == "codex" and last in CODEX_PLANS)
    _require(plan is None or last == plan)
    plan_us = data.get("last_observed_plan_us")
    _require(plan_us is None or (last is not None and type(plan_us) is int and 0 < plan_us <= sample.us
                                 and (plan is None or plan_us == sample.us)))
    _require(data.get("diagnostic") in (None, "clock_reversed", "conflict"))
    return sample, _peak_queues(data, sample), _vetoes(data, provider, sample.us)


def _head(provider, record):
    return _decode_head(provider, record)[0]


def _keys(cache_key):
    return cache_key.replace("probe/quota-", "probe/qhead-"), cache_key.replace("probe/quota-", "probe/qhist-") + "-"


def _publication_scope(previous, data, epoch, binding, plan, us, *, tag_switched=False):
    """A newer catalog and a directed write must agree on their target generation."""
    same = previous.epoch == epoch and data["binding"] == binding
    last = data.get("last_observed_plan", data["observed_plan"]) if (same and not tag_switched) else None
    changed = last is not None and plan not in (None, last)
    # Equal-time disagreement is adjudicated in the existing generation.
    restart = not same or (us > previous.us and (data.get("diagnostic") is not None or changed or tag_switched))
    plan_us = us if plan is not None else (
        (data.get("last_observed_plan_us") or (previous.us if data.get("observed_plan") is not None else None))
        if same and not restart else None
    )
    return Scope(binding, epoch, previous.generation + int(restart), plan or last, plan_us)


def target_scope(db, provider, cache_key, binding, snapshot=None):
    """Return the target and, until first publication, the exact predecessor to fence."""
    plan = snapshot.observed_plan if snapshot else None
    snap_us = utc_microseconds(datetime.fromisoformat(snapshot.observed_at)) if snapshot else None
    if db is None:
        return Scope(binding, 0, plan=plan, plan_us=snap_us if plan is not None else None), None
    head, prefix = _keys(cache_key)
    epoch = read_identity(db).install_epoch
    try:
        record = read_meta(db, "inventory", head)
        if record is None:
            # A missing head with surviving pages is not a first observation.
            _require(not db.execute("SELECT 1 FROM state_meta WHERE ns='inventory' AND k GLOB ? LIMIT 1",
                                    (prefix + "*",)).fetchone())
            return Scope(binding, epoch, 1, plan, snap_us if plan is not None else None), "empty"
        latest = _head(provider, record)
        data = record["settings"]
        us = snap_us if snap_us is not None else latest.us
        scope = _publication_scope(latest, data, epoch, binding, plan, us)
        return scope, fingerprint(record) if scope.generation != latest.generation else None
    except _ERRORS as exc:
        raise ToolError("quota_unobserved", "Cannot verify quota generation.", reason="route_mismatch") from exc


def short_evidence(db, provider, cache_key, at, history):
    """Extend only the matching cache cut. A catalog read never writes the head."""
    try:
        record = read_meta(db, "inventory", _keys(cache_key)[0])
        if not record:
            return None, history, None, None
        sample, queues, vetoes = _decode_head(provider, record)
        data = record["settings"]
        if sample.us != utc_microseconds(at) or sample.epoch != read_identity(db).install_epoch:
            return None, history, None, None
        plan_us = data.get("last_observed_plan_us")
        if plan_us is None and data["observed_plan"] is not None:
            plan_us = sample.us
        scope = Scope(data["binding"], sample.epoch, sample.generation,
                      data.get("last_observed_plan", data["observed_plan"]), plan_us)
        if data.get("diagnostic") or sample.points != tuple(s.points[-1] for s in history.values()):
            return None, history, vetoes, scope
        if "peaks" not in data:
            return data["observed_plan"], history, vetoes, scope
        restored = {}
        for (group, slot), series in history.items():
            queue = tuple(map(tuple, queues[f"{group}/{slot}"]))
            # Recover only timestamps witnessed by the exact queue. Peaks
            # dropped from the five-minute samples still participate in add().
            times = {}
            for age, level in queue:
                second, remainder = divmod(sample.us - age, US)
                times[second, level] = remainder
            points = tuple(replace(p, microsecond=times.get((p.at, round(p.remaining * PP_SCALE)), p.microsecond))
                           for p in series.points)
            restored[group, slot] = replace(series, points=points, peaks=queue)
        return data["observed_plan"], restored, vetoes, scope
    except _ERRORS:
        return None, history, None, None  # read() reports malformed evidence to the resource projection.


def read(db, provider, cache_key, binding, now):
    """Use the caller's existing read cut. Never open a writer or repair evidence."""
    head, prefix = _keys(cache_key)
    try:
        record = read_meta(db, "inventory", head)
        if record is None:
            orphan = db.execute("SELECT 1 FROM state_meta WHERE ns='inventory' AND k GLOB ? LIMIT 1",
                                (prefix + "*",)).fetchone()
            return History(diagnostic="malformed_history" if orphan else None)
        latest = _head(provider, record)
        data = record["settings"]
        through = utc_microseconds(now)
        if latest.epoch != read_identity(db).install_epoch or data["binding"] != binding:
            return History(diagnostic="binding_changed")
        if data.get("diagnostic") or latest.us > through:
            return History(diagnostic=data.get("diagnostic") or "clock_reversed")
        since = through - RETENTION * US
        if latest.us < since:
            return History(diagnostic="expired")
        rows = db.execute("SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ? ORDER BY k DESC LIMIT ?",
                          (prefix + "*", PAGES + 1)).fetchall()
        _require(0 < len(rows) <= PAGES)
        samples = []
        last = None
        for key, in reversed(rows):
            start = int(key[len(prefix):])
            _require(key == prefix + f"{start:012d}")
            if (start + PAGE) * US <= since:
                continue
            for item in decode_page(provider, start, read_meta(db, "inventory", key)):
                _require(item.us <= latest.us and item.generation <= latest.generation)
                _require(not last or (last.generation <= item.generation and last.epoch <= item.epoch))
                last = item
                if item.generation == latest.generation:
                    _require(item.epoch == latest.epoch)
                    if item.us >= since:
                        samples.append(item)
        _require(last is not None and last.us // US // BUCKET == latest.us // US // BUCKET)
        _require(last.us != latest.us or last == latest)
        return History(latest, tuple(samples), data["observed_plan"], data["plan_bucket"],
                       last_observed_plan=data.get("last_observed_plan", data["observed_plan"]))
    except _ERRORS:
        return History(diagnostic="malformed_history")


def _rotate(tx, provider, observed_us):
    heads = tx._db.execute("""
        SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ?
        ORDER BY json_extract(value,'$.observed_us') DESC, k
    """, (f"probe/qhead-{provider}-*",)).fetchall()
    # Pages are half-open. Delete only pages whose last representable
    # microsecond precedes the exact cutoff. read() filters the partial edge.
    cutoff = max(0, (observed_us - RETENTION * US) // (PAGE * US) * PAGE)
    for index, (key,) in enumerate(heads):
        prefix = key.replace("probe/qhead-", "probe/qhist-") + "-"
        if index >= ROUTES:
            tx.delete_meta("inventory", key)
        for old, in tx._db.execute("""
                SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ? AND k < ?
                """, (prefix + "*", prefix + ("~" if index >= ROUTES else f"{cutoff:012d}"))).fetchall():
            tx.delete_meta("inventory", old)


def _orphan_generation(db, provider, prefix, us):
    """Recover the high-water generation, never guessing across unreadable pages."""
    rows = db.execute("SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ? LIMIT ?",
                      (prefix + "*", PAGES + 1)).fetchall()
    _require(len(rows) <= PAGES)
    high = 0
    for key, in rows:
        start = int(key[len(prefix):])
        _require(key == prefix + f"{start:012d}")
        samples = decode_page(provider, start, read_meta(db, "inventory", key))
        _require(samples[-1].us < us)
        high = max(high, samples[-1].generation)
    return high


def _marked(provider, previous, latest, queues, restart):
    # Compare *before* either 5-minute compactor discards a reading. Once a
    # newer point dominates an older one the latter can never be a future max.
    peaks, drops = {}, set()
    marks = {m[0]: m for m in previous.breaks} if previous else {}
    for group in GROUPS[provider]:
        before = {p.slot: p for p in previous.points if p.pool == group} if previous else {}
        after = {p.slot: p for p in latest.points if p.pool == group}
        boundary = restart
        if not boundary and previous and (group not in previous.complete or group not in latest.complete
                                          or before.keys() != after.keys()):
            boundary = "missing_window"
        if boundary:
            marks[group] = (group, latest.us, boundary)
        for slot, point in after.items():
            key = f"{group}/{slot}"
            # Missing siblings invalidate group calibration, not the continuity
            # of a slot that is present in both observations.
            continuous = not restart and slot in before
            reason = None
            if continuous and before[slot] != point:
                reason = discontinuity(before[slot], point)
            elapsed = latest.us - previous.us if continuous else 0
            queue = queues[key] if continuous and not reason else ()
            peaks[key], dropped = advance_peaks(queue, elapsed, point)
            if dropped:
                reason = "abrupt_drop"
            if reason == "abrupt_drop":
                drops.add((group, slot))
            if reason and (not boundary or reason == "abrupt_drop"):
                marks[group] = (group, latest.us, reason)
    return replace(latest, breaks=tuple(marks.values())), dump_json(peaks), drops


def alert_head(db, provider, cache_key, binding, snapshot):
    """Validate the current meter without scanning the 28-day history on every wake."""
    try:
        record = read_meta(db, "inventory", _keys(cache_key)[0])
        latest = _head(provider, record)
        data = record["settings"]
        if data.get("diagnostic"):
            return None, {}, data["diagnostic"], None
        if latest.epoch != read_identity(db).install_epoch or data["binding"] != binding:
            return None, {}, "binding_changed", None
        _require(latest.us == utc_microseconds(datetime.fromisoformat(snapshot.observed_at)))
        _require(latest.points == tuple(s.points[-1] for s in window_history(snapshot).values()))
        return latest, data.get("alerts", {}), None, data.get("last_observed_plan") or data["observed_plan"]
    except _ERRORS:
        return None, {}, "snapshot_mismatch", None


def append(tx, provider, cache_key, binding, observation, dispute=None, *, policy=None, route_id=None,
           tag_switched=False):
    """Return the restart reason, per-window drops and accepted scope. Never rewrite a sealed page."""
    head, prefix = _keys(cache_key)
    db = tx._db
    epoch = read_identity(db).install_epoch
    snap = observation.snapshot
    us = utc_microseconds(observation.at)
    start = us // US // PAGE * PAGE
    key = prefix + f"{start:012d}"
    record = read_meta(db, "inventory", head)
    try:
        previous, queues, _ = _decode_head(provider, record) if record else (None, {}, None)
        old = record["settings"] if record else {}
        same_binding = previous is not None and previous.epoch == epoch and old["binding"] == binding
        if previous:
            scope = _publication_scope(previous, old, epoch, binding, snap.observed_plan, us,
                                       tag_switched=bool(tag_switched and not dispute))
        else:
            scope = Scope(binding, epoch, _orphan_generation(db, provider, prefix, us) + 1,
                          snap.observed_plan, us if snap.observed_plan is not None else None)
        generation = scope.generation
        changed = generation > (previous.generation if previous else 1)
        blocked = snap.vetoes and any(snap.vetoes.deadlines_at(us))
        complete = [g.group for g in snap.groups if g.complete and not blocked]
        latest = _sample(provider, [us, epoch, generation, complete,
                         [[g.group, w.slot, w.remaining_percent, w.resets_at, w.duration_minutes, w.reset_state]
                          for g in snap.groups for w in g.windows]])
        if previous and (dispute or us < previous.us or same_binding and us == previous.us):
            if dispute or (us == previous.us and (replace(previous, breaks=()) != latest
                                                   or snap.observed_plan != old["observed_plan"]
                                                   or snap.plan_bucket != old["plan_bucket"])):
                old["diagnostic"] = dispute or "conflict"
                if us == previous.us:
                    _store_vetoes(old, snap)
                tx.put_meta("inventory", head, record)
            return None, (), None
        if dispute:
            return None, (), None
        restart = (old.get("diagnostic") or "binding_changed") if changed else None
        latest, peaks, drops = _marked(provider, previous, latest, queues, restart)
        from chancery.policy.config import QuotaAlert
        from .quota_alerts import advance
        from .subscription_tags import active_tag_map
        from .subscriptions import alert_bindings

        active_tags = active_tag_map(db, (provider,), include_quarantined=True, route_id=route_id)
        bindings = alert_bindings(policy, provider, route_id, scope.plan, active_tags=active_tags) if policy else {}
        alerts = advance(provider, policy.quota_alert if policy else QuotaAlert(), (cache_key, binding), latest,
                         {} if (changed or tag_switched) else old.get("alerts", {}), bindings=bindings, blocked=blocked)
        data = {"format": "quota-head/1", "latest": latest.encode(), "binding": binding,
                "install_epoch": epoch, "binding_generation": generation,
                "last_observed_plan": scope.plan, "peaks": peaks,
                "observed_plan": snap.observed_plan, "plan_bucket": snap.plan_bucket,
                "alerts": alerts}
        if scope.plan_us is not None:
            data["last_observed_plan_us"] = scope.plan_us
        _store_vetoes(data, snap)
        new = {"v": 1, "observed_us": us, "settings": data}
        _head(provider, new)
        dump_json(new, limit=65535)
        page = read_meta(db, "inventory", key)
        samples = decode_page(provider, start, page) if page else ()
        update = None
        if not samples or samples[-1].us // US // BUCKET < us // US // BUCKET:
            update = page_record(provider, start, (*samples, latest))
    except _ERRORS:
        # Preserve optional corrupt data for diagnostics, without breaking quota refresh.
        return None, (), None
    tx.put_meta("inventory", head, new)
    if update:
        tx.put_meta("inventory", key, update)
    _rotate(tx, provider, us)
    return restart, drops, scope
