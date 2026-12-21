"""A private, versioned projection in rc4's existing inventory probe namespace."""

from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta

from chancery.common import ToolError, fingerprint, utc_microseconds
from chancery.state.modeb_schema import read_meta

from . import quota_history
from .quota import NATIVE_SOURCES, Group, QuotaSnapshot, Window, disputed_observation, window_history
from .quota_signals import LIMIT, US, AccountVetoes, Point, Series, instant


ROUTES_PER_PROVIDER = quota_history.ROUTES
_GROUPS = quota_history.GROUPS
_SLOTS = quota_history.SLOTS
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Observation:
    snapshot: QuotaSnapshot
    history: dict[tuple[str, str], Series]
    head_plan: str | None = None
    scope: quota_history.Scope | None = None

    @property
    def at(self):
        return datetime.fromisoformat(self.snapshot.observed_at)


def cache_key(route):
    # entry_id includes the native home. The resolved executable and registration
    # matter across invocations, the local lookup PATH and launch cwd do not.
    context = {name: value for name, value in route.context if name != "PATH"}
    scope = fingerprint([route.entry_id, asdict(route.binding), route.program, context])
    return f"probe/quota-{route.provider}-{scope}"


@dataclass
class ProbeBinding:
    """Pin one native registration across I/O, including its first durable generation."""
    route: object
    scope: quota_history.Scope
    predecessor: str | None

    @classmethod
    def capture(cls, db, route, policy):
        binding = quota_history.binding_id(policy, route)
        return cls(route, *quota_history.target_scope(db, route.provider, cache_key(route), binding))

    def verify(self, db, route, policy):
        current = self.capture(db, route, policy)
        if (self.route != route or not self.scope.matches(current.scope)
                or self.predecessor != current.predecessor):
            raise ToolError("quota_unobserved", "Quota binding changed.", reason="route_mismatch")


def _watch_key(route):
    return cache_key(route).replace("probe/quota-", "probe/qwatch-")


def watch_cooling(db, route, binding, epoch, now_us, latest_us, max_seconds):
    record = read_meta(db, "inventory", _watch_key(route))
    if not record or record.get("settings") != {"binding": binding, "epoch": epoch}:
        return False
    at, until = record.get("observed_us"), record.get("cooldown_us")
    return (type(at) is int and type(until) is int and latest_us <= at <= now_us < until
            and until - at <= max_seconds * US)


def record_watch_failure(state, route, binding, now, seconds):
    """Share retry timing even when an unusable response has no fresh alert head."""
    at = utc_microseconds(now)
    with state.write(notify=False) as tx:
        tx.put_meta("inventory", _watch_key(route), {
            "v": 1, "observed_us": at, "cooldown_us": at + seconds * US,
            "settings": {"binding": binding, "epoch": state.generation.install_epoch},
        })
        _trim(tx, f"probe/qwatch-{route.provider}-*")


def _trim(tx, pattern):
    stale = tx._db.execute("""
        SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ?
        ORDER BY json_extract(value, '$.observed_us') DESC, k LIMIT 1 OFFSET ?
    """, (pattern, ROUTES_PER_PROVIDER)).fetchone()
    if stale:
        tx.delete_meta("inventory", stale[0])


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
                # Only the latest timestamp carries fractional seconds in
                # legacy rows. qhead checks older peaks at full precision.
                microsecond = us % US if t == us // US else 0
                return Point(name, slot, t, value, row["reset"], row["minutes"], row["kind"], microsecond)

            latest = point(us // US, row["left"])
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
            saved = _restore(route.provider, record)
            plan, history, vetoes, scope = quota_history.short_evidence(
                db, route.provider, cache_key(route), saved.at, saved.history)
            snapshot = replace(saved.snapshot, vetoes=vetoes) if vetoes is not None else saved.snapshot.track_controls()
            return Observation(snapshot, history, plan, scope)
        except (KeyError, TypeError, ValueError, OverflowError):
            # An unreadable optional probe cannot grant a provider any privileges.
            return None
    return None


def merge(state, route, snapshot, *, policy=None, clock=lambda: datetime.now(UTC), expected=None):
    """The policy lease is held. Read, merge and replace exactly one bounded series set."""
    with state.write(notify=False) as tx:
        if expected:
            expected.verify(tx._db, route, policy)
        binding = quota_history.binding_id(policy, route)
        saved = load(tx._db, route)
        # The short cache key identifies the registration, not the account using it.
        if saved and (not saved.scope or saved.scope.binding != binding
                      or saved.scope.epoch != state.generation.install_epoch):
            saved = None
        dispute = None
        if saved and saved.at > datetime.fromisoformat(snapshot.observed_at):
            # An older probe can finish after a newer one. Check the wall clock
            # *inside* this transaction to distinguish that from a clock step.
            if saved.at <= clock():
                return saved
            dispute = "clock_reversed"
            snapshot = saved.snapshot
            history = {key: series.invalidate("clock_reversed") for key, series in saved.history.items()}
        else:
            if saved and not saved.scope.plan_changed(snapshot.observed_plan):
                prior = saved.snapshot
            elif saved:
                v = saved.snapshot.vetoes
                releases = AccountVetoes(
                    v.ordinary if v and v.ordinary and v.ordinary[1] == 0 else None,
                    v.spend if v and v.spend and v.spend[1] == 0 else None,
                ) if v else None
                floor = saved.scope.plan_us or (utc_microseconds(saved.at) if saved.head_plan is not None else None)
                if floor is not None:
                    band = AccountVetoes((floor, 0), (floor, 0))
                    releases = releases.merge(band) if releases else band
                prior = (replace(saved.snapshot, vetoes=releases)
                         if releases and (releases.ordinary or releases.spend) else None)
            else:
                prior = None
            snapshot = snapshot.track_controls(prior)
            history = window_history(snapshot, saved.history if saved else None)
        result = Observation(snapshot, history)
        record = _encode(result)
        _restore(route.provider, record)
        idempotent_repeat = bool(saved and saved.at == result.at and not dispute and record == _encode(saved))
        if saved and saved.at == result.at and not dispute and record != _encode(saved):
            dispute = "conflict"
            snapshot, history = disputed_observation(saved.snapshot, snapshot)
            result = Observation(snapshot, history)
            record = _encode(result)
            _restore(route.provider, record)
        tag_switched = False
        if not dispute and not idempotent_repeat:
            from . import subscription_tags, tag_history

            raw_acct = getattr(result.snapshot, "observed_account_id", None)
            obs_tier = getattr(result.snapshot, "observed_tier", None) or result.snapshot.observed_plan
            acct_fp = subscription_tags.account_fingerprint(
                state.generation.state_root_id, route.provider, raw_acct,
            )
            obs_us = utc_microseconds(result.at)
            reg = subscription_tags.read_registry(tx._db, route.provider)
            decision = subscription_tags.resolve_observation_tag(
                reg, policy, route.provider,
                route_id=route.binding.route_id,
                account_fp=acct_fp,
                observed_plan=obs_tier,
                observed_us=obs_us,
            )
            tag_switched = decision.switched
            subscription_tags.write_registry(tx, route.provider, decision.registry, observed_us=obs_us)
            tag_history.append_tag_observation(
                tx, route.provider, decision.tag, result.snapshot,
                account_fp=acct_fp,
                observed_plan=obs_tier,
                epoch=state.generation.install_epoch,
                generation=decision.registry.generation,
                break_reason="tag_switched" if decision.switched else None,
            )
            _persist_pacing_state(
                tx, route.provider, decision.tag, result.snapshot,
                policy=policy, obs_us=obs_us,
            )
        if getattr(result.snapshot, "observed_account_id", None) is not None:
            snapshot = replace(result.snapshot, observed_account_id=None)
            result = replace(result, snapshot=snapshot)
        restart, drops, scope = quota_history.append(
            tx, route.provider, cache_key(route), binding, result, dispute, policy=policy,
            route_id=route.binding.route_id, tag_switched=tag_switched)
        if restart or drops:
            fresh = window_history(snapshot)
            if not restart:
                fresh = {k: Series(fresh[k].points, "abrupt_drop") if k in drops else series
                         for k, series in history.items()}
            result = Observation(snapshot, fresh)
            record = _encode(result)
        tx.put_meta("inventory", cache_key(route), record)
        # Version churn must not leave an unbounded number of route keys.
        _trim(tx, f"probe/quota-{route.provider}-*")
    # Only this transaction's accepted head can lift a first-publication
    # fence or advance the watch past its own diagnostic recovery.
    if expected and scope is not None:
        recovered = (restart in ("clock_reversed", "conflict") and saved and saved.scope.matches(expected.scope)
                     and not saved.scope.plan_changed(scope.plan))
        if expected.scope.matches(scope) or recovered:
            expected.scope = scope
            expected.predecessor = None
    return replace(result, scope=scope or (saved.scope if saved else None))


def _persist_pacing_state(tx, provider: str, tag: str, snapshot, *, policy, obs_us: int) -> None:
    """Advance and persist per-tag 7d pacing hysteresis and daily cut inside the observation write tx."""
    from chancery.policy.pacing import RESERVE_CUSHION_PP, advance_hysteresis
    from chancery.usage.reservations import (
        ensure_daily_cut,
        read_journal,
        summarize_exposure,
        update_hysteresis,
    )

    if getattr(snapshot, "basis", "native_live") != "native_live":
        return
    obs_s = obs_us / US
    pause_pct = (
        max(RESERVE_CUSHION_PP, policy.quota_alert.pause_remaining_percent)
        if policy is not None and getattr(policy, "quota_alert", None) is not None
        else RESERVE_CUSHION_PP
    )
    budget = policy.budget.get(provider) if policy is not None and getattr(policy, "budget", None) else None
    tz_name = budget.timezone if budget is not None else None
    native_block = (
        getattr(snapshot, "ordinary_usage_allowed", None) is False
        or getattr(snapshot, "spend_control_reached", None) is True
    )
    journal = read_journal(tx._db, provider, tag)

    for grp in getattr(snapshot, "groups", ()) or ():
        win_5h = win_7d = None
        for w in getattr(grp, "windows", ()) or ():
            if w.slot == "5h" or w.duration_minutes == 300:
                win_5h = w
            elif w.slot == "7d" or w.duration_minutes == 10080:
                win_7d = w

        def _live_rem(w) -> float | None:
            if w is None or type(w.remaining_percent) not in (int, float):
                return None
            if not (0.0 <= float(w.remaining_percent) <= 100.0):
                return None
            if w.resets_at is not None and float(w.resets_at) <= obs_s:
                return None
            return float(w.remaining_percent)

        raw_5h = _live_rem(win_5h)
        raw_7d = _live_rem(win_7d)
        exposure = summarize_exposure(journal, group=grp.group, now_us=obs_us)
        eff_5h = max(0.0, raw_5h - float(exposure.total_5h_pp)) if raw_5h is not None else None
        eff_7d = max(0.0, raw_7d - float(exposure.total_7d_pp)) if raw_7d is not None else None
        reserve_exhausted = (
            native_block
            or (eff_7d is not None and eff_7d <= pause_pct)
            or (eff_5h is not None and eff_5h <= pause_pct)
        )

        dev_pp = None
        resets_7d = None
        if eff_7d is not None and win_7d is not None:
            resets_7d = int(win_7d.resets_at) if type(win_7d.resets_at) in (int, float) else None
            dur_s = (win_7d.duration_minutes or 10080) * 60.0
            if resets_7d is not None and resets_7d > obs_s and dur_s > 0:
                elapsed_7d = max(0.0, min(100.0, (1.0 - (resets_7d - obs_s) / dur_s) * 100.0))
                dev_pp = (100.0 - eff_7d) - elapsed_7d

        next_hyst = advance_hysteresis(
            journal.hysteresis.get(grp.group),
            group=grp.group,
            dev_pp=dev_pp,
            now_us=obs_us,
            reserve_exhausted=reserve_exhausted,
        )
        update_hysteresis(tx, provider, tag, next_hyst, now_us=obs_us)
        if raw_7d is not None:
            ensure_daily_cut(
                tx, provider, tag,
                group=grp.group,
                remaining_7d_pp=raw_7d,
                resets_at=resets_7d,
                now_us=obs_us,
                tz_name=tz_name,
                reserve_cushion_pp=pause_pct,
            )
