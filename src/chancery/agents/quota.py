"""Normalize quota evidence without retaining native account data."""

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from fractions import Fraction
import re
from typing import Literal

from chancery.providers import QUOTA_PROVIDERS as QUOTA_PROVIDERS
from chancery.policy.config import BUDGET_FIELDS, Budget

from .models import model_quota_group
from .quota_signals import US, AccountVetoes, Point, Series, block_deadline_us, instant_us


NATIVE_SOURCES = {"codex": "codex_rate_limits_read", "kimi": "kimi_oauth_usage", "agy": "agy_usage_cli"}
CODEX_PLANS = ("free", "go", "plus", "pro", "team", "business", "enterprise", "edu")
LOW_REMAINING = 15
UNTRUSTED_RATE_STATUSES = ("conflict", "clock_reversed", "before_start", "invalid")
ATTEMPT_OUTCOMES = frozenset({"observed", "partial", "failed"})
ATTEMPT_REASONS = frozenset({
    "timeout", "rpc_timeout", "no_windows", "method_unsupported", "auth_required", "program_unavailable", "route_mismatch",
    "invalid_response", "transport_error", "response_too_large", "cleanup_failed",
})
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?"
    r"(?:[Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)


@dataclass(frozen=True)
class Window:
    slot: str
    duration_minutes: int | None
    remaining_percent: float
    resets_at: int | None = None
    reset_state: Literal["scheduled", "not_started", "unknown", "rolling"] = "unknown"

    def expired(self, now):
        return self.reset_state in ("scheduled", "rolling") and self.resets_at is not None and self.resets_at <= now


@dataclass(frozen=True)
class Group:
    group: str
    windows: tuple[Window, ...]
    complete: bool


@dataclass(frozen=True)
class QuotaSnapshot:
    source: str
    observed_at: str | None
    groups: tuple[Group, ...]
    basis: Literal["native_live", "configured_budget"] = "native_live"
    ordinary_usage_allowed: bool | None = None
    spend_control_reached: bool | None = None
    legacy_reset: int | None = None
    observed_plan: str | None = None
    plan_bucket: str | None = None
    vetoes: AccountVetoes | None = None
    observed_account_id: str | None = field(default=None, repr=False, compare=False)  # ephemeral only; never serialized or logged
    observed_tier: str | None = None

    def track_controls(self, previous=None):
        """Keep the native tri-state fields intact for cache encoding and tie detection."""
        if self.source != NATIVE_SOURCES["codex"]:
            return self
        prior = previous.vetoes if previous and previous.vetoes is not None else AccountVetoes()
        vetoes = prior.observe(instant_us(self.observed_at), self.ordinary_usage_allowed, self.spend_control_reached,
                               (w for group in self.groups for w in group.windows))
        return replace(self, vetoes=vetoes)

    def controls_at(self, now_us):
        """Project live controls without changing either underlying watermark."""
        if self.vetoes is None:
            return self, 0
        ordinary, spend = self.vetoes.deadlines_at(now_us)
        snapshot = replace(self, ordinary_usage_allowed=False if ordinary else self.ordinary_usage_allowed or None,
                           spend_control_reached=True if spend else (
                               False if self.spend_control_reached is False else None))
        return snapshot, max(ordinary, spend)

    @property
    def complete(self):
        return all(group.complete for group in self.groups)

    def expired_resets(self, now):
        return frozenset(window.resets_at for group in self.groups for window in group.windows if window.expired(now))

    def usable(self, now):
        if self.ordinary_usage_allowed is False or self.spend_control_reached is True:
            return True
        if any(group.windows for group in self.groups):
            return any(not window.expired(now) for group in self.groups for window in group.windows)
        return self.ordinary_usage_allowed is not None or self.spend_control_reached is not None


@dataclass(frozen=True)
class QuotaResult:
    snapshot: QuotaSnapshot | None = None
    reason: str | None = None
    probed: bool = True
    program: tuple[str, str | None] | None = None

    @property
    def outcome(self):
        if self.snapshot is None:
            return "failed"
        return "observed" if self.snapshot.complete else "partial"


def _object(value):
    return value if isinstance(value, dict) else {}


def _number_between(value, maximum):
    return type(value) in (int, float) and 0 <= value <= maximum


def _percent(value, *, scale=1, used=False):
    # Subtract and scale before rounding. A binary tail at exactly 20 pp
    # changes which segment a new sample belongs to.
    percent = Fraction(str(value)) * scale
    return float(round(100 - percent if used else percent, 6))


def _boolean(value):
    return value if type(value) is bool else None


def _positive_integer(value):
    return value if type(value) is int and 0 < value <= 527040 else None


def _unix_second(value):
    return value if type(value) is int and 0 < value <= 253402300799 else None


def _rfc3339(value):
    if not isinstance(value, str) or _RFC3339.fullmatch(value) is None:
        return None
    try:
        instant = datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
        return instant.astimezone(UTC)
    except (ValueError, OverflowError):
        return None


def _timestamp(instant):
    if instant is None:
        return None
    age = instant - _EPOCH
    return _unix_second(age.days * 86400 + age.seconds)


def _window(slot, duration, remaining, reset=None):
    return Window(slot, duration, remaining, reset, "scheduled" if reset is not None else "unknown")


def _codex_windows(limits):
    windows = []
    known_slots = 0
    for slot in ("primary", "secondary"):
        if slot in limits and limits[slot] is None:
            known_slots += 1
            continue
        row = _object(limits.get(slot))
        remaining = row.get("remainingPercent")
        if _number_between(remaining, 100):
            remaining = _percent(remaining)
        else:
            used = row.get("usedPercent")
            if not _number_between(used, 100):
                continue
            remaining = _percent(used, used=True)
        windows.append(_window(slot, _positive_integer(row.get("windowDurationMins")), remaining,
                               _unix_second(row.get("resetsAt"))))
        known_slots += 1
    return tuple(windows), bool(windows) and known_slots == 2


def normalize_codex_bucket(limits, observed_at, *, account, bucket=None):
    """Normalize one already selected bucket. Offline bindings can select other limit IDs."""
    # Only the envelope and the selected meter can veto use of this bucket.
    def control(field, veto):
        values = (_boolean(account.get(field)), _boolean(limits.get(field)))
        return veto if veto in values else next((v for v in values if v is not None), None)

    ordinary = control("ordinaryUsageAllowed", False)
    spend = control("spendControlReached", True)
    windows, complete = _codex_windows(limits)
    plan = limits.get("planType")
    plan = plan if bucket and plan in CODEX_PLANS else None
    return QuotaSnapshot(NATIVE_SOURCES["codex"], observed_at, (Group("default", windows, complete),),
                         ordinary_usage_allowed=ordinary, spend_control_reached=spend,
                         legacy_reset=_unix_second(limits.get("resetsAt")) if windows else None,
                         observed_plan=plan, plan_bucket=bucket if plan else None)


def select_codex_bucket(row, target):
    """Select a single meter for both admission and replay, before applying any controls."""
    mapping = row.get("rateLimitsByLimitId")
    if mapping is not None and not isinstance(mapping, dict):
        return None, {}
    named = _object(_object(mapping).get(target))
    fallback = _object(row.get("rateLimits"))
    empty = None, {}
    for source, limits in ((f"rateLimitsByLimitId.{target}", named), ("rateLimits", fallback)):
        if not limits:
            continue
        identity = limits.get("limitId")
        if identity is not None and identity != target:
            break
        if source == "rateLimits" and identity is None and (target != "codex" or mapping and not named):
            break
        if (_codex_windows(limits)[0] or limits.get("spendControlReached") is True
                or limits.get("ordinaryUsageAllowed") is False):
            return source, limits
        if not empty[1] and (all(slot in limits and limits[slot] is None for slot in ("primary", "secondary"))
                             or type(limits.get("spendControlReached")) is bool
                             or type(limits.get("ordinaryUsageAllowed")) is bool):
            empty = source, limits
    return empty


def parse_codex_quota(result, observed_at):
    row = _object(result)
    bucket, limits = select_codex_bucket(row, "codex")
    if limits or any(type(row.get(k)) is bool for k in ("ordinaryUsageAllowed", "spendControlReached")):
        snap = normalize_codex_bucket(limits, observed_at, account=row, bucket=bucket)
        from .subscription_tags import extract_native_identity

        raw_id, tier = extract_native_identity("codex", row, selected_limits=limits)
        eff_tier = snap.observed_plan or tier
        if raw_id is not None or eff_tier != snap.observed_tier:
            snap = replace(snap, observed_account_id=raw_id, observed_tier=eff_tier)
        return snap
    return None


def codex_quota_hint(snapshot):
    if snapshot is None or not (windows := snapshot.groups[0].windows):
        return None
    by_slot = {window.slot: window.remaining_percent for window in windows}
    resets = (window.resets_at for window in windows if window.resets_at is not None)
    return {
        "source": NATIVE_SOURCES["codex"], "observed_at": snapshot.observed_at,
        "primary_remaining_percent": by_slot.get("primary"),
        "secondary_remaining_percent": by_slot.get("secondary"),
        "resets_at": min(resets, default=snapshot.legacy_reset),
        "low_remaining": any(value <= LOW_REMAINING for value in by_slot.values()),
    }


def parse_kimi_quota(status, result, observed_at):
    row = _object(result)
    data = _object(row.get("data"))
    if (type(status) is not int or status != 200 or type(row.get("code")) is not int
            or row["code"] != 0 or data.get("kind") != "ok"):
        return None
    usages = _object(_object(data.get("quota")).get("usages"))
    windows = []
    invalid = False
    for native, slot, duration in (("limit5h", "5h", 300), ("limit7d", "7d", 10080),
                                   ("monthTotal", "month_total", None), ("monthCode", "month_code", None)):
        usage = _object(usages.get(native))
        ratio = usage.get("usedRatio")
        if _number_between(ratio, 1):
            remaining = _percent(ratio, scale=100, used=True)
            reset = _timestamp(_rfc3339(usage.get("resetAt")))
            windows.append(Window(slot, duration, remaining, reset, "rolling") if slot == "5h"
                           else _window(slot, duration, remaining, reset))
        elif usages.get(native) is not None:
            invalid = True
    if not windows:
        return None
    complete = not invalid and windows[0].slot == "5h" and len(windows) >= 2
    from .subscription_tags import extract_native_identity

    raw_id, tier = extract_native_identity("kimi", row)
    return QuotaSnapshot(NATIVE_SOURCES["kimi"], observed_at, (Group("default", tuple(windows), complete),),
                         observed_account_id=raw_id, observed_tier=tier)


_AGY_GROUPS = (("Gemini Models", "gemini", "gemini"), ("Claude and GPT models", "claude_gpt", "3p"))
# Exact model families from the native ACP menu. An ambiguous or new family
# has no group assignment until it can be checked against native evidence.
_AGY_GEMINI_MODELS = frozenset({
    "gemini-4-neon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-helium", "gemini-4-argon",
    "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3.1-pro",
})
_AGY_CLAUDE_MODELS = frozenset({"claude-opus-5-5", "claude-sonnet-5-5"})
_AGY_COMBINATIONS = {
    f"{family}-{effort}": family
    for family in (*_AGY_CLAUDE_MODELS, "gemini-4-carbon", "gemini-4-neon", "gemini-4-hydrogen", "gemini-helium")
    for effort in ("low", "medium", "high", "xhigh")
    if effort != "xhigh" or family in ("gemini-4-neon", "gemini-4-hydrogen", "gemini-helium")
}


def agy_quota_group(model, *, override_path=None):
    if not isinstance(model, str):
        return None
    family = _AGY_COMBINATIONS.get(model, model)
    if override_path is not None:
        if group := model_quota_group(model, "agy", override_path=override_path):
            return group
        if family != model and (group := model_quota_group(family, "agy", override_path=override_path)):
            return group
    if family in _AGY_GEMINI_MODELS:
        return "gemini"
    return "claude_gpt" if family in _AGY_CLAUDE_MODELS else None


def _agy_reset(bucket):
    values = [_rfc3339(bucket[key]) for key in ("reset_at", "reset_time") if key in bucket]
    return values[0] if values and all(instant == values[0] for instant in values) else None


def _agy_windows(rows, name, prefix):
    windows = []
    for native, slot, duration in (("5h", "5h", 300), ("weekly", "7d", 10080)):
        values = set()
        for row in rows:
            if _object(row).get("name") != name or not isinstance(buckets := row.get("buckets"), list):
                continue
            for bucket in buckets:
                bucket = _object(bucket)
                if bucket.get("id") != f"{prefix}-{native}" or bucket.get("window") != native:
                    continue
                remaining = bucket.get("remaining_fraction")
                if not _number_between(remaining, 1):
                    values.add(None)
                    continue
                instant = _agy_reset(bucket)
                window = _window(slot, duration, _percent(remaining, scale=100), _timestamp(instant))
                if instant == _EPOCH and remaining == 1:
                    window = Window(slot, duration, 100, reset_state="not_started")
                values.add(window)
        if len(values) == 1 and None not in values:
            windows.append(values.pop())
    return tuple(windows)


def parse_agy_quota(exit_code, result, observed_at):
    row = _object(result)
    command = _object(row.get("command"))
    if type(exit_code) is not int or exit_code != 0 or row.get("status") != "SUCCESS" or command.get("name") != "usage":
        return None
    rows = _object(command.get("data")).get("groups")
    if not isinstance(rows, list):
        return None
    groups = []
    for name, group, prefix in _AGY_GROUPS:
        windows = _agy_windows(rows, name, prefix)
        groups.append(Group(group, windows, len(windows) == 2))
    if not any(group.windows for group in groups):
        return None
    from .subscription_tags import extract_native_identity

    raw_id, tier = extract_native_identity("agy", row)
    return QuotaSnapshot(NATIVE_SOURCES["agy"], observed_at, tuple(groups),
                         observed_account_id=raw_id, observed_tier=tier)


def configured_quota(budget: Budget, recent_usage, observed_at=None):
    windows = []
    for key in BUDGET_FIELDS:
        if (limit := getattr(budget, key)) is None:
            continue
        slot = key.removeprefix("max_")
        used = recent_usage.get(slot, 0)
        remaining = 0.0 if used >= limit else (limit - used) / limit * 100.0
        windows.append(Window(slot, 300 if slot.endswith("5h") else 1440, remaining, reset_state="rolling"))
    return QuotaSnapshot("policy_budget", observed_at, (Group("default", tuple(windows), True),),
                         basis="configured_budget")


def group_state(windows, *, complete, ordinary_usage_allowed=None, stale=False):
    if stale:
        return "unknown"
    if ordinary_usage_allowed is False:
        return "ordinary_blocked"
    if any(value <= 0 for value in windows):
        return "exhausted"
    if any(value <= LOW_REMAINING for value in windows):
        return "low_remaining"
    return "ok" if complete and windows else "unknown"


def window_history(snapshot, previous=None, *, now=None):
    """Keep just the slots seen this time, with one independent series per group and slot."""
    at, microsecond = divmod(instant_us(snapshot.observed_at), US) if snapshot.observed_at is not None else (int(now), 0)
    history = {}
    for group in snapshot.groups:
        for window in group.windows:
            key = group.group, window.slot
            point = Point(*key, at, window.remaining_percent, window.resets_at,
                          window.duration_minutes, window.reset_state, microsecond)
            history[key] = (previous or {}).get(key, Series()).add(point)
    return history


def disputed_windows(at_us, sources):
    """Choose one whole window per slot, using only its own blocking evidence."""
    veto = any(account for account, _ in sources)
    choices = {}
    for account, windows in sources:
        for w in windows:
            if w.expired(at_us // US):
                continue
            until = block_deadline_us(at_us, account=account, zero=w.remaining_percent == 0, reset=w.resets_at)
            if veto and until is None:
                # A non-blocking reply cannot extend an account veto beyond TTL.
                continue
            # Resolve equal deadlines deterministically without inventing a reset.
            rank = (until or 0, w.remaining_percent == 0, w.resets_at is None,
                    w.resets_at, w.duration_minutes or 0, w.reset_state, w.remaining_percent)
            if w.slot not in choices or rank > choices[w.slot][0]:
                choices[w.slot] = rank, w
    return tuple(choices[slot][1] for slot in sorted(choices))


def disputed_observation(previous, current):
    """Discard attribution and rate evidence, retaining the union of tied vetoes."""
    at_us = instant_us(current.observed_at)
    tied = (previous, current)
    ordinary = {s.ordinary_usage_allowed for s in tied}
    spend = {s.spend_control_reached for s in tied}
    groups = []
    for group in current.groups:
        sources = [(s.ordinary_usage_allowed is False or s.spend_control_reached is True, g.windows)
                   for s in tied for g in s.groups if g.group == group.group]
        groups.append(replace(group, windows=disputed_windows(at_us, sources), complete=False))
    snap = replace(current, groups=tuple(groups), observed_plan=None, plan_bucket=None, legacy_reset=None,
                   observed_account_id=None, observed_tier=None,
                   ordinary_usage_allowed=False if False in ordinary else True if True in ordinary else None,
                   spend_control_reached=True if True in spend else False if False in spend else None)
    return snap, {k: series.invalidate("conflict") for k, series in window_history(snap).items()}


def advice(states):
    states = set(states)
    return next((key for key in ("native_block", "critical", "unknown", "ahead", "on_pace", "behind")
                 if key in states), "unknown")


def public_groups(snapshot, now, *, stale=False, history=None):
    if history is None:
        history = window_history(snapshot, now=now)
    groups = []
    for group in snapshot.groups:
        windows, remaining = [], []
        for window in group.windows:
            signal = history[group.group, window.slot].project_us(round(now * US), stale=stale)
            signal.pop("observed_at")
            # Disputed rates cannot supply positive capacity. A zero still
            # vetoes this slot until its own reset, independently of plan identity.
            disputed_zero = window.remaining_percent == 0 and signal["rate_status"] in ("conflict", "clock_reversed")
            invalid = window.expired(now) or (signal["rate_status"] in UNTRUSTED_RATE_STATUSES and not disputed_zero)
            value = None if invalid else window.remaining_percent
            if value is not None:
                remaining.append(value)
            windows.append({**signal, "duration_minutes": window.duration_minutes, "remaining_percent": value})
        complete = group.complete and len(remaining) == len(windows)
        state = group_state(remaining, complete=complete, ordinary_usage_allowed=snapshot.ordinary_usage_allowed,
                            stale=stale)
        if not stale and state != "ordinary_blocked" and snapshot.spend_control_reached is True:
            state = "exhausted"
        elif not stale and not windows and state == "unknown" and snapshot.source == NATIVE_SOURCES["codex"]:
            state = "no_windows"
        scheduled = [row for row in windows if row["reset_state"] != "rolling"]
        levels = [row["pace_state"] for row in windows
                  if not (row["reset_state"] == "rolling" and row["pace_state"] == "unknown" and scheduled)]
        if not complete or any(row["rate_status"] in ("abrupt_drop", "replenished", "conflict", "clock_reversed")
                               for row in windows):
            levels.append("unknown")
        if snapshot.ordinary_usage_allowed is False or snapshot.spend_control_reached is True:
            levels.append("native_block")
        groups.append({"group": group.group, "windows": windows, "complete": complete, "state": state,
                       "advice": "unknown" if stale else advice(levels)})
    return groups


def quota_read(provider):
    return {"tool": "info", "arguments": {"section": "quota", "provider": provider, "refresh": True}}


def quota_summary(quota, *, group=None, grouped=False):
    report = {
        **{key: quota[key] for key in ("basis", "freshness", "observed_at", "read", "hint", "cost_budget", "usage_cost", "pricing",
                                        "quota_scope", "age_seconds", "advice", "diagnostic")
           if key in quota},
        "groups": quota["groups"],
    }
    if grouped and quota["basis"] == "native_live":
        report["target_group"] = group
        report["target_state"] = next((row["state"] for row in report["groups"] if row["group"] == group), "unknown")
        report["advice"] = next((row["advice"] for row in report["groups"] if row["group"] == group), "unknown")
    if quota.get("last_attempt") is not None:
        report["last_attempt"] = quota["last_attempt"]
    return report
