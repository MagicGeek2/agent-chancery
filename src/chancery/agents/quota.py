"""Normalize quota evidence without retaining native account data."""

from dataclasses import dataclass
from datetime import UTC, datetime
import re
from typing import Literal

from chancery.policy.config import BUDGET_FIELDS, Budget


NATIVE_SOURCES = {"codex": "codex_rate_limits_read", "kimi": "kimi_oauth_usage", "agy": "agy_usage_cli"}
QUOTA_PROVIDERS = (*NATIVE_SOURCES, "dsh")
LOW_REMAINING = 15
ATTEMPT_OUTCOMES = frozenset({"observed", "partial", "failed"})
ATTEMPT_REASONS = frozenset({
    "timeout", "method_unsupported", "auth_required", "program_unavailable", "route_mismatch",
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
        return self.reset_state == "scheduled" and self.resets_at is not None and self.resets_at <= now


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


def _boolean(value):
    return value if type(value) is bool else None


def _positive_integer(value):
    return value if type(value) is int and value > 0 else None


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
        if not _number_between(remaining, 100):
            used = row.get("usedPercent")
            if not _number_between(used, 100):
                continue
            remaining = 100 - used
        windows.append(_window(slot, _positive_integer(row.get("windowDurationMins")), remaining,
                               _unix_second(row.get("resetsAt"))))
        known_slots += 1
    return tuple(windows), bool(windows) and known_slots == 2


def parse_codex_quota(result, observed_at):
    row = _object(result)
    ordinary = _boolean(row.get("ordinaryUsageAllowed"))
    named = _object(row.get("rateLimitsByLimitId")).get("codex")
    control = None
    for limits in (_object(named), _object(row.get("rateLimits"))):
        windows, complete = _codex_windows(limits)
        spend = _boolean(limits.get("spendControlReached"))
        if windows:
            return QuotaSnapshot(NATIVE_SOURCES["codex"], observed_at, (Group("default", windows, complete),),
                                 ordinary_usage_allowed=ordinary, spend_control_reached=spend,
                                 legacy_reset=_unix_second(limits.get("resetsAt")))
        if control is None:
            control = spend
    if ordinary is not None or control is not None:
        return QuotaSnapshot(NATIVE_SOURCES["codex"], observed_at, (Group("default", (), False),),
                             ordinary_usage_allowed=ordinary, spend_control_reached=control)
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
    for native, slot, duration in (("limit5h", "5h", 300), ("limit7d", "7d", 10080)):
        usage = _object(usages.get(native))
        ratio = usage.get("usedRatio")
        if _number_between(ratio, 1):
            windows.append(_window(slot, duration, 100 - 100 * ratio, _timestamp(_rfc3339(usage.get("resetAt")))))
    if not windows:
        return None
    return QuotaSnapshot(NATIVE_SOURCES["kimi"], observed_at, (Group("default", tuple(windows), len(windows) == 2),))


_AGY_GROUPS = (("Gemini Models", "gemini", "gemini"), ("Claude and GPT models", "claude_gpt", "3p"))
# Exact model families from the native ACP menu. An ambiguous or new family
# has no group assignment until it can be checked against native evidence.
_AGY_GEMINI_MODELS = frozenset({
    "gemini-4-neon", "gemini-4-carbon", "gemini-4-hydrogen", "gemini-4-argon",
    "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3.1-pro",
})


def agy_quota_group(model):
    return "gemini" if model in _AGY_GEMINI_MODELS else None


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
                window = _window(slot, duration, 100 * remaining, _timestamp(instant))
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
    return QuotaSnapshot(NATIVE_SOURCES["agy"], observed_at, tuple(groups))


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


def public_groups(snapshot, now, *, stale=False):
    groups = []
    for group in snapshot.groups:
        windows, remaining = [], []
        for window in group.windows:
            value = None if window.expired(now) else window.remaining_percent
            if value is not None:
                remaining.append(value)
            windows.append({"slot": window.slot, "duration_minutes": window.duration_minutes,
                            "remaining_percent": value, "resets_at": window.resets_at, "reset_state": window.reset_state})
        complete = group.complete and len(remaining) == len(windows)
        state = group_state(remaining, complete=complete, ordinary_usage_allowed=snapshot.ordinary_usage_allowed,
                            stale=stale)
        groups.append({"group": group.group, "windows": windows, "complete": complete, "state": state})
    return groups


def quota_read(provider):
    return {"tool": "info", "arguments": {"section": "quota", "provider": provider, "refresh": True}}


def quota_summary(quota, *, group=None, grouped=False):
    report = {
        **{key: quota[key] for key in ("basis", "freshness", "observed_at", "read", "hint") if key in quota},
        "groups": [{key: group[key] for key in ("group", "state")} for group in quota["groups"]],
    }
    if grouped and quota["basis"] == "native_live":
        report["target_group"] = group
        report["target_state"] = next((row["state"] for row in report["groups"] if row["group"] == group), "unknown")
    return report
