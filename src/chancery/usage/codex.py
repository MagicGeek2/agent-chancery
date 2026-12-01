"""Interpret app-server token snapshots without writing to either usage ledger."""

from dataclasses import dataclass

from chancery.state.v026 import Binding, ConfiguredStep, EffectiveConfiguration, FieldEvidence


COUNTERS = (
    "totalTokens", "inputTokens", "cachedInputTokens", "cacheWriteInputTokens",
    "outputTokens", "reasoningOutputTokens",
)
MODEL_SETTINGS_FIELDS = ("model", "reasoning_effort")
CONFIGURATION_FIELDS = (*MODEL_SETTINGS_FIELDS, "service_tier")


def configuration_fields(values, binding: Binding, observed_at, *, level, source, missing_reason,
                         keys=CONFIGURATION_FIELDS) -> dict[str, FieldEvidence]:
    fields = {}
    for key in keys:
        if isinstance(value := values.get(key), str) and value:
            fields[key] = {"value": value, "level": level, "source": source,
                           "observed_at": observed_at, "binding": binding}
            if level == "native_turn_config":
                fields[key]["reason"] = "no_independent_server_confirmation"
        else:
            fields[key] = {"value": None, "level": "unknown", "source": source,
                           "observed_at": observed_at, "binding": binding, "reason": missing_reason}
    return fields


def effective_configuration(steps: list[ConfiguredStep], binding: Binding) -> EffectiveConfiguration:
    reason = "native_turn_configuration_unavailable" if not steps else "no_single_proven_value_for_turn"
    fields = configuration_fields({}, binding, None, level="unknown", source=None, missing_reason=reason)
    for key in fields:
        observed = [step["fields"].get(key, fields[key]) for step in steps]
        if observed and observed[0]["value"] is not None and all(fact["value"] == observed[0]["value"] for fact in observed):
            fields[key] = next((fact for fact in observed if fact["level"] == "server_reported"), observed[0])
    return {"fields": fields, "steps": steps}


def _counts(value) -> dict[str, int]:
    if not isinstance(value, dict):
        raise ValueError("Missing Codex token usage counters")
    counts = {key: value.get(key, 0 if key == "cacheWriteInputTokens" else None) for key in COUNTERS}
    if any(type(count) is not int or count < 0 for count in counts.values()):
        raise ValueError("Invalid Codex token usage counters")
    if (counts["totalTokens"] != counts["inputTokens"] + counts["outputTokens"]
            or counts["cachedInputTokens"] + counts["cacheWriteInputTokens"] > counts["inputTokens"]
            or counts["reasoningOutputTokens"] > counts["outputTokens"]):
        raise ValueError("Inconsistent Codex token usage counters")
    return counts


@dataclass(frozen=True)
class UsageSnapshot:
    thread_id: str
    native_turn_id: str
    total: dict[str, int]
    last: dict[str, int]

    @classmethod
    def from_event(cls, params: dict):
        thread_id, turn_id, usage = params.get("threadId"), params.get("turnId"), params.get("tokenUsage")
        if not all(isinstance(v, str) and v for v in (thread_id, turn_id)) or not isinstance(usage, dict):
            raise ValueError("Codex token usage is missing a thread or turn binding")
        total, last = _counts(usage.get("total")), _counts(usage.get("last"))
        if any(last[key] > total[key] for key in COUNTERS):
            raise ValueError("Codex recent usage exceeds the cumulative counters")
        return cls(thread_id, turn_id, total, last)

    @property
    def key(self) -> tuple:
        return self.thread_id, self.native_turn_id, tuple(self.total[key] for key in COUNTERS)


@dataclass(frozen=True)
class UsageAssessment:
    state: str
    advance: bool = False
    delta: dict[str, int] | None = None
    reason: str | None = None


def assess_usage(
    snapshot: UsageSnapshot,
    previous: UsageSnapshot | None,
    *,
    new_thread: bool = False,
    already_seen: bool = False,
    late: bool = False,
    previous_turn_final: bool = False,
) -> UsageAssessment:
    """Return the settlement and whether this observation can become the next baseline.

    The caller stores the consumed key, settlement, and baseline atomically.
    The flags require evidence from the task and native-frame ordering.
    """
    if already_seen or (previous is not None and previous.key == snapshot.key):
        return UsageAssessment("duplicate")
    if late:
        return UsageAssessment("unknown", reason="late_usage_snapshot")
    if previous is not None and previous.thread_id != snapshot.thread_id:
        return UsageAssessment("unknown", reason="usage_thread_mismatch")
    if previous is None and not new_thread:
        return UsageAssessment("unknown", advance=True, reason="usage_baseline_missing")

    baseline = previous.total if previous is not None else dict.fromkeys(COUNTERS, 0)
    delta = {key: snapshot.total[key] - baseline[key] for key in COUNTERS}
    if any(value < 0 for value in delta.values()):
        return UsageAssessment("unknown", reason="usage_counter_regression")
    try:
        _counts(delta)
    except ValueError:
        return UsageAssessment("unknown", reason="usage_delta_inconsistent")
    if any(delta[key] < snapshot.last[key] for key in COUNTERS):
        return UsageAssessment("unknown", reason="usage_delta_smaller_than_last")
    if (previous is not None and previous.native_turn_id != snapshot.native_turn_id
            and delta != snapshot.last and not previous_turn_final):
        return UsageAssessment("unknown", advance=True, reason="usage_cross_turn_delta_unattributed")
    return UsageAssessment("counted", advance=True, delta=delta)
