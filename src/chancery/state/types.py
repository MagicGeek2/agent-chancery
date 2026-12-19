"""Shared task, configuration and notification types."""

from hashlib import sha256
from dataclasses import dataclass
from typing import Literal, NotRequired, TypedDict

from chancery.providers import CALLER_HOSTS, EXECUTOR_PROVIDERS


Provider = Literal[*EXECUTOR_PROVIDERS]
Host = Literal[*CALLER_HOSTS]
WATCH_HOSTS = frozenset({"kimi", "dsh", "agy"})
EventKind = Literal[
    "completed", "failed", "start_failed", "start_unconfirmed", "observation_ended", "needs_interaction", "stuck", "progress",
]
DeliveryState = Literal["pending", "claimed", "not_sent", "host_received", "delivery_unknown", "consumed", "suppressed"]
SubscriptionState = Literal["pending_binding", "active", "paused", "closed"]


@dataclass(frozen=True)
class OperationRef:
    provider: Provider
    task_id: str
    operation_id: str


@dataclass(frozen=True)
class AdmissionKey:
    provider: Provider
    kind: Literal["dispatch", "followup"]
    request_key: str
    fingerprint: str
    fingerprint_version: Literal[1, 2]
    legacy_fingerprint: str | None = None


class SettingsPlan(TypedDict):
    """Selected settings by field, including service_tier for Codex when resolved."""

    explicit: dict[str, str]
    inherited: dict[str, str]
    resolved: dict[str, str]
    sources: dict[str, str]
    normalize_native_model_name: NotRequired[bool]
    capability: NotRequired[dict]


class AdmissionSelection(TypedDict):
    settings: SettingsPlan
    progress_interval_seconds: int | None


@dataclass(frozen=True)
class AdmissionRecord:
    operation: OperationRef
    prompt_action_id: str | None
    policy_revision: str | None
    route_id: str | None
    caller_family: str | None
    accepted_at: str
    label: str | None
    selection: AdmissionSelection | None


@dataclass(frozen=True)
class CapacityOwner:
    operation: OperationRef
    caller_family: str
    started_at: str
    send_unknown: bool
    label: str | None
    reason: str | None = None


@dataclass(frozen=True)
class Capacity:
    limit: int | None
    active: int
    uncertain: int
    available: int | None
    owners: tuple[CapacityOwner, ...]
    details: dict[str, object] | None = None


class Binding(TypedDict):
    state_root_id: str
    provider: Provider
    task_id: str
    operation_id: str
    turn_id: NotRequired[str]
    native_session_id: NotRequired[str]
    native_turn_id: NotRequired[str | int]
    connection_id: NotRequired[str]
    prompt_rpc_id: NotRequired[str | int]
    owner_epoch: NotRequired[int]
    request_id: NotRequired[str]
    generation: NotRequired[int]
    step_ref: NotRequired[str]


class FieldEvidence(TypedDict):
    value: str | None
    level: Literal["resolved", "native_session_setting", "native_turn_config", "server_reported", "unknown"]
    source: str | None
    binding: Binding
    observed_at: str | None
    reason: NotRequired[str]


class ConfiguredStep(TypedDict):
    step_ref: str
    fields: dict[str, FieldEvidence]


class EffectiveConfiguration(TypedDict):
    fields: dict[str, FieldEvidence]
    steps: list[ConfiguredStep]


class TurnConfiguration(TypedDict):
    """Codex also records service_tier in each column, with unknown evidence where needed."""

    requested: dict[str, FieldEvidence]
    thread_settings: dict[str, FieldEvidence]
    effective: EffectiveConfiguration


class Evidence(TypedDict):
    binding: Binding
    observed_at: str | None
    source_ref: str | None
    reason: NotRequired[str]


class SettingEffect(TypedDict):
    action_id: str
    field: str
    value: str
    state: Literal["attempting", "applied", "not_applied", "unconfirmed"]
    evidence: Evidence


class RetirementReceipt(TypedDict):
    owner_epoch: int
    state: Literal["waiting", "retryable", "closed", "unconfirmed"]
    write_released_at: str | None
    evidence: Evidence


def agy_read_key(claim_token):
    # The stdout receipt proves access to this watch's output without exposing
    # the internal token that permits changing its delivery state.
    return sha256(("agy notification read:" + claim_token).encode()).hexdigest()
