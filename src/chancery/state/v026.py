"""Shared storage interfaces for v0.2.6. Callers supply the open transaction."""

from dataclasses import dataclass
from sqlite3 import Connection
from typing import Literal, NotRequired, Protocol, TypedDict


Provider = Literal["codex", "kimi", "dsh", "agy"]
Host = Literal["claude", "codex", "kimi", "dsh", "agy"]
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


class AdmissionStore(Protocol):
    def replay(self, db: Connection, key: AdmissionKey) -> AdmissionRecord | None:
        """Read the original operation using its saved fingerprint version."""

    def capacity(self, db: Connection, *, limit: int | None) -> Capacity:
        """Read the root-wide count and currently held places."""

    def reserve(self, db: Connection, key: AdmissionKey, record: AdmissionRecord, *, limit: int | None) -> None:
        """Save selection and reserve a place within the operation and prompt-intent transaction."""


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


class EvidenceStore(Protocol):
    def confirmed_settings(self, db: Connection, operation: OperationRef) -> dict[str, FieldEvidence] | None:
        """Read the last confirmed baseline of the operation's task."""

    def record_setting_effect(self, db: Connection, operation: OperationRef, effect: SettingEffect) -> None:
        """Persist the intent before an ambiguous settings write, then record its evidence."""

    def confirm_settings(self, db: Connection, operation: OperationRef, fields: dict[str, FieldEvidence]) -> None:
        """Advance the baseline when complete settings and original prompt delivery are confirmed."""

    def record_configuration(
        self, db: Connection, operation: OperationRef, turn_id: str, configuration: TurnConfiguration,
    ) -> None:
        """Save configuration evidence for one bound turn."""

    def configuration(self, db: Connection, operation: OperationRef, turn_id: str) -> TurnConfiguration:
        """Project one turn, including missing legacy evidence."""

    def mark_send_unknown(self, db: Connection, operation: OperationRef) -> None:
        """Mark a held place as uncertain, preserving the original operation."""

    def record_not_sent(self, db: Connection, operation: OperationRef, evidence: Evidence) -> None:
        """Release the place after proving neither delivery nor another attempt can occur."""

    def record_terminal(self, db: Connection, operation: OperationRef, turn_id: str, kind: str, evidence: Evidence) -> None:
        """Persist matching terminal evidence and release the place in the same transaction."""

    def record_outcome(
        self, db: Connection, operation: OperationRef, state: Literal["succeeded", "failed", "unknown"], evidence: Evidence,
    ) -> None:
        """Update only the business outcome."""

    def record_settlement(
        self, db: Connection, operation: OperationRef,
        state: Literal["pending", "settled", "partial", "unknown", "not_applicable"], evidence: Evidence,
    ) -> None:
        """Update only the settlement record."""

    def record_retirement(self, db: Connection, operation: OperationRef, receipt: RetirementReceipt) -> None:
        """Record controller and write-ownership evidence for an epoch."""

    def record_close(
        self, db: Connection, operation: OperationRef,
        native_state: Literal["pending", "closed", "unconfirmed"], evidence: Evidence,
    ) -> None:
        """Install the local close barrier and update its separate native receipt."""


class Event(TypedDict):
    binding: Binding
    kind: EventKind
    revision: str
    recorded_at: str
    facts: dict[str, object]


class Subscriber(TypedDict):
    host: Host
    recipient_key: str
    host_session: str | None
    host_context: str | None
    connection_id: str
    origin_invocation_id: str
    channel: Literal["event_wake", "scheduled_check"]
    progress_interval_seconds: int | None


class WatchProof(TypedDict):
    host: Literal["kimi", "dsh"]
    host_session: str | None
    host_context: NotRequired[str | None]


class WatchBinding(TypedDict):
    operation: OperationRef
    state: SubscriptionState
    level: Literal["pending", "session", "ticket_only", "origin_connection"]
    host_session: str | None
    host_context: str | None


class DeliveryProof(TypedDict):
    ticket: str
    operation_id: str
    event_id: int
    revision: str
    host: Host
    via: Literal["host_session", "watch_ticket", "origin_connection"]
    host_session: NotRequired[str | None]
    host_context: NotRequired[str | None]
    connection_id: NotRequired[str]
    read_invocation_id: NotRequired[str]


class DeliveryClaim(DeliveryProof):
    token: str


class Delivery(TypedDict):
    notification_id: str
    event_id: int
    ticket: str
    event: Event
    state: DeliveryState


class Schedule(TypedDict):
    revision: str
    allow_reschedule: bool
    next_at: str | None
    native_handle: NotRequired[str]


class NotificationStore(Protocol):
    def publish(self, db: Connection, event: Event) -> int:
        """Insert an event or return the identity of its saved revision."""

    def subscribe(self, db: Connection, operation: OperationRef, subscriber: Subscriber) -> str:
        """Return a ticket and link events already committed for the same operation."""

    def host_for_ticket(self, db: Connection, ticket: str) -> Literal["kimi", "dsh"] | None:
        """Return the host whose native environment the watch must check."""

    def claim_subscription(self, db: Connection, ticket: str, proof: WatchProof) -> WatchBinding | None:
        """Bind a watch ticket once, then check the original binding on rehang."""

    def pending_deliveries(self, db: Connection, ticket: str, *, limit: int) -> list[Delivery]:
        """Read pending deliveries for a bound subscription."""

    def set_subscription_state(self, db: Connection, ticket: str, state: SubscriptionState) -> None:
        """Persist an explicit pause, resume, or closure."""

    def set_schedule(self, db: Connection, ticket: str, schedule: Schedule, *, expected_revision: str | None) -> bool:
        """Advance the one-shot schedule only if its previous revision matches."""

    def claim_delivery(self, db: Connection, notification_id: str, claim: DeliveryClaim) -> bool:
        """Claim a current, deliverable revision for the bound recipient."""

    def record_delivery(
        self, db: Connection, notification_id: str,
        state: Literal["not_sent", "host_received", "delivery_unknown", "suppressed"],
        *, claim_token: str, facts: dict[str, object],
    ) -> bool:
        """Record the result of the current delivery attempt."""

    def consume(self, db: Connection, notification_id: str, proof: DeliveryProof) -> bool:
        """Consume once after checking the exact recipient and revision."""
