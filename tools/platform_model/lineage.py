"""Parent-side state machine for offline fixtures. No launch, IPC, credentials or state roots.

Only the request argument of prepare() models worker input. The channel is
selected by the trusted transport. Tickets and channels are process-local
object identities used by the test driver, never JSON credentials.
"""

from dataclasses import dataclass
import re

from .subjects import DIMENSIONS, Subject, conflicting_origins, label


@dataclass(frozen=True, slots=True)
class Lineage:
    actors: tuple[str, ...]
    channels: tuple[object, ...]
    nested: str
    expires_at: int

    @property
    def depth(self):
        return len(self.actors) - 1


@dataclass(frozen=True, slots=True)
class Readback:
    """A trusted adapter's response to one parent-issued challenge."""

    challenge: object
    operation: int
    reference: str
    actor: str
    effective: Subject
    revision: str
    level: str
    gate: str
    isolated: bool
    expires_at: int


@dataclass(slots=True)
class _Operation:
    number: int
    parent: Lineage
    target: str
    digest: str
    nested: str
    channel: object | None = None
    failure: str | None = None
    evidence: Readback | None = None


def _report(reason, *, operation=None, lineage=None, remaining=0, pools=()):
    return {
        "schema": "lineage-replay/1", "mode": "offline", "requires_live_admission": True,
        "state": "rejected" if reason else ("bound" if lineage else "pending_readback"),
        "reason": reason, "operation": operation.number if operation else None,
        **({"reference": operation.evidence.reference} if lineage else {}),
        "depth": lineage.depth if lineage else None, "remaining_hops": remaining,
        "nested_delegation": lineage.nested if lineage else None,
        "burst_owner": lineage.actors[0] if lineage else None, "pools": list(pools),
    }


def _time(value):
    return type(value) is int and 0 <= value <= 253402300799


class Broker:
    """One trusted coordinator, one immutable registry and policy revision, one root budget."""

    def __init__(self, root, registry, edges, *, revision, now, expires_at, max_hops,
                 max_prepared_dispatches, same_family=False):
        self._registry = dict(registry)
        self._edges = frozenset(edges)
        if (not label(root, "actor") or root not in self._registry or not label(revision, "rev")
                or type(same_family) is not bool or type(max_hops) is not int or not 0 <= max_hops <= 8
                or type(max_prepared_dispatches) is not int or not 1 <= max_prepared_dispatches <= 256
                or not _time(now) or not _time(expires_at) or expires_at <= now):
            raise ValueError("invalid_policy")
        if any(not label(key, "actor") or type(value) is not Subject for key, value in self._registry.items()):
            raise ValueError("invalid_registry")
        if conflicting_origins(self._registry.values()):
            raise ValueError("conflicting_origins")
        if any(type(edge) is not tuple or len(edge) != 2 or not set(edge) <= self._registry.keys()
               for edge in self._edges):
            raise ValueError("invalid_edge")
        if not self._registry[root].confirmed:
            raise ValueError("unverified_root")
        self._revision = revision
        self._same_family = same_family
        self._max_hops = max_hops
        self._max_prepared_dispatches = max_prepared_dispatches
        self._now = now
        self.root_channel = object()
        origin = Lineage((root,), (self.root_channel,), "allow", expires_at)
        self._connections = {self.root_channel: origin}
        self._revoked = set()
        self._keys = {}
        self._tickets = {}
        self._references = {getattr(subject, field).reference for subject in self._registry.values()
                            for field in (*DIMENSIONS, "model")}

    def advance(self, now):
        if not _time(now) or now < self._now:
            raise ValueError("invalid_time")
        self._now = now

    def revoke(self, channel):
        if type(channel) is not object or channel not in self._connections:
            raise ValueError("unknown_channel")
        self._revoked.add(channel)

    def _inactive(self, lineage):
        if self._revoked.intersection(lineage.channels):
            return "revoked"
        if self._now >= lineage.expires_at:
            return "expired"
        return None

    def _receipt(self, op):
        if op.failure:
            return _report(op.failure, operation=op)
        if op.channel is None:
            return _report(None, operation=op)
        line = self._connections[op.channel]
        if reason := self._inactive(line):
            return _report(reason, operation=op)
        remaining = self._max_hops - line.depth if line.nested == "allow" else 0
        return _report(None, operation=op, lineage=line, remaining=remaining, pools=self._registry[op.target].pools())

    def prepare(self, channel, request):
        """Return a coordinator-only ticket and a public receipt. No worker-provided lineage."""
        if type(channel) is not object or channel not in self._connections:
            return None, _report("unknown_channel")
        parent = self._connections[channel]
        if reason := self._inactive(parent):
            return None, _report(reason)
        if parent.nested != "allow":
            return None, _report("nested_denied")
        if parent.depth >= self._max_hops:
            return None, _report("hop_limit")
        if (type(request) is not dict
                or request.keys() - {"target", "request_key", "work_sha256", "nested_delegation"}
                or not label(request.get("target"), "actor") or not label(request.get("request_key"), "request")
                or type(request.get("work_sha256")) is not str
                or not re.fullmatch("[0-9a-f]{64}", request["work_sha256"])):
            return None, _report("invalid_request")
        nested = request.get("nested_delegation", "deny")
        if type(nested) is not str or nested not in ("allow", "deny"):
            return None, _report("invalid_request")
        target, digest = request["target"], request["work_sha256"]
        key = (channel, request["request_key"])
        if key in self._keys:
            ticket = self._keys[key]
            op = self._tickets[ticket]
            if (op.target, op.digest, op.nested) != (target, digest, nested):
                return None, _report("request_key_conflict")
            receipt = self._receipt(op)
            return (None if receipt["state"] == "rejected" else ticket), receipt
        source = parent.actors[-1]
        if (source, target) not in self._edges:
            return None, _report("edge_not_allowed")
        child = self._registry[target]
        if not child.confirmed:
            return None, _report("unverified_subject")
        if target in parent.actors or any(self._registry[a].identity == child.identity for a in parent.actors):
            return None, _report("cycle")
        if not self._same_family and any(child.harness.value == self._registry[a].harness.value for a in parent.actors):
            return None, _report("same_family_disabled")
        if nested == "allow" and parent.depth + 1 == self._max_hops:
            return None, _report("terminal_must_deny")
        # Only a new, validated preparation consumes root budget. Ingress needs its own rate limit.
        if len(self._tickets) >= self._max_prepared_dispatches:
            return None, _report("root_budget")
        ticket = object()
        self._keys[key] = ticket
        op = self._tickets[ticket] = _Operation(len(self._tickets) + 1, parent, target, digest, nested)
        return ticket, self._receipt(op)

    def _claim_reference(self, op, ticket, readback):
        if (type(readback) is not Readback or readback.challenge is not ticket
                or type(readback.operation) is not int or readback.operation != op.number
                or not label(readback.reference, "obs") or readback.reference in self._references):
            return False
        # Consume the observation even if the reported selection or gate then fails.
        self._references.add(readback.reference)
        return (type(readback.effective) is Subject
                and all(getattr(readback.effective, field).reference == readback.reference
                        for field in (*DIMENSIONS, "model")))

    def bind(self, ticket, readback):
        """Consume the exact challenge once after a parent-side native verification."""
        if type(ticket) is not object or ticket not in self._tickets:
            return None, _report("unknown_ticket")
        op = self._tickets[ticket]
        if op.failure or op.channel is not None:
            return None, _report("ticket_consumed", operation=op)
        expected = "broker_only" if op.nested == "allow" else "disabled"
        if reason := self._inactive(op.parent):
            op.failure = reason
        elif (not self._claim_reference(op, ticket, readback)
              or readback.actor != op.target or readback.revision != self._revision
              or readback.effective.identity != self._registry[op.target].identity):
            op.failure = "binding_mismatch"
        elif (readback.level != "native_confirmed" or readback.gate != expected
              or readback.isolated is not True or not _time(readback.expires_at)
              or readback.expires_at <= self._now):
            op.failure = "unverified_gate"
        else:
            op.evidence = readback
            op.channel = object()
            self._connections[op.channel] = Lineage(
                (*op.parent.actors, op.target), (*op.parent.channels, op.channel), op.nested,
                min(op.parent.expires_at, readback.expires_at),
            )
        return op.channel, self._receipt(op)
