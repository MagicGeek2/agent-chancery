"""Offline claims supplied by a fixture authority, never by the delegating worker."""

from dataclasses import dataclass
import re


HARNESSES = ("claude", "codex", "kimi", "dsh", "agy", "opencode", "cursor")
ORIGINS = ("anthropic", "openai", "moonshot", "deepseek", "google")
LEVELS = ("unknown", "declared", "catalog", "native_confirmed")
DIMENSIONS = ("harness", "route", "model_origin", "account_scope")


def label(value, prefix):
    return type(value) is str and re.fullmatch(prefix + r"-[1-9][0-9]{0,5}", value) is not None


@dataclass(frozen=True, slots=True)
class Fact:
    value: str | None = None
    level: str = "unknown"
    reference: str | None = None

    def __post_init__(self):
        if type(self.level) is not str or self.level not in LEVELS:
            raise ValueError("invalid_level")
        if self.level == "unknown":
            if self.value is not None or self.reference is not None:
                raise ValueError("unknown_has_no_value")
        elif type(self.value) is not str or not self.value or not label(self.reference, "obs"):
            raise ValueError("missing_evidence")

    def describe(self):
        return {"value": self.value, "level": self.level, "reference": self.reference}


@dataclass(frozen=True, slots=True)
class Subject:
    """One effective selection. Aliases must be canonical in the whole fixture."""

    harness: Fact
    route: Fact = Fact()
    model_origin: Fact = Fact()
    account_scope: Fact = Fact()
    model: Fact = Fact()

    def __post_init__(self):
        if not all(type(getattr(self, field)) is Fact for field in (*DIMENSIONS, "model")):
            raise ValueError("invalid_fact")
        if self.harness.value not in (*HARNESSES, None) or self.model_origin.value not in (*ORIGINS, None):
            raise ValueError("unsupported_subject")
        for fact, prefix in ((self.route, "route"), (self.account_scope, "scope"), (self.model, "model")):
            if fact.value is not None and not label(fact.value, prefix):
                raise ValueError("invalid_alias")
        if self.model_origin.value is not None and self.model.value is None:
            raise ValueError("unbound_origin")

    @classmethod
    def legacy(cls, provider, reference):
        """One historical provider field establishes a harness label only."""
        return cls(Fact()) if provider in (None, "unknown") else cls(Fact(provider, "declared", reference))

    @property
    def confirmed(self):
        return all(getattr(self, field).level == "native_confirmed" for field in (*DIMENSIONS, "model"))

    @property
    def identity(self):
        if not self.confirmed:
            return None
        # A different provenance reference must not create a new destination.
        return tuple(getattr(self, field).value for field in (*DIMENSIONS, "model"))

    def describe(self):
        return {
            "schema": "platform-subject/1", "confirmed": self.confirmed,
            **{name: getattr(self, name).describe() for name in (*DIMENSIONS, "model")},
            "requires_live_admission": True,
        }

    def pools(self):
        if not self.confirmed:
            raise ValueError("unverified_subject")
        # All three gates must be charged, even if another harness uses the same account.
        return ("global", "harness/" + self.harness.value, "account/" + self.account_scope.value)


def conflicting_origins(subjects):
    """A model alias names one vendor across all routes, harnesses and accounts."""
    seen = {}
    for subject in subjects:
        origin = subject.model_origin.value
        if origin is not None and seen.setdefault(subject.model.value, origin) != origin:
            return True
    return False


@dataclass(frozen=True, slots=True)
class Contribution:
    """A pinned artifact and its complete, parent-observed production or review history."""

    principal: str
    context: str
    digest: str
    turns: tuple[Subject, ...]
    isolated: bool
    read_only: bool
    complete: bool

    def __post_init__(self):
        if (not label(self.principal, "actor") or not label(self.context, "context")
                or type(self.digest) is not str or not re.fullmatch("[0-9a-f]{64}", self.digest)
                or type(self.turns) is not tuple or any(type(item) is not Subject for item in self.turns)
                or any(type(v) is not bool for v in (self.isolated, self.read_only, self.complete))):
            raise ValueError("invalid_contribution")


@dataclass(frozen=True, slots=True)
class Participation:
    """One parent-observed turn, in order, including fallbacks."""

    operation: str
    session: str
    principal: str
    number: int
    subject: Subject


@dataclass(frozen=True, slots=True)
class _Session:
    principal: str
    context: str
    inherited_from: str | None
    isolated: bool
    read_only: bool


@dataclass(frozen=True, slots=True)
class ReviewBinding:
    operation: str
    role: str
    session: str
    responsible: str
    contribution: Contribution
    participation: tuple[Participation, ...]


class ReviewRegistry:
    """Parent-only fixture authority. Never expose registration or issuance to workers."""

    def __init__(self, identities):
        self._identities = dict(identities)
        if any(not label(actor, "actor") or not label(person, "person")
               for actor, person in self._identities.items()):
            raise ValueError("invalid_identities")
        self._sessions = {}
        self._issued = {}

    def register_session(self, session, principal, context, *, inherited_from, isolated, read_only):
        if (not label(session, "session") or session in self._sessions
                or not label(principal, "actor") or principal not in self._identities
                or not label(context, "context") or type(isolated) is not bool or type(read_only) is not bool
                or inherited_from is not None and (
                    not label(inherited_from, "session") or inherited_from not in self._sessions)):
            raise ValueError("invalid_session")
        self._sessions[session] = _Session(principal, context, inherited_from, isolated, read_only)

    def shares_lineage(self, first, second):
        def ancestors(session):
            if not label(session, "session") or session not in self._sessions:
                raise ValueError("invalid_session")
            # Parents must already be registered, so each chain ends at a root.
            sessions, contexts = set(), set()
            while session is not None:
                record = self._sessions[session]
                sessions.add(session)
                contexts.add(record.context)
                session = record.inherited_from
            return sessions, contexts

        first_sessions, first_contexts = ancestors(first)
        second_sessions, second_contexts = ancestors(second)
        return not first_sessions.isdisjoint(second_sessions) or not first_contexts.isdisjoint(second_contexts)

    def issue(self, operation, role, session, *, digest, turns, complete):
        if (not label(operation, "operation") or operation in self._issued
                or type(role) is not str or role not in ("author", "reviewer")
                or not label(session, "session") or session not in self._sessions or type(turns) is not tuple):
            raise ValueError("invalid_operation")
        source = self._sessions[session]
        for index, turn in enumerate(turns, start=1):
            if (type(turn) is not Participation or turn.operation != operation or turn.session != session
                    or turn.principal != source.principal or type(turn.number) is not int or turn.number != index):
                raise ValueError("turn_binding_mismatch")
        record = Contribution(
            source.principal, source.context, digest, tuple(t.subject for t in turns),
            source.isolated and source.inherited_from is None, source.read_only, complete,
        )
        binding = ReviewBinding(operation, role, session, self._identities[source.principal], record, turns)
        self._issued[operation] = binding
        return binding

    def recognizes(self, binding, role):
        # Equal copies, including records from another fixture, have no authority here.
        return (type(binding) is ReviewBinding and label(binding.operation, "operation")
                and self._issued.get(binding.operation) is binding and binding.role == role)

    def has_conflicts(self):
        return conflicting_origins(t.subject for row in self._issued.values() for t in row.participation)


def review(author, reviewer, *, registry=None):
    """Assess two parent-issued bindings. Claims alone cannot establish independence."""
    if (type(registry) is not ReviewRegistry or not registry.recognizes(author, "author")
            or not registry.recognizes(reviewer, "reviewer")):
        return {
            "schema": "platform-review/1", "cross_vendor_review": False, "reasons": ["unbound_contribution"],
            "shared_harness": None, "shared_account": None, "shared_model_origin": None,
            "requires_artifact_acceptance": True,
        }
    same_person = author.responsible == reviewer.responsible
    shared_history = registry.shares_lineage(author.session, reviewer.session)
    author, reviewer = author.contribution, reviewer.contribution
    turns = author.turns + reviewer.turns
    known = bool(author.turns and reviewer.turns and author.complete and reviewer.complete
                 and all(turn.confirmed for turn in turns) and not registry.has_conflicts())

    def overlap(field):
        if not known:
            return None
        left, right = ({getattr(t, field).value for t in record.turns} for record in (author, reviewer))
        return bool(left & right)

    reasons = []
    if author.digest != reviewer.digest:
        reasons.append("different_artifact")
    if same_person or author.principal == reviewer.principal:
        reasons.append("self_review")
    if author.context == reviewer.context or not reviewer.isolated or shared_history:
        reasons.append("shared_context")
    if not reviewer.read_only:
        reasons.append("reviewer_can_write")
    if not known:
        reasons.append("incomplete_evidence")
    elif overlap("model_origin"):
        reasons.append("shared_model_origin")
    return {
        "schema": "platform-review/1", "cross_vendor_review": not reasons, "reasons": reasons,
        "shared_harness": overlap("harness"), "shared_account": overlap("account_scope"),
        "shared_model_origin": overlap("model_origin"), "requires_artifact_acceptance": True,
    }
