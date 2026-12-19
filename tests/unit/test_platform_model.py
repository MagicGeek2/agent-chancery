"""No provider launches. Only the parent fixture can select transport and readback evidence."""

from dataclasses import replace
from itertools import product
import json
from pathlib import Path
import re

import pytest

from chancery.api.identity import CALLER_FAMILIES, CallerIdentity
from chancery.common import ToolError
from chancery.policy.combinations import PROVIDERS
from tools.platform_model.lineage import Broker, Readback
from tools.platform_model.subjects import (
    DIMENSIONS, HARNESSES, Contribution, Fact, Participation, ReviewRegistry, Subject, review,
)


def _fact(value, ref="obs-1"):
    return Fact(value, "native_confirmed", ref)


def _subject(harness, vendor, model, *, scope="scope-1", route="route-1"):
    return Subject(_fact(harness), _fact(route), _fact(vendor), _fact(scope), _fact(model))


GEMINI = _subject("agy", "google", "model-1")
CLAUDE = _subject("agy", "anthropic", "model-2")
CODEX = _subject("codex", "openai", "model-3", scope="scope-2")
OTHER = _subject("cursor", "google", "model-4")
OPENCODE = _subject("opencode", "anthropic", "model-5")
REGISTRY = {
    "actor-1": GEMINI, "actor-2": CLAUDE, "actor-3": CODEX, "actor-4": OTHER, "actor-5": OPENCODE,
    "actor-6": replace(GEMINI, model=_fact("model-1", "obs-3")),
    "actor-7": Subject.legacy("kimi", "obs-4"),
}
EDGES = frozenset(product(REGISTRY, repeat=2))
AUTHOR = Contribution("actor-1", "context-1", "a" * 64, (GEMINI,), False, False, True)
REVIEWER = Contribution("actor-2", "context-2", "a" * 64, (CLAUDE,), True, True, True)


def _register(parent, author=AUTHOR, reviewer=REVIEWER, *, inherited_from=None):
    for index, record in enumerate((author, reviewer), start=1):
        parent.register_session(
            f"session-{index}", record.principal, record.context, isolated=record.isolated, read_only=record.read_only,
            inherited_from=inherited_from if index == 2 else None,
        )


def _issue(parent, index, record, *, session=None):
    operation = f"operation-{index}"
    if session is None:
        session = f"session-{index}"
    turns = tuple(Participation(operation, session, record.principal, n, subject)
                  for n, subject in enumerate(record.turns, start=1))
    return parent.issue(operation, "author" if index == 1 else "reviewer", session,
                        digest=record.digest, turns=turns, complete=record.complete)


def _observed_review(author, reviewer):
    """Vary trusted observations, including incomplete histories, in independent fixtures."""
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    _register(parent, author, reviewer)
    return review(_issue(parent, 1, author), _issue(parent, 2, reviewer), registry=parent)


def _broker(**options):
    config = dict(root="actor-1", registry=REGISTRY, edges=EDGES, now=100, expires_at=200,
                  revision="rev-1", max_hops=3, max_prepared_dispatches=8)
    return Broker(**{**config, **options})


def _request(target="actor-3", *, key="request-1", nested="deny"):
    return {"target": target, "request_key": key, "work_sha256": "b" * 64, "nested_delegation": nested}


def _readback(ticket, target="actor-3", *, nested="deny", operation=1, reference=None):
    ref = reference if reference is not None else f"obs-{100 + operation}"
    effective = Subject(*(_fact(getattr(REGISTRY[target], key).value, ref) for key in (*DIMENSIONS, "model")))
    return Readback(ticket, operation, ref, target, effective, "rev-1", "native_confirmed",
                    "disabled" if nested == "deny" else "broker_only", True, 250)


def _enter(broker, channel, target, *, nested="allow", key="request-1"):
    request = _request(target, nested=nested, key=key)
    ticket, pending = broker.prepare(channel, request)
    assert ticket and pending["state"] == "pending_readback" and pending["remaining_hops"] == 0
    assert pending["requires_live_admission"] is True and pending["mode"] == "offline"
    observed = _readback(ticket, target, nested=nested, operation=pending["operation"])
    connection, report = broker.bind(ticket, observed)
    assert "reference" not in pending and report.get("reference") == observed.reference
    assert connection and report["state"] == "bound" and report["operation"] == pending["operation"]
    assert report["requires_live_admission"] is True and report["reason"] is None
    assert broker.prepare(channel, request) == (ticket, report)
    assert report["burst_owner"] == "actor-1"
    return connection, report


def _rejected(result, reason):
    handle, report = result
    assert handle is None
    assert report["schema"] == "lineage-replay/1" and report["mode"] == "offline"
    assert report["state"] == "rejected" and report["reason"] == reason
    assert report["requires_live_admission"] is True and report["remaining_hops"] == 0
    assert report["pools"] == [] and report["burst_owner"] is None
    assert json.loads(json.dumps(report, allow_nan=False)) == report


@pytest.mark.parametrize("harness", HARNESSES)
def test_legacy_harness_has_no_inferred_backend_or_account(harness):
    legacy = Subject.legacy(harness, "obs-2")
    assert legacy.harness.level == "declared" and not legacy.confirmed and legacy.identity is None
    report = legacy.describe()
    assert report["schema"] == "platform-subject/1" and report["requires_live_admission"]
    assert all(report[field]["level"] == "unknown" for field in ("route", "model_origin", "account_scope", "model"))
    with pytest.raises(ValueError, match="unverified_subject"):
        legacy.pools()


def test_no_expansion_of_the_live_allowed_families():
    assert set(CALLER_FAMILIES) == {"claude", "codex", "kimi", "dsh", "agy"}
    assert set(PROVIDERS) == (set(CALLER_FAMILIES) - {"claude"}) | {"grok"}
    for provider in set(PROVIDERS).intersection(CALLER_FAMILIES):
        with pytest.raises(ToolError) as error:
            CallerIdentity(provider, "handshake").check_delegation(provider)
        assert error.value.code == "same_provider_delegation"
    assert Subject.legacy("unknown", None).harness == Fact()
    assert Subject.legacy(None, None).harness == Fact()


def test_same_harness_different_vendor_is_model_separation_not_a_second_account_pool():
    assert _observed_review(AUTHOR, REVIEWER) == {
        "schema": "platform-review/1", "cross_vendor_review": True, "reasons": [],
        "shared_harness": True, "shared_account": True, "shared_model_origin": False,
        "requires_artifact_acceptance": True,
    }
    assert GEMINI.pools() == CLAUDE.pools() == ("global", "harness/agy", "account/scope-1")
    assert OPENCODE.pools()[2] == CLAUDE.pools()[2] and OPENCODE.pools()[1] != CLAUDE.pools()[1]
    assert CODEX.pools()[2] != CLAUDE.pools()[2]
    report = _observed_review(AUTHOR, replace(REVIEWER, turns=(OTHER,)))
    assert not report["shared_harness"] and report["shared_model_origin"] and not report["cross_vendor_review"]
    assert _observed_review(AUTHOR, replace(REVIEWER, turns=(CODEX, OPENCODE)))["cross_vendor_review"]


@pytest.mark.parametrize("changes,reason", [
    ({"principal": AUTHOR.principal}, "self_review"),
    ({"digest": "b" * 64}, "different_artifact"),
    ({"context": AUTHOR.context}, "shared_context"),
    ({"isolated": False}, "shared_context"),
    ({"read_only": False}, "reviewer_can_write"),
    ({"turns": ()}, "incomplete_evidence"),
    ({"complete": False}, "incomplete_evidence"),
    ({"turns": (CLAUDE, Subject.legacy("cursor", "obs-1"))}, "incomplete_evidence"),
    ({"turns": (CODEX, OTHER)}, "shared_model_origin"),
    ({"turns": (replace(GEMINI, model_origin=_fact("openai")),)}, "incomplete_evidence"),
])
def test_independence_checks_every_turn_and_the_same_artifact(changes, reason):
    verdict = _observed_review(AUTHOR, replace(REVIEWER, **changes))
    assert not verdict["cross_vendor_review"] and reason in verdict["reasons"]
    if reason == "incomplete_evidence":
        assert verdict["shared_model_origin"] is verdict["shared_account"] is None


@pytest.mark.parametrize("dimension", (*DIMENSIONS, "model"))
def test_catalog_is_not_a_native_effective_observation(dimension):
    lowered = replace(CLAUDE, **{dimension: replace(getattr(CLAUDE, dimension), level="catalog")})
    assert not lowered.confirmed
    assert _observed_review(AUTHOR, replace(REVIEWER, turns=(lowered,)))["reasons"] == ["incomplete_evidence"]
    broker = _broker(registry={**REGISTRY, "actor-2": lowered}, same_family=True)
    _rejected(broker.prepare(broker.root_channel, _request("actor-2")), "unverified_subject")


def test_rejects_raw_identifiers_in_a_public_subject():
    for fact in (("value", "unknown", None), ("value", "catalog", None),
                 (None, "native_confirmed", "obs-1"), ("v", "unsupported", "obs-1")):
        with pytest.raises(ValueError):
            Fact(*fact)
    for name in (*DIMENSIONS, "model"):
        with pytest.raises(ValueError):
            replace(CLAUDE, **{name: _fact("private-identifier")})
    with pytest.raises(ValueError, match="unbound_origin"):
        replace(GEMINI, model=Fact())
    with pytest.raises(ValueError, match="invalid_contribution"):
        replace(AUTHOR, complete=1)
    with pytest.raises(ValueError, match="invalid_contribution"):
        replace(REVIEWER, digest="not-a-digest")


def test_fact_and_subject_subclasses_cannot_supply_evidence():
    class DerivedFact(Fact):
        pass

    class DerivedSubject(Subject):
        pass

    with pytest.raises(ValueError, match="invalid_fact"):
        replace(GEMINI, harness=DerivedFact("agy", "native_confirmed", "obs-1"))

    broker = _broker()
    ticket, _ = broker.prepare(broker.root_channel, _request())
    observed = _readback(ticket)
    derived = DerivedSubject(*(getattr(observed.effective, field) for field in (*DIMENSIONS, "model")))
    with pytest.raises(ValueError, match="invalid_contribution"):
        replace(AUTHOR, turns=(derived,))
    with pytest.raises(ValueError, match="invalid_registry"):
        _broker(registry={**REGISTRY, "actor-3": derived})
    _rejected(broker.bind(ticket, replace(observed, effective=derived)), "binding_mismatch")


class _DerivedStr(str):
    pass


class FlipNested:
    def __init__(self, value):
        self.value = value
        self.comparisons = 0

    def __eq__(self, other):
        self.comparisons += 1
        return other == self.value


@pytest.mark.parametrize("wrapper", [_DerivedStr, FlipNested])
@pytest.mark.parametrize("field", ["nested_delegation", "target", "request_key"])
def test_prepare_rejects_non_exact_strings_before_comparison(wrapper, field):
    broker = _broker(max_prepared_dispatches=1)
    request = _request()
    value = wrapper(request[field])
    _rejected(broker.prepare(broker.root_channel, request | {field: value}), "invalid_request")
    if wrapper is FlipNested:
        value.value = "allow"
        _rejected(broker.prepare(broker.root_channel, request | {field: value}), "invalid_request")
        assert value.comparisons == 0
    ticket, pending = broker.prepare(broker.root_channel, request)
    assert ticket and pending["operation"] == 1 and pending["state"] == "pending_readback"


@pytest.mark.parametrize("wrapper", [_DerivedStr, FlipNested])
def test_evidence_and_review_fields_require_exact_strings(wrapper):
    with pytest.raises(ValueError, match="invalid_level"):
        Fact("agy", wrapper("native_confirmed"), "obs-1")
    with pytest.raises(ValueError, match="missing_evidence"):
        _fact(wrapper("agy"))
    with pytest.raises(ValueError, match="missing_evidence"):
        _fact("agy", wrapper("obs-1"))
    with pytest.raises(ValueError, match="invalid_contribution"):
        replace(AUTHOR, digest=wrapper(AUTHOR.digest))
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    _register(parent)
    with pytest.raises(ValueError, match="invalid_operation"):
        parent.issue("operation-1", wrapper("author"), "session-1", digest=AUTHOR.digest, turns=(), complete=True)


@pytest.mark.parametrize("changes,reason", [
    ({"max_hops": True}, "invalid_policy"), ({"max_hops": 9}, "invalid_policy"),
    ({"max_prepared_dispatches": 0}, "invalid_policy"), ({"max_prepared_dispatches": 257}, "invalid_policy"),
    ({"expires_at": 100}, "invalid_policy"), ({"same_family": 1}, "invalid_policy"),
    ({"revision": "mutable"}, "invalid_policy"), ({"root": "actor-7"}, "unverified_root"),
    ({"edges": {("actor-1", "actor-900")}}, "invalid_edge"),
    ({"registry": {**REGISTRY, "actor-6": replace(GEMINI, model_origin=_fact("openai"))}}, "conflicting_origins"),
])
def test_root_policy_is_bounded_and_supplied_by_the_parent(changes, reason):
    with pytest.raises(ValueError, match=reason):
        _broker(**changes)


def test_same_family_needs_an_explicit_edge_and_non_repeating_destination():
    broker = _broker()
    _rejected(broker.prepare(broker.root_channel, _request("actor-2")), "same_family_disabled")
    channel, _ = _enter(broker, broker.root_channel, "actor-3")
    _rejected(broker.prepare(channel, _request("actor-2")), "same_family_disabled")
    broker = _broker(same_family=True, edges=())
    _rejected(broker.prepare(broker.root_channel, _request("actor-2")), "edge_not_allowed")
    actors = dict(REGISTRY)
    broker = _broker(same_family=True, registry=actors)
    actors["actor-6"] = CODEX
    for target in ("actor-1", "actor-6"):
        _rejected(broker.prepare(broker.root_channel, _request(target)), "cycle")
    agy, view = _enter(broker, broker.root_channel, "actor-2")
    assert (view["depth"], view["remaining_hops"], view["nested_delegation"]) == (1, 2, "allow")
    assert view["pools"] == list(CLAUDE.pools())
    codex, view = _enter(broker, agy, "actor-3")
    assert (view["depth"], view["remaining_hops"]) == (2, 1)
    for target in ("actor-1", "actor-2", "actor-6"):
        _rejected(broker.prepare(codex, _request(target)), "cycle")
    _rejected(broker.prepare(codex, _request("actor-4", nested="allow")), "terminal_must_deny")
    leaf, view = _enter(broker, codex, "actor-4", nested="deny")
    assert (view["depth"], view["remaining_hops"]) == (3, 0)
    _rejected(broker.prepare(leaf, _request("actor-5")), "nested_denied")


def test_transport_is_not_a_worker_supplied_id_and_a_new_broker_cannot_reset_depth():
    broker = _broker()
    other = _broker()
    for unknown in (None, object(), other.root_channel, "actor-1", {"root": True}):
        _rejected(broker.prepare(unknown, _request()), "unknown_channel")
    child, _ = _enter(broker, broker.root_channel, "actor-3")
    _rejected(other.prepare(child, _request()), "unknown_channel")
    for key in ("root", "chain", "lineage", "parent", "depth", "max_hops", "new_connection", "proof",
                "same_family", "effective", "account_scope", "expires_at", "revision"):
        _rejected(broker.prepare(child, _request("actor-4") | {key: "actor-1"}), "invalid_request")
    _rejected(broker.prepare(child, _request("actor-7")), "unverified_subject")
    for invalid in (None, {}, {"target": "raw-label"}, _request(nested=True),
                    _request() | {"work_sha256": "not-a-digest"}, _request(key="private-string")):
        _rejected(broker.prepare(child, invalid), "invalid_request")
    closed = _broker(max_hops=0)
    _rejected(closed.prepare(closed.root_channel, _request()), "hop_limit")


@pytest.mark.parametrize("change,reason", [
    ({"revision": "rev-2"}, "binding_mismatch"), ({"actor": "actor-4"}, "binding_mismatch"),
    ({"challenge": object()}, "binding_mismatch"), ({"effective": OTHER}, "binding_mismatch"),
    ({"effective": None}, "binding_mismatch"),
    ({"effective": replace(CODEX, account_scope=_fact("scope-9"))}, "binding_mismatch"),
    ({"effective": replace(CODEX, model_origin=Fact())}, "binding_mismatch"),
    ({"isolated": False}, "unverified_gate"), ({"isolated": 1}, "unverified_gate"),
    ({"level": "declared"}, "unverified_gate"), ({"level": "catalog"}, "unverified_gate"),
    ({"gate": "broker_only"}, "unverified_gate"), ({"gate": "unknown"}, "unverified_gate"),
    ({"expires_at": 100}, "unverified_gate"), ({"expires_at": True}, "unverified_gate"),
])
def test_scope_or_gate_mismatch_consumes_the_ticket_without_creating_a_session(change, reason):
    broker = _broker()
    ticket, _ = broker.prepare(broker.root_channel, _request())
    failed = broker.bind(ticket, replace(_readback(ticket), **change))
    _rejected(failed, reason)
    _rejected(broker.bind(ticket, _readback(ticket)), "ticket_consumed")
    repeated, report = broker.prepare(broker.root_channel, _request())
    assert repeated is None and report["reason"] == reason and report["state"] == "rejected"
    assert report == failed[1]


def test_idempotency_fanout_and_denied_nested_reads():
    broker = _broker(max_prepared_dispatches=2)
    parent = broker.root_channel
    req = _request()
    del req["nested_delegation"]
    ticket, pending = broker.prepare(parent, req)
    assert (ticket, pending) == broker.prepare(parent, _request())
    _rejected(broker.bind(object(), _readback(ticket)), "unknown_ticket")
    _rejected(broker.prepare(ticket, _request()), "unknown_channel")
    for change in ({"work_sha256": "d" * 64}, {"nested_delegation": "allow"}, {"target": "actor-4"}):
        _rejected(broker.prepare(parent, req | change), "request_key_conflict")
    leaf, receipt = broker.bind(ticket, _readback(ticket))
    assert receipt["nested_delegation"] == "deny"
    assert broker.prepare(parent, req) == (ticket, receipt)
    _rejected(broker.bind(ticket, _readback(ticket)), "ticket_consumed")
    _rejected(broker.prepare(leaf, _request("actor-5")), "nested_denied")
    next_ticket, _ = broker.prepare(parent, _request("actor-4", key="request-2", nested="allow"))
    _rejected(broker.bind(next_ticket, _readback(next_ticket, "actor-4", operation=2)), "unverified_gate")
    _rejected(broker.prepare(parent, _request("actor-4", key="request-3")), "root_budget")
    assert broker.prepare(parent, req) == (ticket, receipt)


def test_revocation_invalidates_descendants_and_pending_receipts_but_not_siblings():
    broker = _broker()
    first, _ = _enter(broker, broker.root_channel, "actor-3")
    second, _ = _enter(broker, first, "actor-4")
    sibling, _ = _enter(broker, broker.root_channel, "actor-5", key="request-2")
    ticket, _ = broker.prepare(second, _request("actor-5"))
    broker.revoke(first)
    _rejected(broker.prepare(second, _request("actor-5")), "revoked")
    _rejected(broker.bind(ticket, _readback(ticket, "actor-5", operation=4)), "revoked")
    replay = broker.prepare(broker.root_channel, _request("actor-3", nested="allow"))
    _rejected(replay, "revoked")
    assert replay[1]["operation"] == 1
    assert broker.prepare(sibling, _request("actor-3"))[1]["state"] == "pending_readback"
    broker.revoke(broker.root_channel)
    _rejected(broker.prepare(sibling, _request("actor-3")), "revoked")


def test_ttl_is_parent_bounded_and_failure_does_not_create_a_new_authority():
    broker = _broker()
    req = _request(nested="allow")
    ticket, _ = broker.prepare(broker.root_channel, req)
    channel, _ = broker.bind(ticket, replace(_readback(ticket, nested="allow"), expires_at=120))
    child, _ = _enter(broker, channel, "actor-4")
    pending, _ = broker.prepare(child, _request("actor-5"))
    broker.advance(120)
    replay = broker.prepare(broker.root_channel, req)
    _rejected(replay, "expired")
    assert replay[1]["operation"] == 1
    _rejected(broker.prepare(channel, _request("actor-4")), "expired")
    _rejected(broker.bind(pending, _readback(pending, "actor-5", operation=3)), "expired")
    _rejected(broker.prepare(child, _request("actor-5")), "expired")
    with pytest.raises(ValueError, match="invalid_time"):
        broker.advance(119)
    broker.advance(200)
    _rejected(broker.prepare(broker.root_channel, _request()), "expired")


def test_published_receipt_is_reproducible_and_does_not_carry_authority():
    path = Path(__file__).resolve().parents[2] / "docs" / "design" / "platform-multi-lm-and-same-family.md"
    example, = re.findall(r"```json\n(.*?)\n```", path.read_text(encoding="utf-8"), re.DOTALL)
    broker = _broker(same_family=True)
    _, receipt = _enter(broker, broker.root_channel, "actor-2")
    assert json.loads(example) == receipt
    _rejected(broker.prepare(json.loads(example), _request()), "unknown_channel")
    _rejected(broker.bind(json.loads(example), None), "unknown_ticket")
    assert json.loads(json.dumps(GEMINI.describe()))["model_origin"] == {
        "value": "google", "level": "native_confirmed", "reference": "obs-1",
    }


def test_call_budget_is_shared_across_sibling_connections_and_cannot_be_recharged():
    broker = _broker(max_prepared_dispatches=3)
    first, _ = _enter(broker, broker.root_channel, "actor-3")
    second, _ = _enter(broker, broker.root_channel, "actor-4", key="request-2")
    _, receipt = _enter(broker, first, "actor-5", nested="deny")
    assert receipt["operation"] == 3 and receipt["burst_owner"] == "actor-1"
    broker.revoke(first)
    _rejected(broker.prepare(second, _request("actor-3")), "root_budget")
    _rejected(broker.prepare(broker.root_channel, _request("actor-5", key="request-3")), "root_budget")


@pytest.mark.parametrize("change", [
    {"route": _fact("route-2")}, {"harness": _fact("cursor")}, {"account_scope": _fact("scope-2")},
    {"harness": _fact("opencode"), "route": _fact("route-3"), "account_scope": _fact("scope-2")},
])
def test_one_canonical_model_cannot_change_vendor_across_the_fixture(change):
    aliased = replace(GEMINI, **change)
    conflict = replace(aliased, model_origin=_fact("anthropic", "obs-8"))
    verdict = _observed_review(AUTHOR, replace(REVIEWER, turns=(CLAUDE, conflict)))
    assert not verdict["cross_vendor_review"] and verdict["reasons"] == ["incomplete_evidence"]
    assert verdict["shared_model_origin"] is None
    with pytest.raises(ValueError, match="conflicting_origins"):
        _broker(registry={**REGISTRY, "actor-8": conflict})
    _broker(registry={**REGISTRY, "actor-8": aliased})
    same = _observed_review(AUTHOR, replace(REVIEWER, turns=(aliased,)))
    assert same["shared_model_origin"] is True and same["reasons"] == ["shared_model_origin"]


def test_incomplete_aliases_cannot_hide_a_conflicting_origin():
    partial = replace(GEMINI, harness=Fact(), model_origin=Fact("anthropic", "catalog", "obs-9"))
    with pytest.raises(ValueError, match="conflicting_origins"):
        _broker(registry={**REGISTRY, "actor-8": partial})
    _broker(registry={**REGISTRY, "actor-8": replace(partial, model_origin=Fact())})


def test_unregistered_claims_cannot_sign_a_review():
    verdict = review(AUTHOR, REVIEWER)
    assert verdict["cross_vendor_review"] is False
    assert verdict["reasons"] == ["unbound_contribution"]
    assert verdict["shared_model_origin"] is None


def test_different_actor_aliases_cannot_review_for_the_same_person():
    identities = {"actor-1": "person-1", "actor-2": "person-1"}
    parent = ReviewRegistry(identities)
    identities["actor-2"] = "person-2"
    _register(parent)
    author, reviewer = _issue(parent, 1, AUTHOR), _issue(parent, 2, REVIEWER)
    assert author.responsible == reviewer.responsible == "person-1"
    verdict = review(author, reviewer, registry=parent)
    assert not verdict["cross_vendor_review"] and verdict["reasons"] == ["self_review"]
    assert "person-" not in json.dumps(verdict)


def test_inherited_session_overrides_an_isolation_claim_even_with_a_different_context():
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    _register(parent, inherited_from="session-1")
    author, reviewer = _issue(parent, 1, AUTHOR), _issue(parent, 2, REVIEWER)
    assert author.contribution.context != reviewer.contribution.context and REVIEWER.isolated
    verdict = review(author, reviewer, registry=parent)
    assert not verdict["cross_vendor_review"] and verdict["reasons"] == ["shared_context"]


@pytest.mark.parametrize("root,author_session,reviewer_session,shared", [
    (REVIEWER, "session-2", "session-1", True),   # Author inherits the reviewer's history.
    (REVIEWER, "session-3", "session-1", True),   # Two hops from the reviewer.
    (REVIEWER, "session-2", "session-4", True),   # Siblings under session-1.
    (AUTHOR, "session-3", "session-5", False),    # Only the author has inherited history.
])
def test_review_checks_both_session_histories(root, author_session, reviewer_session, shared):
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    for index, (record, source) in enumerate((
        (root, None), (AUTHOR, "session-1"), (AUTHOR, "session-2"),
        (REVIEWER, "session-1"), (REVIEWER, None),
    ), start=1):
        parent.register_session(f"session-{index}", record.principal, f"context-{index}",
                                inherited_from=source, isolated=record.isolated, read_only=record.read_only)
    author = _issue(parent, 1, AUTHOR, session=author_session)
    reviewer = _issue(parent, 2, REVIEWER, session=reviewer_session)
    verdict = review(author, reviewer, registry=parent)
    assert verdict["cross_vendor_review"] is (not shared)
    assert verdict["reasons"] == (["shared_context"] if shared else [])
    assert parent.shares_lineage(author_session, reviewer_session) is shared


def test_isolated_reviewer_cannot_reuse_an_author_ancestor_context():
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    _register(parent, author=replace(AUTHOR, context=REVIEWER.context))
    parent.register_session("session-3", AUTHOR.principal, "context-3", inherited_from="session-1",
                            isolated=False, read_only=False)
    parent.register_session("session-4", AUTHOR.principal, AUTHOR.context, inherited_from="session-3",
                            isolated=False, read_only=False)
    author = _issue(parent, 1, AUTHOR, session="session-4")
    reviewer = _issue(parent, 2, REVIEWER)
    assert author.contribution.context != reviewer.contribution.context and reviewer.contribution.isolated
    verdict = review(author, reviewer, registry=parent)
    assert not verdict["cross_vendor_review"] and verdict["reasons"] == ["shared_context"]
    assert parent.shares_lineage(author.session, reviewer.session)
    assert parent.shares_lineage(reviewer.session, author.session)


def test_lineage_requires_two_registered_sessions():
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    _register(parent)
    for unknown in ("session-999", None, _DerivedStr("session-1")):
        with pytest.raises(ValueError, match="^invalid_session$"):
            parent.shares_lineage(unknown, "session-2")
        with pytest.raises(ValueError, match="^invalid_session$"):
            parent.shares_lineage("session-1", unknown)


@pytest.mark.parametrize("change", [
    {"operation": "operation-1"}, {"session": "session-1"}, {"principal": "actor-1"},
    {"number": 1}, {"number": 3}, {"number": True},
])
def test_a_fallback_turn_must_belong_to_the_registered_session_and_actor(change):
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    _register(parent)
    turn = Participation("operation-2", "session-2", "actor-2", 1, CLAUDE)
    other = replace(turn, number=2, subject=CODEX)
    with pytest.raises(ValueError, match="turn_binding_mismatch"):
        parent.issue("operation-2", "reviewer", "session-2", digest=AUTHOR.digest,
                     turns=(turn, replace(other, **change)), complete=True)


def test_parent_recognizes_only_its_original_evidence_for_the_expected_role():
    identities = {"actor-1": "person-1", "actor-2": "person-2"}
    parent, foreign = ReviewRegistry(identities), ReviewRegistry(identities)
    for authority in (parent, foreign):
        _register(authority)
    author, reviewer = _issue(parent, 1, AUTHOR), _issue(parent, 2, REVIEWER)
    assert review(author, reviewer, registry=parent)["cross_vendor_review"]
    assert reviewer.participation[0].subject == CLAUDE
    for forged in (None, REVIEWER, author, replace(reviewer), _issue(foreign, 2, REVIEWER),
                   replace(reviewer, operation="operation-1"), replace(reviewer, contribution=AUTHOR),
                   replace(reviewer, responsible="person-3"), replace(reviewer, participation=author.participation)):
        verdict = review(author, forged, registry=parent)
        assert not verdict["cross_vendor_review"] and verdict["reasons"] == ["unbound_contribution"]
    assert review(reviewer, author, registry=parent)["reasons"] == ["unbound_contribution"]
    assert review(author, reviewer)["reasons"] == ["unbound_contribution"]
    with pytest.raises(ValueError, match="invalid_operation"):
        _issue(parent, 2, REVIEWER)
    with pytest.raises(ValueError, match="invalid_session"):
        _register(parent)
    with pytest.raises(ValueError, match="invalid_session"):
        _register(ReviewRegistry(identities), inherited_from="session-999")
    with pytest.raises(ValueError, match="invalid_identities"):
        ReviewRegistry({"actor-1": "raw-person"})
    with pytest.raises(AttributeError):
        reviewer.responsible = "person-3"


def test_origin_conflict_in_another_operation_invalidates_the_same_fixture():
    parent = ReviewRegistry({"actor-1": "person-1", "actor-2": "person-2"})
    _register(parent)
    author, reviewer = _issue(parent, 1, AUTHOR), _issue(parent, 2, REVIEWER)
    conflict = replace(GEMINI, model_origin=_fact("anthropic"), route=_fact("route-8"))
    turn = Participation("operation-3", "session-1", "actor-1", 1, conflict)
    parent.issue("operation-3", "author", "session-1", digest="b" * 64, turns=(turn,), complete=True)
    assert review(author, reviewer, registry=parent)["reasons"] == ["incomplete_evidence"]


def test_preparation_budget_does_not_count_invalid_attempts_or_replays():
    broker = _broker(max_prepared_dispatches=1)
    root = broker.root_channel
    for _ in range(4):
        _rejected(broker.prepare(root, {}), "invalid_request")
        _rejected(broker.prepare(root, _request("actor-2")), "same_family_disabled")
        _rejected(broker.prepare(root, _request("actor-1")), "cycle")
    ticket, pending = broker.prepare(root, _request())
    assert ticket and pending["operation"] == 1
    assert broker.prepare(root, _request()) == (ticket, pending)
    _rejected(broker.bind(ticket, None), "binding_mismatch")
    _rejected(broker.prepare(root, _request(key="request-2")), "root_budget")
    with pytest.raises(ValueError, match="invalid_policy"):
        _broker(max_prepared_dispatches=True)


@pytest.mark.parametrize("field", (*DIMENSIONS, "model"))
def test_a_readback_cannot_stitch_an_earlier_observation_into_the_current_selection(field):
    broker = _broker()
    ticket, pending = broker.prepare(broker.root_channel, _request())
    fresh = _readback(ticket, operation=pending["operation"])
    stale = replace(fresh.effective, **{field: getattr(CODEX, field)})
    _rejected(broker.bind(ticket, replace(fresh, effective=stale)), "binding_mismatch")
    _rejected(broker.bind(ticket, fresh), "ticket_consumed")


@pytest.mark.parametrize("change", [
    {"operation": 2}, {"operation": True}, {"reference": None}, {"reference": "raw-ref"},
    {"reference": "obs-8"}, {"effective": _subject("codex", "openai", "model-3", scope="scope-5")},
])
def test_challenge_alone_does_not_identify_the_observation(change):
    broker = _broker()
    ticket, _ = broker.prepare(broker.root_channel, _request())
    _rejected(broker.bind(ticket, replace(_readback(ticket), **change)), "binding_mismatch")


@pytest.mark.parametrize("passed", [True, False])
def test_a_fresh_reference_binds_one_operation_even_if_the_gate_fails(passed):
    broker = _broker()
    root = broker.root_channel
    first, _ = broker.prepare(root, _request())
    original = _readback(first)
    if passed:
        assert broker.bind(first, original)[1]["reference"] == original.reference
    else:
        _rejected(broker.bind(first, replace(original, gate="unknown")), "unverified_gate")
    second, pending = broker.prepare(root, _request(key="request-2"))
    reused = _readback(second, operation=pending["operation"], reference=original.reference)
    _rejected(broker.bind(second, reused), "binding_mismatch")
    third, _ = broker.prepare(root, _request(key="request-3"))
    _rejected(broker.bind(third, _readback(third, operation=3, reference="obs-1")), "binding_mismatch")
    fourth, _ = broker.prepare(root, _request(key="request-4"))
    wrong = _readback(fourth, operation=4)
    changed = replace(wrong.effective, account_scope=_fact("scope-5", wrong.reference))
    _rejected(broker.bind(fourth, replace(wrong, effective=changed)), "binding_mismatch")
