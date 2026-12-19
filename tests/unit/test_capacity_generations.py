"""Exercise the same capacity decisions through both real SQLite admission adapters."""

from dataclasses import replace
from hashlib import sha256

import pytest

from chancery.policy.config import Concurrency, ProviderConcurrency, parse_policy
from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from chancery.state.modeb_projection import capacity_limits, policy_capacity
from chancery.state.modeb_store import AdmissionKey, ModeBError, ReserveRequest, WriteEvidence
from peers.control import startup_steps
from tests.contract.mcp_cases import chunk, eventually, native_result, prompt
from tests.unit.test_concurrency_admission import REVISION, _caller
from tests.unit.test_modeb_cli_inspectors import DAY, SECOND, _bind, _permission


PROVIDERS = ("codex", "kimi", "dsh", "agy", "grok")
BASE = parse_policy(b"""schema=1
[delegation.concurrency]
max_open=12
[delegation.concurrency.providers.kimi]
max_active=1
first_session_burst=2
""")


@pytest.fixture
def modern(tmp_path):
    with open_state(tmp_path / "state") as state:
        yield state


def _modern(name, provider, policy, caller):
    key = AdmissionKey(provider, "dispatch", name, sha256(name.encode()).hexdigest(), 1)
    return ReserveRequest(key, "workspace", "project", "fixture", task_id=name, accepted_us=DAY,
                          limits=capacity_limits(policy), caller=caller)


def _place(modern, name, caller, *, provider="kimi", policy=BASE):
    request = _modern(name, provider, policy, caller)
    right = modern.admission_store.reserve(request)
    assert not right.replayed and right.ref.provider == provider
    assert modern.admission_store.reserve(request).replayed
    return right.ref


def _compare(modern, caller, policy=BASE, *, provider="kimi"):
    with modern.read() as b:
        right = policy_capacity(modern, b, policy, caller)
        report = right.view(PROVIDERS)
        # A provider missing from the requested projection can still be over its configured limit.
        assert right.view(("agy",))["over_limit"] == report["over_limit"]
        pool = report["providers"][provider]
        if policy.max_active != 0 and all(rule.max_active for rule in policy.concurrency.providers.values()):
            snapshot = modern.admission_store.capacity(limits=capacity_limits(policy), caller=caller, db=b)
            assert (snapshot.max_open, snapshot.max_active, snapshot.available) == (
                report["max_open"], report["limit"], report["available"])
            assert (snapshot.open, snapshot.active, snapshot.waiting, snapshot.uncertain) == (
                report["open"], report["active"], report["waiting"], report["uncertain"])
            assert {entry.provider: list(entry.blocked_by) for entry in snapshot.providers} == {
                name: item["blocked_by"] for name, item in report["providers"].items()}
    return report, pool


def _denied(modern, caller, blockers, *, policy=BASE, reason=None):
    report, pool = _compare(modern, caller, policy)
    assert not pool["eligible_now"] and pool["blocked_by"] == blockers
    with pytest.raises(ModeBError) as new:
        modern.admission_store.reserve(_modern("declined", "kimi", policy, caller))
    assert new.value.code == "capacity_reached"
    with modern.read() as db:
        *_, details = policy_capacity(modern, db, policy, caller).refusal("kimi", REVISION)
        assert details["blocked_by"] == blockers and details["limit_scope"] == blockers[0]
        assert details.get("reason") == reason
    refused = next(p for p in new.value.capacity.providers if p.provider == "kimi")
    assert list(refused.blocked_by) == blockers and refused.active == pool["active"]
    assert _compare(modern, caller, policy) == (report, pool)


def test_burst_fallback_connection_group_and_precedence(modern):
    first = _caller("a")
    _place(modern, "first", first)
    _denied(modern, first, ["provider_execution"], reason="caller_already_active")
    _denied(modern, _caller("connection-a", "connection"), ["provider_execution"], reason="caller_already_active")
    _denied(modern, replace(_caller("unique"), fallback_keys=("a",)), ["provider_execution"],
            reason="caller_already_active")
    _denied(modern, _caller("anonymous", family="unknown"), ["provider_execution"],
            reason="caller_identity_unverified")
    _denied(modern, None, ["provider_execution"], reason="caller_identity_unverified")
    for index, granularity in enumerate(("host_process", "connection")):
        other = _caller(f"other-{index}", granularity)
        _, pool = _compare(modern, other)
        assert pool["regular_available"] == 0 and pool["burst_available"] == 2 - index
        assert pool["caller_active"] == 0 and pool["eligible_now"]
        _place(modern, f"burst-{index}", other)
    _denied(modern, _caller("another"), ["provider_execution"])
    _place(modern, "elsewhere", first, provider="dsh")
    layered = replace(BASE, max_active=4, concurrency=replace(BASE.concurrency, max_open=4))
    _denied(modern, first, ["open", "global_execution", "provider_execution"], policy=layered)
    lowered = replace(BASE, max_active=2, concurrency=Concurrency(2, {"kimi": ProviderConcurrency(1, 1)}))
    report, pool = _compare(modern, first, lowered)
    assert report["excess"] == {"open": 2, "global_execution": 2}
    assert report["over_limit"] and pool["over_limit"] and pool["excess"] == 1
    assert report["providers"]["dsh"]["regular_available"] is None


@pytest.mark.parametrize("granularity", ["session", "host_process"])
def test_unverifiable_legacy_connection_only_blocks_possible_matching_family(modern, granularity):
    caller = replace(_caller("no-link", granularity), connection_key=None)
    _place(modern, "missing-connection", caller)
    _denied(modern, _caller("a", "connection"), ["provider_execution"], reason="caller_identity_unverified")
    other = _caller("b", "connection", family="codex")
    assert _compare(modern, other)[1]["eligible_now"]
    _place(modern, "verified-other", other)


def test_disabled_pools_and_zero_global_limit_are_visible_even_when_empty(modern):
    policy = replace(BASE, max_active=0, concurrency=Concurrency(4, {"kimi": ProviderConcurrency(0)}))
    report, pool = _compare(modern, None, policy)
    assert report["available"] == 0 and report["open"] == 0 and not report["over_limit"]
    assert pool["blocked_by"] == ["global_execution", "provider_execution"] and pool["limit"] == 0
    _, pool = _compare(modern, None, replace(policy, max_active=None))
    assert pool["blocked_by"] == ["provider_execution"] and pool["regular_available"] == 0
    with modern.read() as db:
        unbounded = policy_capacity(modern, db, replace(policy, max_active=None,
                                   concurrency=Concurrency(None, {})), None)
        assert unbounded.view(PROVIDERS)["max_open"] is None and unbounded.snapshot().max_open is None
        assert unbounded.pool("kimi")["eligible_now"]


def test_live_pauses_require_a_live_claim_and_still_count_as_open(modern):
    caller = _caller("same")
    new = _place(modern, "first", caller)
    with _bind(modern, new) as (ref, native, lease):
        review = _permission(modern, ref, native, stamp=DAY + SECOND)
        with modern.write(task=ref) as tx:
            assert tx.pause_capacity(ref, review.request_id, review.generation, lease=lease, kind="permission")
        report, pool = _compare(modern, caller)
        assert (report["open"], report["active"], report["waiting"], pool["caller_active"]) == (1, 0, 1, 0)
        capped = replace(BASE, concurrency=replace(BASE.concurrency, max_open=1))
        _denied(modern, caller, ["open"], policy=capped)
        _place(modern, "during-wait", caller)
        assert _compare(modern, caller)[0]["active"] == 1
    report, pool = _compare(modern, caller)
    assert (report["open"], report["active"], report["waiting"], pool["caller_active"]) == (2, 2, 0, 2)
    _denied(modern, caller, ["provider_execution"], reason="caller_already_active")


def test_unknown_prompt_holds_execution_and_cannot_be_overwritten_by_a_retry(modern):
    caller = _caller("one")
    new = _place(modern, "held", caller)
    with _bind(modern, new) as (ref, _, lease), modern.write(task=ref) as tx:
        action = tx.begin_action(ref, "prompt", "prompt", "a" * 64, lease=lease, intent={})
        armed = tx.arm(action, lease=lease).action
        tx.record_write(armed, WriteEvidence("unknown", 2, "short_write"), lease=lease)
    assert modern.admission_store.reserve(_modern("held", "kimi", BASE, caller)).replayed
    report, pool = _compare(modern, caller)
    assert (report["uncertain"], pool["active"], pool["waiting"], pool["uncertain"]) == (1, 1, 0, 1)
    _denied(modern, caller, ["provider_execution"], reason="caller_already_active")


def _disabled_dispatch(lab, state, data, *, connection, occupied):
    if occupied:
        publish_policy(state, b"schema=1\n[delegation.concurrency]\nmax_open=4\n",
                       expected_revision=read_file(state.root).revision, source="policy_edit")
    client = lab.serve(root=state.root)
    if occupied:
        lab.peers.plan("kimi", [
            *startup_steps("kimi", lab.workspace, session_id="held"), prompt("held", "work"),
            {"gate": "busy"}, chunk("kimi", "held", "done"), native_result("work", stopReason="end_turn"),
        ], connection=connection)
        original = client.dispatch("kimi", key="original")
        lab.peers.wait_gate("kimi", "busy", connection=connection)
        # Peer receipt can precede the commit that clears the unknown-send hold.
        eventually(lambda: client.call("status", task_id=original["task_id"]),
                   lambda row: row["write_status"] == "written" and row["operation_id"] == original["operation_id"])
    publish_policy(state, data, expected_revision=read_file(state.root).revision, source="policy_edit")
    capacity = client.call("list_delegates", requested_name="kimi")["requested"]["capacity"]
    reply = client.dispatch("kimi", key="disabled")
    if occupied:
        lab.peers.release("kimi", "busy", connection=connection)
        end = client.call("wait", task_id=original["task_id"], seconds=5)
        assert end["prompt_terminal"] and end["stop_reason"] == "end_turn"
        assert end["business_outcome"] == "succeeded"
        # Check root-local references against the actual admission before comparing the rest.
        assert reply["read"]["tool"] == "wait"
        owner, = reply["occupants"]
        assert owner.pop("task_id") == original["task_id"] and owner.pop("started_at")
        assert owner["provider"] == "kimi" and owner["send_unknown"] is False
        assert reply["read"]["arguments"].pop("tasks") == [
            {key: original[key] for key in ("task_id", "operation_id")}]
    else:
        assert reply["occupants"] == [] and reply["read"]["tool"] == "tasks"
    assert client.close() == 0
    assert len(lab.peers.received("kimi", connection=connection, method="session/prompt")) == int(occupied)
    # Zero is rejected before a Mode B store reservation can attach its own capacity snapshot.
    assert "capacity" not in reply
    assert reply.pop("invocation_id")
    return reply, capacity


@pytest.mark.parametrize("occupied", [False, True])
@pytest.mark.parametrize("global_limit,kimi_limit,blocked", [
    (0, 2, ["global_execution"]),
    (2, 0, ["provider_execution"]),
    (0, 0, ["global_execution", "provider_execution"]),
])
def test_zero_limit_dispatch_refusals(
    modern, default_lab, global_limit, kimi_limit, blocked, occupied,
):
    data = f"""schema=1
[delegation]
max_active={global_limit}
[delegation.concurrency]
max_open=4
[delegation.concurrency.providers.kimi]
max_active={kimi_limit}
""".encode()
    reply, capacity = _disabled_dispatch(default_lab, modern, data, connection=1, occupied=occupied)
    assert reply["policy_revision"] == sha256(data).hexdigest()
    assert reply["code"] == "capacity_reached" and reply["accepted"] is False
    assert reply["this_call_may_have_sent"] is False and reply["prompt_write"] == "not_started"
    assert reply["limit_scope"] == blocked[0] and reply["blocked_by"] == capacity["blocked_by"] == blocked
    assert reply["limit"] == reply["uncertain"] == reply["available"] == 0
    assert reply["active"] == int(occupied) and reply["occupants_truncated"] is False
    assert reply["global"]["limit"] == global_limit and reply["pool"]["limit"] == kimi_limit
    assert capacity["caller_active"] == int(occupied)
    assert reply["pool"] == capacity
    assert reply["pool"]["blocked_by"] == blocked and reply["pool"]["eligible_now"] is False
