"""Caller identity decisions and their effect on admission and audit."""

from contextlib import nullcontext
import json
from unittest.mock import Mock, sentinel

import pytest

from chancery.api.identity import CallerIdentity
from chancery.common import ToolError
from chancery.tasks.modeb import ModeBTaskService
from contract.mcp_cases import accepted, chunk, db_read, eventually, native_result, native_session, prompt, refused, settled
from peers.codex_frames import turn_steps
from peers.control import startup_steps
from unit.codex_service_cases import child_probe, delivered_answer, finish_turn, head_when, opening, serve_codex


@pytest.mark.parametrize(("label", "client", "expected"), [
    (None, {"name": "claude-code"}, CallerIdentity("claude", "handshake")),
    (None, {"name": "codex-mcp-client"}, CallerIdentity("codex", "handshake")),
    (None, {"name": "kimi-code"}, CallerIdentity("kimi", "handshake")),
    (None, {"name": "dsh-mcp-client"}, CallerIdentity("dsh", "handshake")),
    (None, {"name": "antigravity-client", "version": "v1.0.0"}, CallerIdentity("agy", "handshake")),
    (None, {}, CallerIdentity("unknown", "missing_handshake")),
    (None, {"name": ""}, CallerIdentity("unknown", "missing_handshake")),
    (None, {"name": 7}, CallerIdentity("unknown", "missing_handshake")),
    (None, {"name": "codex"}, CallerIdentity("unknown", "unknown_handshake")),
    (None, {"name": "Codex-mcp-client"}, CallerIdentity("unknown", "unknown_handshake")),
    (None, {"name": "antigravity-client-extra", "version": "v1.0.0"}, CallerIdentity("unknown", "unknown_handshake")),
    ("agy", {"name": "antigravity-client", "version": "unknown"}, CallerIdentity("agy", "startup_label")),
    ("agy", {"name": "codex-mcp-client"}, CallerIdentity("agy", "conflict", "codex")),
    (None, {"name": "Antigravity ACP Server"}, CallerIdentity("unknown", "unknown_handshake")),
    ("codex", {}, CallerIdentity("codex", "startup_label")),
    ("codex", {"name": "unknown-codex-client"}, CallerIdentity("codex", "startup_label")),
    ("codex", {"name": "codex-mcp-client"}, CallerIdentity("codex", "startup_label")),
    ("codex", {"name": "claude-code"}, CallerIdentity("codex", "conflict", "claude")),
    ("codex", {"name": "antigravity-client"}, CallerIdentity("codex", "conflict", "agy")),
])
def test_caller_identity_resolution(label, client, expected):
    assert CallerIdentity.resolve(label, client) == expected


def test_caller_conflict_rejection_carries_original_references():
    caller = CallerIdentity.resolve("codex", {"name": "claude-code"})
    with pytest.raises(ToolError) as rejected:
        caller.check_write({"provider": "kimi", "task_id": "original", "request_id": "pending", "instruction": "input"})
    error = rejected.value
    assert error.code == "caller_identity_conflict"
    assert error.details == {"caller_family": "codex", "handshake_caller_family": "claude",
                             "provider": "kimi", "task_id": "original", "request_id": "pending"}
    assert error.may_have_sent is False


@pytest.mark.parametrize(("name", "family"), [("kimi-code", "kimi"), ("antigravity-client", "agy")])
def test_caller_family_rejects_only_its_own_delegation_target(name, family):
    caller = CallerIdentity.resolve(None, {"name": name})
    caller.check_write({"provider": "dsh"})
    caller.check_delegation("dsh")
    CallerIdentity.resolve(None, {}).check_delegation(family)
    with pytest.raises(ToolError) as rejected:
        caller.check_delegation(family, task_id="original")
    assert rejected.value.code == "same_provider_delegation" and rejected.value.may_have_sent is False
    assert rejected.value.details == {"caller_family": family, "provider": family, "task_id": "original"}


def test_agy_dispatch_and_followup_reject_before_admission_or_replay(monkeypatch):
    service = ModeBTaskService.__new__(ModeBTaskService)
    service.state = Mock(spec_set=["read", "write"])
    service.state.read.return_value = nullcontext(sentinel.database)
    service.admission_store = Mock()
    service._new_owner = Mock()
    task = {"task_id": "agy-task", "provider": "agy", "operation_id": "agy-op", "turn_id": "agy-turn"}
    lookup = Mock(return_value=task)
    monkeypatch.setattr(service, "_followup_source", lookup)
    audit = Mock(caller=CallerIdentity.resolve(None, {"name": "antigravity-client"}))

    with pytest.raises(ToolError) as dispatch:
        service.dispatch(audit, provider="agy", workspace="unused", instruction="unused", request_key="first")
    assert dispatch.value.code == "same_provider_delegation"
    assert dispatch.value.may_have_sent is False
    service.state.read.assert_not_called()

    with pytest.raises(ToolError) as followup:
        service.followup(audit, task_id=task["task_id"], instruction="unused", request_key="next")
    assert followup.value.code == "same_provider_delegation"
    assert followup.value.may_have_sent is False
    lookup.assert_called_once_with(sentinel.database, task["task_id"])
    service.state.write.assert_not_called()
    service.admission_store.replay.assert_not_called()
    service._new_owner.assert_not_called()


def audit_identity(lab, rpc, family, source, *, handshake_family=None):
    [(identity, output, operation, classification)] = eventually(lambda: db_read(lab, """
        SELECT a.identity_json,a.output_json,o.operation_id,a.class
        FROM call_audit a LEFT JOIN operation o ON o.id=a.op
        WHERE a.rpc=? AND a.published_seq IS NOT NULL
    """, (json.dumps(rpc),)), bool)
    record = json.loads(identity)
    assert record["caller_family"] == family and record["caller_identity_source"] == source
    assert record.get("handshake_caller_family") == handshake_family
    return json.loads(output), operation, classification


@pytest.mark.parametrize(("provider", "client_name"), [
    ("kimi", "kimi-code"), ("dsh", "dsh-mcp-client"), ("codex", "codex-mcp-client"),
])
def test_same_family_refuses_fresh_request_replay_and_followup(lab, provider, client_name):
    instruction = "allowed original request"
    if provider == "codex":
        lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab)])
    else:
        session = native_session(provider)
        lab.peers.plan(provider, [
            *startup_steps(provider, lab.workspace, session_id=session), prompt(session, "original", instruction),
            chunk(provider, session, "original answer"), native_result("original", stopReason="end_turn"),
        ])
    allowed = serve_codex(lab, client_name="claude-code")
    receipt = accepted(allowed.dispatch(provider, key="saved-key", instruction=instruction), provider)
    if provider == "codex":
        delivered_answer(allowed, receipt)
    else:
        settled(allowed, receipt["task_id"])
    assert allowed.close() == 0

    same_family = serve_codex(lab, ready=False)
    assert "result" in same_family.request("tools/list")
    same_family.start({"name": client_name}, "2024-11-05")
    same_family.request("initialize", {"clientInfo": {"name": "claude-code"}})
    original_args = {"provider": provider, "workspace": str(lab.workspace), "instruction": instruction}
    meta = {"caller_family": "claude", "clientInfo": {"name": "claude-code"}}
    calls = [
        ("dispatch", original_args | {"request_key": "never-admitted"}),
        ("dispatch", original_args | {"request_key": "saved-key"}),
        ("followup", {"task_id": receipt["task_id"], "request_key": "next", "instruction": "next round"}),
    ]
    for index, (tool, arguments) in enumerate(calls):
        rpc = same_family.begin_call(tool, rpc_id=f"same-family-{index}", meta=meta, **arguments)
        reply = same_family.receive_call(rpc)
        refused(reply, "same_provider_delegation")
        assert reply["provider"] == reply["caller_family"] == provider
        audit, operation, classification = audit_identity(lab, rpc, provider, "handshake")
        assert classification == "failure" and audit["code"] == "same_provider_delegation"
        assert operation == (receipt["operation_id"] if tool == "followup" else None)
    assert same_family.call("status", task_id=receipt["task_id"])["operation_id"] == receipt["operation_id"]
    assert same_family.close() == 0
    assert db_read(lab, "SELECT operation_id FROM operation") == [(receipt["operation_id"],)]
    method = "turn/start" if provider == "codex" else "session/prompt"
    assert len(lab.peers.received(provider, method=method)) == 1
    assert lab.peers.events(provider, connection=2) == []


def test_same_family_fails_before_attempting_task_lock(lab):
    attempted = lab.directory / "same-family-lock-attempt"
    env = child_probe(lab, f"""
        from pathlib import Path
        from sys import _getframe

        from chancery.state.modeb_locks import LeaseRegistry
        from chancery.tasks.modeb import ModeBTaskService as TaskService

        write_entries = {{TaskService.dispatch.__code__, TaskService.followup.__code__}}

        def trap(acquire):
            def probe(*args, **kwargs):
                # A result read and its background recovery can probe the lock.
                frame = _getframe(1)
                while frame is not None:
                    if frame.f_code in write_entries:
                        Path({str(attempted)!r}).touch()
                        raise AssertionError("A same-family call reached the task lock")
                    frame = frame.f_back
                return acquire(*args, **kwargs)
            return probe

        LeaseRegistry.try_claim = trap(LeaseRegistry.try_claim)
        LeaseRegistry.try_acquire = trap(LeaseRegistry.try_acquire)
    """)
    refused_client = serve_codex(lab, env=env, client_name="codex-mcp-client")
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"gate": "writer-owns-task-lock"}, *finish_turn(lab)])
    owner = serve_codex(lab, client_name="claude-code")
    receipt = accepted(owner.dispatch("codex", key="writer-holds-lock"), "codex")
    lab.peers.wait_gate("codex", "writer-owns-task-lock")
    original = head_when(owner, receipt, lambda row: row["turn_id"] and row["write_status"] == "written")
    assert refused_client.call("result", task_id=original["task_id"], section="turns")["turn_id"] == original["turn_id"]
    refused(refused_client.dispatch("codex", key="same-family-new-task"), "same_provider_delegation")
    refused(refused_client.dispatch("codex", key="writer-holds-lock"), "same_provider_delegation")
    refused(refused_client.call("followup", task_id=original["task_id"], request_key="same-family-new-round",
                               instruction="never sent"), "same_provider_delegation")
    assert not attempted.exists()
    assert db_read(lab, "SELECT operation_id FROM operation") == [(original["operation_id"],)]
    lab.peers.release("codex", "writer-owns-task-lock")
    delivered_answer(owner, receipt)
    assert owner.close() == refused_client.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize(("name", "family"), [("claude-code", "claude"), ("antigravity-client", "agy")])
def test_label_conflict_blocks_all_mutations_and_audits_both_families(lab, name, family):
    mcp = serve_codex(lab, "--caller-family", "codex", client_name=name)
    no_task = {"task_id": "never-created"}
    calls = [
        ("dispatch", {"provider": "kimi", "workspace": str(lab.workspace), "request_key": "first", "instruction": "test"}),
        ("followup", no_task | {"request_key": "next", "instruction": "test"}),
        ("cancel", no_task),
        ("close", no_task),
        ("respond", no_task | {"request_id": "offline", "content": {}}),
    ]
    for tool, arguments in calls:
        rpc = mcp.begin_call(tool, rpc_id=f"conflict-{tool}", **arguments)
        refused(mcp.receive_call(rpc), "caller_identity_conflict")
        audit, operation, classification = audit_identity(lab, rpc, "codex", "conflict", handshake_family=family)
        assert classification == "failure" and audit["code"] == "caller_identity_conflict" and operation is None
    assert mcp.call("tasks")["tasks"] == []
    assert mcp.close() == 0
    assert db_read(lab, "SELECT task_id FROM task") == []
    assert all(lab.peers.events(provider) == [] for provider in ("kimi", "dsh", "codex"))


@pytest.mark.parametrize(("name", "source"), [("", "missing_handshake"), ("codex", "unknown_handshake")])
def test_unidentified_client_can_delegate_and_retains_its_audit_basis(lab, name, source):
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab)])
    mcp = serve_codex(lab, client_name=name)
    rpc = mcp.begin_call("dispatch", rpc_id="unknown-caller", provider="codex", workspace=str(lab.workspace),
                         instruction="offline Codex request", request_key="unknown")
    receipt = accepted(mcp.receive_call(rpc), "codex")
    delivered_answer(mcp, receipt)
    audit, operation, classification = audit_identity(lab, rpc, "unknown", source)
    assert classification == "mutation" and not audit["is_error"] and operation == receipt["operation_id"]
    assert mcp.close() == 0


def test_caller_cannot_outgrow_issued_depth_when_policy_expands():
    from chancery.native.env import DelegationContext
    from chancery.policy.config import SameFamily
    from chancery.tasks.delegation_contract import DelegationGrant

    grant = DelegationGrant("worker", "parent", 2, 2, "parent", "workspace", re_delegate="allow")
    context = DelegationContext(2, "parent-task", "allow", grant)
    with pytest.raises(ToolError) as rejected:
        CallerIdentity("codex", "handshake").check_delegation("kimi", rule=SameFamily(max_depth=3), context=context)
    assert rejected.value.code == "delegation_depth_exceeded"
    assert rejected.value.details["escalate_to"] == "parent" and rejected.value.details["max_depth"] == 2
