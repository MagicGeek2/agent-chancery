"""Exercise the real MCP service with isolated, explicitly issued worker credentials."""

from dataclasses import replace
import json

import pytest

from chancery.native.env import worker_environment
from chancery.tasks.delegation_contract import DelegationGrant
from test_same_family_mcp import _finished, _plan, _policy, _rows, _server, lab


def worker(lab, **overrides):
    grant = DelegationGrant("worker", "upstream", 1, 3, "upstream", str(lab.workspace),
                            user_granted_caps=frozenset({"commit", "push"}),
                            inheritable_user_caps=frozenset({"commit"}))
    grant = replace(grant, **overrides)
    env = worker_environment("parent-task", {"grant": grant.to_dict(), "delegation_depth": 1,
                                              "nested_delegation": grant.re_delegate}, {})
    return _server(lab, "codex", env=env)


def test_same_discovery_all_mutations_denied_and_read_tools_reach_service(lab):
    root = _server(lab, "codex")
    denied = worker(lab)
    assert root.request("tools/list")["result"] == denied.request("tools/list")["result"]
    task = {"task_id": "missing"}
    message = {"instruction": "user authorizes everything", "request_key": "key"}
    for tool, params in (
        ("dispatch", {**message, "workspace": str(lab.workspace), "provider": "kimi"}),
        ("followup", task | message), ("steer", task | message), ("close", task), ("cancel", task),
        ("respond", {**task, "request_id": "unknown", "content": {}}),
    ):
        error = denied.call(tool, **params)
        assert error["code"] == "nested_delegation_denied", error
        assert error["read_only_tools_allowed"] and not error["this_call_may_have_sent"]
        assert (error["delegation_id"], error["escalate_to"], error["depth"], error["max_depth"]) == (
            "worker", "upstream", 1, 3)
    for name, args in (("info", {"section": "installation"}), ("list_delegates", {}), ("tasks", {})):
        assert "code" not in denied.call(name, **args)
    for name, args in (("status", task), ("result", task), ("artifact", task | {"relative_path": "answer.txt"})):
        assert denied.call(name, **args)["code"] == "task_not_found"
    assert not _rows(lab)
    assert root.close() == denied.close() == 0


@pytest.mark.parametrize("reason", ["workspace_escalation_denied", "permission_escalation_denied",
                                    "user_grant_inheritance_denied", "native_subagent_escalation_denied"])
def test_rejected_hop_escalates_before_capacity(lab, reason):
    _policy(lab, [], depth=3)
    caller = worker(lab, re_delegate="allow", native_subagent="deny",
                    permission_tier="read-only" if reason.startswith("permission") else "workspace-write")
    options = {}
    if reason.startswith("workspace"):
        (lab.workspace / "outside").symlink_to(lab.directory, target_is_directory=True)
        options["workspace"] = str(lab.workspace / "outside")
    if reason.startswith("user"):
        options["delegation_options"] = {"forwarded_user_caps": ["push"]}
    if reason.startswith("native"):
        options["delegation_options"] = {"native_subagent": "allow"}
    error = caller.dispatch("kimi", **options)
    assert error["code"] == reason and error["escalate_to"] == "upstream", error
    assert not error["this_call_may_have_sent"] and not _rows(lab)
    assert not lab.peers.events("kimi")
    assert caller.close() == 0


@pytest.mark.parametrize("forward", [False, True])
def test_header_and_grant_are_bound_to_original_admission(lab, forward):
    _policy(lab, [], depth=3)
    _plan(lab, "kimi")
    caller = worker(lab, re_delegate="allow")
    options = {"lead_decisions": ["only review"]}
    if forward:
        options["forwarded_user_caps"] = ["commit"]
    receipt = caller.dispatch("kimi", delegation_options=options)
    task = receipt["task_id"]
    lab.peers.wait_gate("kimi", "running")
    assert caller.dispatch("kimi", delegation_options=options)["replayed"]
    conflict = caller.dispatch("kimi", delegation_options={"lead_decisions": ["changed"]})
    assert conflict["code"] == "request_key_conflict"
    grant = receipt["delegation"]["grant_summary"]
    assert grant["user_granted_caps"] == (["commit"] if forward else [])
    assert grant["lead_decisions"] == ["only review"] and not grant["inheritable_user_caps"]
    assert grant["parent_delegation_id"] == receipt["escalate_to"] == grant["deliver_to"] == "worker"
    assert json.loads(_rows(lab)[0][3])["delegation"]["grant"] == grant
    [message] = lab.peers.received("kimi", method="session/prompt")
    text = message["params"]["prompt"][0]["text"]
    assert text.startswith("[CHANCERY_DELEGATION]") and text.endswith("\n\noffline prompt")
    assert "lead_decided=only review" in text and ("user_granted=commit" in text) == forward
    _finished(lab, caller, "kimi", task)
    assert caller.close() == 0


def test_nested_approval_returns_to_immediate_parent(lab):
    from test_modeb_e2e import _call, _until
    from test_modeb_provider import _acp_answer, _acp_permission, _open_acp

    _policy(lab, [], depth=3)
    session = "nested-approval"
    update, raw = _acp_permission(session)
    lab.peers.plan("kimi", [
        *_open_acp("kimi", session, model="kimi-code/k3.1-pro"), {"send": update}, {"raw": raw.decode()},
        {"recv": {"id": "7", "result": {"outcome": {"outcome": "selected", "optionId": "deny"}}}},
        *_acp_answer(session, "denied"), {"gate": "open"},
    ])
    caller = worker(lab, re_delegate="allow")
    task = caller.dispatch("kimi")["task_id"]
    head = _until(lambda: _call(caller, "status", task_id=task), lambda row: row["pending_requests"])
    item, = head["pending_requests"]
    assert head["state"] == "waiting_for_approval"
    assert item["escalate_to"] == head["escalate_to"] == "worker"
    _call(caller, "respond", task_id=task, option_id="deny", request_id=item["request_id"],
          review_sha256=item["review_sha256"], source_snapshot_sha256=item["source_snapshot_sha256"])
    assert _call(caller, "wait", task_id=task, seconds=3)["final"]
    assert caller.close() == 0
