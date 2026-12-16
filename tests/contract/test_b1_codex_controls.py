"""B1 regressions through the installed MCP and usage CLI entry points."""

from contextlib import closing
import json

import pytest

from mcp_cases import accepted, details, eventually, refused
from peers import codex_frames as frames
from v024_cases import leave_original_process_unverified
from v024_codex_cases import codex_answer, codex_head
from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state as State
from chancery.state.policy_file import INITIAL_POLICY


@pytest.fixture
def peer():
    return frames


def opening(lab, peer, *, thread_id=None, **settings):
    return [
        *peer.initialize_steps(),
        *peer.thread_steps(lab.workspace, thread_id=thread_id or peer.THREAD_ID,
                           params={"sandbox": "read-only"}, params_absent=("approvalPolicy",),
                           settings={"sandbox": {"type": "readOnly"}, **settings}),
    ]


def test_permission_pairs_and_replay_are_independent_of_current_allowlist(lab, peer):
    final = peer.agent_message_steps()
    lab.peers.plan("codex", [
        *opening(lab, peer),
        *peer.turn_steps(params={"sandboxPolicy": {"type": "readOnly"}}, params_absent=("approvalPolicy",)),
        {"gate": "active"},
        *final,
        {"send": peer.frame("turn-completed")},
        *peer.history_steps(lab.workspace, items={peer.TURN_ID: [[final[-1]["send"]["params"]["item"]]]}),
    ])
    mcp = lab.serve_legacy("--codex-allow-permission", "read-only/native",
                           "--codex-allow-permission", "danger-full-access/never")
    params = {"provider": "codex", "request_key": "calibration", "label": "sandbox probe",
              "progress_interval_seconds": 300}
    denied = mcp.dispatch(**params, permissions={"sandbox": "read-only", "approval_policy": "never"})
    refused(denied, "permission_not_allowed")
    assert not mcp.call("tasks")["tasks"]
    assert not lab.peers.received("codex", method="thread/start")

    selected = {"sandbox": "read-only"}
    receipt = accepted(mcp.dispatch(**params, permissions=selected), "codex")
    lab.peers.wait_gate("codex", "active")
    head = codex_head(mcp, receipt, lambda head: head.get("native_start_evidence"))
    assert head["label"] == "sandbox probe"
    assert head["configuration"]["requested"]["resolved"]["permissions.sandbox"] == "read-only"
    assert mcp.call("tasks")["tasks"][0]["label"] == head["label"]
    refused(mcp.dispatch(**params, permissions={"sandbox": "danger-full-access"}), "request_key_conflict")

    with closing(State(lab.root)) as state:
        revision = read_file(state.root).revision
        publish_policy(state, INITIAL_POLICY, expected_revision=revision, source="policy_edit")
    tightened = lab.serve()
    replay = tightened.dispatch(**params, permissions=selected)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    followup = {"task_id": receipt["task_id"], "request_key": "new", "instruction": "later"}
    refused(tightened.call("steer", **followup), "permission_not_allowed")
    assert tightened.call("status", task_id=receipt["task_id"])["turn_id"] == head["turn_id"]
    lab.peers.release("codex", "active")
    codex_head(mcp, receipt, lambda state: state["prompt_terminal"], wait=True)
    assert mcp.close() == 0
    refused(tightened.call("followup", **followup), "permission_not_allowed")
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def test_confirmed_unavailable_program_refuses_new_dispatch_and_preserves_replay(lab, peer):
    lab.peers.plan("codex", [
        peer.initialize_steps()[0],
        {"send": {"result": {"userAgent": None}}, "reply_to": "initialize"},
    ])
    original = lab.serve()
    receipt = accepted(original.dispatch(provider="codex"), "codex")
    codex_head(original, receipt, lambda head: head["state"] == "failed")
    assert original.close() == 0

    mcp = lab.serve("--codex-binary", lab.directory / "absent-codex")
    agents = mcp.call("info", section="agents", provider="codex")
    assert agents["route_facts"]["codex"]["program_reason"] == "program_missing"
    refused(mcp.dispatch(provider="codex", key="before-inventory"), "provider_unavailable")
    refused(mcp.dispatch(provider="codex", key="new"), "provider_unavailable")
    replay = mcp.dispatch(provider="codex")
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    assert len(mcp.call("tasks")["tasks"]) == 1
    assert len(lab.peers.received("codex", method="initialize")) == 1
    assert not lab.peers.received("codex", method="turn/start")


def test_readback_failure_and_drift_both_block_writes(lab, peer):
    lab.peers.plan("codex", opening(lab, peer, sandbox={"type": "workspaceWrite"}))
    mcp = lab.serve_legacy("--codex-allow-permission", "read-only/native")
    first = accepted(mcp.dispatch(provider="codex", permissions={"sandbox": "read-only"}), "codex")
    head = codex_head(mcp, first, lambda head: head["state"] == "failed")
    assert head["diagnostic"]["code"] == "permission_not_applied" and head["write_status"] == "not_written"
    assert not lab.peers.received("codex", method="turn/start")

    thread = "00000000-0000-7000-8000-000000000049"
    lab.peers.plan("codex", [
        *opening(lab, peer, thread_id=thread),
        *peer.turn_steps(thread_id=thread, params={"sandboxPolicy": {"type": "readOnly"}}),
        peer.settings_updated(lab.workspace, thread_id=thread, sandboxPolicy={"type": "workspaceWrite"}),
        {"gate": "drift"},
    ], connection=2)
    second = accepted(mcp.dispatch(provider="codex", request_key="drift", permissions={"sandbox": "read-only"}), "codex")
    lab.peers.wait_gate("codex", "drift", connection=2)
    head = codex_head(mcp, second, lambda head: head["native_start_evidence"] is not None)
    assert head["write_status"] == "written"
    refused(mcp.call("steer", task_id=second["task_id"], request_key="drift", instruction="blocked"),
            "permission_not_applied")
    assert not lab.peers.received("codex", connection=2, method="turn/steer")
    lab.peers.release("codex", "drift", connection=2)


def test_steer_distinguishes_native_rejection_from_identity_refusal(lab, peer):
    instruction = "Use the new calibration marker."
    lab.peers.plan("codex", [
        *peer.initialize_steps(), *peer.thread_steps(lab.workspace), *peer.turn_steps(),
        *peer.steer_steps(instruction, rejection="no active turn to steer"),
        {"gate": "rejected"},
    ])
    mcp = lab.serve(client_name="claude-code")
    operation = accepted(mcp.dispatch(provider="codex"), "codex")
    task = operation["task_id"]
    codex_head(mcp, operation, lambda head: head.get("native_start_evidence"))
    args = {"task_id": task, "request_key": "rejected", "instruction": instruction}
    same = lab.serve(client_name="codex-mcp-client")
    refused(same.call("steer", **args), "same_provider_delegation")
    conflict = lab.serve("--caller-family", "codex", client_name="claude-code")
    refused(conflict.call("steer", **args), "caller_identity_conflict")
    assert not lab.peers.received("codex", method="turn/steer")

    refusal = mcp.call("steer", **args)
    assert refusal["state"] == "rejected" and not refusal["replayed"]
    assert mcp.call("steer", **args) == {**refusal, "replayed": True}
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    lab.peers.release("codex", "rejected")


@pytest.mark.parametrize("adopted", [True, False])
def test_lost_steer_receipt_is_resolved_only_by_original_history(lab, peer, adopted):
    instruction = "Use the original-round marker."
    lab.peers.plan("codex", [
        *peer.initialize_steps(), *peer.thread_steps(lab.workspace), *peer.turn_steps(),
        *peer.steer_steps(instruction, before_reply="lost", disconnect=True),
    ])
    mcp = lab.serve()
    operation = accepted(mcp.dispatch(provider="codex"), "codex")
    task = operation["task_id"]
    original = codex_head(mcp, operation, lambda head: head.get("native_start_evidence"))
    args = {"task_id": task, "request_key": "lost", "instruction": instruction}
    call = mcp.begin_call("steer", **args)
    lab.peers.wait_gate("codex", "lost")
    [sent] = lab.peers.received("codex", method="turn/steer")
    ident = sent["params"]["clientUserMessageId"]
    final = peer.agent_message_steps()[-1]["send"]["params"]["item"]
    history = [[peer.user_item(ident if adopted else "different-input", item_id="inserted")], [final]]
    lab.peers.plan("codex", [
        *peer.initialize_steps(),
        *peer.history_steps(lab.workspace, turns=[[peer.terminal_turn()]], items={peer.TURN_ID: history},
                            other_process=True),
    ], connection=2)
    lab.peers.release("codex", "lost")
    first = mcp.receive_call(call)
    assert first["state"] == "send_unknown" and first["turn_id"] == original["turn_id"]
    assert mcp.close() == 0
    leave_original_process_unverified(lab, original)
    mcp = lab.serve()
    codex_answer(mcp, operation)
    replay = mcp.call("steer", **args)
    assert replay["replayed"] and replay["state"] == ("in_turn" if adopted else "send_unknown")
    assert replay["steer_id"] == first["steer_id"] and replay["turn_id"] == first["turn_id"]
    assert not lab.peers.received("codex", method="turn/steer", connection=2)
    assert len(lab.peers.received("codex", method="turn/steer")) == 1


@pytest.mark.parametrize("conflict", [True, False])
def test_cold_resume_refusal_stays_on_admitted_followup(lab, peer, conflict):
    final = peer.agent_message_steps()
    lab.peers.plan("codex", [
        *opening(lab, peer),
        *peer.turn_steps(params={"sandboxPolicy": {"type": "readOnly"}}),
        *final, {"send": peer.frame("turn-completed")},
        *peer.history_steps(lab.workspace, items={peer.TURN_ID: [[final[-1]["send"]["params"]["item"]]]}),
    ])
    flag = ("--codex-allow-permission", "read-only/native")
    mcp = lab.serve_legacy(*flag)
    first = accepted(mcp.dispatch(provider="codex", permissions={"sandbox": "read-only"}), "codex")
    codex_answer(mcp, first)
    assert mcp.close() == 0
    lab.peers.plan("codex", [
        *peer.initialize_steps(),
        *peer.resume_steps(lab.workspace, conflict=conflict,
                           settings=None if conflict else {"sandbox": {"type": "workspaceWrite"}},
                           params_absent=("sandbox", "approvalPolicy")),
    ], connection=2)
    mcp = lab.serve_legacy(*flag)
    args = {"task_id": first["task_id"], "request_key": "cold", "instruction": "New round"}
    resumed = mcp.call("followup", **args)
    assert resumed["operation_id"] != first["operation_id"]
    head = codex_head(mcp, resumed, lambda head: head["state"] == "failed")
    assert head["diagnostic"]["code"] == ("native_owner_conflict" if conflict else "permission_not_applied")
    assert not lab.peers.received("codex", method="turn/start", connection=2)
    replay = mcp.call("followup", **args)
    assert replay["replayed"] and replay["operation_id"] == resumed["operation_id"]


def test_progress_safe_excerpt_stable_revision_and_usage_matches_cli(lab, peer):
    secret = "password=offline-private-value"
    final = peer.agent_message_steps()
    binding = {"threadId": peer.THREAD_ID, "turnId": peer.TURN_ID}
    plan = [{"step": "Check the workspace", "status": "inProgress"}]
    lab.peers.plan("codex", [
        *peer.initialize_steps(), *peer.thread_steps(lab.workspace),
        *peer.turn_steps(before_started="before-start"),
        *peer.command_steps(lab.workspace, command=f"/safe/bin/probe --secret {secret}"),
        *peer.agent_message_steps(item_id="unsafe-progress", text=f"Progress reported {secret}", phase="commentary"),
        {"send": {"method": "turn/plan/updated", "params": {**binding, "plan": plan}}},
        {"send": {"method": "turn/diff/updated", "params": {
            **binding, "diff": f"diff --git a/probe.txt b/probe.txt\n+{secret}\n",
        }}},
        {"send": peer.frame("usage-first")}, {"gate": "observed"},
        *final, {"send": peer.frame("turn-completed")},
        *peer.history_steps(lab.workspace, items={peer.TURN_ID: [[final[-1]["send"]["params"]["item"]]]}),
    ])
    mcp = lab.serve()
    operation = accepted(mcp.dispatch(provider="codex"), "codex")
    task = operation["task_id"]
    lab.peers.wait_gate("codex", "before-start")
    waiting = codex_head(mcp, operation, lambda head: head["write_status"] == "written")
    assert waiting["native_start_evidence"] is None and not waiting["prompt_terminal"]
    lab.peers.release("codex", "before-start")
    lab.peers.wait_gate("codex", "observed")
    head = codex_head(mcp, operation, lambda head: head["native_start_evidence"])
    waiting = mcp.call("wait", task_id=task, seconds=0)
    assert waiting["native_start_evidence"] == head["native_start_evidence"]
    assert secret not in json.dumps(head)
    eventually(lambda: mcp.call("status", task_id=task),
               lambda row: mcp.call("status", task_id=task, since_revision=row["revision"]).get("unchanged"))

    lab.peers.release("codex", "observed")
    codex_answer(mcp, operation)
    turn = head["turn_id"]
    usage = json.loads(mcp.call("result", task_id=task, section="usage", turn_id=turn)["text"])
    report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task)
    assert report.returncode == 0, report.stderr
    [cli] = json.loads(report.stdout)["records"]
    assert cli["turn_id"] == turn and usage["state"] == cli["state"]
    assert usage["parts"]["total_tokens"] == cli["reported_settled_tokens"]
    transcript = details(mcp, task, "transcript", turn_id=turn)
    assert secret not in json.dumps(transcript)
    assert any(row["kind"] == "plan" and row["steps"][0]["step"] == plan[0]["step"] for row in transcript["entries"])
    assert json.loads(mcp.call("result", task_id=task, section="usage", turn_id=turn)["text"]) == usage


def test_reroute_proves_the_observed_model_for_its_native_turn(lab, peer):
    final = peer.agent_message_steps()
    lab.peers.plan("codex", [
        *peer.initialize_steps(), *peer.thread_steps(lab.workspace), *peer.turn_steps(),
        {"send": {"method": "model/rerouted", "params": {
            "threadId": peer.THREAD_ID, "turnId": peer.TURN_ID,
            "fromModel": "offline-requested", "toModel": "offline-rerouted", "reason": "highRiskCyberActivity",
        }}},
        {"send": peer.frame("usage-first")}, *final, {"send": peer.frame("turn-completed")},
        *peer.history_steps(lab.workspace, items={peer.TURN_ID: [[final[-1]["send"]["params"]["item"]]]}),
    ])
    mcp = lab.serve()
    operation = accepted(mcp.dispatch(provider="codex", model="offline-requested", reasoning_effort="low"), "codex")
    end = codex_answer(mcp, operation)
    configuration = details(mcp, operation["task_id"], "configuration", turn_id=end["turn_id"])
    assert {key: configuration["requested"]["resolved"][key] for key in ("model", "reasoning_effort")} == {
        "model": "offline-requested", "reasoning_effort": "low",
    }
    assert configuration["thread_settings"]["model"]["value"] == "offline-requested"
    effective = configuration["effective"]["model"]
    assert (effective["value"], effective["source"]) == ("offline-rerouted", "model/rerouted")
    assert effective["receive_seq"] > 0 and effective["native_ref"]["operation_id"] == end["operation_id"]
