"""B1 regressions through the installed MCP and usage CLI entry points."""

from contextlib import closing
import json
from pathlib import Path

import pytest

from mcp_cases import accepted, details, eventually, refused
from peers import codex_frames as frames
from v024_codex_cases import codex_answer, codex_head
from chancery.common import utc_now
from chancery.policy.store import publish_policy, read_file
from chancery.state import State
from chancery.state.policy_file import INITIAL_POLICY


@pytest.fixture
def peer():
    pytest.importorskip("chancery.state.v025_extension")
    if not hasattr(frames, "steer_steps"):
        pytest.skip("Requires the v0.2.5 Codex peer fixture")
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
    assert head["permissions"]["effective"]["sandbox"] == "read-only"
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
    assert not mcp.call("info", section="agents")["inventory_present"]
    refused(mcp.dispatch(provider="codex", key="before-inventory"), "provider_unavailable")
    with closing(State(lab.root)) as state, state.write() as db:
        db.execute("UPDATE v025_settings SET inventory_created_at=?", (utc_now(),))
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
    assert head["permission_diagnostic"]["code"] == "permission_not_applied"
    assert head["permissions"]["effective"]["sandbox"] == "workspace-write"
    assert not lab.peers.received("codex", method="turn/start")

    thread = "another-native-thread"
    lab.peers.plan("codex", [
        *opening(lab, peer, thread_id=thread),
        *peer.turn_steps(thread_id=thread, params={"sandboxPolicy": {"type": "readOnly"}}),
        peer.settings_updated(lab.workspace, thread_id=thread, sandboxPolicy={"type": "workspaceWrite"}),
        {"gate": "drift"},
    ], connection=2)
    second = accepted(mcp.dispatch(provider="codex", request_key="drift", permissions={"sandbox": "read-only"}), "codex")
    head = codex_head(mcp, second, lambda head: head.get("permission_diagnostic"))
    assert head["permission_diagnostic"]["code"] == "permission_mismatch"
    for tool in ("followup", "steer"):
        refused(mcp.call(tool, task_id=second["task_id"], request_key=tool, instruction="blocked"),
                "permission_mismatch")
    lab.peers.release("codex", "drift", connection=2)


def test_steer_final_answer_uses_ordered_history_and_replays_original_turn(lab, peer):
    instruction = "Use the second calibration marker."
    early = peer.agent_message_steps(text="Original answer", item_id="early")[-1]
    late = peer.agent_message_steps(text="Answer after insertion", item_id="late")[-1]
    addition = peer.user_message_step(peer.captured_parameter("steer-client-id"), text=instruction, item_id="addition")
    history = [
        [early["send"]["params"]["item"]],
        [addition["send"]["params"]["item"], late["send"]["params"]["item"]],
    ]
    lab.peers.plan("codex", [
        *peer.initialize_steps(), *peer.thread_steps(lab.workspace), *peer.turn_steps(),
        early, *peer.steer_steps(instruction),
        addition, late, {"send": peer.frame("turn-completed")},
        *peer.history_steps(lab.workspace, items={peer.TURN_ID: history}),
    ])
    binary = lab.directory / "codex-for-steering"
    binary.symlink_to(Path(__file__).resolve().parents[1] / "peers" / "codex")
    probed = lab.cli("agents", "probe", "--state-dir", lab.root, "--codex-binary", binary)
    assert probed.returncode == 0, probed.stderr
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code")
    operation = accepted(mcp.dispatch(provider="codex", request_key="same-key"), "codex")
    task = operation["task_id"]
    live = codex_head(mcp, operation, lambda head: head.get("native_start_evidence"))
    binary.unlink()
    args = {"task_id": task, "request_key": "same-key", "instruction": instruction}
    first = mcp.call("steer", **args)
    assert first["state"] in {"accepted", "in_turn"} and not first["replayed"], first
    assert first["turn_id"] == live["turn_id"]
    codex_answer(mcp, operation, "Answer after insertion")
    replay = mcp.call("steer", **args)
    assert replay == {**first, "state": "in_turn", "replayed": True,
                      "message": "A matching user message was recorded in the original Codex turn."}
    result = details(mcp, task, "actions")
    assert [row["state"] for row in result["steers"]] == ["in_turn"]
    assert [row["item_id"] for row in result["earlier_final_answers"]] == ["early"]
    assert result["earlier_final_answers"][0]["text"] == "Original answer"
    refused(mcp.call("steer", **{**args, "instruction": "Conflict"}), "request_key_conflict")
    ended = mcp.call("steer", **{**args, "request_key": "fresh"})
    refused(ended, "turn_not_active")
    assert ended["hint"] == "followup"
    assert len(details(mcp, task, "actions")["steers"]) == 1
    assert len(lab.peers.received("codex", method="turn/steer")) == 1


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
    codex_answer(mcp, operation)
    replay = mcp.call("steer", **args)
    assert replay == {
        **first, "replayed": True, "state": "in_turn" if adopted else "send_unknown",
        "message": "A matching user message was recorded in the original Codex turn." if adopted else first["message"],
    }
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
    waiting = codex_head(mcp, operation, lambda head: "waiting_start_seconds" in head.get("progress", {}))
    assert "running_seconds" not in waiting["progress"]
    lab.peers.release("codex", "before-start")
    lab.peers.wait_gate("codex", "observed")
    head = codex_head(mcp, operation, lambda head: "tokens" in head.get("progress", {}))
    assert head["progress"]["tool_calls"] == 1
    assert head["progress"]["recent_tools"] == [{"type": "commandExecution", "status": "completed", "command": "probe"}]
    assert head["progress"]["tokens"]["provisional"]
    assert head["progress"]["plan"] == plan and head["progress"]["changed_file_count"] == 1
    waiting = mcp.call("wait", task_id=task, seconds=0)
    assert waiting["progress"]["plan"] == plan and waiting["progress"]["changed_file_count"] == 1
    assert secret not in json.dumps(head)
    assert mcp.call("status", task_id=task, since_revision=head["revision"])["unchanged"]

    lab.peers.release("codex", "observed")
    codex_answer(mcp, operation)
    turn = head["turn_id"]
    usage = json.loads(mcp.call("result", task_id=task, section="usage", turn_id=turn)["text"])
    report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task)
    assert report.returncode == 0, report.stderr
    [cli] = json.loads(report.stdout)["records"]
    [row] = usage["turns"]
    assert row["turn_id"] == cli["turn_id"] and row["settlement"] == cli["state"]
    assert row["reported_settled_tokens"] == cli["reported_settled_tokens"]
    assert all(row["token_components"][key] == cli["token_components"][key] for key in row["token_components"])
    assert row["effective"] == {"model": "unknown", "reasoning_effort": "unknown"}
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
    [usage] = details(mcp, operation["task_id"], "usage", turn_id=end["turn_id"])["turns"]
    assert usage["requested"] == {"model": "offline-requested", "reasoning_effort": "low"}
    assert usage["effective"] == {"model": "offline-rerouted", "reasoning_effort": "unknown"}
    assert usage["model_reroutes"][0]["fromModel"] == "offline-requested"
    assert usage["model_reroutes"][0]["native_record_ref"]["event_id"] > 0
