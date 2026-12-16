"""§1.3–1.4 and §6.1/6.5–6.6 via MCP and the actual outgoing frames."""

from contextlib import closing
import json

import pytest

from chancery.state.generation import open_state
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.contract.mcp_cases import accepted, db_read, details, field_values, refused, settled
from tests.contract.v024_cases import connect, dispatch_args, plan_acp, wait_original
from tests.contract.v024_codex_cases import SECOND_TURN, begin_codex, codex_answer, codex_head, final_turn, opening
from tests.contract.v025_cases import discover
from tests.peers.codex_frames import (
    THREAD_ID, TURN_ID, initialize_steps, resume_steps, settings_updated, thread_steps, turn_steps,
)


PERMISSION_FLAGS = ("sandbox", "sandboxPolicy", "approvalPolicy", "approvalsReviewer", "permissions")
READ_ONLY = {"sandbox": "read-only", "approval_policy": "on-request"}
WORKSPACE = {"sandbox": "workspace-write", "approval_policy": "never"}
READ_ONLY_NATIVE = {"sandbox": {"type": "readOnly"}, "approvalPolicy": "on-request"}
WORKSPACE_NATIVE = {"sandbox": {"type": "workspaceWrite"}, "approvalPolicy": "never"}


def codex_service(lab, allowed=(), **kwargs):
    # The root policy approves these permission combinations. The
    # registration flags below can only narrow that approval.
    with closing(open_state(lab.root)):
        pairs = json.dumps(["native/native", *allowed])
        publish_fixture_policy(lab.root, f'schema=1\n[permissions.codex]\nallowed={pairs}\n'.encode())
    args = []
    if allowed:
        usage = lab.cli("serve", "--help")
        assert "--codex-allow-permission" in usage.stdout, "serve lacks the permission combination option"
        for permission in allowed:
            args.extend(("--codex-allow-permission", permission))
    return connect(lab, *args, codex=True, **kwargs)


def permission_opening(lab, selected, applied, *, thread_id=THREAD_ID, omit_settings=()):
    fields = {"sandbox": selected.get("sandbox"), "approvalPolicy": selected.get("approval_policy")}
    return [
        *initialize_steps(),
        *thread_steps(lab.workspace, thread_id=thread_id,
                      params={key: value for key, value in fields.items() if value is not None},
                      params_absent=[key for key, value in fields.items() if value is None],
                      settings=applied, omit_settings=omit_settings),
    ]


def permission_turn(selected, native, *, thread_id=THREAD_ID, turn_id=TURN_ID, before_started=None):
    mapped = (("sandbox", "sandboxPolicy", "sandbox"), ("approval_policy", "approvalPolicy", "approvalPolicy"))
    return turn_steps(
        thread_id=thread_id, turn_id=turn_id, before_started=before_started,
        params={wire: native[result] for arg, wire, result in mapped if arg in selected},
        params_absent=[wire for arg, wire, _ in mapped if arg not in selected],
    )


def replay(mcp, tool, args, original):
    reply = mcp.call(tool, **args)
    assert reply["replayed"] is True and reply["operation_id"] == original["operation_id"], reply
    return reply


def test_admission_checks_identity_before_key_and_intrinsic_provider_first(lab):
    owner = connect(lab, codex=True)
    discover(owner, "steer")
    discover(owner, "dispatch", parameter="permissions")
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    receipt, args = begin_codex(owner, lab, key="known-key")
    head = codex_answer(owner, receipt)
    assert owner.close() == 0
    same = connect(lab, family="codex", codex=True)
    refused(same.call("dispatch", **(args | {"instruction": "conflicting input"})), "same_provider_delegation")
    conflict = connect(lab, family="codex", tag="claude", codex=True)
    refused(conflict.call("dispatch", **(args | {"provider": "kimi", "permissions": READ_ONLY})),
            "unsupported_provider")
    refused(conflict.call("dispatch", **args), "caller_identity_conflict")
    follow = {"task_id": receipt["task_id"], "instruction": "next", "request_key": "known-key"}
    for tool in ("followup", "steer"):
        refused(same.call(tool, **follow), "same_provider_delegation")
        refused(conflict.call(tool, **follow), "caller_identity_conflict")
    for client in (same, conflict):
        assert wait_original(client, head)["turn_id"] == head["turn_id"]
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert not lab.peers.received("codex", method="turn/steer")


def test_written_permissions_are_task_specific_and_combination_is_not_cross_product(lab):
    mcp = codex_service(lab, ("read-only/on-request", "workspace-write/never"))
    discover(mcp, "dispatch", parameter="permissions")
    args = dispatch_args(lab, "codex", "checked-combination")
    cross = {"sandbox": "read-only", "approval_policy": "never"}
    reply = mcp.call("dispatch", **args, permissions=cross)
    refused(reply, "permission_not_allowed")
    assert "read-only" in json.dumps(reply) and "workspace-write" in json.dumps(reply)
    assert not mcp.call("tasks")["tasks"] and not lab.peers.events("codex")

    thread_two = "00000000-0000-7000-8000-000000000101"
    for index, (chosen, native, thread) in enumerate([
        (READ_ONLY, READ_ONLY_NATIVE, THREAD_ID), (WORKSPACE, WORKSPACE_NATIVE, thread_two),
    ], start=1):
        lab.peers.plan("codex", [
            *permission_opening(lab, chosen, native, thread_id=thread),
            *permission_turn(chosen, native, thread_id=thread, before_started="concurrent"),
            *final_turn(lab, thread_id=thread),
        ], connection=index)
    first = accepted(mcp.call("dispatch", **args, permissions=READ_ONLY), "codex")
    lab.peers.wait_gate("codex", "concurrent")
    second = accepted(mcp.dispatch("codex", key="workspace-policy", permissions=WORKSPACE), "codex")
    lab.peers.wait_gate("codex", "concurrent", connection=2)
    assert first["task_id"] != second["task_id"]
    refused(mcp.call("dispatch", **args, permissions=WORKSPACE), "request_key_conflict")
    replay(mcp, "dispatch", args | {"permissions": READ_ONLY}, first)
    for index, receipt, thread in ((1, first, THREAD_ID), (2, second, thread_two)):
        lab.peers.release("codex", "concurrent", connection=index)
        codex_answer(mcp, receipt, thread_id=thread)
        assert len(lab.peers.received("codex", connection=index, method="turn/start")) == 1
    assert "read-only" in json.dumps(details(mcp, first["task_id"], "configuration"))
    assert "workspace-write" in json.dumps(details(mcp, second["task_id"], "configuration"))


@pytest.mark.parametrize("defect", ("missing", "different"))
def test_first_thread_permission_readback_can_stop_prompt(lab, defect):
    mcp = codex_service(lab, ("read-only/native",))
    chosen = {"sandbox": "read-only"}
    native = {"sandbox": {"type": "workspaceWrite"}}
    lab.peers.plan("codex", [
        *permission_opening(lab, chosen, native, omit_settings=("sandbox",) if defect == "missing" else ()),
    ])
    receipt, args = begin_codex(mcp, lab, permissions=chosen)
    head = codex_head(mcp, receipt, lambda state: "permission_not_applied" in field_values(state, "code"), wait=True)
    assert head["write_status"] == "not_written"
    assert len(lab.peers.received("codex", method="thread/start")) == 1
    assert not lab.peers.received("codex", method="turn/start")
    replay(mcp, "dispatch", args, receipt)


def test_cold_followup_refusal_stays_on_accepted_key(lab):
    first = codex_service(lab, ("read-only/on-request",))
    lab.peers.plan("codex", [
        *permission_opening(lab, READ_ONLY, READ_ONLY_NATIVE),
        *permission_turn(READ_ONLY, READ_ONLY_NATIVE), *final_turn(lab),
    ])
    receipt, args = begin_codex(first, lab, permissions=READ_ONLY)
    original = codex_answer(first, receipt)
    assert first.close() == 0
    lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace, conflict=True)], connection=2)
    second = codex_service(lab, ("read-only/on-request",))
    follow = {"task_id": receipt["task_id"], "request_key": "cold-after-native-conflict", "instruction": "next"}
    next_op = accepted(second.call("followup", **follow), "codex")
    blocked = codex_head(second, next_op, lambda state: "native_owner_conflict" in field_values(state, "code"))
    assert blocked["write_status"] == "not_written"
    assert wait_original(second, original)["turn_id"] == original["turn_id"]
    assert second.close() == 0
    tightened = codex_service(lab)
    replay(tightened, "dispatch", args, receipt)
    replay(tightened, "followup", follow, next_op)
    fresh = follow | {"request_key": "fresh"}
    refused(tightened.call("followup", **fresh), "permission_not_allowed")
    steer = tightened.call("steer", **fresh)
    refused(steer, "permission_not_allowed")
    assert steer["task_id"] == original["task_id"] and steer["operation_id"] == next_op["operation_id"]
    assert len(lab.peers.received("codex", connection=2, method="thread/resume")) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    assert not lab.peers.events("codex", connection=3)
    assert wait_original(tightened, original)["turn_id"] == original["turn_id"]


@pytest.mark.parametrize("phase", ("cold", "after-write"))
def test_permission_mismatch_stops_later_writes(lab, phase):
    marker = "applied-read-only"
    native = READ_ONLY_NATIVE
    first = codex_service(lab, ("read-only/on-request",))
    initial = [
        *permission_opening(lab, READ_ONLY, native), *permission_turn(READ_ONLY, native),
    ]
    if phase == "after-write":
        initial.append(settings_updated(lab.workspace, sandboxPolicy=WORKSPACE_NATIVE["sandbox"]))
    lab.peers.plan("codex", [*initial, *final_turn(lab, text=marker)])
    receipt, _ = begin_codex(first, lab, permissions=READ_ONLY)
    original = codex_answer(first, receipt, marker)
    args = {"task_id": receipt["task_id"], "request_key": "after-mismatch", "instruction": "only if matched"}
    if phase == "cold":
        assert first.close() == 0
        lab.peers.plan("codex", [
            *initialize_steps(),
            *resume_steps(lab.workspace, settings=WORKSPACE_NATIVE, params_absent=PERMISSION_FLAGS),
        ], connection=2)
        second = codex_service(lab, ("read-only/on-request",))
        next_op = accepted(second.call("followup", **args), "codex")
        blocked = codex_head(second, next_op, lambda state: "permission_not_applied" in field_values(state, "code"))
        assert blocked["write_status"] == "not_written"
        assert not lab.peers.received("codex", connection=2, method="turn/start")
        assert wait_original(second, original)["turn_id"] == original["turn_id"]
    else:
        assert "permission_mismatch" in json.dumps(first.call("status", task_id=receipt["task_id"]))
        configuration = details(first, receipt["task_id"], "configuration", turn_id=original["turn_id"])
        assert {key: configuration["requested"]["resolved"][f"permissions.{key}"] for key in READ_ONLY} == READ_ONLY
        next_op = accepted(first.call("followup", **args), "codex")
        blocked = codex_head(first, next_op, lambda state: state["write_status"] == "not_written")
        assert blocked["diagnostic"]["code"] == "permission_not_applied"
        refused(first.call("steer", **args), "turn_not_active")
        assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize("provider", ("kimi", "dsh", "codex"))
def test_label_interval_and_new_fingerprints_are_supported_without_native_parameters(lab, provider):
    mcp = connect(lab, codex=True)
    for parameter in ("label", "progress_interval_seconds"):
        discover(mcp, "dispatch", parameter=parameter)
    if provider == "codex":
        lab.peers.plan(provider, [*opening(lab), *turn_steps(), *final_turn(lab)])
    else:
        plan_acp(lab, provider, "contract input")
    original = dispatch_args(lab, provider, "new-fields", "contract input", label="短" * 40,
                             progress_interval_seconds=300)
    for field, input_value in (("label", ""), ("label", "短" * 41), ("progress_interval_seconds", 299),
                               ("progress_interval_seconds", 300.5), ("progress_interval_seconds", True)):
        refused(mcp.call("dispatch", **(original | {field: input_value})), "invalid_params")
    if provider != "codex":
        refused(mcp.call("dispatch", **original, permissions=READ_ONLY), "unsupported_provider")
    assert not lab.peers.events(provider)
    left = mcp.begin_call("dispatch", **original)
    right = mcp.begin_call("dispatch", **original)
    responses = [mcp.receive_call(left), mcp.receive_call(right)]
    assert {reply["replayed"] for reply in responses} == {True, False}
    assert len({reply["operation_id"] for reply in responses}) == 1
    receipt = next(reply for reply in responses if not reply["replayed"])
    if provider == "codex":
        codex_answer(mcp, receipt)
        replay(mcp, "dispatch", original | {"permissions": {}}, receipt)
    else:
        head = settled(mcp, receipt["task_id"])
        assert head["progress"]["phase"] == "completed"
        refused(mcp.call("steer", task_id=receipt["task_id"], instruction="not supported", request_key="peer"),
                "unsupported_provider")
    for field, unequal in (("label", "new label"), ("progress_interval_seconds", 301)):
        refused(mcp.call("dispatch", **(original | {field: unequal})), "request_key_conflict")
    assert mcp.call("status", task_id=receipt["task_id"])["label"] == original["label"]
    [listed] = mcp.call("tasks")["tasks"]
    assert listed["label"] == original["label"]
    [(snapshot,)] = db_read(lab, "SELECT selection FROM operation WHERE operation_id=?", (receipt["operation_id"],))
    data = json.loads(snapshot)
    for field in ("label", "progress_interval_seconds"):
        assert data[field] == original[field]
    method = "turn/start" if provider == "codex" else "session/prompt"
    lab.peers.wait_for(provider, lambda row: row.get("message", {}).get("method") == method and row["event"] == "recv")
    [wire] = lab.peers.received(provider, method=method)
    assert not {"label", "progress_interval_seconds"} & wire["params"].keys()
    assert original["label"] not in json.dumps(wire, ensure_ascii=False)

    if provider != "codex":
        plan_acp(lab, provider, "another task with the same label", connection=2)
        second = accepted(mcp.dispatch(provider, key="label-can-repeat", label=original["label"],
                                       instruction="another task with the same label"), provider)
        settled(mcp, second["task_id"])
        listing = mcp.call("tasks")["tasks"]
        assert {row["task_id"] for row in listing if row["label"] == original["label"]} == {
            receipt["task_id"], second["task_id"],
        }
