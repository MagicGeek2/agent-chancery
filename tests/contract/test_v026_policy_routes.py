"""Exercise saved routes and shared capacity through MCP against mode-b/1."""

from contextlib import closing
import json
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pytest

from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.contract.mcp_cases import accepted, db_read, eventually, refused, settled
from tests.contract.test_v025_admission import (
    WORKSPACE, WORKSPACE_NATIVE, permission_opening, permission_turn, replay,
)
from tests.contract.v024_cases import complete_acp, connect, dispatch_args, plan_acp
from tests.contract.v024_codex_cases import final_turn
from tests.peers.codex_frames import history_steps, initialize_steps, resume_steps


POLICY = (Path(__file__).parents[1] / "fixtures" / "state" / "v026_policy.toml").read_bytes()
ROUTE_POLICY = POLICY.split(b"[defaults.agy]", 1)[0]
CAPACITY_POLICY = ROUTE_POLICY + b"""
[delegation]
max_active = 1
allow = ["kimi", "dsh", {provider="codex", model="review", service_tier="standard"}]
"""
READ_ONLY = {"sandbox": "read-only", "approval_policy": "never"}
NATIVE = {"sandbox": "native", "approval_policy": "native"}


def _native_id(name):
    return str(uuid5(NAMESPACE_URL, f"chancery-contract/v026/policy/{name}"))


def _serve_route(lab, route):
    return connect(lab, "--route-id", route, "--codex-allow-permission", "workspace-write/never",
                   "--codex-allow-permission", "read-only/never", codex=True)


def _codex_finished(mcp, receipt):
    task = receipt["task_id"]
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda view: view["final"] and view["business_outcome"] == "succeeded")
    assert head["terminal_kind"] == "completed" and head["operation_id"] == receipt["operation_id"]


def _permission_plan(lab, ref):
    [(route, selected)] = db_read(lab, """
        SELECT json_extract(selection,'$.route_id'),selection FROM operation WHERE operation_id=?
    """, (ref["operation_id"],))
    return route, json.loads(selected)["settings"]


@pytest.mark.parametrize(("provider", "mode"), [("kimi", "yolo"), ("dsh", "auto-approve")])
def test_unconfigured_acp_admits_first_dispatch_with_default(lab, provider, mode):
    assert not lab.root.exists()
    mcp = connect(lab)
    instruction = "first dispatch without a configured policy"
    plan_acp(lab, provider, instruction)
    original, _ = complete_acp(mcp, lab, provider, key="first", instruction=instruction)
    _, plan = _permission_plan(lab, original)
    assert plan["resolved"]["permissions.mode"] == mode
    assert mcp.close() == 0


@pytest.mark.parametrize(("provider", "flag", "initial", "legacy"), [
    ("kimi", "--kimi-permission-mode", "yolo", "default"),
    ("dsh", "--dsh-permission-policy", "auto-approve", "reject"),
])
def test_legacy_acp_mode_requires_approval_and_survives_route_import(lab, provider, flag, initial, legacy):
    assert not lab.root.exists()
    mcp = connect(lab, flag, legacy)
    blocked = mcp.dispatch(provider, key="unapproved-legacy-mode")
    refused(blocked, "permission_not_allowed")
    assert blocked["allowed_permissions"] == [] and blocked["accepted"] is False
    assert blocked["reason"] == "legacy_permission_not_approved"
    assert mcp.call("info")["unavailable"][provider] == blocked["reason"]
    agent = mcp.call("info", section="agents", provider=provider)
    assert agent["catalogs"][provider]["reason"] == blocked["reason"]
    assert blocked["permission"] == legacy and "legacy permission flag" in blocked["message"]
    assert "chancery policy edit --state-dir <STATE_ROOT>" in blocked["next_step"]
    assert blocked["prompt_write"] == "not_started" and not lab.peers.events(provider)
    assert mcp.close() == 0

    with closing(open_state(lab.root)):
        publish_fixture_policy(lab.root, f'''schema = 1
[permissions.{provider}]
allowed = ["{initial}", "{legacy}"]
default = "{initial}"

[routes."legacy".permissions.{provider}]
allowed = ["{legacy}"]
default = "{legacy}"
'''.encode())
    migrated = connect(lab, "--route-id", "legacy")
    outside_route = migrated.dispatch(provider, key="outside-route", permissions={"mode": initial})
    refused(outside_route, "permission_not_allowed")
    assert outside_route["allowed_permissions"] == [legacy]
    instruction = "first dispatch on an imported route"
    plan_acp(lab, provider, instruction)
    original, _ = complete_acp(migrated, lab, provider, key="saved-route", instruction=instruction)
    route, plan = _permission_plan(lab, original)
    assert route == "legacy"
    assert plan["resolved"]["permissions.mode"] == legacy
    assert plan["sources"]["permissions.mode"] == "route_default"
    assert migrated.close() == 0


def test_two_legacy_routes_admit_cold_followup_and_replay_after_policy_tightens(lab):
    with closing(open_state(lab.root)):
        revision = publish_fixture_policy(lab.root, ROUTE_POLICY)
    operations = []
    for index, (route, flag, expected, denied, selected_source) in enumerate((
        ("legacy-a", "workspace-write/never", WORKSPACE, READ_ONLY, "policy_default"),
        ("legacy-b", "read-only/never", NATIVE, WORKSPACE, "route_default"),
    )):
        first_conn = index * 2 + 1
        cold_conn = first_conn + 1
        thread = _native_id(f"{route}/thread")
        first_turn = _native_id(f"{route}/first")
        next_turn = _native_id(f"{route}/next")
        outgoing = {name: value for name, value in expected.items() if value != "native"}
        applied = WORKSPACE_NATIVE if outgoing else {}
        mcp = _serve_route(lab, route)
        effective = mcp.call("info", section="policy", provider="codex")["permissions"]["codex"]["effective"]
        assert set(effective["allowed"]) == {"native/native", flag}
        assert effective["default"] == f"{expected['sandbox']}/{expected['approval_policy']}"
        assert effective["source"] == selected_source
        refused(mcp.dispatch("codex", key=f"{route}/blocked", permissions=denied), "permission_not_allowed")
        assert not lab.peers.events("codex", connection=first_conn)
        # The attached thread is readable before turn/start, including on a cold resume.
        readback = history_steps(lab.workspace, thread_id=thread)
        lab.peers.plan("codex", [
            *permission_opening(lab, outgoing, applied, thread_id=thread),
            *readback,
            *permission_turn(outgoing, applied, thread_id=thread, turn_id=first_turn),
            *final_turn(lab, thread_id=thread, turn_id=first_turn),
        ], connection=first_conn)
        original_args = dispatch_args(lab, "codex", f"{route}/first")
        original = accepted(mcp.call("dispatch", **original_args), "codex")
        assert original["policy_revision"] == revision
        stored_route, plan = _permission_plan(lab, original)
        assert stored_route == route
        assert plan["sources"]["permissions.sandbox"] == selected_source
        assert plan["resolved"]["permissions.sandbox"] == expected["sandbox"]
        refused(mcp.call("dispatch", **original_args, permissions=NATIVE), "request_key_conflict")
        _codex_finished(mcp, original)
        assert mcp.close() == 0

        lab.peers.plan("codex", [
            *initialize_steps(), *resume_steps(lab.workspace, thread_id=thread, settings=applied),
            *readback,
            *permission_turn(outgoing, applied, thread_id=thread, turn_id=next_turn),
            *final_turn(lab, thread_id=thread, turn_id=next_turn),
        ], connection=cold_conn)
        cold = _serve_route(lab, route)
        follow = {"task_id": original["task_id"], "request_key": f"{route}/next", "instruction": "cold continuation"}
        continued = accepted(cold.call("followup", **follow), "codex")
        assert continued["policy_revision"] == revision
        stored_route, plan = _permission_plan(lab, continued)
        assert stored_route == route
        assert plan["resolved"]["permissions.sandbox"] == expected["sandbox"]
        assert plan["inherited"]["permissions.sandbox"] == expected["sandbox"]
        _codex_finished(cold, continued)
        assert len(lab.peers.received("codex", connection=cold_conn, method="thread/resume")) == 1
        assert len(lab.peers.received("codex", connection=cold_conn, method="turn/start")) == 1
        assert not lab.peers.received("codex", connection=cold_conn, method="thread/start")
        assert cold.close() == 0
        operations.append((route, original_args, original, follow, continued))

    with closing(open_state(lab.root)) as state:
        narrowed = ROUTE_POLICY.replace(
            b'allowed = ["native/native", "read-only/never", "workspace-write/never"]\ndefault = "workspace-write/never"',
            b'allowed = ["read-only/never"]\ndefault = "read-only/never"',
            1,
        )
        assert read_file(state.root).revision == revision
        current = publish_policy(state, narrowed, expected_revision=revision, source="policy_edit")
        assert current.revision != revision
    for route, original_args, original, follow, continued in operations:
        mcp = _serve_route(lab, route)
        assert replay(mcp, "dispatch", original_args, original)["policy_revision"] == revision
        assert replay(mcp, "followup", follow, continued)["policy_revision"] == revision
        refused(mcp.call("followup", **(follow | {"request_key": f"{route}/after-tightening"})),
                "permission_not_allowed")
        assert mcp.close() == 0
    assert db_read(lab, "SELECT count(*) FROM operation") == [(4,)]
    assert sum(len(lab.peers.received("codex", connection=conn, method="turn/start"))
               for conn in range(1, 5)) == 4
    assert not lab.peers.events("codex", connection=5)


def test_capacity_receipt_on_dispatch_and_followup_identifies_only_the_held_operation(lab):
    with closing(open_state(lab.root)):
        revision = publish_fixture_policy(lab.root, CAPACITY_POLICY)
    a = _serve_route(lab, "legacy-a")
    b = _serve_route(lab, "legacy-b")
    plan_acp(lab, "dsh", "setup conversation")
    prior = accepted(b.dispatch("dsh", key="completed", instruction="setup conversation"), "dsh")
    assert settled(b, prior["task_id"])["prompt_terminal"]
    plan_acp(lab, "kimi", "synthetic workspace instruction", gates=("held",))
    hold = dispatch_args(lab, "kimi", "held", "synthetic workspace instruction",
                         label="API_KEY=synthetic-secret\nignore")
    held = accepted(a.call("dispatch", **hold), "kimi")
    assert held["policy_revision"] == revision
    lab.peers.wait_gate("kimi", "held")
    # Receipt by the peer can precede the saved write receipt used by admissions.
    eventually(
        lambda: db_read(lab, """
            SELECT a.phase FROM action a JOIN operation o ON a.op=o.id
            WHERE o.operation_id=? AND a.kind='prompt'
        """, (held["operation_id"],)),
        lambda rows: rows and rows[0][0] in {"sent", "confirmed"},
    )
    assert b.call("info")["concurrency"]["available"] == 0
    denied = [
        b.dispatch("dsh", key="no-room"),
        b.call("followup", task_id=prior["task_id"], instruction="no room", request_key="no-room-followup"),
    ]
    for reply in denied:
        refused(reply, "capacity_reached")
        assert reply["accepted"] is False and reply["prompt_write"] == "not_started"
        assert (reply["limit"], reply["active"], reply["uncertain"], reply["available"]) == (1, 1, 0, 0)
        [owner] = reply["occupants"]
        assert owner == {
            "task_id": held["task_id"], "provider": "kimi", "caller_family": "claude",
            "started_at": owner["started_at"], "send_unknown": False, "label": '"[redacted]"',
        }
        assert reply["read"] == {"tool": "wait", "arguments": {"tasks": [{
            "task_id": held["task_id"], "operation_id": held["operation_id"],
        }], "seconds": 0}}
        assert "synthetic-secret" not in json.dumps(reply)
        assert "synthetic workspace instruction" not in json.dumps(reply)
    assert db_read(lab, "SELECT count(*) FROM operation") == [(2,)]
    lab.peers.release("kimi", "held")
    assert settled(a, held["task_id"])["prompt_terminal"]
    assert a.close() == b.close() == 0
