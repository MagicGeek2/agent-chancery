"""Exercise the WP1 public reads and refusal envelopes on the MCP connection."""

from contextlib import closing
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pytest

from chancery.common import dumps
from chancery.state import State
from chancery.state.policy_file import write_policy
from tests.contract.mcp_cases import eventually, ref, refused
from tests.contract.test_v026_catalogs import _GUARD_PROBES, _catalog_program
from tests.contract.test_v026_policy_routes import POLICY
from tests.contract.v024_cases import connect
from tests.unit.codex_service_cases import child_probe
from tests.unit.test_a_v026_schema import add_operation
from tests.unit.test_v028_task_reads import OBSERVED_AT, seed


@pytest.fixture(name="lab")
def _lab_with_checkout_source(lab):
    lab.env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    return lab


def checkout_probe(lab, source):
    env = child_probe(lab, source)
    env["PYTHONPATH"] = os.pathsep.join((env["PYTHONPATH"], lab.env["PYTHONPATH"]))
    return env


def measured(mcp, tool, rpc_id, **args):
    mcp.capture_wire(rpc_id)
    reply = mcp.receive_call(mcp.begin_call(tool, rpc_id=rpc_id, **args))
    raw = mcp.raw_frame(rpc_id)
    content = json.loads(raw)["result"]["content"][0]["text"]
    return reply, (len(content.encode("utf-8")), len(raw))


def check_size(tool, full, summary, *, minimum=0.70):
    for metric, before, after in zip(("body", "wire"), full, summary):
        ratio = 1 - after / before
        print(f"{tool} {metric} {before} -> {after} bytes ({ratio:.2%} smaller)")
        assert ratio >= minimum


def audit_result(mcp, rpc_id):
    return eventually(
        lambda: next((record["output"] for record in mcp.call("info", section="calls")["records"]
                      if record["jsonrpc_id"] == rpc_id), None),
        lambda output: output is not None,
    )


def test_policy_summary_matches_effective_route_and_keeps_the_full_read(lab):
    with closing(State(lab.root)):
        write_policy(lab.root, POLICY)
    mcp = connect(lab, "--route-id", "legacy-b", codex=True)
    full, full_size = measured(mcp, "info", "policy-full", section="policy")
    assert mcp.call("info", section="policy", view="full") == full
    summary, summary_size = measured(mcp, "info", "policy-lite", section="policy", view="summary")
    check_size("info policy", full_size, summary_size)
    common = {"revision", "changed_at", "source", "defaults", "delegation", "notifications"}
    if "diagnostics" in full:
        common.add("diagnostics")
    assert set(summary) == common | {"permissions", "detail_read"}
    assert all(summary[key] == full[key] for key in common)
    assert summary["permissions"] == {name: {"effective": entry["effective"]}
                                      for name, entry in full["permissions"].items()}
    assert summary["permissions"]["codex"]["effective"] == {
        "allowed": ["native/native", "read-only/never"], "default": "native/native", "source": "route_default",
    }
    assert mcp.call(**summary["detail_read"]["arguments"], tool=summary["detail_read"]["tool"]) == full

    directed = mcp.call("info", section="policy", provider="codex", view="summary")
    assert set(directed["permissions"]) == {"codex"}
    assert directed["detail_read"]["arguments"] == {"section": "policy", "provider": "codex", "view": "full"}
    unbound = connect(lab)
    assert unbound.call("info", section="policy", view="summary")["permissions"]["codex"] == {
        "effective": {"reason": "missing_policy_route"},
    }
    output = audit_result(mcp, "policy-lite")
    assert output["section"] == "policy" and output["view"] == "summary"
    assert "permissions" not in output and "delegation" not in output
    assert audit_result(mcp, "policy-full")["view"] == "full"


def test_catalog_audit_counts_a_native_timeout_only_for_the_probe_call(lab):
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary, timed_out=True)
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code", env=checkout_probe(lab, _GUARD_PROBES))
    args = {"section": "agents", "provider": "codex"}
    live, _ = measured(mcp, "info", "catalog-probe", **args, refresh=True)
    assert live["catalogs"]["codex"]["last_failure_reason"] == "native_catalog_timeout"
    wire = Path(lab.env["CODEX_HOME"]) / "catalog-wire.jsonl"
    original = wire.read_bytes()
    assert original.count(b'"method":"model/list"') == 1

    (lab.directory / "block-probes").touch()
    cached, _ = measured(mcp, "info", "catalog-cache", **args, refresh=False)
    assert cached["catalogs"]["codex"]["last_failure_reason"] == "native_catalog_timeout"
    measured(mcp, "info", "catalog-cooldown", **args)
    measured(mcp, "info", "policy-read", section="policy")
    measured(mcp, "list_delegates", "delegates-read")
    assert wire.read_bytes() == original

    output = audit_result(mcp, "catalog-probe")
    assert output["catalog_probed"] is True
    assert output["catalog_status"] == "unverified" and output["catalog_reason"] == "native_catalog_timeout"
    for rpc in ("catalog-cache", "catalog-cooldown", "policy-read", "delegates-read"):
        output = audit_result(mcp, rpc)
        assert output.get("catalog_probed", False) is False
        assert "catalog_status" not in output and "catalog_reason" not in output
    assert audit_result(mcp, "catalog-cache")["catalog_probed"] is False


def _recorded_codex_task(db, number, workspace, *, diagnostic_heavy):
    def ident(kind):
        return str(uuid5(NAMESPACE_URL, f"wp1/{kind}/{number}"))

    failed = number % (10 if diagnostic_heavy else 3) != 0
    state = "failed" if failed else "completed"
    task, operation, turn, connection = (ident(kind) for kind in ("task", "operation", "turn", "connection"))
    add_operation(db, {"provider": "codex", "task_id": task, "operation_id": operation,
                       "request_key": ident("key"), "prompt_action_id": ident("action"), "prompt_phase": "confirmed"},
                  version=1)
    native = {"source": "codex_app_server", "event_id": number, "byte_length": 256, "sha256": "d" * 64}
    startup = {"label": "Review fixture changes", "permissions": {"sandbox": "native", "approval_policy": "native"},
               "model": "fixture-review", "reasoning_effort": "high"}
    db.execute("UPDATE codex_task SET workspace=?,startup_json=?,current_operation_id=? WHERE task_id=?",
               (str(workspace), dumps(startup), operation, task))
    db.execute("UPDATE v026_operation SET caller_family='claude' WHERE operation_id=?", (operation,))
    db.execute("INSERT INTO v026_capacity(provider,task_id,operation_id,started_at,state) VALUES('codex',?,?,?,'held')",
               (task, operation, OBSERVED_AT))
    db.execute("INSERT INTO codex_connection VALUES(?,?,1,?)", (connection, task, OBSERVED_AT))
    start = datetime.fromisoformat(OBSERVED_AT)
    outcome = {
        "stop_reason": state, "terminal_ref": native, "final": not failed, "readable_reply": not failed,
        "native_started_at": start.timestamp() + 2,
        "native_start_evidence": {"kind": "turn/started", "native_record_ref": native},
    }
    op_outcome = {"state": state}
    if failed:
        op_outcome["diagnostic"] = {
            "origin": "turn/completed", "code": "native_turn_failed", "operation_id": operation, "turn_id": turn,
            "native_record_ref": native, "raw_error": {
                "message": "The service could not complete the requested turn because the model endpoint stopped responding. "
                           "The native thread remains available for reading existing items and inspecting the failed turn.",
                "codexErrorInfo": {"responseStreamDisconnected": {"httpStatusCode": 503}},
                "additionalDetails": "The stream disconnected while waiting for a response from the configured model.",
            },
        }
    else:
        outcome["answer_ref"] = native
    db.execute("UPDATE codex_operation SET outcome_json=? WHERE operation_id=?", (dumps(op_outcome), operation))
    db.execute("""INSERT INTO codex_task_turn(turn_id,task_id,operation_id,client_user_message_id,connection_id,
                  session_prompt_seq,native_binding_json,outcome_json,answer_characters,answer_sha256)
                  VALUES(?,?,?,?,?,1,'{}',?,?,'fixture')""",
               (turn, task, operation, ident("message"), connection, dumps(outcome), 150 if not failed else 0))
    db.execute("UPDATE codex_task_turn SET terminal_kind='native_stop',terminal_at=? WHERE turn_id=?",
               ((start + timedelta(seconds=14)).isoformat(), turn))
    return task


@pytest.mark.parametrize("diagnostic_heavy", [True, False], ids=["diagnostic-heavy", "mixed"])
def test_task_summary_sizes_the_same_page_of_50_recorded_turns(lab, diagnostic_heavy):
    mcp = connect(lab, codex=True)
    workspace = "/workspace/projects/review-fixture" if diagnostic_heavy else (
        "/workspace/projects/releases/current/fixtures/recorded-codex-tasks/mixed-review-fixture"
    )
    with closing(State(lab.root)) as state, state.write() as db:
        expected = [_recorded_codex_task(db, index, workspace, diagnostic_heavy=diagnostic_heavy)
                    for index in range(51)]
    full, full_size = measured(mcp, "tasks", "tasks-full", limit=50)
    assert mcp.call("tasks", limit=50, view="full") == full
    summary, summary_size = measured(mcp, "tasks", "tasks-lite", limit=50, view="summary")
    profile = "diagnostic-heavy" if diagnostic_heavy else "mixed"
    check_size(f"tasks 50 {profile}", full_size, summary_size, minimum=0.70 if diagnostic_heavy else 0.65)
    assert [row["task_id"] for row in summary["tasks"]] == expected[:0:-1]
    assert [ref(row) for row in summary["tasks"]] == [ref(row) for row in full["tasks"]]
    assert summary["next_cursor"] == full["next_cursor"]
    last = mcp.call("tasks", cursor=full["next_cursor"], view="summary")
    assert [row["task_id"] for row in last["tasks"]] == expected[:1] and last["next_cursor"] is None
    for small, big in zip(summary["tasks"], full["tasks"]):
        assert all(small[key] == big[key] for key in ("label", "workspace", "created_at", "state", "prompt_terminal",
                                                     "final", "answer_characters"))
        assert small["caller_family"] == "claude" and small["config_source"] == "requested"
        assert small["model"] == "fixture-review" and small["reasoning_effort"] == "high"
        assert small["duration_seconds"] == 12 and small["attention"] is None and not small["task_closed"]
    assert audit_result(mcp, "tasks-lite")["view"] == "summary"
    assert audit_result(mcp, "tasks-full")["view"] == "full"


def error_body(mcp, tool, **args):
    envelope = mcp.receive(mcp.begin_call(tool, **args))
    assert envelope["result"]["isError"] is True
    return json.loads(envelope["result"]["content"][0]["text"])


@pytest.mark.parametrize("both_fields", [False, True])
def test_dispatch_cwd_refusal_says_how_to_fix_the_request(lab, both_fields):
    mcp = connect(lab)
    args = {"provider": "kimi", "cwd": "example", "request_key": "wrong-key", "instruction": "offline prompt"}
    if both_fields:
        args["workspace"] = "."
    reply = error_body(mcp, "dispatch", **args)
    refused(reply, "invalid_params")
    assert reply["field"] == "cwd" and reply["stage"] == "validation"
    assert "Use 'workspace' instead of 'cwd'." in reply["message"]
    assert ("Both fields were supplied" in reply["message"]) is both_fields
    assert not mcp.call("tasks")["tasks"] and not lab.peers.events("kimi")


def test_permission_refusals_keep_the_selected_route_and_default_on_mcp(lab):
    with closing(State(lab.root)):
        write_policy(lab.root, POLICY)
    route = connect(lab, "--route-id", "legacy-b", codex=True)
    arguments = {"provider": "codex", "workspace": ".", "request_key": "route-denial", "instruction": "offline prompt"}
    reply = error_body(route, "dispatch", **arguments,
                       permissions={"sandbox": "workspace-write", "approval_policy": "never"})
    refused(reply, "permission_not_allowed")
    assert reply["allowed_permissions"] == ["native/native", "read-only/never"]
    assert reply["default_permission"] == "native/native" and "Omit permissions" in reply["next_step"]

    legacy = connect(lab, "--route-id", "legacy-b", "--kimi-permission-mode", "default")
    empty = error_body(legacy, "dispatch", **(arguments | {"provider": "kimi"}))
    refused(empty, "permission_not_allowed")
    assert empty["reason"] == "legacy_permission_not_approved"
    assert empty["allowed_permissions"] == [] and empty["default_permission"] is None
    assert "chancery policy show" in empty["next_step"]

    with closing(State(lab.root)) as state, state.write() as db:
        task, operation = seed(db, "formerly-approved", "codex", state="completed", capacity="released")
        db.execute("UPDATE v026_operation SET route_id='legacy-a' WHERE operation_id=?", (operation,))
        db.execute("""UPDATE codex_task SET startup_json=? WHERE task_id=?""", (
            dumps({"permissions": {"sandbox": "workspace-write", "approval_policy": "never"}}), task,
        ))
    for tool in ("followup", "steer"):
        saved = error_body(route, tool, task_id=task, request_key="saved-denial", instruction="keep the original turn")
        refused(saved, "permission_not_allowed")
        assert saved["allowed_permissions"] == ["native/native"] and saved["default_permission"] == "native/native"
        assert "Start a new task" in saved["next_step"]
    # Exercise the separate steering guard when the initial access check already passed.
    env = checkout_probe(lab, """
        from chancery.tasks import TaskService

        TaskService._check_native_access = lambda *_args, **_kwargs: None
    """)
    steer_guard = connect(lab, "--route-id", "legacy-b", codex=True, env=env)
    saved = error_body(steer_guard, "steer", task_id=task, request_key="guard-denial", instruction="keep the original turn")
    refused(saved, "permission_not_allowed")
    assert saved["message"].startswith("The original Codex turn's permissions")
    assert saved["allowed_permissions"] == ["native/native"] and saved["default_permission"] == "native/native"
    assert "Start a new task" in saved["next_step"]
    assert not lab.peers.events("codex") and not lab.peers.events("kimi")


def test_permission_refusal_offers_an_explicit_choice_when_neither_default_is_allowed(lab):
    with closing(State(lab.root)):
        write_policy(lab.root, b"""schema=1
[permissions.codex]
allowed=["read-only/never", "workspace-write/never"]
default="workspace-write/never"
[routes.review.permissions.codex]
allowed=["native/native", "read-only/never"]
default="native/native"
""")
    mcp = connect(lab, "--route-id", "review", codex=True)
    reply = error_body(mcp, "dispatch", provider="codex", workspace=".", instruction="offline prompt", request_key="no-default")
    refused(reply, "permission_not_allowed")
    assert reply["allowed_permissions"] == ["read-only/never"] and reply["default_permission"] is None
    assert "permissions.sandbox and permissions.approval_policy" in reply["next_step"]
    assert not lab.peers.events("codex")
