"""Codex-only admission, replay and native startup for nested delegation."""

from contextlib import closing, nullcontext
import json
from pathlib import Path

import pytest

from chancery.api.schema import TOOL_SCHEMAS, validate
from chancery.common import ToolError, fingerprint
from chancery.native.codex.connection import app_server_argv
from chancery.state.generation import open_state as State
from chancery.tasks.codex import CodexBinding, CodexDriver
from chancery.tasks.modeb import ModeBTaskService, select_operation
from contract.mcp_cases import accepted, db_read, refused
from peers.codex_frames import initialize_steps, resume_steps, thread_steps, turn_steps
from peers.control import BINARIES
from unit.codex_service_cases import (
    SECOND_TURN, delivered_answer, finish_turn, head_when, serve_codex, wait_for_codex_retirement,
)
from tests.fixtures.modeb_tasks import recorded_task


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_nested_delegation_is_codex_only(provider):
    with pytest.raises(ToolError) as error:
        validate("dispatch", {"provider": provider, "nested_delegation": "deny"})
    assert error.value.code == "unsupported_provider"
    assert error.value.details == {"provider": provider, "field": "nested_delegation"}


def test_nested_delegation_schema_is_optional_and_rejects_invalid_modes():
    schema = TOOL_SCHEMAS["dispatch"]
    assert schema["properties"]["nested_delegation"]["enum"] == ["allow", "deny"]
    assert "nested_delegation" not in schema["required"]
    args = {"provider": "codex", "workspace": ".", "instruction": "task", "request_key": "key"}
    for value in ("DENY", "", None, False):
        with pytest.raises(ToolError) as error:
            validate("dispatch", args | {"nested_delegation": value})
        assert error.value.details == {"field": "nested_delegation", "reason": "invalid_choice"}


@pytest.mark.parametrize("args", [{}, {"nested_delegation": "allow"}, {"nested_delegation": "deny"}])
def test_app_server_argv_for_each_mode(tmp_path, args):
    binary = str(tmp_path / "codex")
    register(tmp_path, "agent_chancery")
    assert app_server_argv(binary, env={"CODEX_HOME": str(tmp_path)}, **args) == [
        binary, "app-server", "--listen", "stdio://",
    ]


def register(home, name):
    (Path(home) / "config.toml").write_text(f'[mcp_servers."{name}"]\ncommand = "./bin/chancery"\nargs = ["serve"]\n')


def test_deny_preserves_all_registered_chancery_entries(tmp_path):
    env = {"CODEX_HOME": str(tmp_path)}
    argv = ["codex", "app-server", "--listen", "stdio://"]
    assert app_server_argv(env=env, nested_delegation="deny") == argv
    config = tmp_path / "config.toml"
    config.write_text('''[mcp_servers.tools]
command = "other"
[mcp_servers.renamed]
command = "./bin/chancery"
args = ["serve"]
[mcp_servers.python_entry]
command = "python3"
args = ["-I", "-B", "-m", "chancery.cli", "serve"]
''')
    assert app_server_argv(env=env, nested_delegation="deny") == argv
    register(tmp_path, "renamed.tools")
    assert app_server_argv(env=env, nested_delegation="deny") == argv


@pytest.mark.parametrize("mode", [None, "allow", "deny"])
def test_dispatch_persists_mode_and_conflicts_with_opposite_mode(lab, mode):
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(), *finish_turn(lab),
    ])
    mcp = serve_codex(lab)
    args = {} if mode is None else {"nested_delegation": mode}
    receipt = accepted(mcp.dispatch("codex", **args), "codex")
    [(startup,)] = db_read(lab, "SELECT startup FROM task WHERE task_id=?", (receipt["task_id"],))
    assert json.loads(startup)["settings"]["nested_delegation"] == (mode or "allow")

    replay_args = {"nested_delegation": "allow"} if mode is None else {} if mode == "allow" else args
    replay = mcp.dispatch("codex", **replay_args)
    assert replay["replayed"] is True and replay["operation_id"] == receipt["operation_id"]
    opposite = "allow" if mode == "deny" else "deny"
    refused(mcp.dispatch("codex", nested_delegation=opposite), "request_key_conflict")
    assert mcp.close() == 0


def test_legacy_default_dispatch_fingerprint_still_replays(lab):
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(), *finish_turn(lab),
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    assert mcp.close() == 0

    op = receipt["operation_id"]
    legacy = fingerprint({"workspace": str(lab.workspace), "instruction": "offline prompt",
                          "context": "", "model": None, "reasoning_effort": None})
    with closing(State(lab.root)) as state, state.write() as tx:
        tx._db.execute("UPDATE operation SET fingerprint=?,fingerprint_version=1 WHERE operation_id=?",
                       (bytes.fromhex(legacy), op))

    restarted = serve_codex(lab)
    for args in ({}, {"nested_delegation": "allow"}):
        replay = restarted.dispatch("codex", **args)
        assert replay["replayed"] is True and replay["operation_id"] == op
    refused(restarted.dispatch("codex", nested_delegation="deny"), "request_key_conflict")
    assert restarted.close() == 0


def test_followup_after_restart_keeps_denied_mcp_connected(lab):
    register(lab.env["CODEX_HOME"], "agent_chancery")
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(), *finish_turn(lab),
    ])
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace),
        *turn_steps(turn_id=SECOND_TURN),
        *finish_turn(lab, "Second answer", turn_id=SECOND_TURN),
    ], connection=2)
    mcp = serve_codex(lab)
    first = accepted(mcp.dispatch("codex", nested_delegation="deny"), "codex")
    head = head_when(mcp, first, lambda row: row["state"] == "failed" or row["final"])
    diagnostic = head.get("diagnostic") or {}
    if (diagnostic.get("code") == "native_process_start_failed"
            and "operation not permitted" in diagnostic.get("message", "").lower()):
        pytest.skip("Darwin native stdio start is blocked by the sandbox")
    assert head["state"] == "completed", head
    assert mcp.close() == 0
    wait_for_codex_retirement(lab, first["task_id"])

    register(lab.env["CODEX_HOME"], "renamed")
    restarted = serve_codex(lab)
    follow = accepted(restarted.call("followup", task_id=first["task_id"], request_key="next",
                                      instruction="continue on the original thread"), "codex")
    assert follow["task_id"] == first["task_id"] and follow["operation_id"] != first["operation_id"]
    delivered_answer(restarted, follow, "Second answer", native_turn=SECOND_TURN)
    assert restarted.close() == 0

    starts = [entry["argv"] for connection in (1, 2) for entry in lab.peers.events("codex", connection=connection)
              if entry["event"] == "start"]
    assert starts == [["app-server", "--listen", "stdio://"]] * 2
    for connection in (1, 2):
        assert not lab.peers.received("codex", connection=connection, method="config/read")


@pytest.mark.parametrize("read_only", [False, True], ids=["cold-followup", "recovery-observer"])
@pytest.mark.parametrize("registered", [False, True], ids=["deleted-registration", "renamed-registration"])
def test_controller_reopens_persisted_deny(tmp_path, monkeypatch, read_only, registered):
    root = tmp_path / "state"
    with State(root) as state:
        ref = recorded_task(state, "one", "codex", workspace=tmp_path, terminal="completed",
                            startup={"settings": {"nested_delegation": "deny"}})
    if registered:
        register(tmp_path, "renamed")
    with State(root) as state:
        service = ModeBTaskService(state, {"codex_home": str(tmp_path)})
        try:
            with state.read() as db:
                row = select_operation(db, ref.task_id)
            def verify(controller):
                assert controller.nested_delegation == "deny"
                assert controller.original.native_turn_id == "one"
                assert controller.task_id == ref.task_id
            service._run_on_owner(ref, row, None, verify, before_followup=not read_only)
        finally:
            service.close()


@pytest.mark.parametrize("server", [None, "agent_chancery", "renamed"])
def test_deny_goes_directly_to_thread_without_reading_config(lab, server):
    if server:
        register(lab.env["CODEX_HOME"], server)
    lab.peers.plan("codex", [*initialize_steps(), *thread_steps(lab.workspace)])
    journal = []

    def record(evidence):
        journal.append(evidence)
        return {"seq": len(journal)}

    driver = CodexDriver(
        workspace=str(lab.workspace), binary=str(BINARIES["codex"]), env=lab.env,
        connection_id="connection", owner_epoch=1, record=record, emit=lambda _: None,
        owner_guard=nullcontext, prepare_prompt=None, prepare_callback_error=None, reply_attempted=None,
        nested_delegation="deny",
    )
    try:
        binding = CodexBinding("task", "operation")
        driver.open(binding)
        assert driver.writable
    finally:
        driver.shutdown()
    assert [entry["method"] for entry in lab.peers.received("codex")] == [
        "initialize", "initialized", "thread/start",
    ]
    assert not any(entry["method"] == "config/read" for entry in journal)
