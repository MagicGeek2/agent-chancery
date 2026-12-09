"""Codex-only admission, replay and native startup for nested delegation."""

from contextlib import closing, nullcontext
import json
from pathlib import Path
from time import monotonic
from types import SimpleNamespace

import pytest

from chancery.api.schema import TOOL_SCHEMAS, validate
from chancery.common import ToolError, fingerprint
from chancery.native.codex.connection import CodexError, app_server_argv
from chancery.state import State
from chancery.tasks.codex import CodexBinding, CodexDriver
from chancery.tasks.codex_controller import CodexController
from contract.mcp_cases import accepted, db_read, refused
from peers.codex_frames import THREAD_ID, initialize_steps, resume_steps, thread_steps, turn_steps
from peers.control import BINARIES
from unit.codex_service_cases import (
    SECOND_TURN, delivered_answer, finish_turn, head_when, serve_codex, wait_for_codex_retirement,
)
from tests.unit.test_a_v026_schema import add_operation


OVERRIDE = ["-c", "mcp_servers.agent_chancery.enabled=false"]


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


@pytest.mark.parametrize(("args", "extra"), [({}, []), ({"nested_delegation": "allow"}, []),
                                               ({"nested_delegation": "deny"}, OVERRIDE)])
def test_app_server_argv_for_each_mode(tmp_path, args, extra):
    binary = str(tmp_path / "codex")
    register(tmp_path, "agent_chancery")
    assert app_server_argv(binary, env={"CODEX_HOME": str(tmp_path)}, **args) == [
        binary, "app-server", "--listen", "stdio://", *extra,
    ]


def register(home, name):
    (Path(home) / "config.toml").write_text(f'[mcp_servers."{name}"]\ncommand = "./bin/chancery"\nargs = ["serve"]\n')


def test_deny_overrides_only_registered_chancery_entries(tmp_path):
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
    assert app_server_argv(env=env, nested_delegation="deny") == [
        *argv, "-c", "mcp_servers.python_entry.enabled=false", "-c", "mcp_servers.renamed.enabled=false",
    ]
    register(tmp_path, "renamed.tools")
    assert app_server_argv(env=env, nested_delegation="deny") == [
        *argv, "-c", 'mcp_servers={"renamed.tools"={enabled=false}}',
    ]


def config_read(workspace, enabled, *, name="agent_chancery"):
    return [
        {"recv": {"method": "config/read", "params": {"cwd": str(workspace), "includeLayers": False}},
         "capture_id": "config"},
        {"send": {"result": {"config": {"mcp_servers": {
            name: {"enabled": enabled},
            "another_server": {"env": {"TOKEN": "fixture-config-secret"}},
        }}}}, "reply_to": "config"},
    ]


@pytest.mark.parametrize("mode", [None, "allow", "deny"])
def test_dispatch_persists_mode_and_conflicts_with_opposite_mode(lab, mode):
    check = config_read(lab.workspace, False) if mode == "deny" else []
    lab.peers.plan("codex", [
        *initialize_steps(), *check, *thread_steps(lab.workspace), *turn_steps(), *finish_turn(lab),
    ])
    mcp = serve_codex(lab)
    args = {} if mode is None else {"nested_delegation": mode}
    receipt = accepted(mcp.dispatch("codex", **args), "codex")
    [(startup,)] = db_read(lab, "SELECT startup_json FROM codex_task WHERE task_id=?", (receipt["task_id"],))
    assert json.loads(startup).get("nested_delegation") == mode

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
    with closing(State(lab.root)) as state, state.write() as db:
        db.execute("UPDATE codex_operation SET fingerprint=? WHERE operation_id=?", (legacy, op))
        db.execute("UPDATE v026_operation SET fingerprint_version=1 WHERE operation_id=?", (op,))

    restarted = serve_codex(lab)
    for args in ({}, {"nested_delegation": "allow"}):
        replay = restarted.dispatch("codex", **args)
        assert replay["replayed"] is True and replay["operation_id"] == op
    refused(restarted.dispatch("codex", nested_delegation="deny"), "request_key_conflict")
    assert restarted.close() == 0


def test_followup_after_restart_keeps_denied_mcp_disabled(lab):
    register(lab.env["CODEX_HOME"], "agent_chancery")
    check = config_read(lab.workspace, False)
    lab.peers.plan("codex", [
        *initialize_steps(), *check, *thread_steps(lab.workspace), *turn_steps(), *finish_turn(lab),
    ])
    lab.peers.plan("codex", [
        *initialize_steps(), *config_read(lab.workspace, False, name="renamed"), *resume_steps(lab.workspace),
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
    assert starts == [["app-server", "--listen", "stdio://", *options] for options in (
        OVERRIDE, ["-c", "mcp_servers.renamed.enabled=false"],
    )]


@pytest.mark.parametrize("read_only", [False, True], ids=["cold-followup", "recovery-observer"])
@pytest.mark.parametrize("registered", [False, True], ids=["deleted-registration", "renamed-registration"])
def test_controller_reopens_persisted_deny(tmp_path, monkeypatch, read_only, registered):
    root = tmp_path / "state"
    with closing(State(root)) as state, state.write() as db:
        add_operation(db, {"provider": "codex", "task_id": "task", "operation_id": "original",
                           "request_key": "one", "prompt_action_id": "original-prompt"}, version=1)
        db.execute("""UPDATE codex_task SET owner_id='saved-owner', workspace=?,
                      startup_json='{"nested_delegation":"deny"}' WHERE task_id='task'""", (str(tmp_path),))
    with closing(State(root)) as state:
        if registered:
            register(tmp_path, "renamed")
        service = SimpleNamespace(state=state, settings={"codex_home": str(tmp_path)},
                                  instance_id="saved-owner", clock=monotonic)
        controller = CodexController(service, "task", None, epoch=1)
        launches = []

        def open_peer(driver, binding, *, thread_id, resume):
            launches.append((driver._server.transport.argv[1:], thread_id, resume))
            controller.session_key = thread_id

        monkeypatch.setattr(CodexDriver, "open", open_peer)
        controller._open_driver(controller._binding("followup"), THREAD_ID, read_only=read_only)
        flags = ["-c", "mcp_servers.renamed.enabled=false"] if registered else []
        assert launches == [(["app-server", "--listen", "stdio://", *flags], THREAD_ID, not read_only)]
        controller.driver.shutdown()


@pytest.mark.parametrize(("server", "enabled"), [(None, False), ("agent_chancery", False), ("agent_chancery", None),
                                                   ("renamed", False), ("renamed", True), ("managed_alias", True)])
def test_deny_requires_effective_config_before_thread_or_prompt(lab, server, enabled):
    if server == "renamed":
        register(lab.env["CODEX_HOME"], server)
    steps = thread_steps(lab.workspace) if enabled is False else []
    check = config_read(lab.workspace, enabled)
    servers = check[1]["send"]["result"]["config"]["mcp_servers"]
    servers.pop("agent_chancery")
    if server is not None:
        servers[server] = {"enabled": enabled, "command": "chancery", "args": ["serve"]}
    lab.peers.plan("codex", [*initialize_steps(), *check, *steps])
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
        if enabled is False:
            driver.open(binding)
            assert driver.writable
        else:
            with pytest.raises(CodexError) as exc:
                driver.open(binding)
            assert exc.value.code == "nested_delegation_not_applied"
            assert exc.value.write_status == "not_written"
    finally:
        driver.shutdown()
    expected = ["initialize", "initialized", "config/read"]
    if enabled is False:
        expected.append("thread/start")
    assert [entry["method"] for entry in lab.peers.received("codex")] == expected
    [frame] = [entry["frame"] for entry in journal if entry["method"] == "config/read" and entry["direction"] == "in"]
    assert frame["payloadOmitted"] is True
    assert frame.get("agent_chancery_enabled") is enabled
    assert "fixture-config-secret" not in json.dumps(frame)
