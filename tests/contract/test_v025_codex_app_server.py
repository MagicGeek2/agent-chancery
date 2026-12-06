"""Use the selected Codex app-server through the public setup and MCP entries."""

import json
import os
import shlex
import sys

import pytest

from conftest import TESTS
from chancery.native.env import CALLEE_SUBPROCESS
from tests.contract.mcp_cases import accepted, db_read, details, settled
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v025_inventory import entry, inventory, programs
from tests.contract.test_v025_setup import report, setup
from tests.contract.v024_cases import connect, dispatch_args, plan_acp
from tests.contract.v024_codex_cases import (
    SECOND_TURN, active_turn, begin_codex, clean_codex_ledgers, codex_answer, codex_head, final_item, final_turn, native_calls,
)
from tests.contract.v024_faults import NativeTrace
from tests.contract.v025_cases import cli_json
from tests.peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, history_steps, initialize_steps, resume_steps, terminal_turn, thread_steps, turn_steps,
)


CLI_ARGS = ["app-server", "--listen", "stdio://"]
STANDALONE_ARGS = ["--listen", "stdio://", "--session-source", "exec"]
STANDALONE_VERSION = "0.172.1"


def install_peer(directory, *, version=STANDALONE_VERSION, reject_launch=False, version_log=None, slow_version=False):
    directory.mkdir(parents=True, exist_ok=True)
    binary = directory / "codex-app-server"
    code = (
        "import sys\n"
        f"sys.path.insert(0, {str(TESTS / 'peers')!r})\n"
        "from peer import main\n"
        f"raise SystemExit(main('codex', server_args={STANDALONE_ARGS!r}))\n"
    )
    peer = shlex.join((sys.executable, "-S", "-c", code))
    log_version = f"  printf 'version\\n' >> {shlex.quote(str(version_log))}\n" if version_log else ""
    delay = "  exec /bin/sleep 3\n" if slow_version else ""
    launch = ("printf '%s\\n' 'unknown option --session-source' >&2\nexit 2\n"
              if reject_launch else f'exec {peer} "$@"\n')
    binary.write_text(
        "#!/bin/sh\n"
        'if [ "$#" -eq 1 ] && [ "$1" = --version ]; then\n'
        f"{log_version}{delay}"
        f"  printf '%s\\n' 'codex-app-server {version}'\n"
        "  exit 0\n"
        "fi\n"
        f"{launch}",
        encoding="utf-8",
    )
    binary.chmod(0o700)
    return binary


def assert_launch_status(status, binary, *, setup_report=False, version=STANDALONE_VERSION):
    if binary is None:
        assert status["mode"] == "cli"
        if setup_report:
            assert "会出现在 App 默认侧栏" in status["message"]
            assert "安装 codex-app-server" in status["message"]
        else:
            assert "will appear in the Codex App sidebar" in status["message"]
            assert "Install codex-app-server" in status["message"]
    else:
        assert status == {"mode": "standalone", "path": str(binary),
                          "version": f"codex-app-server {version}" if version else None, "session_source": "exec"}


def handshake(version=STANDALONE_VERSION):
    steps = initialize_steps()
    steps[1]["send"]["result"]["userAgent"] = f"agent-chancery/{version} (offline; unix)"
    return steps


def success(lab, *, source="exec", version=STANDALONE_VERSION):
    return [*handshake(version), *thread_steps(lab.workspace, source=source), *turn_steps(), *final_turn(lab)]


def cli_program():
    return {"mode": "cli", "path": str(TESTS / "peers" / "codex"), "version": "0.171.0"}


def assert_launch_argv(lab, argv, *, connection=1):
    [start] = [event for event in lab.peers.events("codex", connection=connection) if event["event"] == "start"]
    assert start["argv"] == argv
    assert start["cwd"] == str(lab.workspace)


@pytest.mark.parametrize(("standalone", "source"), [
    (False, "vscode"), (True, "exec"), (True, "vscode"), (True, None),
], ids=["cli-fallback", "standalone-exec", "standalone-vscode", "standalone-missing-source"])
def test_codex_app_server_launch_and_creation_source(lab, standalone, source):
    # The standard installation works even when the host has a restricted PATH.
    binary = install_peer(lab.home / ".local" / "bin") if standalone else None
    handshake = initialize_steps()
    creation = thread_steps(lab.workspace, source=source)
    if standalone:
        handshake[1]["send"]["result"]["userAgent"] = f"agent-chancery/{STANDALONE_VERSION} (offline; unix)"
        # Only the request's reply can establish the source of the new thread.
        creation[-1]["send"]["params"]["thread"]["source"] = "exec"
    if source is None:
        creation[1]["send"]["result"]["thread"].pop("source")
    lab.peers.plan("codex", [
        *handshake, *creation, *turn_steps(), *final_turn(lab, usage=("usage-first", "usage-first-final")),
    ])
    mcp = connect(lab, codex=True, env={"CHANCERY_PEER_WITNESS_CODEX_HOME": "1"})
    info = mcp.call("info")["providers"]["codex"]
    assert info["binary"] == str(TESTS / "peers" / "codex")
    assert info["version"] == "codex-cli 0.171.0"
    assert_launch_status(info["app_server"], binary)
    assert mcp.call("info", section="installation", provider="codex")["providers"]["codex"] == info

    receipt, _ = begin_codex(mcp, lab)
    head = codex_answer(mcp, receipt)
    task = receipt["task_id"]
    resource = details(mcp, task, "resource")
    assert resource["native_thread_source"] == source
    expected_warning = standalone and source != "exec"
    for reply in (head, mcp.call("status", task_id=task), mcp.call("result", task_id=task)):
        if expected_warning:
            warning = reply["sidebar_warning"]
            assert warning["code"] == "codex_thread_source_unexpected"
            assert warning["expected_source"] == "exec" and warning["observed_source"] == source
            assert "may appear in the App sidebar" in warning["message"]
        else:
            assert "sidebar_warning" not in reply
    if standalone:
        assert resource["codex_app_server"] == {"path": str(binary), "version": STANDALONE_VERSION}
    [usage] = details(mcp, task, "usage", turn_id=head["turn_id"])["turns"]
    assert (usage["settlement"], usage["total_tokens"]) == ("settled", 41_627)
    assert_launch_argv(lab, STANDALONE_ARGS if standalone else CLI_ARGS)
    [native_home] = [row["home"] for row in lab.peers.events("codex") if row["event"] == "codex_home"]
    assert native_home == lab.env["CODEX_HOME"]
    assert mcp.close() == 0
    clean_codex_ledgers(lab, connections=(1,))


def test_marked_callee_accepts_cross_family_dispatch_without_a_desktop_worker(lab):
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace), *turn_steps(), *final_turn(lab),
    ])
    primary = connect(lab, codex=True)
    original, _ = begin_codex(primary, lab)
    codex_answer(primary, original)
    assert db_read(lab, "SELECT thread_id FROM codex_callee_thread") == [(THREAD_ID,)]

    guard = _child_patch(lab, """
from chancery.hosts.codex import Codex

def unexpectedly_started(*args, **kwargs):
    raise AssertionError("The delegated child must not construct the Desktop worker")

Codex.__init__ = unexpectedly_started
""")
    marked = connect(lab, "--codex-desktop-notify", family="codex", env={**guard, CALLEE_SUBPROCESS: "1"})
    desktop = marked.call("info")["notifications"]["codex_desktop"]
    assert desktop["configured"] and not desktop["enabled"] and desktop["reason"] == "callee_subprocess"
    plan_acp(lab, "kimi", "delegated Codex requests Kimi")
    nested = accepted(marked.call("dispatch", **dispatch_args(lab, "kimi", "nested",
                                                             "delegated Codex requests Kimi"),
                                  meta={"threadId": THREAD_ID}), "kimi")
    assert nested["notification"]["mode"] == "wait_only"
    assert settled(marked, nested["task_id"])["prompt_terminal"]
    assert marked.close() == 0

    desktop_host = connect(lab, "--codex-desktop-notify", family="codex")
    desktop = desktop_host.call("info")["notifications"]["codex_desktop"]
    assert desktop["configured"] and desktop["enabled"]
    assert desktop_host.close() == 0
    assert primary.close() == 0


@pytest.mark.parametrize("standalone", [False, True], ids=["cli-fallback", "standalone-on-path"])
def test_setup_reports_the_app_server_for_the_project(lab, programs, standalone):
    binary = install_peer(lab.directory / "app-server-bin") if standalone else None
    env = programs.env.copy()
    if binary:
        env["PATH"] = os.pathsep.join((str(binary.parent), env["PATH"]))
    args = ("--cc-switch", "no", "--skip-user-hook-scan")
    dry = setup(lab, programs, *args, "--dry-run", env=env)
    assert dry.returncode == 0, dry.stderr or dry.stdout
    assert_launch_status(report(dry)["codex_app_server"], binary, setup_report=True)
    applied = setup(lab, programs, *args, env=env)
    assert applied.returncode == 0, applied.stderr or applied.stdout
    applied_report = report(applied)
    assert applied_report["checks"]["local_self_check"]["status"] == "passed"
    assert_launch_status(applied_report["codex_app_server"], binary, setup_report=True)
    assert any(row["program"] == "codex" and row["argv"] == ["login", "status"] for row in programs.calls())


@pytest.mark.parametrize(("original_standalone", "source"), [
    (False, "vscode"), (True, "vscode"), (True, "exec"),
], ids=["existing-cli-thread", "existing-thread-with-warning", "existing-exec-thread"])
def test_codex_restart_resumes_the_original_thread_using_standalone(lab, original_standalone, source):
    bin_dir = lab.home / ".local" / "bin"
    first_binary = install_peer(bin_dir) if original_standalone else None
    lab.peers.plan("codex", [
        *handshake(STANDALONE_VERSION if first_binary else "0.171.0"),
        *thread_steps(lab.workspace, source=source), *turn_steps(), *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    first, _ = begin_codex(mcp, lab)
    original = codex_answer(mcp, first)
    warning = original.get("sidebar_warning")
    assert bool(warning) == (original_standalone and source != "exec")
    task = first["task_id"]
    assert mcp.close() == 0

    second_version = "0.173.0"
    second_binary = install_peer(lab.directory / "second-app-server", version=second_version)
    second_env = {"PATH": os.pathsep.join((str(second_binary.parent), lab.env["PATH"]))}
    resume = resume_steps(lab.workspace, optional=True)
    readback = resume[0]["respond_to"]["send"]["result"]["thread"]
    observed = "exec" if source == "vscode" else None
    if observed is None:
        readback.pop("source")
    else:
        readback["source"] = observed
    lab.peers.plan("codex", [
        *handshake(second_version), *resume, *turn_steps(turn_id=SECOND_TURN),
        *final_turn(lab, turn_id=SECOND_TURN, prior_turns=([terminal_turn()],)),
    ], connection=2)
    reopened = connect(lab, codex=True, env=second_env)
    assert_launch_status(reopened.call("info", provider="codex")["providers"]["codex"]["app_server"],
                         second_binary, version=second_version)
    old_answer = reopened.call("result", task_id=task, turn_id=original["turn_id"])
    assert old_answer["final"] and old_answer.get("sidebar_warning") == warning
    second = accepted(reopened.call("followup", task_id=task, request_key="after-restart", instruction="second turn"), "codex")
    followup = codex_answer(reopened, second, turn_id=SECOND_TURN)
    assert followup.get("sidebar_warning") == warning
    resource = details(reopened, task, "resource")
    assert resource["native_thread_source"] == source
    assert resource["latest_thread_observation"]["source"] == observed
    assert resource["latest_thread_observation"]["method"] == "thread/resume"
    original_program = ({"mode": "standalone", "path": str(first_binary), "version": STANDALONE_VERSION}
                        if first_binary else cli_program())
    current_program = {"mode": "standalone", "path": str(second_binary), "version": second_version}
    assert resource["thread_creation_program"] == original_program
    first_connection, second_connection = resource["connection_programs"]
    assert [row["program"] for row in (first_connection, second_connection)] == [original_program, current_program]
    assert first_connection["connection_id"] != second_connection["connection_id"]
    assert second_connection["connection_id"] == resource["latest_thread_observation"]["connection_id"]
    assert details(reopened, task, "turns", turn_id=followup["turn_id"])["turns"][0]["native_binding"]["program"] == current_program
    [request] = native_calls(lab, "thread/resume", connection=2)
    assert request["params"]["threadId"] == THREAD_ID
    assert not native_calls(lab, "thread/start", connection=2)
    assert_launch_argv(lab, STANDALONE_ARGS, connection=2)
    assert reopened.close() == 0
    clean_codex_ledgers(lab, connections=(1, 2))


def test_app_server_is_rediscovered_after_the_preferred_program_disappears(lab):
    preferred = install_peer(lab.directory / "preferred")
    standard = install_peer(lab.home / ".local" / "bin")
    env = {"PATH": os.pathsep.join((str(preferred.parent), lab.env["PATH"]))}
    mcp = connect(lab, codex=True, env=env)
    assert_launch_status(mcp.call("info")["providers"]["codex"]["app_server"], preferred)
    preferred.unlink()
    lab.peers.plan("codex", success(lab))
    receipt, _ = begin_codex(mcp, lab)
    codex_answer(mcp, receipt)
    resource = details(mcp, receipt["task_id"], "resource")
    assert resource["thread_creation_program"]["path"] == str(standard)
    assert_launch_argv(lab, STANDALONE_ARGS)
    for section in ({}, {"section": "installation"}):
        assert_launch_status(mcp.call("info", **section)["providers"]["codex"]["app_server"], standard)
    assert mcp.close() == 0


@pytest.mark.parametrize("only_in", ["terminal", "project"])
@pytest.mark.parametrize("client", ["claude", "codex"])
def test_setup_previews_the_project_environment_it_will_preserve(lab, programs, only_in, client):
    import tomlkit

    options = ("--cc-switch", "no", "--skip-user-hook-scan")
    first = setup(lab, programs, *options, client=client)
    assert first.returncode == 0, first.stdout
    isolated = lab.directory / "manual-bin"
    isolated.mkdir()
    binary = install_peer(lab.directory / "separate-app-server")
    custom_path = os.pathsep.join((str(isolated), programs.env["PATH"]))
    terminal = programs.env.copy()
    if only_in == "terminal":
        terminal["PATH"] = os.pathsep.join((str(binary.parent), terminal["PATH"]))
    else:
        custom_path = os.pathsep.join((str(binary.parent), custom_path))

    if client == "claude":
        config, section, parse, dump = lab.workspace / ".mcp.json", "mcpServers", json.loads, json.dumps
    else:
        config, section, parse, dump = lab.workspace / ".codex/config.toml", "mcp_servers", tomlkit.parse, tomlkit.dumps
    document = parse(config.read_text())
    document[section]["agent_chancery"]["env"]["PATH"] = custom_path
    config.write_text(dump(document))

    for stage in (("--dry-run",), ()):
        run = setup(lab, programs, *options, *stage, client=client, env=terminal)
        assert run.returncode == 0, run.stdout
        assert_launch_status(report(run)["codex_app_server"], binary if only_in == "project" else None, setup_report=True)
        assert parse(config.read_text())[section]["agent_chancery"]["env"]["PATH"] == custom_path


@pytest.mark.parametrize("error", ["unknown-option", "missing-interpreter"])
def test_pre_thread_startup_failure_falls_back_and_keeps_one_dispatch(lab, error):
    binary = install_peer(lab.home / ".local" / "bin", reject_launch=True)
    if error == "missing-interpreter":
        binary.write_text(f"#!{lab.directory / 'absent-interpreter'}\n")
    lab.peers.plan("codex", success(lab, source="vscode", version="0.171.0"))
    mcp = connect(lab, codex=True)
    selection = mcp.call("info")["providers"]["codex"]["app_server"]
    assert_launch_status(selection, binary, version=None if error == "missing-interpreter" else STANDALONE_VERSION)
    receipt, args = begin_codex(mcp, lab)
    head = codex_answer(mcp, receipt)
    warning = head["sidebar_warning"]
    assert warning["code"] == "codex_app_server_fallback"
    if error == "missing-interpreter":
        assert warning["reason"] == "native_process_start_failed"
    else:
        assert warning["reason"] in {"native_connection_lost", "native_write_failed"}
    assert "may appear in the App sidebar" in warning["message"]
    assert mcp.call("result", task_id=receipt["task_id"])["sidebar_warning"] == warning
    replay = mcp.call("dispatch", **args)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    resource = details(mcp, receipt["task_id"], "resource")
    failed, used = resource["connection_programs"]
    assert failed["program"] == {"mode": "standalone", "path": str(binary), "version": None}
    assert used["program"] == resource["thread_creation_program"] == cli_program()
    assert (failed["state"], used["state"]) == ("startup_unconfirmed", "initialized")
    assert failed["connection_id"] != used["connection_id"]
    assert_launch_argv(lab, CLI_ARGS)
    assert len(native_calls(lab, "thread/start")) == len(native_calls(lab, "turn/start")) == 1
    assert mcp.close() == 0


def test_pre_thread_startup_failure_falls_back_to_resume_the_same_thread(lab):
    lab.peers.plan("codex", success(lab, source="vscode", version="0.171.0"))
    first = connect(lab, codex=True)
    receipt, _ = begin_codex(first, lab)
    original = codex_answer(first, receipt)
    task = original["task_id"]
    assert first.close() == 0
    install_peer(lab.home / ".local" / "bin", reject_launch=True)
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, optional=True), *turn_steps(turn_id=SECOND_TURN),
        *final_turn(lab, turn_id=SECOND_TURN, prior_turns=([terminal_turn()],)),
    ], connection=2)
    reopened = connect(lab, codex=True)
    assert reopened.call("result", task_id=task, turn_id=original["turn_id"])["text"] == FINAL_TEXT
    receipt = accepted(reopened.call("followup", task_id=task, request_key="cold-retry", instruction="second turn"), "codex")
    followup = codex_answer(reopened, receipt, turn_id=SECOND_TURN)
    assert followup["sidebar_warning"]["code"] == "codex_app_server_fallback"
    assert "sidebar_warning" not in reopened.call("result", task_id=task, turn_id=original["turn_id"])
    [resume] = native_calls(lab, "thread/resume", connection=2)
    assert resume["params"]["threadId"] == THREAD_ID
    assert not native_calls(lab, "thread/start", connection=2)
    assert_launch_argv(lab, CLI_ARGS, connection=2)
    assert reopened.close() == 0


def test_pre_thread_startup_failure_falls_back_to_read_the_same_thread(lab):
    installed = lab.home / ".local" / "bin"
    install_peer(installed)
    lab.peers.plan("codex", [
        *handshake(), *thread_steps(lab.workspace, source="exec"), *turn_steps(),
    ])
    first = connect(lab, codex=True)
    receipt, _ = begin_codex(first, lab)
    original = active_turn(first, receipt)
    assert first.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")
    install_peer(installed, reject_launch=True)
    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item()]]}, other_process=True),
    ], connection=2)
    reopened = connect(lab, codex=True)
    result = codex_answer(reopened, receipt)
    assert result["turn_id"] == original["turn_id"]
    assert result["sidebar_warning"]["code"] == "codex_app_server_fallback"
    resource = details(reopened, result["task_id"], "resource")
    assert resource["native_thread_source"] == "exec"
    assert resource["latest_thread_observation"]["source"] == "vscode"
    assert resource["latest_thread_observation"]["method"] == "thread/read"
    [read] = native_calls(lab, "thread/read", connection=2)
    assert read["params"]["threadId"] == THREAD_ID
    assert not native_calls(lab, "turn/start", connection=2)
    assert_launch_argv(lab, CLI_ARGS, connection=2)
    assert reopened.close() == 0


@pytest.mark.parametrize("write", ["zero", "partial", "written"])
def test_fallback_stops_at_the_first_thread_request_write(lab, write):
    install_peer(lab.home / ".local" / "bin")
    plan = None if write == "written" else {
        "provider": "codex-app-server", "match": {"method": "thread/start"},
        "mode": write, "prefix_bytes": 17 if write == "partial" else 0,
    }
    trace = NativeTrace(lab, write=plan)
    steps = handshake()
    if write == "written":
        steps += [{"recv": {"method": "thread/start"}}, {"exit": 17, "fault": "lost-thread-start-reply"}]
    if write == "partial":
        steps += [{"gate": "close-partial-thread"}, {"exit": 17}]
    lab.peers.plan("codex", steps)
    if write == "zero":
        lab.peers.plan("codex", success(lab, source="vscode", version="0.171.0"), connection=2)
    mcp = connect(lab, codex=True, env=trace.env)
    receipt, args = begin_codex(mcp, lab)
    if plan:
        assert trace.wait("before-write")["frame"]["method"] == "thread/start"
        trace.release("before-write")
        assert trace.wait("write-fault")["written"] == plan["prefix_bytes"]
    if write == "partial":
        lab.peers.wait_gate("codex", "close-partial-thread")
        lab.peers.release("codex", "close-partial-thread")
    if write == "zero":
        done = codex_answer(mcp, receipt)
        assert done["sidebar_warning"]["reason"] == "native_write_failed"
        assert not native_calls(lab, "thread/start")
        assert_launch_argv(lab, CLI_ARGS, connection=2)
        assert len(native_calls(lab, "thread/start", connection=2)) == 1
    else:
        done = codex_head(mcp, receipt, lambda head: head.get("state") == "failed")
        assert done["write_status"] == "not_written" and "sidebar_warning" not in done
        assert len(native_calls(lab, "thread/start")) == (1 if write == "written" else 0)
        assert not any(event["provider"] == "codex" and not event["version_probe"]
                       for event in trace.events("process-attempt"))
        assert not native_calls(lab, "thread/start", connection=2)
    replay = mcp.call("dispatch", **args)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    assert mcp.close() == 0


def test_codex_success_belongs_to_the_actual_app_server_program(lab, programs):
    binary = install_peer(lab.home / ".local" / "bin")
    programs.probe(lab, "--cc-switch", "no")
    lab.peers.plan("codex", success(lab))
    mcp = programs.service(lab, overrides={"CHANCERY_V025_CODEX_REJECT_APP_SERVER": "1"})
    receipt, _ = begin_codex(mcp, lab)
    complete = codex_answer(mcp, receipt)
    [turn] = details(mcp, receipt["task_id"], "turns", turn_id=complete["turn_id"])["turns"]
    assert turn["native_binding"]["agent_route"]["path"] == str(binary)
    codex = entry(inventory(mcp), "codex")
    assert codex["last_success_at"]["value"] == "unknown"
    assert codex["app_server"]["last_success_at"]["value"] == turn["terminal_at"]
    binary.unlink()
    failed, _ = begin_codex(mcp, lab, key="broken-cli")
    codex_head(mcp, failed, lambda head: head.get("state") == "failed")
    assert entry(inventory(mcp), "codex")["last_success_at"]["value"] == "unknown"
    assert any(row["program"] == "codex" and row["argv"] == CLI_ARGS for row in programs.calls())
    report = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    paths = {row["path"]: row["last_success_at"]["value"] for row in entry(report, "codex")["programs"]}
    assert paths[str(binary)] == turn["terminal_at"] and paths[str(programs.paths["codex"])] == "unknown"
    assert mcp.close() == 0


def test_app_server_version_observations_reuse_path_and_file_identity(lab):
    log = lab.directory / "version-invocations"
    installed = lab.home / ".local" / "bin"
    binary = install_peer(installed, version_log=log, slow_version=True)
    mcp = connect(lab, codex=True)
    for section in ({}, {"section": "installation"}, {}):
        status = mcp.call("info", provider="codex", **section)["providers"]["codex"]["app_server"]
        assert_launch_status(status, binary, version=None)
        mcp.call("info", section="agents")
    assert log.read_text().splitlines() == ["version"]
    binary.unlink()
    assert_launch_status(mcp.call("info")["providers"]["codex"]["app_server"], None)
    binary = install_peer(installed, version="0.173.0", version_log=log)
    assert_launch_status(mcp.call("info")["providers"]["codex"]["app_server"], binary, version="0.173.0")
    assert mcp.close() == 0
    reopened = connect(lab, codex=True)
    assert_launch_status(reopened.call("info")["providers"]["codex"]["app_server"], binary, version="0.173.0")
    assert log.read_text().splitlines() == ["version", "version"]
    assert reopened.close() == 0
