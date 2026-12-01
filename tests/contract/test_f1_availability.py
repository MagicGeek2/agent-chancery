"""Keep the MCP candidate decision and admission on the same startup observation."""

import json
from pathlib import Path
import sys

import pytest

from chancery.api.schema import INSTRUCTIONS
from mcp_cases import accepted, db_read, pages, refused, retired, settled
from peers.codex_frames import THREAD_ID, plan_codex_resume, terminal_turn, turn_steps
from v024_cases import CLIENTS, finish_initialize, plan_acp
from v024_codex_cases import SECOND_TURN, begin_codex, codex_answer, final_turn, opening


@pytest.fixture
def kimi_program(lab):
    peer = Path(__file__).resolve().parents[1] / "peers" / "kimi"
    program = lab.directory / "kimi-version-fixture"
    program.write_text(f"#!{sys.executable}\n" + """
import os
import signal
import sys

if sys.argv[1:] == ["--version"]:
    mode = os.environ["CHANCERY_F1_VERSION_MODE"]
    if mode == "timeout":
        signal.pause()
    if mode == "exit":
        raise SystemExit(17)
    print("unrecognized version output" if mode == "malformed" else "kimi 1.2.3")
else:
    peer = os.environ["CHANCERY_F1_KIMI_PEER"]
    os.execv(peer, [peer, *sys.argv[1:]])
""", encoding="utf-8")
    program.chmod(0o700)
    return program, {"CHANCERY_F1_KIMI_PEER": str(peer), "CHANCERY_F1_VERSION_MODE": "ok"}


def kimi_entry(report):
    return next(row for row in report["entries"] if row["family"] == "kimi")


def start_service(lab, program, *, env=None):
    mcp = lab.serve("--caller-family", "codex", "--kimi-binary", program, env=env, ready=False)
    # The generated host configuration allows 15 seconds for the service handshake.
    finish_initialize(mcp, mcp.request("initialize", CLIENTS["codex"], timeout=15))
    return mcp


@pytest.mark.parametrize(("startup", "reason"), [
    ("ok", None), ("timeout", None), ("exit", None), ("malformed", None), ("missing", "program_missing"),
])
def test_info_candidates_and_admission_use_the_connection_observation(lab, kimi_program, startup, reason):
    program, env = kimi_program
    cli = lab.cli("agents", "probe", "--state-dir", lab.root, "--kimi-binary", program, env=env)
    assert cli.returncode == 0, cli.stderr
    previous, = kimi_entry(json.loads(cli.stdout))["programs"]
    assert previous["probe"] == "ok"

    if startup == "missing":
        program.unlink()
    mcp = start_service(lab, program, env=env | {"CHANCERY_F1_VERSION_MODE": startup})
    if startup == "timeout":
        # A second connection with a different service environment must not
        # change the full terminal observation used by the first connection.
        other = start_service(lab, program, env=env | {"CHANCERY_F1_VERSION_MODE": "exit"})
        other_entry = kimi_entry(other.call("info", section="agents"))
        assert other_entry["dispatchable"] and other_entry["programs"][0]["probe"] == "version_failed"

    candidate = next((row for row in mcp.call("info")["candidates"] if row["family"] == "kimi"), None)
    entry = kimi_entry(mcp.call("info", section="agents"))
    assert (candidate is not None) == entry["dispatchable"] == (reason is None)
    if startup in {"exit", "malformed"}:
        result, = entry["programs"]
        assert result["version"] is None and result["probe"] == "version_failed"
    if startup == "timeout":
        assert candidate["startup_probe_timed_out"] is True
        assert any(
            line.startswith("Kimi Code（kimi）") and "启动探测超时" in line
            for line in mcp.greeting["instructions"].splitlines()
        )
        result, = entry["programs"]
        assert result["startup_probe_timed_out"] and result["stale"]
        for key in ("probe", "version", "observed_at", "source"):
            assert result[key] == previous[key]
    if reason is None:
        plan_acp(lab, "kimi", "offline prompt")
        task = accepted(mcp.dispatch("kimi"), "kimi")
        settled(mcp, task["task_id"])
    else:
        error = mcp.dispatch("kimi")
        refused(error, "provider_unavailable")
        assert reason == entry["reason"] == error["reason"]
        assert not mcp.call("tasks")["tasks"]
        assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='first'")
        assert not lab.peers.events("kimi")


def test_service_without_inventory_keeps_the_legacy_greeting_but_refuses_a_known_missing_program(lab):
    mcp = start_service(lab, lab.directory / "missing-kimi")
    assert mcp.greeting["instructions"] == INSTRUCTIONS
    assert not mcp.call("info", section="agents")["inventory_present"]
    assert not mcp.call("info")["candidates"]
    error = mcp.dispatch("kimi")
    refused(error, "provider_unavailable")
    assert error["reason"] == "program_missing"
    assert not mcp.call("tasks")["tasks"]
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='first'")
    assert not lab.peers.events("kimi")


@pytest.mark.parametrize("defect", ("missing-interpreter", "invalid-executable"))
def test_os_launch_failure_refuses_admission_before_the_request_key(lab, kimi_program, defect):
    program, env = kimi_program
    if defect == "missing-interpreter":
        program.write_text(f"#!{lab.directory / 'absent-interpreter'}\n")
    else:
        program.write_bytes(b"\x7funsupported executable format\n")
    result = lab.cli("agents", "probe", "--state-dir", lab.root, "--kimi-binary", program, env=env)
    assert result.returncode == 0, result.stderr
    assert kimi_entry(json.loads(result.stdout))["reason"] == "not_executable"
    mcp = start_service(lab, program, env=env)
    assert kimi_entry(mcp.call("info", section="agents"))["reason"] == "not_executable"
    assert all(row["family"] != "kimi" for row in mcp.call("info")["candidates"])
    error = mcp.dispatch("kimi")
    refused(error, "provider_unavailable")
    assert error["reason"] == "not_executable"
    assert not mcp.call("tasks")["tasks"]
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='first'")


def test_confirmed_launch_supersedes_old_path_failure_even_when_version_times_out(lab, kimi_program):
    program, env = kimi_program
    program.chmod(0o600)
    result = lab.cli("agents", "probe", "--state-dir", lab.root, "--kimi-binary", program, env=env)
    assert result.returncode == 0 and kimi_entry(json.loads(result.stdout))["reason"] == "not_executable"
    program.chmod(0o700)
    mcp = start_service(lab, program, env=env | {"CHANCERY_F1_VERSION_MODE": "timeout"})
    entry = kimi_entry(mcp.call("info", section="agents"))
    assert entry["dispatchable"] and entry["programs"][0]["startup_probe_timed_out"]
    plan_acp(lab, "kimi", "offline prompt")
    assert settled(mcp, accepted(mcp.dispatch("kimi"), "kimi")["task_id"])["state"] == "completed"


def test_startup_version_timeout_without_a_full_observation_can_dispatch(lab, kimi_program):
    program, env = kimi_program
    cli = lab.cli("agents", "probe", "--state-dir", lab.root, "--kimi-binary", lab.directory / "other-kimi")
    assert cli.returncode == 0, cli.stderr
    # Start one connection that gets a version, but has no full probe for this path.
    start_service(lab, program, env=env)
    mcp = start_service(lab, program, env=env | {"CHANCERY_F1_VERSION_MODE": "timeout"})
    assert any(row["family"] == "kimi" for row in mcp.call("info")["candidates"])
    entry = kimi_entry(mcp.call("info", section="agents"))
    assert entry["dispatchable"]
    assert "启动探测超时" in mcp.greeting["instructions"]
    result, = entry["programs"]
    assert result["probe"] == "timeout" and result["startup_probe_timed_out"]
    plan_acp(lab, "kimi", "offline prompt")
    task = accepted(mcp.dispatch("kimi"), "kimi")
    settled(mcp, task["task_id"])


def test_first_full_version_timeout_is_reported_and_refresh_updates_the_same_connection(lab, kimi_program):
    program, env = kimi_program
    timed_out = env | {"CHANCERY_F1_VERSION_MODE": "timeout"}
    probe_args = ("agents", "probe", "--state-dir", lab.root, "--kimi-binary", program)
    first = lab.cli(*probe_args, env=timed_out, timeout=28)
    assert first.returncode == 0, first.stderr
    assert json.loads(first.stdout)["probe_timeouts"] == ["kimi"]
    local = lab.cli("agents", "list", "--state-dir", lab.root, "--json")
    text = lab.cli("agents", "list", "--state-dir", lab.root)
    assert local.returncode == text.returncode == 0
    assert "unknown version (version probe timed out)" in text.stdout

    mcp = start_service(lab, program, env=timed_out)
    greeting = mcp.greeting["instructions"]
    assert json.loads(local.stdout)["scope"] == "inventory_only"
    for view in (json.loads(local.stdout), mcp.call("info", section="agents")):
        item = kimi_entry(view)
        if view.get("scope") == "inventory_only":
            assert "dispatchable" not in item
        else:
            assert item["dispatchable"]
        version, = item["programs"]
        assert version["probe"] == "timeout" and version["observed_at"] is None
        assert version["stale"] and version["version_probe_timed_out"] and not version["expired"]
    [before] = [row for row in mcp.call("info")["candidates"] if row["family"] == "kimi"]
    assert before["startup_probe_timed_out"] and before["version_probe_timed_out"]

    refresh = lab.cli(*probe_args, env=env)
    assert refresh.returncode == 0, refresh.stderr
    probe = json.loads(refresh.stdout)
    assert probe["scope"] == "inventory_only" and "dispatchable" not in kimi_entry(probe)
    assert kimi_entry(probe)["programs"][0]["probe"] == "ok"
    assert kimi_entry(mcp.call("info", section="agents"))["dispatchable"]
    [candidate] = [row for row in mcp.call("info")["candidates"] if row["family"] == "kimi"]
    assert candidate["startup_probe_timed_out"] and not candidate.get("version_probe_timed_out")
    assert mcp.request("initialize", CLIENTS["codex"])["result"]["instructions"] == greeting
    plan_acp(lab, "kimi", "offline prompt")
    task = accepted(mcp.dispatch("kimi", key="after-refresh"), "kimi")
    settled(mcp, task["task_id"])


@pytest.mark.parametrize("mode", ("timeout", "exit", "malformed"))
@pytest.mark.parametrize("with_inventory", (False, True), ids=("no-inventory", "inventory"))
def test_installation_recovers_the_original_connection(lab, kimi_program, mode, with_inventory):
    program, env = kimi_program
    if with_inventory:
        report = lab.cli("agents", "probe", "--state-dir", lab.root, "--kimi-binary", program, env=env)
        assert report.returncode == 0, report.stderr
    installed = program.rename(program.with_suffix(".installed"))
    mcp = start_service(lab, program, env=env | {"CHANCERY_F1_VERSION_MODE": mode})

    error = mcp.dispatch("kimi")
    refused(error, "provider_unavailable")
    assert error["reason"] == "program_missing"
    assert not mcp.call("tasks")["tasks"]
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='first'")
    assert not lab.peers.events("kimi")

    installed.rename(program)
    assert mcp.call("info")["providers"]["kimi"]["installed"]
    plan_acp(lab, "kimi", "offline prompt")
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    assert settled(mcp, receipt["task_id"])["state"] == "completed"
    replay = mcp.dispatch("kimi")
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    if with_inventory:
        entry = kimi_entry(mcp.call("info", section="agents"))
        assert entry["dispatchable"] and any(row["family"] == "kimi" for row in mcp.call("info")["candidates"])


@pytest.mark.parametrize("change", ("replace-program", "remove-interpreter"))
def test_fresh_dispatch_checks_program_after_successful_startup(lab, kimi_program, change):
    program, env = kimi_program
    interpreter = lab.directory / "fixture-interpreter"
    interpreter.symlink_to(sys.executable)
    program.write_text(program.read_text().replace(f"#!{sys.executable}", f"#!{interpreter}", 1))
    mcp = start_service(lab, program, env=env)
    assert mcp.call("info")["providers"]["kimi"]["version"] == "kimi 1.2.3"
    if change == "replace-program":
        installed = program.rename(program.with_suffix(".installed"))
        program.write_bytes(b"invalid executable format\n")
        program.chmod(0o700)
    else:
        interpreter.unlink()

    error = mcp.dispatch("kimi")
    refused(error, "provider_unavailable")
    assert error["reason"] == "not_executable"
    assert not mcp.call("tasks")["tasks"]
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='first'")
    assert not lab.peers.events("kimi")

    if change == "replace-program":
        installed.replace(program)
    else:
        interpreter.symlink_to(sys.executable)
    plan_acp(lab, "kimi", "offline prompt")
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    assert settled(mcp, receipt["task_id"])["state"] == "completed"


def test_retired_followup_requires_launch_even_on_the_original_service(lab, kimi_program):
    program, env = kimi_program
    report = lab.cli("agents", "probe", "--state-dir", lab.root, "--kimi-binary", program, env=env)
    assert report.returncode == 0, report.stderr
    plan_acp(lab, "kimi", "offline prompt", followup=("second prompt", "second answer"))
    mcp = start_service(lab, program, env=env)
    first = accepted(mcp.dispatch("kimi"), "kimi")
    assert settled(mcp, first["task_id"])["state"] == "completed"
    retired(lab, mcp, first["task_id"])

    installed = program.rename(program.with_suffix(".installed"))
    assert not mcp.call("info")["providers"]["kimi"]["installed"]
    dispatch_replay = mcp.dispatch("kimi")
    assert dispatch_replay["replayed"] and dispatch_replay["operation_id"] == first["operation_id"]
    error = mcp.dispatch("kimi", key="new")
    refused(error, "provider_unavailable")
    assert error["reason"] == "program_missing"
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='new'")

    args = {"task_id": first["task_id"], "request_key": "follow", "instruction": "second prompt"}
    error = mcp.call("followup", **args)
    refused(error, "provider_unavailable")
    assert error["reason"] == "program_missing"
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='follow'")
    assert not lab.peers.events("kimi", connection=2)

    installed.rename(program)
    second = accepted(mcp.call("followup", **args), "kimi")
    head = settled(mcp, first["task_id"])
    _, answer = pages(mcp, "result", task_id=first["task_id"], turn_id=head["turn_id"])
    assert answer == "second answer" and head["operation_id"] == second["operation_id"]
    replay = mcp.call("followup", **args)
    assert replay["replayed"] and replay["operation_id"] == second["operation_id"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert len(lab.peers.received("kimi", connection=2, method="session/load")) == 1
    assert len(lab.peers.received("kimi", connection=2, method="session/prompt")) == 1


def test_cold_followup_checks_launch_before_reserving_the_key(lab, kimi_program):
    program, env = kimi_program
    mcp = start_service(lab, program, env=env)
    session = plan_acp(lab, "kimi", "offline prompt")
    first = accepted(mcp.dispatch("kimi"), "kimi")
    settled(mcp, first["task_id"])
    assert mcp.close() == 0

    installed = program.rename(program.with_suffix(".installed"))
    cold = start_service(lab, program, env=env)
    args = {"task_id": first["task_id"], "request_key": "cold", "instruction": "cold prompt"}
    error = cold.call("followup", **args)
    refused(error, "provider_unavailable")
    assert error["reason"] == "program_missing"
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key='cold'")
    assert not lab.peers.events("kimi", connection=2)

    installed.rename(program)
    plan_acp(lab, "kimi", "cold prompt", answer="cold answer", connection=2, session=session, resume=True)
    follow = accepted(cold.call("followup", **args), "kimi")
    head = settled(cold, first["task_id"])
    _, answer = pages(cold, "result", task_id=first["task_id"], turn_id=head["turn_id"])
    assert answer == "cold answer" and head["operation_id"] == follow["operation_id"]


def test_live_codex_followup_does_not_need_an_available_launch_path(lab):
    peer = Path(__file__).resolve().parents[1] / "peers" / "codex"
    program = lab.directory / "codex-fixture"
    program.symlink_to(peer)
    report = lab.cli("agents", "probe", "--state-dir", lab.root, "--codex-binary", program, "--cc-switch", "no")
    assert report.returncode == 0, report.stderr
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *final_turn(lab, text="first answer"),
    ])
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN),
        *final_turn(lab, turn_id=SECOND_TURN, text="second answer", prior_turns=([terminal_turn()],)),
    ])
    mcp = lab.serve("--caller-family", "claude", "--codex-binary", program)
    first, _ = begin_codex(mcp, lab)
    codex_answer(mcp, first, "first answer")
    retired(lab, mcp, first["task_id"])

    program.unlink()
    assert not mcp.call("info")["providers"]["codex"]["installed"]
    args = dict(task_id=first["task_id"], request_key="second", instruction="second prompt")
    missing = mcp.call("followup", **args)
    refused(missing, "provider_unavailable")
    assert missing["reason"] == "program_missing"
    assert not lab.peers.events("codex", connection=2)

    program.symlink_to(peer)
    second = accepted(mcp.call("followup", **args), "codex")
    codex_answer(mcp, second, "second answer", turn_id=SECOND_TURN)
    assert len(lab.peers.received("codex", method="initialize")) == 1
    [resumed] = lab.peers.received("codex", connection=2, method="thread/resume")
    assert resumed["params"]["threadId"] == THREAD_ID
    assert [len(lab.peers.received("codex", connection=n, method="turn/start")) for n in (1, 2)] == [1, 1]
