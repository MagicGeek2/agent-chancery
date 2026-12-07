"""Exercise the Codex CLI app-server and marked callee isolation through MCP."""

import json
import os

import pytest
import tomlkit

from conftest import TESTS
from chancery.native.env import CALLEE_SUBPROCESS
from tests.contract.mcp_cases import accepted, db_read, details, settled
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v025_inventory import programs
from tests.contract.test_v025_setup import report, setup
from tests.contract.v024_cases import connect, dispatch_args, plan_acp
from tests.contract.v024_codex_cases import begin_codex, clean_codex_ledgers, codex_answer, final_turn
from tests.fixtures.v025_program import VERSIONS
from tests.peers.codex_frames import THREAD_ID, initialize_steps, thread_steps, turn_steps


@pytest.mark.parametrize("source", ["vscode", None])
def test_codex_cli_launch_and_creation_source(lab, source):
    creation = thread_steps(lab.workspace, source=source)
    if source is None:
        creation[1]["send"]["result"]["thread"].pop("source")
    lab.peers.plan("codex", [
        *initialize_steps(), *creation, *turn_steps(), *final_turn(lab, usage=("usage-first", "usage-first-final")),
    ])
    mcp = connect(lab, codex=True, env={"CHANCERY_PEER_WITNESS_CODEX_HOME": "1"})
    info = mcp.call("info")["providers"]["codex"]
    binary = str(TESTS / "peers/codex")
    assert info["binary"] == binary and info["version"] == "codex-cli 0.171.0"
    assert mcp.call("info", section="installation", provider="codex")["providers"]["codex"] == info

    receipt, _ = begin_codex(mcp, lab)
    head = codex_answer(mcp, receipt)
    task = receipt["task_id"]
    resource = details(mcp, task, "resource")
    assert resource["native_thread_source"] == source
    assert resource["thread_creation_program"] == {"mode": "cli", "path": binary, "version": "0.171.0"}
    [usage] = details(mcp, task, "usage", turn_id=head["turn_id"])["turns"]
    assert (usage["settlement"], usage["total_tokens"]) == ("settled", 41_627)
    [start] = [event for event in lab.peers.events("codex") if event["event"] == "start"]
    assert start["argv"] == ["app-server", "--listen", "stdio://"]
    assert start["cwd"] == str(lab.workspace)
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


@pytest.mark.parametrize("client", ["claude", "codex"])
def test_setup_probes_the_codex_cli_and_preserves_the_project_path(lab, programs, client):
    options = ("--cc-switch", "no", "--skip-user-hook-scan")
    first = setup(lab, programs, *options, client=client)
    assert first.returncode == 0, first.stdout
    manual_bin = lab.directory / "manual-bin"
    manual_bin.mkdir()
    custom_path = os.pathsep.join((str(manual_bin), programs.env["PATH"]))
    if client == "claude":
        config, section, parse, dump = lab.workspace / ".mcp.json", "mcpServers", json.loads, json.dumps
    else:
        config, section, parse, dump = lab.workspace / ".codex/config.toml", "mcp_servers", tomlkit.parse, tomlkit.dumps
    document = parse(config.read_text())
    document[section]["agent_chancery"]["env"]["PATH"] = custom_path
    config.write_text(dump(document))

    dry = setup(lab, programs, *options, "--dry-run", client=client)
    assert dry.returncode == 0, dry.stderr or dry.stdout
    item = report(dry)["programs"]["codex"]
    assert (item["path"], item["version"], item["probe"]) == (str(programs.paths["codex"]), VERSIONS["codex"], "ok")
    assert any(row["program"] == "codex" and row["argv"] == ["login", "status"] for row in programs.calls())

    applied = setup(lab, programs, *options, client=client)
    assert applied.returncode == 0, applied.stderr or applied.stdout
    assert report(applied)["checks"]["local_self_check"]["status"] == "passed"
    assert parse(config.read_text())[section]["agent_chancery"]["env"]["PATH"] == custom_path
