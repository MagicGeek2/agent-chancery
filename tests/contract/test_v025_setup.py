"""§3–4: project-level setup, no-write classification, and loaded route proof."""

import json
import os
from pathlib import Path
import shlex
import sys
import tomllib

import pytest

from conftest import Mcp
from tests.contract.mcp_cases import accepted, eventually, pages, settled
from tests.contract.test_v025_inventory import programs, assert_no_sensitive_output
from tests.contract.test_v025_state import original_command, seed_old
from tests.contract.v024_cases import CLIENTS, plan_acp
from tests.contract.v025_cases import cli_json, packaged_skill


def setup(lab, programs, *args, client="claude", env=None):
    return lab.cli("setup", "--client", client, "--project", lab.workspace,
                   "--state-dir", lab.root, *args, env=(env or programs.env), timeout=30)


def report(result):
    assert result.stdout.lstrip().startswith("{"), result.stderr or result.stdout
    return json.JSONDecoder().raw_decode(result.stdout.lstrip())[0]


def project_snapshot(directory):
    return {str(file.relative_to(directory)): (file.stat().st_ino, file.stat().st_mtime_ns, file.read_bytes())
            for file in directory.rglob("*") if file.is_file()}


def test_setup_dry_run_writes_no_state_or_project_and_skips_web_and_cards(lab, programs):
    sentinel = lab.home / ".codex/config.toml"
    sentinel.write_text("# private fixture sentinel\n")
    probe = setup(lab, programs, "--cc-switch", "yes", "--dry-run")
    assert probe.returncode == 0, probe.stderr
    assert report(probe)
    assert not lab.root.exists()
    assert list(lab.workspace.iterdir()) == []
    assert sentinel.read_text() == "# private fixture sentinel\n"
    allowed = {("--version",), ("login", "status"), ("auth", "status", "--json")}
    observed = programs.calls()
    assert observed and {tuple(row["argv"]) for row in observed} <= allowed
    assert not [row for row in observed if row["program"] == "kimi-http"]


def test_setup_consent_prompt_explains_retention_and_mcp_visibility(lab, programs):
    response = setup(lab, programs, "--cc-switch", "ask", "--dry-run")
    assert response.returncode == 0, response.stderr
    [consent] = [step["why"] for step in report(response)["needs_user"] if step["where"] == "当前配置对话"]
    for detail in ("保存", "应用版本", "构建版本", "user_version", "MCP info", "卡片数据留在本机"):
        assert detail in consent


def test_setup_report_discards_read_results_returned_after_consent_revocation(lab, programs):
    waiting, released = lab.directory / "waiting-for-card-read", lab.directory / "release-card-read"
    script = """
from pathlib import Path
import sys
from time import monotonic, sleep
from chancery.agents import probe
from chancery.cli import main

waiting, released = map(Path, sys.argv[1:3])
def cards(**_):
    waiting.touch()
    deadline = monotonic() + 10
    while not released.exists() and monotonic() < deadline:
        sleep(0.02)
    assert released.exists()
    return {"status": "ok", "cards": [], "app_version": "4.0.44", "build_version": "44", "user_version": 30}

probe.read_cards = cards
raise SystemExit(main(sys.argv[3:]))
"""
    process = lab.start(sys.executable, "-c", script, waiting, released, "setup", "--client", "codex",
                        "--project", lab.workspace, "--state-dir", lab.root, "--cc-switch", "yes",
                        "--skip-user-hook-scan", env=programs.env, text=True)
    try:
        assert eventually(waiting.exists, bool)
        revoked = cli_json(lab, "agents", "probe", "--state-dir", lab.root, "--cc-switch", "no", env=programs.env)
        assert revoked["settings"]["cc_switch_consent"] == "no"
    finally:
        released.touch()
    stdout, stderr = process.communicate(timeout=20)
    assert process.returncode == 0, stderr or stdout
    result = json.loads(stdout)
    assert result["checks"]["local_self_check"]["status"] == "passed"
    assert "cc_switch" not in result
    current = cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")["settings"]
    assert current["cc_switch_consent"] == "no" and "cc_switch_app_version" not in current


@pytest.mark.parametrize("kind", ("healthy-v024", "unexpected-layout"))
def test_setup_leaves_old_or_abnormal_root_and_project_untouched(lab, programs, original_command, kind):
    if kind == "healthy-v024":
        old, _ = seed_old(lab, original_command)
        assert old.close() == 0
    else:
        lab.root.mkdir(mode=0o700)
        (lab.root / "unrecognized-sentinel").write_text("preserve")
    (lab.workspace / ".mcp.json").write_text('{"mcpServers":{"ordinary":{"command":"fixture"}}}')
    before = project_snapshot(lab.root)
    project = project_snapshot(lab.workspace)
    response = setup(lab, programs, "--cc-switch", "ask")
    body = report(response)
    assert body
    if kind == "healthy-v024":
        assert "0.2.4" in response.stdout
    assert project_snapshot(lab.root) == before
    assert project_snapshot(lab.workspace) == project
    assert programs.calls() == []


def test_claude_setup_uses_native_project_add_preserves_existing_entry_and_is_idempotent(lab, programs):
    config = lab.workspace / ".mcp.json"
    other = {"type": "stdio", "command": "fixture-existing", "env": {"KEEP": "offline-existing-env"}}
    config.write_text(json.dumps({"mcpServers": {"other": other}}))
    personal = lab.home / ".claude/settings.json"
    personal.write_text('{"offline":"keep-global"}')
    first = setup(lab, programs)
    assert first.returncode == 0, first.stderr
    assert_no_sensitive_output(report(first), "offline-existing-env")
    assert "SQLite" in first.stdout
    add_calls = [row for row in programs.calls()
                 if row["program"] == "claude" and row["argv"][:2] == ["mcp", "add"]]
    [add] = add_calls
    assert add["argv"][add["argv"].index("--scope") + 1] == "project"
    old = json.loads(config.read_text())
    assert old["mcpServers"]["other"] == other
    ours = old["mcpServers"]["agent_chancery"]
    assert "--codex-allow-permission" not in ours["args"]
    assert "PATH" in ours["env"]
    install = lab.workspace / ".claude/skills/agent-chancery/SKILL.md"
    assert install.read_bytes() == packaged_skill().read_bytes()
    settings = lab.workspace / ".claude/settings.json"
    before = json.loads(settings.read_text()) if settings.exists() else {}
    assert "enabledMcpjsonServers" not in before
    assert personal.read_text() == '{"offline":"keep-global"}'
    again = setup(lab, programs)
    assert again.returncode == 0, again.stderr
    after = json.loads(settings.read_text()) if settings.exists() else {}
    assert before == after
    assert json.loads(config.read_text())["mcpServers"]["other"] == other


def test_setup_installs_repeated_allowed_combinations_and_project_hooks(lab, programs):
    options = ("--allow-permission", "read-only/on-request", "--allow-permission", "workspace-write/native")
    run = setup(lab, programs, *options)
    assert run.returncode == 0, run.stderr or run.stdout
    result = report(run)
    entry = json.loads((lab.workspace / ".mcp.json").read_text())["mcpServers"]["agent_chancery"]
    flags = [entry["args"][i + 1] for i, value in enumerate(entry["args"]) if value == "--codex-allow-permission"]
    assert flags == ["read-only/on-request", "workspace-write/native"]
    assert result["permissions"]["codex_allowed"] == flags
    settings = lab.workspace / ".claude/settings.json"
    assert settings.is_file(), "setup did not install Claude project hooks"
    before = json.loads(settings.read_text())
    assert any(hook.get("asyncRewake") and hook["timeout"] == 7200
               for group in before["hooks"]["PostToolUse"] for hook in group["hooks"])
    assert setup(lab, programs, *options).returncode == 0
    assert json.loads(settings.read_text()) == before


def test_claude_setup_does_not_replace_different_route_or_copy_manual_env(lab, programs):
    config = lab.workspace / ".mcp.json"
    marker = "offline-manually-set-env"
    previous = {"mcpServers": {"agent_chancery": {"type": "stdio",
                                                 "command": str(lab.directory / "old-install" / "chancery"),
                                                 "args": ["serve", "--state-dir", str(lab.directory / "old-root")],
                                                 "env": {"TEST_MARKER": marker}}}}
    config.write_text(json.dumps(previous))
    observed = setup(lab, programs, "--cc-switch", "no")
    assert_no_sensitive_output(report(observed), marker)
    assert json.loads(config.read_text()) == previous
    accepted_change = setup(lab, programs, "--cc-switch", "no", "--replace")
    assert accepted_change.returncode == 0, accepted_change.stderr or accepted_change.stdout
    after = json.loads(config.read_text())["mcpServers"]["agent_chancery"]
    assert after["args"] != previous["mcpServers"]["agent_chancery"]["args"]
    assert after["env"]["TEST_MARKER"] == marker
    bodies = []
    for path in lab.directory.rglob("*"):
        if path.is_file() and path != config and "backup" in str(path.relative_to(lab.directory)) and path.suffix == ".json":
            text = path.read_text(encoding="utf-8")
            assert marker not in text, path.name
            bodies.append(json.loads(text))
    assert any(body.get("entry_existed") and body.get("prior_fields") for body in bodies), bodies


def test_setup_keeps_custom_launcher_if_its_original_args_cannot_be_safely_backed_up(lab, programs):
    config = lab.workspace / ".mcp.json"
    opaque = "opaque-offline-private-value"
    original = {"mcpServers": {"agent_chancery": {"command": "custom-fixture-wrapper",
                                                  "args": ["--private", opaque]}}}
    config.write_text(json.dumps(original))
    response = setup(lab, programs, "--cc-switch", "no", "--replace")
    assert response.returncode != 0
    assert report(response)["failures"]
    assert_no_sensitive_output(response.stdout + response.stderr, opaque)
    assert json.loads(config.read_text()) == original


def test_codex_project_config_runs_dsh_in_generated_interpreter_and_zstd_path(lab, programs):
    interpreter = lab.directory / "node-bin"
    interpreter.mkdir()
    node = interpreter / "node"
    node.write_text("#!/bin/sh\nexec " + shlex.quote(sys.executable) + ' "$@"\n')
    node.chmod(0o700)
    dsh = programs.paths["dsh"]
    first_line, body = dsh.read_text().split("\n", 1)
    assert first_line.startswith("#!")
    dsh.write_text("#!/usr/bin/env node\n" + body)
    setup_env = programs.env | {"PATH": str(interpreter) + os.pathsep + programs.env["PATH"]}
    global_config = lab.home / ".codex/config.toml"
    global_config.write_text("# global trust sentinel\n")
    project_config = lab.workspace / ".codex/config.toml"
    project_config.parent.mkdir()
    project_config.write_text('[mcp_servers.unrelated]\ncommand = "preexisting"\n')
    created = setup(lab, programs, "--cc-switch", "no", client="codex", env=setup_env)
    assert created.returncode == 0, created.stderr
    output = report(created)
    assert set(output["checks"]) == {"local_self_check", "host_loaded", "available_candidates", "first_delegation"}
    for step in ("host_loaded", "available_candidates", "first_delegation"):
        assert output["checks"][step]["status"] == "pending"
    configuration = tomllib.loads(project_config.read_text())
    assert configuration["mcp_servers"]["unrelated"]["command"] == "preexisting"
    ours = configuration["mcp_servers"]["agent_chancery"]
    env_path = ours["env"]["PATH"].split(os.pathsep)
    assert str(interpreter) in env_path and str(programs.paths["zstd"].parent) in env_path
    for family in ("kimi", "dsh", "codex", "claude"):
        path = Path(ours["args"][ours["args"].index(f"--{family}-binary") + 1])
        assert path.is_absolute() and path.is_file()
    assert "--codex-allow-permission" not in ours["args"]
    assert global_config.read_text() == "# global trust sentinel\n"
    assert ".codex" not in configuration.get("projects", {})
    assert (lab.workspace / ".agents/skills/agent-chancery/SKILL.md").read_bytes() == packaged_skill().read_bytes()

    plan_acp(lab, "dsh", "use the saved project route", answer="actual fixed program called")
    host_env = programs.env | {"PATH": os.defpath} | ours["env"]
    stderr = lab.directory / "configured-mcp.stderr"
    with stderr.open("wb") as file:
        process = lab.start(ours["command"], *ours["args"], env=host_env, stderr=file)
    mcp = Mcp(process, stderr, lab.workspace)
    mcp.start(CLIENTS["codex"]["clientInfo"], "2024-11-05")
    assert mcp.call("info")["state_root_id"] == output["checks"]["local_self_check"]["state_root_id"]
    receipt = accepted(mcp.dispatch("dsh", instruction="use the saved project route"), "dsh")
    head = settled(mcp, receipt["task_id"])
    assert pages(mcp, "result", task_id=receipt["task_id"], turn_id=head["turn_id"])[1] == "actual fixed program called"
    assert any(row["program"] == "dsh" and row["argv"][:2] == ["--profile", "acp"] for row in programs.calls())


def test_probe_project_requires_client_when_the_two_routes_differ(lab, programs):
    setup_one = setup(lab, programs, "--cc-switch", "no", client="claude")
    assert setup_one.returncode == 0, setup_one.stderr
    setup_two = setup(lab, programs, "--cc-switch", "no", client="codex")
    assert setup_two.returncode == 0, setup_two.stderr
    codex = lab.workspace / ".codex/config.toml"
    other = programs.paths["dsh"].with_name("dsh-not-the-same")
    text = codex.read_text().replace(str(programs.paths["dsh"]), str(other))
    assert text != codex.read_text()
    codex.write_text(text)
    args = ("agents", "probe", "--state-dir", lab.root, "--project", lab.workspace)
    blocked = lab.cli(*args, env=programs.env)
    assert blocked.returncode != 0 and "--client" in blocked.stdout + blocked.stderr
    cli_json(lab, *args, "--client", "claude", env=programs.env)
