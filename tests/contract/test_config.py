"""Configuration templates as consumed by Codex and Claude Code."""

import json
import select
import shlex
import tomllib

import pytest


OVERRIDES = {
    "--kimi-binary": "test tools/kimi",
    "--dsh-binary": "test tools/dsh",
    "--dsh-home": "isolated dsh home",
    "--kimi-permission-mode": "auto",
    "--dsh-permission-policy": "reject",
    "--codex-queue-binary": "test tools/codex",
}


def _flatten(options):
    return [value for pair in options.items() for value in pair]


def _config(lab, *args):
    def contents():
        return {path.relative_to(lab.directory): path.read_bytes() if path.is_file() else None
                for path in lab.directory.rglob("*")}

    before = contents()
    result = lab.cli("config", *args)
    assert result.returncode == 0, result.stderr
    assert contents() == before
    return result.stdout


def _option(argv, name):
    index = argv.index(name)
    assert argv.count(name) == 1
    return argv[index + 1]


def _check_launch(argv, root, expected):
    assert argv[0] == "serve", argv
    assert _option(argv, "--state-dir") == str(root)
    for name, value in expected.items():
        assert _option(argv, name) == value
    assert not {"--allow-root", "--harness-state-dir", "--startup-timeout-sec", "--tool-timeout-sec", "--cwd",
                "--supports-parallel-tool-calls", "--no-supports-parallel-tool-calls"}.intersection(argv)


def _assert_launches_outside_repository(lab, command, args):
    request = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
               "params": {"protocolVersion": "2024-11-05", "clientInfo": {"name": "offline-config-check", "version": "1"},
                          "capabilities": {}}}
    process = lab.start(command, *args, text=True)
    process.stdin.write(json.dumps(request) + "\n")
    process.stdin.flush()
    assert select.select([process.stdout], [], [], 5)[0], "generated configuration did not start the MCP server"
    output = process.stdout.readline()
    if not output:
        assert process.wait(timeout=2) == 0, process.stderr.read()
    greeting = json.loads(output)
    assert greeting["id"] == 1
    assert greeting["result"]["serverInfo"]["name"] == "agent-chancery"
    process.stdin.close()
    assert process.wait(timeout=5) == 0, process.stderr.read()


def _claude_fragments(text):
    # Comment wording and JSON indentation are presentation choices.
    commands = [line for line in text.splitlines() if line.startswith("claude ")]
    assert len(commands) == 1, text
    fragments = []
    decoder = json.JSONDecoder()
    offset = 0
    while offset < len(text):
        end = text.find("\n", offset)
        if end == -1:
            end = len(text)
        line = text[offset:end].lstrip()
        if line.startswith("{"):
            start = offset + len(text[offset:end]) - len(line)
            document, length = decoder.raw_decode(text[start:])
            fragments.append(document)
            offset = start + length
        else:
            offset = end + 1
    project = [fragment["mcpServers"]["agent_chancery"] for fragment in fragments if "mcpServers" in fragment]
    assert len(project) == 1, fragments
    return shlex.split(commands[0]), project[0], [fragment for fragment in fragments if "hooks" in fragment]


def test_codex_config_defaults_and_overrides(lab):
    defaults = tomllib.loads(_config(lab))["mcp_servers"]["agent_chancery"]
    assert defaults["command"] == "<CHANCERY_BIN>"
    _check_launch(defaults["args"], "<STATE_ROOT>", {})
    assert "cwd" not in defaults
    assert defaults["startup_timeout_sec"] == 15 and defaults["tool_timeout_sec"] == 45
    assert defaults["supports_parallel_tool_calls"] is True
    assert "--codex-desktop-notify" not in defaults["args"] and "--claude-hook-wake" not in defaults["args"]
    override = tomllib.loads(_config(lab, "--client", "codex", "--state-dir", str(lab.root),
        "--command", str(lab.command), "--cwd", str(lab.workspace), "--startup-timeout-sec", "8.5",
        "--tool-timeout-sec", "63", "--no-supports-parallel-tool-calls", "--codex-desktop-notify", "--claude-hook-wake",
        *_flatten(OVERRIDES)))["mcp_servers"]["agent_chancery"]
    assert override["command"] == str(lab.command) and override["cwd"] == str(lab.workspace)
    assert override["startup_timeout_sec"] == 8.5 and override["tool_timeout_sec"] == 63
    assert override["supports_parallel_tool_calls"] is False
    assert "PYTHONPATH" not in override.get("env", {})
    _check_launch(override["args"], lab.root, OVERRIDES)
    assert "--codex-desktop-notify" in override["args"] and "--claude-hook-wake" not in override["args"]


def test_codex_template_merges_existing_hooks_and_shell_quotes_both_paths(lab):
    cwd = lab.workspace / "test folder"
    command = "tools with spaces/chancery's bin"
    root = "state with spaces"
    generated = _config(lab, "--client", "codex", "--codex-desktop-notify", "--cwd", str(cwd),
                        "--command", command, "--state-dir", root)
    assert ".codex/config.toml" in generated
    assert "Install all three hook entries together." in generated
    existing = """
[mcp_servers.preexisting]
command = "other-mcp"

[[hooks.Stop]]
hooks = [{ type = "command", command = "other-stop" }]
"""
    merged = tomllib.loads(existing + generated)
    server = merged["mcp_servers"]["agent_chancery"]
    assert merged["mcp_servers"]["preexisting"]["command"] == "other-mcp"
    assert server["command"] == str(cwd / command)
    assert _option(server["args"], "--state-dir") == str(cwd / root)
    hooks = merged["hooks"]
    assert hooks["Stop"][0]["hooks"][0]["command"] == "other-stop"
    assert set(hooks) == {"UserPromptSubmit", "Stop", "Interrupt"}
    for event, timeout in (("UserPromptSubmit", 5), ("Stop", 5), ("Interrupt", 2)):
        [handler] = hooks[event][-1]["hooks"]
        assert handler["type"] == "command" and handler["timeout"] == timeout
        assert not handler.get("async", False)
        assert shlex.split(handler["command"]) == [server["command"], "hook", "codex", "--state-dir", str(cwd / root)]
    assert "hooks" not in tomllib.loads(_config(lab))


@pytest.mark.parametrize("with_hooks", [False, True])
def test_claude_user_project_and_hook_templates_share_entry_point_and_root(lab, with_hooks):
    (lab.home / ".claude.json").write_text('{"servers":"existing fixture"}', encoding="utf-8")
    (lab.workspace / ".mcp.json").write_text('{"mcpServers":{}}', encoding="utf-8")
    flags = ["--claude-hook-wake"] if with_hooks else []
    text = _config(lab, "--client", "claude", "--command", str(lab.command), "--state-dir", str(lab.root),
                   "--codex-desktop-notify", *flags, *_flatten(OVERRIDES))
    command, project, parts = _claude_fragments(text)
    assert command == ["claude", "mcp", "add", "--scope", "user", "--transport", "stdio",
                       "agent_chancery", "--", project["command"], *project["args"]]
    assert project["type"] == "stdio" and project["command"] == str(lab.command)
    assert "PYTHONPATH" not in project.get("env", {})
    _check_launch(project["args"], lab.root, OVERRIDES)
    assert "--codex-desktop-notify" not in project["args"]
    assert ("--claude-hook-wake" in project["args"]) == with_hooks
    if with_hooks:
        assert ".claude/settings.local.json" in text and "~/.claude/settings.json" in text
        assert len(parts) in {1, 2} and all(part == parts[0] for part in parts)
        hooks = {value["matcher"]: value["hooks"] for value in parts[0]["hooks"]["PostToolUse"]}
        watch, = hooks["^mcp__agent_chancery__(dispatch|followup|respond)$"]
        consume, = hooks["^mcp__agent_chancery__(status|wait|result)$"]
        assert watch["asyncRewake"] is True and watch["timeout"] == 3600
        assert not consume.get("asyncRewake", False) and not consume.get("async", False)
        assert consume["timeout"] == 5
        for mode, hook in (("watch", watch), ("consume", consume)):
            assert hook["type"] == "command"
            argv = shlex.split(hook["command"])
            assert argv[:3] == [project["command"], "hook", mode]
            assert _option(argv, "--state-dir") == str(lab.root)
    else:
        assert parts == []


@pytest.mark.parametrize("client", ["codex", "claude"])
def test_generated_mcp_launch_works_from_a_clean_working_directory(lab, client):
    template = _config(lab, "--client", client, "--state-dir", str(lab.root), "--command", str(lab.command))
    if client == "codex":
        server = tomllib.loads(template)["mcp_servers"]["agent_chancery"]
    else:
        _, server, _ = _claude_fragments(template)
    _assert_launches_outside_repository(lab, server["command"], server["args"])


@pytest.mark.parametrize("option, value", [("--tool-timeout-sec", "0"), ("--tool-timeout-sec", "inf"),
    ("--startup-timeout-sec", "nan"), ("--startup-timeout-sec", "-1")])
def test_config_rejects_nonpositive_or_nonfinite_host_timeouts(lab, option, value):
    result = lab.cli("config", option, value)
    assert result.returncode != 0 and result.stderr and not result.stdout
