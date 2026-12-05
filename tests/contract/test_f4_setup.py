"""Setup keeps one hook per service, event and state root."""

from hashlib import sha256
import json
from pathlib import Path
import shlex
import subprocess
import sys
import tomllib

import pytest

from chancery.agents.installation import BUNDLED_SKILL, CODEX_TIMEOUTS, install_skill
from chancery.agents.project import ProjectPending
from test_a_setup import COMMAND, SENTINEL, cli, file_snapshot, fixture_env
from test_f2_claude_hooks import hook_template
from tests.contract.test_v025_state import original_command


@pytest.fixture
def setup_project(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    return project, tmp_path / "state with spaces", fixture_env(tmp_path)


def run_setup(setup_project, client, *extra):
    project, root, env = setup_project
    return cli(project, env, "setup", "--client", client, "--state-dir", str(root), *extra)



def assert_launcher_argv(command, expected, *arguments):
    launcher, *actual = shlex.split(command)
    launcher, expected = Path(launcher), Path(expected)
    assert launcher.name == expected.name
    assert launcher.parent.samefile(expected.parent)
    assert launcher.samefile(expected)
    assert actual == list(arguments)


@pytest.mark.parametrize("alternate", ["old_name", "other_file"])
def test_f4_launcher_requires_name_parent_and_file(tmp_path, alternate):
    expected = tmp_path / "chancery"
    expected.write_bytes(b"expected")
    alias = tmp_path / "delegation-cli"
    if alternate == "old_name":
        alias.hardlink_to(expected)
        assert alias.samefile(expected)
    else:
        (tmp_path / "other").mkdir()
        alias = tmp_path / "other/chancery"
        alias.write_bytes(b"different")
    with pytest.raises(AssertionError):
        assert_launcher_argv(shlex.join([str(alias), "hook"]), expected, "hook")

def restore_hooks(project, result, filename):
    records = [json.loads((project / name).read_bytes()) for name in result["files_changed"] if name.endswith(".json")]
    [record] = [body for body in records if body.get("file") == filename and "undo_spans" in body]
    assert SENTINEL not in json.dumps(record)
    contents = (project / filename).read_bytes()
    assert record["updated_sha256"] == sha256(contents).hexdigest()
    source = contents.decode()
    for edit in reversed(record["undo_spans"]):
        offset = edit["offset"]
        source = source[:offset] + edit["original"] + source[offset + edit["length"]:]
    return source


@pytest.mark.skipif(sys.platform != "darwin", reason="setup installs Codex desktop hooks on macOS")
def test_codex_upgrades_v024_hook_commands_keeps_changed_timeout_and_backs_up(setup_project, original_command):
    project, root, env = setup_project
    filename = ".codex/config.toml"
    config = project / filename
    config.parent.mkdir()
    old_command = project / "old launcher" / "chancery"
    legacy = subprocess.run([original_command, "config", "--client", "codex", "--codex-desktop-notify",
                             "--command", str(old_command), "--state-dir", str(root)], cwd=project, env=env,
                            check=True, capture_output=True, text=True, timeout=10).stdout
    unrelated = f'[[hooks.Stop]]\nhooks = [{{command = "{SENTINEL}", type = "command", timeout = 21}}]\n'
    legacy = legacy.replace("[[hooks.Stop]]", unrelated + "\n[[hooks.Stop]]")
    stop = legacy.index("\n[[hooks.Stop]]", legacy.index(unrelated) + len(unrelated))
    legacy = legacy[:stop] + legacy[stop:].replace("timeout = 5", "timeout = 63", 1)
    config.write_text(legacy)
    old = tomllib.loads(legacy)

    dry, preview = run_setup(setup_project, "codex", "--dry-run")
    assert dry.returncode == 0 and preview["hook_installation"]["status"] == "planned"
    assert "停下等待" in preview["needs_user"][0]["next"]
    assert "说明推断" in preview["message"]
    assert config.read_text() == legacy and not root.exists()

    first, report = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert first.returncode == 0, first.stderr or report
    assert report["hook_installation"]["status"] == "installed", report["hook_installation"]
    assert report["checks"]["local_self_check"]["status"] == "passed"
    assert unrelated in config.read_text()
    actual = tomllib.loads(config.read_text())
    for event, default in CODEX_TIMEOUTS.items():
        items = [item for group in actual["hooks"][event] for item in group["hooks"]]
        [hook] = [item for item in items if item["command"] != SENTINEL]
        assert_launcher_argv(hook["command"], COMMAND, "hook", "codex", "--state-dir", str(root))
        assert hook["timeout"] == (63 if event == "Stop" else default)
    restored = restore_hooks(project, report, filename)
    assert tomllib.loads(restored)["hooks"] == old["hooks"]
    assert tomllib.loads(restored)["mcp_servers"] == actual["mcp_servers"]
    snapshot = file_snapshot(project)
    again, repeated = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert again.returncode == 0 and repeated["hook_installation"] == {"status": "installed", "changes": []}
    assert repeated["files_changed"] == [] and file_snapshot(project) == snapshot


@pytest.mark.skipif(sys.platform != "darwin", reason="setup installs Codex desktop hooks on macOS")
def test_codex_deduplicates_json_and_toml_hook_files(setup_project):
    project, root, _ = setup_project
    first, report = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert first.returncode == 0 and report["hook_installation"]["status"] == "installed"
    config = project / ".codex/config.toml"
    hooks = tomllib.loads(config.read_text())["hooks"]
    json_path = project / ".codex/hooks.json"
    user = {"type": "command", "command": SENTINEL, "timeout": 27}
    standalone = {"hooks": {"Stop": [{"hooks": [user, *hooks["Stop"][0]["hooks"]]}]}}
    json_path.write_text(json.dumps(standalone, indent=1))
    original_json = json_path.read_text()
    original_toml = config.read_text()
    extra = "\n[[hooks.Stop]]\nhooks = [{ type = 'command', command = " + json.dumps(
        shlex.join(["/previous/bin/chancery", "hook", "codex", "--state-dir", str(root)])) + ", timeout = 5 }]\n"
    config.write_text(original_toml + extra)

    second, report = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert second.returncode == 0, second.stderr or report
    assert report["hook_installation"]["status"] == "installed", report["hook_installation"]
    assert tomllib.loads(config.read_text())["hooks"] == hooks
    assert json.loads(json_path.read_bytes()) == {"hooks": {"Stop": [{"hooks": [user]}]}}
    assert restore_hooks(project, report, ".codex/hooks.json") == original_json
    assert restore_hooks(project, report, ".codex/config.toml") == original_toml + extra
    again, repeated = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert again.returncode == 0 and repeated["files_changed"] == []


@pytest.mark.skipif(sys.platform != "darwin", reason="setup installs Codex desktop hooks on macOS")
@pytest.mark.parametrize("layer", ["project", "user"])
def test_codex_recognizes_v024_hooks_with_custom_launcher(setup_project, original_command, layer):
    project, root, env = setup_project
    launcher = project.parent / "delegation-cli"
    launcher.symlink_to(original_command)
    legacy = subprocess.run([original_command, "config", "--client", "codex", "--codex-desktop-notify",
                             "--command", str(launcher), "--state-dir", str(root)], cwd=project, env=env,
                            check=True, capture_output=True, text=True, timeout=10).stdout
    # Only the generated hooks are in scope. The MCP entry has its own migration rules.
    old_hooks = legacy[legacy.index("[[hooks.UserPromptSubmit]]"):]
    relative = ".codex/config.toml"
    target = (project if layer == "project" else Path(env["HOME"])) / relative
    target.parent.mkdir(exist_ok=True)
    target.write_text(old_hooks)
    before = file_snapshot(target.parent)

    dry, preview = run_setup(setup_project, "codex", "--cc-switch", "no", "--dry-run")
    assert dry.returncode == 0 and before == file_snapshot(target.parent) and not root.exists()
    result, report = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert result.returncode == 0 and report["checks"]["local_self_check"]["status"] == "passed"
    config = tomllib.loads((project / relative).read_text())
    if layer == "project":
        assert report["hook_installation"]["status"] == "installed"
        items = {event: [item for group in config["hooks"][event] for item in group["hooks"]] for event in CODEX_TIMEOUTS}
        assert {event: len(handlers) for event, handlers in items.items()} == dict.fromkeys(CODEX_TIMEOUTS, 1)
        for event, timeout in CODEX_TIMEOUTS.items():
            [item] = items[event]
            assert {key: value for key, value in item.items() if key != "command"} == {
                "timeout": timeout, "type": "command",
            }
            assert_launcher_argv(item["command"], COMMAND, "hook", "codex", "--state-dir", str(root))
        assert preview["hook_installation"]["status"] == "planned"
        assert restore_hooks(project, report, relative).startswith(old_hooks)
    else:
        for source in (report, preview):
            hook = source["hook_installation"]
            assert hook["status"] == "pending" and hook["changes"] == []
            assert hook["possible_triggers"] == {f"{event}/codex": 1 for event in CODEX_TIMEOUTS}
            assert {item["file"] for item in hook["pending"]} == {str(target)}
            assert {item["location"] for item in hook["pending"]} == {
                f"/hooks/{event}/0/hooks/0" for event in CODEX_TIMEOUTS
            }
        assert "hooks" not in config and before == file_snapshot(target.parent)

    snapshot = file_snapshot(project)
    again, repeated = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert again.returncode == 0 and repeated["hook_installation"]["status"] == report["hook_installation"]["status"]
    assert repeated["hook_installation"]["changes"] == []
    assert repeated["files_changed"] == [] and file_snapshot(project) == snapshot


@pytest.mark.skipif(sys.platform != "darwin", reason="setup installs Codex desktop hooks on macOS")
@pytest.mark.parametrize("variant", ["wrapped", "unparseable"])
def test_codex_reports_uncertain_same_root_hook_without_installing_another(setup_project, variant):
    project, root, _ = setup_project
    relative = ".codex/hooks.json"
    path = project / relative
    path.parent.mkdir()
    relative_root = Path("..") / root.name
    command = shlex.join(["./delegation-cli", "hook", "codex", "--state-dir", str(relative_root)])
    command = "env " + command if variant == "wrapped" else command + " '"
    path.write_text(json.dumps({"hooks": {"Stop": [{"hooks": [{"type": "command", "command": command, "timeout": 5}]}]}}))
    before = path.read_bytes()

    result, report = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert result.returncode == 0 and report["checks"]["local_self_check"]["status"] == "passed"
    hook = report["hook_installation"]
    assert hook["status"] == "pending" and hook["changes"] == []
    [issue] = hook["pending"]
    assert issue["file"] == relative and issue["location"] == "/hooks/Stop/0/hooks/0"
    assert hook["possible_triggers"] == {"Stop/codex": 1}
    assert path.read_bytes() == before
    assert "hooks" not in tomllib.loads((project / ".codex/config.toml").read_text())


@pytest.mark.skipif(sys.platform != "darwin", reason="setup installs Codex desktop hooks on macOS")
@pytest.mark.parametrize("inline", ["{}", "{ Stop = [] }"])
def test_codex_installs_into_inline_hook_table_and_restores_it(setup_project, inline):
    project, root, _ = setup_project
    relative = ".codex/config.toml"
    path = project / relative
    path.parent.mkdir()
    initial = f'keep = "{SENTINEL}"\nhooks = {inline} # preserve this comment\n'
    path.write_text(initial)

    result, report = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert result.returncode == 0 and report["checks"]["local_self_check"]["status"] == "passed"
    assert report["hook_installation"]["status"] == "installed", report["hook_installation"]
    text = path.read_text()
    config = tomllib.loads(text)
    assert "hooks = {" in text and "# preserve this comment" in text
    assert config["keep"] == SENTINEL
    assert set(config["hooks"]) == set(CODEX_TIMEOUTS)
    for event, timeout in CODEX_TIMEOUTS.items():
        [group] = config["hooks"][event]
        [item] = group["hooks"]
        assert_launcher_argv(item["command"], COMMAND, "hook", "codex", "--state-dir", str(root))
        assert item["timeout"] == timeout

    snapshot = file_snapshot(project)
    again, repeated = run_setup(setup_project, "codex", "--cc-switch", "no")
    assert again.returncode == 0 and repeated["hook_installation"] == {"status": "installed", "changes": []}
    assert repeated["files_changed"] == [] and file_snapshot(project) == snapshot

    restored = restore_hooks(project, report, relative)
    assert restored.startswith(initial)
    assert tomllib.loads(restored) == config | {"hooks": tomllib.loads(initial)["hooks"]}


@pytest.mark.parametrize("client, relative", [("claude", ".claude/settings.json"), ("codex", ".codex/hooks.json")])
@pytest.mark.parametrize("flags", [("--dry-run",), ()], ids=["dry-run", "apply"])
def test_setup_reports_unscannable_user_json_without_exposing_settings(setup_project, client, relative, flags):
    project, root, env = setup_project
    path = Path(env["HOME"]) / relative
    path.parent.mkdir()
    key = "F8_DUPLICATE_PRIVATE_KEY"
    path.write_text(f'{{"env":{{"{key}":"{SENTINEL}","{key}":"{SENTINEL}"}}}}')
    before = file_snapshot(path.parent)

    result, report = run_setup(setup_project, client, "--cc-switch", "no", *flags)
    assert result.returncode == 0, result.stderr or report
    hook = report["hook_installation"]
    assert hook["status"] == "pending" and hook["changes"] == []
    [issue] = hook["pending"]
    assert issue["file"] == str(path) and issue["location"] == "/hooks"
    assert "触发数量未知" in issue["reason"]
    assert str(path) in report["message"] and not report["failures"]
    assert all(marker not in result.stdout + result.stderr for marker in (key, SENTINEL))
    assert file_snapshot(path.parent) == before
    if flags:
        assert report["files_changed"] == [] and not root.exists()
        return
    assert report["checks"]["local_self_check"]["status"] == "passed"
    if client == "claude":
        assert not (project / relative).exists()
    else:
        assert "hooks" not in tomllib.loads((project / ".codex/config.toml").read_text())


def test_claude_user_hook_is_reported_and_never_changed(setup_project):
    project, root, env = setup_project
    personal = Path(env["HOME"]) / "nondefault-claude"
    personal.mkdir()
    env["CLAUDE_CONFIG_DIR"] = str(personal)
    first, report = run_setup(setup_project, "claude", "--cc-switch", "no")
    assert first.returncode == 0 and report["hook_installation"]["status"] == "installed"
    settings = personal / "settings.json"
    old = hook_template("v0.2.4", "/previous/bin/chancery", root)
    old["env"] = {"PRIVATE": SENTINEL}
    settings.write_text(json.dumps(old))
    before = file_snapshot(project), file_snapshot(personal)

    for extra in (("--dry-run",), (), ()):
        result, report = run_setup(setup_project, "claude", "--cc-switch", "no", *extra)
        assert result.returncode == 0, result.stderr or report
        hook = report["hook_installation"]
        assert hook["status"] == "pending" and hook["changes"] == []
        assert hook["possible_triggers"]["PostToolUse/watch"] == 2
        assert {item["location"] for item in hook["pending"]} == {"/hooks/PostToolUse/0/hooks/0", "/hooks/PostToolUse/1/hooks/0"}
        assert {item["file"] for item in hook["pending"]} == {str(settings)}
        assert "2 条 watcher" in report["message"]
        assert SENTINEL not in result.stdout + result.stderr
        assert report["files_changed"] == [] and (file_snapshot(project), file_snapshot(personal)) == before


def test_claude_user_settings_env_stays_out_of_reports_replies_and_logs(setup_project):
    project, root, env = setup_project
    user_settings = Path(env["HOME"]) / ".claude/settings.json"
    user_settings.parent.mkdir()
    secret = "F4-synthetic-user-env-5afa7ed2"
    private_key = "F4_PRIVATE_ENV_KEY"
    data = hook_template("v0.2.4", "/old/bin/chancery", root)
    data["env"] = {private_key: secret}
    user_settings.write_text(json.dumps(data))
    before = user_settings.read_bytes()

    for flags in (("--dry-run",), (), ()):
        result, report = run_setup(setup_project, "claude", "--cc-switch", "no", *flags)
        assert result.returncode == 0, result.stderr or report
        hook_report = report["hook_installation"]
        assert hook_report["status"] == "pending" and len(hook_report["pending"]) == 2
        assert all(set(item) == {"file", "location", "reason"} for item in hook_report["pending"])
        for text in (result.stdout, result.stderr, json.dumps(report)):
            assert private_key not in text and secret not in text

    entry = json.loads((project / ".mcp.json").read_bytes())["mcpServers"]["agent_chancery"]
    frames = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize",
         "params": {"protocolVersion": "2024-11-05", "clientInfo": {"name": "claude-code"}}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
         "params": {"name": "info", "arguments": {"section": "agents"}}},
    ]
    native = subprocess.run([entry["command"], *entry["args"]], cwd=project, env=env | entry["env"], text=True,
                            input="\n".join(map(json.dumps, frames)) + "\n", capture_output=True, timeout=20)
    assert native.returncode == 0, native.stderr
    assert {1, 2} <= {json.loads(line).get("id") for line in native.stdout.splitlines()}
    assert all(marker not in native.stdout + native.stderr for marker in (private_key, secret))
    for directory in (project, root):
        for location in file_snapshot(directory):
            contents = (directory / location).read_bytes()
            assert all(marker.encode() not in contents for marker in (private_key, secret)), location
    assert user_settings.read_bytes() == before


def test_codex_user_hooks_in_both_files_are_read_only(setup_project):
    project, root, env = setup_project
    personal = Path(env["HOME"]) / "nondefault-codex"
    personal.mkdir()
    env["CODEX_HOME"] = str(personal)
    command = shlex.join(["/previous/bin/chancery", "hook", "codex", "--state-dir", str(root)])
    (personal / "config.toml").write_text(f'[[hooks.Stop]]\nhooks = [{{type="command", command={json.dumps(command)}, timeout=5}}]\n')
    (personal / "hooks.json").write_text(json.dumps({"hooks": {"Stop": [{"hooks": [
        {"type": "command", "command": command, "timeout": 5}, {"type": "command", "command": SENTINEL},
    ]}]}}))
    before = file_snapshot(personal)
    for _ in range(2):
        result, report = run_setup(setup_project, "codex", "--cc-switch", "no")
        assert result.returncode == 0, result.stderr or report
        hook = report["hook_installation"]
        assert hook["status"] == "pending" and hook["changes"] == []
        assert hook["possible_triggers"] == {"Stop/codex": 2}
        assert {Path(item["file"]).name for item in hook["pending"]} == {"config.toml", "hooks.json"}
        assert "/hooks/Stop/0/hooks/0" in report["message"]
        assert SENTINEL not in result.stdout + result.stderr and file_snapshot(personal) == before
        assert "hooks" not in tomllib.loads((project / ".codex/config.toml").read_text())


@pytest.mark.parametrize("client", ["claude", "codex"])
def test_setup_can_skip_opening_user_hook_files_and_still_configure_project(setup_project, client):
    project, root, env = setup_project
    home = Path(env["HOME"])
    claude = home / ".claude/settings.json"
    claude.parent.mkdir()
    claude.write_text(json.dumps(hook_template("v0.2.4", "/old/bin/chancery", root)))
    codex = home / ".codex/config.toml"
    codex.parent.mkdir()
    command = shlex.join(["/old/bin/chancery", "hook", "codex", "--state-dir", str(root)])
    handler = {"type": "command", "command": command, "timeout": 5}
    codex.write_text(f'[[hooks.Stop]]\nhooks = [{{type="command", command={json.dumps(command)}, timeout=5}}]\n')
    codex_json = codex.with_name("hooks.json")
    codex_json.write_text(json.dumps({"hooks": {"Stop": [{"hooks": [handler]}]}}))
    settings = project / (".claude/settings.json" if client == "claude" else ".codex/hooks.json")
    settings.parent.mkdir()
    event = "PostToolUse" if client == "claude" else "Stop"
    unrelated = {"hooks": {event: [{"hooks": [{"type": "command", "command": "true"}]}]}}
    settings.write_text(json.dumps(unrelated))
    before = file_snapshot(home)

    # Run the actual setup CLI in a separate interpreter whose open audit
    # includes open(), pathlib and os.open(). Stat is allowed for the overlap guard.
    protected = [str(path.resolve()) for path in (claude, codex, codex_json)]
    guarded_setup = f"""
import os
import sys

def check_open(event, args):
    if event == 'open' and isinstance(args[0], (str, bytes)):
        if os.path.realpath(os.fsdecode(args[0])) in {protected!r}:
            raise AssertionError('setup opened a protected user hook file')

sys.addaudithook(check_open)
from chancery.cli import main
raise SystemExit(main())
"""
    argv = [sys.executable, "-c", guarded_setup, "setup", "--client", client, "--state-dir", str(root), "--cc-switch", "no"]
    baseline = subprocess.run([*argv, "--dry-run"], cwd=project, env=env, text=True, capture_output=True, timeout=30)
    assert baseline.returncode != 0 and "setup opened a protected user hook file" in baseline.stderr
    for flags in (("--dry-run",), ()):
        result = subprocess.run([*argv, "--skip-user-hook-scan", *flags], cwd=project, env=env,
                                text=True, capture_output=True, timeout=30)
        assert result.returncode == 0, result.stderr or result.stdout
        report = json.loads(result.stdout)
        hook = report["hook_installation"]
        assert hook["status"] == "pending" and hook["user_scan"] == "skipped" and not hook["pending"]
        notice = "用户级未检查，可能与项目 hook 重复触发。"
        assert notice in hook["message"] and notice in report["message"]
        assert "possible_triggers" not in hook
        if flags:
            assert not root.exists() and not report["files_changed"]
    assert report["checks"]["local_self_check"]["status"] == "passed"
    if client == "claude":
        groups = json.loads(settings.read_bytes())["hooks"][event]
        assert groups[0] == unrelated["hooks"][event][0] and len(groups) > 1
    else:
        assert json.loads(settings.read_bytes()) == unrelated
        config = tomllib.loads((project / ".codex/config.toml").read_text())
        assert "agent_chancery" in config["mcp_servers"]
        if sys.platform == "darwin":
            assert set(config["hooks"]) == set(CODEX_TIMEOUTS)
    after = file_snapshot(home)
    assert {name: after[name] for name in before} == before


@pytest.mark.parametrize("flags", [(), ("--skip-user-hook-scan",)])
def test_setup_does_not_write_project_files_that_overlap_user_settings(setup_project, flags):
    _, root, env = setup_project
    home = Path(env["HOME"])
    user_settings = home / ".codex/config.toml"
    user_settings.parent.mkdir()
    user_settings.write_text("# keep this user file\n")
    before = file_snapshot(home)
    result, report = run_setup((home, root, env), "codex", "--cc-switch", "no", *flags)
    assert result.returncode == 1 and "用户级设置重合" in report["message"]
    assert not root.exists() and file_snapshot(home) == before


def test_setup_recognizes_only_its_checkout_skill_symlink(tmp_path):
    checkout, elsewhere = tmp_path / "checkout", tmp_path / "elsewhere"
    skill = checkout / BUNDLED_SKILL
    skill.mkdir(parents=True)
    (skill / "SKILL.md").write_text("bundled")
    target = checkout / ".claude/skills/agent-chancery"
    target.parent.mkdir(parents=True)
    target.symlink_to(Path("../..") / BUNDLED_SKILL, target_is_directory=True)
    assert install_skill(checkout, "claude", checkout) == ("bundled", [])
    assert target.is_symlink()

    target.unlink()
    elsewhere.mkdir()
    other_skill = elsewhere / "SKILL.md"
    other_skill.write_text("user's skill")
    target.symlink_to(elsewhere, target_is_directory=True)
    with pytest.raises(ProjectPending, match="普通的项目目录"):
        install_skill(checkout, "claude", checkout)
    assert target.is_symlink() and other_skill.read_text() == "user's skill"


def test_agents_note_help_explains_the_audience(setup_project):
    project, _, env = setup_project
    for args in (("agents", "--help"), ("agents", "note", "--help")):
        result = subprocess.run([COMMAND, *args], cwd=project, env=env, capture_output=True, text=True, timeout=10)
        assert result.returncode == 0
        text = " ".join(result.stdout.split())
        assert "MCP handshake" in text and "caller-visible info" in text
        assert "card names, accounts and credentials" in text
