from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tomllib

import pytest

from chancery.agents import user_setup
from chancery.agents.project import ProjectError
from chancery.agents.user_settings import ConfigEdit, RegistrationFile
from chancery.policy.config import IGNORED_AGY
from chancery.state import State
from test_a_setup import fixture_env


REPO = Path(__file__).resolve().parents[2]
CLIENT_PATHS = {
    "claude": ".claude.json",
    "codex": ".codex/config.toml",
    "kimi": ".kimi-code/mcp.json",
    "dsh": ".dsh/profiles/web/cordis.patch.yml",
}
SKILL_PATHS = {
    "claude": ".claude/skills/agent-chancery",
    "codex": ".agents/skills/agent-chancery",
    "kimi": ".kimi-code/skills/agent-chancery",
    "dsh": ".dsh/skills/agent-chancery",
}


@pytest.fixture
def setup_root(tmp_path):
    env = fixture_env(tmp_path)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    home = Path(env["HOME"])
    project, root, install = (tmp_path / name for name in ("project", "state", "managed"))
    project.mkdir()
    (install / "bin").mkdir(parents=True)
    launcher = install / "bin/chancery"
    shutil.copy2(REPO / "bin/chancery", launcher)
    staged = install / "releases/fixture"
    (staged / "bin").mkdir(parents=True)
    command = staged / "bin/chancery"
    command.write_text("#!/bin/sh\nexport PYTHONPATH=" + shlex.quote(str(staged / "lib")) + "\nexec "
                       + shlex.quote(sys.executable) + ' -B -m chancery.cli "$@"\n')
    command.chmod(0o755)
    shutil.copytree(REPO / "src/chancery", staged / "lib/chancery", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(REPO / ".agents/skills/agent-chancery", staged / "share/skills/agent-chancery")
    (install / "current").symlink_to("releases/fixture")
    return home, project, root, install, env


def setup(sandbox, *args):
    _, project, root, install, env = sandbox
    done = subprocess.run([install / "bin/chancery", "setup", "--scope", "user", "--state-dir", root,
                           "--project", project, *args], cwd=project, env=env, capture_output=True,
                          text=True, timeout=45)
    return done, json.loads(done.stdout)


def snapshot(directory):
    values = {}
    for path in directory.rglob("*"):
        if path.is_symlink():
            values[str(path.relative_to(directory))] = str(path.readlink())
        elif path.is_file():
            values[str(path.relative_to(directory))] = sha256(path.read_bytes()).hexdigest()
        else:
            values[str(path.relative_to(directory))] = "directory"
    return values


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value)


def assert_release_preflight(report, *, diagnostics=None):
    preflight = report["permission_preflight"]
    assert preflight["status"] == "observed"
    assert set(preflight["permissions"]) == {"codex", "kimi", "dsh"}
    assert "skip" not in json.dumps(preflight["permissions"])
    assert preflight.get("diagnostics") == diagnostics


def test_user_setup_previews_all_hosts_then_backs_up_and_reads_each_registration(setup_root):
    home, project, root, install, _ = setup_root
    for client in ("claude", "kimi"):
        write(home / CLIENT_PATHS[client], '{"mcpServers":{"other":{"command":"fixture","env":{"API":"fixture-secret"}}}}')
    write(home / CLIENT_PATHS["codex"], '# manual comment\n[mcp_servers.other]\ncommand = "fixture"\n')
    write(home / CLIENT_PATHS["dsh"], "# manual comment\n- insert: [{id: other, name: fixture}]\n")
    write(project / ".agents/skills/agent-chancery/SKILL.md", "fixture project skill")
    command = shlex.join([str(install / "bin/chancery"), "hook", "codex", "--state-dir", str(root)])
    write(project / ".codex/hooks.json", json.dumps({
        "hooks": {"Stop": [{"hooks": [{"type": "command", "command": command, "timeout": 5}]}]},
    }))
    before = snapshot(home), snapshot(install), snapshot(project)

    result, preview = setup(setup_root, "--dry-run")
    assert result.returncode == 0, preview
    assert_release_preflight(preview)
    assert set(preview["clients"]) == set(CLIENT_PATHS)
    assert all(row["status"] == "planned" for row in preview["clients"].values())
    assert preview["clients"]["codex"]["project_conflicts"]["skill_shadow"]
    assert preview["clients"]["codex"]["project_conflicts"]["possible_double_hooks"]
    assert "fixture-secret" not in result.stdout + result.stderr
    assert not root.exists()
    assert before == (snapshot(home), snapshot(install), snapshot(project))

    result, report = setup(setup_root)
    assert result.returncode == 0, report
    prewrite = next(json.loads(line)["setup_preview"] for line in result.stderr.splitlines()
                    if line.startswith('{"setup_preview":'))
    assert prewrite["permission_preflight"] == report["permission_preflight"] == preview["permission_preflight"]
    assert "setup_preview" in result.stderr and "fixture-secret" not in result.stdout + result.stderr
    backup = Path(report["backup"])
    assert "fixture-secret" not in backup.read_text()
    assert len(json.loads(backup.read_text())["links"]) == 4
    orchestration = Path("references/orchestration.md")
    original_guide = (REPO / ".agents/skills/agent-chancery" / orchestration).read_bytes()
    state_ids = set()
    for client, relative in CLIENT_PATHS.items():
        readback = report["clients"][client]["readback"]
        state_ids.add(readback["state_root_id"])
        assert readback["status"] == "passed"
        assert readback["entrypoint_sha256"] == sha256((REPO / "src/chancery/cli.py").read_bytes()).hexdigest()
        entry = RegistrationFile(client, home / relative).entry()
        assert entry["command"] == str(install / "bin/chancery")
        assert entry["args"][:5] == ["serve", "--state-dir", str(root), "--caller-family", client]
        assert (home / SKILL_PATHS[client]).readlink() == install / "current/share/skills/agent-chancery"
        assert (home / SKILL_PATHS[client] / orchestration).read_bytes() == original_guide
    assert len(state_ids) == 1
    assert "# manual comment" in (home / CLIENT_PATHS["dsh"]).read_text()
    assert "fixture-secret" in (home / CLIENT_PATHS["claude"]).read_text()
    assert len(json.loads((install / "registrations.json").read_text())) == 4
    assert (home / ".claude/settings.json").is_file() and (home / ".codex/hooks.json").is_file()
    again, unchanged = setup(setup_root)
    assert again.returncode == 0 and unchanged["files_changed"] == [], unchanged


def test_legacy_registrations_get_distinct_imports_and_require_an_active_import(setup_root):
    home, _, root, _, _ = setup_root
    old_root = root.with_name("old-state")
    write(home / CLIENT_PATHS["claude"], json.dumps({"mcpServers": {"agent_chancery": {
        "command": "./old/bin/chancery", "args": [
            "serve", "--state-dir", str(old_root), "--codex-allow-permission", "read-only/never",
            "--codex-allow-permission", "workspace-write/never", "--kimi-permission-mode", "auto",
            "--dsh-permission-policy", "reject",
        ],
    }}}))
    write(home / CLIENT_PATHS["codex"], f'[mcp_servers.agent_chancery]\ncommand = "./old/bin/chancery"\n'
          f'args = ["serve", "--state-dir", {json.dumps(str(old_root))}]\n')
    source = root.with_name("approved.toml")
    source.write_text('schema = 1\n[permissions.codex]\ndefault = "workspace-write/never"\n')
    args = ("--client", "claude", "--client", "codex", "--policy-file", source)
    result, preview = setup(setup_root, *args, "--dry-run")
    assert result.returncode == 0, preview
    report = preview["policy_import"]
    config = tomllib.loads(report["candidate_toml"])
    assert report["status"] == "requires_migration"
    assert set(config["routes"]) == {preview["clients"][client]["registration"]["route_id"] for client in ("claude", "codex")}
    assert len(report["expected"]) == 6 and all(row["equal"] for row in report["expected"])
    codex = {row["route_id"]: row for row in report["expected"] if row["provider"] == "codex"}
    assert codex[preview["clients"]["claude"]["registration"]["route_id"]]["default_source"] == "policy_default"
    assert codex[preview["clients"]["codex"]["registration"]["route_id"]]["default_source"] == "route_default"
    assert set(codex[preview["clients"]["claude"]["registration"]["route_id"]]["after"]) == {
        "native/native", "read-only/never", "workspace-write/never",
    }
    before = snapshot(home)
    failed, blocked = setup(setup_root, *args)
    assert failed.returncode and "Import and verify" in blocked["error"]
    assert snapshot(home) == before and not root.exists()

    active = root / "policy.toml"
    write(active, report["candidate_toml"])
    checked, current = setup(setup_root, *args, "--dry-run")
    assert checked.returncode == 0 and current["policy_import"]["status"] == "verified", current
    assert current["policy_import"]["active_revision"] == sha256(active.read_bytes()).hexdigest()
    assert len(current["policy_import"]["effective"]) == 6
    assert all(row["equal"] for row in current["policy_import"]["effective"])
    assert snapshot(home) == before


def test_user_setup_ignores_agy_in_preflight_and_migration_without_editing_policy(setup_root):
    home, _, root, _, _ = setup_root
    active = root / "policy.toml"
    legacy_policy = """[permissions.agy]
allowed = ["skip"]
[defaults.agy]
model = 123
[defaults.kimi]
model = "fixture-kimi"
[delegation]
allow = ["agy/retired/model/effort"]
deny = [{provider = "agy", old_value = true}]
[[delegation.roles]]
scenario = "retired"
prefer = ["agy"]
[[delegation.roles]]
scenario = "mixed"
prefer = ["agy", "kimi"]
[routes.old.permissions.agy]
default = "invalid"
"""
    with closing(State(root)):
        write(active, "schema = 1\n" + legacy_policy)
    original = active.read_bytes()
    done, preview = setup(setup_root, "--client", "claude", "--dry-run")
    assert done.returncode == 0, preview
    assert_release_preflight(preview, diagnostics=[IGNORED_AGY])
    assert active.read_bytes() == original

    old_root = root.with_name("old-state")
    write(home / CLIENT_PATHS["claude"], json.dumps({"mcpServers": {"agent_chancery": {
        "command": "./old/bin/chancery", "args": ["serve", "--state-dir", str(old_root)],
    }}}))
    done, preview = setup(setup_root, "--client", "claude", "--dry-run")
    assert done.returncode == 0, preview
    assert_release_preflight(preview, diagnostics=[IGNORED_AGY])
    report = preview["policy_import"]
    assert report["status"] == "requires_migration"
    assert {row["provider"] for row in report["expected"] if row["equal"]} == {"codex", "kimi", "dsh"}
    candidate = report["candidate_toml"]
    assert "agy" not in candidate
    parsed = tomllib.loads(candidate)
    assert parsed["defaults"] == {"kimi": {"model": "fixture-kimi"}}
    assert parsed["routes"]["old"] == {"permissions": {}}
    assert parsed["delegation"] == {
        "allow": [], "deny": [], "roles": [{"scenario": "mixed", "prefer": ["kimi"]}],
    }
    assert active.read_bytes() == original

    # Keep the legacy entries in the approved file and verify it against the
    # filtered candidate, including the route that the old registration needs.
    route_id = preview["clients"]["claude"]["registration"]["route_id"]
    route = parsed["routes"][route_id]["permissions"]
    policy_with_route = original.decode()
    for provider, rule in route.items():
        policy_with_route += (f"\n[routes.{route_id}.permissions.{provider}]\n"
                              f"allowed = {json.dumps(rule['allowed'])}\ndefault = {json.dumps(rule['default'])}\n")
    write(active, policy_with_route)
    supplied = root.with_name("approved.toml")
    write(supplied, candidate)
    done, verified = setup(setup_root, "--client", "claude", "--dry-run", "--policy-file", supplied)
    assert done.returncode == 0, verified
    assert_release_preflight(verified, diagnostics=[IGNORED_AGY])
    report = verified["policy_import"]
    assert report["status"] == "verified"
    assert len(report["effective"]) == 3
    assert all(row["equal"] for row in report["effective"])
    assert "agy" not in report["candidate_toml"]
    assert active.read_text() == policy_with_route

    done, installed = setup(setup_root, "--client", "claude")
    assert done.returncode == 0, installed
    assert_release_preflight(installed, diagnostics=[IGNORED_AGY])
    prewrite = next(json.loads(line)["setup_preview"] for line in done.stderr.splitlines()
                    if line.startswith('{"setup_preview":'))
    assert prewrite["permission_preflight"] == installed["permission_preflight"]
    assert installed["clients"]["claude"]["readback"]["status"] == "passed"
    assert active.read_text() == policy_with_route


def test_custom_launcher_preview_keeps_its_arguments_private(setup_root):
    home, _, _, _, _ = setup_root
    write(home / CLIENT_PATHS["kimi"], '{"mcpServers":{"agent_chancery":{"command":"extra","args":["fixture-secret"]}}}')
    result, preview = setup(setup_root, "--client", "kimi", "--dry-run")
    assert result.returncode == 0, preview
    assert preview["clients"]["kimi"]["status"] == "needs_review"
    assert "fixture-secret" not in result.stdout + result.stderr


def test_user_preview_includes_explicit_projects_legacy_scope_without_editing_the_project(setup_root):
    _, project, root, _, _ = setup_root
    old_root = root.with_name("old-state")
    registration = project / ".mcp.json"
    write(registration, json.dumps({"mcpServers": {"agent_chancery": {
        "command": "./chancery", "args": ["serve", "--state-dir", "../old-state", "--codex-allow-permission", "read-only/never"],
    }}}))
    original = registration.read_bytes()
    result, preview = setup(setup_root, "--client", "claude", "--from-state-dir", old_root, "--dry-run")
    assert result.returncode == 0, preview
    [imported] = preview["project_migration"]
    assert imported["state_dir"] == str(old_root) and imported["route_id"].startswith("claude-project-")
    assert set(row["route_id"] for row in preview["policy_import"]["expected"]) == {imported["route_id"]}
    assert registration.read_bytes() == original and not root.exists()


def test_legacy_rebind_restores_original_flags_and_uses_only_the_independent_root(setup_root):
    home, _, root, install, _ = setup_root
    new_root = root.with_name("new-state")
    path = home / CLIENT_PATHS["claude"]
    write(path, json.dumps({"mcpServers": {"agent_chancery": {
        "type": "stdio", "command": str(install / "bin/chancery"),
        "args": ["serve", "--state-dir", str(new_root), "--caller-family", "claude", "--route-id", "claude-user-id"],
    }}}))
    backup = install / "setup-backups" / "cut.json"
    old_argv = ["serve", "--state-dir", str(root.with_name("old-state")), "--codex-allow-permission", "read-only/never",
                "--codex-allow-permission", "workspace-write/never", "--kimi-permission-mode", "auto"]
    write(backup, json.dumps({"files": [{"path": str(path), "changes": [
        {"registration_existed": True, "prior_fields": [
            {"field": "command", "value": "./chancery", "existed": True},
            {"field": "args", "value": old_argv, "existed": True},
        ]},
    ]}]}))
    opts = ("--client", "claude", "--from-state-dir", new_root, "--legacy-backup", backup)
    before = path.read_bytes()
    result, preview = setup(setup_root, *opts, "--dry-run")
    assert result.returncode == 0 and preview["clients"]["claude"]["status"] == "planned", preview
    assert path.read_bytes() == before and not root.exists()
    result, report = setup(setup_root, *opts)
    assert result.returncode == 0, report
    row = report["clients"]["claude"]
    assert row["readback"]["status"] == "passed" and row["readback"]["route_id"] is None
    actual = RegistrationFile("claude", path).entry()
    assert actual["args"] == ["serve", "--state-dir", str(root), "--caller-family", "claude", *old_argv[3:]]
    assert not new_root.exists()


def test_new_registration_on_migrated_root_needs_an_explicit_policy_binding(setup_root):
    home, _, root, _, _ = setup_root
    write(root / "policy.toml", 'schema = 1\n[routes."legacy-claude".permissions.codex]\n'
          'allowed = ["native/native"]\ndefault = "native/native"\n')
    args = ("--client", "kimi")
    result, preview = setup(setup_root, *args, "--dry-run")
    assert result.returncode == 0, preview
    new_route = preview["clients"]["kimi"]["registration"]["route_id"]
    policy = preview["policy_import"]
    assert policy["new_bindings"] == [new_route]
    assert tomllib.loads(policy["candidate_toml"])["routes"][new_route] == {"permissions": {}}
    result, blocked = setup(setup_root, *args)
    assert result.returncode and "Import and verify" in blocked["error"]
    assert not (home / CLIENT_PATHS["kimi"]).exists()


def test_user_setup_recovers_prior_writes_after_a_later_file_edit_fails(setup_root, monkeypatch):
    home, _, _, install, _ = setup_root
    first, second = home / "first.json", home / "second.json"
    first.write_bytes(b"original")
    plan = user_setup.SetupPlan({})
    plan.planned["codex"] = None
    plan.edit(ConfigEdit(first, b"original", b"updated"))
    plan.edit(ConfigEdit(second, None, b"created"))
    write = user_setup.atomic_write

    def fail_on_second(path, contents, *, expected):
        if path == second:
            raise ProjectError("fixture write failed")
        return write(path, contents, expected=expected)

    monkeypatch.setattr(user_setup, "atomic_write", fail_on_second)
    with pytest.raises(ProjectError, match="fixture write failed"):
        user_setup._apply(install, plan)
    assert first.read_bytes() == b"original" and not second.exists()
    assert plan.report["files_changed"] == plan.report["recovery_pending"] == []
    assert Path(plan.report["backup"]).is_file()


def test_managed_project_setup_follows_stable_command_and_skill(setup_root):
    home, project, root, install, env = setup_root
    command = install / "bin/chancery"
    argv = [command, "setup", "--scope", "project", "--client", "codex", "--project", project,
            "--state-dir", root, "--cc-switch", "no"]

    preview = subprocess.run([*argv, "--dry-run"], cwd=project, env=env, capture_output=True, text=True, timeout=45)
    assert preview.returncode == 0, preview.stderr
    changed = json.loads(preview.stdout)["mcp_registration"]["fields"]
    assert any(row["field"] == "command" and row["after"] == str(command) for row in changed)
    assert not root.exists() and not (project / ".codex/config.toml").exists()

    applied = subprocess.run(argv, cwd=project, env=env, capture_output=True, text=True, timeout=45)
    proof = json.loads(applied.stdout)
    assert applied.returncode == 0 and proof["checks"]["local_self_check"]["status"] == "passed", proof
    entry = RegistrationFile("codex", project / ".codex/config.toml").entry()
    assert entry["command"] == str(command)
    assert entry["args"][:5] == ["serve", "--state-dir", str(root), "--caller-family", "codex"]
    skill = project / SKILL_PATHS["codex"]
    assert skill.readlink() == install / "current/share/skills/agent-chancery"
    inventory = json.loads((install / "registrations.json").read_bytes())
    assert any(row["scope"] == "project" and row["location"] == str(project / ".codex/config.toml") for row in inventory)
    if sys.platform == "darwin":
        hooks = tomllib.loads((project / ".codex/config.toml").read_text())["hooks"]
        assert all(shlex.split(row["command"])[0] == str(command)
                   for groups in hooks.values() for group in groups for row in group["hooks"])

    # Exercise the same saved launchers after switching only current.
    next_release = install / "releases/next"
    shutil.copytree(install / "releases/fixture", next_release)
    (next_release / "bin/chancery").write_text((next_release / "bin/chancery").read_text().replace(
        str(install / "releases/fixture/lib"), str(next_release / "lib")))
    (next_release / "share/skills/agent-chancery/SKILL.md").write_text("next release skill")
    (install / "current").unlink()
    (install / "current").symlink_to("releases/next")
    assert (skill / "SKILL.md").read_text() == "next release skill"
    opened = subprocess.run([entry["command"], *entry["args"]], cwd=project, env=env | entry["env"],
                            input='{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}\n'
                                  '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":'
                                  '{"name":"info","arguments":{"section":"source"}}}\n',
                            capture_output=True, text=True, timeout=15)
    replies = {json.loads(line)["id"]: json.loads(line) for line in opened.stdout.splitlines()}
    assert opened.returncode == 0 and replies[2]["result"]["isError"] is False, opened
    source = json.loads(replies[2]["result"]["content"][0]["text"])
    assert all(Path(row["path"]).is_relative_to(next_release) for row in source["modules"])
