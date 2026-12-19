from contextlib import closing
import fcntl
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tomllib
from zipfile import ZipFile

import pytest

from chancery.agents import user_setup
from chancery.agents.project import ProjectError
from chancery.agents.user_settings import ConfigEdit, RegistrationFile
from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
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
    subprocess.run(["git", "init", "-q", str(project)], env=env, check=True, capture_output=True)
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
    for name in ("agent-chancery", "chancery-review"):
        shutil.copytree(REPO / "resources/skills" / name, staged / "share/skills" / name)
    (install / "current").symlink_to("releases/fixture")
    return home, project, root, install, env


def setup(sandbox, *args):
    _, project, root, install, env = sandbox
    done = subprocess.run([install / "bin/chancery", "setup", "--scope", "user", "--state-dir", root,
                           "--project", project, *args], cwd=project, env=env, capture_output=True,
                          text=True, timeout=45)
    assert done.stdout, done.stderr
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


def assert_release_preflight(report):
    preflight = report["permission_preflight"]
    assert preflight["status"] == "observed"
    assert set(preflight["permissions"]) == {"codex", "kimi", "dsh", "agy", "grok"}
    assert preflight["permissions"]["agy"]["default"] == "native"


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
    assert set(preview["clients"]) == {*CLIENT_PATHS, "agy"}
    assert all(preview["clients"][client]["status"] == "planned" for client in CLIENT_PATHS)
    assert preview["clients"]["agy"]["status"] == "not_installed"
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
    links = json.loads(backup.read_text())["links"]
    assert len(links) == 8
    assert {Path(edit["path"]) for edit in links} == {
        (home / path).with_name(name) for path in SKILL_PATHS.values() for name in ("agent-chancery", "chancery-review")
    }
    bundled = REPO / "resources/skills/agent-chancery"
    references = [Path("references") / name for name in ("orchestration.md", "setup-and-upgrade.md")]
    state_ids = set()
    for client, relative in CLIENT_PATHS.items():
        readback = report["clients"][client]["readback"]
        state_ids.add(readback["state_root_id"])
        assert readback["status"] == "passed"
        assert readback["entrypoint_sha256"] == sha256((REPO / "src/chancery/cli.py").read_bytes()).hexdigest()
        entry = RegistrationFile(client, home / relative).entry()
        assert entry["command"] == str(install / "bin/chancery")
        assert entry["args"][:5] == ["serve", "--state-dir", str(root), "--caller-family", client]
        assert entry["args"].count("--grok-home") == 1
        assert entry["args"][entry["args"].index("--grok-home") + 1] == str(home / ".grok")
        assert (home / SKILL_PATHS[client]).readlink() == install / "current/share/skills/agent-chancery"
        review = (home / SKILL_PATHS[client]).with_name("chancery-review")
        assert review.readlink() == install / "current/share/skills/chancery-review"
        assert Path(readback["review_skill_source"]) == (review / "SKILL.md").resolve()
        for reference in references:
            assert (home / SKILL_PATHS[client] / reference).read_bytes() == (bundled / reference).read_bytes()
    assert len(state_ids) == 1
    assert "# manual comment" in (home / CLIENT_PATHS["dsh"]).read_text()
    assert "fixture-secret" in (home / CLIENT_PATHS["claude"]).read_text()
    assert len(json.loads((install / "registrations.json").read_text())) == 4
    assert (home / ".claude/settings.json").is_file() and (home / ".codex/hooks.json").is_file()
    again, unchanged = setup(setup_root)
    assert again.returncode == 0 and unchanged["files_changed"] == [], unchanged


def test_second_hosts_review_skill_conflict_blocks_all_user_setup_writes(setup_root):
    home, project, root, install, _ = setup_root
    conflict = (home / SKILL_PATHS["claude"]).with_name("chancery-review")
    write(conflict / "SKILL.md", "custom review skill")
    before = snapshot(home), snapshot(project), snapshot(install)
    args = ("--client", "codex", "--client", "claude")

    done, preview = setup(setup_root, *args, "--dry-run")
    assert done.returncode == 0 and preview["clients"]["codex"]["review_skill"]["status"] == "planned"
    blocked = preview["clients"]["claude"]
    assert blocked["status"] == "needs_review" and "chancery-review" in blocked["reason"]
    assert blocked["skill_conflicts"] == [{"path": str(conflict), "kind": "custom_content", "can_backup": False,
                                           "scope": "user", "primary": True, "skill": "chancery-review"}]

    done, applied = setup(setup_root, *args)
    assert done.returncode == 1 and applied["error"] == "Review the reported user settings before applying setup"
    assert applied["clients"]["claude"] == blocked
    assert not root.exists() and not (install / "setup-backups").exists()
    assert before == (snapshot(home), snapshot(project), snapshot(install))


def test_user_setup_backs_up_an_approved_review_skill(setup_root):
    home, _, _, install, _ = setup_root
    primary = (home / SKILL_PATHS["codex"]).with_name("chancery-review")
    bundled = install / "current/share/skills/chancery-review"
    shutil.copytree(bundled, primary)
    args = ("--client", "codex", "--backup-legacy-skill", primary)

    done, preview = setup(setup_root, *args, "--dry-run")
    assert done.returncode == 0 and preview["skill_backups_planned"] == [str(primary)]
    [conflict] = preview["clients"]["codex"]["skill_conflicts"]
    assert conflict["skill"] == "chancery-review" and conflict["kind"] == "release_copy"
    assert not primary.is_symlink()

    done, applied = setup(setup_root, *args)
    assert done.returncode == 0 and primary.readlink() == bundled, applied
    [backup] = json.loads(Path(applied["backup"]).read_text())["skill_backups"]
    assert backup["path"] == str(primary) and snapshot(Path(backup["backup"])) == snapshot(bundled)


def test_user_setup_previews_active_agy_policy_without_writing(setup_root):
    _, _, root, _, _ = setup_root
    policy = b"""schema = 1
[permissions.agy]
allowed = ["native", "auto-approve"]
default = "auto-approve"

[routes.selected.permissions.agy]
allowed = ["native"]
default = "native"
"""
    with open_state(root) as state:
        publish_policy(state, policy, expected_revision=read_file(root).revision, source="policy_edit")
    before = snapshot(root)
    done, preview = setup(setup_root, "--client", "claude", "--dry-run")
    assert done.returncode == 0, preview
    assert preview["permission_preflight"]["permissions"]["agy"]["default"] == "auto-approve"
    assert snapshot(root) == before


def test_custom_launcher_preview_keeps_its_arguments_private(setup_root):
    home, _, _, _, _ = setup_root
    write(home / CLIENT_PATHS["kimi"], '{"mcpServers":{"agent_chancery":{"command":"extra","args":["fixture-secret"]}}}')
    result, preview = setup(setup_root, "--client", "kimi", "--dry-run")
    assert result.returncode == 0, preview
    assert preview["clients"]["kimi"]["status"] == "needs_review"
    assert "fixture-secret" not in result.stdout + result.stderr


def test_new_registration_on_scoped_policy_needs_an_explicit_binding(setup_root):
    home, _, root, _, _ = setup_root
    policy = b'schema = 1\n[routes."existing-claude".permissions.codex]\nallowed = ["native/native"]\ndefault = "native/native"\n'
    with open_state(root) as state:
        publish_policy(state, policy, expected_revision=read_file(root).revision, source="policy_edit")
    args = ("--client", "kimi")
    result, preview = setup(setup_root, *args, "--dry-run")
    assert result.returncode == 0, preview
    new_route = preview["clients"]["kimi"]["registration"]["route_id"]
    assert preview["unapproved_routes"] == [new_route]
    result, blocked = setup(setup_root, *args)
    assert result.returncode and "Approve the listed routes" in blocked["error"]
    assert not (home / CLIENT_PATHS["kimi"]).exists()

    with open_state(root) as state:
        approved = policy + f'\n[routes."{new_route}".permissions]\n'.encode()
        publish_policy(state, approved, expected_revision=read_file(root).revision, source="policy_edit")
    result, report = setup(setup_root, *args)
    assert result.returncode == 0, report
    assert report["clients"]["kimi"]["readback"]["route_id"] == new_route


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


def assert_verified_copy(path):
    assert path.is_dir() and not path.is_symlink()
    assert (path / "SKILL.md").is_file()
    assert not any(file.is_symlink() for file in path.rglob("*"))
    assert json.loads((path / ".chancery-manifest.json").read_text()) == {
        file.relative_to(path).as_posix(): sha256(file.read_bytes()).hexdigest()
        for file in path.rglob("*.md")
    }


def test_agy_user_setup_preserves_native_settings_and_runs_self_check(setup_root):
    home, project, root, install, env = setup_root
    args = ("--client", "agy")
    programs = project.parent / "agy-only-bin"
    programs.mkdir()
    env["PATH"] = os.pathsep.join((str(programs), os.defpath))
    agy = programs / "agy"
    evidence = project.parent / "agy-probe-clean"
    for key in ("http_proxy", "https_proxy", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS"):
        env.pop(key, None)
    env.update(ANTIGRAVITY_CONVERSATION_ID="synthetic", CLAUDE_TEST_TAG="synthetic",
               AGY_CLI_TEST_TAG="synthetic", ANTHROPIC_TEST_TAG="synthetic",
               SSL_CERT_FILE="/tmp/proxy_cert_entry_fixture.pem", HTTP_PROXY="http://127.0.0.1:53173",
               HTTPS_PROXY="http://127.0.0.1:53173", NO_PROXY="fixture.invalid")
    agy.write_text("#!/bin/sh\nset -eu\nevidence=" + shlex.quote(str(evidence)) + """
printf '%s' started > "$evidence"
[ "$1" = "--version" ]
[ "${ANTIGRAVITY_CONVERSATION_ID+x}${CLAUDE_TEST_TAG+x}${AGY_CLI_TEST_TAG+x}${ANTHROPIC_TEST_TAG+x}" = "" ]
[ "${SSL_CERT_FILE+x}${HTTP_PROXY+x}${HTTPS_PROXY+x}" = "" ]
[ "$NO_PROXY" = "fixture.invalid" ]
printf '%s' clean > "$evidence"
printf '%s\n' '1.5.23'
""")
    agy.chmod(0o700)
    config = home / ".gemini/config/mcp_config.json"
    hooks = config.with_name("hooks.json")
    skill = config.parent / "skills/agent-chancery"
    other = {"mcpServers": {"other": {"command": "fixture", "custom": "retain"}}, "custom": {"retry": 7}}
    write(config, json.dumps(other))
    write(hooks, '{"custom": "existing-hooks"}')
    before = snapshot(home), snapshot(install), snapshot(project)
    done, preview = setup(setup_root, *args, "--dry-run")
    assert done.returncode == 0, preview
    planned = preview["clients"]["agy"]
    [after] = [field["after"] for field in planned["registration"]["fields"] if field["field"] == "args"]
    assert after[:5] == ["serve", "--state-dir", str(root), "--caller-family", "agy"]
    assert after[after.index("--agy-binary") + 1] == str(agy)
    assert planned["hooks"] == {"status": "host_background_task", "changes": []}
    assert (snapshot(home), snapshot(install), snapshot(project)) == before and not root.exists()

    done, report = setup(setup_root, *args)
    assert done.returncode == 0, report
    assert report["clients"]["agy"]["readback"]["status"] == "passed"
    assert evidence.read_text() == "clean"
    for field, path in (("skill", skill), ("review_skill", skill.with_name("chancery-review"))):
        assert report["clients"]["agy"][field]["method"] == "verified_copy"
        assert_verified_copy(path)
    document = json.loads(config.read_text())
    entry = document["mcpServers"]["agent_chancery"]
    assert entry["command"] == str(install / "bin/chancery")
    assert document["custom"] == other["custom"] and document["mcpServers"]["other"] == other["mcpServers"]["other"]
    entry["custom"] = {"retry": 11}
    entry["args"][1:5] = ["--caller-family", "agy", "--state-dir", str(root)]
    write(config, json.dumps(document))
    done, reapplied = setup(setup_root, *args)
    assert done.returncode == 0 and str(config) in reapplied["files_changed"], reapplied
    assert RegistrationFile("agy", config).entry()["custom"] == {"retry": 11}
    assert hooks.read_text() == '{"custom": "existing-hooks"}'
    assert json.loads((install / "registrations.json").read_text())[0]["client"] == "agy"
    assert report["clients"]["agy"]["readback"]["state_root_id"] == report["state_root_id"]


def test_codex_user_setup_backs_up_only_approved_known_skill_conflicts(setup_root):
    home, project, root, install, _ = setup_root
    bundled = install / "current/share/skills/agent-chancery"
    primary = home / SKILL_PATHS["codex"]
    shutil.copytree(bundled, primary)
    source = home / ".codex/skills/agent-chancery"
    source.parent.mkdir(parents=True)
    source.symlink_to(install / "releases/fixture/share/skills/agent-chancery")
    tracked = project / ".agents/skills/agent-chancery"
    shutil.copytree(bundled, tracked)
    subprocess.run(["git", "init", "-q", str(project)], check=True)
    subprocess.run(["git", "-C", str(project), "add", "--", ".agents"], check=True)
    ancestor_skill = project.parent / ".codex/skills/agent-chancery"
    write(ancestor_skill / "SKILL.md", "user-edited")
    before = snapshot(home), snapshot(install), snapshot(project)
    args = ("--client", "codex")
    done, preview = setup(setup_root, *args, "--dry-run")
    assert done.returncode == 0, preview
    rows = {Path(row["path"]): row for row in preview["clients"]["codex"]["skill_conflicts"]}
    assert rows[primary]["kind"] == "release_copy" and rows[primary]["sha256"]
    assert rows[source]["kind"] == "managed_link" and rows[source]["can_backup"]
    assert rows[tracked]["kind"] == "git_tracked" and not rows[tracked]["can_backup"]
    assert rows[ancestor_skill]["kind"] == "custom_content" and not rows[ancestor_skill]["can_backup"]
    done, rejected = setup(setup_root, *args, "--backup-legacy-skill", tracked)
    assert done.returncode == 1 and rejected["skill_backup_rejected"] == [str(tracked)]
    assert before == (snapshot(home), snapshot(install), snapshot(project)) and not root.exists()

    approval = ("--backup-legacy-skill", primary, "--backup-legacy-skill", source)
    done, approved = setup(setup_root, *args, *approval, "--dry-run")
    assert done.returncode == 0 and set(approved["skill_backups_planned"]) == {str(primary), str(source)}
    assert before == (snapshot(home), snapshot(install), snapshot(project))
    done, report = setup(setup_root, *args, *approval)
    assert done.returncode == 0, report
    assert primary.readlink() == bundled and not source.is_symlink()
    assert (tracked / "SKILL.md").is_file() and (ancestor_skill / "SKILL.md").read_text() == "user-edited"
    moved = {Path(row["path"]): Path(row["backup"]) for row in report["skill_backups"]}
    assert all(path.is_relative_to(install / "setup-backups") for path in moved.values())
    assert snapshot(moved[primary]) == snapshot(bundled)
    assert moved[source].readlink() == install / "releases/fixture/share/skills/agent-chancery"
    assert len(json.loads(Path(report["backup"]).read_text())["skill_backups"]) == 2
    done, again = setup(setup_root, *args)
    assert done.returncode == 0 and again["files_changed"] == [], again


def test_skill_backups_restore_in_reverse_order_when_setup_rolls_back(setup_root, monkeypatch):
    from chancery.agents.installation import SkillInventory
    from chancery.release import install_lock

    home, _, _, install, _ = setup_root
    source = install / "current/share/skills/agent-chancery"
    primary, alias = (home / name / "agent-chancery" for name in (".agents/skills", ".codex/skills"))
    shutil.copytree(source, primary)
    alias.parent.mkdir(parents=True)
    alias.symlink_to(source)
    before = snapshot(home)
    failing = home / "fail.json"
    plan = user_setup.SetupPlan({})
    plan.planned["codex"] = None
    skills = SkillInventory(install)
    plan.skill_backups = {path: skills.conflict(path) for path in (primary, alias)}
    plan.links.append(user_setup.LinkEdit(primary, None, str(source)))
    plan.edit(ConfigEdit(failing, None, b"new"))
    atomic_write = user_setup.atomic_write
    rename = Path.rename
    restored = []

    def fail(path, contents, *, expected):
        if path == failing:
            raise ProjectError("fixture failure after backing up skills")
        return atomic_write(path, contents, expected=expected)

    def record_rename(path, destination):
        if destination in (primary, alias):
            restored.append(destination)
        return rename(path, destination)

    monkeypatch.setattr(user_setup, "atomic_write", fail)
    monkeypatch.setattr(Path, "rename", record_rename)
    with install_lock(install), pytest.raises(ProjectError, match="fixture failure"):
        user_setup._apply(install, plan)
    assert snapshot(home) == before
    assert restored == [alias, primary]
    assert plan.report["files_changed"] == plan.report["recovery_pending"] == []


def test_legacy_wheel_and_source_skill_inventories_are_exact(setup_root):
    home, project, _, install, _ = setup_root
    tree = ".agents/skills/agent-chancery"
    exported = subprocess.run(["git", "archive", "--format=zip", "v0.2.6", tree],
                              cwd=REPO, capture_output=True, timeout=10)
    if exported.returncode != 0:
        pytest.skip("The released v0.2.6 tag is absent from this checkout")
    with ZipFile(BytesIO(exported.stdout)) as archive:
        archive.extractall(home)
    source = home / tree
    wheel = home / ".codex/skills/agent-chancery"
    shutil.copytree(source, wheel, ignore=shutil.ignore_patterns("generate.py"))
    tracked = project / tree
    shutil.copytree(source, tracked)
    subprocess.run(["git", "init", "-q", str(project)], check=True, timeout=10)
    subprocess.run(["git", "-C", str(project), "add", "--", tree], check=True, timeout=10)
    done, preview = setup(setup_root, "--client", "codex", "--dry-run")
    assert done.returncode == 0, preview
    conflicts = {row["path"]: row for row in preview["clients"]["codex"]["skill_conflicts"]}
    for entry in (source, wheel):
        assert conflicts[str(entry)]["kind"] == "release_copy" and conflicts[str(entry)]["can_backup"]
    assert conflicts[str(tracked)]["kind"] == "git_tracked" and not conflicts[str(tracked)]["can_backup"]

    (source / "generate.py").write_bytes(b"# locally edited generator\n")
    done, preview = setup(setup_root, "--client", "codex", "--backup-legacy-skill", source, "--dry-run")
    assert done.returncode == 1 and preview["skill_backup_rejected"] == [str(source)]
    conflict = next(row for row in preview["clients"]["codex"]["skill_conflicts"] if row["path"] == str(source))
    assert conflict["kind"] == "custom_content" and not conflict["can_backup"]
    assert (wheel / "SKILL.md").is_file() and (install / "current").is_symlink()


@pytest.mark.parametrize("external_write", [False, True], ids=["preflight-state", "preserve-external-edit"])
def test_final_setup_self_check_runs_under_lock_and_rolls_back(setup_root, monkeypatch, capsys, external_write):
    from chancery import setup as setup_module
    from chancery.cli import main

    home, project, root, install, env = setup_root
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    agy = project.parent / "bin/agy"
    agy.write_text("#!/bin/sh\nexit 0\n")
    agy.chmod(0o700)
    legacy = home / ".gemini/config/skills/agent-chancery"
    review_skill = legacy.with_name("chancery-review")
    config = home / ".gemini/config/mcp_config.json"
    original = '{"mcpServers": {}, "ordinary": "original"}'
    external = '{"mcpServers": {}, "ordinary": "external"}'
    shutil.copytree(install / "current/share/skills/agent-chancery", legacy)
    write(config, original)
    before = snapshot(home)

    def fail(entry, _project, client, *args, **kwargs):
        assert client == "agy" and Path(entry["command"]) == install / "bin/chancery"
        assert_verified_copy(legacy)
        assert_verified_copy(review_skill)
        assert config.read_text() != original
        fd = os.open(install, os.O_RDONLY)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        finally:
            os.close(fd)
        if external_write:
            config.write_text(external)
        raise ProjectError("fixture final self-check failed")

    monkeypatch.setattr(setup_module, "self_check", fail)
    code = main(["setup", "--scope", "user", "--client", "agy", "--install-dir", str(install),
                 "--state-dir", str(root), "--project", str(project), "--backup-legacy-skill", str(legacy)])
    report = json.loads(capsys.readouterr().out)
    assert code == 1 and report["clients"]["agy"]["status"] == "readback_failed", report
    assert report["clients"]["agy"]["readback"]["reason"] == "fixture final self-check failed"
    assert not (install / "registrations.json").exists()
    assert not os.path.lexists(review_skill)
    assert report["skill_backups"] == [] and not legacy.is_symlink()
    if external_write:
        assert config.read_text() == external
        before[config.relative_to(home).as_posix()] = sha256(external.encode()).hexdigest()
        assert report["recovery_pending"] == report["files_changed"] == [str(config)]
    else:
        assert report["recovery_pending"] == report["files_changed"] == []
    assert snapshot(home) == before
