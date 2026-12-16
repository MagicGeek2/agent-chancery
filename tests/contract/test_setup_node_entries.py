"""Exercise setup with private nvm trees and the real managed CLI entry."""

import json
import os
from pathlib import Path
import shlex
import subprocess
import sys

import pytest

from chancery.agents.user_setup import _user_entry
from chancery.agents.user_settings import RegistrationFile
from chancery.setup import _prepare_routes

from test_v026_user_setup import CLIENT_PATHS, setup, setup_root, snapshot, write


HOSTS = CLIENT_PATHS | {"agy": ".gemini/config/mcp_config.json"}
COMMANDS = ("codex", "dsh")


def executable(path, body):
    write(path, body)
    path.chmod(0o700)
    return path


def version_bin(home, version):
    directory = home / ".nvm/versions/node" / version / "bin"
    executable(directory / "node", "#!/bin/sh\nexec " + shlex.quote(sys.executable) + ' "$@"\n')
    for name in COMMANDS:
        executable(directory / name, f"#!/usr/bin/env node\nprint('{name} {version[1:]}')\n")
    return directory


def link_commands(stable, target):
    stable.mkdir(parents=True, exist_ok=True)
    for name in (*COMMANDS, "node"):
        link = stable / name
        if link.is_symlink():
            link.unlink()
        link.symlink_to(target / name)


def assert_stable(entry, stable, *, queue):
    args = entry["args"]
    assert ".nvm/" not in json.dumps(entry)
    assert ("--codex-queue-binary" in args) == queue
    names = (*COMMANDS, "codex-queue") if queue else COMMANDS
    for name in names:
        flag = f"--{name}-binary"
        assert args.count(flag) == 1
        assert args[args.index(flag) + 1] == str(stable / name.removesuffix("-queue"))


def test_managed_upgrade_replaces_only_versioned_node_entries_and_survives_retarget(setup_root):
    home, project, root, install, env = setup_root
    old = version_bin(home, "v25.4.0")
    stable = home / ".local/bin"
    env["PATH"] = str(old) + os.pathsep + env["PATH"]
    executable(project.parent / "bin/agy", "#!/bin/sh\necho '1.5.23'\n")
    initial, report = setup(setup_root)
    assert initial.returncode == 0, report
    before = {}
    for client, location in HOSTS.items():
        before[client] = RegistrationFile(client, home / location).entry()
        for name in COMMANDS:
            assert str(old / name) in before[client]["args"]
        assert str(old) in before[client]["env"]["PATH"].split(os.pathsep)

    # PATH still prefers the old version and doesn't include the stable links.
    link_commands(stable, old)
    original = snapshot(home), snapshot(install), snapshot(project)
    dry, plan = setup(setup_root, "--dry-run")
    assert dry.returncode == 0, plan
    assert original == (snapshot(home), snapshot(install), snapshot(project))
    for client in HOSTS:
        fields = plan["clients"][client]["registration"]["fields"]
        updated = {item["field"]: item["after"] for item in fields}
        assert set(updated) == {"args", "env.PATH"}
        assert_stable(updated, stable, queue=client == "codex")

    applied, result = setup(setup_root)
    assert applied.returncode == 0, result
    backups = {row["path"]: row for row in json.loads(Path(result["backup"]).read_text())["files"]}
    for client, location in HOSTS.items():
        assert result["clients"][client]["readback"]["status"] == "passed"
        fields = backups[str(home / location)]["changes"][0]["prior_fields"]
        assert {item["field"]: item["value"] for item in fields} == {
            "args": before[client]["args"], "env.PATH": before[client]["env"]["PATH"],
        }
        saved = RegistrationFile(client, home / location).entry()
        assert_stable(saved, stable, queue=client == "codex")
        assert saved["command"] == before[client]["command"]
        assert saved["args"][:5] == before[client]["args"][:5]

    link_commands(stable, version_bin(home, "v26.15.0"))
    old.rename(old.with_name("retired"))
    for name in COMMANDS:
        args = saved["args"]
        command = args[args.index(f"--{name}-binary") + 1]
        done = subprocess.run([command, "--version"], env=saved["env"], text=True,
                              check=True, capture_output=True, timeout=10)
        assert done.stdout.strip() == f"{name} 26.15.0"
    again, unchanged = setup(setup_root)
    assert again.returncode == 0 and unchanged["files_changed"] == [], unchanged


def test_new_project_uses_stable_paths_including_desktop_queue(setup_root):
    home, project, root, install, env = setup_root
    old = version_bin(home, "v25.4.0")
    stable = home / ".local/bin"
    link_commands(stable, old)
    env["PATH"] = os.pathsep.join((str(old), str(stable), env["PATH"]))
    argv = [install / "bin/chancery", "setup", "--scope", "project", "--client", "codex",
            "--project", project, "--state-dir", root, "--cc-switch", "no"]
    config = project / CLIENT_PATHS["codex"]
    dry = subprocess.run([*argv, "--dry-run"], cwd=project, env=env, capture_output=True, text=True, timeout=45)
    assert dry.returncode == 0 and not root.exists() and not config.exists(), dry.stderr
    fields = json.loads(dry.stdout)["mcp_registration"]["fields"]
    assert_stable({item["field"]: item["after"] for item in fields}, stable, queue=sys.platform == "darwin")
    applied = subprocess.run(argv, cwd=project, env=env, capture_output=True, text=True, timeout=45)
    assert applied.returncode == 0, applied.stderr
    assert json.loads(applied.stdout)["checks"]["local_self_check"]["status"] == "passed"
    assert_stable(RegistrationFile("codex", config).entry(), stable, queue=sys.platform == "darwin")


@pytest.mark.parametrize("kind", ["missing", "broken", "directory", "nonexecutable", "stable", "custom", "off_path"])
def test_setup_chooses_only_usable_stable_entries_without_replacing_custom_commands(tmp_path, monkeypatch, kind):
    home, project, root = (tmp_path / name for name in ("home", "project", "state"))
    project.mkdir()
    monkeypatch.setenv("HOME", str(home))
    old = version_bin(home, "v25.4.0")
    stable = home / ".local/bin"
    stable.mkdir(parents=True)
    expected = old
    first = old
    for name in COMMANDS:
        link = stable / name
        if kind == "directory":
            link.mkdir()
        elif kind == "nonexecutable":
            write(link, "#!/bin/sh\nexit 1\n")
        elif kind == "broken":
            link.symlink_to(home / "missing")
        elif kind in {"custom", "off_path", "stable"}:
            link.symlink_to(old / name)
            expected = stable
            if kind == "custom":
                first = expected = home / "my-tools"
                executable(first / name, "#!/bin/sh\nexit 0\n")
            if kind == "off_path":
                first = home / "empty"
    monkeypatch.setenv("PATH", str(first))
    routes, _, _, _ = _prepare_routes(project, root)
    assert {routes[name].path for name in COMMANDS} == {str(expected / name) for name in COMMANDS}
    assert routes["kimi"].path == str(root / ".missing-programs/kimi")
    assert not root.exists()


@pytest.mark.parametrize("custom", [False, True])
def test_user_replans_missing_nvm_version_but_keeps_custom_queue_and_environment(tmp_path, monkeypatch, custom):
    home, root = tmp_path / "home", tmp_path / "state"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("NVM_DIR", str(home / "custom-nvm"))
    old = home / "custom-nvm/versions/node/v25.4.0/bin"
    stable = home / ".local/bin"
    for name in COMMANDS:
        executable(stable / name, "#!/bin/sh\nexit 0\n")
    monkeypatch.setenv("PATH", os.defpath)
    routes, _, _, planned = _prepare_routes(tmp_path, root)
    previous = os.pathsep.join((str(old), "/usr/bin", "/bin", "/usr/sbin", "/sbin"))
    if custom:
        previous = str(home / "extras") + os.pathsep + previous
    queue = str(home / "custom-launcher/codex")
    dsh = str(tmp_path / "other/.nvm/versions/node/v25.4.0/bin/dsh")
    old_entry = {
        "command": "chancery",
        "args": ["serve", "--codex-binary=" + str(old / "codex"), "--codex-queue-binary", queue,
                 "--dsh-binary", dsh, "--codex-home", str(old / "codex")],
        "env": {"PATH": previous, "KEEP": "fixture"},
    }
    assert not old.exists()
    updated = _user_entry("codex", old_entry, root, "chancery", routes, planned,
                          "codex-user", True)
    args = updated["args"]
    assert args[args.index("--codex-binary") + 1] == str(stable / "codex")
    assert args[args.index("--codex-home") + 1] == str(old / "codex")
    assert args[args.index("--codex-queue-binary") + 1] == queue
    assert args[args.index("--dsh-binary") + 1] == dsh
    assert updated["env"] == {"PATH": previous if custom else previous.split(os.pathsep, 1)[1], "KEEP": "fixture"}
    assert old_entry["env"]["PATH"] == previous


def test_user_refreshes_only_generated_node_path_when_commands_are_already_stable(tmp_path, monkeypatch):
    home, root = tmp_path / "home", tmp_path / "state"
    monkeypatch.setenv("HOME", str(home))
    old = version_bin(home, "v25.4.0")
    stable = home / ".local/bin"
    link_commands(stable, old)
    monkeypatch.setenv("PATH", os.pathsep.join((str(old), os.defpath)))
    routes, _, _, planned = _prepare_routes(tmp_path, root)
    assert planned.split(os.pathsep)[0] == str(stable)
    entry = _user_entry("codex", None, root, "chancery", routes, planned, None, True)
    assert_stable(entry, stable, queue=True)
    entry["env"]["PATH"] = planned.replace(str(stable), str(old))
    updated = _user_entry("codex", entry, root, "chancery", routes, planned, None, True)
    assert updated == entry | {"env": {"PATH": planned}}
    assert not root.exists()
