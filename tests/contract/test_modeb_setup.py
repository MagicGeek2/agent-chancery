"""Exercise Mode B setup through the project and managed user entry points."""

import fcntl
import os

import pytest

from chancery.agents.user_settings import RegistrationFile
from chancery.common import fingerprint
from chancery.state.classify import MODEB_FORMAT, classify_root
from chancery.state.generation import open_state
from chancery.state.modeb_schema import read_meta

from test_a_setup import cli as project_cli, file_snapshot
from test_v026_user_setup import setup, setup_root, snapshot


@pytest.mark.parametrize("existing", [False, True])
def test_modeb_project_setup_previews_and_installs(setup_root, existing):
    home, project, root, install, env = setup_root
    env.pop("CHANCERY_INSTALL_DIR", None)
    env.pop("CHANCERY_CALLEE_SUBPROCESS", None)
    settings = {
        "cc_switch_consent": "yes", "consent_at": "2026-01-01T00:00:00Z",
        "managed_paths": {"unrelated": "/opt/fixture/bin"}, "cc_switch_versions": [{"app_version": "4.1.0"}],
    }
    if existing:
        with open_state(root) as state, state.write() as tx:
            tx.put_meta("inventory", "config/settings", {"v": 1, "observed_us": 1767225600000000, "settings": settings})
    args = ("setup", "--scope", "project", "--client", "codex", "--state-dir", root, "--install-dir", install)
    if not existing:
        args += ("--cc-switch", "no")
    before = tuple(file_snapshot(path) for path in (home, project, root, install))
    done, preview = project_cli(project, env, *args, "--dry-run")
    assert done.returncode == 0, (preview, done.stderr)
    assert preview["generation_format"] == MODEB_FORMAT and preview["files_changed"] == []
    assert preview["permission_preflight"]["status"] == ("observed" if existing else "planned")
    agy = preview["permission_preflight"]["permissions"]["agy"]
    assert (agy["default"], agy["source"]) == ("native", "policy_default")
    assert preview["mcp_registration"]["status"] == "planned"
    assert tuple(file_snapshot(path) for path in (home, project, root, install)) == before
    assert root.exists() == existing

    done, applied = project_cli(project, env, *args)
    assert done.returncode == 0, (applied, done.stderr)
    generation = classify_root(root)
    assert generation.kind == MODEB_FORMAT
    assert applied["checks"]["local_self_check"]["status"] == "passed"
    assert applied["state_root_id"] == applied["checks"]["local_self_check"]["state_root_id"] == generation.state_root_id
    location = project / ".codex/config.toml"
    entry = RegistrationFile("codex", location).entry()
    assert entry["command"] == str(install / "bin/chancery") and str(root) in entry["args"]
    key = fingerprint([str(project), "codex"])
    with open_state(root) as state, state.read() as db:
        saved = read_meta(db, "inventory", "config/settings")["settings"]
        assert saved["managed_paths"][key] == entry["env"]["PATH"]
        if existing:
            assert saved == settings | {"managed_paths": settings["managed_paths"] | {key: entry["env"]["PATH"]}}
        else:
            assert saved["cc_switch_consent"] == "no" and saved["consent_at"]
    assert (project / ".agents/skills/agent-chancery/SKILL.md").is_file()

    previous = location.read_text().replace('"serve",', '"serve", "--state-generation", "mode-b/1",', 1)
    location.write_text(previous)
    done, refreshed = project_cli(project, env, *args)
    assert done.returncode == 0 and refreshed["checks"]["local_self_check"]["status"] == "passed", (refreshed, done.stderr)
    assert "--state-generation" not in RegistrationFile("codex", location).entry()["args"]

    done, repeated = project_cli(project, env, *args)
    assert done.returncode == 0 and repeated["files_changed"] == [], (repeated, done.stderr)


def test_user_setup_initializes_modeb_and_verifies_the_service(setup_root):
    home, project, root, install, env = setup_root
    env.pop("CHANCERY_CALLEE_SUBPROCESS", None)
    args = ("--client", "codex")
    before = tuple(snapshot(path) for path in (home, project, install))
    done, preview = setup(setup_root, *args, "--dry-run")
    assert done.returncode == 0, (preview, done.stderr)
    assert preview["generation_format"] == MODEB_FORMAT
    assert preview["clients"]["codex"]["status"] == "planned"
    agy = preview["permission_preflight"]["permissions"]["agy"]
    assert (agy["default"], agy["source"]) == ("native", "policy_default")
    assert not root.exists() and tuple(snapshot(path) for path in (home, project, install)) == before

    done, applied = setup(setup_root, *args)
    assert done.returncode == 0, (applied, done.stderr)
    readback = applied["clients"]["codex"]["readback"]
    assert readback["status"] == "passed" and readback["policy_readback"]["status"] == "observed"
    generation = classify_root(root)
    assert generation.generation_format == MODEB_FORMAT and generation.state_root_id == readback["state_root_id"]
    assert applied["state_root_id"] == generation.state_root_id
    assert (home / ".agents/skills/agent-chancery/SKILL.md").is_file()
    done, repeated = setup(setup_root, "--client", "codex")
    assert done.returncode == 0 and repeated["files_changed"] == [], (repeated, done.stderr)


def test_record_project_registration_locks_the_installation(setup_root, monkeypatch):
    from chancery import setup as setup_module

    _, project, root, install, _ = setup_root
    location = project / ".codex/config.toml"
    atomic_write = setup_module.atomic_write

    def check_lock(*args, **kwargs):
        fd = os.open(install, os.O_RDONLY | os.O_DIRECTORY)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)
        return atomic_write(*args, **kwargs)

    monkeypatch.setattr(setup_module, "atomic_write", check_lock)
    setup_module._record_project_registration(install, "codex", location, root)
    assert setup_module._registration_inventory(install)["registrations"] == [
        {"client": "codex", "scope": "project", "location": str(location), "state_dir": str(root)},
    ]
