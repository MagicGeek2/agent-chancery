"""Pinned writers and isolated migrations for state compatibility tests."""

from contextlib import contextmanager
from io import BytesIO
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
from zipfile import ZipFile

import pytest

from chancery.state.policy_file import INITIAL_POLICY


V025_COMMIT = "1a40ae30c33fd035c72ad1bc6a85c358f9b72b66"
V027_COMMIT = "cfdb77e1cc8ac4c0827885b312136d416ec08098"


def require_pre_public_release(commit, *, cwd, env):
    result = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}"],
        cwd=cwd, env=env, capture_output=True, timeout=15,
    )
    if result.returncode == 1:
        pytest.skip("需要 v0.2.4 之前的发布提交，公开仓库不含这段历史")
    result.check_returncode()


def _archived_command(tmp_path_factory, name, commit):
    source = tmp_path_factory.mktemp(name)
    export = subprocess.run(
        ["git", "archive", "--format=zip", commit, "src/chancery"],
        cwd=Path(__file__).resolve().parents[2],
        env=os.environ | {"GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"},
        check=True, capture_output=True, timeout=15,
    )
    with ZipFile(BytesIO(export.stdout)) as archive:
        archive.extractall(source)
    command = source / f"chancery-{name}"
    # Keep fault injection through sitecustomize available to the archived writer.
    command.write_text(
        "#!/bin/sh\nexport PYTHONPATH=" + shlex.quote(str(source / "src"))
        + '${PYTHONPATH:+":$PYTHONPATH"}\nexec '
        + shlex.quote(sys.executable) + ' -B -m chancery.cli "$@"\n', encoding="utf-8",
    )
    command.chmod(0o700)
    return command


@pytest.fixture(scope="session")
def v025_command(tmp_path_factory):
    return _archived_command(tmp_path_factory, "v025", V025_COMMIT)


@pytest.fixture(scope="session")
def v027_command(tmp_path_factory):
    return _archived_command(tmp_path_factory, "v027", V027_COMMIT)


@contextmanager
def use_command(lab, command):
    current = lab.command
    lab.command = command
    try:
        yield
    finally:
        lab.command = current


@pytest.fixture
def schema3_writer(lab, v025_command):
    """Run the historical same-root lanes and expose the active CLI separately."""
    current = lab.command
    with use_command(lab, v025_command):
        yield current


def migrate_to_schema4(lab, v025_command):
    """Activate a new root through the current CLI in a test-only installation."""
    with use_command(lab, v025_command):
        legacy = lab.cli("serve", "--state-dir", lab.root, input="")
    assert legacy.returncode == 0, legacy.stderr

    install = lab.directory / "migration-install"
    for version, executable in (("v0.2.5", v025_command), ("v0.2.6", lab.command)):
        bin_dir = install / "releases" / version / "bin"
        bin_dir.mkdir(parents=True, mode=0o700)
        (bin_dir / "python").symlink_to(sys.executable)
        (bin_dir / "chancery").symlink_to(executable)
    (install / "current").symlink_to("releases/v0.2.5")
    policy = lab.directory / "migration-policy.toml"
    policy.write_bytes(INITIAL_POLICY)
    target = lab.directory / "schema4"
    run = lab.cli("state", "migrate", "--state-dir", lab.root, "--target-state-dir", target,
                  "--backup-dir", lab.directory / "migration-backups", "--install-dir", install,
                  "--release", "v0.2.6", "--policy-file", policy)
    assert run.returncode == 0, (run.stdout, run.stderr)
    report = json.loads(run.stdout)
    assert report["status"] == "activated" and report["target"]["schema_version"] == 4
    assert (install / "current").readlink() == Path("releases/v0.2.6")
    return target
