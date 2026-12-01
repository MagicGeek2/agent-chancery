"""§1.2: use differently installed generations on the same isolated state root."""

from contextlib import closing
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys
import tarfile
from textwrap import dedent

import pytest

from tests.contract.mcp_cases import pages
from tests.contract.test_hosts import _child_patch
from tests.contract.v024_cases import complete_acp, connect, plan_acp
from tests.contract.v025_cases import cli_json


BASELINE = "8cb83d28"


@pytest.fixture
def original_command(lab):
    source = lab.directory / "original"
    source.mkdir()
    repo = Path(__file__).resolve().parents[2]
    with BytesIO(subprocess.run(["git", "archive", BASELINE, "src"], cwd=repo, check=True,
                                stdout=subprocess.PIPE, timeout=15).stdout) as contents:
        with tarfile.open(fileobj=contents) as archive:
            for member in archive:
                if member.isfile():
                    target = Path(member.name)
                    assert target.parts[:2] == ("src", "chancery") and ".." not in target.parts
                    output = source / target
                    output.parent.mkdir(parents=True, exist_ok=True)
                    output.write_bytes(archive.extractfile(member).read())
    entry = source / "chancery-v024"
    entry.write_text("#!/bin/sh\nexport PYTHONPATH=" + shlex.quote(str(source / "src")) + "\nexec "
                     + shlex.quote(sys.executable) + ' -S -B -m chancery.cli "$@"\n')
    entry.chmod(0o700)
    return entry


def need_inventory_command(lab):
    features = lab.cli("--help")
    assert "agents" in features.stdout, "the product lacks the v0.2.5 agents CLI"


def schema(root):
    dbpath = root / "store/state.sqlite3"
    with closing(sqlite3.connect(dbpath.as_uri() + "?mode=ro", uri=True)) as connection:
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        tables = dict(connection.execute("SELECT name,sql FROM sqlite_schema WHERE type='table'"))
    return version, tables


def extension_identity(root):
    dbpath = root / "store/state.sqlite3"
    with closing(sqlite3.connect(dbpath.as_uri() + "?mode=ro", uri=True)) as connection:
        return connection.execute("SELECT version,state_root_id FROM v025_settings").fetchone()


def seed_old(lab, original_command):
    candidate = lab.command
    lab.command = original_command
    try:
        mcp = connect(lab)
        plan_acp(lab, "dsh", "History from v0.2.4", answer="Retained history")
        _, head = complete_acp(mcp, lab, "dsh", key="old-state", instruction="History from v0.2.4")
    finally:
        lab.command = candidate
    return mcp, head


def test_healthy_legacy_root_is_readable_only_by_the_matching_program(lab, original_command):
    owner, existing = seed_old(lab, original_command)
    version, previous = schema(lab.root)
    assert version == 3 and "v025_settings" not in previous
    blocked = lab.cli("serve", "--state-dir", lab.root, input="", timeout=8)
    assert blocked.returncode != 0 and "explicit state migrate" in blocked.stderr, blocked
    assert schema(lab.root) == (version, previous)
    assert owner.close() == 0
    stopped = lab.cli("serve", "--state-dir", lab.root, input="", timeout=8)
    assert stopped.returncode != 0 and "explicit state migrate" in stopped.stderr, stopped
    candidate = lab.command
    lab.command = original_command
    try:
        peer = connect(lab)
    finally:
        lab.command = candidate
    args = {"task_id": existing["task_id"], "turn_id": existing["turn_id"]}
    assert pages(peer, "result", **args)[1] == "Retained history"
    assert peer.close() == 0
    assert schema(lab.root) == (version, previous)


def test_fresh_schema_creation_is_atomic_when_process_exits_between_create_statements(lab):
    witness = lab.directory / "v026-ddl-interrupted"
    env = _child_patch(lab, dedent(f"""
        import os
        from pathlib import Path
        import sqlite3

        original = sqlite3.connect
        entered = 0

        def stop_between_tables(sql):
            global entered
            if sql.strip().upper().startswith("CREATE TABLE V026_"):
                entered += 1
                if entered == 2:
                    Path({str(witness)!r}).write_text(sql)
                    os._exit(78)

        def traced_connect(*args, **kwargs):
            connection = original(*args, **kwargs)
            connection.set_trace_callback(stop_between_tables)
            return connection

        sqlite3.connect = traced_connect
    """))
    cut = lab.cli("serve", "--state-dir", lab.root, env=env, input="", timeout=8)
    assert cut.returncode == 78 and witness.is_file(), ("DDL boundary was not reached", cut)
    assert schema(lab.root) == (0, {})
    candidate = connect(lab)
    version, tables = schema(lab.root)
    assert version == 4
    assert {"task", "v025_settings", "v026_operation", "v026_subscription"} <= tables.keys()
    release, identity = extension_identity(lab.root)
    assert release == 1
    assert identity and candidate.call("info")["state_root_id"] == identity


def test_fresh_root_backup_restores_new_records_and_corrupt_extension_fails_closed(lab):
    need_inventory_command(lab)
    fresh = connect(lab)
    discover = fresh.call("info")
    assert discover.get("state_root_id")
    assert extension_identity(lab.root)[0] == 1
    assert fresh.close() == 0
    # The consent state is written through the supported CLI.
    cli_json(lab, "agents", "probe", "--state-dir", lab.root, "--cc-switch", "no")
    backup_dir = lab.directory / "backup"
    backup_dir.mkdir(mode=0o700)
    created = cli_json(lab, "state", "backup", "--state-dir", lab.root, "--backup-dir", backup_dir)
    archive = Path(created["backup"])
    cli_json(lab, "state", "verify", "--backup", archive)
    with tarfile.open(archive, "r:gz") as original:
        manifest = json.load(original.extractfile("manifest.json"))
    assert (manifest["format_version"], manifest["schema_version"]) == (1, 4)
    policy = (lab.root / "policy.toml").read_bytes()
    assert manifest["policy"]["sha256"] == sha256(policy).hexdigest()
    recovered = lab.directory / "restore"
    cli_json(lab, "state", "restore", "--state-dir", recovered, "--backup-dir", backup_dir, "--backup", archive)
    assert (recovered / "policy.toml").read_bytes() == policy
    read = lab.serve(root=recovered)
    report = read.call("info", section="agents")
    assert report["inventory_present"] and report["cc_switch"]["consent"] == "no"
    assert read.close() == 0

    # This is a corrupt copy of the extension, not a missing extension.
    with closing(sqlite3.connect(recovered / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE v025_settings SET version=777")
    fail = lab.cli("serve", "--state-dir", recovered, input="", timeout=8)
    assert fail.returncode != 0 and "v025" in fail.stderr and "version" in fail.stderr.lower(), fail
