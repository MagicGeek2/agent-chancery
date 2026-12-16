"""Exercise rejection, initialization and backup through the live Mode B CLI."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tarfile
from textwrap import dedent

import pytest

from chancery.state.modeb_schema import FORMAT, SCHEMA_VERSION
from tests.contract.test_hosts import _child_patch
from tests.contract.v024_cases import connect
from tests.contract.v025_cases import cli_json
from test_a_setup import file_snapshot, unsupported_root


def schema(root):
    dbpath = root / "store/state.sqlite3"
    with closing(sqlite3.connect(dbpath.as_uri() + "?mode=ro", uri=True)) as connection:
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        tables = dict(connection.execute("SELECT name,sql FROM sqlite_schema WHERE type='table'"))
    return version, tables


@pytest.mark.parametrize("version", [3, 4])
def test_unsupported_schema_is_rejected_without_changing_the_root(lab, version):
    unsupported_root(lab.root, schema=version)
    before = file_snapshot(lab.root)
    result = lab.cli("serve", "--state-dir", lab.root, input="", timeout=8)
    assert result.returncode != 0 and "only mode-b/1" in result.stderr, result
    assert file_snapshot(lab.root) == before


def test_fresh_schema_creation_is_atomic_when_process_exits_between_create_statements(lab):
    witness = lab.directory / "modeb-ddl-interrupted"
    env = _child_patch(lab, dedent(f"""
        import os
        from pathlib import Path
        import sqlite3

        original = sqlite3.connect

        def stop_between_tables(sql):
            if sql.strip().upper().startswith("CREATE TABLE TASK("):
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
    if (lab.root / "store/state.sqlite3").exists():
        assert schema(lab.root) == (0, {})
    candidate = connect(lab)
    version, tables = schema(lab.root)
    assert version == SCHEMA_VERSION
    assert {"task", "state_meta", "operation", "subscription"} <= tables.keys()
    assert candidate.call("info")["state_root_id"]


def test_fresh_root_backup_restores_inventory_and_corrupt_identity_fails_closed(lab):
    fresh = connect(lab)
    assert fresh.call("info")["state_root_id"]
    assert fresh.close() == 0

    cli_json(lab, "agents", "probe", "--state-dir", lab.root, "--cc-switch", "no")
    backup_dir = lab.directory / "backup"
    backup_dir.mkdir(mode=0o700)
    created = cli_json(lab, "state", "backup", "--state-dir", lab.root, "--backup-dir", backup_dir)
    archive = Path(created["backup"])
    cli_json(lab, "state", "verify", "--backup", archive)
    with tarfile.open(archive, "r:gz") as original:
        manifest = json.load(original.extractfile("manifest.json"))
    assert manifest["generation_format"] == FORMAT
    policy = (lab.root / "policy.toml").read_bytes()
    assert manifest["policy_revision"] == sha256(policy).hexdigest()

    recovered = lab.directory / "restore"
    cli_json(lab, "state", "restore", "--state-dir", recovered, "--backup-dir", backup_dir, "--backup", archive)
    assert (recovered / "policy.toml").read_bytes() == policy
    read = lab.serve(root=recovered)
    report = read.call("info", section="agents")
    assert report["inventory_present"] and report["cc_switch"]["consent"] == "no"
    assert read.close() == 0

    with closing(sqlite3.connect(recovered / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE state_meta SET value='{}' WHERE ns='generation' AND k='identity'")
    fail = lab.cli("serve", "--state-dir", recovered, input="", timeout=8)
    assert fail.returncode != 0 and "generation identity" in fail.stderr, fail
