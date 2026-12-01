"""v025 extension durability, shared opening and upgrade regressions."""

from contextlib import closing
import fcntl
import json
import os
import sqlite3
import subprocess
import sys

import pytest

from chancery.cli import main
from chancery.state import SCHEMA_VERSION, STATE_IN_USE, State, StateError
from chancery.state.v025_extension import VERSION, _SCHEMA, metadata


@pytest.fixture
def old_root(tmp_path):
    root = tmp_path / "state"
    with closing(State(root)) as state, state.write() as db:
        for name, definition in reversed(list(_SCHEMA.items())):
            kind = definition.split()[1]
            db.execute(f"DROP {kind} {name}")
    return root


def test_v025_installs_on_a_new_root(tmp_path):
    root = tmp_path / "root"
    with closing(State(root)) as first, first.read() as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        assert db.execute("SELECT count(*) FROM sqlite_schema WHERE name LIKE 'v025_%' AND type='table'").fetchone()[0] == 6
        assert metadata(db)["version"] == VERSION
        assert metadata(db)["inventory_created_at"] is None
        with closing(State(root)) as second:
            assert second.state_root_id == first.state_root_id


@pytest.mark.parametrize("mode", [fcntl.LOCK_SH, fcntl.LOCK_EX])
def test_v025_does_not_wait_forever_for_a_busy_old_root(old_root, mode):
    lock = old_root / "locks" / "maintenance.lock"
    with lock.open("rb") as stream:
        fcntl.flock(stream, mode)
        with pytest.raises(StateError, match=STATE_IN_USE):
            State(old_root, timeout=0.05)
    with closing(State(old_root)) as state, state.read() as db:
        assert metadata(db) is not None


def test_v025_recovers_a_killed_install_transaction(old_root):
    script = """
import os, signal, sys
from chancery.state import State
from chancery.state import v025_extension as extension

def interrupt_after_one_table(db, **kwargs):
    db.execute(next(iter(extension._SCHEMA_V026.values())))
    os.kill(os.getpid(), signal.SIGKILL)

extension.initialize = interrupt_after_one_table
State(sys.argv[1])
"""
    result = subprocess.run([sys.executable, "-c", script, str(old_root)], capture_output=True, timeout=10)
    assert result.returncode == -9, result.stderr
    with closing(sqlite3.connect(old_root / "store" / "state.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM sqlite_schema WHERE name LIKE 'v025_%'").fetchone()[0] == 0
    with closing(State(old_root)) as state, state.read() as db:
        assert metadata(db)["version"] == VERSION
        assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION


def test_v025_partial_extension_is_an_error(tmp_path):
    root = tmp_path / "partial"
    with closing(State(root)) as state, state.write() as db:
        db.execute("DROP TABLE v025_steer")
    with pytest.raises(StateError, match="Incomplete or invalid v025"):
        State(root)


def test_restoring_an_archive_into_a_new_root_gets_a_distinct_id(tmp_path, capsys):
    origin, target, backups = (tmp_path / name for name in ("origin", "target", "backups"))
    with closing(State(origin)) as state:
        original = state.state_root_id
        with state.write() as db:
            db.execute("UPDATE v025_settings SET inventory_created_at='made',last_probe_at='made'")
    assert main(["state", "backup", "--state-dir", str(origin), "--backup-dir", str(backups)]) == 0
    archive = json.loads(capsys.readouterr().out)["backup"]
    assert main(["state", "verify", "--backup", archive]) == 0
    assert main(["state", "restore", "--state-dir", str(target), "--backup", archive]) == 0
    with closing(State(target)) as state, state.read() as db:
        assert state.state_root_id != original
        assert metadata(db)["inventory_created_at"] == "made"


def test_caller_and_wake_rows_keep_the_declared_keys(tmp_path):
    with closing(State(tmp_path / "state")) as state, state.write() as db:
        db.execute("INSERT INTO v025_caller_session(kind,ref,source,observed_at) VALUES ('task','t','connection','now')")
        db.execute("INSERT INTO v025_caller_session(kind,ref,source,observed_at) "
                   "VALUES ('connection','t','process_env','now')")
        db.execute("INSERT INTO v025_wake_plan(ticket,task_id,operation_id,provider,host_session,progress_due_at) "
                   "VALUES ('ticket','t','op','codex','s','later')")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("INSERT INTO v025_wake_plan(ticket,task_id,operation_id,provider,host_session,progress_due_at) "
                       "VALUES ('duplicate','t','op','codex','s','later')")
        assert db.execute("SELECT ref FROM v025_caller_session WHERE kind='task' AND session_id IS NULL").fetchone()[0] == "t"
        assert db.execute("SELECT ticket FROM v025_wake_plan WHERE host_session='s' AND closed_at IS NULL").fetchone()[0] == "ticket"
