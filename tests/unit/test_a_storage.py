"""Persistence, ownership and artifact path regressions for the core store."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import sqlite3
import stat
import subprocess
import sys
from time import monotonic
import os

import pytest

from chancery.common import ToolError
from chancery.state import StateError, artifact, modeb_schema
from chancery.state.generation import open_state
from chancery.state.modeb_store import ModeBError
from tests.fixtures.modeb_tasks import recorded_task


@pytest.fixture
def state(tmp_path):
    with open_state(tmp_path / "state") as store:
        yield store


def test_schema_rolls_back_both_components_on_failed_bootstrap(tmp_path, monkeypatch):
    root = tmp_path / "state"
    def interrupt(db):
        db.execute("CREATE TABLE interrupted(id INTEGER)")
        raise RuntimeError("interrupted bootstrap")
    with monkeypatch.context() as patch:
        patch.setattr(modeb_schema, "_install_ddl", interrupt)
        with pytest.raises(RuntimeError, match="interrupted bootstrap"):
            open_state(root)
    assert not list(root.iterdir())
    with open_state(root) as store, store.read() as db:
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='interrupted'").fetchall()
        assert modeb_schema.read_meta(db, "policy", "current")["revision"]


def test_initialized_root_uses_private_modes_wal_foreign_keys_and_application_id(state):
    with state.write() as tx:
        db = tx._db
        assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
        assert db.execute("PRAGMA application_id").fetchone()[0] == modeb_schema.APPLICATION_ID
        assert db.execute("PRAGMA user_version").fetchone()[0] == modeb_schema.SCHEMA_VERSION
        for path in (state.root, *state.root.rglob("*")):
            assert stat.S_IMODE(path.stat().st_mode) == (0o700 if path.is_dir() else 0o600), path


def test_read_snapshot_refuses_writes_and_failed_write_rolls_back(state):
    with state.read() as reader:
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            reader.execute("DELETE FROM state_meta WHERE ns='policy'")
        assert modeb_schema.read_meta(reader, "policy", "current") is not None
    with pytest.raises(RuntimeError, match="roll back the fixture"):
        with state.write() as tx:
            tx.put_meta("inventory", "config/settings", {"v": 1, "observed_us": 1, "settings": {}})
            assert modeb_schema.read_meta(tx._db, "inventory", "config/settings") is not None
            raise RuntimeError("roll back the fixture")
    with state.read() as reader:
        assert modeb_schema.read_meta(reader, "inventory", "config/settings") is None


def test_read_snapshot_excludes_concurrent_commits(state):
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM task").fetchone()[0] == 0
        recorded_task(state, "concurrent", bind=False)
        assert db.execute("SELECT count(*) FROM task").fetchone()[0] == 0
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM task").fetchone()[0] == 1


def test_idle_connections_keep_separate_snapshots_and_timeouts(state):
    with state.read() as reader, state.write(timeout=.1) as tx:
        assert reader.execute("PRAGMA query_only").fetchone()[0] == 1
        assert tx._db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert tx._db.execute("PRAGMA busy_timeout").fetchone()[0] <= 100
        assert reader.execute("PRAGMA busy_timeout").fetchone()[0] > 100
    with state.write() as tx:
        assert tx._db.execute("PRAGMA busy_timeout").fetchone()[0] > 100


def test_cold_writer_initialization_uses_explicit_lock_budget(tmp_path):
    root = tmp_path / "state"
    with open_state(root) as first, open_state(root, timeout=1) as second:
        with first.write():
            started = monotonic()
            with pytest.raises(sqlite3.OperationalError, match="locked"), second.write(timeout=.025):
                pytest.fail("the cold writer acquired a second write transaction")
            assert monotonic() - started < .5
        with second.write() as tx:
            assert 500 <= tx._db.execute("PRAGMA busy_timeout").fetchone()[0] <= 1000


def test_writer_drops_connection_when_restoring_the_default_timeout_fails(state):
    def reject(action, pragma, value, *_):
        if action == sqlite3.SQLITE_PRAGMA and pragma == "busy_timeout" and int(value) > 100:
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    with state.write(timeout=.025) as tx:
        original = tx._db
        original.set_authorizer(reject)
    with pytest.raises(sqlite3.DatabaseError):
        with state.write():
            pytest.fail("cannot reuse a connection with the wrong timeout")
    with state.write() as tx:
        assert tx._db is not original


def test_local_writers_take_turns_and_a_short_wait_can_expire(state):
    def write(timeout):
        with state.write(timeout=timeout) as tx:
            return tx._db.execute("SELECT 1").fetchone()[0]

    with ThreadPoolExecutor(max_workers=2) as pool:
        with state.write():
            blocked = pool.submit(write, .025)
            queued = pool.submit(write, 3)
            with pytest.raises(ModeBError, match="busy"):
                blocked.result(timeout=2)
            assert not queued.done()
        assert queued.result(timeout=3) == 1


def test_startup_rejects_live_marker_and_preserves_it(state):
    marker = state.root / "maintenance.json"
    marker.write_text('{"phase":"prepared"}')
    marker.chmod(0o600)
    with pytest.raises(StateError, match="maintenance"):
        open_state(state.root)
    assert marker.read_text() == '{"phase":"prepared"}'


@pytest.mark.parametrize("fault", ["loose_file", "symlink", "wrong_db_identity"])
def test_startup_rejects_unsafe_state_paths_and_wrong_identity(state, fault):
    loose = state.store / "evidence"
    if fault == "loose_file":
        loose.touch(mode=0o644)
        loose.chmod(0o644)
    elif fault == "symlink":
        loose.symlink_to(state.db_path)
    else:
        with state.write() as tx:
            tx._db.execute("PRAGMA application_id=0")
    with pytest.raises(StateError):
        open_state(state.root)


def test_simultaneous_bootstrap_and_process_exit_unlock(tmp_path):
    root = tmp_path / "state"
    script = """
import sys
from pathlib import Path
from chancery.state.generation import open_state
state = open_state(Path(sys.argv[1]))
print(state.generation.root_id, flush=True)
sys.stdin.readline()
"""
    with subprocess.Popen([sys.executable, "-c", script, str(root)], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as process:
        try:
            with open_state(root) as state:
                assert process.stdout.readline().strip() == state.generation.root_id
        finally:
            process.kill()
            process.wait(timeout=5)
    with open_state(root) as state, state.write(timeout=.1) as tx:
        assert tx._db.execute("PRAGMA quick_check").fetchone()[0] == "ok"


def _artifact(workspace, path, offset=0, limit=16000, provider="dsh", **kwargs):
    return artifact.read_artifact(workspace.resolve(), path, offset, limit, provider, **kwargs)


def test_artifact_streams_dsh_file_above_kimi_limit_by_code_point(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    sample = b"x" * 65535 + "雪🎀\n".encode() + b"y" * (8 * 1024 * 1024)
    (workspace / "text").write_bytes(sample)
    (workspace / "dir").mkdir()
    (workspace / "dir/link").symlink_to("../text")
    (workspace / "alias").symlink_to(workspace.resolve() / "dir/link")

    first = _artifact(workspace, "alias", 65535, 2)
    assert first["text"] == "雪🎀"
    assert first["total_characters"] == 65535 + 3 + 8 * 1024 * 1024
    assert first["bytes"] == len(sample) and first["snapshot_sha256"] == sha256(sample).hexdigest()
    second = _artifact(workspace, "dir/link", first["next_offset"], 3, snapshot_sha256=first["snapshot_sha256"])
    assert second["text"] == "\nyy" and not second["eof"]
    with pytest.raises(ToolError) as denied:
        _artifact(workspace, "alias", provider="kimi")
    assert denied.value.code == "invalid_artifact"

    (workspace / "text").write_text("short")
    with pytest.raises(ToolError) as changed:
        _artifact(workspace, "alias", first["next_offset"], 5, snapshot_sha256=first["snapshot_sha256"])
    assert changed.value.code == "snapshot_changed"


@pytest.mark.parametrize("path", ["../outside", "escape", "fifo", "invalid", "text/"])
def test_artifact_rejects_escape_special_file_and_invalid_utf8(tmp_path, path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (tmp_path / "outside").write_text("outside")
    (workspace / "escape").symlink_to("../outside")
    os.mkfifo(workspace / "fifo")
    (workspace / "invalid").write_bytes(b"\xff")
    (workspace / "text").write_text("ordinary")
    with pytest.raises(ToolError) as error:
        _artifact(workspace, path)
    assert error.value.code == "invalid_artifact"


def test_artifact_refuses_directory_moved_out_after_open(tmp_path, monkeypatch):
    workspace = (tmp_path / "workspace").resolve()
    inside = workspace / "dir"
    inside.mkdir(parents=True)
    (inside / "text").write_text("contained")
    original = artifact.os.open

    def replace(component, flags, *args, **kwargs):
        fd = original(component, flags, *args, **kwargs)
        if component == "text" and inside.is_dir() and not inside.is_symlink():
            moved = inside.rename(workspace.parent / "moved")
            inside.symlink_to(moved, target_is_directory=True)
        return fd

    monkeypatch.setattr(artifact.os, "open", replace)

    def no_read(*_args):
        pytest.fail("Opened descriptor lost its workspace route before reading")

    monkeypatch.setattr(artifact, "_read_page", no_read)
    with pytest.raises(ToolError) as error:
        _artifact(workspace, "dir/text")
    assert error.value.code == "snapshot_changed"
