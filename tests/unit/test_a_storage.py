"""Persistence, ownership and artifact path regressions for the core store."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import sqlite3
import stat
import subprocess
import sys
from threading import Event
from time import monotonic

import pytest

from chancery.common import ToolError
from chancery.state import APPLICATION_ID, SCHEMA_VERSION, State, StateError
from chancery.state import artifact
from chancery.state.journal import Journal, JournalCorrupt


_USAGE_PROBE = "CREATE TABLE usage_probe(value INTEGER);"


@pytest.fixture
def state(tmp_path):
    opened = State(tmp_path / "state", usage_ddl=_USAGE_PROBE)
    try:
        yield opened
    finally:
        opened.close()


@pytest.fixture
def journal(state):
    with state.write() as db:
        db.execute(
            """INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
               VALUES ('task','kimi','.','.','{}','now','{}')"""
        )
    guard = state.create_task_lock("task")
    try:
        yield Journal(state, "task"), guard
    finally:
        guard.close()


def _record(seq):
    return {
        "seq": seq, "connection_id": "connection", "operation_id": "operation", "turn_id": "turn",
        "direction": "receive", "origin": "native", "time_utc": "2026-11-20T00:00:00.000000Z",
        "raw": b"frame\x00\xff\r\n", "extra": [0, "0", None, {"value": "雪"}],
    }


def test_schema_rolls_back_both_components_on_failed_bootstrap(tmp_path):
    root = tmp_path / "state"
    with pytest.raises(sqlite3.Error):
        State(root, usage_ddl=_USAGE_PROBE + "INVALID DDL;")
    state = State(root, usage_ddl=_USAGE_PROBE)
    try:
        with state.read() as db:
            assert db.execute("PRAGMA application_id").fetchone()[0] == APPLICATION_ID
            assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
            assert db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
            assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
            assert db.execute("SELECT root_id FROM state_meta").fetchone()["root_id"]
            assert db.execute("SELECT value FROM usage_probe").fetchall() == []
        assert stat.S_IMODE(state.root.stat().st_mode) == 0o700
        assert stat.S_IMODE(state.db_path.stat().st_mode) == 0o600
    finally:
        state.close()


def test_read_snapshot_excludes_concurrent_commits(state):
    another = State(state.root)
    try:
        with state.read() as snapshot:
            with another.write() as writer:
                writer.execute("INSERT INTO usage_probe VALUES (1)")
                with state.read() as other_snapshot:
                    assert other_snapshot.execute("SELECT * FROM usage_probe").fetchall() == []
            assert snapshot.execute("SELECT * FROM usage_probe").fetchall() == []
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                snapshot.execute("INSERT INTO usage_probe VALUES (99)")
        with pytest.raises(RuntimeError):
            with another.write() as writer:
                writer.execute("INSERT INTO usage_probe VALUES (2)")
                raise RuntimeError("Abort write")
        with state.read() as snapshot:
            assert [row[0] for row in snapshot.execute("SELECT value FROM usage_probe")] == [1]
    finally:
        another.close()


def test_idle_connections_keep_separate_snapshots_and_timeouts(state):
    def read_values():
        with state.read() as db:
            assert db.execute("PRAGMA query_only").fetchone()[0] == 1
            return [row[0] for row in db.execute("SELECT value FROM usage_probe")]

    with state.write() as writer:
        assert writer.execute("PRAGMA synchronous").fetchone()[0] == 2
        writer.execute("INSERT INTO usage_probe VALUES (1)")
    assert read_values() == [1]

    with ThreadPoolExecutor(max_workers=1) as worker:
        assert worker.submit(read_values).result(timeout=5) == [1]
        with state.read() as snapshot:
            with state.write(timeout=0.025) as writer:
                assert writer.execute("PRAGMA busy_timeout").fetchone()[0] == 25
                writer.execute("INSERT INTO usage_probe VALUES (2)")
            assert worker.submit(read_values).result(timeout=5) == [1, 2]
            assert [row[0] for row in snapshot.execute("SELECT value FROM usage_probe")] == [1]
    with state.write() as writer:
        assert writer.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert writer.execute("PRAGMA foreign_keys").fetchone()[0] == 1


def test_cold_writer_initialization_uses_explicit_lock_budget(tmp_path):
    with closing(State(tmp_path / "state", timeout=1)) as state:
        with closing(sqlite3.connect(state.db_path, isolation_level=None)) as blocker:
            blocker.execute("PRAGMA locking_mode=EXCLUSIVE")
            blocker.execute("BEGIN EXCLUSIVE")
            started = monotonic()
            with pytest.raises(sqlite3.OperationalError, match="locked"), state.write(timeout=0.025):
                pytest.fail("the cold writer entered behind an exclusive SQLite lock")
            assert monotonic() - started < 0.5
        with state.write(timeout=0.025) as db:
            assert db.execute("PRAGMA busy_timeout").fetchone()[0] == 25
        with state.write() as db:
            assert db.execute("PRAGMA busy_timeout").fetchone()[0] == 1000


def test_writer_drops_connection_when_restoring_the_default_timeout_fails(state):
    restore_attempts = []

    def deny_restore(action, pragma, value, *_):
        if action == sqlite3.SQLITE_PRAGMA and pragma == "busy_timeout" and value == "5000":
            restore_attempts.append(value)
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    with state.write(timeout=0.025) as borrowed:
        borrowed.execute("INSERT INTO usage_probe VALUES (1)")
        borrowed.set_authorizer(deny_restore)
    assert restore_attempts == ["5000"]
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        borrowed.execute("SELECT 1")
    with state.write() as fresh:
        assert fresh is not borrowed
        assert fresh.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert fresh.execute("SELECT value FROM usage_probe").fetchone()[0] == 1


def test_local_writers_take_turns_and_a_short_wait_can_expire(state, monkeypatch):
    waiting = {count: Event() for count in (2, 3)}
    wait = state._writer_order.wait

    def observe_wait(timeout=None):
        entered = waiting.get(len(state._writers))
        if entered is not None:
            entered.set()
        return wait(timeout)

    def write_value(value):
        with state.write() as db:
            assert db.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
            db.execute("INSERT INTO usage_probe VALUES (?)", (value,))

    monkeypatch.setattr(state._writer_order, "wait", observe_wait)
    with ThreadPoolExecutor(max_workers=2) as workers:
        with state.write():
            first = workers.submit(write_value, 1)
            assert waiting[2].wait(2)
            second = workers.submit(write_value, 2)
            assert waiting[3].wait(2)
            with pytest.raises(sqlite3.OperationalError, match="database is locked") as busy:
                with state.write(timeout=0.025):
                    pytest.fail("an active writer allowed a second write transaction")
            assert busy.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
        first.result(timeout=2)
        second.result(timeout=2)
    write_value(3)
    with state.read() as db:
        assert [row[0] for row in db.execute("SELECT value FROM usage_probe ORDER BY rowid")] == [1, 2, 3]


def test_startup_rejects_live_marker_and_preserves_it(state):
    marker = state.root / "maintenance.json"
    marker.write_text('{"phase":"prepared"}')
    marker.chmod(0o600)
    with pytest.raises(StateError, match="Unfinished state maintenance"):
        State(state.root)
    assert marker.read_text() == '{"phase":"prepared"}'


@pytest.mark.parametrize("fault", ["loose_file", "symlink", "wrong_db_identity"])
def test_startup_rejects_unsafe_state_paths_and_wrong_identity(state, fault):
    loose = state.store / "evidence"
    if fault == "loose_file":
        loose.touch()
        loose.chmod(0o644)
    elif fault == "symlink":
        loose.symlink_to(state.db_path)
    else:
        with state.write() as db:
            db.execute("PRAGMA application_id=0")
    with pytest.raises(StateError):
        State(state.root)


def _command(process, command):
    process.stdin.write((command + "\n").encode())
    process.stdin.flush()


def _response(process):
    ready, _, _ = select.select([process.stdout], [], [], 8)
    assert ready, "child did not respond while another process held the shared generation lock"
    line = process.stdout.readline().decode().rstrip()
    assert line, "child exited before responding"
    return line


def test_simultaneous_bootstrap_and_process_exit_unlock(tmp_path):
    code = """
import json
import sys
from chancery.state import State

input()
state = State(sys.argv[1], usage_ddl='CREATE TABLE usage_probe(value INTEGER);')
with state.read() as db:
    print(db.execute('SELECT root_id FROM state_meta').fetchone()[0], flush=True)
guard = None
for line in sys.stdin:
    if line.strip() == 'create':
        guard = state.create_task_lock('shared-task')
        print(json.dumps(guard.identity), flush=True)
    elif line.startswith('lock '):
        guard = state.try_task_lock('shared-task', json.loads(line[5:]))
        print('acquired' if guard is not None else 'held', flush=True)
"""
    root = tmp_path / "cold-root"
    command = [sys.executable, "-B", "-c", code, str(root)]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as first, \
            subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as second:
        try:
            _command(first, "start")
            _command(second, "start")
            assert _response(first) == _response(second)

            with (root / "locks" / "maintenance.lock").open("rb") as lock:
                with pytest.raises(BlockingIOError):
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

            _command(first, "create")
            identity = _response(first)
            _command(second, "lock " + identity)
            assert _response(second) == "held"
            first.kill()
            first.wait(timeout=5)
            _command(second, "lock " + identity)
            assert _response(second) == "acquired"
        finally:
            for process in (first, second):
                if process.poll() is None:
                    process.kill()
    with (root / "locks" / "maintenance.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


@pytest.mark.parametrize("point", ["append", "before_fsync", "before_sql_commit"])
def test_process_exit_recovers_only_complete_uncommitted_members(state, journal, point):
    log, initial_guard = journal
    one = log.append([_record(1)])
    with state.write() as db:
        one.install(db)
    initial_guard.close()

    code = """
import json
import os
import sys
from chancery.state import State
from chancery.state import journal

state = State(sys.argv[1])
guard = state.try_task_lock('task', json.loads(sys.argv[3]))
assert guard is not None
log = journal.Journal(state, 'task')

if sys.argv[2] == 'append':
    def interrupted(fd, buffer):
        os.write(fd, buffer[:len(buffer)//2])
        os._exit(53)
    journal._append_bytes = interrupted
elif sys.argv[2] == 'before_fsync':
    journal.os.fsync = lambda fd: os._exit(53)

record = dict(seq=2, connection_id='connection', operation_id=None, turn_id=None,
              direction='receive', origin='native', time_utc='now', raw=None)
member = log.append([record])
with state.write() as db:
    member.install(db)
    os._exit(53)
"""
    identity = initial_guard.identity
    child = subprocess.run(
        [sys.executable, "-B", "-c", code, str(state.root), point, json.dumps(identity)], timeout=10,
    )
    assert child.returncode == 53
    guard = state.try_task_lock("task", identity)
    assert guard is not None
    try:
        pending = None
        if point == "append":
            torn = log.path.read_bytes()

            def record_truncate(plan):
                assert plan["file_rel"] == log.file_rel
                assert plan["through_seq"] == 1
                assert plan["byte_offset"] == one.byte_length
                assert plan["original_bytes"] == len(torn)
                assert log.path.read_bytes() == torn
                with state.write() as db:
                    db.execute("UPDATE task SET head_json = ? WHERE task_id = 'task'", (json.dumps(plan),))
                raise RuntimeError("Interrupted after saving truncation plan")

            with pytest.raises(JournalCorrupt, match="needs a durable recovery plan"):
                Journal(state, "task").recover()
            with pytest.raises(RuntimeError, match="Interrupted after saving truncation plan"):
                Journal(state, "task").recover(record_truncate=record_truncate)
            assert log.path.read_bytes() == torn
            with state.read() as db:
                pending = json.loads(db.execute("SELECT head_json FROM task WHERE task_id = 'task'").fetchone()[0])

        recovered, bad_tail = Journal(state, "task").recover(pending_truncate=pending)
        with state.read() as db:
            assert [row[0] for row in db.execute("SELECT first_seq FROM native_member")] == [1]
        if point == "append":
            assert bad_tail and recovered == []
            assert log.path.stat().st_size == one.byte_length
            assert Journal(state, "task").recover(pending_truncate=pending) == ([], True)
        else:
            assert not bad_tail and len(recovered) == 1
            member, records = recovered[0]
            assert records[0]["seq"] == 2 and records[0]["raw"] is None
            assert member.byte_offset == one.byte_length
            with state.write() as db:
                member.install(db)
        assert Journal(state, "task").recover() == ([], False)
    finally:
        guard.close()


def test_committed_corruption_preserves_evidence_and_stops_recovery(state, journal):
    log, _ = journal
    member = log.append([_record(1)])
    with state.write() as db:
        member.install(db)
    intact = log.path.read_bytes()
    corrupt = b"X" + intact[1:] + b"unknown-tail"
    log.path.write_bytes(corrupt)
    with pytest.raises(JournalCorrupt, match="digest mismatch"):
        log.recover()
    assert log.path.read_bytes() == corrupt


def test_member_record_digest_and_reference_are_independent_of_projection(journal):
    log, _ = journal
    records = [_record(1), _record(2)]
    member = log.append(records)
    ref = member.ref(records[1])
    assert ref["file_rel"] == log.path.relative_to(log.state.store).as_posix()
    assert ref["seq"] == 2 and ref["member_ordinal"] == 1
    assert ref["sha256"] == sha256(log.path.read_bytes()).hexdigest()
    assert log.recover() == ([(member, records)], False)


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
