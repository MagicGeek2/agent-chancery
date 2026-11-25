"""Check the Codex side schema and evidence at the storage boundary."""

from contextlib import closing, contextmanager
from hashlib import sha256
import json
import sqlite3
from types import SimpleNamespace

import pytest

from chancery.common import ToolError, dumps
from chancery.state import SCHEMA_VERSION, State, StateError
from chancery.state import codex_extension
from chancery.tasks.codex_controller import CodexController
from chancery.tasks.codex_projection import codex_event


@pytest.fixture
def state(tmp_path):
    store = State(tmp_path / "state")
    try:
        yield store
    finally:
        store.close()


def test_codex_extension_metadata_distinguishes_missing_and_partial_schema():
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        assert codex_extension.metadata(db) is None
        codex_extension.verify_evidence(db)
        db.execute("CREATE TABLE codex_task(task_id TEXT)")
        with pytest.raises(StateError, match="Incomplete Codex delegation extension"):
            codex_extension.metadata(db)


def test_codex_extension_installs_alongside_version_three(state):
    with state.read() as db:
        info = codex_extension.metadata(db)
        meta = db.execute("SELECT root_id,install_epoch FROM state_meta").fetchone()
        assert (info["root_id"], info["install_epoch"]) == tuple(meta)
        assert info["version"] == codex_extension.VERSION
        assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION == 3
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
    other = State(state.root)
    try:
        with other.read() as db:
            assert dict(codex_extension.metadata(db)) == dict(info)
    finally:
        other.close()


@pytest.mark.parametrize(("mutation", "reason"), [
    ("UPDATE codex_extension SET version=99", "Unrecognized Codex delegation extension version"),
    ("DROP INDEX codex_evidence_turn", "Invalid Codex delegation extension structure or metadata"),
    ("UPDATE codex_extension SET install_epoch='unknown'", "Invalid Codex delegation extension structure or metadata"),
    ("UPDATE codex_extension SET lock_inode='unknown'", "Invalid Codex delegation extension structure or metadata"),
], ids=["future-version", "partial-ddl", "invalid-epoch-type", "invalid-lock-type"])
def test_codex_extension_rejects_invalid_metadata(state, mutation, reason):
    with state.write() as db:
        db.execute(mutation)
    with state.read() as db, pytest.raises(StateError, match=reason):
        codex_extension.metadata(db)
    with pytest.raises(StateError, match=reason):
        State(state.root)


def add_codex_task(state, task_id):
    guard = state.create_task_lock(task_id)
    try:
        identity = guard.identity
        with state.write() as db:
            db.execute("""
                INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,
                  legacy_seq,owner_epoch,owner_id,head_json)
                VALUES (?,'codex','.','.','{}','offline',0,3,'previous-owner',?)
                """, (task_id, dumps({"lock_identity": identity})))
        return identity
    finally:
        guard.close()


def test_codex_extension_checks_original_bytes_and_finds_callee_thread(state):
    add_codex_task(state, "delegate-task")
    raw = dumps({"frame": {"text": "雪"}}).encode()
    digest = sha256(raw).hexdigest()
    with state.write() as db:
        db.execute("INSERT INTO codex_connection VALUES ('original-connection','delegate-task',3,'offline')")
        db.execute("""
            INSERT INTO codex_evidence(event_id,task_id,connection_id,owner_epoch,category,kind,recorded_at,
              payload,bytes,sha256,event_sha256)
            VALUES (1,'delegate-task','original-connection',3,'native_event','native_record','offline',?,?,?,?)
            """, (raw, len(raw), digest, digest))
        db.execute("INSERT INTO codex_callee_thread VALUES ('Callee-Thread','delegate-task',1)")
        codex_extension.verify_evidence(db)
        assert codex_extension.is_callee_thread(db, "callee-thread")
        assert codex_extension.is_callee_thread(db, "CALLEE-THREAD")
        assert not codex_extension.is_callee_thread(db, "caller-thread")
        row = db.execute("SELECT * FROM codex_evidence WHERE event_id=1").fetchone()
        assert codex_extension.evidence_ref(row) == {
            "source": "codex_app_server", "event_id": 1, "byte_length": len(raw), "sha256": digest,
        }
        db.execute("UPDATE codex_evidence SET payload=? WHERE event_id=1", (raw.replace("雪".encode(), "雨".encode()),))
    with state.read() as db, pytest.raises(StateError, match="failed verification at event 1"):
        codex_extension.verify_evidence(db)


def test_codex_receive_identity_survives_reopen_alongside_legacy_records(state):
    task_id = "receive-task"
    add_codex_task(state, task_id)
    method = "item/agentMessage/delta"

    def delivery(connection, **metadata):
        binding = dict(provider="codex", task_id=task_id, connection_id=connection, owner_epoch=3,
                       operation_id=None, turn_id=None)
        raw = dict(binding, direction="in", method=method, frame={"method": method, "params": {"delta": "-"}}, **metadata)
        return dict(binding, kind="native_record", raw=raw)

    def persist(db, event):
        task = db.execute("SELECT * FROM codex_task WHERE task_id=?", (task_id,)).fetchone()
        return codex_event(db, task, event)

    legacy = delivery("legacy")
    incoming = delivery("current", receive_seq=1)
    with state.write() as db:
        db.executemany("INSERT INTO codex_connection VALUES (?, ?, 3, 'offline')",
                       ((name, task_id) for name in ("legacy", "current", "later")))
        old_ref = persist(db, legacy)
        new_ref = persist(db, incoming)
        assert persist(db, json.loads(dumps(incoming))) == new_ref
        assert db.execute("SELECT count(*) FROM codex_evidence").fetchone()[0] == 2
        original = tuple(db.execute("SELECT payload,bytes,sha256 FROM codex_evidence WHERE event_id=?",
                                    (old_ref["event_id"],)).fetchone())
        assert original[0] == dumps(legacy["raw"], sort_keys=True).encode()

    deferred = delivery("current", receive_seq=2)
    with pytest.raises(RuntimeError, match="offline evidence rollback"), state.write() as db:
        rolled_back = persist(db, deferred)
        assert persist(db, json.loads(dumps(deferred))) == rolled_back
        assert db.execute("SELECT count(*) FROM codex_evidence").fetchone()[0] == 3
        raise RuntimeError("offline evidence rollback")
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM codex_evidence").fetchone()[0] == 2

    other = State(state.root)
    try:
        with other.write() as db:
            assert persist(db, json.loads(dumps(legacy))) == old_ref
            assert persist(db, json.loads(dumps(incoming))) == new_ref
            assert tuple(db.execute("SELECT payload,bytes,sha256 FROM codex_evidence WHERE event_id=?",
                                    (old_ref["event_id"],)).fetchone()) == original
            next_ref = persist(db, deferred)
            assert persist(db, json.loads(dumps(deferred))) == next_ref
            later_ref = persist(db, delivery("later", receive_seq=1))
            assert old_ref["event_id"] < new_ref["event_id"] < next_ref["event_id"] < later_ref["event_id"]
            assert db.execute("SELECT count(*) FROM codex_evidence").fetchone()[0] == 4
            codex_extension.verify_evidence(db)

        changed = json.loads(dumps(incoming))
        changed["raw"]["frame"]["params"]["delta"] = "different"
        with pytest.raises(ToolError, match="receive sequence"), other.write() as db:
            persist(db, changed)

        with other.write() as db:
            db.execute("UPDATE codex_task SET owner_epoch=4 WHERE task_id=?", (task_id,))
            db.execute("INSERT INTO codex_connection VALUES ('new-owner', ?, 4, 'offline')", (task_id,))
        with other.write() as db:
            before = tuple(db.execute("SELECT * FROM codex_task").fetchone())
            evidence_before = [tuple(row) for row in db.execute("SELECT * FROM codex_evidence ORDER BY event_id")]
            assert persist(db, incoming) is None
            assert persist(db, delivery("current", receive_seq=3)) is None
            assert [tuple(row) for row in db.execute("SELECT * FROM codex_evidence ORDER BY event_id")] == evidence_before
            assert tuple(db.execute("SELECT * FROM codex_task").fetchone()) == before
            row = db.execute("SELECT * FROM codex_evidence WHERE event_id=?", (new_ref["event_id"],)).fetchone()
            assert codex_extension.evidence_ref(row) == new_ref and codex_extension.verified_payload(row)
            assert json.loads(row["payload"]) == incoming["raw"]
            new_owner = delivery("new-owner", receive_seq=1)
            new_owner["owner_epoch"] = new_owner["raw"]["owner_epoch"] = 4
            ref = persist(db, new_owner)
            assert ref["event_id"] > later_ref["event_id"] and persist(db, new_owner) == ref
    finally:
        other.close()


def test_codex_rolled_back_receive_is_unpublished_when_another_task_commits(state, monkeypatch):
    published = []
    service = SimpleNamespace(state=state, instance_id="previous-owner", changed=lambda: published.append(True))
    guard = SimpleNamespace(verify=lambda: None)
    writer, other = (CodexController(service, name, guard, 3) for name in ("writer", "other"))
    for controller in (writer, other):
        add_codex_task(state, controller.task_id)
        controller._bind_connection()
    with state.read() as db:
        initial = tuple(db.execute("SELECT * FROM codex_task WHERE task_id=?", (writer.task_id,)).fetchone())

    def receipt(controller):
        method = "item/agentMessage/delta"
        return {**controller._binding(None), "direction": "in", "method": method, "receive_seq": 1,
                "frame": {"method": method, "params": {"delta": "-"}}}

    native = receipt(writer)
    write = state.write
    tentative = []

    @contextmanager
    def rollback(*, timeout=None):
        with write(timeout=timeout) as db:
            yield db
            row = db.execute("SELECT * FROM codex_evidence WHERE task_id=?", (writer.task_id,)).fetchone()
            tentative.append(codex_extension.evidence_ref(row))
            assert codex_extension.verified_payload(row)
            assert not published
            raise StateError("offline rollback before commit")

    returned = []
    with monkeypatch.context() as fault, pytest.raises(StateError, match="offline rollback before commit"):
        fault.setattr(state, "write", rollback)
        returned.append(writer.record(native))
    assert not returned and not published
    with state.read() as db:
        assert db.execute("SELECT * FROM codex_evidence").fetchall() == []
        assert tuple(db.execute("SELECT * FROM codex_task WHERE task_id=?", (writer.task_id,)).fetchone()) == initial

    other_ref = other.record(receipt(other))
    committed = writer.record(native)
    assert writer.record(json.loads(dumps(native))) == committed
    assert tentative[0]["event_id"] == other_ref["event_id"] < committed["event_id"]
    assert tentative[0]["sha256"] == committed["sha256"] and tentative[0] != committed
    with state.read() as db:
        rows = db.execute("SELECT * FROM codex_evidence ORDER BY event_id").fetchall()
        assert [row["task_id"] for row in rows] == [other.task_id, writer.task_id]
        assert all(codex_extension.verified_payload(row) for row in rows)
        assert [codex_extension.evidence_ref(row) for row in rows] == [other_ref, committed]


def test_codex_cold_lock_rebind_reuses_file_after_db_rollback(state, tmp_path):
    task = "cold-task"
    original = add_codex_task(state, task)
    cold = tmp_path / "cold"
    locks = cold / "locks"
    locks.mkdir(parents=True, mode=0o700)
    generation_lock = cold / "lock"
    generation_lock.touch(mode=0o600)
    lock = generation_lock.stat()
    with state.read() as db:
        info = codex_extension.metadata(db)
    epoch = info["install_epoch"] + 1
    generation = SimpleNamespace(identity={"root_id": info["root_id"], "install_epoch": epoch})
    task_lock = locks / f"task-{task}.lock"

    with pytest.raises(RuntimeError, match="offline rollback"), state.write() as db:
        codex_extension.rebind_cold_locks(db, cold, info, epoch, lock, generation)
        first_install = task_lock.read_bytes()
        inode = task_lock.stat().st_ino
        raise RuntimeError("offline rollback")
    with state.read() as db:
        row = db.execute("SELECT head_json,owner_epoch FROM codex_task WHERE task_id=?", (task,)).fetchone()
        assert json.loads(row["head_json"])["lock_identity"] == original and row["owner_epoch"] == 3

    with state.write() as db:
        codex_extension.rebind_cold_locks(db, cold, info, epoch, lock, generation)
        row = db.execute("SELECT head_json,owner_epoch,owner_id FROM codex_task WHERE task_id=?", (task,)).fetchone()
    installed = json.loads(row["head_json"])["lock_identity"]
    assert installed["token"] == first_install.decode() != original["token"]
    assert installed["inode"] == inode == task_lock.stat().st_ino
    assert row["owner_epoch"] == 4 and row["owner_id"] is None
