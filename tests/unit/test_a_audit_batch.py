from contextlib import closing, contextmanager
import json
import sqlite3
from threading import Event
import time

import pytest

from chancery.api.audit import AuditCall, AuditLog
from chancery.state import State
from contract.mcp_cases import eventually


@pytest.fixture
def audit_log(tmp_path):
    with closing(State(tmp_path / "state", usage_ddl="")) as state:
        log = AuditLog(state)
        try:
            yield log
        finally:
            if log._worker.ident is not None:
                log.close(5)
                assert not log._worker.is_alive()


def _queue_replies(log, count):
    calls = [AuditCall(log, rpc, "status", {}, {}, {}, time.monotonic_ns(), 0)
             for rpc in range(1, count + 1)]
    for call in calls:
        assert log.reserve(call, "query")
        call.written("flushed", 128, 128)
    return calls


def _records(db):
    return db.execute("""
        SELECT invocation_id, rpc_id_json, published_seq, operation_id, timing_json, output_json
        FROM call_audit ORDER BY published_seq
    """).fetchall()


def _published(log):
    with log.state.read() as db:
        return _records(db)


def _sequence(records):
    return [(json.loads(row["rpc_id_json"]), row["published_seq"]) for row in records]


def _query_reservations(log):
    return log.snapshot()["capacity"]["query"]["count"]


def _assert_published_once(log, calls):
    eventually(lambda: _query_reservations(log), lambda count: count == 0)
    records = _published(log)
    assert _sequence(records) == [(call.rpc_id, seq) for seq, call in enumerate(calls, 1)]
    assert [row["invocation_id"] for row in records] == [call.invocation_id for call in calls]
    assert all(json.loads(row["output_json"])["flushed"] is True for row in records)
    return records


def test_batch_statement_failure_rolls_back_and_defers_only_the_retry_that_fails(audit_log, monkeypatch):
    log = audit_log
    with log.state.write() as db:
        db.execute("""
            CREATE TRIGGER fail_third_audit BEFORE INSERT ON call_audit
            WHEN NEW.rpc_id_json = '3' AND json_type(NEW.output_json, '$.audit_errors') IS NULL
            BEGIN SELECT RAISE(ABORT, 'injected audit insert failure'); END
        """)

    failing_batch, release_batch = Event(), Event()
    after_single_failure, release_retries = Event(), Event()
    attempts, staged = [], []
    insert = AuditCall._insert_encoded

    def observe_insert(call, db, seq, rpc_json, values):
        first_attempt = call.rpc_id not in attempts
        attempts.append(call.rpc_id)
        if first_attempt and call.rpc_id == 4:
            after_single_failure.set()
            assert release_retries.wait(5), "test did not release the remaining retries"
        try:
            insert(call, db, seq, rpc_json, values)
        except sqlite3.IntegrityError:
            if first_attempt and call.rpc_id == 3:
                staged.extend(_records(db))
                failing_batch.set()
                assert release_batch.wait(5), "test did not release the failed batch"
            raise

    monkeypatch.setattr(AuditCall, "_insert_encoded", observe_insert)
    calls = _queue_replies(log, 5)
    third = calls[2]
    third.bind(operation_id="third-operation")
    failure = {
        "invocation_id": third.invocation_id,
        "operation_id": "third-operation",
        "action_id": None,
        "stage": "publish",
        "code": "audit_unavailable",
        "message": "injected audit insert failure",
    }

    log.start()
    try:
        assert failing_batch.wait(5), "batch did not reach the failing insert"
        assert _sequence(_published(log)) == []
        assert _sequence(staged) == [(1, 1), (2, 2)]
        assert _query_reservations(log) == 5

        release_batch.set()
        assert after_single_failure.wait(5), "worker did not reach the fourth insert"
        assert attempts == [1, 2, 3, 1, 2, 3, 4]
        assert _sequence(_published(log)) == [(1, 1), (2, 2)]
        assert _query_reservations(log) == 3
        assert log.snapshot()["retrying"] == 1
        assert log.errors("third-operation") == [failure]
    finally:
        release_batch.set()
        release_retries.set()

    records = _assert_published_once(log, [calls[0], calls[1], calls[3], calls[4], third])
    assert attempts == [1, 2, 3, 1, 2, 3, 4, 5, 3]
    assert [json.loads(row["output_json"]).get("audit_errors", []) for row in records] == [
        [], [], [], [], [failure],
    ]
    assert log.snapshot()["retrying"] == 0


def test_batch_commit_failure_rolls_back_and_retries_each_call(audit_log, monkeypatch):
    log = audit_log
    with log.state.write() as db:
        db.execute("CREATE TABLE audit_fault_parent (id INTEGER PRIMARY KEY)")
        db.execute("""
            CREATE TABLE audit_fault_child (
                parent_id INTEGER REFERENCES audit_fault_parent(id) DEFERRABLE INITIALLY DEFERRED
            )
        """)

    before_commit, release_commit = Event(), Event()
    writes, rolled_back = [], []
    original_write = log.state.write

    @contextmanager
    def fail_first_commit(**options):
        try:
            with original_write(**options) as db:
                yield db
                writes.append(_sequence(_records(db)))
                if len(writes) == 1:
                    db.execute("INSERT INTO audit_fault_child VALUES (1)")
                    before_commit.set()
                    assert release_commit.wait(5), "test did not release the failing commit"
        except sqlite3.IntegrityError as exc:
            rolled_back.append((exc.sqlite_errorcode, _sequence(_published(log)), _query_reservations(log)))
            raise

    monkeypatch.setattr(log.state, "write", fail_first_commit)
    calls = _queue_replies(log, 4)
    expected = [(rpc, rpc) for rpc in range(1, 5)]

    log.start()
    try:
        assert before_commit.wait(5), "batch did not reach COMMIT with the deferred violation"
        assert writes == [expected]
        assert _published(log) == []
        assert _query_reservations(log) == 4
    finally:
        release_commit.set()

    records = _assert_published_once(log, calls)
    assert rolled_back == [(sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY, [], 4)]
    assert writes == [expected, expected[:1], expected[:2], expected[:3], expected]
    assert all("audit_errors" not in json.loads(row["output_json"]) for row in records)
    with log.state.read() as db:
        assert db.execute("SELECT parent_id FROM audit_fault_child").fetchall() == []


def test_late_batch_revision_holds_reservation_until_its_own_commit(audit_log, monkeypatch):
    log = audit_log
    before_batch, release_batch = Event(), Event()
    before_revision, release_revision = Event(), Event()
    staged, synchronous = [], []
    original_write = log.state.write

    @contextmanager
    def observe_commit(**options):
        with original_write(**options) as db:
            yield db
            staged.append(_records(db))
            synchronous.append(db.execute("PRAGMA synchronous").fetchone()[0])
            if len(staged) == 1:
                before_batch.set()
                assert release_batch.wait(5), "test did not release the batch commit"
            elif len(staged) == 2:
                before_revision.set()
                assert release_revision.wait(5), "test did not release the revision commit"

    monkeypatch.setattr(log.state, "write", observe_commit)
    calls = _queue_replies(log, 2)
    first = calls[0]

    log.start()
    try:
        assert before_batch.wait(5), "batch did not reach COMMIT"
        assert _sequence(staged[0]) == [(1, 1), (2, 2)]
        assert _published(log) == []
        assert _query_reservations(log) == 2
        first.bind(operation_id="late-operation")
        first.add_time("sql", 4_000_000)

        release_batch.set()
        assert before_revision.wait(5), "late revision did not reach COMMIT"
        assert _published(log) == staged[0]
        assert staged[0][0]["operation_id"] is None
        assert "sql_ms" not in json.loads(staged[0][0]["timing_json"])
        assert _query_reservations(log) == 1
        with log._lock:
            assert log._reserved == {first.invocation_id: "query"}
        assert _sequence(staged[1]) == [(1, 1), (2, 2)]
        assert staged[1][0]["operation_id"] == "late-operation"
        assert json.loads(staged[1][0]["timing_json"])["sql_ms"] == 4
        assert staged[1][1] == staged[0][1]
    finally:
        release_batch.set()
        release_revision.set()

    assert _assert_published_once(log, calls) == staged[1]
    assert synchronous == [2, 2]  # SQLite FULL
