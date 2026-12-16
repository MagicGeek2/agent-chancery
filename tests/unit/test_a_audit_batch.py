from contextlib import closing, contextmanager
import json
import sqlite3
from threading import Event
import time

import pytest

from chancery.state.modeb_audit import AuditCall, ModeBAuditLog as AuditLog, needs_persistence
from chancery.state.generation import open_state as State
from contract.mcp_cases import eventually


@pytest.fixture
def audit_log(tmp_path):
    with closing(State(tmp_path / "state")) as state:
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
        needs_persistence(call, "host_proof")
        call.written("flushed", 128, 128)
    return calls


def _records(db):
    return db.execute("""
        SELECT invocation_id, rpc AS rpc_id_json, published_seq,
               json_extract(identity_json,'$.lineage.operation_id') AS operation_id, timing_json, output_json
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
    attempts, staged = [], []
    release, retrying = Event(), Event()
    publish = log._write_publication

    def observe_insert(tx, call, publication):
        attempts.append(call.rpc_id)
        if call.rpc_id == 3 and attempts.count(3) <= 2:
            staged.append(_sequence(_records(tx._db)))
            raise OSError("injected publication failure")
        if call.rpc_id == 4:
            retrying.set()
            assert release.wait(5)
        return publish(tx, call, publication)

    monkeypatch.setattr(log, "_write_publication", observe_insert)
    calls = _queue_replies(log, 5)
    log.start()
    try:
        assert retrying.wait(5)
        assert _sequence(_published(log)) == [(1, 1), (2, 2)]
        assert _query_reservations(log) == 3
        assert staged == [[(1, 1), (2, 2)]] * 2
    finally:
        release.set()
    records = _assert_published_once(log, [calls[i] for i in (0, 1, 3, 4, 2)])
    assert attempts == [1, 2, 3, 1, 2, 3, 4, 5, 3]
    assert [json.loads(row["output_json"]).get("code") for row in records] == [
        None, None, None, None, "audit_unavailable",
    ]
    assert log.snapshot()["retrying"] == 0


def test_batch_commit_failure_rolls_back_and_retries_each_call(audit_log, monkeypatch):
    log = audit_log
    writes, rolled_back = [], []
    original_write = log.state.write

    @contextmanager
    def fail_first_commit(**options):
        try:
            with original_write(**options) as tx:
                yield tx
                db = tx._db
                writes.append(_sequence(_records(db)))
                if len(writes) == 1:
                    db.execute("CREATE TEMP TABLE audit_fault_parent(id INTEGER PRIMARY KEY)")
                    db.execute("CREATE TEMP TABLE audit_fault_child(parent_id INTEGER REFERENCES "
                               "audit_fault_parent(id) DEFERRABLE INITIALLY DEFERRED)")
                    db.execute("INSERT INTO audit_fault_child VALUES(9)")
        except sqlite3.IntegrityError as exc:
            rolled_back.append((exc.sqlite_errorcode, _published(log), _query_reservations(log)))
            raise

    monkeypatch.setattr(log.state, "write", fail_first_commit)
    calls = _queue_replies(log, 4)
    log.start()
    records = _assert_published_once(log, calls)
    expected = [(index, index) for index in range(1, 5)]
    assert rolled_back == [(sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY, [], 4)]
    assert writes == [expected, expected[:1], expected[:2], expected[:3], expected]
    assert all("code" not in json.loads(row["output_json"]) for row in records)


def test_late_batch_revision_holds_reservation_until_its_own_commit(audit_log, monkeypatch):
    log = audit_log
    before_batch, release_batch = Event(), Event()
    before_revision, release_revision = Event(), Event()
    staged, synchronous = [], []
    original_write = log.state.write

    @contextmanager
    def observe_commit(**options):
        with original_write(**options) as tx:
            yield tx
            staged.append(_records(tx._db))
            synchronous.append(tx._db.execute("PRAGMA synchronous").fetchone()[0])
            if len(staged) == 1:
                before_batch.set()
                assert release_batch.wait(5)
            elif len(staged) == 2:
                before_revision.set()
                assert release_revision.wait(5)

    monkeypatch.setattr(log.state, "write", observe_commit)
    calls = _queue_replies(log, 2)
    first = calls[0]
    log.start()
    try:
        assert before_batch.wait(5)
        assert _sequence(staged[0]) == [(1, 1), (2, 2)]
        assert _published(log) == [] and _query_reservations(log) == 2
        first.bind(operation_id="late-operation")
        first.record_error("late_evidence", "audit_unavailable", None)
        release_batch.set()
        assert before_revision.wait(5)
        assert _published(log) == staged[0] and staged[0][0]["operation_id"] is None
        assert log.snapshot()["capacity"]["updates"]["count"] == 1
        assert staged[1][:2] == staged[0]
        assert staged[1][2]["operation_id"] == "late-operation"
        assert json.loads(staged[1][2]["output_json"])["stage"] == "late_evidence"
    finally:
        release_batch.set()
        release_revision.set()
    eventually(lambda: log.snapshot()["capacity"]["updates"]["count"], lambda n: n == 0)
    assert _published(log) == staged[1] and synchronous == [2, 2]


def test_oversized_plain_id_bypasses_generic_encoding_on_admission_and_publication(audit_log, monkeypatch):
    from chancery.state import modeb_store as audit
    from chancery.common import dumps
    MAX_BYTES = 256 * 1024

    rpc = "printable-id 09/=>" * (MAX_BYTES // 10)
    encoded = dumps(rpc)
    generic = []
    compact = audit.dump_json

    def observe(value, *args, **kwargs):
        if value is rpc:
            generic.append(len(value))
        return compact(value, *args, **kwargs)

    monkeypatch.setattr(audit, "dump_json", observe)
    action = AuditCall(audit_log, rpc, "cancel", {}, {}, {}, time.monotonic_ns(), 0)
    with audit_log.state.write() as db:
        action.admit(db)
    assert [row["rpc_id_json"] for row in _published(audit_log)] == [encoded]
    assert audit_log.reserve(action, "control")
    action.written("flushed", 80, 80)
    query = AuditCall(audit_log, rpc, "status", {}, {}, {}, time.monotonic_ns(), 0)
    assert audit_log.reserve(query, "query")
    needs_persistence(query, "host_proof")
    query.written("flushed", 80, 80)
    audit_log.start()
    eventually(lambda: _query_reservations(audit_log), lambda n: n == 0)
    assert [(row["rpc_id_json"], row["published_seq"]) for row in _published(audit_log)] == [(encoded, 1), (encoded, 2)]
    assert not generic


def test_oversized_rpc_json_matches_the_wire_encoder_for_every_ascii_character_and_unicode():
    from chancery.state.modeb_store import audit_rpc_json as _rpc_json
    from chancery.common import dumps
    MAX_BYTES = 256 * 1024

    prefix = "a" * MAX_BYTES
    for value in (None, 0, -1, "", '"', "\\", "x" * (MAX_BYTES - 1), prefix, prefix + "x"):
        assert _rpc_json(value) == dumps(value)
    for character in (*map(chr, range(128)), "界", "🎲", "\u2028", "\u2029"):
        value = prefix + character
        assert _rpc_json(value) == dumps(value)
        assert json.loads(_rpc_json(value)) == value


def test_mcp_and_durable_audit_agree_on_plain_and_escaped_oversized_ids(lab):
    from chancery.common import dumps
    MAX_BYTES = 256 * 1024
    from contract.mcp_cases import db_read

    client = lab.serve_legacy()
    prefix = "A" * (MAX_BYTES + 1)
    ids = [prefix, prefix + '"\\\n\0界']
    for rpc in ids:
        response = client.call("status", rpc_id=rpc, task_id="offline-missing-task")
        assert response["code"] == "task_not_found" and response["this_call_may_have_sent"] is False
    rows = eventually(lambda: db_read(lab, """
        SELECT rpc, json_extract(output_json, '$.flushed') FROM call_audit
        WHERE tool='status' AND published_seq IS NOT NULL ORDER BY published_seq
    """), lambda result: len(result) >= len(ids))
    assert rows == [(dumps(rpc), 1) for rpc in ids]
