"""Usage writer and publication boundaries on disposable stores."""

from contextlib import closing, contextmanager
from datetime import timedelta
import json
import sqlite3
from time import monotonic_ns

import pytest

from chancery.state import State, write_batches
from chancery.state.write_batches import MAX_BYTES, MAX_ROWS
from chancery.usage import collector, ledger
from chancery.usage.schema import ensure_usage_queue
from chancery.usage.callers import codex
from chancery.usage.native import scan_native
from chancery.usage.pricing import Pricing
from chancery.usage.report import ledger_report
from chancery.usage.source import canonical, prefix_digest
from tests.contract.test_usage import codex_frontier, codex_header
from tests.unit.test_b_collector import Source, rows, run, state  # noqa: F401


def _jsonl(records):
    return b"".join(canonical(row).encode() + b"\n" for row in records)


def _kimi_turns(state, tmp_path, count):
    source = Source(state, tmp_path)
    metadata, environment, prompt, begin, usage, step, stopped, completed = (
        json.loads(line) for line in source.initial.splitlines()
    )
    records = [metadata, environment]
    boundaries = []
    for index in range(4):
        prompt_id, turn_id = f"fixture-prompt-{index}", f"fixture-turn-{index}"
        instruction = f"Fixture instruction {index}."
        source.operation(instruction)
        records.append(dict(prompt, input=[{"type": "text", "text": instruction}], promptId=prompt_id, turnId=turn_id))
        steps = []
        for seq in range(index, count, 4):
            counts = {**usage["usage"], "output": seq + 1}
            records.extend([begin, dict(usage, usage=counts), dict(step, event={**step["event"], "usage": counts})])
            steps.append({"step": seq + 1, "model": "synthetic"})
        records.extend([dict(stopped, turnId=turn_id, modelSteps=steps), dict(completed, promptId=prompt_id)])
        boundaries.append(len(_jsonl(records)))
    source.path.write_bytes(body := _jsonl(records))
    with state.write() as db:
        db.execute("""INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version)
                      SELECT provider,task_id,operation_id,1 FROM operation""")
    return source, body, boundaries


def _report(state, task=None):
    return ledger_report(state, Pricing(), dict(task_id=task, provider=None, project=None, since=None, until=None))


@pytest.mark.parametrize("count", [162, 2048])
def test_kimi_natural_collection_and_report_freshness(state, tmp_path, count):
    source, body, _ = _kimi_turns(state, tmp_path, count)
    start = monotonic_ns()
    run(state)
    collected = monotonic_ns()
    report = _report(state, source.task)
    reported = monotonic_ns()
    assert len(report["records"]) == count
    assert report["totals"]["accounting_status"] == "complete"
    assert report["totals"]["total_tokens"] > 0
    assert not report["pending"]
    assert all(len(record["source_refs"]) == 2 for record in report["records"])
    assert len(rows(state, "SELECT * FROM usage_scan WHERE state='complete'")) == 4
    assert len(rows(state, "SELECT * FROM v026_settlement WHERE state='settled'")) == 4
    assert len(rows(state, "SELECT * FROM v026_turn_configuration WHERE effective_json<>'{}'")) == 4
    [stream] = rows(state, "SELECT frontier_json,claim_token FROM usage_stream")
    frontier = json.loads(stream["frontier_json"])
    assert stream["claim_token"] is None
    assert frontier["bytes"] == len(body) and frontier["sha256"] == prefix_digest(body, len(body))
    print(f"kimi_units={count} collection_ms={(collected - start) / 1e6:.3f} "
          f"first_complete_report_ms={(reported - start) / 1e6:.3f}")


def test_kimi_terminal_changes_every_preexisting_unit_state_at_one_log_offset(state, tmp_path):
    source, body, boundaries = _kimi_turns(state, tmp_path, 4 * (MAX_ROWS + 1))
    first_turn = body[:boundaries[0]]
    before_terminal = b"".join(first_turn.splitlines(keepends=True)[:-1])
    pending, through, _ = scan_native("kimi-wire", before_terminal)
    complete, terminal, _ = scan_native("kimi-wire", first_turn)
    observed = {unit.key: unit.state for unit in pending.turns[0].units}
    settled = {unit.key: unit.state for unit in complete.turns[0].units}
    assert through == len(before_terminal) and terminal == len(first_turn)
    assert len(observed) == MAX_ROWS + 1 and observed.keys() == settled.keys()
    assert set(observed.values()) == {"observed"} and set(settled.values()) == {"settled"}
    source.path.write_bytes(before_terminal)
    run(state)
    before = rows(state, "SELECT usage_id,native_unit_key,state FROM usage_record ORDER BY usage_id")
    assert [(row["native_unit_key"], row["state"]) for row in before] == [
        (canonical(key), state) for key, state in observed.items()
    ]
    pending_report = _report(state, source.task)
    assert all(record["total_tokens"] is None for record in pending_report["records"])
    assert rows(state, "SELECT state FROM usage_scan WHERE operation_id='op-1'") == [{"state": "unknown_unsettled"}]
    source.path.write_bytes(first_turn)
    run(state, retry=True)
    after = rows(state, "SELECT usage_id,native_unit_key,state FROM usage_record ORDER BY usage_id")
    assert after == [row | {"state": "settled"} for row in before]
    final_report = _report(state, source.task)
    assert len(final_report["records"]) == MAX_ROWS + 1
    assert all(record["total_tokens"] is not None for record in final_report["records"])
    assert rows(state, "SELECT state FROM usage_scan WHERE operation_id='op-1'") == [{"state": "complete"}]


def test_kimi_completed_prefixes_give_other_writer_access_and_match_native_log(state, tmp_path, monkeypatch):
    ensure_usage_queue(state)
    source, body, boundaries = _kimi_turns(state, tmp_path, 16)
    write, offsets = state.write, []

    @contextmanager
    def observe():
        with write() as db:
            yield db
        with closing(sqlite3.connect(state.store / "state.sqlite3", timeout=0)) as peer:
            peer.execute("BEGIN IMMEDIATE")
            [frontier, token] = peer.execute("SELECT frontier_json,claim_token FROM usage_stream").fetchone()
            if frontier is not None:
                frontier = json.loads(frontier)
                end = frontier["bytes"]
                offsets.append(end)
                native, through, _ = scan_native("kimi-wire", body[:end])
                assert end == through and frontier["sha256"] == prefix_digest(body, end)
                stored = peer.execute("SELECT native_unit_key,state FROM usage_record ORDER BY usage_id").fetchall()
                assert stored == [(canonical(unit.key), unit.state) for turn in native.turns for unit in turn.units]
                [scans, settled, bindings, configurations] = peer.execute("""SELECT
                    (SELECT count(*) FROM usage_scan WHERE state='complete'),
                    (SELECT count(*) FROM v026_settlement WHERE state='settled'),
                    (SELECT count(*) FROM usage_turn_binding),
                    (SELECT count(*) FROM v026_turn_configuration WHERE effective_json<>'{}')""").fetchone()
                assert scans == settled == bindings == configurations == len(native.turns)
                assert peer.execute("SELECT max(prefix_bytes) FROM usage_evidence").fetchone()[0] <= end
                assert (token is None) == (end == len(body))
            peer.rollback()

    monkeypatch.setattr(state, "write", observe)
    run(state)
    assert offsets == boundaries
    assert _report(state, source.task)["totals"]["accounting_status"] == "complete"


def test_kimi_prefix_committed_before_interruption_is_reused_after_restart(state, tmp_path, monkeypatch):
    source, body, boundaries = _kimi_turns(state, tmp_path, 16)
    clock = [ledger.now()]
    monkeypatch.setattr(ledger, "now", lambda: clock[0])
    scope = (source.session, "main")
    claim = ledger.claim_source(state, "kimi-wire", scope, source.session_key)
    due = rows(state, "SELECT i.*, s.detail_json FROM usage_input i LEFT JOIN usage_scan s USING(operation_id)")
    write = state.write

    class Interrupted(BaseException):
        pass

    @contextmanager
    def interrupt_after_commit():
        with write() as db:
            yield db
        raise Interrupted

    monkeypatch.setattr(state, "write", interrupt_after_commit)
    with pytest.raises(Interrupted):
        collector._source_work(state, due, claim, evidence_store=state.evidence_store)
    [stream] = rows(state, "SELECT frontier_json,claim_token FROM usage_stream")
    assert json.loads(stream["frontier_json"])["bytes"] == boundaries[0]
    assert stream["claim_token"] == claim.token
    before = rows(state, "SELECT usage_id,native_unit_key FROM usage_record ORDER BY usage_id")
    assert len(before) == 4
    with closing(State(state.root)) as restarted:
        assert ledger.claim_source(restarted, "kimi-wire", scope, source.session_key) is None
        clock[0] += timedelta(seconds=ledger.CLAIM_SECONDS + 1)
        run(restarted)
        after = rows(restarted, "SELECT usage_id,native_unit_key FROM usage_record ORDER BY usage_id")
        assert after[:4] == before and len(after) == 16
        assert len(rows(restarted, "SELECT * FROM usage_evidence")) == 32
        assert _report(restarted, source.task)["totals"]["accounting_status"] == "complete"
        [stream] = rows(restarted, "SELECT frontier_json,claim_token FROM usage_stream")
        assert json.loads(stream["frontier_json"])["bytes"] == len(body)
        assert stream["claim_token"] is None


def test_kimi_prefix_rechecks_operation_revision_after_peer_write(state, tmp_path, monkeypatch):
    source, body, boundaries = _kimi_turns(state, tmp_path, 16)
    write = state.write
    invalidated = False

    @contextmanager
    def interleave():
        nonlocal invalidated
        with write() as db:
            yield db
        if invalidated:
            return
        with closing(sqlite3.connect(state.store / "state.sqlite3", timeout=0)) as peer, peer:
            peer.execute("BEGIN IMMEDIATE")
            count = peer.execute("SELECT count(*) FROM usage_scan").fetchone()[0]
            if count == 1:
                peer.execute("UPDATE usage_due SET revision=2 WHERE operation_id='op-2'")
                invalidated = True

    monkeypatch.setattr(state, "write", interleave)
    run(state)
    assert invalidated
    [stream] = rows(state, "SELECT frontier_json,claim_token FROM usage_stream")
    assert json.loads(stream["frontier_json"])["bytes"] == boundaries[0]
    assert stream["claim_token"] is None
    assert rows(state, "SELECT operation_id FROM usage_scan") == [{"operation_id": "op-1"}]
    report = _report(state, source.task)
    assert len(report["records"]) == 4 and len(report["pending"]) == 3
    assert report["totals"]["accounting_status"] == "unknown_or_unsettled"
    run(state)
    [stream] = rows(state, "SELECT frontier_json FROM usage_stream")
    assert json.loads(stream["frontier_json"])["bytes"] == len(body)
    assert rows(state, "SELECT scanned_revision FROM usage_scan WHERE operation_id='op-2'") == [
        {"scanned_revision": 2},
    ]


def test_all_corroboration_for_one_unit_publishes_together(state, monkeypatch):
    initial = codex_frontier(90, 10)
    cumulative = initial["payload"]["info"]["total_token_usage"]
    duplicates = [{"type": "token_usage_record", "payload": {"session_id": "caller", "total_token_usage": cumulative}}
                  for _ in range(MAX_ROWS + 7)]
    body = _jsonl([codex_header("caller"), initial, *duplicates])
    write, counts = state.write, []

    @contextmanager
    def observe():
        with write() as db:
            yield db
        with state.read() as db:
            counts.append(db.execute("SELECT count(*) FROM usage_evidence").fetchone()[0])

    monkeypatch.setattr(state, "write", observe)
    importer = ledger.Importer(state)
    importer.capture("codex-rollout", ("caller",), lambda: codex(body, "caller.jsonl"), caller_selection={})
    assert counts == [0, len(duplicates) + 1]
    assert len(rows(state, "SELECT * FROM usage_record")) == 1
    assert _report(state)["totals"]["total_tokens"] == 100


def test_named_caller_scope_is_a_single_phase_with_all_members(state, monkeypatch):
    size = MAX_ROWS + 1
    body = _jsonl([codex_header("caller"), *(codex_frontier(n, n) for n in range(1, size + 1))])
    write, scopes = state.write, []

    @contextmanager
    def observe():
        with write() as db:
            yield db
        with state.read() as db:
            scopes.append([tuple(row) for row in db.execute("""
                SELECT s.state,count(m.usage_id) FROM usage_scope s
                LEFT JOIN usage_scope_record m USING(scope_key) GROUP BY s.scope_key
            """)])

    monkeypatch.setattr(state, "write", observe)
    ledger.Importer(state).capture("codex-rollout", ("caller",), lambda: codex(body, "caller.jsonl"), caller_selection={})
    assert scopes[-1] == [("complete", size)]
    assert all(not group or group == scopes[-1] for group in scopes)
    assert _report(state)["totals"]["total_tokens"] == size * 2
    with write() as db, pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
        db.execute("""INSERT INTO usage_scope_record SELECT 'unpublished-phase',usage_id,'selected'
                       FROM usage_record ORDER BY usage_id LIMIT 1""")


def _scans(state, tmp_path, count, *, oversized_at=None):
    source = Source(state, tmp_path)
    with state.write() as db:
        for index in range(1, count + 1):
            if index != 1:
                source._operation(db, index, "Fixture instruction.")
            db.execute("INSERT INTO usage_due VALUES (?,1,?,NULL,'observation_ended')", (f"op-{index}", source.at))
    return source, [ledger.Scan(f"op-{index}", 1, "unknown_binding",
                               {"description": "x" * (MAX_BYTES + 1)} if index == oversized_at else {}, None)
                    for index in range(1, count + 1)]


@pytest.mark.parametrize("count", [0, 1, 63, 64, 65, 129])
def test_scan_growth_yields_database_writer_between_bounded_commits(state, tmp_path, monkeypatch, count):
    monkeypatch.setattr(write_batches, "monotonic", lambda: 0)
    _, scans = _scans(state, tmp_path, count)
    written, write = [], state.write

    @contextmanager
    def observe():
        with write() as db:
            yield db
        with closing(sqlite3.connect(state.store / "state.sqlite3", timeout=0)) as peer:
            peer.execute("BEGIN IMMEDIATE")
            written.append(peer.execute("SELECT count(*) FROM usage_scan").fetchone()[0])
            peer.rollback()

    monkeypatch.setattr(state, "write", observe)
    ledger.save_scans(state, scans)
    expected = [*range(MAX_ROWS, count, MAX_ROWS), count] if count else []
    assert written == expected


def test_oversized_scan_detail_is_an_indivisible_row(state, tmp_path, monkeypatch):
    _, scans = _scans(state, tmp_path, 3, oversized_at=2)
    write, changes = state.write, []

    @contextmanager
    def observe():
        with write() as db:
            before = db.total_changes
            yield db
            changes.append(db.total_changes - before)

    monkeypatch.setattr(state, "write", observe)
    ledger.save_scans(state, scans)
    assert changes == [1, 1, 1]
    [detail] = rows(state, "SELECT detail_json FROM usage_scan WHERE operation_id='op-2'")
    assert json.loads(detail["detail_json"]) == scans[1].detail


def test_scan_interruption_and_restart_keep_committed_prefix_and_guard_new_revision(state, tmp_path, monkeypatch):
    monkeypatch.setattr(write_batches, "monotonic", lambda: 0)
    source, scans = _scans(state, tmp_path, 65)
    clock = [ledger.now()]
    monkeypatch.setattr(ledger, "now", lambda: clock[0])
    scope = (source.session, "main")
    claim = ledger.claim_source(state, "kimi-wire", scope, source.session_key)
    write = state.write

    class Interrupted(BaseException):
        pass

    @contextmanager
    def interrupt_after_commit():
        with write() as db:
            yield db
        raise Interrupted

    monkeypatch.setattr(state, "write", interrupt_after_commit)
    with pytest.raises(Interrupted):
        ledger.save_scans(state, scans, claim=claim)
    assert len(rows(state, "SELECT * FROM usage_scan")) == MAX_ROWS
    with closing(State(state.root)) as restarted:
        assert ledger.claim_source(restarted, "kimi-wire", scope, source.session_key) is None
        clock[0] += timedelta(seconds=ledger.CLAIM_SECONDS + 1)
        next_claim = ledger.claim_source(restarted, "kimi-wire", scope, source.session_key)
        with restarted.write() as db:
            db.execute("UPDATE usage_due SET revision=2 WHERE operation_id='op-65'")
        with ledger.claimed(restarted, next_claim):
            ledger.save_scans(restarted, scans[-1:], claim=next_claim)
        assert len(rows(restarted, "SELECT * FROM usage_scan")) == MAX_ROWS
        next_claim = ledger.claim_source(restarted, "kimi-wire", scope, source.session_key)
        with ledger.claimed(restarted, next_claim):
            ledger.save_scans(restarted, [scans[-1]._replace(revision=2)], claim=next_claim)
        assert rows(restarted, "SELECT scanned_revision FROM usage_scan WHERE operation_id='op-65'") == [
            {"scanned_revision": 2},
        ]
        assert rows(restarted, "SELECT claim_token FROM usage_stream") == [{"claim_token": None}]
