from contextlib import closing
import json
import sqlite3
import subprocess
import time
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

from chancery.state import State, StateError
from chancery.state.journal import Journal
from chancery.state.maintenance import usage_evidence_orphans
from chancery.tasks.records import notify_due
from chancery.usage import collector, ledger
from chancery.usage.collector import Collector
from chancery.usage.ledger import at_time, now
from chancery.usage.source import canonical, decoded, sha


FIXTURES = Path(__file__).parents[1] / "fixtures" / "usage"
PROMPTS = ["Fixture usage round one.", "Fixture usage round two."]


class Source:
    def __init__(self, state, root, provider="kimi", task="fixture-task"):
        self.state, self.provider, self.task = state, provider, task
        self.connection, self.session_key = f"{task}-conn", f"{task}-session"
        self.session = ("session_00000000-0000-4000-8000-000000000001" if provider == "kimi"
                        else "00000000-0000-4000-8000-000000000002")
        self.home = root.resolve() / "home"
        self.workspace = root.resolve() / "workspace"
        self.work = str(self.workspace)
        self.log_root = self.home / "sessions"
        self.journal = Journal(state, task)
        self.num = 0
        self.seq = 0
        self.at = at_time(now())
        first = self._event("out", {"id": 1, "method": "session/new", "params": {"cwd": self.work}}, "op-1")
        reply = self._event("in", {"id": 1, "result": {"sessionId": self.session}}, "op-1")
        with self.state.write() as db:
            db.execute("INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)"
                       " VALUES(?,?,?,?,?,?,?)", (task, provider, self.work, self.work, "{}", self.at, "{}"))
            self._operation(db, 1, PROMPTS[0])
            db.execute("INSERT INTO attachment VALUES(?,?,?,?,?,?,?)",
                       (self.connection, task, 1, str(self.home), None, self.at, "{}"))
        self.member = self.journal.append([first, reply])
        with self.state.write() as db:
            self._install(db, first, reply)
            self.basis = self.member.ref(reply)
            self.facts = canonical({"session_start_method": "session/new", "session_start_basis": self.basis})
            db.execute("INSERT INTO native_session VALUES(?,?,?,?,?,?,?)",
                       (self.session_key, task, provider, str(self.home), self.session, str(self.log_root), self.facts))
            db.execute("UPDATE attachment SET session_key=?,facts_json=? WHERE connection_id=?",
                       (self.session_key, self.facts, self.connection))
        if provider == "kimi":
            workspace_key = f"wd_workspace_{sha(self.work.encode())[:12]}"
            root = self.log_root / workspace_key / self.session
            self.path = root / "agents/main/wire.jsonl"
            self.path.parent.mkdir(parents=True)
            (root / "state.json").write_bytes((FIXTURES / "kimi-state.json").read_bytes())
            self.initial = self._fixture("kimi-new.wire.jsonl")
            self.appended = self._fixture("kimi-followup.wire.jsonl")
        else:
            self.path = self.log_root / ("-" + self.work.replace("/", "-") + "--") / self.session / "session.v4.jsonl"
            self.path.parent.mkdir(parents=True)
            self.initial = self._fixture("dsh-new.session.v4.jsonl")
            self.appended = self._fixture("dsh-followup.session.v4.jsonl.zstd")

    def _fixture(self, name):
        return decoded((FIXTURES / name).read_bytes(), name).replace(b"<WORKSPACE>", self.workspace.as_posix().encode())

    def _event(self, direction, frame, op, turn=None):
        self.seq += 1
        return {"seq": self.seq, "connection_id": self.connection, "origin": "acp", "direction": direction,
                "operation_id": op, "turn_id": turn, "time_utc": self.at, "raw": canonical(frame).encode()}

    def _install(self, db, *events):
        self.member.install(db)
        for event in events:
            db.execute("INSERT INTO native_event VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                       (self.task, event["seq"], self.member.first_seq, self.member.ref(event)["member_ordinal"],
                        self.connection, event["operation_id"], event["turn_id"], "acp", event["direction"],
                        canonical(json.loads(event["raw"])["id"]), self.at,
                        "outbound_attempt" if event["direction"] == "out" else "initialization_response"))

    def _operation(self, db, num, prompt):
        db.execute("INSERT INTO operation VALUES(?,?,?,?,?,?,?,?,?,?)",
                   (f"op-{num}", self.task, self.provider, "dispatch" if num == 1 else "followup", f"req-{num}",
                    "digest", prompt, sha(prompt.encode()), self.at, "{}"))

    def operation(self, prompt, phase="confirmed"):
        self.num += 1
        num = self.num
        op, turn = f"op-{num}", f"turn-{num}"
        rpc = num + 1
        frame = {"id": rpc, "method": "session/prompt",
                 "params": {"sessionId": self.session, "prompt": [{"type": "text", "text": prompt}]}}
        event = self._event("out", frame, op, turn)
        basis = {"owner_epoch": 1, "outbound_seq": self.seq, "previous_turn_id": f"turn-{num - 1}" if num > 1 else None,
                 "session_start_basis": self.basis}
        self.member = self.journal.append([event])
        with self.state.write() as db:
            if num != 1:
                self._operation(db, num, prompt)
            else:
                db.execute("UPDATE operation SET prompt_text=?,prompt_sha256=? WHERE operation_id=?",
                           (prompt, sha(prompt.encode()), op))
            db.execute("INSERT INTO turn VALUES(?,?,?,?,?,?,?,?,?,?,?, ?,?,?)",
                       (turn, self.task, op, self.session_key, self.connection, num, canonical(rpc), canonical(basis),
                        "native_stop" if phase == "confirmed" else None, self.at, None, "{}", 0, sha(b"")))
            db.execute("INSERT INTO action VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                       (f"action-{num}", self.task, op, turn, None, "prompt", f"prompt:{op}", 1, "{}", "{}", None, phase))
            reason = {"confirmed": "native_terminal", "not_sent": "not_sent"}.get(phase, "observation_ended")
            db.execute("INSERT INTO usage_due VALUES(?,?,?,?,?)", (op, 1, self.at, None, reason))
            self._install(db, event)


@pytest.fixture
def state(tmp_path):
    instance = State(tmp_path / "chancery")
    try:
        yield instance
    finally:
        instance.close()


def rows(state, sql):
    with state.read() as db:
        return [dict(row) for row in db.execute(sql)]


def run(state, retry=False):
    if retry:
        with state.write() as db:
            db.execute("UPDATE usage_scan SET next_due_at='2000-01-01T00:00:00Z' WHERE next_due_at IS NOT NULL")
    Collector(state, Event(), Event()).scan_once()


def test_indexed_queue_restarts_and_only_clears_the_matching_revision(state, tmp_path, monkeypatch):
    source = Source(state, tmp_path)
    source.operation(PROMPTS[0])
    source.path.write_bytes(source.initial)
    assert rows(state, "SELECT * FROM usage_pending") == []
    worker = Collector(state, Event(), Event())
    [original], _ = worker._candidates()
    assert original["operation_id"] == "op-1" and original["revision"] == 1
    assert rows(state, "SELECT revision FROM usage_pending") == [{"revision": 1}]

    with closing(sqlite3.connect(state.db_path)) as peer, peer:
        notify_due(peer, "op-1", "native_terminal", newer=True)
    ledger.save_scans(state, [ledger.Scan("op-1", 1, "complete", {}, None)])
    assert rows(state, "SELECT revision FROM usage_pending") == [{"revision": 2}]
    worker.scan_once()
    assert rows(state, "SELECT scanned_revision FROM usage_scan") == [{"scanned_revision": 2}]
    assert rows(state, "SELECT * FROM usage_pending") == []
    assert worker._candidates() == ([], collector._CROSS_PROCESS_POLL)

    at = now()
    monkeypatch.setattr(collector, "now", lambda: at)
    retry = ledger.Scan("op-1", 2, "unknown_unsettled", {}, at_time(at + timedelta(seconds=1)))
    ledger.save_scans(state, [retry])
    assert worker._candidates() == ([], 1.0)
    at += timedelta(seconds=1)
    [eligible], _ = worker._candidates()
    assert eligible["operation_id"] == "op-1"

    with state.read() as db:
        for sql, args, index in (
            (collector._PENDING, (32,), "usage_pending_order"),
            (collector._RETRY, (at_time(at), 32), "usage_scan_due"),
            (collector._AGY_RETRY, (32,), "usage_scan_agy_recheck"),
        ):
            assert any(index in row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql, args))


@pytest.mark.parametrize("saved_retry", [False, True])
def test_queue_with_incomplete_legacy_prompt_can_idle(state, tmp_path, saved_retry):
    Source(state, tmp_path)
    worker = Collector(state, Event(), Event())
    with state.write() as db:
        notify_due(db, "op-1", "observation_ended")
        if saved_retry:
            db.execute("INSERT INTO usage_scan VALUES ('op-1',0,?,'unknown_unsettled','{}')",
                       (at_time(now() - timedelta(seconds=1)),))
    assert worker._candidates() == ([], collector._CROSS_PROCESS_POLL)
    assert rows(state, "SELECT revision FROM usage_pending") == [{"revision": 1}]


def test_incomplete_legacy_queue_does_not_block_new_usage_or_later_backfill(state, tmp_path):
    source = Source(state, tmp_path)
    worker = Collector(state, Event(), Event())
    source.operation(PROMPTS[0])
    source.operation(PROMPTS[1])
    older = "2000-01-01T00:00:00Z"
    with state.write() as db:
        saved = tuple(db.execute("DELETE FROM action WHERE operation_id='op-2' RETURNING *").fetchone())
        db.execute("UPDATE usage_due SET revision=revision+1,notified_at=? WHERE operation_id='op-2'", (older,))
        for num in range(3, 34):
            source._operation(db, num, "Legacy prompt")
            db.execute("INSERT INTO usage_due VALUES(?,1,?,NULL,'native_terminal')", (f"op-{num}", older))
    queued = rows(state, "SELECT operation_id FROM usage_pending ORDER BY notified_at,operation_id")
    assert len(queued) == 33 and queued[-1] == {"operation_id": "op-1"}

    source.path.write_bytes(source.initial)
    worker.scan_once()
    assert rows(state, "SELECT operation_id,state FROM usage_record") == [{"operation_id": "op-1", "state": "settled"}]
    assert len(rows(state, "SELECT operation_id FROM usage_pending")) == 32

    with state.write() as db:
        db.execute("INSERT INTO action VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", saved)
    source.path.write_bytes(source.appended)
    worker.scan_once()
    assert rows(state, "SELECT operation_id,state FROM usage_record ORDER BY operation_id") == [
        {"operation_id": op, "state": "settled"} for op in ("op-1", "op-2")
    ]
    assert len(rows(state, "SELECT operation_id FROM usage_pending")) == 31


def test_repeated_prefix_keeps_one_blob_and_orphan_cleanup_preserves_references(state, tmp_path):
    source = Source(state, tmp_path)
    source.operation(PROMPTS[0])
    source.path.write_bytes(source.initial)
    run(state)
    directory = state.store / "usage/evidence"
    original_files = {path: path.stat().st_ino for path in directory.glob("*.bin")}
    with state.write() as db:
        notify_due(db, "op-1", "native_terminal", newer=True)
    run(state)
    assert {path: path.stat().st_ino for path in directory.glob("*.bin")} == original_files

    source.operation(PROMPTS[1])
    source.path.write_bytes(source.appended)
    run(state)
    with state.read() as db:
        refs = {state.store / name for name in ledger.evidence_references(db)}
    orphans = set(directory.glob("*.bin")) - refs
    assert orphans
    expected = {"count": len(orphans), "bytes": sum(path.stat().st_size for path in orphans)}
    with pytest.raises(StateError, match="in use"):
        usage_evidence_orphans(state.root, remove=True)
    state.close()
    assert usage_evidence_orphans(state.root) == expected
    assert all(path.is_file() for path in orphans)
    assert usage_evidence_orphans(state.root, remove=True) == expected
    assert usage_evidence_orphans(state.root) == {"count": 0, "bytes": 0}
    assert set(directory.glob("*.bin")) == refs


class _CountedSlots(Sequence):
    def __init__(self, slots):
        self.slots = slots
        self.visits = 0

    def __len__(self):
        return len(self.slots)

    def __getitem__(self, index):
        value = self.slots[index]
        self.visits += len(value) if isinstance(index, slice) else 1
        return value


def _same_prompt_history(count, send_state):
    turns = [SimpleNamespace(turn=i, prompt=f"prompt-{i}", text="same prompt") for i in range(count)]
    slots = [{"turn_id": f"turn-{i}", "send_state": send_state, "prompt_text": turn.text}
             for i, turn in enumerate(turns)]
    return turns, _CountedSlots(slots)


def test_confirmed_history_match_visits_slots_linearly():
    turns, slots = _same_prompt_history(2048, "confirmed")
    assert list(collector._matches(turns, slots, {})) == slots.slots
    assert slots.visits <= 2 * len(slots)


def test_same_text_ambiguous_history_match_visits_slots_linearly():
    turns, slots = _same_prompt_history(2048, "confirmed")
    # One more confirmed slot has the same text, so the observed prefix cannot disambiguate it.
    assert list(collector._matches(turns[:-1], slots, {})) == []
    assert slots.visits <= 2 * len(slots)


def test_bound_history_match_visits_slots_linearly():
    turns, slots = _same_prompt_history(2048, "attempting")
    stored = {(turn.turn, turn.prompt): slot["turn_id"] for turn, slot in zip(turns, slots.slots)}
    assert list(collector._matches(turns, slots, stored)) == slots.slots
    assert slots.visits <= 2 * len(slots)


def test_late_settlement_and_verified_suffix_reuse(state, tmp_path, monkeypatch):
    source = Source(state, tmp_path)
    source.operation(PROMPTS[0])
    prefix = b"".join(source.initial.splitlines(keepends=True)[:-2])
    source.path.write_bytes(prefix + b'{"type":"turn.en')
    run(state)
    pending, = rows(state, "SELECT * FROM usage_scan")
    assert pending["state"] == "unknown_unsettled" and pending["next_due_at"]
    cutoff, = json.loads(pending["detail_json"])["pending"]
    assert cutoff["line"] == 7 and cutoff["byte_offset"] == len(prefix)
    frontier, = rows(state, "SELECT frontier_json FROM usage_stream")
    assert json.loads(frontier["frontier_json"])["bytes"] == len(prefix)
    initial, = rows(state, "SELECT * FROM usage_record")
    assert initial["turn_id"] == "turn-1" and initial["state"] == "observed"

    state_doc = source.path.parents[2] / "state.json"
    updated = (canonical({"id": source.session, "fixture_revision": 2}) + "\n").encode()
    state_doc.write_bytes(updated)
    source.path.write_bytes(source.initial)
    run(state, retry=True)
    settled, = rows(state, "SELECT * FROM usage_record")
    assert settled["usage_id"] == initial["usage_id"] and settled["state"] == "settled"
    scan, = rows(state, "SELECT detail_json FROM usage_scan")
    assert json.loads(scan["detail_json"])["identity_basis"]["state_json_sha256"] == sha(updated)
    frontier, = rows(state, "SELECT frontier_json FROM usage_stream")
    checkpoint = json.loads(frontier["frontier_json"])["checkpoint"]
    assert checkpoint["local_turn"] == "turn-1" and checkpoint["offset"] == len(source.initial)

    source.operation(PROMPTS[1])
    source.path.write_bytes(source.appended)
    actual = collector.parse_native
    parsed = []

    def trace(kind, lines, **kwargs):
        parsed.append(lines[0].number)
        return actual(kind, lines, **kwargs)

    monkeypatch.setattr(collector, "parse_native", trace)
    run(state)
    assert parsed == [9]
    assert [row["state"] for row in rows(state, "SELECT state FROM usage_scan ORDER BY operation_id")] == ["complete", "complete"]
    assert [row["turn_id"] for row in rows(state, "SELECT turn_id FROM usage_record ORDER BY usage_id")] == ["turn-1", "turn-2"]
    binding, = rows(state, "SELECT evidence_json FROM usage_turn_binding WHERE turn_id='turn-2'")
    assert json.loads(binding["evidence_json"])["outbound"]["seq"] > 2


@pytest.mark.parametrize("first_phase", ["confirmed", "unknown"])
def test_same_text_is_pending_until_both_possible_slots_have_native_turns(state, tmp_path, first_phase):
    source = Source(state, tmp_path)
    source.operation(PROMPTS[0], first_phase)
    source.operation(PROMPTS[0])
    source.path.write_bytes(source.initial)
    run(state)
    assert rows(state, "SELECT * FROM usage_turn_binding") == []
    assert {row["state"] for row in rows(state, "SELECT state FROM usage_scan")} == {"unknown_binding"}
    pending, = rows(state, "SELECT * FROM usage_record")
    assert pending["turn_id"] is None and pending["state"] == "observed"

    source.path.write_bytes(source.appended.replace(PROMPTS[1].encode(), PROMPTS[0].encode()))
    run(state, retry=True)
    assert [row["turn_id"] for row in rows(state, "SELECT turn_id FROM usage_record ORDER BY usage_id")] == ["turn-1", "turn-2"]


def test_known_not_sent_slot_can_be_skipped_even_with_same_prompt(state, tmp_path):
    source = Source(state, tmp_path)
    source.operation(PROMPTS[0], "not_sent")
    source.operation(PROMPTS[0])
    source.path.write_bytes(source.initial)
    run(state)
    bound, = rows(state, "SELECT turn_id FROM usage_turn_binding")
    assert bound["turn_id"] == "turn-2"
    assert [row["state"] for row in rows(state, "SELECT state FROM usage_scan ORDER BY operation_id")] == ["not_sent", "complete"]


@pytest.mark.parametrize("version", (4, 17))
def test_dsh_checks_header_and_preserves_old_frontier_on_conflict(state, tmp_path, version):
    source = Source(state, tmp_path, "dsh")
    if version != 4:
        def set_version(raw):
            header, newline, body = raw.partition(b"\n")
            return canonical(json.loads(header) | {"version": version}).encode() + newline + body

        source.path = source.path.with_name(f"session.v{version}.jsonl")
        source.initial, source.appended = set_version(source.initial), set_version(source.appended)
    source.operation(PROMPTS[0])
    source.path.write_bytes(source.initial.replace(source.session.encode(), b"wrong-session"))
    run(state)
    scan, = rows(state, "SELECT * FROM usage_scan")
    assert scan["state"] == "unknown_collection_error"
    assert rows(state, "SELECT * FROM usage_record") == []
    source.path.write_bytes(source.initial)
    run(state, retry=True)
    scan, = rows(state, "SELECT detail_json FROM usage_scan")
    assert json.loads(scan["detail_json"])["native_format_version"] == version
    first, = rows(state, "SELECT * FROM usage_record")
    assert first["state"] == "settled"
    assert json.loads(first["native_unit_key"]) == [1, 1, 18]
    frontier = rows(state, "SELECT frontier_json FROM usage_stream")

    source.operation(PROMPTS[1])
    source.path.write_bytes(source.appended.replace(b"5621", b"5622"))
    run(state)
    assert rows(state, "SELECT frontier_json FROM usage_stream") == frontier
    usage, = rows(state, "SELECT state,token_parts_json FROM usage_record")
    assert usage["state"] == "settled" and json.loads(usage["token_parts_json"])["total_tokens"] == 5621
    second, = rows(state, "SELECT state,next_due_at FROM usage_scan WHERE operation_id='op-2'")
    assert second["state"] == "unknown_collection_error" and second["next_due_at"]


@pytest.mark.parametrize("after_terminal", (False, True))
def test_collector_reports_known_dsh_usage_alongside_an_unrecognized_event(state, tmp_path, after_terminal):
    source = Source(state, tmp_path, "dsh")
    source.operation(PROMPTS[0])
    native = [json.loads(line) for line in source.initial.splitlines()]
    native[0]["version"] = 17
    known = next(row for row in native if row["type"] == "assistant/message")
    extra = {**known, "type": "assistant/settlement", "data": {**known["data"], "attemptId": "additional"}}
    native.insert(len(native) if after_terminal else len(native) - 1, extra)
    for seq, row in enumerate(native[1:]):
        row["seq"] = seq
    source.path.write_bytes(b"".join(canonical(row).encode() + b"\n" for row in native))
    run(state)
    [scan] = rows(state, "SELECT state,detail_json FROM usage_scan")
    [record] = rows(state, "SELECT state,token_parts_json FROM usage_record")
    assert scan["state"] == "complete" and json.loads(scan["detail_json"])["native_format_version"] == 17
    assert record["state"] == "settled" and json.loads(record["token_parts_json"])["total_tokens"] == 5621


@pytest.mark.parametrize("incremental", (False, True))
@pytest.mark.parametrize("recognized", (False, True))
def test_dsh_late_usage_does_not_misattribute_or_block_the_next_turn(state, tmp_path, incremental, recognized):
    source = Source(state, tmp_path, "dsh")
    source.operation(PROMPTS[0])
    if incremental:
        source.path.write_bytes(source.initial)
        run(state)
        [first] = rows(state, "SELECT state FROM usage_scan")
        assert first["state"] == "complete"
    assert source.appended.startswith(source.initial)
    known = next(event for line in source.initial.splitlines()
                 if (event := json.loads(line))["type"] == "assistant/message")
    next_seq = source.initial.count(b"\n") - 1
    extra = {**known, "seq": next_seq, "type": "assistant/attempt" if recognized else "assistant/settlement",
             "data": {**known["data"], "attemptId": "late-attempt", "message": {}}}
    appended = [json.loads(line) for line in source.appended[len(source.initial):].splitlines()]
    suffix = b"".join(canonical({**event, "seq": seq}).encode() + b"\n"
                      for seq, event in enumerate((extra, *appended), next_seq))
    source.operation(PROMPTS[1])
    source.path.write_bytes(source.initial + suffix)
    run(state)
    assert [row["state"] for row in rows(state, "SELECT state FROM usage_scan ORDER BY operation_id")] == ["complete", "complete"]
    assert [(row["turn_id"], json.loads(row["token_parts_json"])["total_tokens"])
            for row in rows(state, "SELECT * FROM usage_record ORDER BY usage_id")] == (
        [("turn-1", 5621)] * (2 if recognized else 1) + [("turn-2", 5662)]
    )


def test_dsh_ledger_reports_readable_usage_while_the_turn_is_open(state, tmp_path, lab):
    source = Source(state, tmp_path, "dsh")
    source.operation(PROMPTS[0])
    source.path.write_bytes(b"".join(line for line in source.initial.splitlines(keepends=True)
                                      if json.loads(line)["type"] != "turn/end"))
    run(state)
    result = lab.cli("usage", "report", "--state-dir", state.root)
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    [record] = report["records"]
    assert record["state"] == "observed" and record["native_format_version"] == 4
    assert record["total_tokens"] == report["totals"]["total_tokens"] == 5621


def test_dsh_reuses_decodable_frames_before_an_incomplete_tail(state, tmp_path):
    source = Source(state, tmp_path, "dsh")
    assert source.appended.startswith(source.initial)
    compressed = [subprocess.run(["zstd", "-qc"], input=piece, capture_output=True, timeout=5, check=True).stdout
                  for piece in (source.initial, source.appended[len(source.initial):])]
    log = source.path.with_suffix(".jsonl.zstd")
    source.operation(PROMPTS[0])
    log.write_bytes(compressed[0] + compressed[1][:3])
    run(state)
    [first] = rows(state, "SELECT * FROM usage_record")
    assert json.loads(first["token_parts_json"])["total_tokens"] == 5621
    [stream] = rows(state, "SELECT frontier_json FROM usage_stream")
    assert not json.loads(stream["frontier_json"]).get("transport")

    source.operation(PROMPTS[1])
    log.write_bytes(b"".join(compressed))
    run(state)
    assert [json.loads(row["token_parts_json"])["total_tokens"]
            for row in rows(state, "SELECT * FROM usage_record ORDER BY usage_id")] == [5621, 5662]


def test_dsh_compressed_usage_reports_missing_zstd_and_retries(state, tmp_path, monkeypatch, lab):
    source = Source(state, tmp_path, "dsh")
    source.operation(PROMPTS[0])
    compressed = subprocess.run(["zstd", "-qc"], input=source.initial, capture_output=True,
                                timeout=5, check=True).stdout
    source.path.with_suffix(".jsonl.zstd").write_bytes(compressed)
    without_commands = str(tmp_path / "no-commands")
    with monkeypatch.context() as env:
        env.setenv("PATH", without_commands)
        run(state)
        result = lab.cli("usage", "report", "--state-dir", state.root, env={"PATH": without_commands})
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["records"] == [] and report["totals"]["total_tokens"] is None
    [pending] = report["pending"]
    assert pending["state"] == "unknown_missing_zstd"
    assert any("zstd command is missing" in reason for reason in pending["detail"]["reasons"])

    run(state, retry=True)
    [scan] = rows(state, "SELECT state FROM usage_scan")
    [record] = rows(state, "SELECT state FROM usage_record")
    assert scan["state"] == "complete" and record["state"] == "settled"


def test_worker_initial_scan_timed_retry_and_stop(state, tmp_path):
    source = Source(state, tmp_path)
    source.operation(PROMPTS[0])
    wake, stopped = Event(), Event()

    def wait_for(status, operation):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            records = rows(state, "SELECT state,operation_id FROM usage_scan")
            if {"state": status, "operation_id": operation} in records:
                return
            time.sleep(0.01)
        pytest.fail(f"expected {status} for {operation}, got {records}")

    with Collector(state, wake, stopped) as worker:
        wait_for("unknown_collection_error", "op-1")
        source.path.write_bytes(source.initial)
        wait_for("complete", "op-1")
        source.operation(PROMPTS[1], "not_sent")
        wake.set()
        wait_for("not_sent", "op-2")
        stopped.set()
    assert not worker._thread.is_alive()


@pytest.mark.parametrize("old_first", [True, False], ids=["stale-then-current", "current-then-stale"])
def test_expired_same_source_commit_cannot_change_accepted_progress(state, tmp_path, monkeypatch, old_first):
    source = Source(state, tmp_path)
    clock = [now()]
    monkeypatch.setattr(ledger, "now", lambda: clock[0])
    monkeypatch.setattr(collector, "now", lambda: clock[0])
    source.operation(PROMPTS[0])
    source.path.write_bytes(b"".join(source.initial.splitlines(keepends=True)[:-2]))
    run(state)
    pending, = rows(state, "SELECT * FROM usage_record")
    assert pending["state"] == "observed"

    def due():
        return rows(state, "SELECT i.*, s.detail_json FROM usage_input i LEFT JOIN usage_scan s USING(operation_id)"
                    " ORDER BY i.session_prompt_seq")

    plans = []

    def prepare(*args, **kwargs):
        plans.append((args, kwargs))

    monkeypatch.setattr(collector, "commit_batch", prepare)
    key = (source.session, "main")
    old = ledger.claim_source(state, "kimi-wire", key, source.session_key)
    collector._source_work(state, due(), old)
    clock[0] += timedelta(seconds=ledger.CLAIM_SECONDS + 1)
    current = ledger.claim_source(state, "kimi-wire", key, source.session_key)
    assert current.token != old.token
    source.operation(PROMPTS[1])
    source.path.write_bytes(source.appended)
    collector._source_work(state, due(), current)
    old_plan, new_plan = plans

    def facts():
        return [rows(state, f"SELECT * FROM {table}") for table in
                ("usage_stream", "usage_scan", "usage_turn_binding", "usage_record", "usage_evidence")]

    def stale():
        before = facts()
        assert ledger.commit_batch(*old_plan[0], **old_plan[1]) is None
        assert facts() == before

    if old_first:
        stale()
    assert ledger.commit_batch(*new_plan[0], **new_plan[1])[1] is True
    if not old_first:
        stale()
    final = rows(state, "SELECT * FROM usage_record ORDER BY usage_id")
    assert len(final) == 2 and final[0]["usage_id"] == pending["usage_id"]
    assert [(row["operation_id"], row["state"]) for row in final] == [("op-1", "settled"), ("op-2", "settled")]
    stream, = rows(state, "SELECT frontier_json FROM usage_stream")
    assert json.loads(stream["frontier_json"])["bytes"] == len(source.appended)
