"""Collect usage through persistent Mode B scans and bound native logs."""

from contextlib import nullcontext
import json
from pathlib import Path
import shutil
import subprocess
import time
from threading import Event

import pytest

from chancery.common import fingerprint
from chancery.state.generation import open_state
from chancery.state.modeb_projection import TurnProjection
from chancery.state.modeb_store import NativeBinding, ReserveRequest, TerminalEvidence, WriteEvidence
from chancery.state.types import AdmissionKey
from chancery.usage import modeb
from chancery.usage.collector import Collector
from chancery.usage.pricing import Pricing
from chancery.usage.report import ledger_report
from chancery.usage.source import canonical, decoded, sha


FIXTURES = Path(__file__).parents[1] / "fixtures" / "usage"
PROMPTS = ["Fixture usage round one.", "Fixture usage round two."]


class Source:
    def __init__(self, state, root, provider="kimi"):
        self.state, self.provider = state, provider
        self.home = root / "home"
        self.workspace = root / "workspace"
        self.task = None
        self.num = 0
        if provider == "kimi":
            self.initial = (FIXTURES / "kimi-new.wire.jsonl").read_bytes()
            self.appended = (FIXTURES / "kimi-followup.wire.jsonl").read_bytes()
            native_state = (FIXTURES / "kimi-state.json").read_bytes()
            self.session = json.loads(native_state)["id"]
            key = "wd_workspace_" + sha(str(self.workspace).encode())[:12]
            directory = self.home / "sessions" / key / self.session
            self.path = directory / "agents/main/wire.jsonl"
            self.path.parent.mkdir(parents=True)
            (directory / "state.json").write_bytes(native_state)
        else:
            self.initial = self._dsh_fixture("dsh-new.session.v4.jsonl")
            self.appended = self._dsh_fixture("dsh-followup.session.v4.jsonl.zstd")
            self.session = json.loads(self.initial.splitlines()[0])["id"]
            key = "-" + str(self.workspace).replace("/", "-") + "--"
            self.path = self.home / "sessions" / key / self.session / "session.v4.jsonl"
            self.path.parent.mkdir(parents=True)

    def _dsh_fixture(self, name):
        return decoded((FIXTURES / name).read_bytes(), name).replace(b"<WORKSPACE>", str(self.workspace).encode())

    def operation(self, prompt, *, started=True, write_phase="sent", lease=None, after_turn=None):
        if started:
            self.num += 1
        name = f"turn-{self.num}" if started else "definitely-unsent"
        key = AdmissionKey(self.provider, "followup" if self.task else "dispatch", name, fingerprint(name), 1)
        operation = self.state.admission_store.reserve(ReserveRequest(
            key, str(self.workspace), "fixture", prompt, task_id=self.task,
        )).ref
        self.task = operation.task_id
        held = lease is not None
        lock = nullcontext(lease) if held else self.state.leases.try_acquire("task", self.task, owner_id="fixture")
        with lock as writer:
            with self.state.write() as tx:
                epoch = tx._db.execute("SELECT owner_epoch FROM task WHERE task_id=?", (self.task,)).fetchone()[0]
                if not held:
                    epoch = tx.claim_owner(self.task, epoch, lease=writer).epoch
                if not started:
                    tx.fail_unarmed_prompt(operation, "native_start_failed", lease=writer)
                    return operation
                native = NativeBinding(str(self.home), self.session, "fixture-connection", epoch, self.num, name,
                                       basis="session/new" if self.num == 1 else "session/load")
                ref = tx.bind_turn(operation, native, {}, lease=writer)
                action = tx.begin_action(ref, "prompt", name, fingerprint(name), lease=writer,
                                         intent={"parameters": {"prompt_text_sha256": sha(prompt.encode())}})
                armed = tx.arm(action, lease=writer).action
                size = None if write_phase == "unknown" else 1
                receipt = tx.record_write(armed, WriteEvidence(write_phase, size, "fixture"), lease=writer)
            TurnProjection(self.state, ref, native).barrier(
                terminal=TerminalEvidence("completed", native, {"native_state": "end_turn"}),
                outcome="succeeded",
            )
            if after_turn is not None:
                after_turn(ref, receipt, writer)
        return ref


@pytest.fixture
def state(tmp_path):
    with open_state(tmp_path / "chancery") as instance:
        yield instance


def rows(state, sql):
    with state.read() as db:
        return [dict(row) for row in db.execute(sql)]


def scan(state):
    return Collector(state, Event(), Event()).scan_once()


def report(state, task=None):
    return ledger_report(state, Pricing(), {"task_id": task})


def test_pending_scan_can_retry_after_restart_and_only_settles_its_revision(tmp_path, monkeypatch):
    root = tmp_path / "chancery"
    monkeypatch.setattr(modeb, "_RETRY_US", 0)
    with open_state(root) as state:
        source = Source(state, tmp_path)
        first = source.operation(PROMPTS[0])
        scan(state)
        [pending] = report(state, first.task_id)["pending"]
        assert pending["state"] == "pending" and pending["unknown_limits"] == ["no_native_source"]
        [scan_row] = rows(state, "SELECT state,revision FROM usage_ledger")
        assert scan_row == {"state": "pending", "revision": 1}
    source.path.write_bytes(source.initial)
    with open_state(root) as reopened:
        scan(reopened)
        [unit] = report(reopened, source.task)["records"]
        assert (unit["turn_id"], unit["total_tokens"]) == (first.turn_id, 26045)
        assert rows(reopened, "SELECT state,revision FROM usage_ledger WHERE kind='scan'") == [
            {"state": "settled", "revision": 2},
        ]
        assert report(reopened)["pending"] == []


@pytest.mark.parametrize("first_phase", ["sent", "unknown"])
def test_same_text_requires_a_distinct_native_prompt_in_the_bound_prefix(state, tmp_path, monkeypatch, first_phase):
    source = Source(state, tmp_path)
    source.path.write_bytes(source.initial)
    monkeypatch.setattr(modeb, "_RETRY_US", 0)

    def observe(first, receipt, lease):
        second = source.operation(PROMPTS[0], lease=lease)
        scan(state)
        initial = report(state)
        if first_phase == "unknown":
            assert initial["records"] == []
            assert {row["turn_id"] for row in initial["pending"]} == {first.turn_id, second.turn_id}
        else:
            [settled] = initial["records"]
            [unbound] = initial["pending"]
            assert settled["turn_id"] == first.turn_id and unbound["turn_id"] == second.turn_id
        source.path.write_bytes(source.appended.replace(PROMPTS[1].encode(), PROMPTS[0].encode()))
        if first_phase == "unknown":
            scan(state)
            assert report(state)["records"] == []
            assert all(row["total_tokens"] is None for row in report(state)["pending"])
            # A later independent confirmation belongs to the same fenced
            # action attempt. The two journal messages did not establish it.
            proof = source.initial.splitlines(keepends=True)[-1]
            with state.write(task=first) as tx:
                tx.record_write(receipt, WriteEvidence("confirmed", 1, "verified_original_journal",
                                                      native_confirmed=True, source_sha256=sha(proof)), lease=lease)
        scan(state)
        assert [record["turn_id"] for record in report(state)["records"]] == [first.turn_id, second.turn_id]
        assert not report(state)["pending"]

    source.operation(PROMPTS[0], write_phase=first_phase, after_turn=observe)


def test_known_not_sent_slot_can_be_skipped_even_with_same_prompt(state, tmp_path):
    source = Source(state, tmp_path)
    source.path.write_bytes(source.initial)
    abandoned = source.operation(PROMPTS[0], started=False)
    sent = source.operation(PROMPTS[0])
    scan(state)
    [record] = report(state)["records"]
    assert abandoned.turn_id is None and sent.turn_id == record["turn_id"]
    assert record["operation_id"] == sent.operation_id and record["total_tokens"] == 26045


@pytest.mark.parametrize("wrong_identity", ["session", "workspace", None])
def test_dsh_validates_header_before_counting(state, tmp_path, monkeypatch, wrong_identity):
    source = Source(state, tmp_path, "dsh")
    original = source.initial
    if wrong_identity:
        lines = original.splitlines(keepends=True)
        header = json.loads(lines[0])
        header["id" if wrong_identity == "session" else "cwd"] = "another"
        original = json.dumps(header).encode() + b"\n" + b"".join(lines[1:])
    source.path.write_bytes(original)
    source.operation(PROMPTS[0])
    monkeypatch.setattr(modeb, "_RETRY_US", 0)
    scan(state)
    if wrong_identity:
        assert not report(state)["records"]
        assert report(state)["pending"][0]["total_tokens"] is None
        source.path.write_bytes(source.initial)
        scan(state)
    [record] = report(state)["records"]
    assert record["total_tokens"] == 5621


def test_worker_wakes_retries_and_joins(state, tmp_path, monkeypatch):
    source = Source(state, tmp_path)
    monkeypatch.setattr(modeb, "_RETRY_US", 30_000)
    wake, stopped = Event(), Event()
    worker = Collector(state, wake, stopped)
    with worker:
        source.operation(PROMPTS[0])
        end = time.monotonic() + 2
        while time.monotonic() < end and not report(state)["pending"]:
            time.sleep(.01)
        assert report(state)["pending"]
        source.path.write_bytes(source.initial)
        while time.monotonic() < end and not report(state)["records"]:
            time.sleep(.01)
        assert report(state)["totals"]["total_tokens"] == 26045
    assert not worker._thread.is_alive()


def test_stale_task_revision_leaves_scan_available_for_the_next_collector(state, tmp_path, monkeypatch):
    source = Source(state, tmp_path)
    source.path.write_bytes(source.initial)
    ref = source.operation(PROMPTS[0])
    bind = modeb._bound_ranges

    def concurrent_write(*args):
        result = bind(*args)
        with state.write() as tx:
            tx._db.execute("UPDATE task SET revision=revision+1 WHERE task_id=?", (ref.task_id,))
        return result

    with monkeypatch.context() as patch:
        patch.setattr(modeb, "_bound_ranges", concurrent_write)
        scan(state)
    assert rows(state, "SELECT state,revision FROM usage_ledger") == [{"state": "pending", "revision": 0}]
    scan(state)
    assert report(state)["totals"]["total_tokens"] == 26045


def test_same_source_lease_prevents_other_collector_from_changing_proof(state, tmp_path):
    from chancery.state.modeb_usage import usage_stream

    source = Source(state, tmp_path)
    source.path.write_bytes(source.initial)
    first = source.operation(PROMPTS[0])
    stream = usage_stream(source.provider, str(source.home), source.session)
    with open_state(state.root) as peer:
        with state.leases.try_acquire("host", f"usage:{stream}") as lease:
            lease.verify()
            scan(peer)
            assert rows(peer, "SELECT revision FROM usage_ledger") == [{"revision": 0}]
        scan(peer)
        scan(state)
        [settled] = report(state)["records"]
        assert settled["turn_id"] == first.turn_id and settled["total_tokens"] == 26045
        assert rows(state, "SELECT revision FROM usage_ledger WHERE kind='scan'") == [{"revision": 1}]


def _journal(entries):
    return b"".join(canonical(row).encode() + b"\n" for row in entries)


@pytest.mark.parametrize("after_terminal", [False, True])
def test_collector_reports_known_dsh_usage_alongside_an_unrecognized_event(state, tmp_path, after_terminal):
    source = Source(state, tmp_path, "dsh")
    original = source.operation(PROMPTS[0])
    native = [json.loads(line) for line in source.initial.splitlines()]
    native[0]["version"] = 17
    known = next(row for row in native if row["type"] == "assistant/message")
    extra = {**known, "type": "assistant/settlement", "data": {**known["data"], "attemptId": "unknown"}}
    native.insert(len(native) if after_terminal else len(native) - 1, extra)
    for seq, row in enumerate(native[1:]):
        row["seq"] = seq
    source.path.with_name("session.v17.jsonl").write_bytes(_journal(native))
    scan(state)
    [unit] = report(state)["records"]
    assert (unit["turn_id"], unit["state"], unit["total_tokens"]) == (original.turn_id, "settled", 5621)
    assert report(state)["pending"] == []


@pytest.mark.parametrize("conflict", ["session", "turn", "prior-range"])
def test_dsh_suffix_identity_conflict_cannot_change_the_prior_turn(state, tmp_path, monkeypatch, conflict):
    monkeypatch.setattr(modeb, "_RETRY_US", 0)
    source = Source(state, tmp_path, "dsh")
    source.path.write_bytes(source.initial)
    first = source.operation(PROMPTS[0])
    scan(state)
    [verified] = report(state)["records"]
    assert verified["turn_id"] == first.turn_id and verified["total_tokens"] == 5621
    second = source.operation(PROMPTS[1])
    good = source.appended[len(source.initial):]
    suffix = [json.loads(row) for row in good.splitlines()]
    if conflict == "session":
        row = next(row for row in suffix if row["type"] == "assistant/message")
        row["data"]["sessionId"] = "unrelated-session"
    elif conflict == "turn":
        row = next(row for row in suffix if row["type"] == "turn/start")
        row["data"]["turn"] = 1
    initial = source.initial.replace(b"5621", b"5622") if conflict == "prior-range" else source.initial
    source.path.write_bytes(initial + _journal(suffix))
    scan(state)
    assert report(state)["records"] == [verified]
    [pending] = report(state)["pending"]
    assert pending["turn_id"] == second.turn_id and pending["total_tokens"] is None
    source.path.write_bytes(source.appended)
    scan(state)
    assert [(item["turn_id"], item["total_tokens"]) for item in report(state)["records"]] == [
        (first.turn_id, 5621), (second.turn_id, 5662),
    ]


@pytest.mark.parametrize("incremental", [False, True], ids=["one-pass", "already-verified"])
@pytest.mark.parametrize("kind", ["assistant/attempt", "assistant/settlement"])
def test_dsh_late_usage_does_not_misattribute_or_block_the_next_turn(state, tmp_path, incremental, kind):
    source = Source(state, tmp_path, "dsh")
    first = source.operation(PROMPTS[0])
    if incremental:
        source.path.write_bytes(source.initial)
        scan(state)
    second = source.operation(PROMPTS[1])
    known = next(event for line in source.initial.splitlines()
                 if (event := json.loads(line))["type"] == "assistant/message")
    next_seq = source.initial.count(b"\n") - 1
    extra = {**known, "type": kind, "data": {**known["data"], "attemptId": "late-attempt", "message": {}}}
    appended = [json.loads(line) for line in source.appended[len(source.initial):].splitlines()]
    rewritten = [{**event, "seq": seq} for seq, event in enumerate((extra, *appended), next_seq)]
    source.path.write_bytes(source.initial + _journal(rewritten))
    scan(state)
    ledger = report(state)
    all_first = [item["total_tokens"] for item in ledger["records"] if item["turn_id"] == first.turn_id]
    all_second = [item["total_tokens"] for item in ledger["records"] if item["turn_id"] == second.turn_id]
    assert all_first == [5621] * (2 if kind == "assistant/attempt" else 1)
    assert all_second == [5662]
    assert ledger["pending"] == []


def test_dsh_reuses_complete_compressed_frame_before_incomplete_tail(state, tmp_path):
    if not (zstd := shutil.which("zstd")):
        pytest.skip("zstd is unavailable for the compressed wire fixture")
    source = Source(state, tmp_path, "dsh")
    log = source.path.with_suffix(".jsonl.zstd")
    prefix, suffix = [subprocess.run([zstd, "-qc"], input=part, capture_output=True, check=True, timeout=5).stdout
                      for part in (source.initial, source.appended[len(source.initial):])]
    first = source.operation(PROMPTS[0])
    log.write_bytes(prefix + suffix[:3])
    scan(state)
    [settled] = report(state)["records"]
    assert settled["turn_id"] == first.turn_id and settled["total_tokens"] == 5621
    second = source.operation(PROMPTS[1])
    log.write_bytes(prefix + suffix)
    scan(state)
    assert [(item["turn_id"], item["total_tokens"]) for item in report(state)["records"]] == [
        (first.turn_id, 5621), (second.turn_id, 5662),
    ]
