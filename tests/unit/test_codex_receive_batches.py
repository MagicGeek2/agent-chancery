"""Receive credit, diagnostic backpressure and the atomic delta boundary."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import sqlite3
import sys
from threading import Event, Thread
from time import monotonic
from types import SimpleNamespace

import pytest

from chancery.native.codex.connection import AppServer, Packet
from chancery.tasks.codex import CodexBinding, CodexDriver, _Turn
from contract.mcp_cases import accepted, eventually
from peers.codex_frames import THREAD_ID, TURN_ID, agent_message_steps, turn_steps
from unit.codex_service_cases import child_probe, delivered_answer, finish_turn, head_when, opening, serve_codex


DELTA = "item/agentMessage/delta"


def enqueue(server, frame, size):
    with server._condition:
        server._unframed += size
        server._complete_lines += 1
    server._enqueue(Packet(message=frame, size=size, received_at=monotonic()), complete=True)


def delta(text, *, item="batch-item"):
    return {"method": DELTA, "params": {"threadId": THREAD_ID, "turnId": TURN_ID, "itemId": item, "delta": text}}


@pytest.mark.parametrize("slow", [False, True], ids=["broken-sink", "blocked-sink"])
def test_diagnostic_failure_keeps_receive_credits_and_does_not_block_following_delta(tmp_path, monkeypatch, slow):
    entered, release, exited = Event(), Event(), Event()

    class Sink:
        def write(self, _):
            entered.set()
            try:
                if slow:
                    assert release.wait(3)
                raise BrokenPipeError
            finally:
                exited.set()

        def flush(self):
            pass

    records = []
    driver = CodexDriver(workspace=str(tmp_path), connection_id="connection", owner_epoch=2,
                         record=lambda record: records.append(record) or {},
                         emit=None, owner_guard=None, prepare_prompt=None, prepare_callback_error=None,
                         reply_attempted=None, env={})
    driver._task = CodexBinding("task")
    binding = CodexBinding("task", "op", "turn")
    turn = _Turn(binding, TURN_ID, "prompt", True)
    driver._writer, driver._active, driver.thread_id = True, TURN_ID, THREAD_ID
    driver._turns[TURN_ID] = turn
    server = driver._server
    monkeypatch.setattr(server, "_QUEUE_BYTES", 128)
    monkeypatch.setattr(sys, "stderr", Sink())
    monkeypatch.setattr("chancery.tasks.codex._IGNORED_REPORT_FRAMES", 2)
    monkeypatch.setattr("chancery.tasks.codex.RECEIVE_DRAIN_TIMEOUT", 0.1)
    first_ready, next_credit = Event(), Event()

    def produce():
        enqueue(server, {"method": "fixture/unknown"}, 40)
        enqueue(server, {"method": "fixture/unknown"}, 40)
        enqueue(server, delta("a"), 40)
        first_ready.set()
        enqueue(server, delta("b"), 100)
        next_credit.set()

    reader = Thread(target=produce, daemon=True)
    reader.start()
    try:
        assert first_ready.wait(1)
        assert driver._pump(0) and driver._pump(0)
        assert entered.wait(1)
        assert driver._pump(0) and turn.answer.deltas == {"batch-item": ["a"]}
        assert [row["receive_seq"] for row in records] == [3]
        assert server._bytes == 80
        assert server.unfinished_receive_sequences() == [1, 2]
        assert not next_credit.is_set()
        release.set()
        assert exited.wait(1)
        observation = eventually(driver.receive_observation, lambda row: row["state"] == "incomplete", timeout=2)
        assert observation["diagnostics_incomplete"] and not observation["raw_receives_incomplete"]
        eventually(server.receive_credit_blocked, bool, timeout=1)
        assert not next_credit.is_set()
        assert not driver._pump(0)
        with pytest.raises(RuntimeError, match="receive credits"):
            driver._pump(0.4)
    finally:
        release.set()
        server.stop_receiving()
        reader.join(1)
    assert next_credit.is_set() and server._bytes == 80
    assert driver.shutdown()["receive_observation"]["raw_receives_incomplete"] is True


def test_ignored_notifications_report_one_count_for_queued_burst(tmp_path, monkeypatch):
    lines = []

    class Sink:
        def write(self, line):
            lines.append(json.loads(line))
            return len(line)

        def flush(self):
            pass

    monkeypatch.setattr(sys, "stderr", Sink())
    driver = CodexDriver(workspace=str(tmp_path), connection_id="connection", owner_epoch=1,
                         record=None, emit=None, owner_guard=None, prepare_prompt=None, prepare_callback_error=None,
                         reply_attempted=None, env={})
    driver._task = CodexBinding("task")
    for _ in range(40):
        enqueue(driver._server, {"method": "fixture/unknown"}, 50)
    driver._drain()
    assert driver.shutdown()["receive_observation"]["state"] == "complete"
    assert len(lines) == 1
    assert (lines[0]["ignored_unknown_notifications"], lines[0]["receive_count"]) == (40, 40)
    assert lines[0]["receive_seqs"] == list(range(1, 41))
    assert not driver._server.unfinished_receive_sequences()


def test_prefix_respects_byte_time_and_receive_windows(tmp_path):
    driver = CodexDriver(workspace=str(tmp_path), connection_id="connection", owner_epoch=1,
                         record=None, emit=None, owner_guard=None, prepare_prompt=None, prepare_callback_error=None,
                         reply_attempted=None, env={})
    server = driver._server
    for text in ("a", "b", "c"):
        enqueue(server, delta(text), 50)
    first, second, third = tuple(server._queue)
    assert server.receive(0) is first
    accepted = lambda packet: packet.message["method"] == DELTA
    assert not server.receive_prefix(accepted, frames=4, size=49, deadline=monotonic() + 1)
    assert not server.receive_prefix(accepted, frames=4, size=250, deadline=monotonic() - 1)
    assert server.receive_prefix(accepted, frames=4, size=250, deadline=monotonic() + 1,
                                 received_by=second.received_at) == [second]
    assert server._queue[0] is third and server._bytes == 150
    server.stop_receiving()
    assert not server.receive_prefix(accepted, frames=4, size=250, deadline=monotonic() + 1)
    assert server.receive(0) is third
    for packet in (first, second, third):
        assert server.finish_receive(packet.receive_seq)
    assert server._bytes == 0


@pytest.mark.parametrize("eof", [False, True], ids=["receive-credit", "consumed-eof"])
def test_poll_returns_to_the_controller_without_another_native_frame(tmp_path, monkeypatch, eof):
    driver = CodexDriver(workspace=str(tmp_path), connection_id="connection", owner_epoch=1,
                         record=lambda _: {}, emit=lambda _: None, owner_guard=None, prepare_prompt=None,
                         prepare_callback_error=None, reply_attempted=None, env={})
    driver._task = CodexBinding("task")
    server = driver._server
    receive = server.receive

    def bounded_receive(timeout, **kwargs):
        assert timeout is not None, "no further native frame is expected"
        return receive(timeout, **kwargs)

    monkeypatch.setattr(server, "receive", bounded_receive)
    if eof:
        server._enqueue(Packet(eof=True), complete=False)
    else:
        done = Event()
        done.set()
        monkeypatch.setattr("chancery.tasks.codex.queue_receive_diagnostic",
                            lambda _: SimpleNamespace(written=True, done=done, deadline=monotonic() + 1))
        enqueue(server, {"method": "fixture/unknown"}, 50)

    assert driver._pump(0)
    assert not driver.poll(None)
    assert not server.unfinished_receive_sequences()


METER = """
from contextlib import contextmanager
import json
from os import environ, _exit
from pathlib import Path
from threading import Event

from chancery.native.codex.connection import AppServer
from chancery.state import write_busy
from chancery.tasks.modeb_controller import ModeBController

control = Path(environ["BATCH_CONTROL"])
fault = environ["BATCH_FAULT"]
ready = Event()
enqueue = AppServer._enqueue
receive = AppServer.receive
record = ModeBController.codex_record
prepare = ModeBController.prepare_delta_commit
stop = ModeBController.stop

def witness(self, packet, *, complete):
    enqueue(self, packet, complete=complete)
    if (packet.message or {}).get("method") == "fixture/burst-end":
        ready.set()

def wait_for_queued_prefix(self, *args, **kwargs):
    packet = receive(self, *args, **kwargs)
    if packet is not None and (packet.message or {}).get("params", {}).get("delta") == "first":
        assert ready.wait(5), "burst did not finish arriving"
    return packet

def prepare_once(self, frames):
    seqs = [frame["receive_seq"] for frame in frames]
    with (control / "prepared.jsonl").open("a") as log:
        print(json.dumps(seqs), file=log)
    commit = prepare(self, frames)

    def try_commit():
        with (control / "attempts.jsonl").open("a") as log:
            print(json.dumps(seqs), file=log)
        try:
            # Force one real projection barrier per tested prefix. Ordinary
            # stream progress remains in memory until the provider barrier.
            projection = self._turns[self.current.operation_id]
            projection.summary.advance(seqs[-1])
            with self.state.write(task=self.current, epoch=self.epoch, timeout=.04) as tx:
                tx.record_turn_summary(self.current, projection.native, through_seq=seqs[-1],
                                       transcript=projection.summary.snapshot(), progress=projection.progress)
                if fault == "before":
                    assert tx._db.in_transaction
                    _exit(81)
            refs = commit()
            for evidence in frames:
                observed(evidence)
        except Exception as exc:
            if write_busy(exc):
                (control / "busy").touch()
            raise
        if fault == "after":
            _exit(82)
        return refs

    return try_commit

def observed(evidence):
    with (control / "observed.jsonl").open("a") as log:
        print(json.dumps(evidence), file=log)

def capture(self, evidence):
    ref = record(self, evidence)
    if evidence.get("direction") == "in" and "receive_seq" in evidence:
        observed(evidence)
    return ref

def observe_stop(self):
    stop(self)
    (control / "stopped").touch()

AppServer._enqueue = witness
AppServer.receive = wait_for_queued_prefix
ModeBController.prepare_delta_commit = prepare_once
ModeBController.codex_record = capture
ModeBController.stop = observe_stop
"""


def live_burst(lab, *, fault="", frames=None):
    control = lab.directory / "batch-control"
    control.mkdir()
    env = child_probe(lab, METER) | {"BATCH_CONTROL": str(control), "BATCH_FAULT": fault}
    burst = frames or [delta("first"), *[delta(str(i)) for i in range(1, 28)]]
    replies = [{"recv": {"id": frame["id"], "error": {"code": -32601}}} for frame in burst if "id" in frame]
    answer = "Batch receipt fixture."
    start = agent_message_steps(text="fixture", phase="commentary", item_id="batch-item")[0]
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), start, {"gate": "stream"},
        *({"send": frame} for frame in burst),
        {"send": {"method": "fixture/burst-end"}}, *replies, {"gate": "complete"}, *finish_turn(lab, answer),
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    task = head_when(mcp, receipt, lambda row: row.get("native_start_evidence"))
    lab.peers.wait_gate("codex", "stream")
    return mcp, task, control, answer


def observed_frames(lab, task):
    log = lab.directory / "batch-control" / "observed.jsonl"
    return [raw for line in log.read_text().splitlines() if (raw := json.loads(line)).get("task_id") == task]


def batch_frames(lab, task):
    return [(index, raw) for index, raw in enumerate(observed_frames(lab, task))
            if raw["method"] == DELTA and raw["frame"]["params"].get("itemId") == "batch-item"]


def test_busy_retries_whole_prepared_delta_prefix_before_callback(lab):
    callback = {"id": 9100, "method": "fixture/unsupported", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}}
    frames = [delta("first"), *[delta(str(i)) for i in range(1, 28)], callback, *[delta(str(i)) for i in range(28, 31)]]
    mcp, task, control, answer = live_burst(lab, frames=frames)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3", isolation_level=None)) as blocker:
        blocker.execute("BEGIN IMMEDIATE")
        lab.peers.release("codex", "stream")
        eventually((control / "busy").exists, bool, timeout=6)
        assert not batch_frames(lab, task["task_id"])
        assert all(frame.get("id") != 9100 for frame in lab.peers.received("codex"))
        blocker.rollback()
    eventually(lambda: batch_frames(lab, task["task_id"]), lambda rows: len(rows) == 31)
    lab.peers.release("codex", "complete")
    assert delivered_answer(mcp, task, answer)["prompt_terminal"]
    assert mcp.close() == 0
    prepared = [json.loads(line) for line in (control / "prepared.jsonl").read_text().splitlines()]
    attempts = [json.loads(line) for line in (control / "attempts.jsonl").read_text().splitlines()]
    assert [len(batch) for batch in prepared[:3]] == [24, 4, 3]
    assert attempts[:2] == [prepared[0], prepared[0]]
    arrivals = batch_frames(lab, task["task_id"])
    assert [raw["receive_seq"] for _, raw in arrivals] == [seq for batch in prepared[:3] for seq in batch]
    assert [raw["frame"] for _, raw in arrivals] == [frame for frame in frames if frame["method"] == DELTA]
    [callback_index] = [index for index, raw in enumerate(observed_frames(lab, task["task_id"]))
                        if raw["frame"].get("id") == 9100]
    assert arrivals[27][0] < callback_index < arrivals[28][0]


def test_shutdown_retries_started_batch_then_archives_its_sealed_tail(lab):
    mcp, task, control, _ = live_burst(lab)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3", isolation_level=None)) as blocker:
        blocker.execute("BEGIN IMMEDIATE")
        lab.peers.release("codex", "stream")
        eventually((control / "busy").exists, bool, timeout=6)
        mcp.send_eof()
        eventually((control / "stopped").exists, bool, timeout=3)
        assert not batch_frames(lab, task["task_id"])
        blocker.rollback()
    assert mcp.close() == 0
    [batch] = [json.loads(line) for line in (control / "prepared.jsonl").read_text().splitlines()]
    attempts = [json.loads(line) for line in (control / "attempts.jsonl").read_text().splitlines()]
    assert len(batch) == 24 and len(attempts) >= 2 and all(attempt == batch for attempt in attempts)
    arrivals = batch_frames(lab, task["task_id"])
    assert [raw["receive_seq"] for _, raw in arrivals] == list(range(batch[0], batch[0] + 28))
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize(("fault", "committed"), [("before", 0), ("after", 24)])
def test_delta_batch_wal_reopens_at_one_commit_boundary(lab, fault, committed):
    mcp, task, control, _ = live_burst(lab, fault=fault)
    lab.peers.release("codex", "stream")
    assert mcp.process.wait(timeout=8) == (81 if fault == "before" else 82)
    [prepared] = [json.loads(line) for line in (control / "prepared.jsonl").read_text().splitlines()]
    assert len(prepared) == 24
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as reopened:
        durable, transcript = reopened.execute("""
            SELECT last_seq, transcript FROM turn WHERE turn_id=?
        """, (task["turn_id"],)).fetchone()
        if committed:
            assert durable == prepared[committed - 1]
        else:
            assert durable < prepared[0]
        assert json.loads(transcript).get("through_seq", durable) == durable
        assert reopened.execute("PRAGMA foreign_key_check").fetchall() == []
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def test_codex_wake_skips_a_guarded_send_and_interrupts_a_wait(tmp_path):
    server = AppServer(["fixture"], str(tmp_path), {}, write_timeout=1)
    queued, entered = Event(), Event()

    def interrupted():
        entered.set()
        return queued.is_set()

    def poll():
        with server.interruptible_receive(interrupted):
            return server.receive(5)

    with ThreadPoolExecutor(max_workers=1) as workers:
        # A status read can queue work while the writer holds its first-byte
        # guard. It must return without waiting for native I/O.
        with server.write_guard():
            queued.set()
            assert workers.submit(server.wake_receiver).result(timeout=2) is None
        assert workers.submit(poll).result(timeout=2) is None
        assert entered.is_set()

        # Once a receiver is asleep it still needs the actual notification.
        entered.clear()
        queued.clear()
        waiting = workers.submit(poll)
        assert entered.wait(2)
        queued.set()
        server.wake_receiver()
        assert waiting.result(timeout=2) is None
