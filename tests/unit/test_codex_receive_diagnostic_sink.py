"""Real MCP fd 2 briefly loses its reader; check both possible dispositions."""

from contextlib import closing, ExitStack
import json
import os
import sqlite3
import sys
from threading import Event, Thread
from time import sleep

import pytest

from chancery.native.codex import connection
from chancery.tasks.codex import CodexBinding, CodexDriver
from contract.mcp_cases import accepted, db_read, eventually
from peers.codex_frames import THREAD_ID, agent_message_steps, frame, turn_steps
from unit.codex_service_cases import child_probe, delivered_answer, finish_turn, head_when, opening, serve_codex
from unit.test_codex_receive_batches import enqueue
from unit.test_codex_receive_retention import queued_deltas


@pytest.fixture
def log_pipe(lab, monkeypatch):
    fifo = lab.directory / "stderr.fifo"
    os.mkfifo(fifo)
    with ExitStack() as handles:
        def subscribe():
            fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
            return handles.enter_context(os.fdopen(fd, "rb", buffering=0))

        reader = subscribe()
        writer = handles.enter_context(fifo.open("wb", buffering=0))
        start = lab.start

        def start_with_logging(*args, **kwargs):
            if "serve" in args:
                kwargs["stderr"] = writer
            return start(*args, **kwargs)

        monkeypatch.setattr(lab, "start", start_with_logging)
        # Standard CLI setting; fd 2 reports EPIPE on this write.
        lab.env["PYTHONUNBUFFERED"] = "1"
        yield reader, subscribe


def drain(reader):
    blocks = []
    while True:
        try:
            chunk = os.read(reader.fileno(), 65536)
        except BlockingIOError:
            break
        if not chunk:
            break
        blocks.append(chunk)
    return b"".join(blocks)


def dispositions(lab, task, connection, expected, logs):
    reports = []
    stored = set()
    for kind, payload in db_read(lab, """
        SELECT kind,payload FROM codex_evidence WHERE task_id=? AND connection_id=? AND owner_epoch=?
    """, (task, *connection)):
        raw = json.loads(payload)
        if kind == "native_record" and not any(k in raw for k in ("pending_record_ref", "capture_native_record_ref")):
            stored.add(raw.get("receive_seq"))
        elif "receive_seqs" in raw:
            reports.append(raw)
    for line in logs.splitlines():
        if line.startswith(b"{"):
            row = json.loads(line)
            if (row.get("task_id"), row.get("connection_id"), row.get("owner_epoch")) == (task, *connection):
                reports.append(row)
    diagnosed = {seq for row in reports if row.get("code") in {
        "native_receive_drain_incomplete", "native_receive_processing_failed", "native_receive_not_recorded"
    } for seq in row["receive_seqs"]}
    return expected & stored, expected & diagnosed


@pytest.mark.parametrize("disconnect", [False, True], ids=["reader-present", "reader-restarts"])
def test_number_survives_a_log_reader_restart(lab, log_pipe, disconnect):
    reader, subscribe = log_pipe
    item = "rv-recheck-stream"
    opened, prototype, *_ = agent_message_steps(text="sample", item_id=item, phase="commentary")

    def marker(label):
        original = prototype["send"]
        return {"send": dict(original, params=dict(original["params"], delta=label))}

    def records(label):
        return db_read(lab, """
            SELECT connection_id,owner_epoch,json_extract(payload, '$.receive_seq')
            FROM codex_evidence WHERE task_id=? AND kind='native_record'
            AND json_extract(payload,'$.frame.params.itemId')=?
            AND json_extract(payload,'$.frame.params.delta')=?
        """, (head["task_id"], item, label))

    status = {"send": frame("thread-idle", thread_id=THREAD_ID)}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), opened, {"gate": "before-first-marker"}, marker("before"), {"gate": "test-status"},
        status, marker("middle"), {"gate": "control-status"}, status, marker("after"),
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = head_when(mcp, receipt, lambda row: row.get("native_start_evidence"))
    # Put the round's configuration reply before the sequence under test.
    _, round_read = eventually(lambda: lab.peers.received("codex", method="thread/read"), lambda calls: len(calls) == 2)
    lab.peers.wait_for("codex", lambda row: row["event"] == "send" and row["message"].get("id") == round_read["id"])
    lab.peers.release("codex", "before-first-marker")
    [first] = eventually(lambda: records("before"), bool)
    earlier = drain(reader)
    if disconnect:
        reader.close()
    lab.peers.release("codex", "test-status")
    [middle] = eventually(lambda: records("middle"), bool)
    if disconnect:
        reader = subscribe()
    lab.peers.release("codex", "control-status")
    [last] = eventually(lambda: records("after"), bool)
    assert first[:2] == middle[:2] == last[:2]
    assert first[2] + 2 == middle[2] and middle[2] + 2 == last[2]
    assert mcp.close() == 0

    expected = {first[2] + 1, middle[2] + 1}
    raw, diagnosed = dispositions(lab, head["task_id"], first[:2], expected, earlier + drain(reader))
    assert middle[2] + 1 in raw | diagnosed, "the log reader did not recover"
    assert expected == raw | diagnosed, dict(expected=sorted(expected), raw=sorted(raw), diagnosed=sorted(diagnosed))


def test_supported_deltas_keep_a_disposition_after_the_log_recovers(lab, log_pipe):
    reader, subscribe = log_pipe
    control, mcp, head, queued, connection = queued_deltas(lab, busy=True)
    earlier = drain(reader)
    with closing(sqlite3.connect(lab.root / "store" / "state.sqlite3", isolation_level=None)) as db:
        db.execute("BEGIN IMMEDIATE")
        reader.close()
        mcp.send_eof()
        eventually((control / "busy").exists, bool)
        # Reopen after the one-second receive deadline, before the three-second join.
        sleep(1.1)
        reader = subscribe()
        assert mcp.process.poll() is None, "the log must reopen in the same live service"
        db.rollback()
    assert mcp.close() == 0
    expected = {row["receive_seq"] for row in queued}
    raw, diagnosed = dispositions(lab, head["task_id"], connection, expected, earlier + drain(reader))
    assert expected == raw | diagnosed, dict(expected=sorted(expected), raw=sorted(raw), diagnosed=sorted(diagnosed))


def test_recovered_log_returns_old_credits_and_survives_the_next_live_credit_boundary(lab, log_pipe):
    reader, subscribe = log_pipe
    armed = lab.directory / "check-credit"
    blocked = lab.directory / "credit-blocked"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.native.codex.connection import AppServer

        receive = AppServer.receive
        AppServer._QUEUE_FRAMES = 4

        def observe(self, *args, **kwargs):
            packet = receive(self, *args, **kwargs)
            if packet is None and Path({str(armed)!r}).exists() and self.receive_credit_blocked():
                Path({str(blocked)!r}).touch()
            return packet

        AppServer.receive = observe
    """)
    opened, first, second, _ = agent_message_steps(text="offline sink test", item_id="sink-test", phase="commentary")
    answer = "Finished after the log reader returned."
    ignored = {"send": {"method": "fixture/ignored"}}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), opened, {"gate": "broken-log"}, ignored, first,
        {"gate": "after-log-failure"}, second, {"gate": "new-credits"}, *([ignored] * 12), *finish_turn(lab, answer),
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = head_when(mcp, receipt, lambda row: row.get("native_start_evidence"))
    lab.peers.wait_gate("codex", "broken-log")
    reader.close()
    lab.peers.release("codex", "broken-log")
    [notice] = eventually(lambda: db_read(lab, """
        SELECT json_extract(payload,'$.diagnostics_incomplete'),json_extract(payload,'$.raw_receives_incomplete')
        FROM codex_evidence WHERE task_id=? AND kind='receive_observation_incomplete'
    """, (head["task_id"],)), bool)
    assert notice == (1, 0)

    def deltas():
        return db_read(lab, """
            SELECT connection_id,json_extract(payload,'$.receive_seq'),json_extract(payload,'$.frame.params.delta')
            FROM codex_evidence
            WHERE task_id=? AND kind='native_record' AND json_extract(payload,'$.frame.params.itemId')='sink-test'
            ORDER BY event_id
        """, (head["task_id"],))

    [(original_connection, seq, fragment)] = deltas()
    assert fragment == first["send"]["params"]["delta"]
    lab.peers.release("codex", "after-log-failure")
    observed = eventually(deltas, lambda rows: len(rows) == 2)
    assert [row[2] for row in observed] == [step["send"]["params"]["delta"] for step in (first, second)]
    reader = subscribe()
    eventually(lambda: db_read(lab, """
        SELECT json_extract(head_json,'$.receive_observation.state') FROM codex_task WHERE task_id=?
    """, (head["task_id"],)), lambda rows: rows == [("complete",)])
    old_reports = [json.loads(line) for line in drain(reader).splitlines() if line.startswith(b"{")]
    assert any(row.get("connection_id") == original_connection and seq - 1 in row.get("receive_seqs", ())
               for row in old_reports)

    armed.touch()
    lab.peers.release("codex", "new-credits")
    eventually(blocked.exists, bool)
    assert delivered_answer(mcp, head, answer)["prompt_terminal"]
    assert db_read(lab, "SELECT connection_id FROM codex_connection WHERE task_id=?",
                   (head["task_id"],)) == [(original_connection,)]
    assert mcp.close() == 0


def test_blocked_custom_sink_cannot_delay_other_tasks_or_split_pipe_lines(tmp_path, monkeypatch):
    entered, release, exited, stop_reading = Event(), Event(), Event(), Event()

    class BlockedSink:
        def write(self, line):
            entered.set()
            try:
                release.wait()
                return len(line)
            finally:
                exited.set()

        def flush(self):
            pass

    def driver(task):
        task = str(task) * 36
        result = CodexDriver(workspace=str(tmp_path), connection_id=task, owner_epoch=1,
                             record=None, emit=None, owner_guard=None, prepare_prompt=None,
                             prepare_callback_error=None, reply_attempted=None, env={})
        result._task = CodexBinding(task)
        return result

    slow, fast = driver(1), driver(2)
    read_fd, write_fd = os.pipe()
    stream = bytearray()
    with os.fdopen(read_fd, "rb", buffering=0) as reader, os.fdopen(write_fd, "wb", buffering=0) as writer:
        os.set_blocking(read_fd, False)

        def collect():
            while not stop_reading.wait(0.002):
                stream.extend(drain(reader))
            stream.extend(drain(reader))

        def unrelated_logs():
            for index in range(64):
                line = json.dumps({"other_log": index, "message": "other stderr output" * 12}).encode() + b"\n"
                while True:
                    try:
                        os.write(write_fd, line)
                    except BlockingIOError:
                        sleep(0.001)
                    else:
                        break

        collector = Thread(target=collect)
        other = Thread(target=unrelated_logs)
        collector.start()
        other.start()
        try:
            with monkeypatch.context() as patch:
                patch.setattr(sys, "stderr", BlockedSink())
                patch.setattr("chancery.tasks.codex._IGNORED_REPORT_FRAMES", 1)
                enqueue(slow._server, {"method": "fixture/ignored"}, 32)
                assert slow._pump(0) and entered.wait(1)
                patch.setattr(sys, "stderr", writer)
                patch.setattr("chancery.tasks.codex._IGNORED_REPORT_FRAMES", 220)
                for index in range(220):
                    enqueue(fast._server, {"method": "fixture/ignored" if index % 2 == 0 else None}, 32)
                fast._drain()

                def unconfirmed():
                    fast._pump(0)
                    return fast._server.unfinished_receive_sequences()

                eventually(unconfirmed, lambda seqs: seqs == [], timeout=2)
                assert not exited.is_set() and slow._server.unfinished_receive_sequences() == [1]
                assert os.get_blocking(write_fd)
        finally:
            release.set()
            other.join(2)
            stop_reading.set()
            collector.join(2)
    assert exited.wait(1) and not other.is_alive() and not collector.is_alive()
    assert stream.endswith(b"\n")
    lines = stream.splitlines(keepends=True)
    assert all(len(line) <= connection.DIAGNOSTIC_LINE_BYTES for line in lines)
    rows = [json.loads(line) for line in lines]
    assert [row["other_log"] for row in rows if "other_log" in row] == list(range(64))
    reports = [row for row in rows if row.get("code") == "native_receive_not_recorded"]
    assert len(reports) > 1 and {row["task_id"] for row in reports} == {fast._task.task_id}
    assert [seq for row in reports for seq in row["receive_seqs"]] == list(range(1, 221))
    assert all(row["receive_count"] == len(row["receive_seqs"]) for row in reports)
    assert sum(row["ignored_unknown_notifications"] for row in reports) == 110


def test_pipe_write_remains_bounded_when_readiness_races_another_writer(monkeypatch):
    read_fd, write_fd = os.pipe()
    with os.fdopen(read_fd, "rb", buffering=0) as reader, os.fdopen(write_fd, "wb", buffering=0) as writer:
        os.set_blocking(read_fd, False)
        os.set_blocking(write_fd, False)
        with pytest.raises(BlockingIOError):
            while True:
                os.write(write_fd, b"." * connection.DIAGNOSTIC_LINE_BYTES)
        os.set_blocking(write_fd, True)

        class StalePoll:
            def register(self, fd, events):
                self.fd = fd

            def poll(self, _timeout):
                return [(self.fd, connection.select.POLLOUT)]

        try:
            with monkeypatch.context() as patch:
                patch.setattr(connection.select, "poll", StalePoll)
                patch.setattr(sys, "stderr", writer)
                report = connection.queue_receive_diagnostic('{"code":"full_pipe"}\n')
                assert report is not None and report.done.wait(connection.DIAGNOSTIC_TIMEOUT + 0.5)
                assert not report.written
                assert os.get_blocking(write_fd)
        finally:
            assert set(drain(reader)) == {ord(".")}
