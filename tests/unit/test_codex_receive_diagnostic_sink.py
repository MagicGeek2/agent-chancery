"""Real MCP fd 2 briefly loses its reader; check both possible dispositions."""

from contextlib import closing, ExitStack
import json
import os
import sqlite3
from time import sleep

import pytest

from contract.mcp_cases import accepted, db_read, eventually
from peers.codex_frames import THREAD_ID, agent_message_steps, frame, turn_steps
from unit.codex_service_cases import head_when, opening, serve_codex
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
