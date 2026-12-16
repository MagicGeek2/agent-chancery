"""Exercise the real MCP closure and the SQLite write-lock boundary."""

from contextlib import closing
from hashlib import sha256
import json
import sqlite3
from time import monotonic

import pytest

from contract.mcp_cases import accepted, db_read, eventually, released_owner
from peers.codex_frames import THREAD_ID, agent_message_steps, frame, turn_steps
from unit.codex_service_cases import child_probe, delivered_answer, finish_turn, head_when, opening, selected_turn, serve_codex


ITEM = "offline-queue-witness"
DELTA = "item/agentMessage/delta"
ANSWER = "original delivered answer"


def receive_witness(lab, *, extra="", busy=False, stalled_projection=False, routing_fault=False, hold_retirement=False):
    control = lab.directory / "receive-witness"
    control.mkdir()
    env = child_probe(lab, """
        import json
        import os
        from hashlib import sha256
        from pathlib import Path
        import sqlite3
        import sys
        from threading import Event
        from time import monotonic, sleep

        if "serve" in sys.argv:
            from chancery.native.codex.connection import AppServer
            from chancery.tasks.codex import CodexDriver
            from chancery.tasks.modeb_controller import ModeBController as CodexController

            control = Path(os.environ["RV_RECEIVE_WITNESS"])
            stopped = Event()
            poll = CodexController._poll
            stop = CodexController.stop
            enqueue = AppServer._enqueue
            record = CodexController.codex_record
            emit = CodexController.codex_event
            route = CodexDriver._route
            shutdown = CodexDriver.shutdown

            def matches(frame):
                return (frame or {}).get("method") == "item/agentMessage/delta" and (
                    frame["params"].get("itemId") == "offline-queue-witness"
                )

            def save(name, value):
                temporary = control / (name + ".tmp")
                temporary.write_text(json.dumps(value), encoding="utf-8")
                temporary.replace(control / name)

            def park_after_poll(self):
                poll(self)
                if (control / "arm").exists() and not (control / "parked").exists():
                    (control / "parked").touch()
                    if os.environ.get("RV_ROUTING_FAULT") or os.environ.get("RV_HOLD_RETIREMENT"):
                        deadline = monotonic() + 8
                        while not (control / "release-park").exists() and not stopped.is_set():
                            assert monotonic() < deadline, "the test did not release the task"
                            sleep(0.01)
                        if os.environ.get("RV_HOLD_RETIREMENT"):
                            self.native.shutdown()
                    else:
                        assert stopped.wait(8), "the MCP shutdown did not stop its task"

            def observe_stop(self):
                stop(self)
                (control / "stopped").touch()
                stopped.set()

            def observe_enqueue(self, packet, *, complete):
                enqueue(self, packet, complete=complete)
                if complete and matches(packet.message):
                    with self._condition:
                        queued = [{"receive_seq": item.receive_seq, "message": item.message}
                                  for item in self._queue if matches(item.message)]
                    save("queued.json", queued)
                if complete and (packet.message or {}).get("method") == "thread/status/changed":
                    with self._condition:
                        save("filtered-status.json", self._receive_seq)

            def observe_record(self, evidence):
                if evidence.get("direction") != "in" or not matches(evidence.get("frame")):
                    ref = record(self, evidence)
                    if evidence.get("direction") == "in" and "receive_seq" in evidence:
                        log_record(evidence)
                    return ref
                if not (control / "receipt.json").exists():
                    save("receipt.json", evidence)
                with (control / "attempts.jsonl").open("a", encoding="utf-8") as output:
                    print(json.dumps(evidence), file=output)
                try:
                    if os.environ.get("RV_OBSERVE_BUSY"):
                        # Inject a short fenced publication at this receive cut.
                        # Production coalesces ordinary deltas until a barrier.
                        with self.state.write(task=self.current, epoch=self.epoch, timeout=.04):
                            pass
                    ref = record(self, evidence)
                    log_record(evidence)
                    return ref
                except sqlite3.OperationalError as error:
                    if error.sqlite_errorcode == sqlite3.SQLITE_BUSY:
                        (control / "busy").touch()
                    raise

            def log_record(evidence):
                blob = json.dumps(evidence)
                with (control / "received.jsonl").open("a") as log:
                    print(json.dumps([sha256(blob.encode()).hexdigest(), blob]), file=log)

            prepare = CodexController.prepare_delta_commit
            def observe_batch(self, frames):
                commit = prepare(self, frames)
                def apply():
                    refs = commit()
                    for evidence in frames:
                        log_record(evidence)
                    return refs
                return apply

            reap = CodexDriver._reap_receive_reports
            def log_state(self, *args, **kwargs):
                reap(self, *args, **kwargs)
                if any(row.failed for row in self._receive_reports):
                    save("failed.json", [True, self._receive_gap])
                elif not self._receive_reports and (control / "failed.json").exists():
                    (control / "recovered").touch()

            def hold_projection(self, event):
                if (os.environ.get("RV_STALL_PROJECTION") and event.get("kind") == "configuration"
                        and event.get("method") == "thread/settings/updated"):
                    (control / "projecting").touch()
                    deadline = monotonic() + 8
                    while not (control / "begin-projection").exists():
                        assert monotonic() < deadline, "the test did not release the configuration write"
                        sleep(0.01)
                    # Keep this actual projection write behind the test lock.
                    with self.state.write(task=self.current, epoch=self.epoch, timeout=4):
                        pass
                ref = emit(self, event)
                if (control / "park-after-answer").exists() and event.get("kind") == "answer" and event.get("final"):
                    (control / "parked").touch()
                    assert stopped.wait(8), "the MCP did not stop the writer after final publication"
                return ref

            def fail_first_delta(self, packet):
                if matches(packet.message) and not (control / "fault.json").exists():
                    save("fault.json", packet.receive_seq)
                    raise ValueError("injected routing failure after dequeue")
                return route(self, packet)

            def hold_driver_shutdown(self):
                (control / "detached").touch()
                Event().wait(10)
                return shutdown(self)

            CodexController._poll = park_after_poll
            CodexController.stop = observe_stop
            AppServer._enqueue = observe_enqueue
            CodexController.codex_record = observe_record
            CodexController.prepare_delta_commit = observe_batch
            CodexDriver._reap_receive_reports = log_state
            if os.environ.get("RV_STALL_PROJECTION") or (control / "park-after-answer").exists():
                CodexController.codex_event = hold_projection
            if os.environ.get("RV_ROUTING_FAULT"):
                CodexDriver._route = fail_first_delta
            if os.environ.get("RV_HOLD_RETIREMENT"):
                CodexDriver.shutdown = hold_driver_shutdown
    """ + "\n" + extra) | {"RV_RECEIVE_WITNESS": str(control),
            "RV_OBSERVE_BUSY": "1" if busy else "",
            "RV_STALL_PROJECTION": "1" if stalled_projection else "",
            "RV_ROUTING_FAULT": "1" if routing_fault else "",
            "RV_HOLD_RETIREMENT": "1" if hold_retirement else ""}
    return control, env


def queued_deltas(lab, *, delivered=False, busy=False, routing_fault=False, hold_retirement=False):
    control, env = receive_witness(lab, busy=busy, routing_fault=routing_fault, hold_retirement=hold_retirement)
    if delivered:
        (control / "park-after-answer").touch()
    messages = agent_message_steps(text="native delta before MCP closes", item_id=ITEM, phase="commentary")
    deltas = messages[1:-1]
    assert len(deltas) == 2
    # Keep the routing fault on a single-frame receive. The two numbered
    # deltas can both be pending without being one continuous delta prefix.
    burst = [deltas[0], {"send": {"method": "fixture/batch-boundary"}}, deltas[1]] if routing_fault else deltas
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *(finish_turn(lab, ANSWER) if delivered else [messages[0]]),
        *([] if delivered else [
            {"gate": "wake-executor"}, {"send": frame("thread-idle", thread_id=THREAD_ID)},
        ]),
        {"gate": "before-deltas"}, *burst,
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = (delivered_answer(mcp, receipt, ANSWER) if delivered else
            head_when(mcp, receipt, lambda found: found.get("native_start_evidence")))
    assert head["prompt_terminal"] is delivered
    if not delivered:
        lab.peers.wait_gate("codex", "wake-executor")
        (control / "arm").touch()
        lab.peers.release("codex", "wake-executor")
    lab.peers.wait_gate("codex", "before-deltas")
    eventually((control / "parked").exists, bool)
    lab.peers.release("codex", "before-deltas")
    queued = numbered_deltas(control, deltas, gap=2 if routing_fault else 1)
    [connection] = db_read(lab, """
        SELECT b.connection_id,b.owner_epoch FROM turn b JOIN operation o ON o.id=b.op
        JOIN task t ON t.id=o.task WHERE t.task_id=?
    """, (head["task_id"],))
    return control, mcp, head, queued, connection


def numbered_deltas(control, deltas, *, gap=1):
    def pending():
        path = control / "queued.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else []

    queued = eventually(pending, lambda rows: len(rows) == 2)
    assert [row["message"] for row in queued] == [step["send"] for step in deltas]
    assert queued[1]["receive_seq"] == queued[0]["receive_seq"] + gap
    return queued


def observed_records(lab, task):
    """Read only the test observer at the current driver's acceptance boundary."""
    log = lab.directory / "receive-witness" / "received.jsonl"
    if log.exists():
        for line in log.read_text().splitlines():
            digest, blob = json.loads(line)
            assert sha256(blob.encode()).hexdigest() == digest
            raw = json.loads(blob)
            if raw.get("task_id") == task and "capture_native_record_ref" not in raw:
                yield raw


def retained_deltas(lab, task, connection):
    return [{"receive_seq": raw["receive_seq"], "message": raw["frame"]}
            for raw in observed_records(lab, task)
            if raw["method"] == DELTA and (raw["connection_id"], raw["owner_epoch"]) == connection
            and raw["frame"]["params"]["itemId"] == ITEM]


def receive_diagnostics(lab):
    stderr = (lab.directory / "mcp-1.stderr").read_text(encoding="utf-8")
    return [json.loads(line) for line in stderr.splitlines() if line.startswith("{")]


@pytest.mark.parametrize("delivered", (False, True), ids=("active", "already-delivered"))
def test_mcp_stdin_eof_preserves_already_queued_native_updates(lab, delivered):
    control, mcp, head, queued, connection = queued_deltas(lab, delivered=delivered)
    writes = lab.peers.received("codex")
    assert [frame.get("method") for frame in writes].count("turn/start") == 1
    if delivered:
        before = selected_turn(mcp, head)
        query = "SELECT terminal_kind,terminal_basis,attribution FROM turn WHERE turn_id=?"
        durable = db_read(lab, query, (head["turn_id"],))
        assert durable[0][0] == before["terminal_kind"] and json.loads(durable[0][2])["final"]
        data = db_read(lab, "SELECT a.body FROM answer_blob a JOIN turn b ON b.op=a.op WHERE b.turn_id=?", (head["turn_id"],))
        assert data == [(ANSWER.encode(),)]

    assert mcp.close() == 0
    assert (control / "stopped").exists()
    assert released_owner(lab, head["task_id"], connection[1])
    assert retained_deltas(lab, head["task_id"], connection) == queued
    assert lab.peers.received("codex") == writes
    filtered = json.loads((control / "filtered-status.json").read_text(encoding="utf-8"))
    assert any(row["code"] == "native_receive_not_recorded" and filtered in row["receive_seqs"]
               for row in receive_diagnostics(lab))
    if delivered:
        assert db_read(lab, query, (head["turn_id"],)) == durable
        assert db_read(lab, "SELECT a.body FROM answer_blob a JOIN turn b ON b.op=a.op WHERE b.turn_id=?", (head["turn_id"],)) == data


def test_mcp_routes_the_remaining_queue_after_an_unhandled_receive_exception(lab):
    control, mcp, head, queued, connection = queued_deltas(lab, routing_fault=True)
    writes = lab.peers.received("codex")
    (control / "release-park").touch()
    read = lambda: retained_deltas(lab, head["task_id"], connection)
    assert eventually(read, bool) == queued[1:]
    assert mcp.close() == 0
    assert json.loads((control / "fault.json").read_text(encoding="utf-8")) == queued[0]["receive_seq"]
    [failure] = [row for row in receive_diagnostics(lab) if row.get("code") == "native_receive_processing_failed"]
    assert (failure["task_id"], failure["connection_id"], failure["owner_epoch"]) == (head["task_id"], *connection)
    assert failure["receive_seqs"] == [queued[0]["receive_seq"]]
    assert read() == queued[1:]
    assert lab.peers.received("codex") == writes


def test_mcp_reports_already_detached_connection_when_shutdown_interrupts_retirement(lab):
    control, mcp, head, queued, connection = queued_deltas(lab, hold_retirement=True)
    writes = lab.peers.received("codex")
    (control / "release-park").touch()
    eventually((control / "detached").exists, bool)
    assert mcp.close(timeout=7) == 0
    [incomplete] = [row for row in receive_diagnostics(lab) if row["code"] == "native_receive_drain_incomplete"]
    assert (incomplete["task_id"], incomplete["connection_id"], incomplete["owner_epoch"]) == (
        head["task_id"], *connection,
    )
    assert incomplete["receive_seqs"] == [row["receive_seq"] for row in queued]
    assert retained_deltas(lab, head["task_id"], connection) == []
    assert lab.peers.received("codex") == writes


def test_received_delta_survives_a_temporary_writer_lock(lab):
    control, env = receive_witness(lab, busy=True)
    started, delta, *_ = agent_message_steps(text="offline progress", item_id=ITEM, phase="commentary")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), started, {"gate": "allow-delta"}, delta, {"gate": "allow-result"},
        *finish_turn(lab, ANSWER),
    ])
    mcp = serve_codex(lab, env=env)
    head = accepted(mcp.dispatch("codex"), "codex")
    head_when(mcp, head, lambda row: row.get("native_start_evidence"))
    lab.peers.wait_gate("codex", "allow-delta")
    eventually(lambda: list(observed_records(lab, head["task_id"])),
               lambda rows: any(item.get("method") == "item/started" for item in rows))
    database = lab.root / "store" / "state.sqlite3"
    with closing(sqlite3.connect(database, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        try:
            lab.peers.release("codex", "allow-delta")
            path = control / "receipt.json"
            eventually(path.exists, bool)
            receipt = json.loads(path.read_text(encoding="utf-8"))
            assert receipt["frame"] == delta["send"]
            eventually((control / "busy").exists, bool, timeout=6.5)
        finally:
            other.rollback()

    connection = (receipt["connection_id"], receipt["owner_epoch"])
    actual = eventually(lambda: retained_deltas(lab, head["task_id"], connection), bool)
    assert actual == [{"receive_seq": receipt["receive_seq"], "message": delta["send"]}]
    attempts = [json.loads(line) for line in (control / "attempts.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(attempts) >= 2 and all(attempt == receipt for attempt in attempts)
    lab.peers.release("codex", "allow-result")
    assert delivered_answer(mcp, head, ANSWER)["prompt_terminal"]
    assert mcp.close() == 0
    assert retained_deltas(lab, head["task_id"], connection) == actual
    assert [packet["message"] for packet in lab.peers.events("codex") if packet["event"] == "send"
            and packet["message"].get("params", {}).get("itemId") == ITEM
            and packet["message"].get("method") == DELTA] == [delta["send"]]
    assert [frame.get("method") for frame in lab.peers.received("codex")] == [
        "initialize", "initialized", "thread/start", "thread/read", "turn/start", "thread/items/list",
    ]


def test_mcp_receive_deadline_reports_original_keys_while_sqlite_stays_busy(lab):
    control, mcp, head, queued, connection = queued_deltas(lab, busy=True)
    writes = lab.peers.received("codex")
    database = lab.root / "store" / "state.sqlite3"
    with closing(sqlite3.connect(database, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        started = monotonic()
        try:
            assert mcp.close(timeout=7) == 0
        finally:
            other.rollback()
    assert monotonic() - started < 7
    stderr = (lab.directory / "mcp-1.stderr").read_text(encoding="utf-8")
    diagnostics = [json.loads(line) for line in stderr.splitlines() if line.startswith("{")]
    [busy] = [row for row in diagnostics if row.get("code") == "native_receive_persistence_busy"]
    [incomplete] = [row for row in diagnostics if row.get("code") == "native_receive_drain_incomplete"]
    assert (incomplete["task_id"], incomplete["connection_id"], incomplete["owner_epoch"]) == (
        head["task_id"], *connection,
    )
    assert incomplete["receive_seqs"] == [row["receive_seq"] for row in queued]
    assert busy["receive_seqs"] == incomplete["receive_seqs"][:1]
    attempts = [json.loads(line) for line in (control / "attempts.jsonl").read_text(encoding="utf-8").splitlines()]
    first = attempts[0]
    assert first["frame"] == queued[0]["message"] and first["receive_seq"] == queued[0]["receive_seq"]
    assert all(attempt == first for attempt in attempts)
    assert ITEM not in stderr
    assert retained_deltas(lab, head["task_id"], connection) == []
    assert lab.peers.received("codex") == writes


def test_mcp_receive_deadline_reports_a_queue_behind_a_blocked_projection(lab):
    control, env = receive_witness(lab, stalled_projection=True)
    started, *updates = agent_message_steps(text="native delta behind a projection", item_id=ITEM, phase="commentary")
    deltas = updates[:-1]
    thread = started["send"]["params"]["threadId"]
    settings = {"method": "thread/settings/updated", "params": {"threadId": thread, "threadSettings": {}}}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), started, {"gate": "before-settings"}, {"send": settings},
        {"gate": "before-deltas"}, *deltas,
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = head_when(mcp, receipt, lambda row: row.get("native_start_evidence"))
    lab.peers.wait_gate("codex", "before-settings")
    lab.peers.release("codex", "before-settings")
    eventually((control / "projecting").exists, bool)
    lab.peers.wait_gate("codex", "before-deltas")
    [connection] = db_read(lab, """
        SELECT b.connection_id,b.owner_epoch FROM turn b JOIN operation o ON o.id=b.op
        JOIN task t ON t.id=o.task WHERE t.task_id=?
    """, (head["task_id"],))
    writes = lab.peers.received("codex")

    database = lab.root / "store" / "state.sqlite3"
    with closing(sqlite3.connect(database, isolation_level=None)) as other:
        other.execute("BEGIN IMMEDIATE")
        try:
            (control / "begin-projection").touch()
            lab.peers.release("codex", "before-deltas")
            queued = numbered_deltas(control, deltas)
            assert mcp.close(timeout=7) == 0
        finally:
            other.rollback()

    stderr = (lab.directory / "mcp-1.stderr").read_text(encoding="utf-8")
    diagnostics = [json.loads(line) for line in stderr.splitlines() if line.startswith("{")]
    [incomplete] = [row for row in diagnostics if row.get("code") == "native_receive_drain_incomplete"]
    assert (incomplete["task_id"], incomplete["connection_id"], incomplete["owner_epoch"]) == (
        head["task_id"], *connection,
    )
    assert incomplete["receive_seqs"] == [row["receive_seq"] for row in queued]
    assert ITEM not in stderr
    assert lab.peers.received("codex") == writes
