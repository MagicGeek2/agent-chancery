"""Measure the SQLite writer boundary while two MCP services share one root."""

from collections import Counter
from contextlib import closing
import json
import sqlite3
from time import monotonic_ns, sleep
from uuid import UUID, uuid4, uuid5

import pytest

from chancery.native.process import process_identity
from chancery.tasks.codex_evidence import current_codex_record_bindings
from peers.codex_frames import THREAD_ID, TURN_ID, command_steps, frame, history_steps, initialize_steps, terminal_turn, turn_steps
from peers.control import BINARIES, PeerControl
from tests.contract.mcp_cases import accepted, db_read, details, eventually
from tests.contract.test_v025_hosts import ClaudeHooks
from tests.contract.v024_cases import connect, dispatch_args
from tests.unit.codex_service_cases import child_probe, delivered_answer, final_item, finish_turn, head_when, opening


PAGE_COUNT = 21
BURSTS = 26


def history_plan(lab, thread_id, turn_id, text):
    namespace = UUID(thread_id)
    turns = [
        [terminal_turn(str(uuid5(namespace, f"{page}-{i}"))) for i in range(16)]
        for page in range(PAGE_COUNT)
    ]
    turns[-1].append(terminal_turn(turn_id) | {"items": [final_item(text, turn_id)]})
    item_pages = [
        [final_item(f"Offline history entry {page}: " + "x" * 2048, turn_id)
         | {"id": f"earlier-{page}-{i}", "phase": "commentary"} for i in range(16)]
        for page in range(PAGE_COUNT - 1)
    ]
    item_pages.append([final_item(text, turn_id)])
    return history_steps(lab.workspace, thread_id=thread_id, turns=turns, items={turn_id: item_pages})


def activity_plan(lab, thread_id, turn_id):
    steps = []
    for number in range(BURSTS):
        usage = frame("usage-first", thread_id=thread_id, turn_id=turn_id)
        totals = usage["params"]["tokenUsage"]["total"]
        totals["inputTokens"] += number
        totals["totalTokens"] += number
        steps += [*command_steps(lab.workspace, command="offline-test-command",
                                item_id=f"command-{number}", thread_id=thread_id, turn_id=turn_id),
                  {"send": usage}, {"hold_ms": 225}]
    return steps


def metered_service(lab, name, *, coordinate=False, pause=False):
    directory = lab.directory
    log = directory / f"{name}-timing.jsonl"
    env = child_probe(lab, f"""
        import json
        from pathlib import Path
        import sqlite3
        from threading import local
        from time import monotonic, monotonic_ns, sleep

        from chancery.tasks import codex_evidence
        from chancery.tasks.codex_controller import CodexController

        directory = Path({str(directory)!r})
        log = Path({str(log)!r})
        thread = local()

        def record(facts):
            with log.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(facts) + "\\n")

        class MeteredConnection(sqlite3.Connection):
            started_write_at = None

            def execute(self, sql, *args):
                result = super().execute(sql, *args)
                if sql == "BEGIN IMMEDIATE":
                    self.started_write_at = monotonic_ns()
                return result

            def __exit__(self, *args):
                try:
                    return super().__exit__(*args)
                finally:
                    if self.started_write_at is not None:
                        finished = monotonic_ns()
                        record({{"event": "write", "kind": getattr(thread, "kind", None),
                                "method": getattr(thread, "method", None),
                                "start_ns": self.started_write_at, "end_ns": finished}})
                        self.started_write_at = None

        sql_connect = sqlite3.connect
        def connect(*args, **kwargs):
            return sql_connect(*args, **(kwargs | {{"factory": MeteredConnection}}))

        def wait_for(name, timeout):
            deadline = monotonic() + timeout
            while not (directory / name).exists():
                assert monotonic() < deadline, name
                sleep(.005)

        original_emit = CodexController.emit
        def emit(self, event):
            thread.kind, thread.method = event.get("kind"), event.get("method")
            try:
                if ({coordinate!r} and thread.kind == "history_page_consumed"
                        and thread.method == "thread/turns/list" and not (directory / "first-page").exists()):
                    (directory / "first-page").touch()
                    wait_for("start-history", 10)
                return original_emit(self, event)
            finally:
                thread.kind, thread.method = None, None

        original_scan = codex_evidence._scan_claims
        def scan(db, *args, **kwargs):
            fact = args[-1]
            in_write = db.started_write_at is not None
            start = monotonic_ns()
            if ({pause!r} and fact.get("page_count") == {PAGE_COUNT}
                    and fact.get("method") == "thread/turns/list" and not (directory / "verify-entered").exists()):
                (directory / "verify-entered").touch()
                wait_for("finish-verification", 15)
            try:
                return original_scan(db, *args, **kwargs)
            finally:
                record({{"event": "verify", "in_write": in_write, "method": fact["method"],
                        "pages": fact["page_count"], "start_ns": start, "end_ns": monotonic_ns()}})

        sqlite3.connect = connect
        CodexController.emit = emit
        codex_evidence._scan_claims = scan
    """, name=f"measure-{name}")
    return log, env


def timing(log):
    return [json.loads(line) for line in log.read_text().splitlines()]


def summarize(name, sample):
    writes = [row for row in sample if row["event"] == "write"]
    verifies = [row for row in sample if row["event"] == "verify"]
    worst = max(writes, key=lambda row: row["end_ns"] - row["start_ns"])
    length = lambda row: round((row["end_ns"] - row["start_ns"]) / 1e6, 3)
    maximum = length(worst)
    print(json.dumps({
        "service": name, "writes": len(writes), "max_hold_ms": maximum,
        "max_hold_kind": worst["kind"], "max_hold_method": worst["method"],
        "history_scan_hold_ms": [length(row) for row in writes if row["kind"] == "history_scan"],
        "page_checks": len(verifies), "page_checks_under_write_lock": sum(row["in_write"] for row in verifies),
        "max_page_check_ms": max(map(length, verifies), default=0),
    }), flush=True)
    return maximum, verifies


def start_spectator(lab):
    control = PeerControl(lab.directory / "spectator")
    control.plan("codex", ([{"hold_ms": 125}, {"mark": "heartbeat"}] * 120))
    spectator = lab.start(BINARIES["codex"], "app-server", "--listen", "stdio://", env=control.env)
    start = control.wait_for("codex", lambda event: event["event"] == "start")
    assert start["pid"] == spectator.pid
    identity = process_identity(spectator.pid)
    assert identity is not None
    control.wait_for("codex", lambda event: event.get("name") == "heartbeat")
    return spectator, control, identity


def active_reads(mcp, receipt):
    task = receipt["task_id"]
    status = mcp.call("status", task_id=task)
    waiting = mcp.call("wait", tasks=[{"task_id": task, "operation_id": receipt["operation_id"]}], seconds=0)
    [listed] = [row for row in mcp.call("tasks", provider="codex")["tasks"] if row["task_id"] == task]
    observed = details(mcp, task, "observation")
    for view in (status, *waiting["in_flight"], listed):
        assert view["state"] == "running" and not view["prompt_terminal"], view
        assert view["operation_id"] == receipt["operation_id"] and not view.get("observation_end_basis"), view
    assert len(waiting["in_flight"]) == 1
    assert observed["attached"] and not observed["observation_end_basis"], observed
    return status


@pytest.mark.parametrize("pause", [False, True], ids=["natural", "verification-delayed"])
def test_two_services_keep_live_work_while_recovering_paged_history(lab, pause):
    live_log, live_env = metered_service(lab, "live")
    observer_log, observer_env = metered_service(lab, "observer", coordinate=True, pause=pause)
    hooks = ClaudeHooks(lab)
    session = str(uuid4())
    writer = connect(lab, "--claude-hook-wake", env=live_env | {"CLAUDE_CODE_SESSION_ID": session}, codex=True)
    seed = connect(lab, codex=True)
    seed_identity = process_identity(seed.process.pid)
    assert seed_identity is not None
    originals = []
    for number in range(1, 3):
        thread_id, turn_id = str(uuid4()), str(uuid4())
        lab.peers.plan("codex", [*opening(lab, thread_id=thread_id), *turn_steps(thread_id=thread_id, turn_id=turn_id)],
                       connection=number)
        receipt = accepted(seed.dispatch("codex", key=f"history-original-{number}"), "codex")
        head = head_when(seed, receipt, lambda row: row["native_start_evidence"])
        originals.append((head, thread_id, turn_id, f"Verified recovered answer {number}"))

    thread_id, turn_id = str(uuid4()), str(uuid4())
    lab.peers.plan("codex", [
        *opening(lab, thread_id=thread_id), *turn_steps(thread_id=thread_id, turn_id=turn_id),
        {"gate": "live-activity"}, *activity_plan(lab, thread_id, turn_id), {"gate": "finish-live"},
        *finish_turn(lab, thread_id=thread_id, turn_id=turn_id),
    ], connection=3)
    reply, payload = hooks.call(writer, "dispatch", dispatch_args(lab, "codex", "live-writer"),
                                session, "toolu_r8_live_writer")
    live = accepted(reply, "codex")
    head_when(writer, live, lambda row: row["native_start_evidence"])
    lab.peers.wait_gate("codex", "live-activity", connection=3)
    watchers = hooks.start_watch(payload)
    pid = lab.peers.wait_for("codex", lambda event: event["event"] == "start", connection=3)["pid"]
    live_identity = process_identity(pid)
    assert live_identity is not None

    # A deliberate exit affects only the fixture service that created these
    # two saved operations. The overlap starts after its peers have exited.
    assert process_identity(seed.process.pid) == seed_identity
    assert seed.kill() < 0
    for number in (1, 2):
        lab.peers.wait_for("codex", lambda event: event["event"] == "exit", connection=number)

    for number in (4, 5):
        plan = initialize_steps()
        for _, saved_thread, saved_turn, text in originals:
            plan += history_plan(lab, saved_thread, saved_turn, text)
        lab.peers.plan("codex", plan, connection=number)

    spectator, control, spectator_identity = start_spectator(lab) if pause else (None, None, None)
    observer = connect(lab, env=observer_env, codex=True)
    directory = lab.directory
    eventually((directory / "first-page").exists, bool)
    lab.peers.release("codex", "live-activity", connection=3)
    overlap_start = monotonic_ns()
    (directory / "start-history").touch()
    try:
        if pause:
            eventually((directory / "verify-entered").exists, bool)
            verify_entered = monotonic_ns()
            sleep(5.6)
            assert process_identity(spectator.pid) == spectator_identity
            heartbeat = [row["monotonic_ns"] for row in control.events("codex") if row.get("name") == "heartbeat"]
            assert min(heartbeat) <= verify_entered and max(heartbeat) > verify_entered + 5_000_000_000
            assert not control.received("codex")
            print(json.dumps({
                "spectator_pid": spectator_identity["pid"], "spectator_birth": spectator_identity["birth"],
                "verify_entered_ns": verify_entered, "heartbeat_count": len(heartbeat),
                "heartbeat_first_ns": min(heartbeat), "heartbeat_last_ns": max(heartbeat),
                "received_frames": len(control.received("codex")),
            }), flush=True)
            active_reads(writer, live)
            assert all(child.poll() is None for child in watchers), "host wake ended before original terminal"
    finally:
        (directory / "finish-verification").touch()
    try:
        for original, _, saved_turn, text in originals:
            head = delivered_answer(observer, original, text, native_turn=saved_turn)
            assert head["turn_id"] == original["turn_id"]
        status = active_reads(writer, live)
        assert process_identity(pid) == live_identity
        lab.peers.wait_gate("codex", "finish-live", connection=3)
        assert db_read(lab, "SELECT count(*) FROM codex_usage_snapshot WHERE turn_id=?", (status["turn_id"],)) == [(BURSTS,)]
        lab.peers.release("codex", "finish-live", connection=3)
        head = delivered_answer(writer, live, native_turn=turn_id)
        [notice] = hooks.deliveries(watchers)
        assert notice["event"] == "completed" and notice["ref"]["operation_id"] == head["operation_id"]
        assert db_read(lab, "SELECT kind FROM v026_event WHERE operation_id=?", (live["operation_id"],)) == [("completed",)]
    finally:
        (directory / "finish-verification").touch()
    for number in (1, 2, 3, 4, 5):
        assert len(lab.peers.received("codex", connection=number, method="turn/start")) == int(number <= 3)
        assert not lab.peers.received("codex", connection=number, method="turn/interrupt")
    for number in (4, 5):
        counts = Counter(message["method"] for message in lab.peers.received("codex", connection=number))
        assert counts["thread/turns/list"] == counts["thread/items/list"] == PAGE_COUNT, counts
    if pause:
        assert process_identity(spectator.pid) == spectator_identity and not control.received("codex")
        control.wait_for("codex", lambda event: event["event"] == "done")
        spectator.stdin.close()
        assert spectator.wait(timeout=5) == 0
    assert writer.close() == observer.close() == 0

    live_sample, observer_sample = timing(live_log), timing(observer_log)
    live_max, _ = summarize("live", live_sample)
    observer_max, verifies = summarize("observer", observer_sample)
    assert verifies and not any(row["in_write"] for row in verifies)
    assert max(live_max, observer_max) < 1_000, "a write held the lock for one second or longer"
    last_history_activity = max(row["end_ns"] for row in verifies)
    # Each service committed while the other was doing the measured work.
    assert any(overlap_start <= row["end_ns"] < last_history_activity and row["kind"] == "usage"
               for row in live_sample if row["event"] == "write")


def test_large_history_binding_batches_resume_after_owner_exit(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    seed = connect(lab, codex=True)
    identity = process_identity(seed.process.pid)
    assert identity is not None
    receipt = accepted(seed.dispatch("codex"), "codex")
    original = head_when(seed, receipt, lambda row: row["native_start_evidence"])
    assert process_identity(seed.process.pid) == identity
    assert seed.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")

    task, turn_id = original["task_id"], original["turn_id"]
    text = "Verified answer after finishing the saved binding index"
    item = final_item(text)
    terminal = terminal_turn() | {"items": [item]}
    history = history_steps(lab.workspace, turns=[[terminal]], items={TURN_ID: [[item]]})
    count = 139
    receipt_frame = {"method": "item/agentMessage/delta", "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "itemId": item["id"], "delta": "part",
    }}
    lab.peers.plan("codex", [
        *initialize_steps(), history[0],
        {"recv": {"method": "thread/turns/list"}, "capture_id": "catalog"},
        *({"send": receipt_frame} for _ in range(count)),
        {"send": history[1]["respond_to"]["send"], "reply_to": "catalog"}, *history[1:],
    ], connection=2)
    cut = child_probe(lab, """
        import os
        from chancery.tasks.codex_controller import CodexController

        if hasattr(CodexController, "_write_item_binding_batch"):
            write = CodexController._write_item_binding_batch

            def exit_after_first_write(self, revision, pending, trigger, links, start):
                committed = write(self, revision, pending, trigger, links, start)
                if trigger["kind"] == "history_scan" and committed is not None and committed[1] and start == 0:
                    os._exit(78)
                return committed

            CodexController._write_item_binding_batch = exit_after_first_write
        else:
            emit = CodexController.emit

            def exit_after_full_write(self, event):
                ref = emit(self, event)
                if event["kind"] == "history_scan" and event.get("method") == "thread/turns/list":
                    os._exit(78)
                return ref

            CodexController.emit = exit_after_full_write
    """, name="crash-after-link-write")
    observer = connect(lab, codex=True, env=cut)
    assert observer.process.wait(timeout=25) == 78, observer.error_output()
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)

    def bindings():
        database = lab.root / "store/state.sqlite3"
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            pending, durable, consumed = db.execute("""
                SELECT json_extract(head_json,'$.pending_item_bindings.event_id'),durable_seq,consumed_seq
                FROM codex_task WHERE task_id=?
            """, (task,)).fetchone()
            rows = db.execute("""
                SELECT event_id,owner_epoch FROM codex_evidence WHERE task_id=? AND kind='native_record_bound'
                ORDER BY event_id
            """, (task,)).fetchall()
            return pending, durable, consumed, rows, list(current_codex_record_bindings(db, task, turn_id))

    pending, durable, consumed, staged, visible = bindings()
    print(json.dumps({"before_recovery": {"pending": pending, "staged": len(staged), "visible": len(visible)}}), flush=True)
    assert pending is not None and consumed < pending < durable
    assert 0 < len(staged) <= 64 and len(staged) < count and not visible
    lab.peers.plan("codex", [*initialize_steps(), *history], connection=3)
    marker = lab.directory / "prior-projection-finished"
    recovered = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.codex_controller import CodexController
        from chancery.tasks.codex_evidence import current_codex_record_bindings

        connect = CodexController._bind_connection

        def before_connect(self):
            if self.connection is None:
                with self.state.read() as db:
                    links = list(current_codex_record_bindings(db, self.task_id, {turn_id!r}))
                    assert len(links) == {count}
                    assert db.execute(
                        "SELECT json_type(head_json,'$.pending_item_bindings') FROM codex_task WHERE task_id=?",
                        (self.task_id,),
                    ).fetchone()[0] is None
                Path({str(marker)!r}).touch()
            return connect(self)

        CodexController._bind_connection = before_connect
    """, name="verify-binding-recovery")
    next_observer = connect(lab, codex=True, env=recovered)
    assert delivered_answer(next_observer, receipt, text)["turn_id"] == turn_id
    assert marker.exists()
    pending, _, _, rows, visible = eventually(bindings, lambda view: view[0] is None and view[1] == view[2])
    assert rows[:len(staged)] == staged and len(rows) == len(visible) == count
    assert {row["owner_epoch"] for row in rows} == {2}
    assert len({row["native_record_ref"]["event_id"] for row in visible}) == count
    assert [len(lab.peers.received("codex", connection=n, method="turn/start")) for n in (1, 2, 3)] == [1, 0, 0]
    print(json.dumps({"after_recovery": {"pending": pending, "rows": len(rows), "visible": len(visible)}}), flush=True)
    assert next_observer.close() == 0
