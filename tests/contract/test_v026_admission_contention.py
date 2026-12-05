"""Foreground calls and new MCP connections under an external SQLite writer."""

from contextlib import closing, contextmanager
import fcntl
import sqlite3
from textwrap import dedent
from time import monotonic, sleep

import pytest

from tests.contract.mcp_cases import accepted, chunk, db_read, details, eventually, native_result, prompt, ref, refused, settled
from tests.contract.test_v026_crash_recovery import _acp_start
from tests.contract.test_v026_store_contention import sqlite_write_witness
from tests.contract.test_v026_terminal_controls import plan_turn
from tests.contract.v024_cases import CLIENTS, V026_PROVIDERS, connect, dispatch_args
from tests.contract.v024_codex_cases import active_turn, final_turn
from tests.peers.codex_frames import THREAD_ID, TURN_ID, plan_codex_resume, steer_steps, terminal_turn, turn_steps
from tests.unit.codex_service_cases import SECOND_TURN, child_probe, finish_turn, opening


@pytest.mark.parametrize("family", ("claude", "codex", "kimi", "dsh"))
def test_mcp_greeting_does_not_wait_for_the_startup_probe_write(lab, family):
    initial = connect(lab, codex=True)
    assert initial.close() == 0

    def latest_probe():
        return db_read(lab, "SELECT max(version_attempt_at) FROM v025_program_observation "
                            "WHERE source='service_start'")[0][0]

    before = latest_probe()
    assert before
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3", isolation_level=None)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        started = monotonic()
        mcp = connect(lab, codex=True, ready=False)
        reply = mcp.request("initialize", CLIENTS[family], timeout=7)
        elapsed = monotonic() - started
        assert "result" in reply, reply
        assert elapsed < 5, elapsed
        mcp.notify("notifications/initialized")
        assert mcp.request("ping", timeout=2)["result"] == {}
        assert mcp.request("tools/list", timeout=2)["result"]["tools"]
        assert latest_probe() == before
        print(f"{family}: initialize returned in {elapsed:.3f}s while the writer held BEGIN IMMEDIATE")
        writer.rollback()

    eventually(latest_probe, lambda value: value > before)
    assert mcp.close() == 0


def test_mcp_reports_state_open_stage_during_exclusive_maintenance(lab):
    assert connect(lab, codex=True).close() == 0
    with (lab.root / "locks/maintenance.lock").open("rb") as maintenance:
        fcntl.flock(maintenance, fcntl.LOCK_EX | fcntl.LOCK_NB)
        blocked = connect(lab, codex=True, ready=False)
        assert blocked.process.wait(timeout=8) == 1
        reason = blocked.error_output()
        assert "Could not open the state database during startup" in reason
        assert "State is in use by another process" in reason
        assert "Check --state-dir and reconnect" in reason
    assert connect(lab, codex=True).close() == 0


@contextmanager
def locked_writer(lab):
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=2)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        try:
            yield
        finally:
            writer.rollback()


def admission_witness(lab, tool, *, write_timeout=None, setup=""):
    gate = lab.directory / "admission-gate"
    gate.mkdir()
    env = child_probe(lab, sqlite_write_witness(gate / "writing", on_busy=False) + dedent(f"""
        from contextlib import nullcontext
        from time import monotonic, sleep
        from chancery import tasks

        gate = Path({str(gate)!r})
        TaskService = tasks.TaskService
        admission = TaskService._admission
        write_timeout = {write_timeout!r}
        if write_timeout is not None:
            tasks._ADMISSION_WRITE_TIMEOUT = write_timeout

        @contextmanager
        def witness(self, audit, **kwargs):
            scope = nullcontext()
            if audit.tool == {tool!r} and (gate / "arm").exists():
                (gate / "entered").touch()
                deadline = monotonic() + 10
                while not (gate / "proceed").exists():
                    assert monotonic() < deadline, "admission gate did not open"
                    sleep(0.01)
                scope = observe_sqlite_write()
            with scope, admission(self, audit, **kwargs) as db:
                yield db

        TaskService._admission = witness
    """) + setup, name="admission-witness")
    return env, gate


def held_call(lab, mcp, tool, args, gate, *, exhaust, hold_seconds=1.2):
    (gate / "arm").touch()
    rpc_id = mcp.begin_call(tool, **args)
    try:
        eventually((gate / "entered").exists, bool, timeout=8)
        with locked_writer(lab):
            started = monotonic()
            (gate / "proceed").touch()
            if exhaust:
                reply = mcp.receive_call(rpc_id, timeout=15)
            else:
                eventually((gate / "writing").exists, bool, timeout=8)
                # The trace marker comes from SQLite before it waits for the external writer.
                with pytest.raises(TimeoutError, match="MCP stdout timed out"):
                    mcp.receive_call(rpc_id, timeout=hold_seconds)
    finally:
        (gate / "arm").unlink()
        (gate / "proceed").touch()
    if not exhaust:
        reply = mcp.receive_call(rpc_id, timeout=12)
    print(f"{tool}: {monotonic() - started:.3f}s, reason={reply.get('reason')}, code={reply.get('code')}")
    if exhaust:
        refused(reply, "audit_unavailable")
        assert reply["reason"] == "state_write_busy", reply
        assert "sent no native input" in reply["message"], reply
    return reply


def plan_prompts(lab, provider, *, followup):
    if provider == "codex":
        lab.peers.plan(provider, [*opening(lab), *turn_steps(), *finish_turn(lab)])
        if followup:
            plan_codex_resume(lab, [
                *turn_steps(turn_id=SECOND_TURN),
                *final_turn(lab, turn_id=SECOND_TURN, text="followup", prior_turns=([terminal_turn()],)),
            ])
        return "turn/start"
    session = f"offline-admission-{provider}"
    for connection, instruction in enumerate(("original", "followup") if followup else ("original",), start=1):
        lab.peers.plan(provider, [
            *_acp_start(lab, provider, session, resume=connection == 2),
            prompt(session, "input"), chunk(provider, session, instruction), native_result("input", stopReason="end_turn"),
        ], connection=connection)
    return "session/prompt"


def finished_first_prompt(lab, mcp, provider, args):
    original = accepted(mcp.call("dispatch", **args), provider)
    task = original["task_id"]
    settled(mcp, task, stop="completed" if provider == "codex" else "end_turn")
    table = "codex_task" if provider == "codex" else "task"
    eventually(lambda: db_read(lab, f"SELECT owner_id FROM {table} WHERE task_id=?", (task,)),
               lambda rows: rows == [(None,)])
    return {"task_id": task, "request_key": "continue-original", "instruction": "followup"}


@pytest.mark.parametrize(("exhaust", "tool", "provider", "production_window"), [
    pytest.param(exhaust, tool, provider, (tool, provider) == ("dispatch", "codex"),
                 id=f"{mode}-{tool}-{provider}",
                 marks=pytest.mark.full_only if (tool, provider) == ("dispatch", "codex") else ())
    for exhaust, mode in ((False, "released"), (True, "exhausted"))
    for tool in ("dispatch", "followup")
    for provider in V026_PROVIDERS
])
def test_prompt_admission_waits_or_allows_an_original_key_retry(
    lab, enable_agy, provider, tool, exhaust, production_window,
):
    env, gate = admission_witness(lab, tool, write_timeout=2.5 if exhaust and not production_window else None)
    method = plan_prompts(lab, provider, followup=tool == "followup")
    mcp = connect(lab, codex=provider == "codex", env=env)
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    args = dispatch_args(lab, provider, "original", instruction="original", **selectors)
    connection = 1
    if tool == "followup":
        args = finished_first_prompt(lab, mcp, provider, args)
        connection = 2
    reply = held_call(lab, mcp, tool, args, gate, exhaust=exhaust,
                      hold_seconds=5.6 if production_window else 1.2)
    if exhaust:
        assert not reply["accepted"] and reply["prompt_write"] == "not_started", reply
        assert "original request key" in reply["message"], reply
        assert db_read(lab, "SELECT count(*) FROM v026_operation") == [(connection - 1,)]
        assert not lab.peers.received(provider, connection=connection, method=method)
        reply = mcp.call(tool, **args)
    reply = accepted(reply, provider)
    head = settled(mcp, reply["task_id"], stop="completed" if provider == "codex" else "end_turn")
    assert head["operation_id"] == reply["operation_id"]
    replay = mcp.call(tool, **args)
    assert replay["replayed"] and replay["operation_id"] == head["operation_id"]
    assert len(lab.peers.received(provider, connection=connection, method=method)) == 1
    assert db_read(lab, "SELECT count(*) FROM v026_operation") == [(connection,)]


@pytest.mark.parametrize(("exhaust", "provider", "hold_seconds"), [
    pytest.param(False, "kimi", 1.2, id="released-kimi"),
    pytest.param(False, "dsh", 1.2, id="released-dsh"),
    pytest.param(False, "codex", 5.6, id="released-codex", marks=pytest.mark.full_only),
    pytest.param(False, "agy", 1.2, id="released-agy"),
    *(pytest.param(True, provider, None, id=f"exhausted-{provider}") for provider in V026_PROVIDERS),
])
def test_cold_followup_recovers_the_writer_after_sqlite_timeout(lab, enable_agy, provider, exhaust, hold_seconds):
    entered = lab.directory / "takeover-entered"
    busy = lab.directory / "takeover-write-busy"
    env = child_probe(lab, sqlite_write_witness(busy) + dedent(f"""
        from chancery import tasks
        from chancery.tasks import TaskService

        if {exhaust!r}:
            tasks._ADMISSION_WRITE_TIMEOUT = 1.5
        takeover = TaskService._takeover

        def witness(self, controller, provider):
            if not controller.background_recovery:
                Path({str(entered)!r}).touch()
                with observe_sqlite_write():
                    return takeover(self, controller, provider)
            return takeover(self, controller, provider)

        TaskService._takeover = witness
    """), name="takeover-witness")
    method = plan_prompts(lab, provider, followup=True)
    mcp = connect(lab, codex=provider == "codex", env=env)
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    args = finished_first_prompt(lab, mcp, provider, dispatch_args(lab, provider, "cold", **selectors))
    with locked_writer(lab):
        rpc_id = mcp.begin_call("followup", **args)
        eventually(entered.exists, bool, timeout=4)
        started = monotonic()
        eventually(busy.exists, bool, timeout=4)
        if exhaust:
            pending = mcp.receive_call(rpc_id, timeout=3)
            refused(pending, "audit_unavailable")
            assert pending["reason"] == "admission_wait_timeout" and not pending["accepted"], pending
            assert mcp.call("status", task_id=args["task_id"])["recovery"]["state"] == "in_progress"
        else:
            sleep(max(0, hold_seconds - (monotonic() - started)))
        assert not lab.peers.received(provider, connection=2, method=method)
    if exhaust:
        # The takeover still owns the original task. Only a fresh call with the
        # same key can admit the followup once it finishes.
        eventually(lambda: mcp.call("status", task_id=args["task_id"]), lambda head: not head.get("recovery"))
        assert db_read(lab, "SELECT count(*) FROM v026_operation") == [(1,)]
        reply = mcp.call("followup", **args)
    else:
        reply = mcp.receive_call(rpc_id, timeout=10)
    sent = accepted(reply, provider)
    end = settled(mcp, sent["task_id"], stop="completed" if provider == "codex" else "end_turn")
    assert end["operation_id"] == sent["operation_id"]
    assert len(lab.peers.received(provider, connection=2, method=method)) == 1


@pytest.mark.parametrize("provider", ("kimi", "dsh", "agy"))
def test_acp_takeover_counts_the_recovered_rpcs_without_the_writer_lock(lab, enable_agy, provider):
    reading = lab.directory / "reading-rpc-history"
    release = lab.directory / "resume-rpc-history"
    env = child_probe(lab, f"""
        from pathlib import Path
        import sqlite3
        from time import monotonic, sleep

        class PausedConnection(sqlite3.Connection):
            def execute(self, sql, *args):
                if "max(CAST(rpc_id_json AS INTEGER))" in sql:
                    Path({str(reading)!r}).touch()
                    deadline = monotonic() + 10
                    while not Path({str(release)!r}).exists():
                        assert monotonic() < deadline, "the test never released the RPC history read"
                        sleep(0.01)
                return super().execute(sql, *args)

        connect = sqlite3.connect
        sqlite3.connect = lambda *args, **kwargs: connect(*args, factory=PausedConnection, **kwargs)
    """, name="rpc-history-witness")
    method = plan_prompts(lab, provider, followup=True)
    mcp = connect(lab, env=env)
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    args = finished_first_prompt(lab, mcp, provider, dispatch_args(lab, provider, "long-session", **selectors))
    rpc_id = mcp.begin_call("followup", **args)
    try:
        eventually(reading.exists, bool, timeout=4)
        with locked_writer(lab):
            assert not lab.peers.received(provider, connection=2, method=method)
        print(f"{provider}: another writer acquired SQLite while the recovered RPCs were being counted")
    finally:
        release.touch()
    sent = accepted(mcp.receive_call(rpc_id), provider)
    assert settled(mcp, sent["task_id"])["operation_id"] == sent["operation_id"]
    assert len(lab.peers.received(provider, connection=2, method=method)) == 1


@pytest.mark.parametrize("exhaust", (False, True), ids=("released", "exhausted"))
def test_codex_steer_waits_or_allows_an_original_key_retry(lab, exhaust):
    tool = "steer"
    env, gate = admission_witness(lab, tool, write_timeout=2.5 if exhaust else None)
    mcp = connect(lab, codex=True, env=env)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *steer_steps("original correction"),
        {"gate": "finish-original"}, *finish_turn(lab),
    ])
    original = accepted(mcp.dispatch("codex"), "codex")
    live = active_turn(mcp, original)
    args = {"task_id": live["task_id"], "request_key": "correction", "instruction": "original correction"}
    try:
        sent = held_call(lab, mcp, tool, args, gate, exhaust=exhaust)
        if exhaust:
            assert ref(sent) == ref(live) and "original request key" in sent["message"]
            assert db_read(lab, "SELECT count(*) FROM v025_steer") == [(0,)]
            assert not lab.peers.received("codex", method="turn/steer")
            sent = mcp.call(tool, **args)
        assert sent.get("state") == "accepted" and ref(sent) == ref(live), sent
        [wire] = lab.peers.received("codex", method="turn/steer")
        assert wire["params"]["expectedTurnId"] == TURN_ID
        replay = mcp.call(tool, **args)
        assert replay["replayed"] and replay["steer_id"] == sent["steer_id"]
    finally:
        lab.peers.release("codex", "finish-original")
    assert settled(mcp, live["task_id"], stop="completed")["operation_id"] == live["operation_id"]
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert len(lab.peers.received("codex", method="turn/steer")) == 1


@pytest.mark.parametrize("provider", V026_PROVIDERS)
@pytest.mark.parametrize("exhaust", (False, True), ids=("released", "exhausted"))
def test_active_cancel_waits_or_allows_a_retry_on_the_same_operation(lab, enable_agy, provider, exhaust):
    tool = "cancel"
    env, gate = admission_witness(lab, tool, write_timeout=2.5 if exhaust else None)
    method = plan_turn(lab, provider, prior_cancel=True)
    mcp = connect(lab, codex=provider == "codex", env=env)
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    original = accepted(mcp.dispatch(provider, **selectors), provider)
    task = original["task_id"]
    live = eventually(lambda: mcp.call("status", task_id=task),
                      lambda head: head.get("turn_id") and head["write_status"] == "written"
                      and (provider != "codex" or head.get("native_start_evidence")))
    try:
        if provider != "codex":
            with locked_writer(lab):
                steer = mcp.call("steer", task_id=task, request_key="unsupported", instruction="offline correction")
                refused(steer, "unsupported_provider")
                assert ref(steer) == ref(live)
        first = held_call(lab, mcp, tool, {"task_id": task}, gate, exhaust=exhaust)
        if exhaust:
            assert ref(first) == ref(live) and "original operation" in first["message"]
            assert mcp.call("status", task_id=task)["operation_id"] == live["operation_id"]
            assert not lab.peers.received(provider, method=method)
            first = mcp.call(tool, task_id=task)
        assert first.get("cancel_requested") and ref(first) == ref(live), first
        assert first["delivery"]["write_status"] == "written"
        lab.peers.wait_gate(provider, "finish-original")
    finally:
        lab.peers.release(provider, "finish-original")
    end = settled(mcp, task, stop="interrupted" if provider == "codex" else "cancelled")
    with locked_writer(lab):
        replay = mcp.call(tool, task_id=task, timeout=2)
    assert replay["replayed"] and replay["action_id"] == first["action_id"] and ref(replay) == ref(end)
    assert len(lab.peers.received(provider, method=method)) == 1


@pytest.mark.parametrize("provider", V026_PROVIDERS)
def test_cancel_before_first_business_byte_waits_for_sqlite(lab, enable_agy, provider):
    before_start = lab.directory / "begin-postponed"
    resume_start = lab.directory / "begin-released"
    begin_returned = lab.directory / "begin-returned"
    setup = dedent(f"""
        from chancery.tasks.codex_controller import CodexController

        start = CodexController.start

        def defer_start(self, first):
            if self.epoch != 1:
                return start(self, first)

            from threading import Thread

            def release_begin():
                until = monotonic() + 20
                while not Path({str(resume_start)!r}).exists() and not self.stopping:
                    assert monotonic() < until, "the test never released begin"
                    sleep(0.01)
                if not self.stopping:
                    self.post(first).result(timeout=5)
                    Path({str(begin_returned)!r}).touch()

            idle = start(self, lambda: Path({str(before_start)!r}).touch())
            Thread(target=release_begin, daemon=True).start()
            return idle

        CodexController.start = defer_start
    """) if provider == "codex" else ""
    env, gate = admission_witness(lab, "cancel", setup=setup)
    if provider != "codex":
        first = _acp_start(lab, provider, f"pending-{provider}")
        lab.peers.plan(provider, [first[0], {"gate": "before-initialize-reply"}, *first[1:2]])
    mcp = connect(lab, codex=provider == "codex", env=env)
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    original = accepted(mcp.dispatch(provider, **selectors), provider)
    task = original["task_id"]
    try:
        if provider == "codex":
            eventually(before_start.exists, bool, timeout=4)
        else:
            lab.peers.wait_gate(provider, "before-initialize-reply", timeout=4)
        cancel = held_call(lab, mcp, "cancel", {"task_id": task}, gate, exhaust=False)
        assert cancel.get("operation_id") == original["operation_id"] and cancel.get("action_id"), cancel
        assert cancel["delivery"]["write_status"] == "not_written", cancel
    finally:
        resume_start.touch()
        if provider != "codex":
            lab.peers.release(provider, "before-initialize-reply")
    if provider == "codex":
        eventually(begin_returned.exists, bool, timeout=5)
    end = eventually(lambda: mcp.call("status", task_id=task),
                     lambda head: head.get("acceptance") == "prompt_not_sent")
    assert end["operation_id"] == original["operation_id"] and end["turn_id"] is None
    methods = {"turn/start", "turn/interrupt", "session/prompt", "session/cancel"}
    assert not any(frame.get("method") in methods for frame in lab.peers.received(provider))


def test_expired_steer_queued_behind_a_busy_projection_does_not_write_late(lab):
    progress_entered = lab.directory / "projecting-progress"
    writer_has_lock = lab.directory / "writer-has-lock"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery import tasks
        from chancery.tasks.codex_controller import CodexController

        tasks._ADMISSION_WRITE_TIMEOUT = 0.6
        emit = CodexController.emit

        def witness(self, event):
            if event.get("kind") == "progress" and event.get("method") == "item/started":
                Path({str(progress_entered)!r}).touch()
                deadline = monotonic() + 10
                while not Path({str(writer_has_lock)!r}).exists():
                    assert monotonic() < deadline, "the test writer never acquired the lock"
                    sleep(0.01)
            return emit(self, event)

        CodexController.emit = witness
    """, name="queued-steer")
    command = {"type": "commandExecution", "id": "occupied-controller", "command": "offline", "status": "inProgress"}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "before-progress"},
        {"send": {"method": "item/started", "params": {"threadId": THREAD_ID, "turnId": TURN_ID, "item": command}}},
        *steer_steps("explicit retry"), {"gate": "finish-original"}, *finish_turn(lab),
    ])
    mcp = connect(lab, codex=True, env=env)
    original = accepted(mcp.dispatch("codex"), "codex")
    live = active_turn(mcp, original)
    lab.peers.release("codex", "before-progress")
    args = {"task_id": live["task_id"], "request_key": "queued-correction", "instruction": "explicit retry"}
    try:
        eventually(progress_entered.exists, bool, timeout=4)
        with locked_writer(lab):
            writer_has_lock.touch()
            busy = mcp.call("steer", **args, timeout=3)
            refused(busy, "audit_unavailable")
            assert busy["reason"] == "admission_wait_timeout" and ref(busy) == ref(live), busy
        # A later queued call must run after the timed-out call reaches the admission gate.
        probe = mcp.call("steer", **args)
        assert probe["state"] == "accepted" and not probe["replayed"], probe
        assert len(lab.peers.received("codex", method="turn/steer")) == 1
    finally:
        writer_has_lock.touch()
        lab.peers.release("codex", "finish-original")
    assert settled(mcp, live["task_id"], stop="completed")["operation_id"] == live["operation_id"]


@pytest.mark.parametrize("tool", ("steer", "cancel"))
def test_control_receipt_timeout_preserves_the_admitted_original_operation(lab, tool):
    receipt_entered = lab.directory / "saving-steer-receipt"
    writer_has_lock = lab.directory / "writer-has-lock"
    method = "turn/steer" if tool == "steer" else "turn/interrupt"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery import tasks
        from chancery.tasks.codex_controller import CodexController

        tasks._ADMISSION_WRITE_TIMEOUT = 1
        tasks._CONTROL_RECEIPT_TIMEOUT = 2
        emit = CodexController.emit

        def witness(self, event):
            if event.get("kind") == "write_receipt" and event.get("method") == {method!r}:
                Path({str(receipt_entered)!r}).touch()
                deadline = monotonic() + 10
                while not Path({str(writer_has_lock)!r}).exists():
                    assert monotonic() < deadline, "the test writer never acquired the lock"
                    sleep(0.01)
            return emit(self, event)

        CodexController.emit = witness
    """, name="control-receipt")
    mcp = connect(lab, codex=True, env=env)
    instruction = "one correction"
    if tool == "steer":
        lab.peers.plan("codex", [
            *opening(lab), *turn_steps(), *steer_steps(instruction),
            {"gate": "finish-original"}, *finish_turn(lab),
        ])
    else:
        plan_turn(lab, "codex", prior_cancel=True)
    original = accepted(mcp.dispatch("codex"), "codex")
    live = active_turn(mcp, original)
    task = live["task_id"]
    args = {"task_id": task}
    if tool == "steer":
        args.update(request_key="pending-receipt", instruction=instruction)
    rpc_id = mcp.begin_call(tool, **args)
    try:
        eventually(receipt_entered.exists, bool, timeout=2)
        with locked_writer(lab):
            writer_has_lock.touch()
            unknown = mcp.receive_call(rpc_id, timeout=4)
            assert unknown.get("code") == "delivery_unknown" and unknown["this_call_may_have_sent"], unknown
            assert unknown["reason"] == "action_receipt_pending" and ref(unknown) == ref(live), unknown
            if tool == "steer":
                replay = mcp.call(tool, **args)
                assert replay.get("replayed") and replay["state"] == "send_unknown" and ref(replay) == ref(live), replay
            else:
                [action] = [item for item in details(mcp, task, "actions")["actions"] if item["kind"] == "cancel"]
                assert action["phase"] == "attempting" and action["operation_id"] == live["operation_id"]
        if tool == "steer":
            recorded = eventually(lambda: mcp.call(tool, **args), lambda result: result.get("state") == "accepted")
            assert recorded["replayed"] and recorded["steer_id"] == replay["steer_id"]
    finally:
        writer_has_lock.touch()
        lab.peers.release("codex", "finish-original")
    end = settled(mcp, task, stop="completed" if tool == "steer" else "interrupted")
    assert end["operation_id"] == live["operation_id"]
    if tool == "cancel":
        replay = mcp.call(tool, **args)
        assert replay["replayed"] and replay["action_id"] == action["action_id"]
    assert len(lab.peers.received("codex", method=method)) == 1
