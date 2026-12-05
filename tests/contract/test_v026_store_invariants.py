"""Check protocol time and SQLite ownership independently in offline services."""

from contextlib import closing
import sqlite3
from textwrap import dedent
from time import monotonic, sleep

import pytest

from chancery.tasks.codex_steering import admit as seed_steer
from tests.contract.mcp_cases import accepted, chunk, db_read, eventually, native_result, prompt, settled
from tests.contract.test_v026_admission_contention import locked_writer, plan_prompts
from tests.contract.test_v026_crash_recovery import _acp_start
from tests.contract.v024_cases import connect, dispatch_args
from tests.contract.v024_codex_cases import active_turn, final_turn
from tests.peers.codex_frames import frame, initialize_steps, resume_steps, steer_steps, terminal_turn, turn_steps
from tests.unit.codex_service_cases import SECOND_TURN, child_probe, finish_turn, opening

pytestmark = pytest.mark.check_write_hold
RPC_SECONDS = 1.0
HOLD_SECONDS = 1.6


def pause_hook(lab, source):
    entered = lab.directory / "entered"
    proceed = lab.directory / "proceed"
    script = f"""
        from pathlib import Path
        from time import monotonic, sleep

        entered, proceed = Path({str(entered)!r}), Path({str(proceed)!r})
        def pause():
            if entered.exists():
                return
            entered.touch()
            limit = monotonic() + 8
            while not proceed.exists():
                assert monotonic() < limit, "test did not release the original function"
                sleep(.005)
    """
    return child_probe(lab, dedent(script) + dedent(source)), entered, proceed


def another_writer(lab, entered, proceed):
    try:
        eventually(entered.exists, bool, timeout=6)
        start = monotonic()
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=1.2)) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                print(f"Independent SQLite writer: {exc.sqlite_errorname} after {monotonic() - start:.3f} s")
                raise
            db.rollback()
        print(f"Independent SQLite writer acquired the lock in {(monotonic() - start) * 1000:.3f} ms")
    finally:
        proceed.touch()


@pytest.mark.parametrize("provider", ("codex", "kimi", "dsh", "agy"))
def test_program_inventory_and_launch_do_not_hold_the_writer(lab, enable_agy, provider):
    env, entered, proceed = pause_hook(lab, """
        from chancery import agents
        real = agents.read_inventory
        def read_inventory(*args, **kwargs):
            pause()
            return real(*args, **kwargs)
        agents.read_inventory = read_inventory
    """)
    # The hook is armed after initialize so only the dispatch path waits.
    probe = lab.directory / "executor-probe/sitecustomize.py"
    armed = lab.directory / "arm"
    with probe.open("a", encoding="utf-8") as out:
        out.write(f"pause_when_armed = pause\ndef pause():\n"
                  f"    if Path({str(armed)!r}).exists():\n        pause_when_armed()\n")
    plan_prompts(lab, provider, followup=False)
    mcp = connect(lab, codex=provider == "codex", env=env)
    with sqlite3.connect(lab.root / "store/state.sqlite3") as db:
        db.execute("UPDATE v025_settings SET inventory_created_at='2026-11-28T00:00:00Z'")
        db.execute("""
            WITH RECURSIVE numbers(n) AS (
              SELECT 1 UNION ALL SELECT n+1 FROM numbers WHERE n<129
            ) INSERT INTO v025_program_observation(entry_id,path,probe,source,observed_at,version_attempt_at)
            SELECT e.entry_id, '/offline/program-' || n, 'missing', 'cli_probe',
                   '2026-11-28T00:00:00Z', '2026-11-28T00:00:00Z'
            FROM (SELECT entry_id FROM v025_agent_entry ORDER BY entry_id LIMIT 1) e CROSS JOIN numbers
        """)
    armed.touch()
    args = dispatch_args(lab, provider, key="inventory-before-admission")
    if provider == "agy":
        args["model"] = "gemini-4-neon"
    rpc = mcp.begin_call("dispatch", **args)
    another_writer(lab, entered, proceed)
    original = accepted(mcp.receive_call(rpc), provider)
    replay = mcp.call("dispatch", **args)
    assert replay["replayed"] and replay["operation_id"] == original["operation_id"]
    settled(mcp, original["task_id"], stop="completed" if provider == "codex" else "end_turn")
    method = "turn/start" if provider == "codex" else "session/prompt"
    assert len(lab.peers.received(provider, method=method)) == 1
    assert mcp.close() == 0


def test_codex_takeover_reads_unwritten_steers_then_commits_bounded_batches(lab):
    env, entered, proceed = pause_hook(lab, """
        from chancery.tasks import codex_steering
        real = codex_steering.recover_unwritten
        def recover_unwritten(*args):
            pause()
            return real(*args)
        codex_steering.recover_unwritten = recover_unwritten
    """)
    batches = lab.directory / "steer-batches"
    probe = lab.directory / "executor-probe/sitecustomize.py"
    with probe.open("a", encoding="utf-8") as out:
        out.write(dedent(f"""
            if hasattr(codex_steering, "save_unwritten_batch"):
                save = codex_steering.save_unwritten_batch
                def write_batch(db, epoch, batch):
                    save(db, epoch, batch)
                    with Path({str(batches)!r}).open("a") as log:
                        print(len(batch), file=log)
                codex_steering.save_unwritten_batch = write_batch
        """))
    plan_prompts(lab, "codex", followup=True)
    mcp = connect(lab, codex=True, env=env)
    original = accepted(mcp.dispatch("codex"), "codex")
    task = original["task_id"]
    settled(mcp, task, stop="completed")
    eventually(lambda: db_read(lab, "SELECT owner_id FROM codex_task WHERE task_id=?", (task,)),
               lambda rows: rows == [(None,)])
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.row_factory = sqlite3.Row
        turn = db.execute("SELECT * FROM codex_task_turn WHERE task_id=?", (task,)).fetchone()
        for index in range(129):
            seed_steer(db, turn, f"unsent-{index}", str(index), "never sent",
                       connection=turn["connection_id"], epoch=1)
    rpc = mcp.begin_call("followup", task_id=task, request_key="after-recovery", instruction="the next turn")
    another_writer(lab, entered, proceed)
    new = accepted(mcp.receive_call(rpc), "codex")
    assert new["operation_id"] != original["operation_id"]
    settled(mcp, task, stop="completed")
    assert db_read(lab, "SELECT state,count(*) FROM v025_steer GROUP BY state") == [("not_written", 129)]
    assert [int(line) for line in batches.read_text().splitlines()] == [64, 64, 1]
    assert not lab.peers.received("codex", method="turn/steer")
    assert len(lab.peers.received("codex", connection=2, method="turn/start")) == 1
    assert mcp.close() == 0


def timed_acp(lab, method):
    return child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks import controller
        controller._RPC_RESPONSE_SECONDS = {RPC_SECONDS}
        real_rpc, real_receive = controller.Controller._rpc, controller.Controller._receive

        def rpc(self, operation, method, params, **kwargs):
            self._tested_method = method
            return real_rpc(self, operation, method, params, **kwargs)

        def receive(self, connection, raw, message, **kwargs):
            result = real_receive(self, connection, raw, message, **kwargs)
            if (getattr(self, "_tested_method", None) == {method!r}
                    and message is not None and "method" not in message and message.get("id") == self.counter):
                Path({str(lab.directory / "reply-at-writer")!r}).touch()
            return result

        controller.Controller._rpc = rpc
        controller.Controller._receive = receive
    """)


def gate_reply(steps, method, *, before=()):
    request = next(step for step in steps if step.get("recv", {}).get("method") == method)
    index = next(i for i, step in enumerate(steps) if step.get("reply_to") == request["capture_id"])
    steps[index:index] = [{"gate": "rpc-reply"}, *before]


def hold_reply(lab, provider, connection, reply_at_writer):
    lab.peers.wait_gate(provider, "rpc-reply", connection=connection)
    with locked_writer(lab):
        started = monotonic()
        lab.peers.release(provider, "rpc-reply", connection=connection)
        eventually(reply_at_writer.exists, bool, timeout=0.8)
        sleep(max(0, HOLD_SECONDS - (monotonic() - started)))
    print(f"{provider}: an on-time reply crossed {monotonic() - started:.3f} s of SQLite contention")


@pytest.mark.parametrize(("provider", "method", "cold"), [
    ("kimi", "initialize", False),
    ("dsh", "session/resume", True),
    ("kimi", "session/load", True),
    ("agy", "session/resume", True),
    ("agy", "session/set_config_option", False),
])
def test_acp_reply_already_received_survives_the_native_deadline(lab, enable_agy, provider, method, cold):
    mcp = connect(lab, env=timed_acp(lab, method))
    session = "timed-acp-rpc"
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    for connection in (range(1, 3) if cold else (1,)):
        steps = _acp_start(lab, provider, session, resume=connection == 2)
        if (connection == 2) == cold:
            gate_reply(steps, method)
        lab.peers.plan(provider, [
            *steps, prompt(session, "original"), chunk(provider, session, "received"),
            native_result("original", stopReason="end_turn"),
        ], connection=connection)
    original = accepted(mcp.dispatch(provider, **selectors), provider)
    if cold:
        settled(mcp, original["task_id"], stop="end_turn")
        eventually(lambda: db_read(lab, "SELECT owner_id FROM task WHERE task_id=?", (original["task_id"],)),
                   lambda rows: rows == [(None,)])
        current = accepted(mcp.call("followup", task_id=original["task_id"], request_key="resume", instruction="continue"),
                           provider)
    else:
        current = original
    connection = 2 if cold else 1
    hold_reply(lab, provider, connection, lab.directory / "reply-at-writer")
    head = settled(mcp, original["task_id"], stop="end_turn")
    assert head["operation_id"] == current["operation_id"]
    assert len(lab.peers.received(provider, connection=connection, method="session/prompt")) == 1
    assert mcp.close() == 0


def timed_codex(lab, *, extra=""):
    return child_probe(lab, dedent(f"""
        from pathlib import Path
        from chancery.tasks.codex import CodexDriver

        real_init, real_capture = CodexDriver.__init__, CodexDriver._capture_received
        def init(self, *args, **kwargs):
            real_init(self, *args, **(kwargs | {{"rpc_timeout": {RPC_SECONDS}, "write_timeout": {RPC_SECONDS}}}))

        def capture(self, packet, method, *args, **kwargs):
            if method == "thread/started" and Path({str(lab.directory / "arm")!r}).exists():
                Path({str(lab.directory / "reply-at-writer")!r}).touch()
            return real_capture(self, packet, method, *args, **kwargs)

        CodexDriver.__init__ = init
        CodexDriver._capture_received = capture
    """) + dedent(extra))


@pytest.mark.parametrize(("method", "cold"), [("thread/start", False), ("thread/resume", True)])
def test_codex_pumps_the_on_time_reply_after_the_first_frame_waits_for_sqlite(lab, method, cold):
    steps = opening(lab)
    notice = {"send": frame("thread-started", workspace=lab.workspace)}
    if not cold:
        # The notice arrives first and its save waits for the external writer.
        assert steps[-1]["send"]["method"] == "thread/started"
        steps.pop()
        gate_reply(steps, method, before=[notice])
    lab.peers.plan("codex", [*steps, *turn_steps(), *finish_turn(lab)])
    mcp = connect(lab, codex=True, env=timed_codex(lab))
    arm = lab.directory / "arm"
    if not cold:
        arm.touch()
    original = accepted(mcp.dispatch("codex"), "codex")
    if cold:
        settled(mcp, original["task_id"], stop="completed")
        eventually(lambda: db_read(lab, "SELECT owner_id FROM codex_task WHERE task_id=?", (original["task_id"],)),
                   lambda rows: rows == [(None,)])
        resume = resume_steps(lab.workspace)
        gate_reply(resume, method, before=[notice])
        lab.peers.plan("codex", [
            *initialize_steps(), *resume, *turn_steps(turn_id=SECOND_TURN),
            *final_turn(lab, turn_id=SECOND_TURN, text="after resume", prior_turns=([terminal_turn()],)),
        ], connection=2)
        arm.touch()
        current = accepted(mcp.call("followup", task_id=original["task_id"], request_key="resume", instruction="continue"),
                           "codex")
    else:
        current = original
    connection = 2 if cold else 1
    hold_reply(lab, "codex", connection, lab.directory / "reply-at-writer")
    head = settled(mcp, original["task_id"], stop="completed")
    assert head["operation_id"] == current["operation_id"]
    assert len(lab.peers.received("codex", connection=connection, method="turn/start")) == 1
    assert mcp.close() == 0


def test_codex_first_byte_qualification_preserves_a_full_frame_budget(lab):
    ready, go = lab.directory / "first-byte", lab.directory / "go"
    env = timed_codex(lab, extra=dedent(f"""
        from contextlib import contextmanager
        from time import monotonic, sleep
        from chancery.tasks.codex_controller import CodexController

        first = CodexController._first_byte_guard
        @contextmanager
        def hold(self, binding, connection, epoch):
            if binding.get("steer_id") and not Path({str(ready)!r}).exists():
                Path({str(ready)!r}).touch()
                deadline = monotonic() + 5
                while not Path({str(go)!r}).exists():
                    assert monotonic() < deadline
                    sleep(.005)
            with first(self, binding, connection, epoch):
                yield
        CodexController._first_byte_guard = hold
    """))
    large = "x" * (512 * 1024)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *steer_steps(large), {"gate": "finish"}, *finish_turn(lab),
    ])
    mcp = connect(lab, codex=True, env=env)
    original = accepted(mcp.dispatch("codex"), "codex")
    active_turn(mcp, original)
    call = mcp.begin_call("steer", task_id=original["task_id"], request_key="large", instruction=large)
    eventually(ready.exists, bool, timeout=6)
    try:
        with locked_writer(lab):
            go.touch()
            sleep(HOLD_SECONDS)
    finally:
        go.touch()
    receipt = mcp.receive_call(call)
    assert receipt["state"] == "accepted"
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    lab.peers.release("codex", "finish")
    settled(mcp, original["task_id"], stop="completed")
    assert mcp.close() == 0


def test_codex_late_reply_stays_late_while_an_earlier_frame_waits_for_sqlite(lab):
    steps = opening(lab)
    notice = steps.pop()
    gate_reply(steps, "thread/start", before=[notice, {"hold_ms": 1300}])
    steps.append({"mark": "late-reply-sent"})
    lab.peers.plan("codex", steps)
    mcp = connect(lab, codex=True, env=timed_codex(lab))
    (lab.directory / "arm").touch()
    original = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "rpc-reply")
    with locked_writer(lab):
        lab.peers.release("codex", "rpc-reply")
        eventually((lab.directory / "reply-at-writer").exists, bool, timeout=0.8)
        lab.peers.wait_for("codex", lambda event: event.get("name") == "late-reply-sent")
    head = eventually(lambda: mcp.call("status", task_id=original["task_id"]),
                      lambda value: value["state"] == "failed")
    assert head["diagnostic"]["code"] == "native_rpc_timeout"
    assert not lab.peers.received("codex", method="turn/start")
    assert mcp.close() == 0
