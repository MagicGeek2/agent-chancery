"""Native progress must survive a real writer timeout in a shared state root."""

import sqlite3
import time
from contextlib import closing, contextmanager
from copy import deepcopy
from textwrap import dedent

import pytest

from chancery.native.process import process_identity
from peers.codex_frames import THREAD_ID, TURN_ID, frame, history_steps, initialize_steps, terminal_turn, turn_steps
from chancery.state.generation import open_state as State
from tests.fixtures.modeb_policy import publish_fixture_policy
from fixtures.hosts.interaction_wire import callback, original_options, prefix, reply, selected, terminal_steps, update, waiting
from tests.contract.mcp_cases import accepted, chunk, db_read, details, eventually, pages, prompt, retired, settled
from tests.contract.test_v026_agy_respond import _start as agy_start
from tests.contract.v024_cases import connect
from tests.unit.codex_service_cases import (
    child_probe, delivered_answer, final_item, finish_turn, head_when, opening, terminal_frame,
)


def sqlite_write_witness(marker, *, on_busy=True):
    """Build a child probe that observes write acquisition on the selected thread."""
    return dedent(f"""
        from contextlib import ExitStack, contextmanager
        from pathlib import Path
        import sqlite3
        from threading import local
        from chancery.state import write_busy
        from chancery.state.modeb_store import ModeBState as State
        from contextvars import ContextVar

        original_write = State.write
        write_marker = Path({str(marker)!r})
        record_busy = {on_busy!r}
        watching = ContextVar("watching", default=False)

        @contextmanager
        def observe_sqlite_write():
            token = watching.set(True)
            try:
                yield
            finally:
                watching.reset(token)

        @contextmanager
        def observe_write(self, **kwargs):
            if watching.get() and not record_busy:
                write_marker.touch()
            with ExitStack() as scope:
                try:
                    tx = scope.enter_context(original_write(self, **kwargs))
                except sqlite3.OperationalError as exc:
                    if watching.get() and record_busy and write_busy(exc):
                        write_marker.touch()
                    raise
                yield tx

        State.write = observe_write
    """)


@pytest.mark.full_only
def test_codex_progress_outlives_sqlite_writer_timeout(lab):
    command = {"type": "commandExecution", "id": "offline-command", "command": "offline", "status": "inProgress"}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "progress"},
        {"send": {"method": "item/started", "params": {"threadId": THREAD_ID, "turnId": TURN_ID, "item": command}}},
        {"gate": "finish"}, *finish_turn(lab),
    ])
    at_progress = lab.directory / "at-progress"
    writer_ready = lab.directory / "writer-ready"
    releasing = lab.directory / "releasing"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.modeb_controller import ModeBController as CodexController

        emit = CodexController.codex_progress
        release = CodexController.stop

        def before_progress(self, method, *args):
            if method == "item/started":
                Path({str(at_progress)!r}).touch()
                deadline = monotonic() + 10
                while not Path({str(writer_ready)!r}).exists():
                    assert monotonic() < deadline, "test writer never acquired the write lock"
                    sleep(.005)
            return emit(self, method, *args)

        def before_release(self):
            Path({str(releasing)!r}).touch()
            return release(self)

        CodexController.codex_progress = before_progress
        CodexController.stop = before_release
    """)
    mcp = connect(lab, codex=True, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head_when(mcp, receipt, lambda h: h.get("native_start_evidence"))
    peer = lab.peers.wait_for("codex", lambda row: row["event"] == "start")
    lab.peers.release("codex", "progress")
    eventually(at_progress.exists, bool)
    task = receipt["task_id"]
    assert peer["pid"] > 0
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=2)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        start = time.monotonic()
        writer_ready.touch()
        status = mcp.call("status", task_id=task)
        [waiting] = mcp.call("wait", tasks=[{"task_id": task}], seconds=0)["in_flight"]
        [listed] = mcp.call("tasks", provider="codex")["tasks"]
        for view in (status, waiting, listed):
            assert view["state"] in {"running", "waiting"} and not view["prompt_terminal"], view
            assert view["operation_id"] == receipt["operation_id"] and not view.get("observation_end_basis"), view
        assert status["attached"] and not releasing.exists()
        time.sleep(max(0, 5.6 - (time.monotonic() - start)))
        writer.rollback()
        print(f"writer_held_seconds={time.monotonic() - start:.3f}", flush=True)

    assert not releasing.exists() and not any(row["event"] == "exit" for row in lab.peers.events("codex"))
    lab.peers.release("codex", "finish")
    delivered_answer(mcp, receipt)
    assert len([row for row in lab.peers.events("codex") if row["event"] == "start"]) == 1
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert not lab.peers.received("codex", method="turn/interrupt")
    assert mcp.close() == 0


@contextmanager
def writer_lock(lab):
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=2)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        yield time.monotonic()
        writer.rollback()


@pytest.mark.parametrize(("provider", "hold_seconds"), [
    pytest.param("kimi", 5.6, id="kimi", marks=pytest.mark.full_only),
    pytest.param("dsh", 1.2, id="dsh"),
    pytest.param("agy", 1.2, id="agy"),
])
def test_acp_callback_outlives_sqlite_writer_timeout(lab, enable_agy, provider, hold_seconds):
    dispatch_options = {}
    if provider == "agy":
        session = "offline-agy-store"
        startup = agy_start(lab, session)
        startup[-2]["recv"]["params"]["value"] = "accept-edits"
        startup[-1] = deepcopy(startup[-1])
        mode = next(option for option in startup[-1]["send"]["result"]["configOptions"] if option["id"] == "mode")
        mode["currentValue"] = "accept-edits"
        startup.append(prompt(session, "first-prompt"))
        with closing(State(lab.root)):
            publish_fixture_policy(lab.root, b'schema=1\n[permissions.agy]\nallowed=["native","auto-approve"]\n')
        dispatch_options.update(model="gemini-4-neon", permissions={"mode": "auto-approve"})
    else:
        startup, session = prefix(lab, provider)
    callback_id = "offline-store-callback"
    if provider == "kimi":
        answer = {"q0": "Blue"}
        interaction = callback(callback_id, "elicitation/create", session, mode="form", message="Choose a color",
                               requestedSchema={"type": "object", "properties": {"q0": {"type": "string"}},
                                                "required": ["q0"]})
        decision = reply(callback_id, action="accept", content=answer)
    else:
        interaction = callback(callback_id, "session/request_permission", session, options=original_options(),
                               toolCall={"toolCallId": "offline-tool", "title": "Inspect test data"})
        decision = selected(callback_id, "approve_once")
    lab.peers.plan(provider, [*startup, interaction, decision, {"gate": "finish"},
                             *terminal_steps(session, "Original ACP reply")])

    reached = lab.directory / "callback-write"
    writer_ready = lab.directory / "writer-ready"
    stopping = lab.directory / "controller-stopping"
    busy = lab.directory / "callback-write-busy"
    env = child_probe(lab, sqlite_write_witness(busy, on_busy=False) + dedent(f"""
        from time import monotonic, sleep
        from chancery.tasks.modeb_controller import ModeBController as Controller

        reached = Path({str(reached)!r})
        writer_ready = Path({str(writer_ready)!r})
        original_arm = Controller._arm
        original_stop = Controller.stop

        def before_arm(self, send, *args, **kwargs):
            if send.kind == "reply" and not reached.exists():
                reached.touch()
                deadline = monotonic() + 10
                while not writer_ready.exists():
                    assert monotonic() < deadline, "test writer never acquired the write lock"
                    sleep(.005)
                with observe_sqlite_write():
                    return original_arm(self, send, *args, **kwargs)
            return original_arm(self, send, *args, **kwargs)

        def before_stop(self):
            if reached.exists():
                Path({str(stopping)!r}).touch()
            return original_stop(self)

        Controller._arm = before_arm
        Controller.stop = before_stop
    """))
    mcp = connect(lab, env=env)
    receipt = accepted(mcp.dispatch(provider, **dispatch_options), provider)
    task = receipt["task_id"]
    response = None
    if provider == "kimi":
        _, pending = waiting(mcp, task, "question")
        response = mcp.begin_call("respond", task_id=task, request_id=pending["request_id"], content=answer)
    eventually(reached.exists, bool)
    pid = lab.peers.wait_for(provider, lambda row: row["event"] == "start")["pid"]
    with writer_lock(lab) as start:
        writer_ready.touch()
        eventually(busy.exists, bool, timeout=4)
        time.sleep(max(0, hold_seconds - (time.monotonic() - start)))
    print(f"{provider}_writer_held_seconds={time.monotonic() - start:.3f}", flush=True)
    replies = lambda: [message for message in lab.peers.received(provider) if message.get("id") == callback_id]
    eventually(lambda: bool(replies()) or stopping.exists(), bool)
    if stopping.exists():
        [end] = eventually(lambda: [row for row in lab.peers.events(provider) if row["event"] == "exit"], bool)
        assert not replies() and mcp.process.poll() is None
        print(mcp.stderr.read_text(), flush=True)
        if response is not None:
            print(mcp.receive_call(response), flush=True)
        raise AssertionError(f"{provider} native peer exited ({end['code']}) during the callback write")
    assert [row["pid"] for row in lab.peers.events(provider) if row["event"] == "start"] == [pid]
    if response is not None:
        delivery = mcp.receive_call(response)
        assert delivery.get("write_status") == "written", delivery
    lab.peers.release(provider, "finish")
    head = settled(mcp, task)
    assert head["operation_id"] == receipt["operation_id"] and head["stop_reason"] == "end_turn"
    assert replies() == [decision["recv"]]
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert not lab.peers.received(provider, method="session/cancel")
    assert mcp.close() == 0


def test_codex_recovery_keeps_live_observer_while_clearing_recovery_marker(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    original_owner = connect(lab, codex=True)
    assert original_owner.process.poll() is None
    receipt = accepted(original_owner.dispatch("codex"), "codex")
    original = head_when(original_owner, receipt, lambda view: view["native_start_evidence"])
    assert original_owner.process.poll() is None
    assert original_owner.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")

    answer = "Answer read by the original observer"
    active = terminal_turn(status="inProgress", completed_at=False)
    history = history_steps(lab.workspace, turns=[[active]], items={TURN_ID: [[final_item(answer)]]})
    history[0]["respond_to"]["send"]["result"]["thread"]["status"] = {"type": "active", "activeFlags": []}
    lab.peers.plan("codex", [*initialize_steps(), *history, {"gate": "finish-observed"},
                            {"send": frame("thread-idle")}, terminal_frame(terminal_turn())], connection=2)
    attached = lab.directory / "observer-attached"
    writer_ready = lab.directory / "writer-ready"
    stopping = lab.directory / "observer-stopping"
    busy = lab.directory / "recovery-marker-write-busy"
    env = child_probe(lab, sqlite_write_witness(busy, on_busy=False) + dedent(f"""
        from time import monotonic, sleep
        from chancery.tasks.codex import CodexDriver

        recover = CodexDriver.recover_turn
        def observe_recovery(self, *args, **kwargs):
            result = recover(self, *args, **kwargs)
            if result:
                Path({str(attached)!r}).touch()
                deadline = monotonic() + 10
                while not Path({str(writer_ready)!r}).exists():
                    assert monotonic() < deadline, "test writer never acquired the write lock"
                    sleep(.005)
                Path({str(busy)!r}).touch()
            return result
        CodexDriver.recover_turn = observe_recovery
    """), name="before-clearing-recovery-marker")
    observer = connect(lab, env=env, codex=True)
    eventually(attached.exists, bool)
    pid = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=2)["pid"]
    assert pid > 0
    with writer_lock(lab) as start:
        writer_ready.touch()
        pending = observer.call("status", task_id=receipt["task_id"])
        assert pending["recovery"]["state"] == "in_progress" and not pending.get("observation_end_basis"), pending
        eventually(busy.exists, bool, timeout=4)
        time.sleep(max(0, 1.2 - (time.monotonic() - start)))
    print(f"recovery_marker_writer_held_seconds={time.monotonic() - start:.3f}", flush=True)
    if stopping.exists():
        print(observer.stderr.read_text(), flush=True)
        raise AssertionError("the controller stopped a live observer after clearing its recovery marker timed out")
    assert [row["pid"] for row in lab.peers.events("codex", connection=2) if row["event"] == "start"] == [pid]
    lab.peers.release("codex", "finish-observed", connection=2)
    head = delivered_answer(observer, receipt, answer)
    assert head["turn_id"] == original["turn_id"]
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    assert not lab.peers.received("codex", connection=2, method="turn/interrupt")
    assert observer.close() == 0


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_acp_answer_rehash_does_not_hold_the_writer_lock(lab, enable_agy, provider):
    if provider == "agy":
        session = "offline-agy-answer"
        startup = [*agy_start(lab, session), prompt(session, "first-prompt")]
    else:
        startup, session = prefix(lab, provider)
    pieces = ["prefix " + "x" * 2048 for _ in range(16)]
    tail = "Final journal member."
    lab.peers.plan(provider, [
        *startup, *(chunk(provider, session, piece) for piece in pieces), {"gate": "finish"},
        *terminal_steps(session, tail),
    ])
    hashing = lab.directory / "answer-prefix-read"
    release = lab.directory / "continue-answer-prefix"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.state import modeb_projection
        prepare = modeb_projection.prepare_answer

        def measure(answer):
            Path({str(hashing)!r}).touch()
            deadline = monotonic() + 10
            while not Path({str(release)!r}).exists():
                assert monotonic() < deadline, "test did not release answer hashing"
                sleep(.005)
            return prepare(answer)

        modeb_projection.prepare_answer = measure
    """, name="measure-answer-prefix")
    mcp = connect(lab, env=env)
    kwargs = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(mcp.dispatch(provider, **kwargs), provider)
    task = receipt["task_id"]
    expected = "".join(pieces)
    eventually(lambda: mcp.call("status", task_id=task), lambda row: row["answer_characters"] == len(expected))
    lab.peers.release(provider, "finish")
    eventually(hashing.exists, bool)
    try:
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=0.1)) as writer:
            try:
                writer.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                assert exc.sqlite_errorcode == sqlite3.SQLITE_BUSY
                acquired = False
            else:
                writer.rollback()
                acquired = True
    finally:
        release.touch()
    head = settled(mcp, task)
    page, text = pages(mcp, "result", task_id=task, turn_id=head["turn_id"])
    assert text == expected + tail and page["operation_id"] == receipt["operation_id"]
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert mcp.close() == 0
    print(f"{provider}_prefix_chars={len(expected)} other_writer_acquired={acquired}", flush=True)
    assert acquired, "the answer prefix was read under the SQLite writer lock"


def test_acp_retirement_batches_large_received_frames_before_projection(lab):
    startup, session = prefix(lab, "kimi")
    updates = [update(session, "usage_update", used=used, size=256, padding="x" * (300 * 1024))
               for used in (12, 20, 28)]
    lab.peers.plan("kimi", [*startup, *terminal_steps(session, "Original answer"), {"gate": "late-usage"}, *updates])
    witness = lab.directory / "late-usage-batches"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.modeb_controller import ModeBController

        original_terminal = ModeBController._acp_terminal
        original_receive = ModeBController._acp_receive

        def wait_for_prefix(self, *args):
            original_terminal(self, *args)
            with self.native.condition:
                assert self.native.condition.wait_for(lambda: len(self.native.frames) >= 3, timeout=6)
            self.native.drain()

        def measure(self, seq, raw, frame):
            if b'"padding"' in raw:
                with Path({str(witness)!r}).open("a", encoding="utf-8") as output:
                    print(len(raw), file=output)
            return original_receive(self, seq, raw, frame)

        ModeBController._acp_terminal = wait_for_prefix
        ModeBController._acp_receive = measure
    """, name="measure-retirement-batches")
    mcp = connect(lab, env=env)
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    head = settled(mcp, receipt["task_id"])
    lab.peers.release("kimi", "late-usage")
    resource = retired(lab, mcp, receipt["task_id"])
    assert not resource["attached"]
    assert mcp.call("status", task_id=head["task_id"])["terminal_basis"] == head["terminal_basis"]
    sizes = list(map(int, witness.read_text().splitlines()))
    print(f"late_usage_transaction_bytes={sizes}", flush=True)
    assert len(sizes) == 3 and all(size < 512 * 1024 for size in sizes)
    assert mcp.close() == 0
