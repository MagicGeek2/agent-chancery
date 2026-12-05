"""Native progress must survive a real writer timeout in a shared state root."""

import sqlite3
import time
from contextlib import closing, contextmanager
from copy import deepcopy
from textwrap import dedent

import pytest

from chancery.native.process import process_identity
from peers.codex_frames import THREAD_ID, TURN_ID, frame, history_steps, initialize_steps, terminal_turn, turn_steps
from chancery.state import State
from chancery.state.policy_file import write_policy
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
        from chancery.state import State, write_busy

        write_scope = local()
        write = State.write
        begin_write = State._begin_write
        write_marker = Path({str(marker)!r})
        record_busy = {on_busy!r}

        @contextmanager
        def observe_sqlite_write():
            prior = getattr(write_scope, "active", False)
            write_scope.active = True
            try:
                yield
            finally:
                write_scope.active = prior

        @contextmanager
        def observe_write(self, *, timeout=None):
            active = getattr(write_scope, "active", False)
            with ExitStack() as scope:
                try:
                    db = scope.enter_context(write(self, timeout=timeout))
                except sqlite3.OperationalError as exc:
                    if active and record_busy and write_busy(exc):
                        write_marker.touch()
                    raise
                yield db

        def on_statement(statement):
            if statement == "BEGIN IMMEDIATE":
                write_marker.touch()

        def observe_begin(db, timeout, deadline):
            if not getattr(write_scope, "active", False):
                return begin_write(db, timeout, deadline)
            db.set_trace_callback(on_statement)
            try:
                return begin_write(db, timeout, deadline)
            finally:
                db.set_trace_callback(None)

        if record_busy:
            State.write = observe_write
        else:
            State._begin_write = staticmethod(observe_begin)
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
        from chancery.tasks.codex_controller import CodexController

        emit = CodexController.emit
        release = CodexController._release

        def before_progress(self, event):
            if event.get("kind") == "progress" and event.get("method") == "item/started":
                Path({str(at_progress)!r}).touch()
                deadline = monotonic() + 10
                while not Path({str(writer_ready)!r}).exists():
                    assert monotonic() < deadline, "test writer never acquired the write lock"
                    sleep(.005)
            return emit(self, event)

        def before_release(self):
            Path({str(releasing)!r}).touch()
            return release(self)

        CodexController.emit = before_progress
        CodexController._release = before_release
    """)
    mcp = connect(lab, codex=True, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head_when(mcp, receipt, lambda h: h.get("native_start_evidence"))
    peer = lab.peers.wait_for("codex", lambda row: row["event"] == "start")
    assert db_read(lab, "SELECT json_extract(head_json,'$.pid') FROM codex_task WHERE task_id=?",
                   (receipt["task_id"],)) == [(peer["pid"],)]
    birth = process_identity(peer["pid"])
    assert birth is not None
    lab.peers.release("codex", "progress")
    eventually(at_progress.exists, bool)
    task = receipt["task_id"]
    frame_rows = db_read(lab, """
        SELECT kind FROM codex_evidence
        WHERE task_id=? AND kind IN ('native_record','progress') AND json_extract(CAST(payload AS TEXT),'$.method')='item/started'
        ORDER BY event_id
    """, (task,))
    assert frame_rows == [("native_record",)], frame_rows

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
        observation = details(mcp, task, "observation")
        assert observation["attached"] and observation["projection"]["pending_record_count"] >= 1, observation
        time.sleep(max(0, 5.6 - (time.monotonic() - start)))
        writer.rollback()
        print(f"writer_held_seconds={time.monotonic() - start:.3f}", flush=True)

    if releasing.exists():
        outcome = eventually(lambda: db_read(lab, """
            SELECT json_extract(outcome_json,'$.observation_end_basis.local_end.reason')
            FROM codex_operation WHERE operation_id=?
        """, (receipt["operation_id"],))[0][0], bool)
        [exit_event] = eventually(
            lambda: [row for row in lab.peers.events("codex") if row["event"] == "exit"], bool,
        )
        assert outcome == "controller_stopped", outcome
        assert not lab.peers.received("codex", method="turn/interrupt")
        assert mcp.process.poll() is None
        trace = eventually(mcp.stderr.read_text, lambda value: "sqlite3.OperationalError: database is locked" in value)
        print(trace, flush=True)
        raise AssertionError(f"native peer exited ({exit_event['code']}) with {outcome} after a derived write timed out")
    assert process_identity(peer["pid"]) == birth
    lab.peers.release("codex", "finish")
    delivered_answer(mcp, receipt)
    assert db_read(lab, """
        SELECT kind FROM codex_evidence
        WHERE task_id=? AND kind IN ('native_record','progress') AND json_extract(CAST(payload AS TEXT),'$.method')='item/started'
        ORDER BY event_id
    """, (task,))[:2] == [("native_record",), ("progress",)]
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
            write_policy(lab.root, b'schema=1\n[permissions.agy]\nallowed=["native","auto-approve"]\n')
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
    env = child_probe(lab, sqlite_write_witness(busy) + dedent(f"""
        from time import monotonic, sleep
        from chancery.tasks.controller import Controller

        reached = Path({str(reached)!r})
        writer_ready = Path({str(writer_ready)!r})
        original_publish = Controller._publish
        original_automatic = Controller._answer_automatic_permissions
        original_stop = Controller.stop

        def synchronize_writer():
            reached.touch()
            deadline = monotonic() + 10
            while not writer_ready.exists():
                assert monotonic() < deadline, "test writer never acquired the write lock"
                sleep(.005)

        def before_publish(self, member, records, **kwargs):
            if (self.provider == "kimi" and not reached.exists() and records[0]["direction"] == "out"
                    and (records[0].get("_message") or {{}}).get("id") == {callback_id!r}):
                synchronize_writer()
                with observe_sqlite_write():
                    return original_publish(self, member, records, **kwargs)
            return original_publish(self, member, records, **kwargs)

        def before_automatic(self):
            if self.provider != "kimi" and self.current_prompt is not None and not reached.exists():
                with self.state.read() as db:
                    ready = db.execute("SELECT 1 FROM interaction WHERE task_id=? AND state='auto_pending'",
                                       (self.task_id,)).fetchone()
                if ready:
                    synchronize_writer()
                    with observe_sqlite_write():
                        return original_automatic(self)
            return original_automatic(self)

        def before_stop(self):
            if reached.exists():
                Path({str(stopping)!r}).touch()
            return original_stop(self)

        Controller._publish = before_publish
        Controller._answer_automatic_permissions = before_automatic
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
    [(pid,)] = db_read(lab, "SELECT json_extract(head_json,'$.pid') FROM task WHERE task_id=?", (task,))
    assert pid == lab.peers.wait_for(provider, lambda row: row["event"] == "start")["pid"]
    birth = process_identity(pid)
    assert birth is not None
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
    assert process_identity(pid) == birth
    if response is not None:
        delivery = mcp.receive_call(response)
        assert delivery.get("delivery", {}).get("write_status") == "written", delivery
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
    identity = process_identity(original_owner.process.pid)
    assert identity is not None
    receipt = accepted(original_owner.dispatch("codex"), "codex")
    original = head_when(original_owner, receipt, lambda view: view["native_start_evidence"])
    assert process_identity(original_owner.process.pid) == identity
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
    env = child_probe(lab, sqlite_write_witness(busy) + dedent(f"""
        from time import monotonic, sleep
        from chancery.tasks import TaskService
        from chancery.tasks.codex_controller import CodexController

        takeover = CodexController.takeover
        recover = TaskService._takeover
        stop = CodexController.stop

        def observe_recovery(self, controller, provider):
            with observe_sqlite_write():
                return recover(self, controller, provider)

        def after_takeover(self):
            takeover(self)
            if self.driver is not None and self.driver.recovered_turn is not None:
                Path({str(attached)!r}).touch()
                deadline = monotonic() + 10
                while not Path({str(writer_ready)!r}).exists():
                    assert monotonic() < deadline, "test writer never acquired the write lock"
                    sleep(.005)

        def before_stop(self):
            if Path({str(attached)!r}).exists():
                Path({str(stopping)!r}).touch()
            return stop(self)

        CodexController.takeover = after_takeover
        CodexController.stop = before_stop
        TaskService._takeover = observe_recovery
    """), name="before-clearing-recovery-marker")
    observer = connect(lab, env=env, codex=True)
    eventually(attached.exists, bool)
    pid = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=2)["pid"]
    birth = process_identity(pid)
    assert birth is not None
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
    assert process_identity(pid) == birth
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
    armed = lab.directory / "reset-answer-prefix"
    hashing = lab.directory / "answer-prefix-read"
    release = lab.directory / "continue-answer-prefix"
    env = child_probe(lab, f"""
        from pathlib import Path
        import sqlite3
        from time import monotonic, sleep
        from chancery.tasks.controller import Controller
        from chancery.tasks.projection import Projection

        armed = Path({str(armed)!r})
        hashing = Path({str(hashing)!r})
        release = Path({str(release)!r})
        original_publish = Controller._publish
        connect = sqlite3.connect

        class Metered(sqlite3.Connection):
            def execute(self, sql, *args):
                if armed.exists() and not hashing.exists() and sql.startswith("SELECT body FROM answer_chunk "):
                    hashing.touch()
                    deadline = monotonic() + 10
                    while not release.exists():
                        assert monotonic() < deadline, "test did not release answer hashing"
                        sleep(.005)
                return super().execute(sql, *args)

        def metered_connect(*args, **kwargs):
            return connect(*args, **(kwargs | {{"factory": Metered}}))

        def reset_once(self, member, records, **kwargs):
            if not armed.exists():
                for row in records:
                    update = (row.get("_message") or {{}}).get("params", {{}}).get("update", {{}})
                    if update.get("content", {{}}).get("text") == {tail!r}:
                        self.projection = Projection(self.evidence_store, self.state.state_root_id)
                        armed.touch()
                        break
            return original_publish(self, member, records, **kwargs)

        Controller._publish = reset_once
        sqlite3.connect = metered_connect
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
        from chancery.tasks.controller import Controller

        ready = Controller._ready_to_retire
        publish = Controller._publish
        witness = Path({str(witness)!r})

        def wait_for_prefix(self):
            if not ready(self):
                return False
            with self.condition:
                assert self.condition.wait_for(lambda: len(self.pending) >= 3, timeout=6)
            return True

        def measure(self, member, records, **kwargs):
            result = publish(self, member, records, **kwargs)
            measured = sum(len(record["raw"]) for record in records if record["raw"] and b'"padding"' in record["raw"])
            if measured:
                with witness.open("a", encoding="utf-8") as output:
                    print(measured, file=output)
            return result

        Controller._ready_to_retire = wait_for_prefix
        Controller._publish = measure
    """, name="measure-retirement-batches")
    mcp = connect(lab, env=env)
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    head = settled(mcp, receipt["task_id"])
    lab.peers.release("kimi", "late-usage")
    resource = retired(lab, mcp, receipt["task_id"])
    assert resource["native_queue_shutdown_dropped"] == 0
    assert db_read(lab, "SELECT count(*) FROM native_event WHERE turn_id=? AND disposition='late_usage_update'",
                   (head["turn_id"],)) == [(3,)]
    sizes = list(map(int, witness.read_text().splitlines()))
    print(f"late_usage_transaction_bytes={sizes}", flush=True)
    assert len(sizes) == 3 and all(size < 512 * 1024 for size in sizes)
    assert mcp.close() == 0
