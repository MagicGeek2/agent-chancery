"""Recover stranded tasks over MCP without replaying a written prompt."""

from contextlib import closing
import json
import os
from pathlib import Path
import sys
from textwrap import dedent
from time import monotonic, sleep

import pytest

from chancery.common import fingerprint
from chancery.native.process import ProcessExit, process_group_has_exited, process_identity
from chancery.state.generation import open_state as State
from chancery.state.policy_file import INITIAL_POLICY, INITIAL_POLICY_WITH_AGY, write_policy
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_result, prompt, ref, refused, released_owner,
    settled,
)
from tests.contract.test_v026_agy_respond import _start as agy_start
from tests.contract.test_v024_codex_callbacks import pending_callback, reply_args
from tests.contract.v024_cases import CLIENTS, connect, paused_startup_recovery
from tests.contract.v024_cases import leave_original_process_unverified as _leave_original_process_unverified
from tests.peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, callback_step, frame, history_steps, initialize_steps, plan_codex_resume, respond_to,
    resume_steps, steer_steps, terminal_turn, turn_steps,
)
from tests.unit.codex_service_cases import (
    SECOND_TURN, child_probe, delivered_answer, final_item, finish_turn, head_when, opening, selected_turn, terminal_frame,
)
from tests.peers.control import startup_steps


def _written_head(mcp, receipt):
    head = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                      lambda body: body["write_status"] == "written" and body.get("turn_id"))
    assert head["operation_id"] == receipt["operation_id"] and head["provider"] == receipt["provider"]
    return head


@pytest.fixture
def observe_original_processes(lab, monkeypatch, request):
    """Substitute only the unavailable boot scope, retaining PID birth, IPC and group checks."""
    from chancery.native import process

    if process_identity(os.getpid()) is not None:
        return
    if sys.platform != "darwin" or process._darwin_process_info(os.getpid()) is None:
        pytest.skip("Native PID birth evidence is unavailable")
    scope = f"offline-test:{lab.directory.name}"
    monkeypatch.setattr(process, "_process_scope", lambda: scope)
    lab.process_scope_probe = f"from chancery.native import process\nprocess._process_scope = lambda: {scope!r}\n"
    # These fixtures launch a known direct child with its own session and
    # no stdio handoff. A restricted Darwin host cannot bind named sockets.
    # Observe that child's actual PID birth and group independently.
    if getattr(request, "param", "direct") == "direct":
        def inspect(identity):
            return process.owned_process_state(identity)
        monkeypatch.setattr(process, "native_writer_state", inspect)
        lab.process_scope_probe += dedent("""
            from chancery.native import process
            process.native_writer_state = process.owned_process_state
            original_groups = process._live_writer_groups
            def direct_groups(identity):
                if (isinstance(identity, dict) and identity.get("scope") == process._process_scope()
                        and "stdio" not in identity and process.owned_process_state(identity) is process.ProcessExit.ALIVE):
                    return {identity["pgid"]: dict(identity, sid=identity["pid"])}
                return original_groups(identity)
            process._live_writer_groups = direct_groups
        """)
    else:
        # No named-socket entitlement. Direct descendants keep their
        # launcher session. Preserve the real PGID, SID and birth checks.
        lab.process_scope_probe += dedent("""
            from chancery.native import process
            from chancery.tasks import modeb_controller

            from pathlib import Path
            from time import monotonic, sleep

            child_file = Path(__file__).parents[1] / "child-pid"
            def descendants(launcher):
                deadline = monotonic() + 2
                while not child_file.exists() and monotonic() < deadline:
                    sleep(.005)
                child = int(child_file.read_text())
                assert process._darwin_process_info(child).ppid == launcher
                return [child]
            process.process_descendants = descendants
            capture = process.snapshot_writer_processes
            def observe(launcher):
                return capture(dict(launcher, stdio={}))
            modeb_controller.snapshot_writer_processes = observe

            previous_state = process.native_writer_state
            def inspect(identity):
                if not identity or identity.get("scope") != process._process_scope():
                    return previous_state(identity)
                if process._live_writer_groups(identity):
                    return process.ProcessExit.ALIVE
                if (process.owned_process_state(identity) is process.ProcessExit.EXITED and
                        all(process.process_exit_state(row) is process.ProcessExit.EXITED
                            for row in identity.get("stdio", {}).get("members", ()))):
                    return process.ProcessExit.EXITED
                return process.ProcessExit.UNKNOWN
            process.native_writer_state = inspect
        """)
    lab.env.update(child_probe(lab, "", name="isolated-process-scope"))
    assert process_identity(os.getpid()) is not None


def _wait_for_original_writer_exit(lab, original):
    [(binding,)] = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (original["turn_id"],))
    identity = json.loads(binding)["writer_process_identity"]
    # The peer writes its exit event before the OS has reaped it.
    from chancery.native import process
    eventually(lambda: process.native_writer_state(identity), lambda status: status is ProcessExit.EXITED, timeout=5)


def _crash_codex(lab, *, settled=False, keep_process_identity=False, fixture_writer=False, steer=False):
    waiting = lab.directory / "terminal-before-owner-release"
    if settled:
        env = child_probe(lab, f"""
            from pathlib import Path
            from threading import Event
            from chancery.tasks.modeb_controller import ModeBController

            retire, poll = ModeBController._record_retirement, ModeBController._poll
            def hold(self, shutdown):
                Path({str(waiting)!r}).touch()
                Event().wait(15)
                return retire(self, shutdown)
            def retire_terminal(self):
                if self.current.operation_id in self._terminal and not self._codex_pending_answer:
                    self.retire_when_idle.set()
                    return
                return poll(self)
            ModeBController._record_retirement = hold
            ModeBController._poll = retire_terminal
        """)
        steps = finish_turn(lab)
    else:
        env, steps = None, []
    if fixture_writer:
        env = child_probe(lab, """
            from chancery.native import process
            from chancery.tasks import modeb_controller

            process.writer_launch_identity = lambda pid, _: {"pid": pid, "scope": "verified-codex-fixture"}
            modeb_controller.snapshot_writer_processes = lambda identity: identity
        """, name="codex-crashed-writer-identity")
    if steer:
        steps.extend(steer_steps("original steer"))
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *steps])
    owner = connect(lab, env=env, codex=True)
    receipt = accepted(owner.dispatch("codex"), "codex")
    if settled:
        head = delivered_answer(owner, receipt)
        eventually(waiting.exists, bool)
    else:
        head = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    if steer:
        receipt = owner.call("steer", task_id=head["task_id"], request_key="already-accepted", instruction="original steer")
        assert receipt["state"] == "accepted"
    assert owner.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")
    if keep_process_identity:
        _wait_for_original_writer_exit(lab, head)
    elif not fixture_writer:
        _leave_original_process_unverified(lab, head)
    return head


def _original_census(lab, original, result="EXITED"):
    [(binding,)] = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (original["turn_id"],))
    identity = json.loads(binding)["writer_process_identity"]
    assert identity["pid"] == lab.peers.events("codex")[0]["pid"]
    return child_probe(lab, f"""
        from chancery.native import process

        def inspect(identity):
            return process.ProcessExit.{result} if identity == {identity!r} else process.ProcessExit.UNKNOWN
        process.native_writer_state = inspect
    """, name=f"codex-original-census-{result.lower()}")


def _repeat_thread_status(steps, status):
    notice = frame("thread-idle" if status["type"] == "idle" else "thread-active")
    notice["params"]["status"] = status
    first_page = steps[1]["respond_to"]
    # The explicit first response witnesses the fault. The two normal responders
    # remain available for later reads with either first-page cursor encoding.
    return [steps[0], {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID}},
                       "capture_id": "history-request"},
            {"send": notice}, {"send": first_page["send"], "reply_to": "history-request"},
            *({**step, "optional_reply": True} for step in steps[1:3]), *steps[3:]]


def _released(lab, task, *, epoch=2):
    eventually(lambda: released_owner(lab, task, epoch), bool, timeout=6)


def _observed_history(lab, task):
    [(binding,)] = db_read(lab, """
        SELECT b.native_scope FROM turn b JOIN operation o ON o.id=b.op JOIN task t ON t.id=o.task
        WHERE t.task_id=? AND o.is_current=1
    """, (task,))
    session = json.loads(binding)[2]
    eventually(lambda: lab.peers.received("codex", connection=2, method="thread/turns/list"),
               lambda replies: any(reply["params"]["threadId"] == session for reply in replies))


def _defer_codex_answer_rechecks(lab, operation_id):
    # Allow only the first history read of this operation in this fixture.
    return child_probe(lab, f"""
        from chancery.tasks import observations

        recover = observations.read_original_history
        seen = False

        def once(service, lease, ref, native, row):
            global seen
            if ref.operation_id == {operation_id!r}:
                if seen:
                    return
                seen = True
            return recover(service, lease, ref, native, row)

        observations.read_original_history = once
    """, name="defer-codex-answer-rechecks")


def test_crash_interrupted_codex_history_settles_and_allows_followup(lab):
    caller = connect(lab, codex=True)
    original = _crash_codex(lab)
    task = original["task_id"]
    interrupted = terminal_turn(status="interrupted")
    steps = history_steps(lab.workspace, turns=[[interrupted]], items={TURN_ID: [[]]})
    lab.peers.plan("codex", [*initialize_steps(), *_repeat_thread_status(steps, {"type": "idle"})], connection=2)
    recovering = connect(lab, codex=True)
    _observed_history(lab, task)
    head = eventually(lambda: recovering.call("status", task_id=task),
                      lambda body: body["prompt_terminal"], timeout=4)
    assert ref(head) == ref(original)
    assert (head["state"], head["terminal_kind"], head["stop_reason"]) == ("cancelled", "cancelled", "interrupted")
    assert head["business_outcome"] == "unknown"
    assert head["terminal_basis"]["event"] == "thread/turns/list"
    [evidence] = db_read(lab, """
        SELECT b.terminal_basis,c.proof FROM turn b JOIN operation o ON o.id=b.op JOIN capacity c ON c.op=o.id
        WHERE o.operation_id=?
    """, (original["operation_id"],))
    assert json.loads(evidence[0]) == head["terminal_basis"]
    assert json.loads(evidence[1]) == {"v": 1, "turn_id": original["turn_id"], "kind": "cancelled"}

    _released(lab, task)
    history = history_steps(lab.workspace, turns=[[terminal_turn(SECOND_TURN), interrupted]],
                            items={TURN_ID: [[]], SECOND_TURN: [[final_item(FINAL_TEXT, SECOND_TURN)]]})
    plan_codex_resume(lab, [*(step | {"optional_reply": True} for step in history),
                           *turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, turn_id=SECOND_TURN)], connection=3)
    new = accepted(caller.call("followup", task_id=task, request_key="after-crash", instruction="new input"), "codex")
    assert new["operation_id"] != original["operation_id"]
    delivered_answer(caller, new, native_turn=SECOND_TURN)
    assert [len(lab.peers.received("codex", connection=i, method="turn/start")) for i in (1, 2, 3)] == [1, 0, 1]


def test_crash_active_codex_can_be_cancelled_on_the_original_turn(lab):
    rival = connect(lab, codex=True)
    original = _crash_codex(lab, fixture_writer=True)
    task = original["task_id"]
    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    history = history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[]]})
    status = {"type": "active", "activeFlags": []}
    history[0]["respond_to"]["send"]["result"]["thread"]["status"] = status
    lab.peers.plan("codex", [*initialize_steps(), *history], connection=2)
    lab.peers.plan("codex", [
        *initialize_steps(), *history, *resume_steps(lab.workspace, active=True),
        {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
         "capture_id": "old-turn-interrupt"},
        {"send": {"result": {}}, "reply_to": "old-turn-interrupt"},
        terminal_frame(terminal_turn(status="interrupted", completed_at=False)),
    ], connection=3)
    with paused_startup_recovery(lab, after_scan=True) as (paused_env, paused):
        census = _original_census(lab, original)
        env = child_probe(lab, "\n".join(
            (Path(part["PYTHONPATH"]) / "sitecustomize.py").read_text() for part in (census, paused_env)
        ), name="codex-verified-startup-recovery")
        recovering = connect(lab, codex=True, env=env)
        paused()
        blocked = rival.call("cancel", task_id=task)
        refused(blocked, "recovery_unavailable")
        assert blocked["reason"] == "recovery_in_progress" and blocked["recovery"]["owner_id"]
    _observed_history(lab, task)
    _released(lab, task)
    assert not lab.peers.received("codex", connection=2, method="thread/resume")
    assert not lab.peers.received("codex", connection=2, method="turn/interrupt")
    cancel = recovering.call("cancel", task_id=task)
    assert cancel.get("action_id"), cancel
    assert ref(cancel) == ref(original)
    done = head_when(recovering, original, lambda head: head["prompt_terminal"])
    assert (done["stop_reason"], done["business_outcome"]) == ("interrupted", "unknown")
    assert done["cancel_requested"] and done["native_stop_confirmed"]
    assert len(lab.peers.received("codex", connection=3, method="turn/interrupt")) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    assert not lab.peers.received("codex", connection=3, method="turn/start")
    replay = recovering.call("cancel", task_id=task)
    assert replay["action_id"] == cancel["action_id"] and replay["replayed"]
    _released(lab, task, epoch=3)


@pytest.mark.parametrize("terminal_source", ["notification", "history"])
def test_crash_active_codex_observes_a_natural_end_and_releases(lab, terminal_source):
    rival = connect(lab, codex=True)
    original = _crash_codex(lab)
    task = original["task_id"]
    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    history = history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[final_item(FINAL_TEXT)]]})
    history[0]["respond_to"]["send"]["result"]["thread"]["status"] = {"type": "active", "activeFlags": []}
    # The original native recording sent thread-idle immediately before turn-completed.
    steps = [*initialize_steps(), *history, {"gate": "report-idle"}, {"send": frame("thread-idle")},
             {"gate": "natural-end"}]
    if terminal_source == "notification":
        steps.append(terminal_frame(terminal_turn()))
    else:
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(
            lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(FINAL_TEXT)]]},
        )], connection=3)
    lab.peers.plan("codex", steps, connection=2)
    recovering = connect(lab, codex=True)
    try:
        _observed_history(lab, task)
        head = eventually(lambda: recovering.call("status", task_id=task),
                          lambda view: view.get("progress", {}).get("stage", {}).get("recovered_active_history"))
        assert ref(head) == ref(original) and not head["prompt_terminal"]
        blocked = rival.call("followup", task_id=task, request_key="while-running", instruction="not yet")
        refused(blocked, "recovery_unavailable")
        assert blocked["reason"] == "recovery_in_progress" and blocked["recovery"]["owner_id"]
        lab.peers.release("codex", "report-idle", connection=2)
        lab.peers.wait_gate("codex", "natural-end", connection=2)
        assert not recovering.call("status", task_id=task)["prompt_terminal"]
        assert not released_owner(lab, task, 2)
    finally:
        lab.peers.release("codex", "report-idle", connection=2)
        lab.peers.release("codex", "natural-end", connection=2)
    if terminal_source == "history":
        _released(lab, task)
        recovering = connect(lab, codex=True)
    assert ref(delivered_answer(recovering, original)) == ref(original)
    _released(lab, task, epoch=3 if terminal_source == "history" else 2)
    for connection in range(2, 4 if terminal_source == "history" else 3):
        assert lab.peers.received("codex", connection=connection, method="thread/turns/list")
        assert not lab.peers.received("codex", connection=connection, method="turn/start")


@pytest.mark.parametrize("census", ["EXITED", "UNKNOWN"])
def test_crash_cancel_verifies_an_unloaded_thread_on_a_native_writer(lab, census):
    original = _crash_codex(lab, fixture_writer=True)
    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[live]], other_process=True,
    )], connection=2)
    history = history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[]]}, other_process=True)
    if census == "EXITED":
        lab.peers.plan("codex", [
            *initialize_steps(), *history, *resume_steps(lab.workspace, active=True),
            {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
             "capture_id": "rebound-interrupt"},
            {"send": {"result": {}}, "reply_to": "rebound-interrupt"},
            terminal_frame(terminal_turn(status="interrupted", completed_at=False)),
        ], connection=3)
    mcp = connect(lab, codex=True, env=_original_census(lab, original, census))
    _released(lab, original["task_id"])
    cancel = mcp.call("cancel", task_id=original["task_id"])
    if census == "UNKNOWN":
        refused(cancel, "owner_unavailable")
        head = mcp.call("status", task_id=original["task_id"])
        assert ref(head) == ref(original) and not head["prompt_terminal"]
        assert not lab.peers.events("codex", connection=3)
        return
    assert cancel.get("action_id") and ref(cancel) == ref(original), cancel
    done = head_when(mcp, original, lambda head: head["prompt_terminal"])
    assert done["native_stop_confirmed"] and done["stop_reason"] == "interrupted"
    assert not lab.peers.received("codex", connection=2, method="thread/resume")
    assert len(lab.peers.received("codex", connection=3, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=3, method="turn/interrupt")) == 1
    assert not lab.peers.received("codex", connection=3, method="turn/start")
    _released(lab, original["task_id"], epoch=3)


def _with_codex_thread_extension(steps, extension):
    if extension:
        for step in steps:
            reply = step.get("send") or step.get("respond_to", {}).get("send", {})
            if thread := reply.get("result", {}).get("thread"):
                thread["fixtureOptionalField"] = {"fixtureNested": True}
    return steps


@pytest.mark.parametrize("extension", [False, True], ids=["known-fields", "extra-field"])
@pytest.mark.parametrize("process_known", [True, False], ids=["verified-exit", "unverified-process"])
def test_unloaded_codex_history_reconciles_original_slot(lab, extension, process_known):
    publish_fixture_policy(lab.root, INITIAL_POLICY + b"\n[delegation]\nmax_active=1\n")
    original = _crash_codex(lab, fixture_writer=True)
    task, op = original["task_id"], original["operation_id"]
    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    unloaded = _with_codex_thread_extension(history_steps(lab.workspace, turns=[[live]], other_process=True), extension)
    lab.peers.plan("codex", [*initialize_steps(), *unloaded], connection=2)
    env = _original_census(lab, original, "EXITED" if process_known else "UNKNOWN")
    reader = connect(lab, codex=True, env=env)
    _observed_history(lab, task)
    _released(lab, task)
    [head] = reader.call("tasks", provider="codex")["tasks"]
    assert ref(head) == ref(original) and not head.get("recovery")
    assert not head["prompt_terminal"]
    assert not lab.peers.received("codex", connection=2, method="thread/resume")
    # An active native turn outranks disappearance of an unloaded launcher.
    denied = reader.dispatch("codex", key="must-not-open")
    refused(denied, "capacity_reached")
    assert denied["read"]["arguments"]["tasks"] == [{"task_id": task, "operation_id": op}]
    if not process_known:
        refused(reader.call("cancel", task_id=task), "owner_unavailable")
        assert not lab.peers.events("codex", connection=3)
        lab.peers.plan("codex", [*initialize_steps(), *unloaded], connection=3)
        blocked = reader.call("followup", task_id=task, request_key="not-before-stop", instruction="not yet")
        refused(blocked, "operation_unsettled")
        _released(lab, task, epoch=3)
        assert not lab.peers.received("codex", connection=3, method="turn/interrupt")
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(
            lab.workspace, turns=[[terminal_turn(status="interrupted")]], items={TURN_ID: [[]]})], connection=4)
        reader = connect(lab, codex=True, env=env)
        writer_connection = 5
    else:
        writer = _with_codex_thread_extension(resume_steps(lab.workspace, active=True), extension)
        history = history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[]]}, other_process=True)
        lab.peers.plan("codex", [
            *initialize_steps(), *history, *writer,
            {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
             "capture_id": "verify-and-stop-original"},
            {"send": {"result": {}}, "reply_to": "verify-and-stop-original"},
            terminal_frame(terminal_turn(status="interrupted", completed_at=False)),
        ], connection=3)
        cancel = reader.call("cancel", task_id=task)
        assert cancel.get("action_id") and ref(cancel) == ref(original), cancel
        assert len(lab.peers.received("codex", connection=3, method="turn/interrupt")) == 1
        writer_connection = 4
    head = head_when(reader, original, lambda body: body["prompt_terminal"])
    assert head["stop_reason"] == "interrupted"
    assert db_read(lab, """
        SELECT c.state,c.basis,b.turn_id FROM capacity c JOIN operation o ON o.id=c.op
        JOIN turn b ON b.op=c.op WHERE o.operation_id=?
    """, (op,)) == [("released", "native_terminal", original["turn_id"])]
    _released(lab, task, epoch=writer_connection - 1)
    resumed = _with_codex_thread_extension(resume_steps(lab.workspace), extension)
    lab.peers.plan("codex", [
        *initialize_steps(), *resumed,
        *turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, turn_id=SECOND_TURN),
    ], connection=writer_connection)
    new = accepted(reader.call("followup", task_id=task, request_key="after-original-stop", instruction="new"), "codex")
    assert new["operation_id"] != op
    delivered_answer(reader, new, native_turn=SECOND_TURN)
    assert [len(lab.peers.received("codex", connection=i, method="turn/start"))
            for i in range(1, writer_connection + 1)] == [1, *([0] * (writer_connection - 2)), 1]
    assert sum(len(lab.peers.received("codex", connection=i, method="turn/interrupt"))
               for i in range(1, writer_connection + 1)) == int(process_known)


@pytest.mark.parametrize("trigger", ["startup", "orphan"])
def test_idle_codex_takeover_relinquishes_the_task_lock(lab, trigger):
    if trigger == "startup":
        original = _crash_codex(lab, settled=True)
        recovering = connect(lab, codex=True)
        _released(lab, original["task_id"], epoch=1)
        assert ref(delivered_answer(recovering, original)) == ref(original)
        assert not lab.peers.events("codex", connection=2)
    else:
        original = _crash_codex(lab)
        text = "original reply recovered by reading"
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(
            lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]},
        )], connection=2)
        recovering = connect(lab, codex=True)
        assert ref(delivered_answer(recovering, original, text)) == ref(original)
        _released(lab, original["task_id"])
        assert not lab.peers.received("codex", connection=2, method="turn/start")
    assert recovering.process.poll() is None
    assert not details(recovering, original["task_id"], "resource")["attached"]


def test_handshake_finishes_before_startup_takeover(lab):
    rival = connect(lab, codex=True)
    original = _crash_codex(lab)
    text = "Recovered original reply"
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]},
    )], connection=2)
    with paused_startup_recovery(lab, after_scan=True) as (env, paused):
        mcp = connect(lab, codex=True, env=env, ready=False)
        assert "result" in mcp.request("initialize", CLIENTS["claude"], timeout=5)
        assert not lab.peers.events("codex", connection=2)
        mcp.notify("notifications/initialized")
        paused()
        for client in (mcp, rival):
            task = {"task_id": original["task_id"]}
            [listed] = client.call("tasks", timeout=3)["tasks"]
            assert ref(listed) == ref(original)
            head = client.call("status", **task, timeout=3)
            assert ref(head) == ref(original) and head["recovery"]["state"] == "in_progress"
            followup = client.call("followup", **task, request_key="while-recovering", instruction="new", timeout=3)
            refused(followup, "recovery_unavailable")
            assert followup["reason"] == "recovery_in_progress"
        assert not lab.peers.events("codex", connection=2)
    assert ref(delivered_answer(mcp, original, text)) == ref(original)
    _released(lab, original["task_id"])


def test_original_controls_report_pending_recovery_before_native_observation(lab):
    callback = callback_step("command-original", workspace=lab.workspace)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), callback])
    owner = connect(lab, codex=True)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original, request = pending_callback(owner, receipt, callback["send"]["method"])
    reply = reply_args(request, receipt, "command", frame("command-accept")["result"])
    assert owner.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[terminal_turn(status="interrupted")]], items={TURN_ID: [[]]},
    )], connection=2)
    with paused_startup_recovery(lab, after_scan=True) as (env, paused):
        recovering = connect(lab, env=env, codex=True)
        paused()
        task = {"task_id": original["task_id"]}
        responses = [recovering.call("cancel", **task),
                     recovering.call("steer", **task, request_key="while-recovering", instruction="another request"),
                     recovering.call("respond", **reply)]
        assert [response.get("reason") for response in responses] == ["recovery_in_progress"] * 3, responses
        for response in responses:
            refused(response, "recovery_unavailable")
        read = recovering.call("result", **task, request_id=request["request_id"])
        assert read["recovery"]["state"] == "in_progress" and ref(read) == ref(original)
        assert not lab.peers.events("codex", connection=2)
    assert head_when(recovering, original, lambda head: head["prompt_terminal"])["stop_reason"] == "interrupted"
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    assert not lab.peers.received("codex", connection=2, method="turn/steer")


def test_busy_startup_takeover_is_retried_without_closing_mcp(lab):
    from tests.contract.test_v026_admission_contention import locked_writer

    original = _crash_codex(lab)
    busy = lab.directory / "startup-recovery-writer-busy"
    env = child_probe(lab, f"""
        from contextlib import contextmanager
        from pathlib import Path
        import sqlite3
        from chancery.hosts import write_busy
        from chancery.state.modeb_store import ModeBState

        write = ModeBState.write
        @contextmanager
        def witness(self, **options):
            try:
                with write(self, **options) as tx:
                    yield tx
            except sqlite3.OperationalError as exc:
                if getattr(options.get("task"), "operation_id", None) == {original["operation_id"]!r} and write_busy(exc):
                    Path({str(busy)!r}).touch()
                raise
        ModeBState.write = witness
    """, name="startup-sqlite-busy")
    text = "Recovered after writer contention"
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]},
    )], connection=2)
    mcp = connect(lab, codex=True, env=env, ready=False)
    assert "result" in mcp.request("initialize", CLIENTS["claude"])
    with locked_writer(lab):
        mcp.notify("notifications/initialized")
        eventually(busy.exists, bool)
        assert mcp.request("ping", timeout=2)["result"] == {}
        head = mcp.call("status", task_id=original["task_id"], timeout=2)
        assert ref(head) == ref(original) and not head["prompt_terminal"]
        assert not lab.peers.events("codex", connection=2)
    assert ref(delivered_answer(mcp, original, text)) == ref(original)
    _released(lab, original["task_id"])
    assert mcp.request("ping")["result"] == {}


def test_startup_recovers_again_after_unreadable_native_history(lab):
    original = _crash_codex(lab)
    task = original["task_id"]
    error = {"send": {"error": {"code": -32603, "message": "offline temporary native read failure"}},
             "reply_to": "read-original"}
    lab.peers.plan("codex", [*initialize_steps(),
        {"recv": {"method": "thread/read", "params": {"threadId": THREAD_ID}}, "capture_id": "read-original"}, error,
    ], connection=2)
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(FINAL_TEXT)]]},
    )], connection=3)
    mcp = connect(lab, codex=True)
    # Only inspect the peer, so no status or result call can schedule this retry.
    lab.peers.wait_for("codex", lambda event: event["event"] == "recv" and
                      event["message"].get("method") == "thread/turns/list", connection=3, timeout=6)
    assert ref(delivered_answer(mcp, original)) == ref(original)
    _released(lab, task, epoch=3)
    head = mcp.call("status", task_id=task)
    evidence = head["progress"]["stage"]["native_history"]
    assert (evidence["code"], evidence["method"], evidence["native_rpc_code"]) == (
        "native_rpc_error", "thread/read", -32603,
    )
    assert evidence["owner_epoch"] == 2 and len(evidence["sha256"]) == 64
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    assert not lab.peers.received("codex", connection=3, method="turn/start")


@pytest.mark.parametrize(("method", "code", "message"), [
    ("thread/turns/list", -32600, "invalid paginated history lineage for original thread: missing source rollout"),
    ("thread/read", -32602, "Original thread id is unavailable"),
    ("thread/turns/list", -32601, "Method not found"),
    ("thread/turns/list", -32603, "Internal error"),
    ("thread/read", -32001, "Offline provider-specific result"),
], ids=["lineage-with-accepted-steer", "invalid-params", "missing-method", "temporary-exhausted", "unclassified"])
def test_recovery_classifies_original_codex_native_failure(lab, method, code, message):
    original = _crash_codex(lab, steer=code == -32600)
    task = original["task_id"]
    for attempt in range(2, 6):
        prior = history_steps(lab.workspace) if method == "thread/turns/list" else []
        lab.peers.plan("codex", [*initialize_steps(), *prior,
            {"recv": {"method": method, "params": {"threadId": THREAD_ID}}, "capture_id": "recover-original"},
            {"send": {"error": {"code": code, "message": message}}, "reply_to": "recover-original"},
        ], connection=attempt)

    mcp = connect(lab, codex=True)
    temporary = code == -32603
    unclassified = code == -32001
    reason = ("native_session_recovery_retry_exhausted" if temporary else
              "native_session_recovery_unverified" if unclassified else "native_session_recovery_unavailable")
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda body: body.get("diagnostic", {}).get("code") == reason and not body.get("recovery"), timeout=16)
    assert ref(head) == ref(original) and head["write_status"] == "written"
    assert head["state"] == "unknown" and not head["prompt_terminal"]
    assert head["diagnostic"]["native_rpc_code"] == code
    source = head["diagnostic"]["native_record_ref"]
    assert source["seq"] > 0 and len(source["sha256"]) == 64 and source["method"] == method
    assert head["business_outcome"] == "unknown"
    page = mcp.call("result", task_id=task, section="diagnostics")
    assert ref(page) == ref(original) and json.loads(page["text"])["diagnostic"] == head["diagnostic"]
    epoch = 4 if temporary else 2
    _released(lab, task, epoch=epoch)
    assert mcp.close() == 0
    # Reopen with observation disabled. Original recovery diagnostics are
    # readable without making a second native request.
    reopened = connect(lab, codex=True, env=child_probe(lab, """
        from chancery.tasks.modeb import ModeBTaskService

        ModeBTaskService._observe_history = lambda self, item, **options: None
    """, name="read-saved-diagnostic"))
    assert reopened.call("status", task_id=task)["diagnostic"]["code"] == reason
    assert reopened.call("result", task_id=task)["state"] == head["state"]
    if code == -32600:
        replay = reopened.call("steer", task_id=task, request_key="already-accepted", instruction="original steer")
        assert replay["replayed"] and replay["state"] == "accepted"
    assert reopened.close() == 0
    assert source["owner_epoch"] == epoch
    assert [len(lab.peers.received("codex", connection=c, method=method)) for c in range(2, 6)] == (
        [1, 1, 1, 0] if temporary else [1, 0, 0, 0])
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    for connection in range(2, 6):
        assert not lab.peers.received("codex", connection=connection, method="turn/start")


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_idle_acp_takeover_releases_without_native_reopen(lab, enable_agy, provider):
    from tests.contract.test_v026_terminal_controls import retirement_probe

    waiting, release = (lab.directory / name for name in ("acp-owner-before-retirement", "allow-acp-retirement"))
    env = retirement_probe(lab, provider, waiting, release)
    session = f"offline-idle-{provider}"
    lab.peers.plan(provider, [
        *_acp_start(lab, provider, session), prompt(session, "original", "offline prompt"),
        chunk(provider, session, "original answer"), native_result("original", stopReason="end_turn"),
    ])
    owner = connect(lab, env=env)
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(owner.dispatch(provider, **selectors), provider)
    assert settled(owner, receipt["task_id"])["operation_id"] == receipt["operation_id"]
    eventually(waiting.exists, bool)
    assert owner.kill() < 0
    lab.peers.wait_for(provider, lambda event: event["event"] == "exit")
    mcp = connect(lab)
    task = receipt["task_id"]
    _released(lab, task, epoch=1)
    assert mcp.call("status", task_id=task)["prompt_terminal"]
    assert not lab.peers.events(provider, connection=2)


def _acp_start(lab, provider, session, *, resume=False, configure=True):
    if provider != "agy":
        return startup_steps(provider, lab.workspace, session_id=session, resume=resume, negotiate=configure)
    steps = agy_start(lab, session)
    if resume:
        steps[2]["recv"]["method"] = "session/resume"
        steps[2]["recv"]["params"]["sessionId"] = session
    return steps if configure else steps[:4]


@pytest.mark.parametrize("provider", ["codex", "kimi", "dsh"])
@pytest.mark.usefixtures("observe_original_processes")
def test_refused_native_recovery_releases_the_task_lock_online(lab, provider):
    publish_fixture_policy(lab.root, INITIAL_POLICY + b"\n[delegation]\nmax_active=1\n")
    codex = provider == "codex"
    rival = connect(lab, codex=codex)
    if codex:
        original = _crash_codex(lab, keep_process_identity=True)
        refusal = {"error": {"code": -32600, "message": "missing source rollout"}}
        history = [*initialize_steps(), *history_steps(lab.workspace, other_process=True)]
        turns = respond_to("thread/turns/list", {"threadId": THREAD_ID}, refusal)
        lab.peers.plan(provider, [*history, turns], connection=2)
    else:
        session = f"offline-refused-{provider}"
        lab.peers.plan(provider, [*_acp_start(lab, provider, session), prompt(session, "original")])
        owner = connect(lab)
        original = _written_head(owner, accepted(owner.dispatch(provider), provider))
        assert owner.kill() < 0
        lab.peers.wait_for(provider, lambda row: row["event"] == "exit")
        _wait_for_original_writer_exit(lab, original)

    task, op = original["task_id"], original["operation_id"]
    recovering = connect(lab, codex=codex)
    # An already-running reader may observe the exit before the next
    # startup claims a new epoch. Check the actual lease, not a counter.
    head = eventually(lambda: recovering.call("status", task_id=task), lambda value: value["prompt_terminal"])
    _released(lab, task, epoch=1)
    assert ref(head) == ref(original) and head["terminal_basis"]["reason"] == "original_native_process_exited"
    assert head["business_outcome"] == "unknown" and head["prompt_terminal"]
    assert db_read(lab, """
        SELECT c.state,c.basis FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?
    """, (op,)) == [("released", "native_terminal")]
    [waited] = recovering.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    diagnostics = details(recovering, task, "diagnostics", turn_id=original["turn_id"])
    for reply in (waited, rival.call("status", task_id=task)):
        assert ref(reply) == ref(original) and reply["terminal_basis"] == diagnostics["terminal_basis"]
    refused(rival.call("cancel", task_id=task), "task_not_active")
    if codex:
        assert diagnostics["progress"]["stage"]["native_history"]["native_rpc_code"] == -32600
        close = rival.call("close", task_id=task)
        assert ref(close) == ref(original) and close["task_closed"] and close["native_close"] == "unconfirmed"
    else:
        # ACP attaches only on an explicit new input. Refusal must leave no
        # pending lease, no attempted prompt and no lost original terminal.
        resume = _acp_start(lab, provider, session, resume=True, configure=False)
        message = "Unknown sessionId" if provider == "kimi" else "session is not resumable"
        resume[-1]["send"] = {"error": {"code": -32602, "message": message}}
        lab.peers.plan(provider, resume, connection=2)
        blocked = rival.call("followup", task_id=task, request_key="after-refusal", instruction="new input")
        if "code" not in blocked:
            blocked = eventually(lambda: rival.call("status", task_id=task),
                                 lambda view: view.get("acceptance") == "prompt_not_sent")
        assert blocked.get("write_status") in (None, "not_written")
        assert ref(rival.call("result", task_id=task, turn_id=original["turn_id"])) == ref(original)
    with closing(State(lab.root)) as state:
        def lock_available():
            lease = state.leases.try_acquire("task", task, owner_id="probe")
            if lease is None:
                return False
            with lease:
                lease.verify()
            return True
        eventually(lock_available, bool, timeout=4)
    assert recovering.process.poll() is None and rival.process.poll() is None
    method = "turn/start" if codex else "session/prompt"
    assert len(lab.peers.received(provider, method=method)) == 1
    assert not lab.peers.received(provider, connection=2, method=method)


@pytest.mark.parametrize(("provider", "loaded", "prior_attempt"), [
    ("kimi", True, False), ("dsh", True, False), ("agy", True, False),
    ("kimi", False, False), ("dsh", False, False), ("agy", False, False),
    ("kimi", True, True),
], ids=["kimi-load", "dsh-load", "agy-load", "kimi-refused", "dsh-refused", "agy-refused", "prior-attempt-released"])
@pytest.mark.usefixtures("observe_original_processes")
def test_crash_acp_settles_locally_with_original_session_evidence(lab, enable_agy, provider, loaded, prior_attempt):
    session = f"offline-crash-{provider}"
    instruction = "original instruction"
    lab.peers.plan(provider, [
        *_acp_start(lab, provider, session), prompt(session, "original", instruction),
    ])
    owner = connect(lab)
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(owner.dispatch(provider, instruction=instruction, **selectors), provider)
    task = receipt["task_id"]
    lab.peers.wait_for(provider, lambda event: event["event"] == "recv" and event["message"].get("method") == "session/prompt")
    original = eventually(lambda: owner.call("status", task_id=task),
                          lambda head: head.get("turn_id") and head["write_status"] == "written")
    assert owner.kill() < 0
    lab.peers.wait_for(provider, lambda event: event["event"] == "exit")
    _wait_for_original_writer_exit(lab, original)
    if prior_attempt:
        binding = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (original["turn_id"],))[0][0]
        _leave_original_process_unverified(lab, original)
        earlier = connect(lab)
        _released(lab, task)
        assert not earlier.call("status", task_id=task)["prompt_terminal"]
        assert earlier.close() == 0
        with closing(State(lab.root)) as state, state.write() as tx:
            tx._db.execute("UPDATE turn SET binding=? WHERE turn_id=?", (binding, original["turn_id"]))

    mcp = connect(lab)
    _released(lab, task, epoch=2)
    recovered = eventually(lambda: mcp.call("status", task_id=task), lambda head: head["prompt_terminal"])
    assert ref(recovered) == ref(original) and recovered["write_status"] == "written"
    assert recovered["terminal_kind"] == "interrupted" and recovered["business_outcome"] == "unknown"
    assert recovered["terminal_basis"]["reason"] == "original_native_process_exited"
    assert not lab.peers.events(provider, connection=2)
    resume = _acp_start(lab, provider, session, resume=True, configure=loaded)
    if not loaded:
        resume[-1]["send"] = {"error": {"code": -32602, "message": "Original native session is unavailable"}}
    else:
        resume.extend([prompt(session, "new", "new input"), chunk(provider, session, "new answer"),
                       native_result("new", stopReason="end_turn")])
    lab.peers.plan(provider, resume, connection=2)
    another = connect(lab)
    next_turn = another.call("followup", task_id=task, request_key="new-after-crash", instruction="new input")
    if loaded:
        accepted(next_turn, provider)
        assert settled(another, task)["operation_id"] == next_turn["operation_id"] != original["operation_id"]
    else:
        if "code" not in next_turn:
            next_turn = eventually(lambda: another.call("status", task_id=task),
                                   lambda view: view.get("acceptance") == "prompt_not_sent")
        assert next_turn.get("write_status") in (None, "not_written")
        previous = details(another, task, "diagnostics", turn_id=original["turn_id"])
        assert previous["terminal_basis"] == recovered["terminal_basis"]
    method = "session/load" if provider == "kimi" else "session/resume"
    [load] = lab.peers.received(provider, connection=2, method=method)
    assert load["params"]["sessionId"] == session
    assert len(lab.peers.received(provider, connection=2, method="session/prompt")) == int(loaded)
    assert len(lab.peers.received(provider, connection=1, method="session/prompt")) == 1


@pytest.mark.parametrize(("provider", "resumable"), [
    ("codex", False), ("kimi", True), ("dsh", False), ("dsh", True), ("agy", True),
], ids=["codex-refused", "kimi-load", "dsh-refused", "dsh-load", "agy-load"])
@pytest.mark.parametrize("process_known", [True, False], ids=["verified-process", "legacy-without-identity"])
@pytest.mark.usefixtures("observe_original_processes")
def test_process_exit_and_capacity_share_the_original_binding(lab, enable_agy, provider, resumable, process_known):
    publish_fixture_policy(lab.root, INITIAL_POLICY_WITH_AGY + b"\n[delegation]\nmax_active=1\n")
    method = "turn/start" if provider == "codex" else "session/prompt"
    session = f"offline-capacity-{provider}"
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    if provider == "codex":
        original = _crash_codex(lab, keep_process_identity=process_known)
        refused_history = respond_to("thread/turns/list", {"threadId": THREAD_ID},
                                     {"error": {"code": -32600, "message": "Original history unavailable"}})
        lab.peers.plan("codex", [*initialize_steps(), history_steps(lab.workspace)[0], refused_history], connection=2)
    else:
        lab.peers.plan(provider, [*_acp_start(lab, provider, session), prompt(session, "old")])
        owner = connect(lab)
        receipt = accepted(owner.dispatch(provider, **selectors), provider)
        lab.peers.wait_for(provider, lambda row: row["event"] == "recv" and row["message"].get("method") == method)
        original = _written_head(owner, receipt)
        assert owner.kill() < 0
        lab.peers.wait_for(provider, lambda row: row["event"] == "exit")
        if process_known:
            _wait_for_original_writer_exit(lab, original)
        else:
            _leave_original_process_unverified(lab, original)

    task, operation = original["task_id"], original["operation_id"]
    mcp = connect(lab, codex=provider == "codex")
    _released(lab, task)
    head = mcp.call("status", task_id=task)
    assert ref(head) == ref(original) and head["write_status"] == "written"
    assert head["prompt_terminal"] is process_known
    assert "writer_process_identity" not in details(mcp, task, "resource", limit=16000)
    [(capacity, release, encoded)] = db_read(lab, """
        SELECT c.state,c.basis,c.proof FROM capacity c JOIN operation o ON o.id=c.op
        WHERE o.operation_id=?
    """, (operation,))
    if process_known:
        assert (capacity, release, head["stop_reason"]) == ("released", "native_terminal", "interrupted")
        assert json.loads(encoded) == {"v": 1, "turn_id": original["turn_id"], "kind": "interrupted"}
        assert head["terminal_basis"]["reason"] == "original_native_process_exited"
        assert head["business_outcome"] == "unknown"
        [(binding,)] = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (original["turn_id"],))
        assert json.loads(binding)["writer_process_identity"]["birth"]
        connection = 3 if provider == "codex" else 2
        if provider == "codex":
            new_thread = "20000000-0000-7000-8000-000000000001"
            lab.peers.plan(provider, [
                *opening(lab, thread_id=new_thread), *turn_steps(thread_id=new_thread, turn_id=SECOND_TURN),
                *finish_turn(lab, thread_id=new_thread, turn_id=SECOND_TURN),
            ], connection=connection)
            new = accepted(mcp.dispatch(provider, key="new-slot"), provider)
            assert delivered_answer(mcp, new, native_turn=SECOND_TURN)["operation_id"] == new["operation_id"]
        elif resumable:
            lab.peers.plan(provider, [
                *_acp_start(lab, provider, session, resume=True), prompt(session, "next", "after the restart"),
                native_result("next", stopReason="end_turn"),
            ], connection=connection)
            new = accepted(mcp.call("followup", task_id=task, request_key="new-slot",
                                    instruction="after the restart"), provider)
            assert settled(mcp, task)["operation_id"] == new["operation_id"] != operation
        else:
            another = f"new-{provider}"
            lab.peers.plan(provider, [*_acp_start(lab, provider, another),
                                     prompt(another, "next"), native_result("next", stopReason="end_turn")],
                           connection=connection)
            new = accepted(mcp.dispatch(provider, key="new-slot"), provider)
            assert settled(mcp, new["task_id"])["operation_id"] == new["operation_id"]
        assert len(lab.peers.received(provider, connection=connection, method=method)) == 1
    else:
        assert (capacity, release, encoded) == ("held", None, None)
        denied = mcp.dispatch(provider, key="new-slot", **selectors)
        refused(denied, "capacity_reached")
        [occupant] = denied["occupants"]
        assert occupant["task_id"] == task
        assert denied["read"]["arguments"]["tasks"] == [{"task_id": task, "operation_id": operation}]
        assert not lab.peers.received(provider, connection=2, method=method)
    assert len(lab.peers.received(provider, connection=1, method=method)) == 1


@pytest.mark.parametrize(("provider", "late_exit_receipt", "contention", "hold_seconds"), [
    *(pytest.param(provider, False, None, None, id=provider) for provider in ("codex", "kimi", "dsh", "agy")),
    pytest.param("kimi", True, None, None, id="kimi-late-exit-receipt"),
    pytest.param("codex", False, "admission", 5.6, id="codex-busy-admission", marks=pytest.mark.full_only),
    *(pytest.param(provider, False, "admission", 1.2, id=f"{provider}-busy-admission")
      for provider in ("kimi", "dsh", "agy")),
    pytest.param("kimi", False, "receipt", 1.2, id="kimi-busy-after-signal"),
])
@pytest.mark.usefixtures("observe_original_processes")
def test_cancel_stops_only_the_verified_original_process_group(
    lab, enable_agy, provider, late_exit_receipt, contention, hold_seconds,
):
    gate = "keep-original-process"
    peer = lab.directory / f"hold-{provider}"
    peer.write_text(f"""#!/usr/bin/env python3
import sys
from time import monotonic, sleep
sys.path.insert(0, {str(Path(__file__).resolve().parents[1] / 'peers')!r})
from peer import Peer, main

if {provider!r} == "agy" and sys.argv[1:] == ["models"]:
    print("gemini-4-neon-low\tGemini 4 Neon (Low)")
    raise SystemExit(0)

wait = Peer.wait_gate
def keep(self, gate):
    if gate == {gate!r}:
        self.record("gate_waiting", gate=gate)
        deadline = monotonic() + {25 if contention else 12}
        marker = self.gates / gate
        while not marker.exists() and monotonic() < deadline:
            sleep(.02)
    return wait(self, gate)
Peer.wait_gate = keep
raise SystemExit(main({provider!r}))
""")
    peer.chmod(0o700)
    native = [*opening(lab), *turn_steps()] if provider == "codex" else [
        *_acp_start(lab, provider, f"offline-live-{provider}"), prompt(f"offline-live-{provider}", "old"),
    ]
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    method = "turn/start" if provider == "codex" else "session/prompt"
    lab.peers.plan(provider, [*native, {"gate": gate}])
    if provider == "codex":
        lab.peers.plan(provider, [
            *initialize_steps(), *history_steps(
                lab.workspace, other_process=True, turns=[[terminal_turn(status="inProgress", completed_at=False)]],
            ),
        ], connection=2)
    owner = connect(lab, f"--{provider}-binary", peer)
    owner_identity = process_identity(owner.process.pid)
    assert owner_identity is not None
    receipt = accepted(owner.dispatch(provider, **selectors), provider)
    task, op = receipt["task_id"], receipt["operation_id"]
    lab.peers.wait_gate(provider, gate)
    original = (head_when(owner, receipt, lambda head: head["native_start_evidence"]
                             and head["write_status"] == "written")
                if provider == "codex" else _written_head(owner, receipt))
    [(saved,)] = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (original["turn_id"],))
    try:
        process = json.loads(saved)["writer_process_identity"]
        assert process["pid"] == process["pgid"] and process["birth"]
        start = lab.peers.wait_for(provider, lambda row: row["event"] == "start")
        assert start["pid"] == process["pid"]
        assert process_identity(process["pid"])["birth"] == process["birth"]
        assert process_identity(owner.process.pid) == owner_identity
        assert owner.kill() < 0
        assert not process_group_has_exited(process)
        env = None
        if late_exit_receipt:
            env = child_probe(lab, """
                from chancery.tasks import modeb as tasks
                from chancery.native.process import ProcessExit

                stop = tasks.stop_owned_process
                def defer_exit(identity):
                    observed, sent = stop(identity)
                    assert observed is ProcessExit.EXITED and sent
                    return ProcessExit.UNKNOWN, sent
                tasks.stop_owned_process = defer_exit
            """, name="defer-original-process-exit")
        elif contention == "admission":
            from tests.contract.test_v026_admission_contention import admission_witness, held_call

            env, admission_gate = admission_witness(lab, "cancel")
        elif contention == "receipt":
            from tests.contract.test_v026_admission_contention import locked_writer
            from tests.contract.test_v026_store_contention import sqlite_write_witness

            signaled = lab.directory / "signaled-original"
            publish = lab.directory / "publish-receipt"
            busy = lab.directory / "original-exit-receipt-write-busy"
            env = child_probe(lab, sqlite_write_witness(busy, on_busy=False) + dedent(f"""
                from time import monotonic, sleep
                from chancery.tasks import modeb as tasks

                stop = tasks.stop_owned_process
                cancel_original = tasks.ModeBTaskService._cancel_original_process

                def observe_cancel(self, *args, **kwargs):
                    return cancel_original(self, *args, **kwargs)

                def before_receipt(identity):
                    result = stop(identity)
                    assert result[1], "the original process was not signaled"
                    Path({str(signaled)!r}).touch()
                    deadline = monotonic() + 10
                    while not Path({str(publish)!r}).exists():
                        assert monotonic() < deadline, "the test never released the receipt"
                        sleep(0.01)
                    watching.set(True)
                    return result

                tasks.stop_owned_process = before_receipt
                tasks.ModeBTaskService._cancel_original_process = observe_cancel
            """), name="original-exit-receipt")
        reader = connect(lab, codex=provider == "codex", env=env)
        _released(lab, task)
        end = reader.call("status", task_id=task)
        assert ref(end) == ref(original) and not end["prompt_terminal"]
        assert db_read(lab, "SELECT c.state FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?", (op,)) == [("held",)]
        assert not process_group_has_exited(process)
        if provider == "codex":
            assert lab.peers.received(provider, connection=2, method="thread/turns/list")
            assert not lab.peers.received(provider, connection=2, method="turn/interrupt")
        else:
            assert not lab.peers.events(provider, connection=2)
        def cancel():
            return reader.call("cancel", task_id=task)

        if contention == "admission":
            stopped = held_call(lab, reader, "cancel", {"task_id": task}, admission_gate,
                                exhaust=False, hold_seconds=hold_seconds)
        elif contention == "receipt":
            rpc_id = reader.begin_call("cancel", task_id=task)
            try:
                eventually(signaled.exists, bool, timeout=4)
                with locked_writer(lab):
                    started = monotonic()
                    publish.touch()
                    eventually(busy.exists, bool, timeout=4)
                    sleep(max(0, hold_seconds - (monotonic() - started)))
                    assert db_read(lab, "SELECT a.phase FROM action a JOIN operation o ON o.id=a.op WHERE o.operation_id=? AND a.kind='cancel'",
                                   (op,)) == [("attempting",)]
                print(f"{provider} original exit receipt waited {monotonic() - started:.3f}s after signal")
            finally:
                publish.touch()
            stopped = reader.receive_call(rpc_id, timeout=10)
        else:
            stopped = eventually(cancel, lambda reply: reply.get("action_id") is not None, timeout=4)
        assert "code" not in stopped, stopped
        if late_exit_receipt:
            assert stopped["delivery"]["phase"] == "sent" and not stopped["prompt_terminal"]
            action_id = stopped["action_id"]
            eventually(lambda: reader.call("status", task_id=task), lambda reply: reply["native_stop_confirmed"])
            stopped = cancel()
            assert stopped["action_id"] == action_id and stopped["replayed"]
        assert ref(stopped) == ref(original) and stopped["native_stop_confirmed"]
        assert stopped["prompt_terminal"] and stopped["stop_reason"] == "interrupted"
        assert stopped["terminal_basis"]["reason"] == "original_native_process_exited"
        assert process_group_has_exited(process)
        assert db_read(lab, "SELECT c.state FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?", (op,)) == [("released",)]
        assert len(lab.peers.received(provider, method=method)) == 1
        assert not lab.peers.received(provider, connection=2, method=method)
        repeated = cancel()
        assert repeated["replayed"] and repeated["action_id"] == stopped["action_id"]
    finally:
        lab.peers.release(provider, gate)
