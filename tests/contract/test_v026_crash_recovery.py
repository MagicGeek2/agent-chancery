"""Recover stranded tasks over MCP without replaying a written prompt."""

from contextlib import closing
import json
from pathlib import Path
from textwrap import dedent
from time import monotonic, sleep

import pytest

from chancery.common import fingerprint
from chancery.native.process import ProcessExit, native_writer_state, process_group_has_exited, process_identity
from chancery.state import State
from chancery.state.policy_file import INITIAL_POLICY, write_policy
from tests.contract.mcp_cases import (
    accepted, chunk, codex_evidence_rows, db_read, details, eventually, native_result, prompt, ref, refused, settled,
)
from tests.contract.test_v026_agy_respond import _start as agy_start
from tests.contract.test_v024_codex_callbacks import pending_callback, reply_args
from tests.contract.v024_cases import CLIENTS, connect, paused_startup_recovery
from tests.contract.v024_cases import leave_original_process_unverified as _leave_original_process_unverified
from tests.peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, callback_step, frame, history_steps, initialize_steps, plan_codex_resume, respond_to,
    resume_steps, terminal_turn, turn_steps,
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


def _wait_for_original_writer_exit(lab, original):
    table = "codex_task_turn" if original["provider"] == "codex" else "turn"
    [(binding,)] = db_read(lab, f"SELECT native_binding_json FROM {table} WHERE turn_id=?", (original["turn_id"],))
    identity = json.loads(binding)["writer_process_identity"]
    # The peer writes its exit event before the OS has reaped it.
    eventually(lambda: native_writer_state(identity), lambda status: status is ProcessExit.EXITED, timeout=5)


def _crash_codex(lab, *, settled=False, keep_process_identity=False):
    waiting = lab.directory / "terminal-before-owner-release"
    if settled:
        env = child_probe(lab, f"""
            from pathlib import Path
            from threading import Event
            from chancery.tasks.codex_controller import CodexController

            release = CodexController._release_owner
            def hold(self):
                if self._retirement is not None:
                    Path({str(waiting)!r}).touch()
                    Event().wait(15)
                return release(self)
            CodexController._release_owner = hold
        """)
        steps = finish_turn(lab)
    else:
        env, steps = None, []
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *steps])
    owner = connect(lab, env=env, codex=True)
    receipt = accepted(owner.dispatch("codex"), "codex")
    if settled:
        head = delivered_answer(owner, receipt)
        eventually(waiting.exists, bool)
    else:
        head = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    assert owner.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")
    if keep_process_identity:
        _wait_for_original_writer_exit(lab, head)
    else:
        _leave_original_process_unverified(lab, head)
    return head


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
    [row] = eventually(lambda: db_read(lab, """
        SELECT owner_epoch,owner_id,json_extract(head_json,'$.lock_identity') FROM codex_task WHERE task_id=?
    """, (task,)), lambda rows: rows[0][0] >= epoch and rows[0][1] is None, timeout=4)
    with closing(State(lab.root)) as state:
        guard = state.try_task_lock(task, json.loads(row[2]))
        assert guard is not None
        with closing(guard):
            guard.verify()


def _observed_history(lab, task):
    eventually(
        lambda: codex_evidence_rows(lab, "task_id=? AND owner_epoch>=2 AND kind='history_scan'", (task,)),
        lambda rows: any(json.loads(row["payload"]).get("method") == "thread/turns/list" for row in rows),
    )


def _defer_codex_answer_rechecks(lab, operation_id):
    # These plans witness the initial recovery of one operation. A later
    # answer probe for that operation uses another native connection.
    return child_probe(lab, f"""
        from math import inf
        from chancery.state import codex_observation

        due = codex_observation.delay_until_due

        def defer(db, turn, now, *, public=False):
            if turn["operation_id"] == {operation_id!r}:
                return inf
            return due(db, turn, now, public=public)

        codex_observation.delay_until_due = defer
    """, name="defer-codex-answer-rechecks")


def test_crash_interrupted_codex_history_settles_and_allows_followup(lab):
    caller = connect(lab, codex=True)
    original = _crash_codex(lab)
    task = original["task_id"]
    interrupted = terminal_turn(status="interrupted", completed_at=False)
    steps = history_steps(lab.workspace, turns=[[interrupted]], items={TURN_ID: [[]]})
    lab.peers.plan("codex", [*initialize_steps(), *_repeat_thread_status(steps, {"type": "idle"})], connection=2)
    recovering = connect(lab, codex=True)
    _observed_history(lab, task)
    head = eventually(lambda: recovering.call("status", task_id=task),
                      lambda body: body["prompt_terminal"], timeout=4)
    assert ref(head) == ref(original)
    assert (head["state"], head["terminal_kind"], head["stop_reason"]) == ("cancelled", "native_stop", "interrupted")
    assert head["business_outcome"]["state"] == "unknown"
    stored = selected_turn(recovering, original)
    assert stored["terminal_basis"]["reason"] == "history_interrupted_without_completion_time"
    assert head["terminal_basis"] == stored["terminal_basis"]
    assert stored["terminal_ref"]["event_id"] and stored["terminal_basis"]["thread_status_ref"]["event_id"]
    [evidence] = db_read(lab, """
        SELECT evidence_json FROM v026_native_terminal WHERE operation_id=?
    """, (original["operation_id"],))
    assert json.loads(evidence[0])["source_ref"] == f"codex_evidence:{stored['terminal_ref']['event_id']}"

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
    original = _crash_codex(lab)
    task = original["task_id"]
    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    history = history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[]]})
    status = {"type": "active", "activeFlags": []}
    history[0]["respond_to"]["send"]["result"]["thread"]["status"] = status
    lab.peers.plan("codex", [
        *initialize_steps(), *_repeat_thread_status(history, status), *resume_steps(lab.workspace, active=True, optional=True),
        {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
         "capture_id": "old-turn-interrupt"},
        {"send": {"result": {}}, "reply_to": "old-turn-interrupt"},
        terminal_frame(terminal_turn(status="interrupted", completed_at=False)),
    ], connection=2)
    recovering = connect(lab, codex=True)
    _observed_history(lab, task)
    eventually(lambda: recovering.call("status", task_id=task),
               lambda head: head.get("recovery", {}).get("state") != "in_progress")
    blocked = rival.call("cancel", task_id=task)
    refused(blocked, "recovery_unavailable")
    assert blocked["reason"] == "recovery_in_progress" and blocked["recovery"]["owner_id"]
    assert not lab.peers.received("codex", connection=2, method="turn/interrupt")
    cancel = recovering.call("cancel", task_id=task)
    assert cancel.get("action_id"), cancel
    assert ref(cancel) == ref(original)
    done = head_when(recovering, original, lambda head: head["prompt_terminal"])
    assert (done["stop_reason"], done["business_outcome"]["state"]) == ("interrupted", "unknown")
    assert done["cancel_requested"] and done["native_stop_confirmed"]
    assert len(lab.peers.received("codex", connection=2, method="turn/interrupt")) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    _released(lab, task)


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
    idle_check = lab.directory / "observation-after-idle"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.codex_controller import CodexController

        retire = CodexController._retire_reader_if_done
        def mark_idle(self):
            driver = self.driver
            idle = driver is not None and driver._thread_status == "idle"
            retire(self)
            marker = Path({str(idle_check)!r})
            if idle and not marker.exists():
                marker.write_text("retained" if self.driver is driver else "closed")
        CodexController._retire_reader_if_done = mark_idle
    """, name="native-idle-before-terminal")
    recovering = connect(lab, env=env, codex=True)
    try:
        _observed_history(lab, task)
        head = eventually(lambda: recovering.call("status", task_id=task),
                          lambda view: view["state"] == "running" and view["attached"] and not view.get("recovery"),
                          timeout=4)
        assert ref(head) == ref(original)
        blocked = rival.call("followup", task_id=task, request_key="while-running", instruction="not yet")
        refused(blocked, "recovery_unavailable")
        assert blocked["reason"] == "recovery_in_progress" and blocked["recovery"]["owner_id"]
        lab.peers.release("codex", "report-idle", connection=2)
        observed = eventually(lambda: idle_check.read_text() if idle_check.exists() else "", bool)
        assert observed == "retained"
    finally:
        lab.peers.release("codex", "report-idle", connection=2)
        lab.peers.release("codex", "natural-end", connection=2)
    assert ref(delivered_answer(recovering, original)) == ref(original)
    _released(lab, task)
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    if terminal_source == "history":
        assert lab.peers.received("codex", connection=3, method="thread/turns/list")
        assert not lab.peers.received("codex", connection=3, method="turn/start")


def test_crash_cancel_verifies_an_unloaded_thread_on_a_native_writer(lab):
    mcp = connect(lab, codex=True)
    original = _crash_codex(lab)
    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[live]], other_process=True,
    )], connection=2)
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, active=True),
        *history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[]]}),
        {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
         "capture_id": "rebound-interrupt"},
        {"send": {"result": {}}, "reply_to": "rebound-interrupt"},
        terminal_frame(terminal_turn(status="interrupted", completed_at=False)),
    ], connection=3)
    cancel = mcp.call("cancel", task_id=original["task_id"])
    assert cancel.get("action_id") and ref(cancel) == ref(original), cancel
    done = head_when(mcp, original, lambda head: head["prompt_terminal"])
    assert done["native_stop_confirmed"] and done["stop_reason"] == "interrupted"
    assert not lab.peers.received("codex", connection=2, method="thread/resume")
    assert len(lab.peers.received("codex", connection=3, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=3, method="turn/interrupt")) == 1
    assert not lab.peers.received("codex", connection=3, method="turn/start")
    _released(lab, original["task_id"])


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
    with closing(State(lab.root)):
        write_policy(lab.root, INITIAL_POLICY + b"\n[delegation]\nmax_active=1\n")
    original = _crash_codex(lab, keep_process_identity=process_known)
    task, op = original["task_id"], original["operation_id"]
    [(binding,)] = db_read(lab, "SELECT native_binding_json FROM codex_task_turn WHERE turn_id=?", (original["turn_id"],))
    writer = json.loads(binding).get("writer_process_identity")

    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    unloaded = _with_codex_thread_extension(history_steps(lab.workspace, turns=[[live]], other_process=True), extension)
    lab.peers.plan("codex", [*initialize_steps(), *unloaded], connection=2)
    env = _defer_codex_answer_rechecks(lab, op) if process_known else None
    reader = connect(lab, codex=True, env=env)
    _observed_history(lab, task)
    _released(lab, task)
    [head] = reader.call("tasks", provider="codex")["tasks"]
    assert ref(head) == ref(original) and not head.get("recovery")
    assert not lab.peers.received("codex", connection=2, method="thread/resume")

    if process_known:
        assert head["prompt_terminal"] and head["terminal_kind"] == "native_stop", head
        assert writer is not None and head["terminal_basis"]["reason"] == "original_native_process_exited"
        assert head["terminal_basis"]["pid"] == writer["pid"]
        cancel = reader.call("cancel", task_id=task)
        assert ref(cancel) == ref(original) and cancel["action_id"] is None
        writer_connection = 3
    else:
        assert not head["prompt_terminal"] and head["state"] == "unknown"
        assert db_read(lab, "SELECT state FROM v026_capacity WHERE operation_id=?", (op,)) == [("held",)]
        denied = reader.dispatch("codex", key="must-not-open")
        refused(denied, "capacity_reached")
        [occupant] = denied["occupants"]
        assert (occupant["task_id"], occupant["provider"], occupant["reason"]) == (
            task, "codex", "native_process_identity_unavailable",
        )
        assert denied["read"]["arguments"]["tasks"] == [{"task_id": task, "operation_id": op}]
        # The refused followup can still schedule read-only history work.
        lab.peers.plan("codex", [*initialize_steps(), *unloaded], connection=3)
        blocked = reader.call("followup", task_id=task, request_key="not-before-stop", instruction="not yet")
        refused(blocked, "recovery_unavailable")
        assert ref(blocked) == ref(original)
        _released(lab, task, epoch=3)
        for connection in (2, 3):
            assert not lab.peers.received("codex", connection=connection, method="turn/start")
            assert not lab.peers.received("codex", connection=connection, method="turn/interrupt")

        lab.peers.plan("codex", [*initialize_steps(), *unloaded], connection=4)
        writer = _with_codex_thread_extension(resume_steps(lab.workspace, active=True), extension)
        lab.peers.plan("codex", [
            *initialize_steps(), *writer,
            *history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[]]}),
            {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
             "capture_id": "verify-and-stop-original"},
            {"send": {"result": {}}, "reply_to": "verify-and-stop-original"},
            terminal_frame(terminal_turn(status="interrupted", completed_at=False)),
        ], connection=5)
        cancel = reader.call("cancel", task_id=task)
        assert cancel.get("action_id") and ref(cancel) == ref(original), cancel
        head = head_when(reader, original, lambda body: body["native_stop_confirmed"])
        assert len(lab.peers.received("codex", connection=5, method="thread/resume")) == 1
        writer_connection = 6

    assert head["stop_reason"] == "interrupted" and head["business_outcome"]["state"] == "unknown"
    [(slot, basis, release)] = db_read(
        lab, "SELECT state,release_basis,release_evidence_json FROM v026_capacity WHERE operation_id=?", (op,),
    )
    assert (slot, basis) == ("released", "native_terminal")
    evidence = json.loads(release)
    if process_known:
        assert evidence["binding"]["turn_id"] == original["turn_id"]
    else:
        assert evidence["turn_id"] == original["turn_id"] and evidence["terminal_seq"] > 0
    assert db_read(lab, "SELECT turn_id,kind FROM v026_native_terminal WHERE operation_id=?", (op,)) == [
        (original["turn_id"], "native_stop"),
    ]
    _released(lab, task)

    resumed = _with_codex_thread_extension(resume_steps(lab.workspace), extension)
    lab.peers.plan("codex", [
        *initialize_steps(), *resumed,
        *turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, turn_id=SECOND_TURN),
    ], connection=writer_connection)
    new = accepted(reader.call("followup", task_id=task, request_key="after-original-stop", instruction="new"), "codex")
    assert new["operation_id"] != op
    delivered_answer(reader, new, native_turn=SECOND_TURN)
    latest = reader.call("status", task_id=task)
    resume_diagnostics = [row for row in latest.get("diagnostic_summary", []) if row.get("method") == "thread/resume"]
    if extension:
        assert resume_diagnostics == [{
            "severity": "info", "code": "native_payload_unrecognized", "method": "thread/resume",
            "write_status_scope": "native_rpc", "write_status": "written", "affects_execution": False, "count": 1,
        }]
    else:
        assert not resume_diagnostics
    assert [len(lab.peers.received("codex", connection=i, method="turn/start"))
            for i in range(1, writer_connection + 1)] == [1, *([0] * (writer_connection - 2)), 1]
    interrupts = [len(lab.peers.received("codex", connection=i, method="turn/interrupt"))
                  for i in range(1, writer_connection + 1)]
    assert interrupts == ([0, 0, 0] if process_known else [0, 0, 0, 0, 1, 0])
    diagnostics = db_read(lab, """
        SELECT json_extract(CAST(payload AS TEXT),'$.method')
        FROM codex_evidence WHERE task_id=? AND kind='diagnostic'
          AND json_extract(CAST(payload AS TEXT),'$.code')='native_payload_unrecognized'
    """, (task,))
    assert {method for (method,) in diagnostics} == ({"thread/read", "thread/resume"} if extension else set())


@pytest.mark.parametrize("trigger", ["startup", "orphan"])
def test_idle_codex_takeover_relinquishes_the_task_lock(lab, trigger):
    recovering = connect(lab, codex=True) if trigger == "orphan" else None
    if trigger == "startup":
        original = _crash_codex(lab, settled=True)
        recovering = connect(lab, codex=True)
    else:
        original = _crash_codex(lab)
        text = "original reply recovered by reading"
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(
            lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]},
        )], connection=2)
        assert ref(delivered_answer(recovering, original, text)) == ref(original)
    assert recovering.process.poll() is None
    _released(lab, original["task_id"])
    resource = details(recovering, original["task_id"], "resource")
    assert resource["retirement"]["owner_epoch"] == 2 and resource["retirement"]["write_released_at"]


def test_handshake_finishes_before_startup_takeover(lab):
    rival = connect(lab, codex=True)
    original = _crash_codex(lab, settled=True)
    reached, release = lab.directory / "recovering-after-handshake", lab.directory / "release-startup-recovery"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.codex_controller import CodexController

        take = CodexController._recover_originals
        def paused(self, turns):
            Path({str(reached)!r}).touch()
            deadline = monotonic() + 12
            until = Path({str(release)!r})
            while not until.exists() and monotonic() < deadline:
                sleep(.01)
            assert until.exists()
            return take(self, turns)
        CodexController._recover_originals = paused
    """, name="startup-recovery-gate")
    mcp = connect(lab, codex=True, env=env, ready=False)
    try:
        assert "result" in mcp.request("initialize", CLIENTS["claude"], timeout=5)
        assert not reached.exists()
        mcp.notify("notifications/initialized")
        eventually(reached.exists, bool)
        for client in (mcp, rival):
            task = {"task_id": original["task_id"]}
            [listed] = client.call("tasks", timeout=3)["tasks"]
            [batch] = client.call("wait", tasks=[ref(original)], seconds=0, timeout=3)["completed"]
            for head in (listed, batch, client.call("status", **task, timeout=3),
                         client.call("wait", **task, seconds=0, timeout=3),
                         client.call("result", **task, section="resource", timeout=3)):
                assert head["recovery"]["state"] == "in_progress" and ref(head) == ref(original)
            # A settled cancel reads the durable receipt without claiming the writer.
            cancelled = client.call("cancel", **task, timeout=3)
            assert ref(cancelled) == ref(original)
            assert cancelled["prompt_terminal"] and cancelled["terminal_kind"] == original["terminal_kind"]
            assert cancelled["action_id"] is None and cancelled["delivery"] is None
            followup = client.call("followup", **task, request_key="while-recovering", instruction="new", timeout=3)
            refused(followup, "recovery_unavailable")
            assert followup["reason"] == "recovery_in_progress"
        assert not lab.peers.received("codex", method="turn/interrupt")
    finally:
        release.touch()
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
    original = _crash_codex(lab, settled=True)
    busy = lab.directory / "sqlite-begin-busy"
    retry, release = lab.directory / "sqlite-retry-in-progress", lab.directory / "allow-sqlite-retry"
    env = child_probe(lab, f"""
        from contextlib import closing
        from pathlib import Path
        import sqlite3
        from threading import local
        from time import monotonic, sleep
        from chancery.state import State
        from chancery.tasks.codex_controller import CodexController

        flag = local()
        takeover, begin = CodexController.takeover, State._begin_write
        marker = Path({str(busy)!r})

        def try_claim(self):
            flag.inject = not marker.exists()
            try:
                if not flag.inject:
                    Path({str(retry)!r}).touch()
                    deadline = monotonic() + 10
                    allow = Path({str(release)!r})
                    while not allow.exists() and monotonic() < deadline:
                        sleep(.01)
                    assert allow.exists()
                return takeover(self)
            finally:
                flag.inject = False

        def collide(db, timeout, deadline):
            if not getattr(flag, "inject", False):
                return begin(db, timeout, deadline)
            flag.inject = False
            with closing(sqlite3.connect(db.execute("PRAGMA database_list").fetchone()[2], timeout=0)) as blocker:
                blocker.execute("BEGIN IMMEDIATE")
                db.execute("PRAGMA busy_timeout=0")
                try:
                    begin(db, 0, deadline)
                except sqlite3.OperationalError as error:
                    assert error.sqlite_errorcode == sqlite3.SQLITE_BUSY
                    marker.touch()
                    raise

        CodexController.takeover = try_claim
        State._begin_write = staticmethod(collide)
    """, name="startup-sqlite-busy")
    mcp = connect(lab, codex=True, env=env)
    try:
        eventually(busy.exists, bool)
        eventually(retry.exists, bool)
        rival = connect(lab, codex=True)
        assert rival.request("ping")["result"] == {}
        pending = mcp.call("status", task_id=original["task_id"])["recovery"]
        assert pending["state"] == "in_progress" and pending["reason"] == "recovery_storage_busy"
        assert pending["owner_id"]
    finally:
        release.touch()
    _released(lab, original["task_id"])
    assert mcp.request("ping")["result"] == {}
    assert mcp.call("status", task_id=original["task_id"])["prompt_terminal"]
    assert '"reason":"recovery_storage_busy"' in mcp.error_output()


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
    assert '"reason":"native_rpc_error"' in mcp.error_output()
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
    original = _crash_codex(lab)
    task = original["task_id"]
    if code == -32600:
        from chancery.tasks.codex_steering import admit

        with closing(State(lab.root)) as state, state.write() as db:
            turn = db.execute("SELECT * FROM codex_task_turn WHERE turn_id=?", (original["turn_id"],)).fetchone()
            steer = admit(db, turn, "already-accepted", fingerprint({"task_id": task, "instruction": "original steer"}),
                          "original steer",
                          connection=turn["connection_id"], epoch=1)
            db.execute("UPDATE v025_steer SET state='accepted' WHERE steer_id=?", (steer["steer_id"],))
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
                      lambda body: body.get("diagnostic", {}).get("code") == reason, timeout=5)
    assert ref(head) == ref(original) and head["write_status"] == "written"
    assert head["state"] == ("unknown" if temporary or unclassified else "failed") and not head["prompt_terminal"]
    assert head["diagnostic"]["native_rpc_code"] == code
    source = head["diagnostic"]["native_record_ref"]
    assert source["event_id"]
    assert head["business_outcome"] == {"state": "unknown", "reason": reason}
    page = mcp.call("result", task_id=task, section="diagnostics")
    assert ref(page) == ref(original) and page["diagnostic"] == {"code": reason, "native_record_ref": source}
    epoch = 4 if temporary else 2
    _released(lab, task, epoch=epoch)
    assert mcp.close() == 0
    reopened = connect(lab, codex=True)
    assert reopened.call("status", task_id=task)["diagnostic"]["code"] == reason
    assert reopened.call("result", task_id=task)["state"] == head["state"]
    if code == -32600:
        replay = reopened.call("steer", task_id=task, request_key="already-accepted", instruction="original steer")
        assert replay["replayed"] and replay["state"] == "accepted"
    assert reopened.close() == 0
    assert db_read(lab, "SELECT owner_epoch FROM codex_task WHERE task_id=?", (task,)) == [(epoch,)]
    assert [len(lab.peers.received("codex", connection=c, method=method)) for c in range(2, 6)] == (
        [1, 1, 1, 0] if temporary else [1, 0, 0, 0])
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    for connection in range(2, 6):
        assert not lab.peers.received("codex", connection=connection, method="turn/start")


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_idle_acp_takeover_releases_without_native_reopen(lab, enable_agy, provider):
    waiting = lab.directory / "acp-owner-before-retirement"
    env = child_probe(lab, f"""
        from pathlib import Path
        from threading import Event
        from chancery.tasks.controller import Controller

        cleanup = Controller._cleanup
        def hold(self, failure):
            if self.current_prompt is not None:
                Path({str(waiting)!r}).touch()
                Event().wait(15)
            return cleanup(self, failure)
        Controller._cleanup = hold
    """, name="acp-idle-crash")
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
    [identity] = eventually(lambda: db_read(lab, """
        SELECT json_extract(head_json,'$.lock_identity') FROM task WHERE task_id=? AND owner_epoch=2 AND owner_id IS NULL
    """, (task,)), bool, timeout=4)
    with closing(State(lab.root)) as state:
        guard = state.try_task_lock(task, json.loads(identity[0]))
        assert guard is not None
        with closing(guard):
            guard.verify()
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
def test_refused_native_recovery_releases_the_task_lock_online(lab, provider):
    with closing(State(lab.root)):
        write_policy(lab.root, INITIAL_POLICY + b"\n[delegation]\nmax_active=1\n")
    codex = provider == "codex"
    rival = connect(lab, codex=codex)
    if codex:
        original = _crash_codex(lab, keep_process_identity=True)
        refusal = {"error": {"code": -32600, "message": "missing source rollout"}}
        history = [*initialize_steps(), *history_steps(lab.workspace, other_process=True)]
        turns = respond_to("thread/turns/list", {"threadId": THREAD_ID}, refusal)
        items = respond_to("thread/items/list", {"threadId": THREAD_ID, "turnId": TURN_ID}, refusal)
        lab.peers.plan(provider, [*history, turns], connection=2)
        lab.peers.plan(provider, [*history, turns | {"optional_reply": True}, items | {"optional_reply": True}],
                       connection=3)
    else:
        session = f"offline-refused-{provider}"
        lab.peers.plan(provider, [*_acp_start(lab, provider, session), prompt(session, "original")])
        owner = connect(lab)
        original = _written_head(owner, accepted(owner.dispatch(provider), provider))
        assert owner.kill() < 0
        lab.peers.wait_for(provider, lambda row: row["event"] == "exit")
        _wait_for_original_writer_exit(lab, original)
        resume = _acp_start(lab, provider, session, resume=True, configure=False)
        message = "Unknown sessionId" if provider == "kimi" else "session is not resumable"
        resume[-1]["send"] = {"error": {"code": -32602, "message": message}}
        lab.peers.plan(provider, resume, connection=2)

    task, op = original["task_id"], original["operation_id"]
    table = "codex_task" if codex else "task"
    [(identity,)] = db_read(lab, f"SELECT json_extract(head_json,'$.lock_identity') FROM {table} WHERE task_id=?", (task,))
    identity = json.loads(identity)
    recovering = connect(lab, codex=codex)
    reason = "native_session_recovery_unavailable"
    head = eventually(lambda: recovering.call("status", task_id=task),
                      lambda row: (row.get("diagnostic") or {}).get("code") == reason)
    assert ref(head) == ref(original) and head["state"] == "failed" and head["prompt_terminal"]
    assert db_read(lab, "SELECT state,release_basis FROM v026_capacity WHERE operation_id=?", (op,)) == [
        ("released", "native_terminal"),
    ]
    [waited] = recovering.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    diagnostics = recovering.call("result", task_id=task, section="diagnostics")
    native_record = head["diagnostic"]["native_record_ref"]
    for reply in (waited, diagnostics, rival.call("status", task_id=task)):
        assert ref(reply) == ref(original) and reply["state"] == "failed"
        assert reply["diagnostic"]["native_record_ref"] == native_record
    cancelled = rival.call("cancel", task_id=task)
    assert ref(cancelled) == ref(original) and cancelled["action_id"] is None and cancelled["delivery"] is None
    followup = rival.call("followup", task_id=task, request_key="after-refusal", instruction="new input")
    refused(followup, "recovery_unavailable")
    assert ref(followup) == ref(original) and followup["reason"] == reason

    # Probe the actual file independently of the recovery service and its SQLite receipt.
    def lock_available(state):
        guard = state.try_task_lock(task, identity)
        if guard is None:
            return False
        with closing(guard):
            guard.verify()
        return True

    deadline = monotonic() + 4
    with closing(State(lab.root)) as state:
        while not (available := lock_available(state)) and monotonic() < deadline:
            sleep(.03)
    assert recovering.process.poll() is None and rival.process.poll() is None
    if not available and codex:
        blocked = rival.call("close", task_id=task)
        pytest.fail(f"original file lock still held online after 4 s, rival close returned {blocked}")
    assert available

    retirement = eventually(lambda: db_read(lab, """
        SELECT state,write_released_at,json_extract(evidence_json,'$.reason')
        FROM v026_retirement WHERE task_id=? AND owner_epoch=2
    """, (task,)), lambda rows: rows and rows[0][1])
    assert db_read(lab, f"SELECT owner_epoch, owner_id FROM {table} WHERE task_id=?", (task,)) == [(2, None)]
    if codex:
        assert (retirement[0][0], retirement[0][2]) == ("unconfirmed", "recovered_resources_unverified")
        assert not lab.peers.events(provider, connection=3)
        close = rival.call("close", task_id=task)
        assert ref(close) == ref(original) and close["task_closed"] and close["native_close"] == "unconfirmed"
    method = "turn/start" if codex else "session/prompt"
    assert len(lab.peers.received(provider, method=method)) == 1


@pytest.mark.parametrize(("provider", "loaded", "prior_attempt"), [
    ("kimi", True, False), ("dsh", True, False), ("agy", True, False),
    ("kimi", False, False), ("dsh", False, False), ("agy", False, False),
    ("kimi", True, True),
], ids=["kimi-load", "dsh-load", "agy-load", "kimi-refused", "dsh-refused", "agy-refused", "prior-attempt-released"])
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
    _leave_original_process_unverified(lab, original)
    if prior_attempt:
        # The previous version closed locally and released its lock while
        # leaving the already-written prompt unresolved.
        with closing(State(lab.root)) as state, state.write() as db:
            db.execute("UPDATE task SET owner_id=NULL,active_operation_id=NULL WHERE task_id=?", (task,))
            db.execute("""
                UPDATE operation SET outcome_json=json_set(outcome_json,'$.state','unknown',
                    '$.observation_end_basis',json_object('local_end',json_object('reason','original_owner_exited')))
                WHERE operation_id=?
            """, (original["operation_id"],))

    resume = _acp_start(lab, provider, session, resume=True, configure=False)
    if not loaded:
        resume[-1]["send"] = {"error": {"code": -32602, "message": "Original native session is unavailable"}}
    lab.peers.plan(provider, resume, connection=2)
    mcp = connect(lab)
    code = "native_session_recovered_without_turn_terminal" if loaded else "native_session_recovery_unavailable"
    recovered = eventually(lambda: mcp.call("status", task_id=task),
                           lambda head: (head.get("diagnostic") or {}).get("code") == code, timeout=4)
    assert ref(recovered) == ref(original) and recovered["write_status"] == "written"
    assert recovered["state"] == ("interrupted" if loaded else "failed")
    assert not recovered["prompt_terminal"] and recovered["terminal_kind"] is None
    assert recovered["business_outcome"] == {"state": "unknown", "reason": code}
    assert recovered["observation_end_basis"]["local_end"]["reason"] == code
    assert recovered["diagnostic"]["native_record_ref"]
    if not loaded:
        page = mcp.call("result", task_id=task, section="diagnostics")
        assert ref(page) == ref(original) and page["state"] == "failed"
        assert page["diagnostic"] == {"code": code, "native_record_ref": recovered["diagnostic"]["native_record_ref"]}
    method = "session/load" if provider == "kimi" else "session/resume"
    [load] = lab.peers.received(provider, connection=2, method=method)
    assert load["params"]["sessionId"] == session
    assert not lab.peers.received(provider, connection=2, method="session/prompt")
    assert db_read(lab, "SELECT count(*) FROM v026_native_terminal WHERE operation_id=?", (original["operation_id"],)) == [(0,)]

    eventually(lambda: db_read(lab, "SELECT owner_id FROM task WHERE task_id=?", (task,)),
               lambda rows: rows == [(None,)])
    if loaded:
        lab.peers.plan(provider, [
            *_acp_start(lab, provider, session, resume=True), prompt(session, "new", "new input"),
            chunk(provider, session, "new answer"), native_result("new", stopReason="end_turn"),
        ], connection=3)
        another = connect(lab)
        next_turn = accepted(another.call("followup", task_id=task, request_key="new-after-crash",
                                          instruction="new input"), provider)
        assert settled(another, task)["operation_id"] == next_turn["operation_id"] != original["operation_id"]
        assert len(lab.peers.received(provider, connection=3, method="session/prompt")) == 1
    assert len(lab.peers.received(provider, connection=1, method="session/prompt")) == 1


@pytest.mark.parametrize(("provider", "resumable"), [
    ("codex", False), ("kimi", True), ("dsh", False), ("dsh", True), ("agy", True),
], ids=["codex-refused", "kimi-load", "dsh-refused", "dsh-load", "agy-load"])
@pytest.mark.parametrize("process_known", [True, False], ids=["verified-process", "legacy-without-identity"])
def test_process_exit_and_capacity_share_the_original_binding(lab, enable_agy, provider, resumable, process_known):
    with closing(State(lab.root)):
        write_policy(lab.root, INITIAL_POLICY + b"\n[delegation]\nmax_active=1\n")
    method = "turn/start" if provider == "codex" else "session/prompt"
    session = f"offline-capacity-{provider}"
    selectors = {"model": "gemini-4-neon"} if provider == "agy" else {}
    if provider == "codex":
        original = _crash_codex(lab, keep_process_identity=process_known)
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace),
            {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID}}, "capture_id": "history"},
            {"send": {"error": {"code": -32600, "message": "Original paginated history unavailable"}}, "reply_to": "history"},
        ], connection=2)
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
        resume = _acp_start(lab, provider, session, resume=True, configure=False)
        if not resumable:
            resume[-1]["send"] = {"error": {"code": -32602, "message": "Invalid params: session is not resumable"}}
        lab.peers.plan(provider, resume, connection=2)
    task, op = original["task_id"], original["operation_id"]
    env = _defer_codex_answer_rechecks(lab, op) if provider == "codex" and process_known else None
    mcp = connect(lab, codex=provider == "codex", env=env)
    reason = "native_session_recovery_unavailable"
    # Local observation can end before recovery verifies and records the original writer's exit.
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda body: (body["state"] in {"interrupted", "failed"}
                                    and (not process_known or body["prompt_terminal"])),
                      timeout=6)
    assert ref(head) == ref(original) and head["write_status"] == "written"
    assert head["prompt_terminal"] is process_known
    assert head["business_outcome"]["state"] == "unknown"
    assert "writer_process_identity" not in details(mcp, task, "resource", limit=16000)
    if not resumable:
        assert head["state"] == "failed" and head["diagnostic"]["code"] == reason
        result = mcp.call("result", task_id=task, section="diagnostics")
        assert result["state"] == "failed" and result["diagnostic"]["code"] == reason
        eventually(lambda: db_read(lab, f"SELECT owner_id FROM {'codex_task' if provider == 'codex' else 'task'} "
                                   "WHERE task_id=?", (task,)), lambda rows: rows == [(None,)])
        refused(mcp.call("followup", task_id=task, request_key="refused-original",
                         instruction="refuse without opening another native connection"), "recovery_unavailable")
    slot = db_read(lab, "SELECT state,release_basis,release_evidence_json FROM v026_capacity WHERE operation_id=?", (op,))
    if process_known:
        [(state, release, encoded)] = slot
        assert (state, release, head["stop_reason"]) == ("released", "native_terminal", "interrupted")
        proof = json.loads(encoded)
        assert proof["binding"]["turn_id"] == original["turn_id"]
        assert proof["terminal_basis"] == head["terminal_basis"]
        assert proof["writer_process_identity"]["pid"] and proof["writer_process_identity"]["birth"]
        assert head["terminal_basis"]["reason"] == "original_native_process_exited"
        assert db_read(lab, "SELECT evidence_json FROM v026_native_terminal WHERE operation_id=?", (op,)) == [(encoded,)]
        if provider == "codex":
            new_thread = "20000000-0000-7000-8000-000000000001"
            lab.peers.plan(provider, [
                *opening(lab, thread_id=new_thread), *turn_steps(thread_id=new_thread, turn_id=SECOND_TURN),
                *finish_turn(lab, thread_id=new_thread, turn_id=SECOND_TURN),
            ], connection=3)
            new = accepted(mcp.dispatch(provider, key="new-slot"), provider)
            assert delivered_answer(mcp, new, native_turn=SECOND_TURN)["operation_id"] == new["operation_id"]
        elif not resumable:
            another = f"new-{provider}"
            lab.peers.plan(provider, [*_acp_start(lab, provider, another),
                                     prompt(another, "next"), native_result("next", stopReason="end_turn")], connection=3)
            new = accepted(mcp.dispatch(provider, key="new-slot"), provider)
            assert settled(mcp, new["task_id"])["operation_id"] == new["operation_id"]
        else:
            lab.peers.plan(provider, [
                *_acp_start(lab, provider, session, resume=True), prompt(session, "next", "after the restart"),
                native_result("next", stopReason="end_turn"),
            ], connection=3)
            eventually(lambda: db_read(lab, "SELECT owner_id FROM task WHERE task_id=?", (task,)),
                       lambda rows: rows == [(None,)])
            new = accepted(mcp.call("followup", task_id=task, request_key="new-slot",
                                    instruction="after the restart"), provider)
            assert settled(mcp, task)["operation_id"] == new["operation_id"] != op
    else:
        assert slot == [("held", None, None)]
        with closing(State(lab.root)) as state, state.write() as db:
            table = "codex_operation" if provider == "codex" else "operation"
            db.execute(f"UPDATE {table} SET outcome_json=json_remove(outcome_json,'$.capacity_hold_reason') "
                       "WHERE operation_id=?", (op,))
        result = mcp.dispatch(provider, key="new-slot", **selectors)
        refused(result, "capacity_reached")
        assert result["occupants"][0]["task_id"] == task
        assert result["occupants"][0]["reason"] == "native_process_identity_unavailable"
    assert [len(lab.peers.received(provider, connection=c, method=method)) for c in (1, 2, 3)] == [
        1, 0, int(process_known),
    ]


@pytest.mark.parametrize(("provider", "late_exit_receipt", "contention", "hold_seconds"), [
    *(pytest.param(provider, False, None, None, id=provider) for provider in ("codex", "kimi", "dsh", "agy")),
    pytest.param("kimi", True, None, None, id="kimi-late-exit-receipt"),
    pytest.param("codex", False, "admission", 5.6, id="codex-busy-admission", marks=pytest.mark.full_only),
    *(pytest.param(provider, False, "admission", 1.2, id=f"{provider}-busy-admission")
      for provider in ("kimi", "dsh", "agy")),
    pytest.param("kimi", False, "receipt", 1.2, id="kimi-busy-after-signal"),
])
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
                lab.workspace, other_process=True, turns=[[terminal_turn(status="interrupted", completed_at=False)]],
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
    turns = "codex_task_turn" if provider == "codex" else "turn"
    task_table = "codex_task" if provider == "codex" else "task"
    [(saved,)] = db_read(lab, f"SELECT native_binding_json FROM {turns} WHERE turn_id=?", (original["turn_id"],))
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
                from chancery import tasks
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
            env = child_probe(lab, sqlite_write_witness(busy) + dedent(f"""
                from time import monotonic, sleep
                from chancery import tasks

                stop = tasks.stop_owned_process
                cancel_original = tasks.TaskService._cancel_original_process

                def observe_cancel(self, owner, operation, audit):
                    with observe_sqlite_write():
                        return cancel_original(self, owner, operation, audit)

                def before_receipt(identity):
                    result = stop(identity)
                    assert result[1], "the original process was not signaled"
                    Path({str(signaled)!r}).touch()
                    deadline = monotonic() + 10
                    while not Path({str(publish)!r}).exists():
                        assert monotonic() < deadline, "the test never released the receipt"
                        sleep(0.01)
                    return result

                tasks.stop_owned_process = before_receipt
                tasks.TaskService._cancel_original_process = observe_cancel
            """), name="original-exit-receipt")
        reader = connect(lab, codex=provider == "codex", env=env)
        end = eventually(lambda: reader.call("status", task_id=task), lambda body:
                         (body.get("observation_end_basis") or {}).get("local_end", {}).get("reason")
                         == "original_native_process_alive")
        assert ref(end) == ref(original) and not end["prompt_terminal"]
        assert db_read(lab, "SELECT state FROM v026_capacity WHERE operation_id=?", (op,)) == [("held",)]
        assert not process_group_has_exited(process)
        if provider == "codex":
            assert lab.peers.received(provider, connection=2, method="thread/turns/list")
            assert not lab.peers.received(provider, connection=2, method="turn/interrupt")
        else:
            assert not lab.peers.events(provider, connection=2)
        eventually(lambda: db_read(lab, f"SELECT owner_id FROM {task_table} WHERE task_id=?", (task,)),
                   lambda rows: rows == [(None,)])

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
                    assert db_read(lab, "SELECT phase FROM action WHERE operation_id=? AND kind='cancel'",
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
        assert db_read(lab, "SELECT state FROM v026_capacity WHERE operation_id=?", (op,)) == [("released",)]
        assert len(lab.peers.received(provider, method=method)) == 1
        assert not lab.peers.received(provider, connection=2, method=method)
        repeated = cancel()
        assert repeated["replayed"] and repeated["action_id"] == stopped["action_id"]
    finally:
        lab.peers.release(provider, gate)
