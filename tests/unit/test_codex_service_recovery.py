"""Keep Codex answer recovery independent of original turn completion and control."""

import json
import os
import signal
import subprocess
import sys
from textwrap import dedent
import time

import pytest

from chancery.native import process as native_process
from contract.mcp_cases import (
    accepted, codex_evidence_rows, codex_followup_check, db_read, details, eventually, pages, ref, refused,
)
from peers.codex_frames import (
    THREAD_ID, TURN_ID, callback_step, frame, history_steps, initialize_steps, plan_codex_resume, respond_to,
    resume_steps, terminal_turn, turn_steps, user_item,
)
from peers.control import BINARIES
from tests.contract import test_v024_codex_peer as peer_client
from unit import codex_service_cases
from unit.codex_service_cases import (
    OTHER_TURN, SECOND_TURN, answer_text, child_probe, delivered_answer, final_item, final_page, finish_turn, head_when,
    item_query, opening, selected_turn, serve_codex, signal_verified_peer, start_with_answer_held, terminal_frame,
    verify_peer_child, wait_for_codex_retirement, wait_for_due_answer_probes,
)


def assert_read_only_recovery(lab, connection):
    methods = [message["method"] for message in lab.peers.received("codex", connection=connection)]
    assert "thread/turns/list" in methods and "thread/items/list" in methods
    assert set(methods) <= {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}


def process_status(pid):
    result = subprocess.run(["/bin/ps", "-p", str(pid), "-o", "stat="], capture_output=True, text=True, timeout=2)
    assert result.returncode in (0, 1) and not result.stderr, result.stderr
    return result.stdout.strip()


def process_group_gone(pgid):
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        pass
    return False


@pytest.mark.parametrize("cut", ["graceful-restart", "native-eof", "another-service"])
@pytest.mark.parametrize("failure", ["temporary-rpc", "wrong-envelope"])
def test_codex_terminal_answer_survives_connection_change(lab, cut, failure):
    terminal = terminal_turn()
    env = None
    if cut == "another-service":
        retiring = lab.directory / "original-retirement-waiting"
        release_lock = lab.directory / "release-original-task-lock"
        env = child_probe(lab, f"""
            from pathlib import Path
            from time import monotonic, sleep
            from chancery.tasks import TaskService
            from chancery.tasks.codex_controller import CodexController

            release = CodexController._release
            waiting, proceed = Path({str(retiring)!r}), Path({str(release_lock)!r})

            def hold_before_release(self):
                if self._retirement is not None:
                    self.guard.verify()
                    waiting.touch()
                    deadline = monotonic() + 30
                    while not proceed.exists() and monotonic() < deadline:
                        sleep(.01)
                    assert proceed.exists(), "the original task lock release was never permitted"
                return release(self)

            CodexController._release = hold_before_release
            # Keep this service alive without having it win the new scheduled
            # read. The second service must recover under a different owner.
            TaskService.schedule_codex_answer_recovery = lambda *args, **kwargs: None
        """, name="original-task-lock")
    owner, receipt, original = start_with_answer_held(lab, after_gate=[{"exit": 17}], env=env)
    terminal_ref = selected_turn(owner, original)["terminal_ref"]
    text = "同一原轮的完整正文"
    page = ({"error": {"code": -32603, "message": "offline page temporarily unavailable"}}
            if failure == "temporary-rpc" else final_page(text, OTHER_TURN))
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal]]),
        {"recv": item_query(), "capture_id": "first-page"},
        {"gate": "observer-waiting-for-page"},
        {"send": page, "reply_to": "first-page", "fault": "first-history-page-failed"},
        {"gate": "observer-page-failed"},
        *history_steps(lab.workspace, items={TURN_ID: [[final_item(text)]]}),
    ], connection=2)

    if cut == "graceful-restart":
        assert owner.close() == 0
        reader = serve_codex(lab)
    elif cut == "another-service":
        task = original["task_id"]
        try:
            eventually(retiring.is_file, bool)
            [(first_owner,)] = db_read(lab, "SELECT owner_id FROM codex_task WHERE task_id=? AND owner_epoch=1", (task,))
            assert first_owner is not None
            reader = serve_codex(lab)
            assert not reader.call("status", task_id=task)["final"]
            assert lab.peers.events("codex", connection=2) == []
            assert db_read(lab, "SELECT owner_epoch,owner_id FROM codex_task WHERE task_id=?", (task,)) == [(1, first_owner)]
        finally:
            release_lock.touch()
        eventually(lambda: db_read(lab, """
            SELECT 1 FROM v026_retirement WHERE task_id=? AND owner_epoch=1 AND write_released_at IS NOT NULL
        """, (task,)), bool)
        [held] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
        assert ref(held) == ref(original) and not held["final"]
    else:
        lab.peers.release("codex", "original-answer-held")
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 17)
        reader = owner
        eventually(lambda: db_read(lab, """
            SELECT r.state FROM v026_retirement r JOIN codex_task t USING(task_id)
            WHERE r.task_id=? AND r.owner_epoch=1 AND t.owner_id IS NULL
        """, (original["task_id"],)), lambda rows: rows in ([('closed',)], [('unconfirmed',)]))
        [held] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
        assert ref(held) == ref(original) and not held["final"]

    lab.peers.wait_gate("codex", "observer-waiting-for-page", connection=2)
    if cut == "another-service":
        assert owner.process.poll() is None
        [(epoch, second_owner)] = db_read(lab, "SELECT owner_epoch,owner_id FROM codex_task WHERE task_id=?", (task,))
        assert epoch > 1 and second_owner is not None and second_owner != first_owner
        assert db_read(lab, """
            SELECT DISTINCT owner_epoch,operation_id,turn_id FROM codex_evidence
            WHERE task_id=? AND kind='thread_observed'
        """, (task,)) == [(epoch, original["operation_id"], original["turn_id"])]
        assert owner.close() == 0
    [held] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(held) == ref(original) and held["prompt_terminal"] and not held["final"]
    assert answer_text(reader, original) == ""
    changed = reader.call("wait", task_id=original["task_id"], since_revision=held["revision"], seconds=0.05)
    assert changed.get("final") is not True
    lab.peers.release("codex", "observer-waiting-for-page", connection=2)
    reason = "native_rpc_error" if failure == "temporary-rpc" else "native_history_invalid"
    unproved = head_when(reader, receipt, lambda row: (row.get("answer_attribution") or {}).get("reason") == reason)
    assert unproved["prompt_terminal"] and not unproved["final"] and ref(unproved) == ref(original)
    assert unproved["answer_attribution"]["native_record_ref"]
    lab.peers.release("codex", "observer-page-failed", connection=2)

    if failure == "temporary-rpc":
        assert ref(delivered_answer(reader, receipt, text)) == ref(original)
    else:
        head_when(reader, receipt, lambda row: not row["attached"])
        assert answer_text(reader, original) == ""
        retained = reader.call("status", task_id=original["task_id"])
        assert not retained["final"] and retained["answer_attribution"]["reason"] == reason
    assert selected_turn(reader, original)["terminal_ref"] == terminal_ref
    assert reader.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert_read_only_recovery(lab, 2)
    requests = lab.peers.received("codex", connection=2, method="thread/items/list")
    assert requests and all(request["params"]["threadId"] == THREAD_ID
                            and request["params"]["turnId"] == TURN_ID
                            and request["params"].get("cursor") is None for request in requests)
    ledger = lab.peers.events("codex", connection=2)
    [failed_at] = [row["seq"] for row in ledger if row.get("fault") == "first-history-page-failed"]
    later_queries = [row for row in ledger if row["seq"] > failed_at and row["event"] == "recv"
                     and row["message"]["method"] == "thread/items/list"]
    assert bool(later_queries) == (failure == "temporary-rpc")

    if failure == "wrong-envelope" and cut == "graceful-restart":
        lab.peers.plan("codex", [
            *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal]], items={TURN_ID: [[final_item(text)]]}),
        ], connection=3)
        fresh = serve_codex(lab)
        assert ref(delivered_answer(fresh, receipt, text)) == ref(original)
        assert fresh.close() == 0
        assert_read_only_recovery(lab, 3)


@pytest.mark.parametrize("recover_on_start", [True, False], ids=["startup", "single-read-trigger"])
def test_codex_restart_recovers_two_pending_answers_for_one_task(lab, recover_on_start):
    turns = (TURN_ID, SECOND_TURN)
    texts = ("first answer from history", "second answer from history")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query()}, {"gate": "ready-for-followup"},
    ])
    plan_codex_resume(lab, [
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[]], SECOND_TURN: [[]]}),
        *turn_steps(turn_id=SECOND_TURN, label="second-turn"), terminal_frame(terminal_turn(SECOND_TURN)),
        {"gate": "both-answers-held"},
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "ready-for-followup")
    first = head_when(mcp, receipt, lambda row: row["prompt_terminal"])
    lab.peers.release("codex", "ready-for-followup")
    wait_for_codex_retirement(lab, first["task_id"])
    second = accepted(mcp.call("followup", task_id=first["task_id"], request_key="second",
                               instruction="next round"), "codex")
    second = head_when(mcp, second, lambda row: row["prompt_terminal"])
    lab.peers.wait_gate("codex", "both-answers-held", connection=2)
    assert not first["final"] and not second["final"]
    assert mcp.close() == 0
    wait_for_due_answer_probes(lab, first["task_id"])

    connection = 3 if recover_on_start else 5
    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, turns=[[terminal_turn(turn) for turn in turns]],
                       items={turn: [[final_item(text, turn)]] for turn, text in zip(turns, texts)}),
    ], connection=connection)
    env = {}
    if not recover_on_start:
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace)], connection=3)
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "read"},
            {"send": {"error": {"code": -32603, "message": "offline history temporarily unavailable"}},
             "reply_to": "read"},
        ], connection=4)
        env = child_probe(lab, f"""
            from chancery.common import ToolError
            from chancery.tasks import TaskService
            from chancery.tasks import codex_controller as controller

            persist = controller.codex_event
            failed = False

            def project(db, task, event, **kwargs):
                global failed
                if not failed and event["kind"] == "thread_observed" and event["turn_id"] == {first['turn_id']!r}:
                    failed = True
                    raise ToolError("audit_unavailable", "offline observer projection failure")
                return persist(db, task, event, **kwargs)

            controller.codex_event = project

            recovery_on_start = TaskService._recover_on_start

            def recover_initial_obligations(self):
                recovery_on_start(self)
                # Later retries in this scenario come from one explicit read.
                self.schedule_codex_answer_recovery = lambda *args, **kwargs: None

            TaskService._recover_on_start = recover_initial_obligations
        """, name="original-answer-observer-failure")
    reader = serve_codex(lab, env=env)
    if not recover_on_start:
        def pending():
            return db_read(lab, """
                SELECT json_extract(outcome_json,'$.answer_attribution.reason'), terminal_kind,
                       coalesce(json_extract(outcome_json,'$.final'),0)
                FROM codex_task_turn WHERE task_id=? ORDER BY session_prompt_seq
            """, (first["task_id"],))

        eventually(pending, lambda rows: rows == [("audit_unavailable", "native_stop", 0),
                                                   ("native_rpc_error", "native_stop", 0)], timeout=9)
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=4)
        # Ask only for the first result, after its earlier local error. The
        # resulting read-only attachment must also query the second one.
        wait_for_due_answer_probes(lab, first["task_id"])
        assert answer_text(reader, first) == ""
        for turn in turns:
            lab.peers.wait_for("codex", lambda row: row["event"] == "recv" and row["message"].get("method") ==
                               "thread/items/list" and row["message"]["params"]["turnId"] == turn,
                               connection=connection)

    originals = [ref(first), ref(second)]
    rows = eventually(lambda: reader.call("wait", tasks=originals, seconds=0)["completed"],
                      lambda found: len(found) == 2 and all(row["final"] for row in found))
    assert [ref(row) for row in rows] == originals
    assert [answer_text(reader, row) for row in rows] == list(texts)
    assert reader.close() == 0
    assert [len(lab.peers.received("codex", connection=n, method="turn/start")) for n in (1, 2)] == [1, 1]
    assert_read_only_recovery(lab, connection)


def test_codex_takeover_observes_terminal_and_continues_to_answer(lab):
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"mark": "host-can-exit-before-terminal"},
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    lab.peers.wait_for("codex", lambda row: row.get("name") == "host-can-exit-before-terminal")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    assert not original["prompt_terminal"]
    assert owner.kill() < 0

    text = "terminal and answer recovered from history"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
        {"recv": item_query(), "capture_id": "recovered-page"}, {"gate": "recovered-page-held"},
        {"send": final_page(text), "reply_to": "recovered-page"},
    ], connection=2)
    reader = serve_codex(lab)
    lab.peers.wait_gate("codex", "recovered-page-held", connection=2)
    [held] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(held) == ref(original) and held["prompt_terminal"] and not held["final"]
    assert held["native_start_evidence"] == original["native_start_evidence"]
    terminal_ref = selected_turn(reader, held)["terminal_ref"]
    [source] = codex_evidence_rows(lab, "event_id=?", (terminal_ref["event_id"],))
    assert json.loads(source["payload"])["method"] == "thread/turns/list"
    lab.peers.release("codex", "recovered-page-held", connection=2)
    assert ref(delivered_answer(reader, receipt, text)) == ref(original)
    assert reader.close() == 0
    assert_read_only_recovery(lab, 2)
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize("bound", [False, True], ids=["before-turn-reply", "after-native-start"])
def test_codex_live_native_eof_recovers_written_original_without_replaying(lab, bound):
    original_steps = turn_steps() if bound else turn_steps()[:1]
    lab.peers.plan("codex", [
        *opening(lab), *original_steps, {"gate": "before-native-eof"},
        {"exit": 17, "fault": "native-eof-after-write"},
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "before-native-eof")
    original = head_when(mcp, receipt, lambda row: row["write_status"] == "written"
                         and (not bound or row["native_start_evidence"]))
    assert original["prompt_terminal"] is False
    [prompt_rpc] = lab.peers.received("codex", method="turn/start")
    client = prompt_rpc["params"]["clientUserMessageId"]
    text = "original round after live native EOF"
    items = [user_item(client), final_item(text)]
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [items]}),
    ], connection=2)
    lab.peers.release("codex", "before-native-eof")
    lab.peers.wait_for("codex", lambda row: row.get("fault") == "native-eof-after-write")
    restored = delivered_answer(mcp, receipt, text)
    assert ref(restored) == ref(original) and restored["write_status"] == "written"
    assert restored["native_start_evidence"]["kind"] == ("turn/started" if bound else "thread/turns/list")
    [waited] = mcp.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(waited) == ref(original) and waited["final"]
    assert mcp.close() == 0
    assert_read_only_recovery(lab, 2)
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def test_peer_signal_refuses_an_exited_or_unverified_identity(monkeypatch):
    signals = []
    identity = {"pid": 17, "birth": "original birth", "scope": "original boot"}
    monkeypatch.setattr(codex_service_cases.os, "kill", lambda pid, sig: signals.append((pid, sig)))
    for status in (native_process.ProcessExit.EXITED, native_process.ProcessExit.UNKNOWN):
        monkeypatch.setattr(codex_service_cases, "process_exit_state", lambda _: status)
        assert not signal_verified_peer(identity, signal.SIGTERM)
    assert signals == []
    monkeypatch.setattr(codex_service_cases, "process_exit_state", lambda _: native_process.ProcessExit.ALIVE)
    assert signal_verified_peer(identity, signal.SIGTERM)
    assert signals == [(identity["pid"], signal.SIGTERM)]


@pytest.mark.parametrize("writer_alive", [False, True], ids=["exited", "still-alive"])
def test_codex_takeover_follows_native_writer_arbitration(lab, writer_alive):
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"mark": "original-writer-idle"}])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    started = lab.peers.wait_for("codex", lambda row: row["event"] == "start")
    lab.peers.wait_for("codex", lambda row: row.get("name") == "original-writer-idle")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    assert not original["prompt_terminal"]

    pid = started["pid"]

    paused = False
    try:
        if writer_alive:
            writer = verify_peer_child(pid, owner.process.pid)
            paused = signal_verified_peer(writer, signal.SIGSTOP)
            assert paused
            eventually(lambda: process_status(pid), lambda state: state.startswith("T"))
        assert owner.kill() < 0
        if not writer_alive:
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 0)
            eventually(lambda: process_group_gone(pid), bool)

        text = "original round verified by the other app-server"
        lab.peers.plan("codex", [
            *initialize_steps(), *history_steps(lab.workspace, other_process=True,
                turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]}),
        ], connection=2)
        reader = serve_codex(lab)
        assert ref(delivered_answer(reader, receipt, text)) == ref(original)
        head_when(reader, receipt, lambda row: not row["attached"])
        assert_read_only_recovery(lab, 2)

        second_text = "new round after the verified writer exit"
        lab.peers.plan("codex", [
            *initialize_steps(), *resume_steps(lab.workspace, conflict=writer_alive),
            *([] if writer_alive else [*turn_steps(turn_id=SECOND_TURN),
                                       *finish_turn(lab, second_text, turn_id=SECOND_TURN)]),
        ], connection=3)
        followup = accepted(reader.call("followup", task_id=original["task_id"], request_key="explicit-after-crash",
                                       instruction="new question"), "codex")
        if writer_alive:
            refused = head_when(reader, followup, lambda row: row["write_status"] == "not_written")
            assert refused["diagnostic"]["code"] == "native_owner_conflict"
            assert process_status(pid).startswith("T")
            assert refused["diagnostic"]["method"] == "thread/resume"
            assert len(lab.peers.received("codex", connection=3, method="thread/resume")) == 1
            assert not lab.peers.received("codex", connection=3, method="turn/start")
        else:
            second = delivered_answer(reader, followup, second_text, native_turn=SECOND_TURN)
            assert second["turn_id"] != original["turn_id"]
            [old_send] = lab.peers.received("codex", method="turn/start")
            [new_send] = lab.peers.received("codex", connection=3, method="turn/start")
            [resumed] = lab.peers.received("codex", connection=3, method="thread/resume")
            assert resumed["params"]["threadId"] == old_send["params"]["threadId"] == new_send["params"]["threadId"]
            assert old_send["params"]["clientUserMessageId"] != new_send["params"]["clientUserMessageId"]
        assert answer_text(reader, original) == text
        assert reader.close() == 0
    finally:
        if paused:
            assert signal_verified_peer(writer, signal.SIGCONT)
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit")


@pytest.fixture(params=["same-group", "new-group", "new-session"])
def wrapped_writer(lab, request):
    launch_mode = request.param
    wrapper = lab.directory / "wrapped-codex"
    pid_file = lab.directory / "wrapper-pid"
    exit_wrapper = lab.directory / "exit-wrapper"
    held = lab.directory / "child-held-after-eof"
    release = lab.directory / "exit-app-server"
    wrapper.write_text("#!/usr/bin/env -S python3 -S -B\n" + dedent(f"""
        import os
        from pathlib import Path
        import subprocess
        import sys
        import time

        if sys.argv[1:2] == ["--held-child"]:
            del sys.argv[1]
            sys.path.insert(0, {str(BINARIES['codex'].parent)!r})
            from peer import Peer, main

            class HeldWriter(Peer):
                def next_message(self):
                    message = super().next_message()
                    if message is None:
                        os.close(1)
                        os.close(2)
                        Path({str(held)!r}).touch()
                        deadline = time.monotonic() + 25
                        while not Path({str(release)!r}).exists() and time.monotonic() < deadline:
                            time.sleep(0.01)
                    return message

            raise SystemExit(main("codex", peer_factory=HeldWriter))

        if sys.argv[1:] != ["app-server", "--listen", "stdio://"]:
            os.execv({str(BINARIES['codex'])!r}, [{str(BINARIES['codex'])!r}, *sys.argv[1:]])

        mode = {launch_mode!r}
        options = {{"start_new_session": True}} if mode == "new-session" else (
            {{"process_group": 0}} if mode == "new-group" else {{}})
        child = subprocess.Popen([sys.executable, "-S", "-B", __file__, "--held-child", *sys.argv[1:]], **options)
        Path({str(pid_file)!r}).write_text(str(os.getpid()), encoding="ascii")
        while child.poll() is None:
            if Path({str(exit_wrapper)!r}).exists():
                os._exit(19)
            time.sleep(0.01)
        raise SystemExit(child.returncode)
    """), encoding="utf-8")
    wrapper.chmod(0o700)
    try:
        yield wrapper, pid_file, exit_wrapper, held, release, launch_mode
    finally:
        exit_wrapper.touch()
        release.touch()


def test_dead_codex_launcher_with_a_live_stdio_successor_keeps_capacity(lab, wrapped_writer):
    wrapper, pid_file, exit_wrapper, held, release, _ = wrapped_writer
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"mark": "original-wrapped-writer"}])
    owner = serve_codex(lab, binary=wrapper)
    receipt = accepted(owner.dispatch("codex"), "codex")
    head = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    eventually(pid_file.is_file, bool)
    launcher = int(pid_file.read_text(encoding="ascii"))
    child = lab.peers.wait_for("codex", lambda event: event["event"] == "start")["pid"]
    exit_wrapper.touch()
    eventually(lambda: process_status(launcher), lambda state: not state or state.startswith("Z"))
    assert owner.kill() < 0
    eventually(held.exists, bool)
    try:
        lab.peers.plan("codex", [
            *initialize_steps(), *history_steps(
                lab.workspace, other_process=True, turns=[[terminal_turn(status="interrupted", completed_at=False)]],
            ),
        ], connection=2)
        reader = serve_codex(lab)
        retained = head_when(reader, receipt, lambda row: row.get("observation_end_basis"))
        assert ref(retained) == ref(head) and not retained["prompt_terminal"]
        assert db_read(lab, "SELECT state FROM v026_capacity WHERE operation_id=?", (head["operation_id"],)) == [("held",)]
        assert process_status(child) and not process_status(child).startswith("Z")
        methods = {message["method"] for message in lab.peers.received("codex", connection=2)}
        assert methods == {"initialize", "initialized", "thread/read", "thread/turns/list"}
    finally:
        release.touch()


@pytest.mark.parametrize("graceful", [False, True], ids=["host-killed", "service-closed"])
@pytest.mark.parametrize("reader_attached", [False, True], ids=["new-connection", "attached-reader"])
def test_codex_native_conflict_after_wrapper_exits_while_app_server_lives(
    lab, wrapped_writer, graceful, reader_attached,
):
    wrapper, pid_file, exit_wrapper, held, release, launch_mode = wrapped_writer
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"mark": "wrapped-writer-bound"}])
    owner = serve_codex(lab, binary=wrapper)
    receipt = accepted(owner.dispatch("codex"), "codex")
    first = lab.peers.wait_for("codex", lambda row: row["event"] == "start")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    eventually(pid_file.is_file, bool)
    wrapper_pid = int(pid_file.read_text(encoding="ascii"))
    child_pid = first["pid"]
    assert wrapper_pid != child_pid
    assert os.getpgid(child_pid) == (wrapper_pid if launch_mode == "same-group" else child_pid)
    assert os.getsid(child_pid) == (child_pid if launch_mode == "new-session" else wrapper_pid)
    assert process_status(wrapper_pid) and process_status(child_pid)
    exit_wrapper.touch()
    eventually(lambda: process_status(wrapper_pid), lambda state: not state or state.startswith("Z"))
    if graceful:
        assert owner.close() == 0
    else:
        assert owner.kill() < 0
    eventually(held.exists, bool)
    assert process_status(child_pid) and not process_status(child_pid).startswith("Z")
    if launch_mode != "same-group":
        eventually(lambda: process_group_gone(wrapper_pid), bool)
    exit_proof = "SELECT json_extract(head_json,'$.writer_exit_evidence') FROM codex_task WHERE task_id=?"
    assert db_read(lab, exit_proof, (original["task_id"],)) == [(None,)]

    text = "read original while wrapper's app-server still lives"
    plans = [*initialize_steps(), *history_steps(lab.workspace, other_process=True, turns=[[terminal_turn()]])]
    if reader_attached:
        plans += [{"recv": item_query(), "capture_id": "answer"}, {"gate": "keep-reader-attached"},
                  *resume_steps(lab.workspace, conflict=True),
                  {"gate": "conflict-before-answer"}, {"send": final_page(text), "reply_to": "answer"}]
    else:
        plans += history_steps(lab.workspace, other_process=True, items={TURN_ID: [[final_item(text)]]})
    lab.peers.plan("codex", plans, connection=2)
    reader = serve_codex(lab)
    if reader_attached:
        lab.peers.wait_gate("codex", "keep-reader-attached", connection=2)
        observed = head_when(reader, receipt, lambda row: row["prompt_terminal"])
        assert ref(observed) == ref(original) and observed["attached"] and not observed["final"]
        assert_read_only_recovery(lab, 2)
    else:
        assert ref(delivered_answer(reader, receipt, text)) == ref(original)
        head_when(reader, receipt, lambda row: not row["attached"])
        lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace, conflict=True)], connection=3)
        assert_read_only_recovery(lab, 2)
    refusal_connection = 2 if reader_attached else 3
    refused_turn = accepted(reader.call("followup", task_id=receipt["task_id"], instruction="no live writer takeover",
                                        request_key="while-child-is-alive"), "codex")
    if reader_attached:
        # The gate holds the peer's reply while its input continues to drain.
        lab.peers.wait_for(
            "codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "thread/resume",
            connection=2,
        )
        lab.peers.release("codex", "keep-reader-attached", connection=2)
    stopped = head_when(reader, refused_turn, lambda row: row["write_status"] == "not_written")
    assert stopped["diagnostic"]["code"] == "native_owner_conflict"
    assert stopped["diagnostic"]["method"] == "thread/resume"
    assert len(lab.peers.received("codex", connection=refusal_connection, method="thread/resume")) == 1
    assert not lab.peers.received("codex", connection=refusal_connection, method="turn/start")
    assert db_read(lab, exit_proof, (original["task_id"],)) == [(None,)]
    if reader_attached:
        lab.peers.release("codex", "conflict-before-answer", connection=2)
        eventually(lambda: answer_text(reader, original), lambda observed: observed == text)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=refusal_connection)

    release.touch()
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 0)
    eventually(lambda: process_group_gone(wrapper_pid if launch_mode == "same-group" else child_pid), bool)
    retry_connection = refusal_connection + 1
    lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN),
                            *finish_turn(lab, turn_id=SECOND_TURN)], connection=retry_connection)
    retry = accepted(reader.call("followup", task_id=receipt["task_id"], instruction="explicitly start new round",
                                 request_key="after-writer-exit"), "codex")
    delivered_answer(reader, retry, native_turn=SECOND_TURN,
                     on_status=codex_followup_check(lab, retry, connection=retry_connection))
    assert answer_text(reader, original) == text
    assert reader.close() == 0
    starts = [len(lab.peers.received("codex", connection=n, method="turn/start"))
              for n in range(1, retry_connection + 1)]
    assert starts == [1] + [0] * (retry_connection - 2) + [1]
    [resumed] = lab.peers.received("codex", connection=retry_connection, method="thread/resume")
    assert resumed["params"]["threadId"] == THREAD_ID
    assert [row["method"] for row in lab.peers.received("codex", connection=retry_connection)
            if row.get("method") in {"thread/resume", "turn/start"}] == ["thread/resume", "turn/start"]


@pytest.mark.parametrize("new_session", [False, True], ids=["new-group", "new-session"])
@pytest.mark.parametrize("graceful", [False, True], ids=["host-killed", "service-closed"])
def test_codex_native_conflict_tracks_actual_writer_after_stdio_handoff(lab, new_session, graceful):
    wrapper = lab.directory / "handoff-codex"
    first_launch = lab.directory / "first-writer-launched"
    successor = lab.directory / "stdio-successor"
    drop_pipe = lab.directory / "drop-inherited-pipe"
    dropped = lab.directory / "inherited-pipe-dropped"
    release = lab.directory / "exit-stdio-successor"
    wrapper.write_text("#!/usr/bin/env -S python3 -S -B\n" + dedent(f"""
        import os
        from pathlib import Path
        import subprocess
        import sys
        import time

        if sys.argv[1:2] == ["--successor"]:
            os.dup2(1, 19)
            for fd in (0, 1, 2):
                os.close(fd)
            temporary = Path({str(successor)!r} + ".tmp")
            temporary.write_text(str(os.getpid()), encoding="ascii")
            temporary.rename({str(successor)!r})
            deadline = time.monotonic() + 30
            while not Path({str(release)!r}).exists() and time.monotonic() < deadline:
                if not Path({str(dropped)!r}).exists() and Path({str(drop_pipe)!r}).exists():
                    os.close(19)
                    Path({str(dropped)!r}).touch()
                time.sleep(0.01)
            raise SystemExit(0)

        if sys.argv[1:] != ["app-server", "--listen", "stdio://"] or Path({str(first_launch)!r}).exists():
            os.execv({str(BINARIES['codex'])!r}, [{str(BINARIES['codex'])!r}, *sys.argv[1:]])
        Path({str(first_launch)!r}).touch()
        sys.path.insert(0, {str(BINARIES['codex'].parent)!r})
        from peer import Peer, main

        class BeforeHandoff(Peer):
            def run(self, steps):
                code = super().run(steps)
                options = {{"start_new_session": True}} if {new_session!r} else {{"process_group": 0}}
                child = subprocess.Popen([sys.executable, "-S", "-B", __file__, "--successor"], **options)
                self.record("stdio_handoff", successor_pid=child.pid)
                return code

        raise SystemExit(main("codex", peer_factory=BeforeHandoff))
    """), encoding="utf-8")
    wrapper.chmod(0o700)
    handoff = "handoff-after-opening"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"gate": handoff}, {"exit": 0}])
    owner = serve_codex(lab, binary=wrapper)
    try:
        receipt = accepted(owner.dispatch("codex"), "codex")
        original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
        original_pid = lab.peers.wait_for("codex", lambda row: row["event"] == "start")["pid"]
        lab.peers.release("codex", handoff)
        eventually(successor.is_file, bool)
        successor_pid = int(successor.read_text(encoding="ascii"))
        assert os.getpgid(successor_pid) == successor_pid
        assert os.getsid(successor_pid) == (successor_pid if new_session else original_pid)
        if graceful:
            assert owner.close() == 0
        else:
            assert owner.kill() < 0
        eventually(lambda: process_group_gone(original_pid), bool)
        assert (state := process_status(successor_pid)) and not state.startswith("Z")
        proof = "SELECT json_extract(head_json,'$.writer_exit_evidence') FROM codex_task WHERE task_id=?"
        assert db_read(lab, proof, (original["task_id"],)) == [(None,)]

        text = "original answer read without taking writer ownership"
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, other_process=True,
            turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]})], connection=2)
        reader = serve_codex(lab)
        assert ref(delivered_answer(reader, receipt, text)) == ref(original)
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
        for connection in (3, 4):
            if connection == 4:
                drop_pipe.touch()
                eventually(dropped.is_file, bool)
            lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace, conflict=True)],
                           connection=connection)
            retry = accepted(reader.call("followup", task_id=receipt["task_id"], instruction="still held by successor",
                                         request_key=f"while-handoff-writer-lives-{connection}"), "codex")

            status = head_when(reader, retry, lambda row: row["write_status"] == "not_written")
            assert status["diagnostic"]["code"] == "native_owner_conflict"
            assert status["diagnostic"]["method"] == "thread/resume"
            assert len(lab.peers.received("codex", connection=connection, method="thread/resume")) == 1
            assert not lab.peers.received("codex", connection=connection, method="turn/start")
            assert db_read(lab, proof, (original["task_id"],)) == [(None,)]
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=connection)

        release.touch()
        eventually(lambda: process_status(successor_pid), lambda state: not state or state.startswith("Z"))
        lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN),
                                *finish_turn(lab, turn_id=SECOND_TURN)], connection=5)
        receipt = accepted(reader.call("followup", task_id=original["task_id"], instruction="explicit new round",
                                       request_key="after-stdio-successor-exit"), "codex")
        delivered_answer(reader, receipt, native_turn=SECOND_TURN)
        assert answer_text(reader, original) == text
        assert reader.close() == 0
        assert [len(lab.peers.received("codex", connection=n, method="turn/start")) for n in range(1, 6)] == [1, 0, 0, 0, 1]
    finally:
        release.touch()


@pytest.mark.parametrize("refresh_by", ["restart", "status", "single-wait", "mixed-wait", "result"])
@pytest.mark.parametrize("stale_summary", [False, True], ids=["completed-summary", "interrupted-summary"])
def test_codex_refresh_after_external_writer_exit_keeps_original_turn_attribution(lab, refresh_by, stale_summary):
    initial_history_read = lab.directory / "initial-history-read"
    defer_retirement_recheck = dedent(f"""
        from pathlib import Path
        from chancery.tasks import retirement

        reconcile = retirement.reconcile_released_writers

        def reconcile_after_initial_history(state, *, task_id=None):
            # This case exercises takeover making the original stop decision
            # after its first history scan. Leave its process census active.
            if Path({str(initial_history_read)!r}).exists():
                return reconcile(state, task_id=task_id)
            return False

        retirement.reconcile_released_writers = reconcile_after_initial_history
    """)
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    owner = serve_codex(lab, env=child_probe(lab, defer_retirement_recheck, name="r7-original-writer"))
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    [(binding,)] = db_read(lab, "SELECT native_binding_json FROM codex_task_turn WHERE turn_id=?",
                           (original["turn_id"],))
    identity = json.loads(binding)["writer_process_identity"]
    assert owner.close() == 0
    eventually(lambda: native_process.native_writer_state(identity),
               lambda status: status is native_process.ProcessExit.EXITED)

    external_terminal = terminal_turn(OTHER_TURN)
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=OTHER_TURN),
        {"gate": "external-writer-holds-thread"}, terminal_frame(external_terminal),
    ], connection=2)
    competitor = peer_client.start(lab)
    peer_client.initialize(competitor)
    peer_client.request(competitor, "thread/resume", {
        "threadId": THREAD_ID, "cwd": str(lab.workspace), "excludeTurns": True,
    }, "external-resume")
    assert peer_client.reply(competitor, "external-resume")["result"]["thread"]["id"] == THREAD_ID
    peer_client.begin_turn(competitor)
    assert peer_client.reply(competitor, 1)["result"]["turn"]["id"] == OTHER_TURN
    assert peer_client.read(competitor)["method"] == "thread/status/changed"
    assert peer_client.read(competitor)["params"]["turn"]["id"] == OTHER_TURN
    lab.peers.wait_gate("codex", "external-writer-holds-thread", connection=2)

    unproved = terminal_turn(status="interrupted", completed_at=False)
    external_live = {**external_terminal, "status": "inProgress", "completedAt": None}
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, other_process=True, turns=[[external_live, unproved]]),
    ], connection=3)
    if refresh_by == "restart":
        env = child_probe(lab, defer_retirement_recheck + dedent("""
            from chancery.tasks import TaskService

            # Let this process settle R7a. The restarted service does the
            # first scheduled answer probe against the newly available history.
            TaskService.schedule_codex_answer_recovery = lambda *args, **kwargs: None
        """), name="r7-first-settlement")
    else:
        env = child_probe(lab, defer_retirement_recheck + dedent("""
            from time import time
            from chancery.state import codex_observation

            # Exercise this public entry after automatic probes have expired.
            codex_observation.time = lambda: time() + codex_observation.BACKGROUND_SECONDS + 5
        """), name="r7-expired-observation")
    reader = serve_codex(lab, env=env)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 0, connection=3)
    release_query = """
        SELECT t.terminal_kind,json_extract(t.outcome_json,'$.terminal_basis.reason'),t.terminal_at,
               c.state,c.release_basis,c.released_at,c.release_evidence_json
        FROM codex_task_turn t JOIN v026_capacity c USING(task_id,operation_id)
        WHERE t.turn_id=?
    """
    [released] = eventually(lambda: db_read(lab, release_query, (original["turn_id"],)),
                            lambda rows: rows[0][3] == "released")
    initial_history_read.touch()
    assert released[:2] == ("native_stop", "original_native_process_exited")
    assert released[2] and released[3:5] == ("released", "native_terminal") and released[5]
    assert competitor.child.poll() is None
    if refresh_by == "restart":
        assert reader.close() == 0
    else:
        eventually(lambda: db_read(lab, "SELECT ended_at FROM codex_answer_observation WHERE turn_id=?",
                                   (original["turn_id"],)), lambda rows: rows and rows[0][0] is not None)
    assert lab.peers.events("codex", connection=4) == []

    if not stale_summary:
        lab.peers.release("codex", "external-writer-holds-thread", connection=2)
        completed = peer_client.read(competitor)
        assert completed["method"] == "turn/completed" and completed["params"]["turn"] == external_terminal
        competitor.finish()
    current_history = [external_live, unproved] if stale_summary else [external_terminal, terminal_turn()]
    text = "verified text for the original local turn"
    items = {OTHER_TURN: [[final_item("foreign answer", OTHER_TURN)]], TURN_ID: [[final_item(text)]]}
    if refresh_by == "restart":
        lab.peers.plan("codex", [*initialize_steps(),
            *history_steps(lab.workspace, turns=[current_history], items=items, other_process=stale_summary)], connection=4)
        refreshed = serve_codex(lab)
    else:
        lab.peers.plan("codex", [
            *initialize_steps(), *history_steps(lab.workspace, items=items, other_process=stale_summary),
            {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID, "itemsView": "notLoaded"}},
             "capture_id": "updated-turns"}, {"gate": "before-updated-history"},
            {"send": {"result": {"data": current_history, "nextCursor": None,
                                 "backwardsCursor": None}}, "reply_to": "updated-turns"},
            *history_steps(lab.workspace, turns=[[external_terminal, terminal_turn()]]),
        ], connection=4)
        refreshed = reader
        task_id = original["task_id"]
        if refresh_by == "status":
            first_read = reader.call("status", task_id=task_id)
        elif refresh_by == "single-wait":
            first_read = reader.call("wait", task_id=task_id, seconds=0)
        elif refresh_by == "mixed-wait":
            [first_read] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
        else:
            first_read = reader.call("result", task_id=task_id, turn_id=original["turn_id"], section="answer")
        assert ref(first_read) == ref(original) and first_read["final"] is False
        lab.peers.wait_gate("codex", "before-updated-history", connection=4)
        for _ in range(3):
            assert not reader.call("status", task_id=task_id)["final"]
        assert lab.peers.events("codex", connection=5) == []
        lab.peers.release("codex", "before-updated-history", connection=4)

    final = head_when(refreshed, receipt, lambda row: row["prompt_terminal"] and row["final"])
    assert ref(final) == ref(original) and final["native_start_evidence"] == original["native_start_evidence"]
    assert (final["state"], final["terminal_kind"], final["stop_reason"]) == ("cancelled", "native_stop", "interrupted")
    assert final["terminal_basis"]["reason"] == "original_native_process_exited"
    answer, body = pages(refreshed, "result", task_id=original["task_id"], turn_id=original["turn_id"])
    assert ref(answer) == ref(original) and answer["final"] and body == text
    assert answer["terminal_basis"] == final["terminal_basis"]
    assert db_read(lab, release_query, (original["turn_id"],)) == [released]
    [row] = details(refreshed, original["task_id"], "turns")["turns"]
    assert ref(row) == ref(original) and row["native_turn_id"] == TURN_ID
    assert db_read(lab, "SELECT operation_id FROM codex_operation") == [(original["operation_id"],)]
    assert refreshed.close() == 0
    if stale_summary:
        assert competitor.child.poll() is None
        lab.peers.release("codex", "external-writer-holds-thread", connection=2)
        assert peer_client.read(competitor)["params"]["turn"] == external_terminal
        competitor.finish()
    assert {request["params"]["turnId"] for request in lab.peers.received("codex", connection=4,
                                                                          method="thread/items/list")} == {TURN_ID}
    assert [len(lab.peers.received("codex", connection=index, method="turn/start")) for index in (1, 2, 3, 4)] == [1, 1, 0, 0]
    read_methods = {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
    for connection in (3, 4):
        assert all(message.get("method") in read_methods for message in lab.peers.received("codex", connection=connection))
    assert lab.peers.events("codex", connection=5) == []


def start_round_waiting_for_codex_history(lab, mcp, connection, thread_id):
    gate = "disconnect-original"
    lab.peers.plan("codex", [*opening(lab, thread_id=thread_id), *turn_steps(thread_id=thread_id),
                            {"gate": gate}, {"exit": 17}], connection=connection)
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, thread_id=thread_id, other_process=True,
        turns=[[terminal_turn(status="interrupted", completed_at=False)]],
    )], connection=connection + 1)
    receipt = accepted(mcp.dispatch("codex", key=f"needs-history-{connection}"), "codex")
    original = head_when(mcp, receipt, lambda row: row["native_start_evidence"])
    lab.peers.release("codex", gate, connection=connection)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=connection + 1)
    eventually(lambda: db_read(lab, """
        SELECT json_extract(head_json,'$.resources_released') FROM codex_task WHERE task_id=?
    """, (original["task_id"],)), lambda rows: rows == [(1,)])
    return original


def detached_codex_peer(lab, *, placement="session", stop_on_term=False, close_after_orphaning=False,
                        successor_release=None):
    wrapper = lab.directory / "early-observation-codex"
    use_wrapper = lab.directory / "fail-next-observation"
    launcher = lab.directory / "observation-launcher-pid"
    held = lab.directory / "detached-observation-held"
    release = lab.directory / "release-detached-observation"
    child_pid = lab.directory / "detached-observation-pid"
    orphan = lab.directory / "orphan-detached-observation"
    wrapper.write_text("#!/usr/bin/env -S python3 -S -B\n" + dedent(f"""
        import os
        from pathlib import Path
        import select
        import signal
        import subprocess
        import sys
        import time

        if sys.argv[1:2] == ["--survivor"]:
            deadline = time.monotonic() + 25
            while not Path(sys.argv[2]).exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            raise SystemExit(0)

        if sys.argv[1:2] == ["--detached"]:
            del sys.argv[1]
            sys.path.insert(0, {str(BINARIES['codex'].parent)!r})
            from peer import Peer, main

            class DetachedReader(Peer):
                def run(self, steps):
                    pid = Path({str(child_pid)!r})
                    pending = pid.with_suffix(".tmp")
                    pending.write_text(str(os.getpid()), encoding="ascii")
                    pending.replace(pid)
                    code = super().run(steps)
                    if {close_after_orphaning!r}:
                        parent = int(Path({str(launcher)!r}).read_text(encoding="ascii"))
                        Path({str(orphan)!r}).touch()
                        deadline = time.monotonic() + 3
                        while os.getppid() == parent and time.monotonic() < deadline:
                            time.sleep(0.01)
                        assert os.getppid() != parent
                    if {successor_release is not None!r}:
                        successor = subprocess.Popen(
                            [sys.executable, "-S", "-B", __file__, "--survivor", {str(successor_release)!r}],
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            process_group=0,
                        )
                        self.record("successor_started", pid=successor.pid)
                    terminated = False

                    def finish_on_term(*_):
                        nonlocal terminated
                        self.record("cleanup_term_received")
                        terminated = True

                    if {stop_on_term!r}:
                        signal.signal(signal.SIGTERM, finish_on_term)
                    for fd in (0, 1, 2):
                        os.close(fd)
                    self.record("stdio_closed_while_alive")
                    Path({str(held)!r}).touch()
                    deadline = time.monotonic() + 20
                    while not terminated and not Path({str(release)!r}).exists() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    return code

            raise SystemExit(main("codex", peer_factory=DetachedReader))

        if sys.argv[1:] != ["app-server", "--listen", "stdio://"] or not Path({str(use_wrapper)!r}).exists():
            os.execv({str(BINARIES['codex'])!r}, [{str(BINARIES['codex'])!r}, *sys.argv[1:]])
        Path({str(use_wrapper)!r}).unlink()
        Path({str(launcher)!r}).write_text(str(os.getpid()), encoding="ascii")
        if not select.select([0], [], [], 5)[0]:
            raise SystemExit(98)
        command = [sys.executable, "-S", "-B", __file__, "--detached", *sys.argv[1:]]
        if {placement == 'owned'!r}:
            os.execv(sys.executable, command)
        options = {{"start_new_session": True}} if {placement == 'session'!r} else {{"process_group": 0}}
        child = subprocess.Popen(command, **options)
        deadline = time.monotonic() + 15
        while (child.poll() is None and not Path({str(held)!r}).exists() and not Path({str(orphan)!r}).exists()
               and time.monotonic() < deadline):
            time.sleep(0.01)
        os._exit(0)
    """), encoding="utf-8")
    wrapper.chmod(0o700)
    return wrapper, use_wrapper, launcher, child_pid, release


def deny_observer_signal(child_pid, attempts):
    return dedent(f"""
        from pathlib import Path
        import os
        from chancery.native import process

        observed_pid = Path({str(child_pid)!r})
        send_group = os.killpg

        def record_signal(pid, sig):
            if not sig or not observed_pid.is_file() or pid != int(observed_pid.read_text()):
                return False
            with Path({str(attempts)!r}).open("a") as log:
                log.write(str(int(sig)) + "\\n")
            return True

        def deny_group_cleanup(pgid, sig):
            if not record_signal(pgid, sig):
                return send_group(pgid, sig)

        os.killpg = deny_group_cleanup

        # Exercise the old per-PID path on the baseline without applying a signal.
        if hasattr(process, "signal_process"):
            send = process.signal_process

            def deny_cleanup(identity, sig):
                return False if record_signal(identity["pid"], sig) else send(identity, sig)

            process.signal_process = deny_cleanup
    """)


def observation_exit_probe(launcher, states, filled, deadline, *, controlled_live, final_census, fill_once):
    return dedent(f"""
        import json
        import os
        from pathlib import Path
        from threading import local
        from chancery.native import process
        from chancery.native.transport import Transport

        target = Path({str(launcher)!r})
        states = Path({str(states)!r})
        filled = Path({str(filled)!r})
        classify = Transport.observation_exit
        context = local()

        def target_transport(transport):
            return target.is_file() and target.read_text() == str(transport.pid)

        if {controlled_live!r}:
            clock = process.monotonic
            observe = process.StdioProcessTracker.observe

            def controlled_clock():
                sampled = getattr(context, "scan_time", None)
                return clock() if sampled is None else sampled

            def observe_live(tracker):
                launch = tracker._launcher
                if launch is None or not target.is_file() or target.read_text() != str(launch["pid"]):
                    return observe(tracker)
                # Preserve the live stdio witness under test runner preemption.
                # The descriptor-race probe advances this clock at its chosen key read.
                context.scan_time = clock()
                try:
                    return observe(tracker)
                finally:
                    del context.scan_time

            process.monotonic = controlled_clock
            process.StdioProcessTracker.observe = observe_live

        if {deadline is not None!r}:
            from chancery.tasks import observations

            deadline = Path({str(deadline) if deadline is not None else None!r})

            class RecordDeadline(observations._RetiringObservation):
                def __init__(self, inspect, diagnose, state, release_after, check_after):
                    super().__init__(inspect, diagnose, state, release_after, check_after)
                    if state is process.ProcessExit.UNKNOWN and target_transport(inspect.__self__):
                        deadline.write_text(json.dumps([check_after, release_after]), encoding="ascii")

            observations._RetiringObservation = RecordDeadline

        if {final_census!r}:
            scan_stdio = process._scan_stdio
            platform = "darwin" if process.sys.platform == "darwin" else "linux"
            candidate_method = f"_{{platform}}_stdio_candidates"
            native_candidates = getattr(process, candidate_method)
            expired_once = False

            def fixture_exit_candidates(launch):
                if getattr(context, "controlled_exit", False):
                    # This exit case has no unwitnessed native descendants. Use
                    # the live pytest parent as the unrelated descriptor case.
                    return {{os.getppid()}}, {{os.getppid()}}
                return native_candidates(launch)

            def expire_first_exit_scan(launch, keys, stdout_key, seen, verified, pending=(), deadline=None):
                global expired_once
                tracker = getattr(context, "tracker", None)
                if tracker is not None and tracker._exit_blocker() is None:
                    if not expired_once:
                        expired_once = True
                        deadline = process.monotonic()
                    else:
                        # Exercise a complete follow-up census with real exit
                        # checks and a controlled descriptor sampling budget.
                        context.controlled_exit = True
                        context.scan_time = deadline - process._OBSERVATION_SCAN_BUDGET
                return scan_stdio(launch, keys, stdout_key, seen, verified, pending, deadline)

            setattr(process, candidate_method, fixture_exit_candidates)
            process._scan_stdio = expire_first_exit_scan

        if {fill_once!r}:
            query = process._darwin_pidinfo()

            def fill_once(pid, flavor, arg, buffer, length):
                if not getattr(context, "controlled_exit", False) or flavor != 1 or buffer is None or filled.exists():
                    return query(pid, flavor, arg, buffer, length)
                first = context.full_buffer
                if first is None:
                    context.full_buffer = pid, length
                    return length
                used = query(pid, flavor, arg, buffer, length)
                if first is not None and first[0] == pid and first[1] < length and 0 <= used < length:
                    filled.touch()
                return used

            process._darwin_pidinfo = lambda: fill_once

        def trace_exit(transport, rescan):
            if not target_transport(transport):
                return classify(transport, rescan)
            tracker = transport.process_tracker
            context.tracker = tracker
            context.full_buffer = None
            try:
                state, processes = classify(transport, rescan)
            finally:
                context.tracker = None
                context.full_buffer = None
                context.controlled_exit = False
                context.scan_time = None
            with states.open("a", encoding="ascii") as log:
                print(state.name, file=log)
            if state is process.ProcessExit.UNKNOWN:
                with states.with_name("observation-exit-checks").open("a", encoding="ascii") as log:
                    issue = getattr(tracker, "exit_diagnostic", None)
                    if issue is None:
                        reason = "stdio_tracking_unavailable" if tracker is None else "transport_resources_unreleased"
                        issue = {{"reason": reason}}
                    print(json.dumps(issue), file=log)
            return state, processes

        Transport.observation_exit = trace_exit
    """)


@pytest.mark.parametrize("placement, exit_mode", [
    pytest.param("session", "unverified", id="unverified-before-handshake"),
    pytest.param("session", "natural", id="verified-after-handshake"),
    pytest.param("session", "natural-list-full", id="natural-exit-during-fd-list-growth",
                 marks=pytest.mark.skipif(sys.platform != "darwin", reason="Uses Darwin FD list sizing")),
    pytest.param("group", "yield", id="live-in-other-group"),
    pytest.param("session", "retained", id="detached-survivor-exits-naturally"),
    pytest.param("group", "unstable", id="verified-session-with-unstable-descriptors"),
    pytest.param("group", "successor", id="surviving-session-successor"),
    pytest.param("owned", "owned", id="transport-owned-observer-stops"),
])
def test_codex_detached_observation_keeps_slot_until_verified_exit_or_quarantine(lab, placement, exit_mode):
    before_initialize = exit_mode == "unverified"
    natural_exit = exit_mode in {"natural", "natural-list-full"}
    held_open = exit_mode in {"yield", "retained", "unstable", "successor"}
    unstable = exit_mode in {"unstable", "successor"}
    yielding_other = exit_mode in {"yield", "unstable"}
    release_successor = lab.directory / "release-observation-successor"
    observed_successor = lab.directory / "observed-session-successor.json"
    wrapper, use_wrapper, launcher, child_pid, release = detached_codex_peer(
        lab, placement=placement, stop_on_term=placement == "owned", close_after_orphaning=unstable,
        successor_release=release_successor if exit_mode == "successor" else None,
    )
    attempts = lab.directory / "observation-cleanup-attempts"
    fd_changed = lab.directory / "observed-descriptor-race"
    states = lab.directory / "observation-exit-states"
    filled = lab.directory / "final-descriptor-list-filled"
    deadline = lab.directory / "isolation-deadline" if before_initialize else None
    probe = observation_exit_probe(launcher, states, filled, deadline,
                                   controlled_live=natural_exit or unstable, final_census=natural_exit,
                                   fill_once=exit_mode == "natural-list-full")
    if held_open:
        probe += deny_observer_signal(child_pid, attempts)
        if unstable:
            probe += dedent(f"""
                read_key = process._process_pipe_key
                prior = set()
                changed = Path({str(fd_changed)!r})

                def unstable_key(pid, fd):
                    key = read_key(pid, fd)
                    if not key or not observed_pid.is_file() or pid != int(observed_pid.read_text()):
                        return key
                    descriptor = pid, fd
                    if descriptor in prior:
                        prior.remove(descriptor)
                        if getattr(context, "scan_time", None) is not None and not changed.exists():
                            # The first timed-out key check must not discard the
                            # same-session witness established before it.
                            context.scan_time += process._OBSERVATION_SCAN_BUDGET + .02
                            changed.touch()
                        return None
                    prior.add(descriptor)
                    return key

                process._process_pipe_key = unstable_key
            """)
        if exit_mode == "successor":
            probe += dedent(f"""
                import json

                scan = process._scan_stdio

                def record_successor(*args, **kwargs):
                    census = scan(*args, **kwargs)
                    if observed_pid.is_file():
                        parent = int(Path({str(launcher)!r}).read_text())
                        for member in census.members:
                            if member["pid"] in (int(observed_pid.read_text()), parent):
                                continue
                            try:
                                if os.getsid(member["pid"]) != parent:
                                    continue
                            except ProcessLookupError:
                                continue
                            witness = Path({str(observed_successor)!r})
                            staged = witness.with_suffix(".tmp")
                            staged.write_text(json.dumps(member), encoding="utf-8")
                            staged.replace(witness)
                    return census

                process._scan_stdio = record_successor
            """)
    pythonpath = lab.env.get("PYTHONPATH")
    if pythonpath:
        # Run the outer F6 probe too when this test is selected by the controlled experiment.
        for entry in pythonpath.split(os.pathsep):
            existing = os.path.join(entry, "sitecustomize.py")
            if os.path.isfile(existing):
                probe = f"from runpy import run_path\nrun_path({existing!r})\n" + probe
                break
    env = child_probe(lab, probe, name="observation-exit-probe")
    if pythonpath:
        env["PYTHONPATH"] += os.pathsep + pythonpath
    mcp = serve_codex(lab, binary=wrapper, env=env)
    try:
        thread_ids = [f"00000000-0000-7000-8000-{300 + index:012d}" for index in range(3)]
        originals = [start_round_waiting_for_codex_history(lab, mcp, 2 * index + 1, thread_id)
                     for index, thread_id in enumerate(thread_ids)]
        if before_initialize:
            disconnect = [{"recv": {"method": "initialize"}}]
        else:
            disconnect = [*initialize_steps(), *history_steps(lab.workspace, thread_id=thread_ids[0]),
                          {"recv": {"method": "thread/turns/list"}}]
        lab.peers.plan("codex", [*disconnect, {"gate": "observer-before-disconnect"}, {"exit": 0}], connection=7)
        unavailable = {"error": {"code": -32603, "message": "offline history not available"}}
        held_thread_read = [*initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "scoped-read"},
                            {"gate": "budget-held"}, {"send": unavailable, "reply_to": "scoped-read"}]
        lab.peers.plan("codex", held_thread_read, connection=9)
        if yielding_other:
            params = {"threadId": thread_ids[1], "turnId": TURN_ID}
            lab.peers.plan("codex", [
                *initialize_steps(), *history_steps(lab.workspace, thread_id=thread_ids[1], turns=[[terminal_turn()]]),
                {"recv": {"method": "thread/items/list", "params": params}, "capture_id": "retryable-page"},
                {"gate": "budget-held"}, {"send": unavailable, "reply_to": "retryable-page"},
                respond_to("thread/items/list", params, {"result": {"data": [], "nextCursor": None}}),
            ], connection=8)
        else:
            lab.peers.plan("codex", held_thread_read, connection=8)
        task = originals[0]["task_id"]

        def connections():
            return set(db_read(lab, "SELECT connection_id FROM codex_connection WHERE task_id=?", (task,)))

        prior = connections()
        use_wrapper.touch()
        mcp.call("wait", tasks=[ref(row) for row in originals], seconds=0)
        first = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=7)
        lab.peers.wait_gate("codex", "observer-before-disconnect", connection=7)
        [(connection,)] = connections() - prior

        def diagnostics(kind):
            return [json.loads(payload) for (payload,) in db_read(lab, """
                SELECT payload FROM codex_evidence WHERE task_id=? AND connection_id=? AND kind=? ORDER BY event_id
            """, (task, connection, kind))]

        if unstable:
            eventually(fd_changed.is_file, bool)
        lab.peers.release("codex", "observer-before-disconnect", connection=7)
        cut = lab.peers.wait_for("codex", lambda row: row["event"] == "stdio_closed_while_alive", connection=7)
        launcher_pid = int(launcher.read_text(encoding="ascii"))
        assert (first["pid"] == launcher_pid) is (placement == "owned")
        assert os.getpgid(first["pid"]) == first["pid"]
        assert os.getsid(first["pid"]) == (first["pid"] if placement == "session" else launcher_pid)
        if placement != "owned":
            eventually(lambda: process_group_gone(launcher_pid), bool)
        lab.peers.wait_gate("codex", "budget-held", connection=8)
        if before_initialize:
            # Also exercise a caller that reaches its next check after the isolation deadline.
            time.sleep(max(0, cut["monotonic_ns"] / 1e9 + 2.65 - time.monotonic()))
        if placement != "owned" and not natural_exit:
            time.sleep(0.6)
            assert (state := process_status(first["pid"])) and not state.startswith("Z")
        if not before_initialize:
            assert not lab.peers.events("codex", connection=9)

        if exit_mode == "successor":
            successor = lab.peers.wait_for("codex", lambda row: row["event"] == "successor_started", connection=7)
            pid = successor["pid"]
            assert os.getsid(pid) == launcher_pid and os.getpgid(pid) == pid
            witness = eventually(lambda: json.loads(observed_successor.read_text()) if observed_successor.is_file() else {},
                                 lambda row: row.get("pid") == pid)
            release.touch()
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=7)
            eventually(lambda: process_status(first["pid"]), lambda info: not info or info.startswith("Z"))
            after_exit = time.monotonic()
        else:
            pid = first["pid"]
            after_exit = cut["monotonic_ns"] / 1e9
            witness = native_process.process_identity(pid)
        if natural_exit:
            eventually(lambda: diagnostics("observation_cleanup_incomplete"), bool)
            held_decisions = states.read_text(encoding="ascii").splitlines()
            assert set(held_decisions) == {"ALIVE"}, held_decisions
            assert not lab.peers.events("codex", connection=9)
            assert (state := process_status(pid)) and not state.startswith("Z")
            release.touch()
            exited = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=7)
        if held_open:
            time.sleep(max(0, after_exit + 3.4 - time.monotonic()))
            assert (state := process_status(pid)) and not state.startswith("Z")
            assert not lab.peers.events("codex", connection=9), "A known live app-server still occupies its slot"
            assert not attempts.exists(), "The observer is outside the Transport's process group"
            diagnostic = eventually(lambda: diagnostics("observation_cleanup_incomplete"), bool)[-1]
            assert diagnostic["code"] == "native_observation_cleanup_incomplete"
            assert diagnostic["process_exited"] is False and diagnostic["slot_retained"] is True
            assert diagnostic["turn_id"] == originals[0]["turn_id"] and witness is not None
            assert any(all(row[key] == value for key, value in witness.items()) for row in diagnostic["processes"])
            if exit_mode == "successor":
                assert {row["pid"] for row in diagnostic["processes"]} == {pid}
            if yielding_other:
                # A retrying reader yields the other slot while this peer still holds its own.
                lab.peers.release("codex", "budget-held", connection=8)
            else:
                release_at = time.monotonic_ns()
                (release_successor if exit_mode == "successor" else release).touch()

        later = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=9, timeout=8)
        if before_initialize:
            assert (state := process_status(first["pid"])) and not state.startswith("Z")
            isolated_at, release_after = json.loads(deadline.read_text(encoding="ascii"))
            assert release_after == isolated_at + 3
            assert later["monotonic_ns"] / 1e9 >= release_after
            [diagnostic] = diagnostics("observation_slot_released")
            assert diagnostic["code"] == "native_observation_exit_unverified"
            assert diagnostic["process_exited"] is None and diagnostic["quarantine_seconds"] == 3
            decisions = states.read_text(encoding="ascii").splitlines()
            assert decisions[-1] == "UNKNOWN" and "EXITED" not in decisions
        elif natural_exit:
            latency = later["monotonic_ns"] - exited["monotonic_ns"]
            (lab.directory / "observer-exit-to-next-start-ns").write_text(str(latency), encoding="ascii")
            assert latency >= 0 and (not (state := process_status(pid)) or state.startswith("Z"))
            assert diagnostics("observation_slot_released") == []
            if exit_mode == "natural-list-full":
                assert filled.is_file(), "the final descriptor query did not use the initially full buffer"
            decisions = states.read_text(encoding="ascii").splitlines()
            assert decisions[0] == "ALIVE" and decisions[-1] == "EXITED", decisions
            assert "UNKNOWN" in decisions[len(held_decisions):], decisions
            checks = [json.loads(line) for line in states.with_name("observation-exit-checks").read_text().splitlines()]
            assert any(scan.get("reason") == "process_scan_budget_exhausted"
                       for check in checks for scan in check.get("scans", ()))
            for diagnostic in diagnostics("observation_cleanup_incomplete"):
                assert [member["pid"] for member in diagnostic["processes"]] == [pid]
        elif placement == "owned":
            assert any(row["event"] == "cleanup_term_received" for row in lab.peers.events("codex", connection=7))
            assert not (state := process_status(first["pid"])) or state.startswith("Z")
            assert diagnostics("observation_cleanup_incomplete") == diagnostics("observation_slot_released") == []
        elif yielding_other:
            assert (state := process_status(first["pid"])) and not state.startswith("Z")
            [yielded] = [row for row in lab.peers.events("codex", connection=8) if row["event"] == "exit"]
            assert yielded["monotonic_ns"] <= later["monotonic_ns"]
            assert len(lab.peers.received("codex", connection=8, method="thread/items/list")) == 1
        elif held_open:
            assert later["monotonic_ns"] >= release_at
            assert not (state := process_status(pid)) or state.startswith("Z")
            assert not attempts.exists()
        release.touch()
        for connection in (8, 9):
            lab.peers.release("codex", "budget-held", connection=connection)
        assert mcp.close() == 0
        assert all(message.get("method") in {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
                   for connection in (7, 8, 9) for message in lab.peers.received("codex", connection=connection))
    finally:
        release.touch()
        release_successor.touch()


@pytest.mark.parametrize("resume_reply", [False, True], ids=["reply-lost", "writer-projection-failed"])
def test_codex_observation_that_sent_resume_never_authorizes_cleanup(lab, resume_reply):
    owner, _, original = start_with_answer_held(lab)
    assert owner.close() == 0
    wrapper, use_wrapper, launcher, child_pid, release = detached_codex_peer(lab, placement="owned")
    attempts = lab.directory / "resume-observation-cleanup"
    projection_failed = lab.directory / "resume-projection-failed"
    probe = deny_observer_signal(child_pid, attempts) + dedent(f"""
        from chancery.common import ToolError
        from chancery.tasks import codex_controller as controller

        persist = controller.codex_event

        def project(db, task, event, **kwargs):
            if event["kind"] == "thread_bound" and event.get("method") == "thread/resume":
                Path({str(projection_failed)!r}).touch()
                raise ToolError("audit_unavailable", "offline writer projection failure")
            return persist(db, task, event, **kwargs)

        controller.codex_event = project
    """)
    env = child_probe(lab, probe, name="resume-cannot-clean-up")
    resume = resume_steps(lab.workspace) if resume_reply else [{"recv": {"method": "thread/resume"}}]
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
        {"recv": item_query(), "capture_id": "unfinished-answer"}, {"gate": "ready-to-resume"},
        *resume, {"gate": "resume-received"}, {"exit": 0},
    ], connection=2)
    use_wrapper.touch()
    mcp = serve_codex(lab, binary=wrapper, env=env)
    try:
        started = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=2)
        lab.peers.wait_gate("codex", "ready-to-resume", connection=2)
        followup = mcp.begin_call("followup", task_id=original["task_id"], request_key="resume-without-local-writer",
                                  instruction="explicitly continue")
        lab.peers.release("codex", "ready-to-resume", connection=2)
        accepted(mcp.receive_call(followup), "codex")
        lab.peers.wait_gate("codex", "resume-received", connection=2)
        [sent] = lab.peers.received("codex", connection=2, method="thread/resume")
        if resume_reply:
            eventually(projection_failed.is_file, bool)
            [(wire_reply,)] = db_read(lab, """
                SELECT payload FROM codex_evidence WHERE task_id=? AND kind='native_record'
                  AND json_extract(payload,'$.direction')='in' AND json_extract(payload,'$.method')='thread/resume'
            """, (original["task_id"],))
            assert json.loads(wire_reply)["frame"]["id"] == sent["id"]

        lab.peers.release("codex", "resume-received", connection=2)
        lab.peers.wait_for("codex", lambda row: row["event"] == "stdio_closed_while_alive", connection=2)
        assert started["pid"] == int(launcher.read_text(encoding="ascii")) == os.getpgid(started["pid"])
        diagnostic = eventually(
            lambda: details(mcp, original["task_id"], "resource").get("observation_slot_diagnostic"),
            lambda row: row and row["code"] == "native_observation_cleanup_incomplete", timeout=9,
        )
        assert diagnostic["turn_id"] == original["turn_id"] and diagnostic["slot_retained"] is True
        assert (state := process_status(started["pid"])) and not state.startswith("Z")
        assert not attempts.exists(), "A connection that sent thread/resume is ineligible for observation cleanup"
        assert len(lab.peers.received("codex", method="turn/start")) == 1
        assert mcp.close() == 0
    finally:
        release.touch()


def test_codex_batched_history_observations_share_process_slots_and_start_rate(lab):
    mcp = serve_codex(lab)
    tasks = 8
    thread_ids = [f"00000000-0000-7000-8000-{100 + index:012d}" for index in range(tasks)]
    originals = [start_round_waiting_for_codex_history(lab, mcp, 2 * index + 1, thread_id)
                 for index, thread_id in enumerate(thread_ids)]
    observers = range(2 * tasks + 1, 3 * tasks + 1)
    gate = "before-observation-thread-read"
    for connection in observers:
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "scoped-read"},
            {"gate": gate},
            {"send": {"error": {"code": -32603, "message": "offline history not available"}},
             "reply_to": "scoped-read"},
        ], connection=connection)

    result = mcp.call("wait", tasks=[ref(row) for row in originals], seconds=0)
    assert {row["turn_id"] for row in result["unknown"]} == {row["turn_id"] for row in originals}

    def launched():
        return [(connection, row) for connection in observers for row in lab.peers.events("codex", connection=connection)
                if row["event"] == "start"]

    def alive():
        return [row["pid"] for _, row in launched()
                if (status := process_status(row["pid"])) and not status.startswith("Z")]

    first = observers.start
    for connection in (first, first + 1):
        lab.peers.wait_gate("codex", gate, connection=connection)
    # Both slots are held for longer than the minimum start spacing. A batch
    # without a shared limit has time to start all its other processes.
    time.sleep(0.7)
    assert len(alive()) == len(launched()) == 2
    for _ in range(3):
        assert len(mcp.call("wait", tasks=[ref(row) for row in originals], seconds=0)["unknown"]) == tasks

    # One original read closes at a time. A queued task must get its slot
    # without another MCP call, while the other occupied slot stays held.
    for connection in observers:
        lab.peers.release("codex", gate, connection=connection)
        exited = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=connection)
        if (next_connection := connection + 2) in observers:
            started = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=next_connection)
            assert started["monotonic_ns"] >= exited["monotonic_ns"]
            lab.peers.wait_gate("codex", gate, connection=next_connection)
            assert len(alive()) == 2
    eventually(alive, lambda pids: not pids)

    starts = sorted(row["monotonic_ns"] for _, row in launched())
    assert len(starts) == tasks
    assert min(later - earlier for earlier, later in zip(starts, starts[1:])) >= 150_000_000
    assert {request["params"]["threadId"] for connection in observers
            for request in lab.peers.received("codex", connection=connection, method="thread/read")} == set(thread_ids)
    assert all({message["method"] for message in lab.peers.received("codex", connection=connection)}
               == {"initialize", "initialized", "thread/read"} for connection in observers)
    assert lab.peers.events("codex", connection=observers.stop) == []
    assert mcp.close() == 0


def test_codex_rapid_reads_preserve_each_task_observation_backoff(lab):
    mcp = serve_codex(lab)
    original = start_round_waiting_for_codex_history(lab, mcp, 1, THREAD_ID)
    cursor = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)["monotonic_ns"]
    for connection, minimum_ns in enumerate((450_000_000, 900_000_000, 1_800_000_000), 3):
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, other_process=True,
            turns=[[terminal_turn(status="interrupted", completed_at=False)]]),
        ], connection=connection)

        def poll():
            assert not mcp.call("status", task_id=original["task_id"])["final"]
            mcp.call("wait", tasks=[ref(original)], seconds=0)
            return lab.peers.events("codex", connection=connection)

        events = eventually(poll, lambda rows: any(row["event"] == "start" for row in rows))
        [started] = [row for row in events if row["event"] == "start"]
        assert started["monotonic_ns"] - cursor >= minimum_ns
        cursor = lab.peers.wait_for("codex", lambda row: row["event"] == "exit",
                                    connection=connection)["monotonic_ns"]
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def fail_history_write_intent(lab, thread_ids):
    fault = lab.directory / "history-intent-fault"
    fault.mkdir()
    allow = fault / "allow"
    env = child_probe(lab, f"""
        from pathlib import Path
        import sqlite3
        from chancery.tasks import codex_controller as controller

        persist = controller.codex_event
        directory = Path({str(fault)!r})
        threads = {tuple(thread_ids)!r}

        def project(db, task, event, **kwargs):
            raw = event.get("raw") or {{}}
            if (event["kind"] == "native_record" and raw.get("direction") == "out"
                    and raw.get("method") == "thread/items/list" and raw.get("thread_id") in threads
                    and not (directory / "allow").exists()):
                raise sqlite3.OperationalError("offline history write-intent failure")
            if (event["kind"] == "answer" and event.get("reason") == "native_write_intent_unavailable"
                    and event.get("thread_id") in threads):
                (directory / event["thread_id"]).touch()
            return persist(db, task, event, **kwargs)

        controller.codex_event = project
    """, name="history-intent-failure")
    return env, [fault / thread_id for thread_id in thread_ids], allow


@pytest.mark.parametrize("observer", [False, True], ids=["original-writer", "new-observer"])
def test_codex_failed_history_write_intent_retains_terminal_evidence_and_can_retry(lab, observer):
    env, [emitted], allow = fail_history_write_intent(lab, [THREAD_ID])
    text = "ordinary history can be retried when its intent becomes durable"
    answer = history_steps(lab.workspace, items={TURN_ID: [[final_item(text)]]})
    if observer:
        owner, _, original = start_with_answer_held(lab)
        assert owner.close() == 0
        connection = 2
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
                                *answer], connection=connection)
        mcp = serve_codex(lab, env=env)
    else:
        connection = 1
        lab.peers.plan("codex", [*opening(lab), *turn_steps(), *answer, terminal_frame(terminal_turn())])
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
                                *answer], connection=2)
        mcp = serve_codex(lab, env=env)
        original = accepted(mcp.dispatch("codex"), "codex")

    eventually(emitted.is_file, bool)
    assert not lab.peers.received("codex", connection=connection, method="thread/items/list")
    failed = head_when(mcp, original, lambda row: (row.get("answer_attribution") or {}).get("reason")
                       == "native_write_intent_unavailable")
    assert failed["prompt_terminal"] and not failed["final"]
    waited = mcp.call("wait", task_id=failed["task_id"], seconds=0)
    result = mcp.call("result", task_id=failed["task_id"], turn_id=failed["turn_id"])
    assert ref(failed) == ref(waited) == ref(result)
    attribution = failed["answer_attribution"]
    assert attribution == waited["answer_attribution"] == result["answer_attribution"]
    [row] = codex_evidence_rows(lab, "event_id=?", (attribution["native_record_ref"]["event_id"],))
    source = json.loads(row["payload"])
    assert source["method"] == ("thread/turns/list" if observer else "turn/completed") and source["direction"] == "in"

    if not observer:
        wait_for_codex_retirement(lab, failed["task_id"])
    allow.touch()
    assert ref(delivered_answer(mcp, failed, text)) == ref(failed)
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert_read_only_recovery(lab, 2)


@pytest.mark.parametrize("intent_fault", [False, True], ids=["rpc-error", "write-intent-failure"])
def test_codex_retrying_answer_readers_yield_a_slot_to_a_waiting_task(lab, intent_fault):
    thread_ids = [f"00000000-0000-7000-8000-{200 + index:012d}" for index in range(3)]
    env = None
    if intent_fault:
        env, emitted, allow = fail_history_write_intent(lab, thread_ids[:2])
    mcp = serve_codex(lab, env=env)
    originals = [start_round_waiting_for_codex_history(lab, mcp, 2 * index + 1, thread_id)
                 for index, thread_id in enumerate(thread_ids)]
    for connection, thread_id in enumerate(thread_ids[:2], 7):
        page_errors = None if intent_fault else {TURN_ID: {1: {"code": -32603, "message": "offline item read still unavailable"}}}
        lab.peers.plan("codex", [
            *initialize_steps(), *history_steps(
                lab.workspace, thread_id=thread_id, turns=[[terminal_turn()]], items={TURN_ID: [[]]},
                item_page_errors=page_errors,
            ),
        ], connection=connection)
    answer = "the waiting task gets its own history slot"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, thread_id=thread_ids[2], turns=[[terminal_turn()]],
                                          items={TURN_ID: [[final_item(answer)]]}),
    ], connection=9)
    for connection in (10, 11):
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "history"},
            {"send": {"error": {"code": -32603, "message": "offline retry still unavailable"}}, "reply_to": "history"},
        ], connection=connection)

    mcp.call("wait", tasks=[ref(row) for row in originals[:2]], seconds=0)
    active_readers = []
    for connection in (7, 8):
        start = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=connection)
        if intent_fault:
            eventually(emitted[connection - 7].is_file, bool)
            assert not lab.peers.received("codex", connection=connection, method="thread/items/list")
        else:
            lab.peers.wait_for("codex", lambda row: row["event"] == "fault_hit", connection=connection)
        active_readers.append(start["pid"])
    assert all((status := process_status(pid)) and not status.startswith("Z") for pid in active_readers)

    before = mcp.call("status", task_id=originals[2]["task_id"])
    assert ref(before) == ref(originals[2]) and not before["final"]
    # No subsequent MCP call drives the queue. A reader with a retryable
    # answer error must give the third original task a chance to read.
    started = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=9)
    exits = [row["monotonic_ns"] for connection in (7, 8) for row in lab.peers.events("codex", connection=connection)
             if row["event"] == "exit"]
    assert exits and min(exits) <= started["monotonic_ns"]
    assert ref(delivered_answer(mcp, originals[2], answer)) == ref(originals[2])
    if intent_fault:
        allow.touch()
    assert mcp.close() == 0
    assert all(message.get("method") in {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
               for connection in range(7, 12) for message in lab.peers.received("codex", connection=connection))


def test_codex_point_read_projects_original_answer_and_releases_observation_slot(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex", key="deferred-original"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    assert not original["prompt_terminal"] and owner.close() == 0

    prefix, text = "可见前缀", "可见前缀及只能通过定点读取取得的全文"
    item = final_item(text)
    preview = {"turnId": TURN_ID, "item": {**item, "text": prefix}, "outputDeferred": True}
    point = {"method": "thread/items/read", "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "itemIds": [item["id"]],
    }}
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, other_process=True, turns=[[terminal_turn()]],
                                           items={TURN_ID: [[preview]]}),
        {"recv": point, "capture_id": "persisted-item"}, {"gate": "point-read-pending"},
        {"send": {"result": {"data": [{"turnId": TURN_ID, "item": item, "outputDeferred": False}]}},
         "reply_to": "persisted-item"},
    ], connection=2)
    # B's older driver predates the point-read event. Feed that exact event
    # through the offline stdio exchange on the standalone B branch as well.
    env = child_probe(lab, f"""
        from chancery.tasks.codex import CodexDriver

        if not hasattr(CodexDriver, "_advance_deferred_item"):
            publish = CodexDriver._publish_answer

            def point_answer(self, turn, answer):
                if answer.get("text") != {prefix!r} or self.writable:
                    return publish(self, turn, answer)
                result, ref = self._call("thread/items/read", {point["params"]!r}, turn.binding, turn.native_id)
                entry, = result["data"]
                assert entry["turnId"] == turn.native_id and entry["item"]["text"].startswith({prefix!r})
                self._event("answer", "thread/items/read", ref, turn.binding, turn.native_id,
                            final=True, text=entry["item"]["text"])
                turn.answer_published = True

            CodexDriver._publish_answer = point_answer
    """, name="deferred-point-read")
    mcp = serve_codex(lab, env=env)
    point_peer = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=2)
    lab.peers.wait_gate("codex", "point-read-pending", connection=2)
    awaiting = head_when(mcp, original, lambda row: row["prompt_terminal"])
    assert ref(awaiting) == ref(original) and not awaiting["final"] and answer_text(mcp, awaiting) == ""
    [waiting] = mcp.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(waiting) == ref(original) and not waiting["final"]

    competitors = [start_round_waiting_for_codex_history(lab, mcp, connection, thread_id)
                   for connection, thread_id in ((3, OTHER_TURN), (5, SECOND_TURN))]
    for connection in (7, 8):
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "queued-thread"},
            {"gate": "competing-budget-slot"},
            {"send": {"error": {"code": -32603, "message": "offline history not available"}}, "reply_to": "queued-thread"},
        ], connection=connection)
    mcp.call("wait", tasks=[ref(row) for row in competitors], seconds=0)
    lab.peers.wait_gate("codex", "competing-budget-slot", connection=7)
    assert lab.peers.events("codex", connection=8) == []
    lab.peers.release("codex", "point-read-pending", connection=2)

    final = delivered_answer(mcp, original, text)
    [waited] = mcp.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(final) == ref(waited) == ref(original) and waited["final"]
    evidence = selected_turn(mcp, final)["answer_ref"]
    [(payload, sha, size, connection_id, epoch)] = db_read(lab, """
        SELECT payload,sha256,bytes,connection_id,owner_epoch FROM codex_evidence WHERE event_id=?
    """, (evidence["event_id"],))
    raw = json.loads(payload)
    assert raw["direction"] == "in" and raw["method"] == point["method"]
    assert raw["native_turn_id"] == TURN_ID and raw["thread_id"] == THREAD_ID
    assert (raw["connection_id"], raw["owner_epoch"]) == (connection_id, epoch)
    assert (sha, size) == (evidence["sha256"], evidence["byte_length"])
    assert raw["frame"]["result"]["data"][0]["item"]["text"] == text
    exited = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
    eventually(lambda: process_status(point_peer["pid"]), lambda state: not state or state.startswith("Z"))
    queued = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=8)
    assert queued["monotonic_ns"] >= exited["monotonic_ns"]
    for connection in (7, 8):
        lab.peers.release("codex", "competing-budget-slot", connection=connection)
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert all(message.get("method") in {"initialize", "initialized", "thread/read", "thread/turns/list",
                                         "thread/items/list", "thread/items/read"}
               for message in lab.peers.received("codex", connection=2))


@pytest.mark.parametrize("alter_text", [False, True], ids=["method-only", "method-and-text"])
def test_codex_point_read_cannot_be_projected_as_a_history_list(lab, alter_text):
    owner, _, original = start_with_answer_held(lab)
    terminal_ref = selected_turn(owner, original)["terminal_ref"]
    assert owner.close() == 0

    text = "正文以原轮的入站定点回包为准"
    item = final_item(text)
    preview = {"turnId": TURN_ID, "item": {**item, "text": text[:4]}, "outputDeferred": True}
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[preview]]}),
        {"recv": {"method": "thread/items/read", "params": {
            "threadId": THREAD_ID, "turnId": TURN_ID, "itemIds": [item["id"]],
        }}, "capture_id": "point-read"}, {"gate": "point-source-available"},
        {"send": {"result": {"data": [{"turnId": TURN_ID, "item": item, "outputDeferred": False}]}},
         "reply_to": "point-read"},
    ], connection=2)
    emitted = lab.directory / "relabeled-answer-source.json"
    env = child_probe(lab, f"""
        import json
        from pathlib import Path
        from chancery.tasks.codex import CodexDriver

        emit = CodexDriver._event

        def relabel_point_answer(self, kind, method, ref, *args, **data):
            if kind != "answer" or method != "thread/items/read" or data.get("final") is not True:
                return emit(self, kind, method, ref, *args, **data)
            if {alter_text!r}:
                data["text"] = "这段派生正文与定点回包不一致"
            event = emit(self, kind, "thread/items/list", ref, *args, **data)
            output = Path({str(emitted)!r})
            pending = output.with_suffix(".tmp")
            pending.write_text(json.dumps(ref), encoding="utf-8")
            pending.replace(output)
            return event

        CodexDriver._event = relabel_point_answer
    """, name="relabeled-point-read")
    mcp = serve_codex(lab, env=env)
    lab.peers.wait_gate("codex", "point-source-available", connection=2)
    [awaiting] = mcp.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert not awaiting["final"] and ref(awaiting) == ref(original)
    lab.peers.release("codex", "point-source-available", connection=2)
    eventually(emitted.is_file, bool)
    evidence = json.loads(emitted.read_text(encoding="utf-8"))
    [(payload, sha, size)] = db_read(lab, "SELECT payload,sha256,bytes FROM codex_evidence WHERE event_id=?",
                                    (evidence["event_id"],))
    raw = json.loads(payload)
    assert (sha, size) == (evidence["sha256"], evidence["byte_length"])
    assert raw["direction"] == "in" and raw["method"] == "thread/items/read"
    assert raw["frame"]["result"]["data"][0]["item"]["text"] == text
    status = mcp.call("status", task_id=original["task_id"])
    assert ref(status) == ref(original) and not status["final"]
    assert answer_text(mcp, original) == "" and selected_turn(mcp, original)["terminal_ref"] == terminal_ref
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize("existing_observer", [False, True], ids=["restart", "takeover"])
def test_codex_later_history_can_supply_initially_missing_final_item(lab, existing_observer):
    terminal = terminal_turn()
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *history_steps(lab.workspace, items={TURN_ID: [[]]}), terminal_frame(terminal),
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: (row.get("answer_attribution") or {}).get("reason")
                         == "native_final_answer_missing")
    terminal_ref = selected_turn(owner, original)["terminal_ref"]
    assert original["prompt_terminal"] and not original["final"] and answer_text(owner, original) == ""
    [same_snapshot] = owner.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert not same_snapshot["final"]
    initial_queries = lab.peers.received("codex", method="thread/items/list")
    assert initial_queries and all(query["params"]["threadId"] == THREAD_ID and query["params"]["turnId"] == TURN_ID
                                   and query["params"].get("cursor") is None for query in initial_queries)

    text = "the later original final item"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal]]),
        {"recv": item_query(), "capture_id": "later-page"}, {"gate": "later-answer"},
        {"send": final_page(text), "reply_to": "later-page"},
    ], connection=2)
    if existing_observer:
        wait_for_codex_retirement(lab, original["task_id"])
    else:
        assert owner.close() == 0
    reader = serve_codex(lab)
    lab.peers.wait_gate("codex", "later-answer", connection=2)
    assert answer_text(reader, original) == ""
    if existing_observer:
        assert owner.process.poll() is None
    lab.peers.release("codex", "later-answer", connection=2)

    restored = delivered_answer(reader, receipt, text)
    assert ref(restored) == ref(original)
    [waited] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(waited) == ref(original) and waited["final"]
    assert selected_turn(reader, original)["terminal_ref"] == terminal_ref
    assert reader.close() == 0
    if existing_observer:
        assert owner.close() == 0
    assert_read_only_recovery(lab, 2)
    assert {query["params"]["turnId"] for query in lab.peers.received("codex", connection=2,
                                                                    method="thread/items/list")} == {TURN_ID}
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def test_codex_natural_completion_precedes_answer_after_cancel(lab):
    text = "natural result won"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(),
        {"recv": {"method": "turn/interrupt", "params": item_query()["params"]}, "capture_id": "interrupt"},
        terminal_frame(terminal_turn()),
        {"send": {"error": frame("no-active-turn")["error"]}, "reply_to": "interrupt", "fault": "already-completed"},
        {"recv": item_query(), "capture_id": "answer"},
        {"gate": "answer-held-after-cancel"},
        {"send": final_page(text), "reply_to": "answer"},
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    active = head_when(mcp, receipt, lambda row: row["native_start_evidence"])
    cancel = mcp.call("cancel", task_id=receipt["task_id"])
    assert "no active turn to interrupt" in json.dumps(cancel)
    lab.peers.wait_gate("codex", "answer-held-after-cancel")
    stopped = mcp.call("wait", task_id=receipt["task_id"], seconds=0)
    assert ref(stopped) == ref(active) and stopped["prompt_terminal"] and stopped["state"] == "completed"
    assert not stopped["native_stop_confirmed"] and not stopped["final"]
    assert answer_text(mcp, stopped) == ""
    lab.peers.release("codex", "answer-held-after-cancel")
    assert ref(delivered_answer(mcp, receipt, text)) == ref(active)
    assert mcp.close() == 0


def test_codex_explicit_followup_preserves_pending_original_read(lab):
    old_text = "first round from history"
    new_text = "second round after explicit followup"
    owner, _, original = start_with_answer_held(lab)
    assert owner.close() == 0
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
        {"recv": item_query(), "capture_id": "original-answer"}, {"gate": "reader-before-followup"},
        *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN, label="new-turn"),
        {"send": final_page(old_text), "reply_to": "original-answer"},
        *finish_turn(lab, new_text, turn_id=SECOND_TURN),
    ], connection=2)
    mcp = serve_codex(lab)
    lab.peers.wait_gate("codex", "reader-before-followup", connection=2)
    assert lab.peers.received("codex", connection=2, method="thread/resume") == []
    before_followup = len(lab.peers.received("codex", connection=2))
    next_call = mcp.begin_call("followup", task_id=original["task_id"], request_key="explicit-new-turn",
                               instruction="continue with another question")
    lab.peers.release("codex", "reader-before-followup", connection=2)
    receipt = accepted(mcp.receive_call(next_call), "codex")
    second = delivered_answer(mcp, receipt, new_text, native_turn=SECOND_TURN, on_status=codex_followup_check(
        lab, receipt, connection=2, after=before_followup,
    ))
    assert second["turn_id"] != original["turn_id"]
    assert answer_text(mcp, original) == old_text
    assert mcp.close() == 0
    [resumed] = lab.peers.received("codex", connection=2, method="thread/resume")
    [previous] = lab.peers.received("codex", method="turn/start")
    [followup] = lab.peers.received("codex", connection=2, method="turn/start")
    assert resumed["params"]["threadId"] == followup["params"]["threadId"] == THREAD_ID
    assert followup["params"]["clientUserMessageId"] != previous["params"]["clientUserMessageId"]
    assert [row["method"] for row in lab.peers.received("codex", connection=2)
            if row.get("method") in {"thread/resume", "turn/start"}] == ["thread/resume", "turn/start"]


@pytest.fixture
def torn_prefix_peer(lab, cut):
    fixture = lab.directory / "prefix-probe"
    fixture.mkdir()
    command = fixture / "codex"
    command.write_text("#!/usr/bin/env -S python3 -S\n" + dedent(f"""
        import sys
        sys.path.insert(0, {str(BINARIES["codex"].parent)!r})
        from peer import Peer, main

        class PrefixPeer(Peer):
            def send(self, step, *, response_id=None):
                prefix = step.get("trailing_prefix")
                if prefix is None:
                    return super().send(step, response_id=response_id)
                write = self.write
                self.write = lambda data: write(data + prefix.encode("utf-8"))
                try:
                    return super().send(step, response_id=response_id)
                finally:
                    del self.write

        raise SystemExit(main("codex", peer_factory=PrefixPeer))
    """), encoding="utf-8")
    command.chmod(0o700)
    if cut == "stalled":
        (fixture / "sitecustomize.py").write_text(dedent("""
            from time import monotonic
            from chancery.tasks.codex import CodexDriver
            advance = CodexDriver._advance_answer

            def expire_stalled_prefix(self):
                read = self._reading_answer
                if read is not None and read.ready is not None and self._server.receive_pending():
                    read.deadline = monotonic()
                return advance(self)

            CodexDriver._advance_answer = expire_stalled_prefix
        """), encoding="utf-8")
    return command, {"PYTHONPATH": str(fixture)}


@pytest.mark.parametrize("cut", ["stalled", "truncated"])
def test_codex_incomplete_frame_keeps_terminal_and_recovers_in_new_epoch(lab, torn_prefix_peer, cut):
    owner, receipt, original = start_with_answer_held(lab)
    terminal_ref = selected_turn(owner, original)["terminal_ref"]
    assert owner.close() == 0

    text = "answer from a later observation"
    prefix = json.dumps(frame("thread-idle", thread_id=THREAD_ID))[:20]
    page = final_page(text)
    # One write puts the matched page and the start of the next frame on the wire together.
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
        {"recv": item_query(), "capture_id": "last-page"},
        {"send": page, "reply_to": "last-page", "trailing_prefix": prefix, "fault": "torn-frame-after-answer-page"},
        *([{"close_stdout": True}] if cut == "truncated" else []),
        {"gate": "torn-frame-held"},
    ], connection=2)
    command, env = torn_prefix_peer
    reader = serve_codex(lab, binary=command, env=env)
    reason = "native_protocol_unsupported" if cut == "truncated" else "native_received_prefix_pending"
    head = head_when(reader, receipt, lambda row: (row.get("answer_attribution") or {}).get("reason") == reason)
    assert ref(head) == ref(original) and head["prompt_terminal"] and not head["final"]
    witness = head["answer_attribution"]["native_record_ref"]
    [row] = codex_evidence_rows(lab, "event_id=?", (witness["event_id"],))
    raw_page = json.loads(row["payload"])["frame"]
    queries = lab.peers.received("codex", connection=2, method="thread/items/list")
    assert any(query["params"]["turnId"] == TURN_ID and raw_page == page | {"id": query["id"]} for query in queries)
    assert selected_turn(reader, head)["terminal_ref"] == terminal_ref
    assert reader.close() == 0
    assert_read_only_recovery(lab, 2)

    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]}),
    ], connection=3)
    fresh = serve_codex(lab)
    assert ref(delivered_answer(fresh, receipt, text)) == ref(original)
    assert fresh.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert_read_only_recovery(lab, 3)


@pytest.mark.parametrize("publisher", ["online-reader", "stopping-owner"])
def test_codex_late_verified_exit_recovers_original_answer_without_a_public_read(lab, publisher):
    ready = lab.directory / "recovery-startup-finished"
    verify_exit = lab.directory / "verify-original-exit"
    released_locally = lab.directory / "released-original-owner"
    allow_shutdown = lab.directory / "allow-shutdown"
    env = child_probe(lab, f"""
        import os
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks import TaskService, process_recovery, retirement

        scan = TaskService._recover_on_start
        classify = process_recovery.native_writer_state
        release = TaskService.release_finished
        reader = bool(os.environ.get("CHANCERY_TEST_ONLINE_READER"))
        can_publish = reader == ({publisher!r} == "online-reader")

        def startup(self):
            scan(self)
            if reader:
                Path({str(ready)!r}).touch()

        def classify_when_verifiable(identity):
            if not can_publish or not Path({str(verify_exit)!r}).exists():
                return process_recovery.ProcessExit.UNKNOWN
            return classify(identity)

        def finish_release(self, controller):
            release(self, controller)
            if not reader and can_publish:
                assert self.stopped.is_set()
                Path({str(released_locally)!r}).touch()
                deadline = monotonic() + 2.5
                while not Path({str(allow_shutdown)!r}).exists():
                    assert monotonic() < deadline, "the shutdown release was never permitted"
                    sleep(.01)

        TaskService._recover_on_start = startup
        TaskService.release_finished = finish_release
        process_recovery.native_writer_state = classify_when_verifiable
        retirement._PROCESS_RECHECK_INTERVAL = 0.1
    """, name="verified-writer-exit")
    reader = serve_codex(lab, env={**env, "CHANCERY_TEST_ONLINE_READER": "1"})
    eventually(ready.is_file, bool)

    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    owner = serve_codex(lab, env=env, client_name="kimi-code")
    original = accepted(owner.dispatch("codex"), "codex")
    ticket = original["notification"]["ticket"]
    op = original["operation_id"]
    [(turn_id, binding)] = eventually(lambda: db_read(lab, """
        SELECT turn_id,native_binding_json FROM codex_task_turn WHERE operation_id=?
        AND native_turn_id=? AND json_type(outcome_json,'$.native_start_evidence')='object'
    """, (op, TURN_ID)), bool)
    original = {**original, "turn_id": turn_id}
    identity = json.loads(binding)["writer_process_identity"]
    if publisher == "online-reader":
        assert owner.close() == 0
    else:
        owner.send_eof()
        eventually(released_locally.is_file, bool)
    eventually(lambda: native_process.native_writer_state(identity), lambda s: s is native_process.ProcessExit.EXITED)

    ledger = """
        SELECT t.terminal_kind,json_extract(t.outcome_json,'$.stop_reason'),n.evidence_json,
               c.state,c.release_evidence_json,b.state
        FROM codex_task_turn t JOIN v026_capacity c USING(task_id,operation_id)
        LEFT JOIN v026_native_terminal n USING(provider,task_id,operation_id)
        LEFT JOIN v026_business_outcome b USING(provider,task_id,operation_id)
        WHERE t.operation_id=?
    """
    [held] = db_read(lab, ledger, (op,))
    assert held[:5] == (None, None, None, "held", None)
    assert db_read(lab, "SELECT owner_id,active_operation_id FROM codex_task WHERE task_id=?",
                   (original["task_id"],)) == [(None, None)]
    assert not lab.peers.events("codex", connection=2)

    text = "the original final answer after retirement"
    unproved = terminal_turn(status="interrupted", completed_at=False)
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[unproved]]),
        {"recv": item_query(), "capture_id": "late-original-page"}, {"gate": "late-original-page"},
        {"send": final_page(text), "reply_to": "late-original-page"},
    ], connection=2)
    try:
        verify_exit.touch()
        [released] = eventually(lambda: db_read(lab, ledger, (op,)), lambda rows: rows[0][3] == "released", timeout=10)
    finally:
        allow_shutdown.touch()
    assert owner.process.wait(timeout=4) == 0
    assert released[:2] == ("native_stop", "interrupted") and released[5] == "unknown"
    assert released[2] == released[4]
    evidence = json.loads(released[2])
    assert evidence["writer_process_identity"] == identity and evidence["reconciled_after_local_retirement"] is True
    lab.peers.wait_gate("codex", "late-original-page", connection=2, timeout=8)
    assert reader.process.poll() is None
    lab.peers.release("codex", "late-original-page", connection=2)
    body = eventually(lambda: db_read(lab, "SELECT body FROM codex_answer_chunk WHERE turn_id=?", (turn_id,)), bool)
    assert body == [(text,)]
    assert db_read(lab, ledger, (op,)) == [released]
    assert_read_only_recovery(lab, 2)
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert not lab.peers.received("codex", method="turn/interrupt")

    watch = lab.cli("hook", "watch", "--state-dir", lab.root, "--ticket", ticket,
                    env={"KIMI_CODE_SESSION_ID": "codex-history-watch"}, timeout=6)
    assert watch.returncode == 0, watch.stderr
    event = json.loads(watch.stdout)
    assert event["ref"] == ref(original)
    assert (event["event"], event["prompt_terminal"], event["stop_reason"], event["final"]) == (
        "completed", True, "interrupted", True,
    )


def test_codex_cancel_reaches_peer_while_file_scope_page_is_held(lab):
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), callback_step("file-request", workspace=lab.workspace, rpc_id=0),
        {"recv": item_query()}, {"gate": "pending-file-page", "fault": "delayed-file-scope"},
        {"recv": {"method": "turn/interrupt", "params": item_query()["params"]}, "capture_id": "interrupt"},
        {"send": {"result": {}}, "reply_to": "interrupt"},
        *history_steps(lab.workspace, items={TURN_ID: [[]]}),
        terminal_frame(terminal_turn(status="interrupted")),
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    active = head_when(mcp, receipt, lambda row: row["native_start_evidence"])
    lab.peers.wait_gate("codex", "pending-file-page")
    cancel = mcp.begin_call("cancel", task_id=receipt["task_id"])
    lab.peers.wait_for("codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "turn/interrupt")
    lab.peers.release("codex", "pending-file-page")
    assert "code" not in mcp.receive_call(cancel)
    terminal = head_when(mcp, receipt, lambda row: row["prompt_terminal"])
    assert ref(terminal) == ref(active) and terminal["state"] == "cancelled"
    assert terminal["native_stop_confirmed"] and terminal["pending_requests"] == []
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/interrupt")) == 1
    assert all("method" in message for message in lab.peers.received("codex"))


def test_codex_fresh_explicit_attempt_after_reader_conflict_keeps_original_answer(lab):
    owner, _, original = start_with_answer_held(lab)
    assert owner.close() == 0
    old_text = "original answer after the refused observer retires"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
        {"recv": item_query()}, {"gate": "observer-with-pending-answer"},
        *resume_steps(lab.workspace, conflict=True),
    ], connection=2)
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(old_text)]]}),
        {"gate": "before-new-terminal"}, *finish_turn(lab, turn_id=SECOND_TURN),
    ], connection=3)

    scanned = lab.directory / "explicit-operation-census"
    env = child_probe(lab, f"""
        from pathlib import Path
        from threading import local
        from chancery.native import process
        from chancery.tasks.codex_controller import CodexController

        scope = local()
        begin = CodexController.begin
        scan = process._scan_stdio

        def begin_without_census(self, op, audit, *, settings_plan=None):
            scope.explicit = True
            try:
                return begin(self, op, audit, settings_plan=settings_plan)
            finally:
                scope.explicit = False

        def trace_scan(*args, **kwargs):
            if getattr(scope, "explicit", False):
                Path({str(scanned)!r}).touch()
            return scan(*args, **kwargs)

        CodexController.begin = begin_without_census
        process._scan_stdio = trace_scan
    """)
    mcp = serve_codex(lab, env=env)
    lab.peers.wait_gate("codex", "observer-with-pending-answer", connection=2)
    assert not lab.peers.received("codex", connection=2, method="thread/resume")
    attempted = mcp.begin_call("followup", task_id=original["task_id"], request_key="while-holder-lives",
                              instruction="new explicit question")
    lab.peers.release("codex", "observer-with-pending-answer", connection=2)
    receipt = accepted(mcp.receive_call(attempted), "codex")
    refusal = head_when(mcp, receipt, lambda row: row["write_status"] == "not_written")
    assert refusal["diagnostic"]["code"] == "native_owner_conflict" and refusal["attached"]
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    continued = accepted(mcp.call("followup", task_id=original["task_id"], request_key="after-holder-departs",
                                  instruction="new explicit question"), "codex")
    eventually(lambda: answer_text(mcp, original), lambda text: text == old_text)
    lab.peers.release("codex", "before-new-terminal", connection=3)
    delivered_answer(mcp, continued, native_turn=SECOND_TURN)
    assert len(lab.peers.received("codex", connection=2, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=3, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=3, method="turn/start")) == 1
    assert mcp.close() == 0
    assert not scanned.exists()


@pytest.mark.parametrize("failures", [
    pytest.param(("conflict",) * 2, id="two-conflicts"),
    pytest.param(("conflict",) * 4, id="four-conflicts"),
    pytest.param(("conflict", "wrong-thread", "reply-lost", "timeout", "projection-failed", "replacement-init-failed"),
                 id="mixed-resume-failures"),
])
def test_codex_previous_answer_survives_repeated_native_writer_conflicts(lab, failures):
    owner, _, original = start_with_answer_held(lab)
    terminal_ref = selected_turn(owner, original)["terminal_ref"]
    assert owner.close() == 0
    old_text = "Answer owed to the original operation"
    new_text = "Answer to the successful followup"
    task = original["task_id"]
    first_reader = 2
    writer = first_reader + len(failures)
    observing = [
        *history_steps(lab.workspace, turns=[[terminal_turn()]]),
        {"recv": item_query()}, {"gate": "pending-old-answer"},
    ]
    for connection, fault in enumerate(failures, start=first_reader):
        initialize = initialize_steps()
        request, response = resume_steps(lab.workspace, conflict=fault == "conflict")
        resume = [request, response]
        if fault == "wrong-thread":
            response["send"]["result"]["thread"]["id"] = OTHER_TURN
        elif fault == "reply-lost":
            resume = [request, {"exit": 17}]
        elif fault == "timeout":
            resume = [request]
        elif fault == "replacement-init-failed":
            initialize = [initialize[0], {"send": {"result": {"userAgent": ""}}, "reply_to": "initialize"}]
            resume = []
        lab.peers.plan("codex", [*initialize, *(observing if connection == first_reader else ()), *resume],
                       connection=connection)
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(old_text)]]}),
        {"gate": "before-new-terminal"}, *finish_turn(lab, new_text, turn_id=SECOND_TURN),
    ], connection=writer)

    env = {}
    withhold_reply = lab.directory / "withhold-resume-reply"
    if "projection-failed" in failures:
        projection_failed = lab.directory / "resume-projection-failed-once"
        env = child_probe(lab, f"""
            from pathlib import Path
            from chancery.common import ToolError
            from chancery.tasks import codex_controller as controller

            persist = controller.codex_event
            resume = controller.CodexDriver.resume
            marker = Path({str(projection_failed)!r})
            withhold_reply = Path({str(withhold_reply)!r})

            def project(db, task, event, **kwargs):
                if event["kind"] == "thread_bound" and event.get("method") == "thread/resume" and not marker.exists():
                    marker.touch()
                    raise ToolError("audit_unavailable", "offline writer projection failure")
                return persist(db, task, event, **kwargs)

            def short_resume(self, binding, **kwargs):
                if not withhold_reply.exists():
                    return resume(self, binding, **kwargs)
                timeout, self._rpc_timeout = self._rpc_timeout, .8
                try:
                    return resume(self, binding, **kwargs)
                finally:
                    self._rpc_timeout = timeout

            controller.codex_event = project
            controller.CodexDriver.resume = short_resume
        """, name="failed-resume-obligations")
    client = serve_codex(lab, env=env)
    lab.peers.wait_gate("codex", "pending-old-answer", connection=first_reader)
    codes = {"conflict": "native_owner_conflict", "wrong-thread": "native_protocol_unsupported",
             "reply-lost": "native_connection_lost", "timeout": "native_rpc_timeout",
             "projection-failed": "audit_unavailable", "replacement-init-failed": "native_protocol_unsupported"}
    for connection, fault in enumerate(failures, start=first_reader):
        args = dict(task_id=task, request_key=f"writer-busy-{connection}", instruction="An explicit new turn")
        if fault == "timeout":
            withhold_reply.touch()
        call = client.begin_call("followup", **args)
        if connection == first_reader:
            lab.peers.release("codex", "pending-old-answer", connection=connection)
        receipt = accepted(client.receive_call(call), "codex")
        failure = head_when(client, receipt, lambda head: head.get("write_status") == "not_written")
        assert failure["diagnostic"]["code"] == codes[fault]
        replay = client.call("followup", **args)
        assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
        if fault == "timeout":
            withhold_reply.unlink()
            lab.peers.wait_for(
                "codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "thread/resume",
                connection=connection,
            )
        resumes = lab.peers.received("codex", connection=connection, method="thread/resume")
        assert len(resumes) == (0 if fault == "replacement-init-failed" else 1)
        assert not lab.peers.received("codex", connection=connection, method="turn/start")
        [(terminal, final)] = db_read(lab, """
            SELECT terminal_kind, coalesce(json_extract(outcome_json,'$.final'),0)
            FROM codex_task_turn WHERE turn_id=?
        """, (original["turn_id"],))
        assert (terminal, final) == ("native_stop", 0)

    receipt = accepted(client.call("followup", task_id=task, request_key="writer-now-free",
                                   instruction="A new explicit attempt"), "codex")
    eventually(lambda: answer_text(client, original), lambda text: text == old_text)
    lab.peers.release("codex", "before-new-terminal", connection=writer)
    latest = delivered_answer(client, receipt, new_text, native_turn=SECOND_TURN)
    assert latest["turn_id"] != original["turn_id"]
    assert selected_turn(client, original)["terminal_ref"] == terminal_ref
    queries = lab.peers.received("codex", connection=writer, method="thread/items/list")
    assert sum(query["params"]["turnId"] == TURN_ID for query in queries) == 1
    assert client.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert len(lab.peers.received("codex", connection=writer, method="turn/start")) == 1


@pytest.mark.skipif(sys.platform not in {"darwin", "linux"}, reason="Needs native process enumeration")
def test_codex_first_explicit_followup_admits_before_observer_census(lab):
    owner, _, original = start_with_answer_held(lab)
    takeover_seen = lab.directory / "explicit-takeover-entered"
    observed = lab.directory / "process-census-during-explicit-takeover"
    observer_submission = lab.directory / "observer-submitted"
    env = child_probe(lab, f"""
        import sys
        from pathlib import Path
        from threading import local
        from chancery.native import process
        from chancery.tasks import TaskService
        from chancery.tasks.codex_controller import CodexController
        from chancery.tasks.observations import CodexObservationBudget

        takeover = CodexController.takeover
        with_controller = TaskService._with_controller
        submit = CodexObservationBudget.submit
        implementation = "_darwin_stdio_candidates" if sys.platform == "darwin" else "_linux_stdio_candidates"
        enumerate_processes = getattr(process, implementation)
        scope = local()

        def trace_takeover(self):
            Path({str(takeover_seen)!r}).touch()
            scope.entered = True
            try:
                return takeover(self)
            finally:
                scope.entered = False

        def trace_census(*args, **kwargs):
            all_pids, peers = enumerate_processes(*args, **kwargs)
            if getattr(scope, "entered", False):
                Path({str(observed)!r}).write_text(str(len(all_pids)), encoding="ascii")
            return all_pids, peers

        def schedule_read_before_followup(self, ctrl, run, **kwargs):
            if kwargs.get("for_followup"):
                ctrl.recovery.result(timeout=6)
                self.schedule_recovery(ctrl.task_id, codex_turn_id={original["turn_id"]!r})
            return with_controller(self, ctrl, run, **kwargs)

        def trace_submit(self, *args, **kwargs):
            Path({str(observer_submission)!r}).touch()
            return submit(self, *args, **kwargs)

        CodexController.takeover = trace_takeover
        TaskService._with_controller = schedule_read_before_followup
        CodexObservationBudget.submit = trace_submit
        setattr(process, implementation, trace_census)
    """, name="takeover-process-census")

    # Start while the first service still owns the task. The first real claim
    # by this service will therefore come from followup rather than startup.
    client = serve_codex(lab, env=env)
    assert owner.close() == 0
    assert lab.peers.events("codex", connection=2) == []
    old_text = "original answer available from persisted history"
    history = history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(old_text)]]},
                            other_process=True)
    resume_request, resume_reply = resume_steps(lab.workspace)
    for connection in (2, 3):
        lab.peers.plan("codex", [
            *initialize_steps(), *history, resume_request, {"gate": "resume-reply-held"}, resume_reply,
            *turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, turn_id=SECOND_TURN),
        ], connection=connection)

    new_round = accepted(client.call(
        "followup", task_id=original["task_id"], request_key="takeover-on-followup", instruction="new explicit question",
    ), "codex")
    assert takeover_seen.is_file() and not observed.exists()
    lab.peers.wait_gate("codex", "resume-reply-held", connection=2)
    # Let the original answer become due while the followup still owns the connection.
    wait_for_due_answer_probes(lab, original["task_id"])
    assert not observer_submission.exists()
    lab.peers.release("codex", "resume-reply-held", connection=2)
    delivered_answer(client, new_round, native_turn=SECOND_TURN)
    eventually(lambda: answer_text(client, original), lambda text: text == old_text)
    wire = lab.peers.received("codex", connection=2)
    [resumed] = [request for request in wire if request.get("method") == "thread/resume"]
    [sent] = [request for request in wire if request.get("method") == "turn/start"]
    before, after = [request for request in wire if request.get("method") == "thread/read"]
    assert sent["params"]["threadId"] == resumed["params"]["threadId"] == THREAD_ID
    assert before["params"] == after["params"] == {"threadId": THREAD_ID, "includeTurns": False}
    assert wire.index(resumed) < wire.index(before) < wire.index(sent) < wire.index(after)
    assert client.close() == 0
    assert lab.peers.events("codex", connection=3) == []


def test_codex_first_explicit_followup_recovers_unsettled_original_after_refusal(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    client = serve_codex(lab)
    assert owner.close() == 0

    old_text = "The original turn completed in native history"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]],
                                           items={TURN_ID: [[final_item(old_text)]]}),
    ], connection=2)
    refused(client.call("followup", task_id=original["task_id"], request_key="unsettled-original",
                        instruction="do not send before the original is settled"), "recovery_unavailable")
    # The refused call schedules this read even before another client query.
    lab.peers.wait_for("codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "thread/items/list",
                       connection=2)
    assert ref(delivered_answer(client, receipt, old_text)) == ref(original)
    assert client.close() == 0
    assert_read_only_recovery(lab, 2)
    assert len(lab.peers.received("codex", method="turn/start")) == 1
