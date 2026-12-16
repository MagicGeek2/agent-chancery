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
    accepted, codex_followup_check, db_read, details, eventually, ref, refused,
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
    verify_peer_child, wait_for_codex_retirement,
)


def assert_read_only_recovery(lab, connection):
    methods = [message["method"] for message in lab.peers.received("codex", connection=connection)]
    assert "thread/turns/list" in methods and "thread/items/list" in methods
    assert set(methods) <= {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}


def process_status(pid):
    try:
        result = subprocess.run(["/bin/ps", "-p", str(pid), "-o", "stat="], capture_output=True, text=True, timeout=2)
    except PermissionError:
        if sys.platform != "darwin":
            raise
        try:
            info = native_process._darwin_process_info(pid)
        except ProcessLookupError:
            return ""
        return {4: "T", 5: "Z"}.get(info.status, "R") if info is not None else ""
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


def require_process_observation():
    if native_process.process_identity(os.getpid()) is None:
        pytest.skip("The environment hides the process birth identity needed for the native writer checks")


@pytest.fixture
def observable_processes(lab, monkeypatch):
    if native_process.process_identity(os.getpid()) is not None:
        return
    if sys.platform != "darwin" or native_process._darwin_process_info(os.getpid()) is None:
        pytest.skip("The environment hides the process birth identity needed for the native writer checks")
    scope = f"offline-test:{lab.directory.name}"
    monkeypatch.setattr(native_process, "_process_scope", lambda: scope)
    lab.env["CHANCERY_TEST_PROCESS_SCOPE"] = scope
    lab.env |= child_probe(lab, f"""
        from chancery.native import process

        process._process_scope = lambda: {scope!r}
    """, name="isolated-process-scope")


def process_probe(lab, source, *, name):
    return child_probe(lab, dedent("""
        import os
        from chancery.native import process

        if scope := os.environ.get("CHANCERY_TEST_PROCESS_SCOPE"):
            process._process_scope = lambda: scope
    """) + dedent(source), name=name)


def verified_original_peer(pid, parent_pid):
    if sys.platform != "darwin":
        return verify_peer_child(pid, parent_pid)
    identity = native_process.process_identity(pid)
    observed = native_process._darwin_process_info(pid)
    assert identity is not None and observed is not None and observed.ppid == parent_pid
    assert native_process.process_identity(pid) == identity
    return identity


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
            from chancery.tasks.modeb import ModeBTaskService
            from chancery.tasks.modeb_controller import ModeBController

            record = ModeBController._record_retirement
            waiting, proceed = Path({str(retiring)!r}), Path({str(release_lock)!r})

            def hold_before_release(self, shutdown):
                self.lease.verify()
                waiting.touch()
                deadline = monotonic() + 10
                while not proceed.exists() and monotonic() < deadline:
                    sleep(.01)
                assert proceed.exists(), "the original task lock release was never permitted"
                return record(self, shutdown)

            ModeBController._record_retirement = hold_before_release
            ModeBTaskService._observe_history = lambda *args, **kwargs: None
        """, name="original-task-lock")
    owner, receipt, original = start_with_answer_held(lab, after_gate=[{"exit": 17}], env=env)
    terminal_basis = original["terminal_basis"]
    text = "同一原轮的完整正文"
    page = ({"error": {"code": -32603, "message": "offline page temporarily unavailable"}}
            if failure == "temporary-rpc" else final_page(text, OTHER_TURN))
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal]]),
        {"recv": item_query(), "capture_id": "first-page"}, {"gate": "observer-waiting-for-page"},
        {"send": page, "reply_to": "first-page", "fault": "first-history-page-failed"}], connection=2)
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal]],
                            items={TURN_ID: [[final_item(text)]]})], connection=3)
    task = original["task_id"]
    if cut == "graceful-restart":
        assert owner.close() == 0
        reader = serve_codex(lab)
    elif cut == "another-service":
        lab.peers.release("codex", "original-answer-held")
        try:
            eventually(retiring.is_file, bool)
            [(first_owner,)] = db_read(lab, "SELECT owner_id FROM task WHERE task_id=? AND owner_epoch=1", (task,))
            assert first_owner is not None
            reader = serve_codex(lab)
            assert not reader.call("status", task_id=task)["final"]
            assert lab.peers.events("codex", connection=2) == []
            assert db_read(lab, "SELECT owner_epoch,owner_id FROM task WHERE task_id=?", (task,)) == [(1, first_owner)]
        finally:
            release_lock.touch()
        wait_for_codex_retirement(lab, task)
        page_held = reader.call("result", task_id=task, turn_id=original["turn_id"])
        assert ref(page_held) == ref(original) and not page_held["final"]
    else:
        lab.peers.release("codex", "original-answer-held")
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 17)
        reader = owner
    lab.peers.wait_gate("codex", "observer-waiting-for-page", connection=2)
    if cut == "another-service":
        assert owner.process.poll() is None
        [(epoch, second_owner)] = db_read(lab, "SELECT owner_epoch,owner_id FROM task WHERE task_id=?", (task,))
        assert epoch > 1 and second_owner is not None and second_owner != first_owner
        assert owner.close() == 0
    held = reader.call("status", task_id=task)
    assert ref(held) == ref(original) and held["prompt_terminal"] and not held["final"]
    assert held["terminal_basis"] == terminal_basis
    lab.peers.release("codex", "observer-waiting-for-page", connection=2)
    if failure == "temporary-rpc":
        final = delivered_answer(reader, receipt, text)
        assert ref(final) == ref(original) and final["terminal_basis"] == terminal_basis
        assert_read_only_recovery(lab, 3)
    else:
        rejected = head_when(reader, receipt, lambda row: row["answer_attribution"].get("reason") == "native_history_invalid")
        assert ref(rejected) == ref(original) and rejected["prompt_terminal"] and not rejected["final"]
        assert rejected["progress"]["stage"]["native_answer"]["sha256"]
        assert not lab.peers.events("codex", connection=3)
    assert reader.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert_read_only_recovery(lab, 2)
    [query] = lab.peers.received("codex", connection=2, method="thread/items/list")
    assert query["params"] == {"threadId": THREAD_ID, "turnId": TURN_ID}
    if failure == "wrong-envelope" and cut == "graceful-restart":
        fresh = serve_codex(lab)
        final = delivered_answer(fresh, receipt, text)
        assert ref(final) == ref(original) and final["terminal_basis"] == terminal_basis
        assert fresh.close() == 0
        assert_read_only_recovery(lab, 3)


@pytest.mark.parametrize("recover_on_start", [True, False], ids=["startup", "single-read-trigger"])
def test_codex_restart_recovers_two_pending_answers_for_one_task(lab, recover_on_start):
    texts = ("first answer from history", "second answer from history")
    missing = {"result": {"data": [], "nextCursor": None}}
    env = child_probe(lab, """
        from chancery.tasks.modeb import ModeBTaskService

        ModeBTaskService._observe_history = lambda *args, **kwargs: None
    """, name="seed-two-pending-turns")
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query(), "capture_id": "missing-first"}, {"send": missing, "reply_to": "missing-first"},
        {"gate": "retire-first"}, {"exit": 0}])
    plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN), terminal_frame(terminal_turn(SECOND_TURN)),
        {"recv": item_query(SECOND_TURN)}, {"gate": "pending-second"}])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    first = head_when(mcp, receipt, lambda row: row["prompt_terminal"] and row["answer_attribution"].get("reason"))
    lab.peers.release("codex", "retire-first")
    wait_for_codex_retirement(lab, first["task_id"])
    next_receipt = accepted(mcp.call("followup", task_id=first["task_id"], request_key="second",
                                     instruction="next round"), "codex")
    second = head_when(mcp, next_receipt, lambda row: row["prompt_terminal"])
    assert not first["final"] and not second["final"] and mcp.close() == 0
    for connection, turn, text in ((3, SECOND_TURN, texts[1]), (4, TURN_ID, texts[0])):
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn(turn)]],
                                items={turn: [[final_item(text, turn)]]})], connection=connection)
    env = None
    if not recover_on_start:
        env = child_probe(lab, """
            from chancery.tasks.modeb import ModeBTaskService

            ModeBTaskService.start_recovery = lambda self: None
        """, name="recover-on-one-result-call")
    reader = serve_codex(lab, env=env)
    if not recover_on_start:
        assert not lab.peers.events("codex", connection=3)
        missing = reader.call("result", task_id=first["task_id"], turn_id=first["turn_id"])
        assert ref(missing) == ref(first) and not missing["final"]
    originals = [ref(first), ref(second)]
    rows = eventually(lambda: reader.call("wait", tasks=originals, seconds=0)["completed"],
                      lambda found: len(found) == 2 and all(row["final"] for row in found))
    assert [ref(row) for row in rows] == originals
    assert [row["terminal_basis"] for row in rows] == [first["terminal_basis"], second["terminal_basis"]]
    assert [answer_text(reader, row) for row in rows] == list(texts)
    assert reader.close() == 0
    for connection in (3, 4):
        assert_read_only_recovery(lab, connection)
    assert [len(lab.peers.received("codex", connection=n, method="turn/start")) for n in (1, 2)] == [1, 1]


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
    held = reader.call("status", task_id=original["task_id"])
    assert ref(held) == ref(original) and held["prompt_terminal"] and not held["final"]
    assert held["native_start_evidence"] == original["native_start_evidence"]
    terminal = held["terminal_basis"]
    assert terminal["event"] == "thread/turns/list" and terminal["sha256"]
    assert terminal["source_ref"]["native_turn_id"] == TURN_ID
    assert terminal["source_ref"]["owner_epoch"] > original["native_start_evidence"]["native_record_ref"]["owner_epoch"]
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
def test_codex_takeover_follows_native_writer_arbitration(lab, writer_alive, observable_processes):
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
            writer = verified_original_peer(pid, owner.process.pid)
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
def wrapped_writer(lab, request, observable_processes):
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
        assert db_read(lab, """
            SELECT c.state FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?
        """, (head["operation_id"],)) == [("held",)]
        assert process_status(child) and not process_status(child).startswith("Z")
        lab.peers.wait_for("codex", lambda row: row["event"] == "recv"
                           and row["message"].get("method") == "thread/turns/list", connection=2)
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
    exit_proof = "SELECT json_extract(terminal_basis,'$.source') FROM turn WHERE turn_id=?"
    assert db_read(lab, exit_proof, (original["turn_id"],)) == [(None,)]

    text = "read original while wrapper's app-server still lives"
    plans = [*initialize_steps(), *history_steps(lab.workspace, other_process=True, turns=[[terminal_turn()]])]
    if reader_attached:
        plans += [{"recv": item_query(), "capture_id": "answer"}, {"gate": "keep-reader-attached"},
                  {"send": final_page(text), "reply_to": "answer"}]
    else:
        plans += history_steps(lab.workspace, other_process=True, items={TURN_ID: [[final_item(text)]]})
    lab.peers.plan("codex", plans, connection=2)
    reader = serve_codex(lab)
    if reader_attached:
        lab.peers.wait_gate("codex", "keep-reader-attached", connection=2)
        observed = head_when(reader, receipt, lambda row: row["prompt_terminal"])
        assert ref(observed) == ref(original) and not observed["final"]
        early = reader.call("followup", task_id=receipt["task_id"], instruction="do not overtake original read",
                            request_key="while-answer-pending")
        refused(early, "task_not_ready")
        assert not lab.peers.received("codex", connection=2, method="thread/resume")
        lab.peers.release("codex", "keep-reader-attached", connection=2)
    final = delivered_answer(reader, receipt, text)
    assert ref(final) == ref(original) and final["terminal_basis"]["source"] == "codex"
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
    lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace, conflict=True)], connection=3)
    assert_read_only_recovery(lab, 2)
    refusal_connection = 3
    refused_turn = accepted(reader.call("followup", task_id=receipt["task_id"], instruction="no live writer takeover",
                                        request_key="while-child-is-alive"), "codex")
    stopped = head_when(reader, refused_turn, lambda row: row["write_status"] == "not_written")
    assert stopped["diagnostic"]["code"] == "native_owner_conflict"
    assert len(lab.peers.received("codex", connection=refusal_connection, method="thread/resume")) == 1
    assert not lab.peers.received("codex", connection=refusal_connection, method="turn/start")
    assert db_read(lab, exit_proof, (original["turn_id"],)) == [("codex",)]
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
def test_codex_native_conflict_tracks_actual_writer_after_stdio_handoff(lab, new_session, graceful, observable_processes):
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
        proof = "SELECT json_extract(terminal_basis,'$.source') FROM turn WHERE turn_id=?"
        assert db_read(lab, proof, (original["turn_id"],)) == [(None,)]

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
            assert len(lab.peers.received("codex", connection=connection, method="thread/resume")) == 1
            assert not lab.peers.received("codex", connection=connection, method="turn/start")
            assert db_read(lab, proof, (original["turn_id"],)) == [("codex",)]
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
def test_codex_refresh_after_external_writer_exit_keeps_original_turn_attribution(lab, refresh_by, stale_summary,
                                                                                 observable_processes):
    original_peer = lab.directory / "refresh-original-pid"
    observer_done = lab.directory / "initial-refresh-observer-done"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"gate": "original-physical-writer"}])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    original_pid = lab.peers.wait_for("codex", lambda row: row["event"] == "start")["pid"]
    assert owner.close() == 0
    eventually(lambda: process_status(original_pid), lambda state: not state or state.startswith("Z"))
    original_peer.write_text(str(original_pid))

    foreign = terminal_turn(OTHER_TURN)
    lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=OTHER_TURN),
                            {"gate": "external-writer-holds-thread"}, terminal_frame(foreign)], connection=2)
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
    foreign_live = foreign | {"status": "inProgress", "completedAt": None}
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, other_process=True,
                            turns=[[foreign_live, unproved]], items={TURN_ID: [[]]})], connection=3)
    env = process_probe(lab, f"""
        from pathlib import Path
        from threading import current_thread
        from chancery.tasks.modeb import ModeBTaskService

        marker = Path({str(original_peer)!r})
        classify = process.native_writer_state
        changed = ModeBTaskService.changed

        def verify_original_writer(identity):
            if (isinstance(identity, dict) and identity.get("pid") == int(marker.read_text())
                    and process.process_exit_state(identity) is process.ProcessExit.EXITED
                    and process.process_group_absent(identity["pgid"])):
                return process.ProcessExit.EXITED
            return classify(identity)

        def retired_observer(self):
            if current_thread().name == "codex-history" and not self._history_recovery:
                Path({str(observer_done)!r}).touch()
            return changed(self)

        process.native_writer_state = verify_original_writer
        ModeBTaskService.changed = retired_observer
        ModeBTaskService._recheck_exited_writers = lambda self: None
    """, name="explicit-refresh-entry")
    reader = serve_codex(lab, env=env)
    query = """
        SELECT b.terminal_kind,b.terminal_basis,b.terminal_us,c.state,c.basis,c.released_us,c.proof
        FROM turn b JOIN capacity c ON c.op=b.op WHERE b.turn_id=?
    """
    [released] = eventually(lambda: db_read(lab, query, (original["turn_id"],)),
                            lambda rows: bool(rows) and rows[0][3] == "released")
    basis = json.loads(released[1])
    assert released[0] == "interrupted" and basis["reason"] == "original_native_process_exited"
    assert released[2] and released[3:5] == ("released", "native_terminal") and released[5]
    assert competitor.child.poll() is None
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=3)
    eventually(observer_done.is_file, bool)
    text = "verified text for the original local turn"
    current_history = [foreign_live, unproved] if stale_summary else [foreign, terminal_turn()]
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, other_process=stale_summary,
        turns=[current_history]), {"recv": item_query(), "capture_id": "original-answer"},
        {"gate": "before-updated-history"}, {"send": final_page(text), "reply_to": "original-answer"}], connection=4)
    if not stale_summary:
        lab.peers.release("codex", "external-writer-holds-thread", connection=2)
        assert peer_client.read(competitor)["params"]["turn"] == foreign
        competitor.finish()
    if refresh_by == "restart":
        assert reader.close() == 0
        refreshed = serve_codex(lab)
    else:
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
        assert ref(first_read) == ref(original) and not first_read["final"]
    lab.peers.wait_gate("codex", "before-updated-history", connection=4)
    lab.peers.release("codex", "before-updated-history", connection=4)
    final = head_when(refreshed, receipt, lambda row: row["prompt_terminal"] and row["final"])
    assert ref(final) == ref(original) and final["native_start_evidence"] == original["native_start_evidence"]
    assert (final["state"], final["terminal_kind"], final["stop_reason"]) == ("cancelled", "interrupted", "interrupted")
    assert final["terminal_basis"] == basis and answer_text(refreshed, final) == text
    assert db_read(lab, query, (original["turn_id"],)) == [released]
    assert selected_turn(refreshed, original)["native_turn_id"] == TURN_ID
    assert db_read(lab, "SELECT operation_id FROM operation") == [(original["operation_id"],)]
    assert refreshed.close() == 0
    if stale_summary:
        assert competitor.child.poll() is None
        lab.peers.release("codex", "external-writer-holds-thread", connection=2)
        assert peer_client.read(competitor)["params"]["turn"] == foreign
        competitor.finish()
    assert [request["params"]["turnId"] for request in lab.peers.received(
        "codex", connection=4, method="thread/items/list")] == [TURN_ID]
    assert [len(lab.peers.received("codex", connection=index, method="turn/start")) for index in (1, 2, 3, 4)] == [1, 1, 0, 0]
    assert_read_only_recovery(lab, 4)
    assert lab.peers.events("codex", connection=5) == []


def _crashed_originals_for_budget(lab, thread_ids, **options):
    owner = serve_codex(lab, **options)
    originals = []
    for connection, thread in enumerate(thread_ids, 1):
        lab.peers.plan("codex", [*opening(lab, thread_id=thread), *turn_steps(thread_id=thread)],
                       connection=connection)
        receipt = accepted(owner.dispatch("codex", key=f"observation-budget-{connection}"), "codex")
        originals.append(head_when(owner, receipt, lambda row: row["native_start_evidence"]))
    assert owner.kill() < 0
    for connection in range(1, len(thread_ids) + 1):
        lab.peers.wait_for("codex", lambda event: event["event"] == "exit", connection=connection)
    return originals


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
    if sys.platform == "darwin":
        import socket
        from tempfile import TemporaryDirectory

        with TemporaryDirectory(prefix="obs", dir="/tmp") as directory, socket.socket(socket.AF_UNIX) as listener:
            try:
                listener.bind(os.path.join(directory, "socket"))
            except PermissionError:
                pytest.skip("The sandbox blocks Darwin stdio socket binding needed for descriptor proof")
    if native_process.process_identity(os.getpid()) is None:
        pytest.skip("The environment cannot prove process birth and boot identity")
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
    try:
        thread_ids = [f"00000000-0000-7000-8000-{300 + index:012d}" for index in range(3)]
        originals = _crashed_originals_for_budget(lab, thread_ids, binary=wrapper, env=env)
        if before_initialize:
            disconnect = [{"recv": {"method": "initialize"}}]
        else:
            disconnect = [*initialize_steps(), *history_steps(lab.workspace, thread_id=thread_ids[0]),
                          {"recv": {"method": "thread/turns/list"}}]
        lab.peers.plan("codex", [*disconnect, {"gate": "observer-before-disconnect"}, {"exit": 0}], connection=4)
        unavailable = {"error": {"code": -32603, "message": "offline history not available"}}
        held_thread_read = [*initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "scoped-read"},
                            {"gate": "budget-held"}, {"send": unavailable, "reply_to": "scoped-read"}]
        lab.peers.plan("codex", held_thread_read, connection=6)
        if yielding_other:
            params = {"threadId": thread_ids[1], "turnId": TURN_ID}
            lab.peers.plan("codex", [
                *initialize_steps(), *history_steps(lab.workspace, thread_id=thread_ids[1], turns=[[terminal_turn()]]),
                {"recv": {"method": "thread/items/list", "params": params}, "capture_id": "retryable-page"},
                {"gate": "budget-held"}, {"send": unavailable, "reply_to": "retryable-page"},
                respond_to("thread/items/list", params, {"result": {"data": [], "nextCursor": None}}),
            ], connection=5)
        else:
            lab.peers.plan("codex", held_thread_read, connection=5)
        task = originals[0]["task_id"]

        use_wrapper.touch()
        mcp = serve_codex(lab, binary=wrapper, env=env)
        first = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=4)
        lab.peers.wait_gate("codex", "observer-before-disconnect", connection=4)

        def diagnostics(kind):
            observed = details(mcp, task, "resource").get("observation_slot_diagnostic")
            expected = {"observation_cleanup_incomplete": "native_observation_cleanup_incomplete",
                        "observation_slot_released": "native_observation_exit_unverified"}[kind]
            return [observed] if observed and observed["code"] == expected else []

        if unstable:
            eventually(fd_changed.is_file, bool)
        lab.peers.release("codex", "observer-before-disconnect", connection=4)
        cut = lab.peers.wait_for("codex", lambda row: row["event"] == "stdio_closed_while_alive", connection=4)
        launcher_pid = int(launcher.read_text(encoding="ascii"))
        assert (first["pid"] == launcher_pid) is (placement == "owned")
        assert os.getpgid(first["pid"]) == first["pid"]
        assert os.getsid(first["pid"]) == (first["pid"] if placement == "session" else launcher_pid)
        if placement != "owned":
            eventually(lambda: process_group_gone(launcher_pid), bool)
        lab.peers.wait_gate("codex", "budget-held", connection=5)
        if before_initialize:
            # Also exercise a caller that reaches its next check after the isolation deadline.
            time.sleep(max(0, cut["monotonic_ns"] / 1e9 + 2.65 - time.monotonic()))
        if placement != "owned" and not natural_exit:
            time.sleep(0.6)
            assert (state := process_status(first["pid"])) and not state.startswith("Z")
        if not before_initialize:
            assert not lab.peers.events("codex", connection=6)

        if exit_mode == "successor":
            successor = lab.peers.wait_for("codex", lambda row: row["event"] == "successor_started", connection=4)
            pid = successor["pid"]
            assert os.getsid(pid) == launcher_pid and os.getpgid(pid) == pid
            witness = eventually(lambda: json.loads(observed_successor.read_text()) if observed_successor.is_file() else {},
                                 lambda row: row.get("pid") == pid)
            release.touch()
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=4)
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
            assert not lab.peers.events("codex", connection=6)
            assert (state := process_status(pid)) and not state.startswith("Z")
            release.touch()
            exited = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=4)
        if held_open:
            time.sleep(max(0, after_exit + 3.4 - time.monotonic()))
            assert (state := process_status(pid)) and not state.startswith("Z")
            assert not lab.peers.events("codex", connection=6), "A known live app-server still occupies its slot"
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
                lab.peers.release("codex", "budget-held", connection=5)
            else:
                release_at = time.monotonic_ns()
                (release_successor if exit_mode == "successor" else release).touch()

        later = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=6, timeout=8)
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
            assert any(row["event"] == "cleanup_term_received" for row in lab.peers.events("codex", connection=4))
            assert not (state := process_status(first["pid"])) or state.startswith("Z")
            assert diagnostics("observation_cleanup_incomplete") == diagnostics("observation_slot_released") == []
        elif yielding_other:
            assert (state := process_status(first["pid"])) and not state.startswith("Z")
            [yielded] = [row for row in lab.peers.events("codex", connection=5) if row["event"] == "exit"]
            assert yielded["monotonic_ns"] <= later["monotonic_ns"]
            assert len(lab.peers.received("codex", connection=5, method="thread/items/list")) == 1
        elif held_open:
            assert later["monotonic_ns"] >= release_at
            assert not (state := process_status(pid)) or state.startswith("Z")
            assert not attempts.exists()
        release.touch()
        for connection in (5, 6):
            lab.peers.release("codex", "budget-held", connection=connection)
        assert mcp.close() == 0
        assert all(message.get("method") in {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
                   for connection in (4, 5, 6) for message in lab.peers.received("codex", connection=connection))
    finally:
        release.touch()
        release_successor.touch()


@pytest.mark.parametrize("resume_reply", [False, True], ids=["reply-lost", "writer-projection-failed"])
def test_codex_observation_that_sent_resume_never_authorizes_cleanup(lab, resume_reply):
    wrapper, use_wrapper, launcher, child_pid, release = detached_codex_peer(lab, placement="owned")
    original_env = child_probe(lab, """
        from chancery.native import process
        from chancery.tasks import modeb_controller

        process.writer_launch_identity = lambda pid, _: {"pid": pid, "scope": "original-cancel-fixture"}
        modeb_controller.snapshot_writer_processes = lambda identity: identity
    """, name="resume-original-writer")
    [original] = _crashed_originals_for_budget(lab, [THREAD_ID], binary=wrapper, env=original_env)
    [(binding,)] = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (original["turn_id"],))
    identity = json.loads(binding)["writer_process_identity"]
    assert identity["pid"] == lab.peers.events("codex")[0]["pid"]
    attempts = lab.directory / "resume-observation-cleanup"
    projection_failed = lab.directory / "resume-projection-failed"
    probe = deny_observer_signal(child_pid, attempts) + dedent(f"""
        from chancery.common import ToolError
        from chancery.native import process
        from chancery.tasks.codex import CodexDriver

        process.native_writer_state = lambda actual: (
            process.ProcessExit.EXITED if actual == {identity!r} else process.ProcessExit.UNKNOWN
        )
        bind = CodexDriver._bind_thread
        def project(self, result, ref, method, binding):
            if method == "thread/resume":
                Path({str(projection_failed)!r}).touch()
                raise ToolError("audit_unavailable", "offline writer projection failure")
            return bind(self, result, ref, method, binding)
        CodexDriver._bind_thread = project
    """)
    env = child_probe(lab, probe, name="resume-cannot-clean-up")
    live = {**terminal_turn(completed_at=False), "status": "inProgress"}
    history = history_steps(lab.workspace, turns=[[live]], items={TURN_ID: [[]]})
    history[0]["respond_to"]["send"]["result"]["thread"]["status"] = {"type": "active", "activeFlags": []}
    lab.peers.plan("codex", [*initialize_steps(), *history], connection=2)
    resume = resume_steps(lab.workspace, active=True) if resume_reply else [{"recv": {"method": "thread/resume"}}]
    lab.peers.plan("codex", [*initialize_steps(), *history, resume[0],
                            {"gate": "resume-received"}, *resume[1:], {"exit": 0}], connection=3)
    mcp = serve_codex(lab, binary=wrapper, env=env)
    try:
        wait_for_codex_retirement(lab, original["task_id"], epoch=2)
        use_wrapper.touch()
        cancellation = mcp.begin_call("cancel", task_id=original["task_id"])
        lab.peers.wait_gate("codex", "resume-received", connection=3)
        lab.peers.release("codex", "resume-received", connection=3)
        if resume_reply:
            eventually(projection_failed.is_file, bool)
        lab.peers.wait_for("codex", lambda row: row["event"] == "stdio_closed_while_alive", connection=3)
        reply = mcp.receive_call(cancellation)
        refused(reply, "audit_unavailable" if resume_reply else "owner_unavailable")
        [started] = [row for row in lab.peers.events("codex", connection=3) if row["event"] == "start"]
        assert started["pid"] == int(launcher.read_text(encoding="ascii"))
        assert not attempts.exists()
        assert len(lab.peers.received("codex", connection=3, method="thread/resume")) == 1
        assert not lab.peers.received("codex", connection=3, method="turn/interrupt")
        assert not lab.peers.received("codex", connection=3, method="turn/start")
        assert not mcp.call("status", task_id=original["task_id"])["prompt_terminal"]
        release.touch()
        assert mcp.close() == 0
    finally:
        release.touch()


@pytest.mark.parametrize("observed", ["ALIVE", "UNKNOWN"])
def test_codex_observation_slot_requires_exit_or_bounded_quarantine(lab, observed):
    wrapper, use_wrapper, launcher, child_pid, release = detached_codex_peer(lab, placement="group")
    threads = [f"00000000-0000-7000-8000-{600 + index:012d}" for index in range(3)]
    originals = _crashed_originals_for_budget(lab, threads, binary=wrapper)
    verified_exit = lab.directory / "observer-exit-witnessed"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.native.process import ProcessExit
        from chancery.native.transport import Transport
        from chancery.tasks.observations import CodexObservationBudget

        launcher = Path({str(launcher)!r})
        child = Path({str(child_pid)!r})
        verified = Path({str(verified_exit)!r})
        CodexObservationBudget.EXIT_QUARANTINE = .4
        CodexObservationBudget.LIVE_RECHECK = .12
        def census(self, rescan):
            if launcher.exists() and launcher.read_text() == str(self.pid):
                if verified.exists():
                    return ProcessExit.EXITED, []
                return ProcessExit.{observed}, [{{"pid": int(child.read_text()), "exit_state": "{observed.lower()}"}}]
            return (ProcessExit.EXITED if self.resource_snapshot()["process_exited"] else ProcessExit.ALIVE), []
        Transport.observation_exit = census
    """, name="history-slot-census")
    lab.peers.plan("codex", [*initialize_steps(), {"recv": {"method": "thread/read"}},
                            {"gate": "observer-exit"}, {"exit": 0}], connection=4)
    gate = "hold-remaining-slot"
    for connection in (5, 6):
        lab.peers.plan("codex", [*initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "scoped-read"},
            {"gate": gate}, {"send": {"error": {"code": -32602, "message": "history unavailable"}},
                             "reply_to": "scoped-read"}], connection=connection)
    use_wrapper.touch()
    try:
        mcp = serve_codex(lab, binary=wrapper, env=env)
        lab.peers.wait_gate("codex", gate, connection=5)
        lab.peers.release("codex", "observer-exit", connection=4)
        lab.peers.wait_for("codex", lambda row: row["event"] == "stdio_closed_while_alive", connection=4)
        assert not lab.peers.events("codex", connection=6)
        if observed == "ALIVE":
            diagnostic = eventually(lambda: details(mcp, originals[0]["task_id"], "resource").get(
                "observation_slot_diagnostic"), bool, timeout=6)
            assert diagnostic["code"] == "native_observation_cleanup_incomplete" and diagnostic["slot_retained"]
            assert diagnostic["processes"][0]["pid"] == int(child_pid.read_text(encoding="ascii"))
            time.sleep(.45)
            assert not lab.peers.events("codex", connection=6)
            release.touch()
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=4)
            verified_exit.touch()
        lab.peers.wait_gate("codex", gate, connection=6)
        if observed == "UNKNOWN":
            diagnostic = details(mcp, originals[0]["task_id"], "resource")["observation_slot_diagnostic"]
            assert diagnostic["code"] == "native_observation_exit_unverified"
            assert diagnostic["process_exited"] is None and diagnostic["quarantine_seconds"] == .4
        for connection in (5, 6):
            lab.peers.release("codex", gate, connection=connection)
        assert mcp.close() == 0
    finally:
        release.touch()


def test_codex_batched_history_observations_share_process_slots_and_start_rate(lab):
    tasks = 8
    thread_ids = [f"00000000-0000-7000-8000-{100 + index:012d}" for index in range(tasks)]
    originals = _crashed_originals_for_budget(lab, thread_ids)
    observers = range(tasks + 1, 2 * tasks + 1)
    gate = "before-observation-thread-read"
    for connection in observers:
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "scoped-read"},
            {"gate": gate},
            {"send": {"error": {"code": -32602, "message": "offline original history unavailable"}},
             "reply_to": "scoped-read"},
        ], connection=connection)
    # Each fixture observer starts one direct process, with no descendants.
    env = child_probe(lab, """
        from chancery.native.process import ProcessExit
        from chancery.native.transport import Transport

        def direct_exit(self, rescan):
            return (ProcessExit.EXITED if self.resource_snapshot()["process_exited"] else ProcessExit.ALIVE), []
        Transport.observation_exit = direct_exit
    """, name="direct-history-workers")
    mcp = serve_codex(lab, env=env)

    def launched():
        return [(connection, row) for connection in observers for row in lab.peers.events("codex", connection=connection)
                if row["event"] == "start"]

    first = observers.start
    for connection in (first, first + 1):
        lab.peers.wait_gate("codex", gate, connection=connection)
    # Both slots are held for longer than the minimum start spacing. A batch
    # without a shared limit has time to start all its other processes.
    time.sleep(0.7)
    assert len(launched()) == 2
    for _ in range(3):
        view = mcp.call("wait", tasks=[ref(row) for row in originals], seconds=0)
        waiting = view["unknown"] + view["in_flight"]
        assert {row["turn_id"] for row in waiting} == {row["turn_id"] for row in originals}
        assert not view["completed"]

    # One original read closes at a time. A queued task must get its slot
    # without another MCP call, while the other occupied slot stays held.
    for connection in observers:
        lab.peers.release("codex", gate, connection=connection)
        exited = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=connection)
        if (next_connection := connection + 2) in observers:
            started = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=next_connection)
            assert started["monotonic_ns"] >= exited["monotonic_ns"]
            lab.peers.wait_gate("codex", gate, connection=next_connection)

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
    [original] = _crashed_originals_for_budget(lab, [THREAD_ID])
    for connection in (2, 3, 4):
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "scoped-read"},
            {"send": {"error": {"code": -32603, "message": "offline temporary read failure"}},
             "reply_to": "scoped-read"},
        ], connection=connection)
    mcp = serve_codex(lab)
    cursor = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)["monotonic_ns"]
    for connection, minimum_ns in ((3, 225_000_000), (4, 475_000_000)):
        def poll():
            assert not mcp.call("status", task_id=original["task_id"])["final"]
            mcp.call("wait", tasks=[ref(original)], seconds=0)
            return lab.peers.events("codex", connection=connection)

        events = eventually(poll, lambda rows: any(row["event"] == "start" for row in rows))
        [started] = [row for row in events if row["event"] == "start"]
        assert started["monotonic_ns"] - cursor >= minimum_ns
        cursor = lab.peers.wait_for("codex", lambda row: row["event"] == "exit",
                                    connection=connection)["monotonic_ns"]
    assert lab.peers.events("codex", connection=5) == []
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def _terminal_proof(mcp, head):
    return details(mcp, head["task_id"], "diagnostics", turn_id=head["turn_id"])["terminal_basis"]


def _answer_proof(mcp, head):
    return details(mcp, head["task_id"], "diagnostics", turn_id=head["turn_id"])["progress"]["stage"]["native_answer"]


def _empty_answer(mcp, head):
    page = mcp.call("result", task_id=head["task_id"], turn_id=head["turn_id"])
    assert ref(page) == ref(head) and page["text"] == "" and page["snapshot_sha256"] is None and not page["final"]
    return True


def _history_digest(method, reply):
    from hashlib import sha256
    from chancery.permissions.source import source_text
    from chancery.tasks.codex import _inbound_evidence

    return sha256(source_text(_inbound_evidence(method, reply)).encode()).hexdigest()


_REAP_TEST_PEER = """
from chancery.native.process import ProcessExit, process_group_absent
from chancery.native.transport import Transport
inspect = Transport.observation_exit
def test_peer_exit(self, rescan):
    if (self._process is not None and self._process.poll() is not None
            and process_group_absent(self._process.pid)):
        return ProcessExit.EXITED, []
    return inspect(self, rescan)
Transport.observation_exit = test_peer_exit
"""


def _prepare_recovery_rounds(lab, threads):
    owner = serve_codex(lab)
    originals = []
    for connection, thread in enumerate(threads, 1):
        terminal = {"method": "turn/completed", "params": {"threadId": thread, "turn": terminal_turn()}}
        query = {"method": "thread/items/list", "params": {"threadId": thread, "turnId": TURN_ID}}
        lab.peers.plan("codex", [*opening(lab, thread_id=thread), *turn_steps(thread_id=thread),
                                {"send": terminal}, {"recv": query}, {"gate": "answer-held"}], connection=connection)
        receipt = accepted(owner.dispatch("codex", key=f"recovery-original-{connection}"), "codex")
        lab.peers.wait_gate("codex", "answer-held", connection=connection)
        originals.append(head_when(owner, receipt, lambda row: row["prompt_terminal"]))
    assert owner.close() == 0
    return originals


def fail_history_write_intent(lab, thread_ids):
    fault = lab.directory / "history-intent-fault"
    fault.mkdir()
    allow = fault / "allow"
    env = child_probe(lab, dedent(f"""
        from pathlib import Path
        import sqlite3
        from chancery.tasks.codex import CodexDriver

        capture = CodexDriver._capture
        directory = Path({str(fault)!r})
        threads = {tuple(thread_ids)!r}

        def intent(self, direction, method, frame, *args, **kwargs):
            if (direction == "out" and method == "thread/items/list" and self.thread_id in threads
                    and not (directory / "allow").exists()):
                (directory / self.thread_id).touch()
                raise sqlite3.OperationalError("offline history write-intent failure")
            return capture(self, direction, method, frame, *args, **kwargs)

        CodexDriver._capture = intent
    """) + _REAP_TEST_PEER, name="history-intent-failure")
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
    evidence = _answer_proof(mcp, failed)
    assert evidence["reason"] == attribution["reason"] and len(evidence["sha256"]) == 64
    terminal = _terminal_proof(mcp, failed)
    assert terminal["event"] == "turn/completed"
    if observer:
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
                                *answer], connection=3)
    allow.touch()
    assert ref(delivered_answer(mcp, failed, text)) == ref(failed)
    assert _terminal_proof(mcp, failed) == terminal
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    if observer:
        assert lab.peers.received("codex", connection=3, method="thread/items/list")
        assert not lab.peers.received("codex", connection=3, method="turn/start")


@pytest.mark.parametrize("intent_fault", [False, True], ids=["rpc-error", "write-intent-failure"])
def test_codex_retrying_answer_readers_yield_a_slot_to_a_waiting_task(lab, intent_fault):
    thread_ids = [f"00000000-0000-7000-8000-{200 + index:012d}" for index in range(3)]
    env = None
    if intent_fault:
        env, emitted, allow = fail_history_write_intent(lab, thread_ids[:2])
    else:
        env = child_probe(lab, _REAP_TEST_PEER, name="retrying-history-peer")
    originals = _prepare_recovery_rounds(lab, thread_ids)
    for connection, thread_id in enumerate(thread_ids[:2], 4):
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
    ], connection=6)
    for connection in (7, 8):
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read"}, "capture_id": "history"},
            {"send": {"error": {"code": -32601, "message": "offline retry still unavailable"}}, "reply_to": "history"},
        ], connection=connection)

    mcp = serve_codex(lab, env=env)
    for connection in (4, 5):
        lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=connection)
        if intent_fault:
            eventually(emitted[connection - 4].is_file, bool)
            assert not lab.peers.received("codex", connection=connection, method="thread/items/list")
        else:
            lab.peers.wait_for("codex", lambda row: row["event"] == "fault_hit", connection=connection)
    # No subsequent MCP call drives the queue. A reader with a retryable
    # answer error must give the third original task a chance to read.
    started = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=6, timeout=12)
    exits = [row["monotonic_ns"] for connection in (4, 5) for row in lab.peers.events("codex", connection=connection)
             if row["event"] == "exit"]
    assert exits and min(exits) <= started["monotonic_ns"]
    assert ref(delivered_answer(mcp, originals[2], answer)) == ref(originals[2])
    if intent_fault:
        allow.touch()
    assert mcp.close() == 0
    assert all(message.get("method") in {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
               for connection in range(4, 9) for message in lab.peers.received("codex", connection=connection))


def test_codex_point_read_projects_original_answer_and_releases_observation_slot(lab):
    [original, *competitors] = _prepare_recovery_rounds(lab, (THREAD_ID, OTHER_TURN, SECOND_TURN))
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
    ], connection=4)
    for connection, thread_id in ((5, OTHER_TURN), (6, SECOND_TURN)):
        lab.peers.plan("codex", [
            *initialize_steps(), {"recv": {"method": "thread/read", "params": {"threadId": thread_id}},
                                  "capture_id": "queued-thread"},
            {"gate": "competing-budget-slot"},
            {"send": {"error": {"code": -32601, "message": "offline history unavailable"}}, "reply_to": "queued-thread"},
        ], connection=connection)
    mcp = serve_codex(lab, env=child_probe(lab, _REAP_TEST_PEER, name="point-history-peer"))
    lab.peers.wait_gate("codex", "point-read-pending", connection=4)
    awaiting = head_when(mcp, original, lambda row: row["prompt_terminal"])
    assert ref(awaiting) == ref(original) and _empty_answer(mcp, awaiting)
    [waiting] = mcp.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(waiting) == ref(original) and not waiting["final"]

    assert len(competitors) == 2
    lab.peers.wait_gate("codex", "competing-budget-slot", connection=5)
    assert lab.peers.events("codex", connection=6) == []
    lab.peers.release("codex", "point-read-pending", connection=4)

    final = delivered_answer(mcp, original, text)
    [waited] = mcp.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(final) == ref(waited) == ref(original) and waited["final"]
    evidence = _answer_proof(mcp, final)
    [query] = lab.peers.received("codex", method="thread/items/read", connection=4)
    source = {"id": query["id"], "result": {"data": [{"turnId": TURN_ID, "item": item, "outputDeferred": False}]}}
    assert evidence["method"] == point["method"] and evidence["native_turn_id"] == TURN_ID
    assert evidence["sha256"] == _history_digest("thread/items/read", source)
    assert evidence["seq"] > 0 and evidence["owner_epoch"] > 1
    assert evidence["connection_id"] != selected_turn(mcp, final)["connection_id"]
    exited = lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=4)
    queued = lab.peers.wait_for("codex", lambda row: row["event"] == "start", connection=6)
    assert queued["monotonic_ns"] >= exited["monotonic_ns"]
    for connection in (5, 6):
        lab.peers.release("codex", "competing-budget-slot", connection=connection)
    assert mcp.close() == 0
    assert all(len(lab.peers.received("codex", method="turn/start", connection=c)) == 1 for c in (1, 2, 3))
    assert all(message.get("method") in {"initialize", "initialized", "thread/read", "thread/turns/list",
                                         "thread/items/list", "thread/items/read"}
               for message in lab.peers.received("codex", connection=4))


@pytest.mark.parametrize("alter_text", [False, True], ids=["method-only", "method-and-text"])
def test_codex_point_read_cannot_be_projected_as_a_history_list(lab, alter_text):
    owner, _, original = start_with_answer_held(lab)
    terminal_ref = _terminal_proof(owner, original)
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
    [rpc] = lab.peers.received("codex", connection=2, method="thread/items/read")
    reply = {"id": rpc["id"], "result": {"data": [{"turnId": TURN_ID, "item": item, "outputDeferred": False}]}}
    assert evidence["sha256"] == _history_digest("thread/items/read", reply)
    assert evidence["method"] == "thread/items/read"
    assert len(evidence["answer_items"]) == 1
    status = mcp.call("status", task_id=original["task_id"])
    assert ref(status) == ref(original) and not status["final"]
    assert _empty_answer(mcp, original) and _terminal_proof(mcp, original) == terminal_ref
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize("existing_observer", [False, True], ids=["restart", "takeover"])
def test_codex_later_history_can_supply_initially_missing_final_item(lab, existing_observer):
    terminal = terminal_turn()
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *history_steps(lab.workspace, items={TURN_ID: [[]]}), terminal_frame(terminal),
        {"gate": "retire-after-empty-history"}, {"exit": 0},
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: (row.get("answer_attribution") or {}).get("reason")
                         == "native_final_answer_missing")
    terminal_ref = _terminal_proof(owner, original)
    assert original["prompt_terminal"] and _empty_answer(owner, original)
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
        lab.peers.release("codex", "retire-after-empty-history")
        wait_for_codex_retirement(lab, original["task_id"])
    else:
        assert owner.close() == 0
    reader = serve_codex(lab)
    lab.peers.wait_gate("codex", "later-answer", connection=2)
    assert _empty_answer(reader, original)
    if existing_observer:
        assert owner.process.poll() is None
    lab.peers.release("codex", "later-answer", connection=2)

    restored = delivered_answer(reader, receipt, text)
    assert ref(restored) == ref(original)
    [waited] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(waited) == ref(original) and waited["final"]
    assert _terminal_proof(reader, original) == terminal_ref
    assert reader.close() == 0
    if existing_observer:
        assert owner.close() == 0
    assert lab.peers.received("codex", connection=2, method="thread/items/list")
    assert not lab.peers.received("codex", connection=2, method="turn/resume")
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
    assert cancel["write_status"] == "written" and cancel["stop_confirmation"] == "native_terminal"
    lab.peers.wait_gate("codex", "answer-held-after-cancel")
    stopped = mcp.call("wait", task_id=receipt["task_id"], seconds=0)
    assert ref(stopped) == ref(active) and stopped["prompt_terminal"] and stopped["terminal_kind"] == "completed"
    assert not stopped["native_stop_confirmed"] and not stopped["final"]
    assert _empty_answer(mcp, stopped)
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
        {"send": final_page(old_text), "reply_to": "original-answer"},
    ], connection=2)
    plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN, label="new-turn"),
                            *finish_turn(lab, new_text, turn_id=SECOND_TURN)], connection=3)
    mcp = serve_codex(lab)
    lab.peers.wait_gate("codex", "reader-before-followup", connection=2)
    assert lab.peers.received("codex", connection=2, method="thread/resume") == []
    arguments = {"task_id": original["task_id"], "request_key": "explicit-new-turn",
                 "instruction": "continue with another question"}
    holding = mcp.call("followup", **arguments)
    assert holding["code"] in {"owner_conflict", "recovery_unavailable", "task_not_ready"}, holding
    assert holding["this_call_may_have_sent"] is False
    assert not lab.peers.events("codex", connection=3)
    lab.peers.release("codex", "reader-before-followup", connection=2)
    assert ref(delivered_answer(mcp, original, old_text)) == ref(original)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
    receipt = accepted(eventually(lambda: mcp.call("followup", **arguments), lambda row: "code" not in row), "codex")
    second = delivered_answer(mcp, receipt, new_text, native_turn=SECOND_TURN, on_status=codex_followup_check(
        lab, receipt, connection=3,
    ))
    assert second["turn_id"] != original["turn_id"]
    assert answer_text(mcp, original) == old_text
    assert mcp.close() == 0
    [resumed] = lab.peers.received("codex", connection=3, method="thread/resume")
    [previous] = lab.peers.received("codex", method="turn/start")
    [followup] = lab.peers.received("codex", connection=3, method="turn/start")
    assert resumed["params"]["threadId"] == followup["params"]["threadId"] == THREAD_ID
    assert followup["params"]["clientUserMessageId"] != previous["params"]["clientUserMessageId"]
    assert [row["method"] for row in lab.peers.received("codex", connection=3)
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
    terminal_ref = _terminal_proof(owner, original)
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
    witness = _answer_proof(reader, head)
    queries = lab.peers.received("codex", connection=2, method="thread/items/list")
    assert witness["reason"] == reason and witness["method"] == "thread/items/list"
    assert any(query["params"]["turnId"] == TURN_ID and
               witness["sha256"] == _history_digest("thread/items/list", page | {"id": query["id"]})
               for query in queries)
    assert _terminal_proof(reader, head) == terminal_ref
    assert reader.close() == 0
    assert not lab.peers.received("codex", connection=2, method="thread/resume")

    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]}),
    ], connection=3)
    fresh = serve_codex(lab)
    assert ref(delivered_answer(fresh, receipt, text)) == ref(original)
    assert fresh.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert lab.peers.received("codex", connection=3, method="thread/items/list")
    assert not lab.peers.received("codex", connection=3, method="thread/resume")


@pytest.mark.parametrize("publisher", ["online-reader", "other-service"])
def test_codex_late_verified_exit_recovers_original_answer_without_a_public_read(lab, publisher, observable_processes):
    ready = lab.directory / "recovery-startup-finished"
    peer_ready = lab.directory / "peer-startup-finished"
    verify_exit = lab.directory / "verify-original-exit"
    original_peer = lab.directory / "original-physical-pid"
    env = process_probe(lab, f"""
        import os
        from pathlib import Path
        from chancery.native import process
        from chancery.tasks.modeb import ModeBTaskService

        startup, confirm = ModeBTaskService.start_recovery, ModeBTaskService._confirm_writer_exit
        observe = ModeBTaskService._observe_history
        role = os.environ.get("CHANCERY_TEST_ROLE", "owner")
        can_publish = (role == "online-reader") if {publisher!r} == "online-reader" else (role == "other-service")
        permitted = Path({str(verify_exit)!r})
        marker = Path({str(original_peer)!r})
        classify = process.native_writer_state

        def signal_ready(self):
            startup(self)
            if role == "online-reader":
                Path({str(ready)!r}).touch()
            elif role == "other-service":
                Path({str(peer_ready)!r}).touch()

        def confirm_when_verifiable(self, *args, **kwargs):
            if can_publish and permitted.exists():
                return confirm(self, *args, **kwargs)

        def observe_only_on_reader(self, *args, **kwargs):
            if role == "other-service":
                return None
            return observe(self, *args, **kwargs)

        def verify_fixture_writer(identity):
            if (can_publish and permitted.exists() and marker.is_file() and isinstance(identity, dict)
                    and identity.get("pid") == int(marker.read_text())
                    and process.process_exit_state(identity) is process.ProcessExit.EXITED
                    and process.process_group_absent(identity["pgid"])):
                return process.ProcessExit.EXITED
            return classify(identity)

        ModeBTaskService.start_recovery = signal_ready
        ModeBTaskService._confirm_writer_exit = confirm_when_verifiable
        ModeBTaskService._observe_history = observe_only_on_reader
        process.native_writer_state = verify_fixture_writer
    """, name="verified-original-writer-exit")
    reader = serve_codex(lab, env=env | {"CHANCERY_TEST_ROLE": "online-reader"})
    eventually(ready.is_file, bool)
    peer = None
    if publisher == "other-service":
        peer = serve_codex(lab, env=env | {"CHANCERY_TEST_ROLE": "other-service"})
        eventually(peer_ready.is_file, bool)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"gate": "hold-physical-owner"}])
    kimi_session = "codex-history-watch"
    owner = serve_codex(lab, env=env | {"KIMI_CODE_SESSION_ID": kimi_session}, client_name="kimi-code")
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    turn = original["turn_id"]
    origin_pid = lab.peers.wait_for("codex", lambda row: row["event"] == "start")["pid"]
    original_peer.write_text(str(origin_pid))
    assert owner.close() == 0
    eventually(lambda: process_status(origin_pid), lambda state: not state or state.startswith("Z"))
    ledger = """
        SELECT b.terminal_kind,b.terminal_basis,c.state,c.basis,c.proof
        FROM turn b JOIN capacity c ON c.op=b.op WHERE b.turn_id=?
    """
    [held] = db_read(lab, ledger, (turn,))
    assert held == (None, None, "held", None, None)
    assert not lab.peers.events("codex", connection=2)
    text = "the original final answer after retirement"
    unproved = terminal_turn(status="interrupted", completed_at=False)
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[unproved]]),
        {"recv": item_query(), "capture_id": "late-original-page"}, {"gate": "late-original-page"},
        {"send": final_page(text), "reply_to": "late-original-page"}], connection=2)
    verify_exit.touch()
    [released] = eventually(lambda: db_read(lab, ledger, (turn,)), lambda rows: rows[0][2] == "released", timeout=10)
    if peer is not None:
        assert peer.close() == 0
    assert released[0] == "interrupted" and released[3] == "native_terminal"
    evidence = json.loads(released[1])
    assert evidence["reason"] == "original_native_process_exited"
    assert evidence["source_ref"]["connection_id"] == original["native_start_evidence"]["native_record_ref"]["connection_id"]
    lab.peers.wait_gate("codex", "late-original-page", connection=2, timeout=8)
    assert reader.process.poll() is None
    lab.peers.release("codex", "late-original-page", connection=2)
    # The source evidence and answer must commit before any public read can wake another observer.
    eventually(lambda: db_read(lab, """
        SELECT json_extract(b.attribution,'$.final') FROM turn b JOIN answer_blob a ON a.op=b.op WHERE b.turn_id=?
    """, (turn,)), lambda rows: rows == [(1,)])
    assert answer_text(reader, original) == text
    assert db_read(lab, ledger, (turn,)) == [released]
    assert_read_only_recovery(lab, 2)
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert not lab.peers.received("codex", method="turn/interrupt")

    watch = lab.cli("hook", "watch", "--state-dir", lab.root, "--ticket", receipt["notification"]["ticket"],
                    env={"KIMI_CODE_SESSION_ID": kimi_session}, timeout=6)
    assert watch.returncode == 0, watch.stderr
    event = json.loads(watch.stdout)
    assert event["ref"] == ref(original)
    assert (event["event"], event["prompt_terminal"], event["stop_reason"], event["final"]) == (
        "completed", True, "interrupted", True,
    )
    assert reader.close() == 0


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
        {"recv": item_query(), "capture_id": "held-answer"}, {"gate": "observer-with-pending-answer"},
        {"send": final_page(old_text), "reply_to": "held-answer"},
    ], connection=2)
    lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace, conflict=True)], connection=3)
    plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, turn_id=SECOND_TURN)], connection=4)

    mcp = serve_codex(lab)
    lab.peers.wait_gate("codex", "observer-with-pending-answer", connection=2)
    initial = mcp.call("followup", task_id=original["task_id"], request_key="blocked-by-original-reader",
                       instruction="new explicit question")
    assert initial["code"] in {"owner_conflict", "recovery_unavailable", "task_not_ready"}
    assert initial["this_call_may_have_sent"] is False and not lab.peers.events("codex", connection=3)
    lab.peers.release("codex", "observer-with-pending-answer", connection=2)
    assert ref(delivered_answer(mcp, original, old_text)) == ref(original)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
    arguments = dict(task_id=original["task_id"], request_key="while-native-writer-holds-thread", instruction="new question")
    receipt = accepted(eventually(lambda: mcp.call("followup", **arguments), lambda row: "code" not in row), "codex")
    failure = head_when(mcp, receipt, lambda row: row["write_status"] == "not_written")
    assert failure["diagnostic"]["code"] == "native_owner_conflict" and failure["turn_id"] is None
    replay = mcp.call("followup", **arguments)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    assert not lab.peers.received("codex", connection=3, method="turn/start")
    wait_for_codex_retirement(lab, original["task_id"], epoch=3)
    continued = accepted(mcp.call("followup", task_id=original["task_id"], request_key="after-holder-departs",
                                  instruction="new explicit question"), "codex")
    delivered_answer(mcp, continued, native_turn=SECOND_TURN)
    assert answer_text(mcp, original) == old_text
    assert not lab.peers.received("codex", connection=2, method="thread/resume")
    assert len(lab.peers.received("codex", connection=3, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=4, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=4, method="turn/start")) == 1
    assert mcp.close() == 0


@pytest.mark.parametrize("failures", [
    pytest.param(("conflict",) * 2, id="two-conflicts"),
    pytest.param(("conflict",) * 4, id="four-conflicts"),
    pytest.param(("conflict", "wrong-thread", "reply-lost", "timeout", "projection-failed", "replacement-init-failed"),
                 id="mixed-resume-failures"),
])
def test_codex_previous_answer_survives_repeated_native_writer_conflicts(lab, failures):
    owner, _, original = start_with_answer_held(lab)
    terminal_ref = _terminal_proof(owner, original)
    assert owner.close() == 0
    old_text = "Answer owed to the original operation"
    new_text = "Answer to the successful followup"
    task = original["task_id"]
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(old_text)]]},
    )], connection=2)
    first_writer = 3
    writer = first_writer + len(failures)
    for connection, fault in enumerate(failures, start=first_writer):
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
        lab.peers.plan("codex", [*initialize, *resume], connection=connection)
    plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, new_text, turn_id=SECOND_TURN)],
                      connection=writer)

    env = {}
    withhold_reply = lab.directory / "withhold-resume-reply"
    if "projection-failed" in failures:
        projection_failed = lab.directory / "resume-projection-failed-once"
        env = child_probe(lab, f"""
            from pathlib import Path
            from chancery.common import ToolError
            from chancery.tasks.codex import CodexDriver
            from chancery.tasks.modeb_controller import ModeBController

            persist = ModeBController.codex_event
            resume = CodexDriver.resume
            marker = Path({str(projection_failed)!r})
            withhold_reply = Path({str(withhold_reply)!r})

            def project(self, event):
                if event["kind"] == "thread_bound" and event.get("method") == "thread/resume" and not marker.exists():
                    marker.touch()
                    raise ToolError("audit_unavailable", "offline writer projection failure")
                return persist(self, event)

            def short_resume(self, binding, **kwargs):
                if not withhold_reply.exists():
                    return resume(self, binding, **kwargs)
                timeout, self._rpc_timeout = self._rpc_timeout, .8
                try:
                    return resume(self, binding, **kwargs)
                finally:
                    self._rpc_timeout = timeout

            ModeBController.codex_event = project
            CodexDriver.resume = short_resume
        """, name="failed-resume-obligations")
    client = serve_codex(lab, env=env)
    assert ref(delivered_answer(client, original, old_text)) == ref(original)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
    codes = {"conflict": "native_owner_conflict", "wrong-thread": "native_protocol_unsupported",
             "reply-lost": "native_connection_lost", "timeout": "native_rpc_timeout",
             "projection-failed": "audit_unavailable", "replacement-init-failed": "native_protocol_unsupported"}
    for connection, fault in enumerate(failures, start=first_writer):
        args = dict(task_id=task, request_key=f"writer-busy-{connection}", instruction="An explicit new turn")
        if fault == "timeout":
            withhold_reply.touch()
        receipt = accepted(eventually(lambda: client.call("followup", **args), lambda row: "code" not in row), "codex")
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
        assert failure["turn_id"] is None
        assert _terminal_proof(client, original) == terminal_ref and answer_text(client, original) == old_text

    receipt = accepted(eventually(lambda: client.call("followup", task_id=task, request_key="writer-now-free",
                        instruction="A new explicit attempt"), lambda row: "code" not in row), "codex")
    latest = delivered_answer(client, receipt, new_text, native_turn=SECOND_TURN)
    assert latest["turn_id"] != original["turn_id"]
    assert _terminal_proof(client, original) == terminal_ref
    queries = lab.peers.received("codex", connection=2, method="thread/items/list")
    assert sum(query["params"]["turnId"] == TURN_ID for query in queries) == 1
    assert client.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert len(lab.peers.received("codex", connection=writer, method="turn/start")) == 1


@pytest.mark.skipif(sys.platform not in {"darwin", "linux"}, reason="Needs native process enumeration")
def test_codex_first_explicit_followup_admits_before_observer_census(lab):
    owner, _, original = start_with_answer_held(lab)
    begin_seen = lab.directory / "explicit-followup-entered"
    observed = lab.directory / "process-census-during-explicit-followup"
    env = child_probe(lab, f"""
        import sys
        from pathlib import Path
        from threading import local
        from chancery.native import process
        from chancery.tasks.modeb_controller import ModeBController

        begin = ModeBController._begin_codex
        implementation = "_darwin_stdio_candidates" if sys.platform == "darwin" else "_linux_stdio_candidates"
        enumerate_processes = getattr(process, implementation)
        scope = local()

        def trace_begin(self, *args, **kwargs):
            Path({str(begin_seen)!r}).touch()
            scope.entered = True
            try:
                return begin(self, *args, **kwargs)
            finally:
                scope.entered = False

        def trace_census(*args, **kwargs):
            if getattr(scope, "entered", False):
                Path({str(observed)!r}).touch()
            return enumerate_processes(*args, **kwargs)

        ModeBController._begin_codex = trace_begin
        setattr(process, implementation, trace_census)
    """, name="takeover-process-census")

    client = serve_codex(lab, env=env)
    assert owner.close() == 0
    assert not lab.peers.events("codex", connection=2)
    resume_request, resume_reply = resume_steps(lab.workspace)
    lab.peers.plan("codex", [
        *initialize_steps(), resume_request, {"gate": "resume-reply-held"}, resume_reply,
        *history_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, turn_id=SECOND_TURN),
    ], connection=2)
    new_round = accepted(client.call(
        "followup", task_id=original["task_id"], request_key="takeover-on-followup", instruction="new explicit question",
    ), "codex")
    lab.peers.wait_gate("codex", "resume-reply-held", connection=2)
    assert begin_seen.is_file() and not observed.exists()
    assert not lab.peers.received("codex", connection=2, method="turn/start")
    assert not lab.peers.events("codex", connection=3)
    lab.peers.release("codex", "resume-reply-held", connection=2)
    delivered_answer(client, new_round, native_turn=SECOND_TURN)
    wire = lab.peers.received("codex", connection=2)
    [resumed] = [message for message in wire if message.get("method") == "thread/resume"]
    [sent] = [message for message in wire if message.get("method") == "turn/start"]
    [before] = [message for message in wire if message.get("method") == "thread/read"]
    assert sent["params"]["threadId"] == resumed["params"]["threadId"] == THREAD_ID
    assert before["params"] == {"threadId": THREAD_ID, "includeTurns": False}
    assert wire.index(resumed) < wire.index(before) < wire.index(sent)
    assert not lab.peers.events("codex", connection=3)
    assert client.close() == 0

    old_text = "original answer available from persisted history"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]],
                                           items={TURN_ID: [[final_item(old_text)]]}),
    ], connection=3)
    reader = serve_codex(lab)
    old, new = details(reader, original["task_id"], "turns")
    assert ref(old) == ref(original) and ref(new) != ref(original)
    eventually(lambda: reader.call("result", task_id=original["task_id"], turn_id=original["turn_id"]),
               lambda page: page["final"] and page["text"] == old_text, timeout=10)
    assert lab.peers.received("codex", connection=3, method="thread/items/list")
    assert not lab.peers.received("codex", connection=3, method="thread/resume")
    assert reader.close() == 0


def test_codex_first_explicit_followup_recovers_unsettled_original_after_refusal(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    env = child_probe(lab, """
        from chancery.tasks.modeb import ModeBTaskService
        ModeBTaskService.start_recovery = lambda self: None
    """, name="followup-without-startup-scan")
    client = serve_codex(lab, env=env)
    assert owner.close() == 0
    assert not lab.peers.events("codex", connection=2)

    old_text = "The original turn completed in native history"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]],
                                           items={TURN_ID: [[final_item(old_text)]]}),
    ], connection=2)
    refused(client.call("followup", task_id=original["task_id"], request_key="unsettled-original",
                        instruction="do not send before the original is settled"), "operation_unsettled")
    # The refused call schedules this read even before another client query.
    lab.peers.wait_for("codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "thread/items/list",
                       connection=2)
    assert ref(delivered_answer(client, receipt, old_text)) == ref(original)
    assert client.close() == 0
    assert_read_only_recovery(lab, 2)
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize("cut", ["wrong-home", "stop", "policy"])
def test_unread_history_cannot_settle_a_completed_original(lab, cut):
    owner, receipt, original = start_with_answer_held(lab)
    assert owner.kill() < 0
    task = receipt["task_id"]
    [(home,)] = db_read(lab, "SELECT json_extract(native_scope,'$[1]') FROM turn WHERE turn_id=?",
                        (original["turn_id"],))
    observed = lab.directory / "history-blocked"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.common import ToolError
        from chancery.tasks.codex import CodexDriver
        from chancery.tasks.modeb import ModeBTaskService
        from chancery.state import StateError

        marker = Path({str(observed)!r})
        original = ModeBTaskService._recover_orphan
        def attempt(self, *args, **kwargs):
            def block_open(driver, *args, **kwargs):
                marker.touch()
                if {cut!r} == "policy":
                    raise ToolError("delegation_denied", "disabled before history")
                driver._codex_home = "different-home" if {cut!r} == "wrong-home" else {home!r}
            def block_history(driver, *args, **kwargs):
                assert {cut!r} == "stop"
                marker.write_text("stop")
                self.stop_observing()
                raise StateError("store closed during shutdown")
            CodexDriver.open = block_open
            CodexDriver.recover_turn = block_history
            return original(self, *args, **kwargs)
        ModeBTaskService._recover_orphan = attempt
    """)
    reader = serve_codex(lab, env=env)
    eventually(observed.exists, bool)
    wait_for_codex_retirement(lab, task, epoch=2)
    if cut == "stop":
        assert observed.read_text() == "stop"
    [(active, terminal, attribution)] = db_read(lab, """
        SELECT o.active,b.terminal_kind,b.attribution FROM turn b JOIN operation o ON o.id=b.op
        WHERE b.turn_id=?
    """, (original["turn_id"],))
    assert active == 1 and terminal == "completed"
    assert json.loads(attribution).get("reason") != "native_final_answer_missing"
    assert reader.close() == 0
    assert not lab.peers.events("codex", connection=2)
    text = "answer after authorized recovery"
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]})], connection=2)
    resumed = serve_codex(lab)
    final = delivered_answer(resumed, receipt, text)
    assert ref(final) == ref(original) and final["terminal_basis"] == original["terminal_basis"]
    assert resumed.close() == 0
    assert_read_only_recovery(lab, 2)
