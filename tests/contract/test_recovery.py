import gzip
import json
import select
import signal
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from mcp_cases import (
    accepted, chunk, db_read, details, eventually, field_values, native_result, native_session,
    pages, plan_acp_resume, prompt, ref, refused, settled,
)
from fixtures.hosts.interaction_wire import bash_input, permission, selected, waiting
from peers.control import BINARIES, startup_steps
from tests.contract.v024_cases import leave_original_process_unverified
from tests.unit.codex_service_cases import child_probe


FAULTS = Path(__file__).resolve().parents[1] / "fixtures" / "journal_faults"
FAULT_EXIT = 77


class FaultCut:
    def __init__(self, lab):
        self.arm_file = lab.directory / "journal-cut.json"
        self.witness = lab.directory / "journal-cut-reached.json"

    @property
    def env(self):
        return {"PYTHONPATH": str(FAULTS), "CHANCERY_TEST_JOURNAL_CUT": str(self.arm_file)}

    def arm(self, point, **parameters):
        config = {"point": point, "witness": str(self.witness), **parameters}
        temporary = self.arm_file.with_suffix(".tmp")
        temporary.write_text(json.dumps(config), encoding="utf-8")
        temporary.replace(self.arm_file)

    def check(self, process, point):
        try:
            code = process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pytest.fail(f"the CLI did not reach the configured stdlib boundary: {point}")
        assert code == FAULT_EXIT, f"exit {code} before the configured boundary {point}"
        data = json.loads(self.witness.read_text(encoding="utf-8"))
        assert data["point"] == point
        return data


    def held(self):
        return eventually(self.witness.exists, bool)


class ProjectionCut(FaultCut):
    def __init__(self, lab):
        super().__init__(lab)
        self.release = lab.directory / "resume-projection"
        self.probe = child_probe(lab, f"""
            from contextlib import contextmanager
            import json, os, time
            from pathlib import Path
            from chancery.tasks.modeb_controller import ModeBController
            from chancery.state.modeb_store import ModeBState
            config = Path({str(self.arm_file)!r})
            receive, write = ModeBController._acp_receive, ModeBState.write

            def boundary(point):
                if not config.exists():
                    return
                cut = json.loads(config.read_text())
                if point != cut["point"]:
                    return
                Path(cut["witness"]).write_text(json.dumps(cut))
                if point != "hold_receive":
                    os._exit({FAULT_EXIT})
                deadline = time.monotonic() + 12
                while not Path({str(self.release)!r}).exists():
                    assert time.monotonic() < deadline
                    time.sleep(.01)

            def pause(self, seq, raw, frame):
                boundary("hold_receive")
                if "stopReason" in (frame.get("result") or {{}}):
                    boundary("before_projection")
                return receive(self, seq, raw, frame)

            @contextmanager
            def terminal_write(self, *args, **kwargs):
                with write(self, *args, **kwargs) as tx:
                    yield tx
                    terminal = config.exists() and tx._db.execute(
                        "SELECT 1 FROM turn WHERE terminal_kind IS NOT NULL").fetchone()
                    if terminal:
                        boundary("before_sqlite_commit")
                if terminal:
                    boundary("after_sqlite_commit")

            ModeBState.write = terminal_write
            ModeBController._acp_receive = pause
        """)

    def hold(self):
        self.arm("hold_receive")
        return self.release

def takeover_readback(mcp, task):
    return eventually(lambda: mcp.call("status", task_id=task),
                      lambda head: not head.get("recovery") and (
                          head["prompt_terminal"] or head.get("observation_end_basis")
                      ))


@pytest.mark.parametrize("point", ["torn_append", "after_fsync", "before_sqlite_commit"])
def test_journal_fault_fixture_reaches_each_exact_stdlib_boundary(lab, point):
    cut = FaultCut(lab)
    store = lab.root / "store"
    store.mkdir(parents=True)
    journal = store / "fixture.jsonl.gz"
    prefix = gzip.compress(b"already committed\n")
    journal.write_bytes(prefix)
    database = store / "state.sqlite3"
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("CREATE TABLE turn(terminal_kind TEXT)")
        db.execute("INSERT INTO turn VALUES (NULL)")
    cut.arm(point, journal=str(journal), offset=len(prefix))
    script = """
import gzip
import os
import sqlite3
import sys
with open(sys.argv[1], "ab") as stream:
    stream.write(gzip.compress(b"new terminal member\\n"))
    stream.flush()
    os.fsync(stream.fileno())
with sqlite3.connect(sys.argv[2]) as db:
    db.execute("UPDATE turn SET terminal_kind='native_stop'")
"""
    process = lab.start(sys.executable, "-c", script, str(journal), str(database), env=cut.env)
    actual = cut.check(process, point)
    assert actual["offset"] == len(prefix) and actual["size"] == journal.stat().st_size
    assert journal.read_bytes().startswith(prefix)
    if point == "torn_append":
        with pytest.raises((EOFError, OSError)):
            gzip.decompress(journal.read_bytes())
    else:
        assert gzip.decompress(journal.read_bytes()) == b"already committed\nnew terminal member\n"
    assert db_read(lab, "SELECT terminal_kind FROM turn") == [(None,)]


def test_journal_pause_fixture_leaves_appended_bytes_unprojected_until_release(lab):
    cut = FaultCut(lab)
    journal = lab.directory / "fixture.jsonl.gz"
    release = lab.directory / "release-append"
    record = gzip.compress(b"complete\n")
    cut.arm("hold_after_fsync", journal=str(journal), offset=0, release=str(release))
    script = """
import gzip
import os
import sys
with open(sys.argv[1], "wb") as stream:
    stream.write(gzip.compress(b"complete\\n"))
    stream.flush()
    os.fsync(stream.fileno())
print("projection", flush=True)
"""
    process = lab.start(sys.executable, "-c", script, str(journal), env=cut.env)
    cut.held()
    try:
        assert gzip.decompress(journal.read_bytes()) == gzip.decompress(record)
        assert not select.select([process.stdout], [], [], 0)[0], "writer crossed the pause"
    finally:
        release.touch()
    assert select.select([process.stdout], [], [], 2)[0]
    assert process.stdout.readline() == b"projection\n"
    assert process.wait(timeout=2) == 0


@pytest.mark.parametrize("raw", [False, True], ids=["file-write", "os-write"])
def test_prompt_write_fault_fixture_records_actual_peer_receipt(lab, raw):
    cut = FaultCut(lab)
    cut.arm("after_prompt_write")
    lab.peers.plan("kimi", [prompt("session", "prompt", "fixture body"), {"gate": "received"}])
    script = """
import json
import os
import subprocess
import sys
peer = subprocess.Popen([sys.argv[1], "acp"], stdin=subprocess.PIPE)
msg = {"jsonrpc": "2.0", "id": 0, "method": "session/prompt",
       "params": {"sessionId": "session", "prompt": [{"type": "text", "text": "fixture body"}]}}
if sys.argv[2] == "os":
    os.write(peer.stdin.fileno(), json.dumps(msg).encode() + b"\\n")
else:
    peer.stdin.write(json.dumps(msg).encode())
    peer.stdin.write(b"\\n")
"""
    process = lab.start(sys.executable, "-c", script, str(BINARIES["kimi"]), "os" if raw else "file", env=cut.env)
    lab.peers.wait_gate("kimi", "received")
    witness = cut.check(process, "after_prompt_write")
    [message] = lab.peers.received("kimi", method="session/prompt")
    assert witness["native_id"] == message["id"] and type(message["id"]) is int


def test_bystander_stack_fixture_reads_a_stalled_child_without_stopping_it(lab):
    stack = lab.directory / "stacks.txt"
    env = {"PYTHONPATH": str(FAULTS), "CHANCERY_TEST_STACK_DUMP": str(stack)}
    script = "def waiting_on_input():\n    print('waiting', flush=True)\n    input()\nwaiting_on_input()\n"
    process = lab.start(sys.executable, "-c", script, env=env)
    assert select.select([process.stdout], [], [], 2)[0]
    assert process.stdout.readline() == b"waiting\n"
    process.send_signal(signal.SIGUSR1)
    eventually(lambda: stack.read_text(encoding="utf-8"), lambda text: "waiting_on_input" in text)
    assert process.poll() is None
    process.stdin.write(b"\n")
    assert process.wait(timeout=2) == 0


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_exit_before_prompt_is_not_sent_and_same_key_does_not_replay(lab, provider):
    session = native_session(provider)
    normal = startup_steps(provider, lab.workspace, session_id=session)
    lab.peers.plan(provider, [normal[0], {"gate": "no-initialize-reply"}])
    owner = lab.serve()
    receipt = accepted(owner.dispatch(provider), provider)
    task = receipt["task_id"]
    lab.peers.wait_gate(provider, "no-initialize-reply")
    assert not lab.peers.received(provider, method="session/new")
    assert not lab.peers.received(provider, method="session/prompt")
    owner.kill()

    rival = lab.serve()
    head = takeover_readback(rival, task)
    assert head["operation_id"] == receipt["operation_id"]
    assert head["turn_id"] is None and not head["prompt_terminal"]
    assert head["acceptance"] == "prompt_not_sent" and not head["native_prompt_send_unknown"], head
    replay = rival.dispatch(provider)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    assert replay["acceptance"] == "prompt_not_sent"
    assert not lab.peers.events(provider, connection=2)


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_crash_after_native_write_keeps_uncertain_receipt_and_never_replays(lab, provider):
    cut = FaultCut(lab)
    session = native_session(provider)
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + [
        prompt(session, "only"), {"gate": "pipe-received"},
    ])
    owner = lab.serve(env=cut.env)
    cut.arm("after_prompt_write")
    owner.begin_call("dispatch", provider=provider, workspace=str(lab.workspace), instruction="offline prompt",
                     request_key="first")
    lab.peers.wait_gate(provider, "pipe-received")
    witness = cut.check(owner.process, "after_prompt_write")
    [recipient] = lab.peers.received(provider, method="session/prompt")
    assert recipient["id"] == witness["native_id"]
    [original] = db_read(lab, """SELECT t.task_id,o.operation_id,a.phase FROM action a
                              JOIN operation o ON o.id=a.op JOIN task t ON t.id=o.task WHERE a.kind='prompt'""")
    task, op, phase = original
    assert phase == "attempting"

    rival = lab.serve()
    takeover_readback(rival, task)
    after = rival.dispatch(provider)
    assert after["replayed"] and after["task_id"] == task and after["operation_id"] == op
    assert after["acceptance"] == "native_prompt_send_unknown" and after["native_prompt_send_unknown"]
    result = rival.call("followup", task_id=task, request_key="must-not-send", instruction="another request")
    assert result["code"] in {"operation_unsettled", "recovery_unavailable"}, result
    assert result["this_call_may_have_sent"] is False
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert not lab.peers.events(provider, connection=2)


@pytest.mark.parametrize("point", ["before_projection", "before_sqlite_commit", "after_sqlite_commit"])
def test_takeover_reads_only_committed_terminal_before_any_native_load(lab, point):
    cut = ProjectionCut(lab)
    session = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "original"), chunk("kimi", session, "retained answer"),
        {"gate": "before-native-terminal"}, native_result("original", stopReason="end_turn"),
    ])
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session, resume=True) + [
        prompt(session, "new", "new task step"), {"gate": "new-prompt-received"},
        chunk("kimi", session, "after load"), native_result("new", stopReason="end_turn"),
    ], connection=2)
    owner = lab.serve(env=cut.probe)
    original = accepted(owner.dispatch(), "kimi")
    task = original["task_id"]
    lab.peers.wait_gate("kimi", "before-native-terminal")
    active = eventually(lambda: owner.call("status", task_id=task),
                        lambda head: head.get("answer_characters") == len("retained answer"))
    op = original["operation_id"]
    assert not active["prompt_terminal"]
    cut.arm(point)
    lab.peers.release("kimi", "before-native-terminal")
    cut.check(owner.process, point)
    committed = point == "after_sqlite_commit"
    assert db_read(lab, """SELECT b.terminal_kind, c.state, ans.op IS NOT NULL FROM turn b
                           JOIN operation o ON b.op=o.id JOIN capacity c ON c.op=o.id
                           LEFT JOIN answer_blob ans ON ans.op=o.id WHERE o.operation_id=?""", (op,)) == [
        ("completed", "released", 1) if committed else (None, "held", 0),
    ]
    if not committed:
        leave_original_process_unverified(lab, active)

    rival = lab.serve()
    takeover_readback(rival, task)
    reply = rival.call("followup", task_id=task, request_key="next", instruction="new task step")
    if not committed:
        assert reply["code"] in {"operation_unsettled", "recovery_unavailable"}, reply
        assert reply["this_call_may_have_sent"] is False
        assert not rival.call("status", task_id=task)["prompt_terminal"]
        assert not lab.peers.events("kimi", connection=2)
    else:
        accepted(reply, "kimi")
        lab.peers.wait_gate("kimi", "new-prompt-received", connection=2)
        assert db_read(lab, """SELECT t.terminal_kind, a.phase, c.basis FROM turn t
                               JOIN action a USING(op) JOIN capacity c USING(op)
                               WHERE t.turn_id=? AND a.kind='prompt'""", (active["turn_id"],)) == [
            ("completed", "sent", "native_terminal"),
        ]
        _, old_text = pages(rival, "result", task_id=task, turn_id=active["turn_id"])
        assert old_text == "retained answer"
        assert len(lab.peers.received("kimi", connection=2, method="session/load")) == 1
        lab.peers.release("kimi", "new-prompt-received", connection=2)
        assert settled(rival, task)["operation_id"] == reply["operation_id"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1


def test_received_terminal_precedes_cancel_and_allows_first_followup(lab):
    cut = ProjectionCut(lab)
    session = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "old"), chunk("kimi", session, "original"), {"gate": "old-terminal"},
        native_result("old", stopReason="end_turn"),
    ])
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "new", "next"), chunk("kimi", session, "new answer"),
        native_result("new", stopReason="end_turn"),
    ])
    mcp = lab.serve(env=cut.probe)
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    lab.peers.wait_gate("kimi", "old-terminal")
    live = eventually(lambda: mcp.call("status", task_id=task),
                      lambda head: head.get("answer_characters") == len("original"))
    release = cut.hold()
    lab.peers.release("kimi", "old-terminal")
    cut.held()
    assert db_read(lab, "SELECT terminal_kind FROM turn WHERE turn_id=?", (live["turn_id"],)) == [(None,)]
    try:
        cancel_call = mcp.begin_call("cancel", task_id=task)
        assert not lab.peers.received("kimi", method="session/cancel")
    finally:
        release.touch()
    cancel = mcp.receive_call(cancel_call)
    assert ref(cancel) == ref(live)
    refused(cancel, "task_not_active")
    assert settled(mcp, task)["operation_id"] == live["operation_id"]
    later = accepted(mcp.call("followup", task_id=task, instruction="next", request_key="next"), "kimi")
    assert settled(mcp, task)["operation_id"] == later["operation_id"]
    assert not lab.peers.received("kimi", method="session/cancel")
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert len(lab.peers.received("kimi", connection=2, method="session/prompt")) == 1


def test_received_unprojected_permission_update_blocks_old_allow(lab):
    cut = ProjectionCut(lab)
    session = native_session("kimi")
    scope = {"command": "printf original", "cwd": str(lab.workspace)}
    changed = {"command": "printf changed", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "original"), *permission(session, scope), {"gate": "before-update"},
        bash_input(session, changed), {"gate": "do-not-send"},
        selected(0, "reject"), chunk("kimi", session, "declined"), native_result("original", stopReason="end_turn"),
    ])
    mcp = lab.serve_legacy("--kimi-permission-mode", "default", env=cut.probe)
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    _, request = waiting(mcp, task, "permission")
    review = request["permission_review"]
    assert review["status"] == "ready" and review["scope"]["command"] == scope["command"]
    [original] = db_read(lab, "SELECT generation FROM interaction WHERE part='request' AND request_id=?", (request["request_id"],))
    lab.peers.wait_gate("kimi", "before-update")
    release = cut.hold()
    lab.peers.release("kimi", "before-update")
    cut.held()
    try:
        assert db_read(lab, "SELECT generation FROM interaction WHERE part='request' AND request_id=?",
                       (request["request_id"],)) == [original]
        late = mcp.begin_call("respond", **review["respond_args"], option_id="approve_once")
        lab.peers.wait_gate("kimi", "do-not-send")
        assert not [frame for frame in lab.peers.received("kimi") if "result" in frame]
    finally:
        release.touch()
    refused(mcp.receive_call(late), "permission_changed")
    latest = mcp.call("status", task_id=task)["pending_requests"][0]
    assert latest["permission_review"]["review_sha256"] != review["review_sha256"]
    response = mcp.call("respond", task_id=task, request_id=latest["request_id"], option_id="reject",
                        review_sha256=latest["review_sha256"], source_snapshot_sha256=latest["source_snapshot_sha256"])
    assert "code" not in response, response
    lab.peers.release("kimi", "do-not-send")
    assert settled(mcp, task)["operation_id"] == review["binding"]["operation_id"]
    [native] = [frame for frame in lab.peers.received("kimi") if "result" in frame]
    assert native == selected(0, "reject")["recv"]


def test_after_write_audit_error_preserves_action_and_original_call(lab):
    session = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "original"), {"gate": "after-write"},
        chunk("kimi", session, "completed"), native_result("original", stopReason="end_turn"),
    ])
    release = lab.directory / "restore-audit"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.state.modeb_audit import ModeBAuditLog
        publish = ModeBAuditLog._write_publication
        def fail(self, tx, call, publication):
            if call.tool == "dispatch" and not Path({str(release)!r}).exists():
                raise OSError("offline prompt audit publication failure")
            return publish(self, tx, call, publication)
        ModeBAuditLog._write_publication = fail
    """)
    mcp = lab.serve(env=env)
    reply = mcp.dispatch()
    lab.peers.wait_gate("kimi", "after-write")
    task = reply["task_id"]
    op = reply["operation_id"]
    failed = eventually(lambda: mcp.call("info", section="calls").get("latest_audit_failure"),
                        lambda failure: failure and failure.get("operation_id") == op)
    assert failed["pending"] and failed["audit_errors"]
    [(action, phase, invocation)] = db_read(lab, """
        SELECT a.action_id,a.phase,json_extract(a.intent,'$.invocation_id') FROM action a JOIN operation o ON o.id=a.op
        WHERE o.operation_id=? AND a.kind='prompt'
    """, (op,))
    assert invocation == failed["invocation_id"] and phase == "sent"
    assert action in field_values(details(mcp, task, "actions"), "action_id")
    release.touch()
    replay = mcp.dispatch()
    assert replay["replayed"] and replay["operation_id"] == op
    assert not replay["native_prompt_send_unknown"]
    calls = eventually(lambda: mcp.call("info", section="calls"),
                       lambda page: any(row["invocation_id"] == invocation for row in page["records"]))
    audited = [row for row in calls["records"] if row["invocation_id"] == failed["invocation_id"]]
    assert audited and calls["latest_audit_failure"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    lab.peers.release("kimi", "after-write")
    assert settled(mcp, task)["operation_id"] == op
