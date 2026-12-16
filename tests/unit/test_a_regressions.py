"""Independent-review regressions through isolated ACP peers and MCP stdio."""

from hashlib import sha256
import json
import sys
from pathlib import Path
from uuid import uuid4

import pytest

from chancery.native import encode
from chancery.state.generation import open_state as State
from conftest import Mcp, WireClosed
from contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, field_values, native_recv,
    native_result, native_session, pages, plan_acp_resume, prompt, refused, settled,
)
from fixtures.hosts.interaction_wire import callback, original_options, update
from peers.control import BINARIES, recording, startup_steps


def _start(lab, provider, *steps, serve=None):
    session = native_session(provider)
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + [
        prompt(session, "first"), *steps,
    ])
    mcp = serve() if serve else lab.serve()
    return mcp, accepted(mcp.dispatch(provider), provider)["task_id"]


def _followup(mcp, task):
    return mcp.call("followup", task_id=task, request_key="second", instruction="continue")


def _head(mcp, task):
    return mcp.call("status", task_id=task)


def _acp_received(lab, marker, condition):
    return f"""
from pathlib import Path
from chancery.tasks.modeb_controller import ModeBController

applied = ModeBController._acp_receive
def receive(self, seq, raw, frame):
    applied(self, seq, raw, frame)
    if {condition}:
        Path({str(lab.directory / marker)!r}).touch()
ModeBController._acp_receive = receive
"""


def _peer_exited(lab, provider, *, connection=1):
    return lab.peers.wait_for(provider, lambda event: event["event"] == "exit", connection=connection)


# 1. Explicitly wrong session IDs must not mutate either prompt or close state.
@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_wrong_session_prompt_result_cannot_finish_turn(lab, provider):
    session = native_session(provider)
    other = native_session(provider, "other")
    patch = _acp_received(lab, "wrong-result-processed", f"frame.get('result', {{}}).get('sessionId') == {other!r}")
    mcp, task = _start(lab, provider,
        chunk(provider, session, "first answer"),
        native_result("first", sessionId=other, stopReason="end_turn"), {"gate": "right-result"},
        native_result("first", stopReason="end_turn"), serve=lambda: _patched_serve(lab, patch),
    )
    plan_acp_resume(lab, provider, session, [
        prompt(session, "second"), chunk(provider, session, "second answer"),
        native_result("second", stopReason="end_turn"),
    ])
    lab.peers.wait_gate(provider, "right-result")
    eventually((lab.directory / "wrong-result-processed").exists, bool)
    head = _head(mcp, task)
    assert not head["prompt_terminal"]
    assert db_read(lab, "SELECT state FROM capacity") == [("held",)]
    denied = mcp.call("followup", task_id=task, request_key="premature", instruction="too soon")
    refused(denied, "task_not_ready")
    assert denied["this_call_may_have_sent"] is False
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert not db_read(lab, "SELECT 1 FROM operation WHERE request_key='premature'")

    lab.peers.release(provider, "right-result")
    first = settled(mcp, task)
    assert first["terminal_basis"]["native_state"] == "end_turn"
    followup = accepted(_followup(mcp, task), provider)
    assert settled(mcp, task)["operation_id"] == followup["operation_id"]


def test_wrong_session_dsh_close_result_cannot_close_session(lab):
    session = native_session("dsh")
    other = native_session("dsh", "other")
    mcp, task = _start(lab, "dsh", native_result("first", stopReason="end_turn"))
    plan_acp_resume(lab, "dsh", session, [
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        native_result("close", sessionId=other), {"gate": "right-close"}, native_result("close"),
    ])
    settled(mcp, task)
    _peer_exited(lab, "dsh")
    call = mcp.begin_call("close", task_id=task)
    lab.peers.wait_gate("dsh", "right-close", connection=2)
    [action] = [row for row in details(mcp, task, "actions") if row["kind"] == "close"]
    assert not _head(mcp, task)["native_session_closed"] and action["phase"] == "sent"
    assert "native_receipt" not in action

    lab.peers.release("dsh", "right-close", connection=2)
    reply = mcp.receive_call(call)
    assert reply["native_session_closed"] and reply["action_id"] == action["action_id"]
    [send] = lab.peers.received("dsh", connection=2, method="session/close")
    [correct] = [evt["message"] for evt in lab.peers.events("dsh", connection=2)
                 if evt["event"] == "send" and evt["message"].get("id") == send["id"]
                 and evt["message"].get("result") == {}]
    [verified] = [row for row in details(mcp, task, "actions") if row["kind"] == "close"]
    assert verified["native_receipt"]["source_sha256"] == sha256(encode(correct)).hexdigest()
    assert not lab.peers.received("dsh", method="session/close")


# 2. Losing an active writer's original lock cannot authorize a new owner.
@pytest.mark.parametrize("replacement", [False, True], ids=["missing", "replaced"])
def test_takeover_requires_original_lock_identity(lab, replacement):
    owner, task = _start(lab, "dsh", {"gate": "original-writer"})
    lab.peers.wait_gate("dsh", "original-writer")
    with State(lab.root) as state:
        lock = state.leases._path("task", task)
    before = db_read(lab, "SELECT owner_epoch FROM task WHERE task_id=?", (task,))
    first_inode = lock.stat().st_ino
    old_lock = lab.directory / "original-writer-inode"
    lock.rename(old_lock)
    if replacement:
        lock.write_bytes(old_lock.read_bytes())
        lock.chmod(0o600)
        assert lock.stat().st_ino != first_inode
    try:
        rival = lab.serve()
        assert _head(rival, task)["observation_end_basis"]["reason"] == "owner_lease_unavailable"
        denied = _followup(rival, task)
        assert denied["code"] == "operation_unsettled" and not denied["this_call_may_have_sent"]
        assert db_read(lab, "SELECT owner_epoch FROM task WHERE task_id=?", (task,)) == before
        assert not lab.peers.events("dsh", connection=2)
        assert lock.exists() is replacement
        assert rival.close() == 0
    finally:
        old_lock.replace(lock)
    assert owner.close() == 0


# 3. A later batch cannot hide a terminal already received before auto-answering.
def test_auto_permission_cannot_overtake_received_terminal(lab):
    session = native_session("dsh")
    witness = lab.directory / "projection-held"
    release = lab.directory / "resume-projection"
    received = lab.directory / "terminal-queued"
    patch = f"""
from pathlib import Path
from time import monotonic, sleep
from chancery.native.modeb import ACPConnection
from chancery.tasks.modeb_controller import ModeBController

project = ModeBController._acp_update
receive = ACPConnection._receive
def hold_prefix(self, projection, seq, raw, update):
    project(self, projection, seq, raw, update)
    if (update.get("content") or {{}}).get("text") == "prefix":
        Path({str(witness)!r}).touch()
        deadline = monotonic() + 6
        while not Path({str(release)!r}).exists():
            assert monotonic() < deadline
            sleep(.01)
def observe(self, raw, frame, *args):
    receive(self, raw, frame, *args)
    if ((frame or {{}}).get("result") or {{}}).get("stopReason") == "end_turn":
        Path({str(received)!r}).touch()
ModeBController._acp_update = hold_prefix
ACPConnection._receive = observe
"""
    updates = [chunk("dsh", session, "x") for _ in range(80)]
    permission = callback("permission", "session/request_permission", session,
                          toolCall={"toolCallId": "sample", "title": "Bash"}, options=original_options())
    mcp, task = _start(lab, "dsh",
        chunk("dsh", session, "prefix"), {"gate": "burst"},
        permission, *updates, native_result("first", stopReason="end_turn"), {"gate": "no-reply"},
        serve=lambda: _patched_serve(lab, patch, "--dsh-permission-policy", "reject"),
    )
    eventually(witness.exists, bool, timeout=3)
    try:
        lab.peers.release("dsh", "burst")
        lab.peers.wait_gate("dsh", "no-reply")
        eventually(received.exists, bool, timeout=3)
        assert not _head(mcp, task)["prompt_terminal"]
    finally:
        release.touch()

    settled(mcp, task)
    assert not [frame for frame in lab.peers.received("dsh") if frame.get("id") == "permission"]
    assert db_read(lab, "SELECT count(*) FROM action WHERE kind='reply'") == [(0,)]


# 4. A not-sent startup prompt has no native turn to cancel.
def test_startup_close_then_cancel_never_writes_unbound_cancel(lab):
    session = native_session("dsh")
    steps = startup_steps("dsh", lab.workspace, session_id=session)
    new = next(i for i, step in enumerate(steps) if step.get("recv", {}).get("method") == "session/new")
    steps[new + 1:new + 1] = [{"gate": "new-reply"}]
    lab.peers.plan("dsh", steps + [
        native_recv("session/close", {"sessionId": session}, capture_id="close"), native_result("close"),
    ])
    mcp = lab.serve()
    task = accepted(mcp.dispatch("dsh"), "dsh")["task_id"]
    lab.peers.wait_gate("dsh", "new-reply")
    close = mcp.call("close", task_id=task)
    assert close["session_close_requested"] and not close["native_session_closed"]
    cancel = mcp.call("cancel", task_id=task)
    if (cancel.get("delivery") or {}).get("write_status") == "written":
        lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                           and event["message"].get("method") == "session/cancel")
    assert not lab.peers.received("dsh", method="session/cancel"), cancel
    assert not lab.peers.received("dsh", method="session/prompt")
    lab.peers.release("dsh", "new-reply")
    head = eventually(lambda: _head(mcp, task), lambda head: head["native_session_closed"])
    assert head["acceptance"] == "prompt_not_sent" and head["turn_id"] is None
    assert not lab.peers.received("dsh", method="session/cancel")


# 5. An old typed response keeps its turn; ID-free updates cannot manufacture one.
def test_late_dsh_response_keeps_original_typed_rpc_binding(lab):
    session = native_session("dsh")
    marker = lab.directory / "late-rpc.json"
    patch = f"""
from pathlib import Path
import json
from chancery.tasks.modeb_controller import ModeBController

applied = ModeBController._acp_receive
def receive(self, seq, raw, frame):
    applied(self, seq, raw, frame)
    if (frame.get("result") or {{}}).get("fixturePrior") is True:
        target = Path({str(marker)!r})
        temporary = target.with_suffix(".tmp")
        temporary.write_text(json.dumps([frame["id"], self.connection, self.current.turn_id]))
        temporary.replace(target)
ModeBController._acp_receive = receive
"""
    mcp, task = _start(lab, "dsh", native_result("first", stopReason="end_turn"),
                       serve=lambda: _patched_serve(lab, patch))
    first = settled(mcp, task)
    _peer_exited(lab, "dsh")
    [first_prompt] = lab.peers.received("dsh", method="session/prompt")
    plan_acp_resume(lab, "dsh", session, [
        prompt(session, "second"),
        {"send": {"jsonrpc": "2.0", "id": first_prompt["id"],
                  "result": {"stopReason": "end_turn", "fixturePrior": True}}},
        chunk("dsh", session, "new answer", message="second"), {"gate": "second-result"},
        native_result("second", stopReason="end_turn"),
    ])
    second = accepted(_followup(mcp, task), "dsh")
    lab.peers.wait_gate("dsh", "second-result", connection=2)
    eventually(marker.exists, bool)
    rpc, connection, turn = json.loads(marker.read_text())
    [followup_prompt] = lab.peers.received("dsh", connection=2, method="session/prompt")
    assert rpc == first_prompt["id"] and followup_prompt["id"] != rpc
    first_turn, second_turn = details(mcp, task, "turns")
    assert first_turn["connection_id"] != connection == second_turn["connection_id"]
    assert first_turn["turn_id"] == first["turn_id"] and second_turn["turn_id"] == turn
    assert first_turn["prompt_rpc_id"] == rpc and second_turn["prompt_rpc_id"] == followup_prompt["id"]
    head = _head(mcp, task)
    assert head["operation_id"] == second["operation_id"] and not head["prompt_terminal"]
    lab.peers.release("dsh", "second-result", connection=2)
    assert settled(mcp, task)["operation_id"] == second["operation_id"]
    assert pages(mcp, "result", task_id=task)[1] == "new answer"


def test_kimi_untagged_usage_during_followup_keeps_ambiguous_evidence(lab):
    session = native_session("kimi")
    usage = next(
        frame["message"]["params"]["update"] for frame in recording("kimi-new")["frames"]
        if frame["message"].get("params", {}).get("update", {}).get("sessionUpdate") == "usage_update"
    )
    mcp, task = _start(lab, "kimi",
        chunk("kimi", session, "first answer"),
        update(session, usage["sessionUpdate"], used=usage["used"] - 1, size=usage["size"]),
        native_result("first", stopReason="end_turn"),
    )
    marker = update(session, usage["sessionUpdate"], used=usage["used"], size=usage["size"])
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "second"), marker, chunk("kimi", session, "ordinary untagged followup text"),
        native_result("second", stopReason="end_turn"),
    ])
    first = settled(mcp, task)

    def usage_rows(operation):
        return db_read(lab, """
            SELECT u.state,u.revision,u.parts,u.basis FROM usage_ledger u JOIN operation o ON u.op=o.id
            WHERE o.operation_id=? AND u.kind IN ('unit','scan') ORDER BY u.id
        """, (operation,))

    original = usage_rows(first["operation_id"])
    assert original and all(row[0] in ("pending", "unknown") for row in original)
    second = accepted(_followup(mcp, task), "kimi")
    current = settled(mcp, task)
    assert current["operation_id"] == second["operation_id"]
    assert all(row[0] in ("pending", "unknown") and json.loads(row[2]) == {} for row in usage_rows(current["operation_id"]))
    checked = usage_rows(first["operation_id"])
    assert [row[::2] for row in checked] == [row[::2] for row in original]
    assert all(json.loads(row[3])["evidence"]["reason"] in ("native_usage_pending", "no_native_source")
               for row in checked)
    [evidence] = [item for item in lab.peers.events("kimi", connection=2)
                  if item["event"] == "send" and item["message"] == marker["send"]]
    assert evidence["message"]["params"]["update"] == usage
    assert pages(mcp, "result", task_id=task, turn_id=first["turn_id"])[1] == "first answer"
    assert pages(mcp, "result", task_id=task, turn_id=current["turn_id"])[1] == "ordinary untagged followup text"


# 6. Reusing a callback ID with different fields suspends that ID alone.
@pytest.mark.parametrize("changed", ["params", "method"])
def test_conflicting_callback_id_is_not_a_duplicate(lab, changed):
    session = native_session("kimi")
    original = callback(0, "elicitation/create", session, message="First question")
    conflict = (callback(0, "elicitation/create", session, message="Different question") if changed == "params"
                else callback(0, "session/request_permission", session, message="First question"))
    same_as_prompt = {**callback(0, "elicitation/create", session, message="Same ID as outbound prompt"),
                      "reply_to": "first"}
    mcp, task = _start(lab, "kimi",
        original, original, callback("0", "elicitation/create", session, message="String identity"),
        same_as_prompt, {"gate": "before-conflict"}, conflict, {"gate": "keep-open"},
    )
    lab.peers.wait_gate("kimi", "before-conflict")
    requests = eventually(lambda: _head(mcp, task).get("pending_requests", []), lambda pending: len(pending) == 3)
    [native_prompt] = lab.peers.received("kimi", method="session/prompt")
    assert type(native_prompt["id"]) is int and native_prompt["id"] != 0
    assert {req["params"]["message"] for req in requests} == {
        "First question", "String identity", "Same ID as outbound prompt",
    }
    lab.peers.release("kimi", "before-conflict")
    lab.peers.wait_gate("kimi", "keep-open")
    pending = eventually(lambda: _head(mcp, task)["pending_requests"], lambda value: len(value) == 2)
    assert {req["params"]["message"] for req in pending} == {
        "String identity", "Same ID as outbound prompt",
    }, pending
    wire = lab.peers.events("kimi")
    assert sum(item["event"] == "send" and item["message"] == original["send"] for item in wire) == 2
    assert any(item["event"] == "send" and item["message"] == conflict["send"] for item in wire)
    assert db_read(lab, "SELECT rpc,state FROM interaction WHERE part='request' ORDER BY seq") == [
        ("0", "unobservable"), ('"0"', "pending"), (str(native_prompt["id"]), "pending"),
    ]
    assert not [frame for frame in lab.peers.received("kimi") if "method" not in frame]


# 7. A native refusal leaves the local close barrier in place.
def test_dsh_close_refusal_preserves_local_close_and_the_original_receipt(lab):
    session = native_session("dsh")
    error = {"code": -32603, "message": "close declined", "data": {"session_still_usable": True}}
    mcp, task = _start(lab, "dsh",
        native_recv("session/close", {"sessionId": session}, capture_id="refused-close"),
        {"send": {"error": error}, "reply_to": "refused-close"},
        {"gate": "end-first"}, native_result("first", stopReason="end_turn"),
    )
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                       and event["message"].get("method") == "session/prompt")
    first_close = mcp.call("close", task_id=task)
    assert first_close["write_status"] == "written", first_close
    eventually(lambda: details(mcp, task, "actions"),
               lambda actions: error in field_values(actions, "raw_error"))
    lab.peers.release("dsh", "end-first")
    settled(mcp, task)
    assert _followup(mcp, task)["reason"] == "task_closed"
    retry = mcp.call("close", task_id=task)
    assert retry["task_closed"] and retry["native_close"] == "unconfirmed"
    assert retry["operation_id"] == first_close["operation_id"] and retry["replayed"]
    assert retry["action_id"] == first_close["action_id"]
    assert len(lab.peers.received("dsh", method="session/close")) == 1
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1
    [native_error] = [item["message"] for item in lab.peers.events("dsh")
                      if item["event"] == "send" and item["message"].get("error") == error]
    [close] = [row for row in details(mcp, task, "actions") if row["kind"] == "close"]
    assert close["native_receipt"]["source_sha256"] == sha256(encode(native_error)).hexdigest()
    assert close["native_receipt"]["native_id"] == native_error["id"]


def _patched_serve(lab, patch, *arguments, ready=True, env=None, client_name="boundary-regression"):
    """Run the same serve command with a test-local clock or crash boundary."""
    lab.approve_legacy_permissions(*arguments)
    stderr = lab.directory / "patched-serve.stderr"
    with stderr.open("wb") as err:
        process = lab.start(
            sys.executable, "-B", "-c", patch + "\nfrom chancery.cli import main\nraise SystemExit(main())",
            "serve", "--state-dir", lab.root,
            "--kimi-binary", BINARIES["kimi"], "--dsh-binary", BINARIES["dsh"],
            "--dsh-home", lab.env["DSH_HOME"], *arguments, stderr=err, env=env,
        )
    mcp = Mcp(process, stderr, lab.workspace)
    if ready:
        mcp.start({"name": client_name, "version": "0.0.0"}, "2024-11-05")
    return mcp


def _import_fault(marker, *modules):
    return f"""
from pathlib import Path
from chancery.api.source import SourceIdentity

marker = Path({str(marker)!r})
find_spec = SourceIdentity.find_spec

def fail_import(self, fullname, path=None, target=None):
    if fullname in {modules!r} and marker.exists():
        marker.with_suffix(".observed").write_text(fullname)
        raise ModuleNotFoundError(f"Injected import failure for {{fullname}}", name=fullname)
    return find_spec(self, fullname, path, target)

SourceIdentity.find_spec = fail_import
"""


@pytest.mark.parametrize(("module", "flag"), [
    ("chancery.tasks.modeb_controller", None),
    ("chancery.native", None),
    ("chancery.state.artifact", None),
    ("chancery.hosts.claude", "--claude-hook-wake"),
    ("chancery.hosts.codex_wait", "--codex-desktop-notify"),
], ids=["controller", "native", "artifact", "claude", "codex"])
def test_service_import_failure_precedes_initialize(lab, module, flag):
    marker = lab.directory / "fail-import"
    marker.touch()
    flags = (flag,) if flag else ()
    mcp = _patched_serve(lab, _import_fault(marker, module), *flags,
                         "--codex-queue-binary", lab.directory / "offline-codex", ready=False)
    with pytest.raises((WireClosed, BrokenPipeError)):
        mcp.start({"name": "boundary-regression", "version": "0.0.0"}, "2024-11-05")
    assert mcp.process.wait(timeout=4) != 0
    assert marker.with_suffix(".observed").read_text() == module and mcp.error_output()
    if (lab.root / "store" / "state.sqlite3").exists():
        assert db_read(lab, "SELECT task_id FROM task") == []
        assert db_read(lab, "SELECT invocation_id FROM call_audit") == []


def test_initialized_controller_admits_and_replays_with_import_fault_armed(lab):
    marker = lab.directory / "fail-import"

    def serve():
        mcp = _patched_serve(lab, _import_fault(marker, "chancery.tasks.modeb_controller"))
        marker.touch()
        return mcp

    mcp, task = _start(lab, "kimi", native_result("first", stopReason="end_turn"), serve=serve)
    head = settled(mcp, task)
    replay = mcp.dispatch()
    assert replay.get("replayed") is True and replay["operation_id"] == head["operation_id"], replay
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1


@pytest.mark.parametrize("host", ["claude", "codex"])
def test_initialized_host_read_and_dispatch_survive_import_fault(lab, host):
    marker = lab.directory / "fail-import"
    flags = ("--claude-hook-wake",) if host == "claude" else ()

    def serve():
        module = "codex_wait" if host == "codex" else host
        mcp = _patched_serve(lab, _import_fault(marker, f"chancery.hosts.{module}"), *flags, ready=False)
        name = "codex-mcp-client" if host == "codex" else "boundary-regression"
        mcp.start({"name": name, "version": "0.0.0"}, "2024-11-05")
        marker.touch()
        return mcp

    mcp, task = _start(lab, "kimi", native_result("first", stopReason="end_turn"), serve=serve)
    head = settled(mcp, task)
    assert head["task_id"] == task and head["prompt_terminal"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1


def test_initialized_native_replay_and_domain_rejections_survive_import_fault(lab):
    original, task = _start(lab, "kimi", native_result("first", stopReason="end_turn"))
    original_head = settled(original, task)
    assert original.close() == 0

    marker = lab.directory / "fail-import"
    mcp = _patched_serve(lab, _import_fault(marker, "chancery.native", "chancery.tasks.modeb_controller",
                                          "chancery.state.artifact"))
    marker.touch()
    replay = mcp.dispatch()
    assert replay.get("replayed") is True and replay["operation_id"] == original_head["operation_id"], replay
    invalid = mcp.dispatch(key="new", workspace=str(lab.workspace / "absent"))
    assert (invalid["code"], invalid["this_call_may_have_sent"]) == ("invalid_params", False)
    for tool, fields, code in [
        ("close", {"task_id": "unknown-task"}, "task_not_found"),
        ("artifact", {"task_id": "unknown-task", "relative_path": "answer.txt"}, "task_not_found"),
    ]:
        error = mcp.call(tool, **fields)
        assert (error["code"], error["this_call_may_have_sent"]) == (code, False)
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert not lab.peers.events("kimi", connection=2)

    marker.unlink()
    closed = mcp.call("close", task_id=task)
    assert closed["task_closed"] and closed["operation_id"] == original_head["operation_id"]
    assert _head(mcp, task)["task_closed"] and not closed["native_session_closed"]
    repeated = mcp.call("close", task_id=task)
    assert repeated["task_closed"] and repeated["replayed"] and repeated["action_id"] == closed["action_id"]
    assert repeated["native_close"] == "unconfirmed" and repeated["write_status"] == "not_written"
    refused = _followup(mcp, task)
    assert (refused["accepted"], refused["reason"]) == (False, "task_closed")
    assert not lab.peers.received("kimi", method="session/close")
    assert not lab.peers.events("kimi", connection=2)
    assert mcp.close() == 0


# 8. A written close with no native response ends bounded local observation.
def test_dsh_written_close_records_timeout_without_retry(lab):
    session = native_session("dsh")
    advance = lab.directory / "advance-close-clock"
    patch = f"""
from pathlib import Path
from chancery.native import modeb
gate = Path({str(advance)!r})
native_now = modeb.monotonic
modeb.monotonic = lambda: native_now() + (31 if gate.exists() else 0)
"""
    mcp, task = _start(lab, "dsh", native_result("first", stopReason="end_turn"),
                       serve=lambda: _patched_serve(lab, patch))
    plan_acp_resume(lab, "dsh", session, [
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        {"mark": "no-close-result"},
    ])
    settled(mcp, task)
    _peer_exited(lab, "dsh")
    call = mcp.begin_call("close", task_id=task)
    lab.peers.wait_for("dsh", lambda item: item.get("name") == "no-close-result", connection=2)
    [armed] = [row for row in details(mcp, task, "actions") if row["kind"] == "close"]
    assert armed["phase"] == "sent" and "native_receipt" not in armed
    before = _head(mcp, task)
    assert before["task_closed"] and not before["native_session_closed"]
    advance.touch()

    first = mcp.receive_call(call)
    repeat = mcp.call("close", task_id=task)
    assert first["action_id"] == repeat["action_id"] == armed["action_id"]
    assert repeat["replayed"] and repeat["delivery"] == first["delivery"] == {"state": "sent", "attempt_no": 1}
    assert first["write_status"] == repeat["write_status"] == "written"
    assert repeat["native_close"] == "unconfirmed" and not repeat["native_session_closed"]
    assert not lab.peers.received("dsh", method="session/close")
    [written] = lab.peers.received("dsh", connection=2, method="session/close")
    [closed] = [row for row in details(mcp, task, "actions") if row["kind"] == "close"]
    assert closed["native_receipt"] == {"basis": "native_rpc_timeout", "native_id": written["id"]}
    _peer_exited(lab, "dsh", connection=2)
    assert not lab.peers.events("dsh", connection=3)


# 9. Repeated owner loss retains the last verified turn and uncertainty of the next one.
def test_recovery_preserves_original_observation_across_second_crash(lab):
    session = native_session("kimi")
    mcp, task = _start(lab, "kimi", chunk("kimi", session, "committed answer"),
                       native_result("first", stopReason="end_turn"))
    earlier = settled(mcp, task)
    _peer_exited(lab, "kimi")
    plan_acp_resume(lab, "kimi", session, [prompt(session, "second"), {"gate": "original-followup"}])
    follow = accepted(_followup(mcp, task), "kimi")
    lab.peers.wait_gate("kimi", "original-followup", connection=2)
    active = eventually(lambda: _head(mcp, task),
                        lambda head: head["operation_id"] == follow["operation_id"] and head["write_status"] == "written")
    mcp.kill()
    observed = lab.serve()
    first_read = _head(observed, task)
    assert first_read["state"] == "unknown" and not first_read["prompt_terminal"]
    assert first_read["observation_end_basis"]["reason"] == "owner_lease_unavailable"
    observed.kill()
    reader = lab.serve()
    last = _head(reader, task)
    assert (last["operation_id"], last["turn_id"]) == (active["operation_id"], active["turn_id"])
    assert last["state"] == "unknown" and not last["prompt_terminal"]
    assert last["observation_end_basis"] == first_read["observation_end_basis"]
    assert pages(reader, "result", task_id=task, turn_id=earlier["turn_id"])[1] == "committed answer"
    assert not lab.peers.events("kimi", connection=3)


# 10. Frame overflow is distinguishable from a valid payload or an ordinary torn line.
@pytest.mark.parametrize("terminated", [True, False], ids=["line", "torn-line"])
def test_native_transport_bounds_oversized_line(lab, monkeypatch, terminated):
    from hashlib import sha256
    from io import BytesIO

    from chancery.native import Transport

    limit = 1024
    overruns = []
    delivered = []
    supported = hasattr(Transport, "FRAME_LIMIT")
    monkeypatch.setattr(Transport, "FRAME_LIMIT", limit, raising=False)
    kwargs = {"on_overflow": overruns.append} if supported else {}
    transport = Transport([], str(lab.workspace), lab.env, lambda raw, msg: delivered.append((raw, msg)), **kwargs)
    line = b'{"value":"' + b"x" * (4 * limit) + b'"}' + (b"\n" if terminated else b"")
    blocks = [line[pos:pos + 257] for pos in range(0, len(line), 257)]
    normal = b'{"id":"in-limit"}\n'
    if terminated:
        blocks.append(normal)
    monkeypatch.setattr(transport, "_chunks", lambda stream, wake, read=None: ((block, None) for block in [*blocks, None]))

    transport._read_stdout(BytesIO(), None)
    assert all(raw is None or len(raw) <= limit for raw, _ in delivered), [
        (len(raw), msg is not None) for raw, msg in delivered if raw is not None
    ]
    [evidence] = overruns
    assert evidence["bytes_received"] == len(line)
    assert evidence["limit_bytes"] == limit
    assert evidence["sha256"] == sha256(line).hexdigest() and evidence["complete"] is terminated
    assert line.startswith(bytes.fromhex(evidence["prefix_hex"]))
    water = transport.stdout_snapshot()
    assert 0 < water["peak_bytes"] <= water["limit_bytes"] == limit
    assert water["bytes"] == 0 and water["overflowed"] == 1
    if terminated:
        assert (normal, {"id": "in-limit"}) in delivered


def test_native_projection_backpressure_bounds_a_stalled_task(lab):
    session = native_session("dsh")
    other = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=other) + [
        prompt(other, "independent"), native_recv("session/cancel", {"sessionId": other}),
        native_result("independent", stopReason="cancelled"),
    ])
    witness = lab.directory / "native-projection-held"
    release = lab.directory / "native-release-projection"
    full = lab.directory / "native-capacity"
    record_limit = 16
    updates = 96
    patch = f"""
from pathlib import Path
from time import monotonic, sleep
import json
from chancery.native import modeb
from chancery.tasks.modeb_controller import ModeBController

modeb.RECEIVE_ITEMS = {record_limit}
put = modeb.ACPConnection._put
apply = ModeBController._acp_update
def observe(self, *args):
    if self.adapter.provider == "dsh" and self.items >= modeb.RECEIVE_ITEMS:
        path = Path({str(full)!r})
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps([self.items, self.bytes, modeb.RECEIVE_BYTES]))
        temp.replace(path)
    return put(self, *args)
def hold_prefix(self, projection, seq, raw, update):
    apply(self, projection, seq, raw, update)
    if self.provider == "dsh" and (update.get("content") or {{}}).get("text") == "prefix":
        Path({str(witness)!r}).touch()
        deadline = monotonic() + 6
        while not Path({str(release)!r}).exists():
            assert monotonic() < deadline
            sleep(.01)
modeb.ACPConnection._put = observe
ModeBController._acp_update = hold_prefix
"""
    mcp, task = _start(lab, "dsh",
        {"gate": "first-update"}, chunk("dsh", session, "prefix"), {"gate": "apply-pressure"},
        *[chunk("dsh", session, "x") for _ in range(updates)],
        native_result("first", stopReason="end_turn"), {"mark": "done"},
        serve=lambda: _patched_serve(lab, patch),
    )
    lab.peers.wait_gate("dsh", "first-update")
    independent = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
    lab.peers.wait_for("kimi", lambda ev: ev["event"] == "recv" and ev["message"].get("method") == "session/prompt")
    lab.peers.release("dsh", "first-update")
    eventually(witness.exists, bool, timeout=3)
    try:
        lab.peers.release("dsh", "apply-pressure")
        eventually(full.exists, bool, timeout=3)
        count, queued, limit = json.loads(full.read_text())
        assert count == record_limit and 0 < queued <= limit
        assert not _head(mcp, task)["prompt_terminal"]
        assert mcp.call("cancel", task_id=independent, timeout=2)["cancel_requested"]
        lab.peers.wait_for("kimi", lambda event: event["event"] == "recv"
                           and event["message"].get("method") == "session/cancel", timeout=2)
    finally:
        release.touch()
    settled(mcp, task)
    assert settled(mcp, independent, stop="cancelled")["native_stop_confirmed"]
    assert pages(mcp, "result", task_id=task)[1] == "prefix" + "x" * updates


def test_mcp_stalled_output_bounds_pages_and_allows_cross_task_cancel(lab):
    page_limit = 1
    load = 52
    state_file = lab.directory / "mcp-capacity.json"
    patch = f"""
import json
from pathlib import Path
from threading import Thread
from time import sleep
from chancery.api import stdio

state_file = Path({str(state_file)!r})
if hasattr(stdio, "OUTPUT_LIMITS"):
    stdio.OUTPUT_LIMITS["page"] = ({page_limit}, 16 * 1024 * 1024)
    stdio.LANE_LIMITS = (10, 32 * 1024 * 1024)

run = stdio.Server.run

def watched_run(self, *args, **kwargs):
    def observe():
        while not self._stop.is_set():
            if hasattr(self, "snapshot"):
                state = self.snapshot()
            else:
                state = {{"output": {{"page": {{"count": self._output_queue.qsize()}}}}}}
            temporary = state_file.with_suffix(".tmp")
            temporary.write_text(json.dumps(state))
            temporary.replace(state_file)
            sleep(0.01)

    Thread(target=observe, daemon=True).start()
    return run(self, *args, **kwargs)

stdio.Server.run = watched_run
"""
    kimi_session = native_session("kimi")
    dsh_session = native_session("dsh")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=kimi_session) + [
        prompt(kimi_session, "page-source"), {"gate": "keep-kimi-open"},
        native_result("page-source", stopReason="end_turn"),
    ])
    lab.peers.plan("dsh", startup_steps("dsh", lab.workspace, session_id=dsh_session) + [
        prompt(dsh_session, "to-cancel"), native_recv("session/cancel", {"sessionId": dsh_session}),
        native_result("to-cancel", stopReason="cancelled"),
    ])
    mcp = _patched_serve(lab, patch)
    kimi_task = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
    dsh_task = accepted(mcp.dispatch("dsh"), "dsh")["task_id"]
    lab.peers.wait_gate("kimi", "keep-kimi-open")
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                       and event["message"].get("method") == "session/prompt")
    data = lab.workspace / "capacity.txt"
    data.write_text("🙂" * 16_000, encoding="utf-8")
    waiter = mcp.begin_call("wait", task_id=kimi_task, seconds=25)
    pages_sent = [mcp.begin_call("artifact", task_id=kimi_task, relative_path=data.name, limit=16_000)
                  for _ in range(load)]
    cancel = mcp.begin_call("cancel", task_id=dsh_task)
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                       and event["message"].get("method") == "session/cancel", timeout=2)

    def snapshot():
        return json.loads(state_file.read_text()) if state_file.exists() else {}

    def pressure(state):
        page = state.get("output", {}).get("page", {})
        return page.get("waiting_count", 0) > 0 or page.get("count", 0) > page_limit

    state = eventually(snapshot, pressure)
    page = state["output"]["page"]
    assert page["count"] <= page_limit, page
    assert 0 < page["count"] <= page["peak_count"] <= page["limit_count"] == page_limit
    assert 0 < page["bytes"] <= page["peak_bytes"] <= page["limit_bytes"]
    assert 0 < page["waiting_count"] <= 8
    assert state["lanes"]["wait"]["count"] == 1
    for queue in (state["input"], *state["lanes"].values()):
        assert queue["peak_count"] <= queue["limit_count"]
        assert queue["peak_bytes"] <= queue["limit_bytes"]

    assert mcp.receive_call(cancel)["cancel_requested"]
    replies = [mcp.receive_call(call) for call in pages_sent]
    assert any(reply.get("code") == "server_busy" for reply in replies), state
    for reply in replies:
        if reply.get("code") == "server_busy":
            assert reply["this_call_may_have_sent"] is False
        else:
            assert len(reply["text"]) == 16_000
    assert settled(mcp, dsh_task, stop="cancelled")["native_stop_confirmed"]
    lab.peers.release("kimi", "keep-kimi-open")
    assert mcp.receive_call(waiter)["prompt_terminal"]



# Phase 3, finding 14: Verify rejects malformed cut metadata before a restore.
@pytest.mark.parametrize("cut_change", [
    {},
    {"task_seq": True},
    {"task_seq": -1},
    {"published_call_seq": "0"},
    {"created_at": None},
])
def test_verify_rejects_missing_or_invalid_backup_cut(lab, cut_change):
    import io
    import tarfile

    from contract.test_maintenance import new_backup, state

    assert lab.serve().close() == 0
    _, archive = new_backup(lab, "backup", lab.directory / "backups")
    invalid = lab.directory / "invalid-cut.tar.gz"
    with tarfile.open(archive, "r:gz") as source, tarfile.open(invalid, "w:gz") as target:
        for member in source:
            raw = source.extractfile(member).read()
            if member.name == "manifest.json":
                data = json.loads(raw)
                data["cut"] = (data["cut"] | cut_change) if cut_change else {}
                raw = json.dumps(data).encode()
                member.size = len(raw)
            target.addfile(member, io.BytesIO(raw))
    invalid.chmod(0o600)

    result = state(lab, "verify", "--backup", invalid)

    assert result.returncode != 0, result.stdout
    assert "cut" in result.stderr.lower(), result.stderr


# Phase 3, finding 15: A cold restore budgets the source WAL and each new lock.
def test_cold_restore_checks_source_wal_and_lock_space_before_install(lab):
    import os
    import tarfile

    from contract.test_maintenance import facts, new_backup, seed, success

    service, receipt = seed(lab)
    before = facts(service, receipt)
    assert service.close() == 0
    _, archive = new_backup(lab, "backup", lab.directory / "backups")
    with tarfile.open(archive, "r:gz") as snapshot:
        manifest = json.load(snapshot.extractfile("manifest.json"))
        database_size = snapshot.getmember("store/state.sqlite3").size
    archived = sum(row["bytes"] for row in manifest["orchestration_required"])
    assert manifest["cut"]["task_max"] == 1
    # A WAL frame adds 24 bytes to each SQLite page (512 bytes at minimum).
    wal = 32 + database_size + ((database_size + 511) // 512) * 24
    volume = os.statvfs(lab.directory)
    lock = volume.f_frsize or volume.f_bsize
    peak = archived + wal + lock + max(1024 * 1024, (archived + 9) // 10)
    faults = lab.directory / "limited-space"
    faults.mkdir()
    (faults / "sitecustomize.py").write_text(
        "import os, shutil\n"
        "real_disk_usage = shutil.disk_usage\n"
        "def disk_usage(path):\n"
        "    available = int(os.environ['CHANCERY_TEST_FREE'])\n"
        "    usage = real_disk_usage(path)\n"
        "    return type(usage)(usage.total, usage.used, available)\n"
        "shutil.disk_usage = disk_usage\n",
        encoding="utf-8",
    )
    target = lab.directory / "cold-root"
    args = ("state", "restore", "--state-dir", target, "--backup", archive)
    env = {"PYTHONPATH": str(faults), "CHANCERY_TEST_FREE": str(peak - 1)}

    refused = lab.cli(*args, env=env)

    assert refused.returncode != 0, refused.stdout
    assert "Insufficient disk space" in refused.stderr
    assert f"need {peak}, available {peak - 1}" in refused.stderr
    assert not (target / "store").exists()
    assert not list(target.glob(".maintenance-*"))
    assert not (target / "maintenance.json").exists()
    assert not (target / "locks" / "registry.lock").exists()

    env["CHANCERY_TEST_FREE"] = str(peak)
    assert success(lab.cli(*args, env=env))["status"] == "restored"
    reader = lab.serve(root=target)
    assert facts(reader, receipt) == before
    assert reader.close() == 0



# Phase 3 host review.
def test_codex_tick_prunes_stale_waits_in_bounded_writes(tmp_path):
    from chancery.hosts.modeb_codex import _deliver
    from chancery.state.modeb_audit import READ_BATCH, pending_waits, wait_facts, wait_lease_key

    context, thread, other_thread = "fixture", str(uuid4()), str(uuid4())
    with State(tmp_path / "state") as state:
        with state.leases.try_acquire("host", wait_lease_key("live")) as live:
            with state.leases.try_acquire("host", wait_lease_key("dead")) as dead:
                with state.write() as tx:
                    for index in range(READ_BATCH + 1):
                        tx.put_meta("host", f"wait/stale-{index}",
                                    wait_facts(state, "dead", thread, context, [f"stale-{index}"], dead))
                    tx.put_meta("host", "wait/other-thread",
                                wait_facts(state, "dead", other_thread, context, ["other"], dead))
                    tx.put_meta("host", "wait/verified-live", wait_facts(state, "live", thread, context, ["live"], live))
            with state.read() as db:
                assert db.execute("PRAGMA query_only").fetchone()[0] == 1
                waiting, stale = pending_waits(state, db, thread, context)
                assert waiting == {"live"} and len(stale) == READ_BATCH + 1
            assert _deliver(state, thread, context)
            with state.read() as db:
                waiting, stale = pending_waits(state, db, thread, context)
                assert waiting == {"live"} and len(stale) == 1
            assert _deliver(state, thread, context)
            with state.read() as db:
                assert pending_waits(state, db, thread, context) == ({"live"}, [])
                assert db.execute("SELECT k FROM state_meta WHERE ns='host' AND k LIKE 'wait/%' ORDER BY k").fetchall() != []
                assert pending_waits(state, db, other_thread, context) == (set(), ["wait/other-thread"])


def _host_delivery(lab, task, event, *fields):
    assert set(fields) <= {"claim", "consumption", "state"}
    return db_read(lab, f"""
        SELECT {", ".join(f"d.{name}" for name in fields)}
        FROM delivery d JOIN subscription s ON s.id=d.sub
        JOIN operation o ON o.id=d.op WHERE s.host='codex' AND o.operation_id=? AND d.event_key=?
    """, (task["operation_id"], event))


def _host_wait_marks(lab):
    return db_read(lab, "SELECT k FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'")


@pytest.mark.parametrize(("seconds", "disconnect"), [(0, False), (3, False), (0, True)])
def test_phase3_codex_wait_holds_other_mcp_until_stdout(lab, seconds, disconnect):
    from contract.test_hosts import CODEX_THREAD, _Queue, _dispatch, _notification
    from fixtures.hosts.interaction_wire import prefix, terminal_steps

    queue = _Queue(lab, "direct")
    start, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*start, {"gate": "finish-during-wait"}, *terminal_steps(session, "done")])
    owner = queue.serve()
    task = _dispatch(owner, lab, key="cross-connection-wait")
    lab.peers.wait_gate("kimi", "finish-during-wait")
    admitted = lab.directory / "wait-admitted"
    paused = lab.directory / "wait-before-stdout"
    release = lab.directory / "wait-stdout-release"
    patch = f"""
from chancery.api.stdio import Server
from chancery.hosts.broker import HostBroker
from pathlib import Path
from time import monotonic, sleep

original_enqueue = Server._enqueue
original_begin = HostBroker.begin
def watch_begin(self, call, args):
    original_begin(self, call, args)
    if call.tool == "wait":
        Path({str(admitted)!r}).touch()

def pause_wait(self, payload, call=None, **kwargs):
    if call is not None and call.tool == "wait":
        Path({str(paused)!r}).touch()
        expires = monotonic() + 6
        while not Path({str(release)!r}).exists() and monotonic() < expires:
            sleep(.01)
    return original_enqueue(self, payload, call, **kwargs)
Server._enqueue = pause_wait
HostBroker.begin = watch_begin
"""
    waiter = _patched_serve(lab, patch, "--codex-desktop-notify", "--codex-queue-binary", str(queue.binary),
                            ready=False, env=queue.env)
    waiter.start({"name": "codex-mcp-client", "version": "0.0.0"}, "2024-11-05")
    request = waiter.begin_call("wait", task_id=task["task_id"], seconds=seconds, meta={"threadId": CODEX_THREAD})
    try:
        if seconds:
            eventually(admitted.exists, bool)
        else:
            eventually(paused.exists, bool)
        lab.peers.release("kimi", "finish-during-wait")
        eventually(paused.exists, bool)
        [(claim,)] = eventually(lambda: _host_delivery(lab, task, "completed", "claim"), bool)
        assert claim is None and queue.events("enqueue") == []
        if disconnect:
            waiter.kill()
    finally:
        release.touch()
    if not disconnect:
        head = waiter.receive_call(request)
        assert head["prompt_terminal"] is bool(seconds), head
        if seconds:
            [(proof,)] = eventually(lambda: _host_delivery(lab, task, "completed", "consumption"),
                                    lambda rows: rows and rows[0][0])
            assert json.loads(proof)["frame_bytes"] == waiter.wire_size(request)
            assert eventually(lambda: not _host_wait_marks(lab), bool)
            owner.close()
            assert queue.events("enqueue") == []
            return
    reminder = queue.enqueued()
    if disconnect:
        assert _host_delivery(lab, task, "completed", "consumption") == [(None,)]
    [pending] = _notification(owner, reminder)["pending"]
    assert pending["operation_id"] == task["operation_id"] and pending["prompt_terminal"] is True
    assert eventually(lambda: not _host_wait_marks(lab), bool)


def test_claude_hook_falls_back_when_permission_snapshot_lags_a_native_update(lab):
    from contract.test_hosts import _claude_dispatch
    from fixtures.hosts.interaction_wire import assert_original_read, bash_input, permission, prefix, waiting

    start, session = prefix(lab, "kimi")
    old = {"command": "printf old", "cwd": str(lab.workspace)}
    changed = bash_input(session, dict(old, command="printf different"))
    lab.peers.plan("kimi", [*start, *permission(session, old), {"gate": "send-conflicting-update"},
                            changed, {"gate": "stay-open"}])
    pause = lab.directory / "review-write-blocked"
    patch = f"""
from pathlib import Path
from chancery.state import modeb_store

save = modeb_store._retain_snapshot
def refuse_new_review(store, request, source, raw):
    if Path({str(pause)!r}).exists():
        raise PermissionError("Injected review storage outage")
    return save(store, request, source, raw)
modeb_store._retain_snapshot = refuse_new_review
"""
    owner = _patched_serve(lab, patch, "--claude-hook-wake", "--kimi-permission-mode", "default", ready=False)
    owner.start({"name": "claude-code", "version": "0.0.0"}, "2024-11-05")
    claude_session = _claude_pre_dispatch(lab)
    task, payload = _claude_dispatch(lab, owner)
    payload["session_id"] = claude_session
    _, before = waiting(owner, task["task_id"], "permission")
    assert before["permission_review"]["status"] == "ready"
    pause.touch()
    try:
        lab.peers.release("kimi", "send-conflicting-update")
        predicate = lambda rows: rows == [(3,)]
        eventually(lambda: db_read(lab, "SELECT count(*) FROM interaction WHERE part='update'"), predicate)
        event = _claude_permission_event(lab, payload)
        assert event["ref"]["request_id"] == before["request_id"], event
        assert "permission" not in event
        assert_original_read(event, event["ref"])
    finally:
        pause.unlink()
    [after] = eventually(lambda: _head(owner, task["task_id"])["pending_requests"],
                         lambda rows: rows and rows[0]["review_sha256"] != before["review_sha256"])
    assert after["request_id"] == before["request_id"] and after["permission_review"]["status"] == "review_required"


def test_claude_hook_falls_back_when_projected_snapshot_is_unavailable(lab):
    from contract.test_hosts import _claude_dispatch, _known_event
    from fixtures.hosts.interaction_wire import assert_original_read, permission, prefix, waiting

    startup, session = prefix(lab, "kimi")
    args = {"command": "printf '蓝色🙂'", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", [*startup, *permission(session, args), {"gate": "stay-pending"}])
    mcp = lab.serve_legacy("--claude-hook-wake", "--kimi-permission-mode", "default", client_name="claude-code")
    claude_session = _claude_pre_dispatch(lab)
    dispatch, payload = _claude_dispatch(lab, mcp)
    payload["session_id"] = claude_session
    head, pending = waiting(mcp, dispatch["task_id"], "permission")
    assert pending["permission_review"]["status"] == "ready"
    proof = mcp.call("result", task_id=dispatch["task_id"], request_id=pending["request_id"])
    path = Path(proof["snapshot_ref"]["snapshot_file"])
    assert path.is_relative_to(lab.root / "store")
    held = path.rename(lab.directory / "held-original-snapshot")
    try:
        event = _claude_permission_event(lab, payload)
    finally:
        held.rename(path)
    _known_event(event, head, kind="needs_interaction", request=pending)
    assert "permission" not in event
    assert_original_read(event, head)


def _claude_pre_dispatch(lab):
    from contract.test_hosts import CLAUDE_TOOL

    session = str(uuid4())
    result = lab.cli("hook", "identity", "--state-dir", lab.root, "--service", "agent_chancery", input={
        "hook_event_name": "PreToolUse", "session_id": session, "tool_use_id": CLAUDE_TOOL,
        "tool_name": "mcp__agent_chancery__dispatch",
    })
    assert result.returncode == 0, result.stderr
    return session


def _claude_permission_event(lab, payload):
    result = lab.cli("hook", "watch", "--state-dir", lab.root, "--service", "agent_chancery", input=payload, timeout=10)
    assert result.returncode == 2 and not result.stdout, result
    return json.loads(result.stderr)


@pytest.mark.parametrize("extra_bytes", [0, 1], ids=["at-ceiling", "one-byte-over"])
def test_phase3_claude_frame_respects_default_utf8_ceiling(extra_bytes):
    from chancery.hosts import claude

    basis = {"kind": "local_end", "reason": ""}
    item = {"task_id": "t", "operation_id": "o", "turn_id": "u", "event": "observation_ended",
            "observation_end_basis": basis}
    baseline, _ = claude._frame(item)
    padding = claude.CLAUDE_CEILING_BYTES + extra_bytes - len(baseline)
    basis["reason"] = "🙂" * (padding // 4) + "x" * (padding % 4)
    frame, fallback = claude._frame(item)
    event = json.loads(frame)
    assert frame.endswith(b"\n")
    assert event["ref"] == {"task_id": "t", "operation_id": "o", "turn_id": "u"}
    if extra_bytes == 0:
        assert len(frame) == claude.CLAUDE_CEILING_BYTES and event["observation_end_basis"] == basis
    else:
        assert "observation_end_basis" not in event and "wait" in event["hint"]
    assert fallback == ("frame_too_large" if extra_bytes == 1 else None)


def test_codex_missing_stop_reason_does_not_consume_task_list_item(lab):
    from contract.test_hosts import CODEX_THREAD, _Queue, _dispatch, _terminal
    from fixtures.hosts.interaction_wire import prefix, terminal_steps

    queue = _Queue(lab, "direct")
    start, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*start, *terminal_steps(session, "complete")])
    patch = """
from chancery.tasks.modeb import ModeBTaskService as TaskService

call = TaskService.call

def omit_stop_reason(self, tool, args, audit):
    body = call(self, tool, args, audit)
    if tool == "tasks":
        body["tasks"][0].pop("stop_reason", None)
    return body

TaskService.call = omit_stop_reason
"""
    mcp = _patched_serve(lab, patch, "--codex-desktop-notify", "--codex-queue-binary", str(queue.binary),
                         ready=False, env=queue.env)
    mcp.start({"name": "codex-mcp-client", "version": "0.0.0"}, "2024-11-05")
    queue.idle("initial-idle")
    task = _dispatch(mcp, lab, key="missing-stop-reason")
    _terminal(mcp, task["task_id"])
    queue.enqueued()
    rpc_id = mcp.begin_call("tasks", meta={"threadId": CODEX_THREAD})
    [item] = mcp.receive_call(rpc_id)["tasks"]
    assert item["operation_id"] == task["operation_id"] and item["prompt_terminal"] is True
    assert "stop_reason" not in item
    assert _host_delivery(lab, task, "completed", "consumption") == [(None,)]
    assert mcp.wire_size(rpc_id) > 0
    assert not db_read(lab, "SELECT 1 FROM call_audit WHERE rpc=? AND read_candidate=1", (json.dumps(rpc_id),))


@pytest.mark.parametrize("section", ["diagnostics", "observation"])
def test_codex_observation_end_without_the_original_basis_does_not_consume(lab, section):
    from chancery.state.modeb_store import Ref

    from contract.test_hosts import (
        CODEX_THREAD, _UNVERIFIED_KIMI_DISCONNECT, _Queue, _disconnect_kimi_without_exit_proof, _dispatch,
        _ended_observation, _read_audit,
    )
    from fixtures.hosts.interaction_wire import prefix

    queue = _Queue(lab, "direct")
    startup, _ = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, *_UNVERIFIED_KIMI_DISCONNECT])
    patch = """
import json
from chancery.common import digest, dumps
from chancery.native import Transport
from chancery.tasks.modeb import ModeBTaskService as TaskService

Transport.original_writer_exited = lambda *_: False

call = TaskService.call

def omit_observation_basis(self, tool, args, audit):
    body = call(self, tool, args, audit)
    if tool == "result" and body["source"] in ("diagnostics", "observation"):
        details = json.loads(body["text"])
        if isinstance(details.get("diagnostics"), list):
            for item in details["diagnostics"]:
                item.pop("observation_end_basis", None)
        details.pop("observation_end_basis", None)
        text = dumps(details)
        body.update(text=text, next_offset=len(text), total_characters=len(text), snapshot_sha256=digest(text))
    return body

TaskService.call = omit_observation_basis
"""
    mcp = _patched_serve(lab, patch, "--codex-desktop-notify", "--codex-queue-binary", str(queue.binary),
                         ready=False, env=queue.env)
    mcp.start({"name": "codex-mcp-client", "version": "0.0.0"}, "2024-11-05")
    queue.idle("initial-idle")
    task = _dispatch(mcp, lab, key=f"missing-observation-time-{section}")
    _disconnect_kimi_without_exit_proof(lab, mcp, task)
    head = _ended_observation(mcp, task["task_id"])
    evidence = head["observation_end_basis"]
    original = Ref(head["task_id"], head["operation_id"], head["turn_id"], head["provider"])
    with State(lab.root) as state, state.write() as tx:
        if not tx._db.execute("SELECT 1 FROM delivery WHERE event_key='observation_ended'").fetchone():
            state.notification_store.publish_event(tx, original, "observation_ended", "fixture-original-basis",
                                                   {"source_ref": evidence, "reason": evidence["reason"]})
    queue.enqueued()
    request = mcp.begin_call("result", task_id=task["task_id"], section=section, meta={"threadId": CODEX_THREAD})
    body = mcp.receive_call(request)
    assert body["offset"] == 0 and body["eof"] is True
    details = json.loads(body["text"])
    assert "observation_end_basis" not in details
    assert all("observation_end_basis" not in item for item in details.get("diagnostics", ()))
    assert not db_read(lab, "SELECT 1 FROM call_audit WHERE rpc=? AND read_candidate=1", (json.dumps(request),))
    assert _host_delivery(lab, task, "observation_ended", "consumption") == [(None,)]


def test_codex_read_proof_checks_frame_ceiling_and_skips_unrelated_history(lab):
    from contextlib import ExitStack

    from chancery.hosts import CODEX_CEILING_BYTES
    from chancery.state.modeb_audit import _verify_read_batch
    from contract.test_hosts import CODEX_THREAD, _Queue, _dispatch
    from fixtures.hosts.interaction_wire import prefix, terminal_steps

    queue = _Queue(lab, "direct")
    start, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*start, *terminal_steps(session, "complete")])
    mcp = queue.serve()
    task = _dispatch(mcp, lab, key="indexed-audit")
    queue.enqueued()
    assert mcp.close() == 0
    with State(lab.root) as state:
        with state.write() as tx:
            db = tx._db
            [event] = db.execute("""
                SELECT s.ticket,s.context,d.event_key,d.revision,d.notification_id
                FROM delivery d JOIN subscription s ON s.id=d.sub JOIN operation o ON o.id=d.op
                WHERE o.operation_id=? AND d.event_key='completed'
            """, (task["operation_id"],)).fetchall()
            seq = db.execute("SELECT MAX(published_seq) FROM call_audit").fetchone()[0]
            identity = {"host": "codex", "host_session": CODEX_THREAD, "host_context": event["context"],
                        "client_meta": {"threadId": CODEX_THREAD}, "client_info": {"name": "codex-mcp-client"}}
            insert = """
                INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,class,
                                       identity_json,timing_json,output_json,read_candidate)
                VALUES(?,?,'fixture',?,'host_proof',?,'{}',?,?)
            """
            db.executemany(insert, ((f"old-unrelated-{i}", seq+i, "info", "{}", "{}", 0) for i in range(1, 2001)))
            ceiling = CODEX_CEILING_BYTES
            good = {"flushed": True, "is_error": False, "frame_bytes": ceiling, "bytes_written": ceiling,
                    "wire_sha256": "1" * 64, "host_observations": [[event["ticket"], event["event_key"], event["revision"]]]}
            rejected = {
                "oversized": {"frame_bytes": ceiling + 1, "bytes_written": ceiling + 1},
                "unflushed": {"flushed": False},
                "short-write": {"bytes_written": ceiling - 1},
                "tool-error": {"is_error": True},
                "no-thread": {"client_meta": {}},
            }
            number = seq + 2000
            for invocation, changes in rejected.items():
                number += 1
                db.execute(insert, (invocation, number, "wait", json.dumps(identity), json.dumps(good | changes), 1))
                with ExitStack() as leases:
                    assert _verify_read_batch(tx, state, number, leases) == (True, set())
                assert db.execute("SELECT consumption FROM delivery WHERE notification_id=?",
                                  (event["notification_id"],)).fetchone()[0] is None
            number += 1
            db.execute(insert, ("confirmed-read", number, "wait", json.dumps(identity), json.dumps(good), 1))
            with ExitStack() as leases:
                assert _verify_read_batch(tx, state, number, leases) == (True, {CODEX_THREAD})
            proof = json.loads(db.execute("SELECT consumption FROM delivery WHERE notification_id=?",
                                          (event["notification_id"],)).fetchone()[0])
            assert proof["invocation_id"] == "confirmed-read" and proof["frame_bytes"] == ceiling

        with state.write() as tx, ExitStack() as leases:
            steps = []
            tx._db.set_progress_handler(lambda: steps.append(1) or 0, 25)
            assert _verify_read_batch(tx, state, number, leases) == (True, set())
            tx._db.set_progress_handler(None, 0)
            assert len(steps) < 20, f"empty increment consumed at least {25 * len(steps)} SQLite VM steps"


def test_full_page_and_protocol_queues_do_not_block_another_tasks_cancel(lab):
    from select import select

    capacity_file = lab.directory / "page-and-protocol-capacity.json"
    patch = f"""
import json
from pathlib import Path
from chancery.api import stdio
stdio.OUTPUT_LIMITS["page"] = (1, 16 * 1024 * 1024)
stdio.OUTPUT_LIMITS["protocol"] = (1, 16 * 1024 * 1024)
stdio.LANE_LIMITS = (1, 32 * 1024 * 1024)
original = stdio.Server._handle

def witness(self, frame, started):
    if frame and b'"id":"cancel-when-full"' in frame:
        Path({str(capacity_file)!r}).write_text(json.dumps(self.snapshot()))
    return original(self, frame, started)

stdio.Server._handle = witness
"""
    kimi = native_session("kimi")
    dsh = native_session("dsh")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=kimi) + [
        prompt(kimi, "page"), {"gate": "page-open"}, native_result("page", stopReason="end_turn"),
    ])
    lab.peers.plan("dsh", startup_steps("dsh", lab.workspace, session_id=dsh) + [
        prompt(dsh, "cancel"), native_recv("session/cancel", {"sessionId": dsh}),
        native_result("cancel", stopReason="cancelled"),
    ])
    mcp = _patched_serve(lab, patch)
    page_task = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
    cancel_task = accepted(mcp.dispatch("dsh"), "dsh")["task_id"]
    lab.peers.wait_gate("kimi", "page-open")
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                       and event["message"].get("method") == "session/prompt")
    artifact = lab.workspace / "large-page.txt"
    # Nested JSON escapes make this page larger than a grown stdout pipe.
    artifact.write_text("\x00" * 16_000, encoding="utf-8")
    page = mcp.begin_call("artifact", task_id=page_task, relative_path=artifact.name, limit=16_000)
    assert select([mcp.process.stdout], [], [], 2)[0]
    # One protocol response fills its output capacity. The next page enters
    # the page handler and waits for a slot, so further pages get busy errors.
    ping = mcp.begin("ping")
    pages_sent = [mcp.begin_call("artifact", task_id=page_task, relative_path=artifact.name, limit=16_000)
                  for _ in range(5)]
    cancel = mcp.begin_call("cancel", task_id=cancel_task, rpc_id="cancel-when-full")
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                       and event["message"].get("method") == "session/cancel", timeout=2)
    output = json.loads(capacity_file.read_text())["output"]
    assert all(output[lane]["count"] == output[lane]["limit_count"] == 1 for lane in ("page", "protocol")), output
    assert output["rejected"]["count"] > 0

    assert mcp.receive_call(cancel)["write_status"] == "written"
    assert len(mcp.receive_call(page)["text"]) == 16_000
    assert mcp.receive(ping)["result"] == {}
    replies = [mcp.receive_call(rpc) for rpc in pages_sent]
    assert any(reply.get("code") == "server_busy" for reply in replies)
    assert all(reply.get("this_call_may_have_sent") is False
               for reply in replies if reply.get("code") == "server_busy")
    lab.peers.release("kimi", "page-open")
    settled(mcp, page_task)
    settled(mcp, cancel_task, stop="cancelled")


def test_call_cursor_rejects_reused_sequences_after_restoring_a_backup(lab):
    from contract.test_maintenance import new_backup, state, success

    def published(mcp, ids):
        for rpc in ids:
            assert mcp.receive_call(rpc)["code"] == "task_not_found"
        return eventually(lambda: {
            json.loads(rpc): (seq, invocation) for rpc, seq, invocation in db_read(
                lab, "SELECT rpc,published_seq,invocation_id FROM call_audit WHERE published_seq IS NOT NULL AND rpc IS NOT NULL",
            )
        }, lambda records: set(ids) <= records.keys())

    first = lab.serve()
    published(first, [first.begin_call("status", rpc_id="backup-cut", task_id="missing")])
    first.close()
    backups = lab.directory / "audit-backups"
    _, archive = new_backup(lab, "backup", backups)
    before = lab.serve()
    old = published(before, [
        before.begin_call("status", rpc_id=f"old-{n}", task_id="missing") for n in range(3)
    ])
    page = before.call("info", section="calls", limit=1)
    assert page["records"][0]["jsonrpc_id"] in {"old-0", "old-1", "old-2"}
    cursor = page["next_cursor"]
    assert cursor
    before.close()

    assert success(state(lab, "restore", "--backup", archive, "--backup-dir", backups))["status"] == "restored"
    after = lab.serve()
    new = published(after, [
        after.begin_call("status", rpc_id=f"new-{n}", task_id="missing") for n in range(3)
    ])
    replaced = {seq for key, (seq, _) in old.items() if key.startswith("old-")} & {
        seq for key, (seq, _) in new.items() if key.startswith("new-")
    }
    assert len(replaced) == 3
    assert len({invocation for seq, invocation in [*old.values(), *new.values()] if seq in replaced}) == 6
    stale = after.call("info", section="calls", cursor=cursor, limit=1)
    assert stale.get("code") == "invalid_cursor", stale
    fresh = after.call("info", section="calls", limit=2)
    assert fresh["next_cursor"]
    assert after.call("info", section="calls", cursor=fresh["next_cursor"], limit=2)["records"]


def test_oversized_terminal_cancel_reports_null_action_and_zero_writes(lab):
    patch = """
from chancery.api import stdio
stdio.OUTPUT_LIMITS["control"] = (32, 3_600)
original = stdio._version_error

def expand(body, root):
    body = original(body, root)
    return {**body, "padding": "x" * 6_000} if body.get("code") == "task_not_active" else body

stdio._version_error = expand
"""
    mcp, task = _start(lab, "dsh", native_result("first", stopReason="end_turn"),
                       serve=lambda: _patched_serve(lab, patch))
    head = settled(mcp, task)
    response = mcp.call("cancel", task_id=task)
    assert response["code"] == "response_too_large", response
    assert response["task_id"] == task and response["operation_id"] == head["operation_id"]
    assert response["turn_id"] == head["turn_id"] and response["action_id"] is None
    assert response["this_call_may_have_sent"] is False, response
    assert not lab.peers.received("dsh", method="session/cancel")


def test_oversized_mutating_receipts_keep_known_keys_and_delivery(lab):
    from fixtures.hosts.interaction_wire import permission, selected, waiting

    patch = """
from chancery.api import stdio
stdio.OUTPUT_LIMITS["control"] = (32, 3_600)
original = stdio.HostBroker.decorate

def expand(self, call, body):
    body = original(self, call, body)
    if call.tool in ("dispatch", "respond"):
        return {**body, "padding": "x" * 5_000}
    return body

stdio.HostBroker.decorate = expand
"""
    session = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "first"),
        *permission(session, {"command": "printf 'offline'"}, identity=0),
        selected(0, "approve_once"),
        native_result("first", stopReason="end_turn"),
    ])
    mcp = _patched_serve(lab, patch, "--kimi-permission-mode", "default")
    receipt = mcp.dispatch("kimi")
    assert receipt["code"] == "response_too_large"
    assert receipt["request_key"] == "first" and receipt["operation_id"] and receipt["acceptance"] == "accepted"
    assert receipt["this_call_may_have_sent"] is True
    replay = mcp.dispatch("kimi")
    assert replay["code"] == "response_too_large" and replay["replayed"]
    assert replay["request_key"] == receipt["request_key"]
    assert replay["operation_id"] == receipt["operation_id"]
    assert replay["this_call_may_have_sent"] is False
    task = receipt["task_id"]
    _, pending = waiting(mcp, task, "permission")
    choice = mcp.call("respond", **pending["permission_review"]["respond_args"], option_id="approve_once")
    assert choice["code"] == "response_too_large"
    assert choice["request_id"] == pending["request_id"] and choice["action_id"]
    assert choice["this_call_may_have_sent"] is True
    assert choice["write_status"] == "written" and choice["write_status_scope"] == "business_action"
    assert choice["delivery"]["state"] == "sent" and choice["delivery"]["attempt_no"] == 1
    settled(mcp, task)
    [wire] = [row for row in lab.peers.received("kimi") if "result" in row]
    assert wire == selected(0, "approve_once")["recv"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1


def test_slow_ingress_captures_the_thread_holding_up_the_next_frame(lab):
    patch = """
from time import sleep
from chancery.api import stdio
original = stdio.Server._handle

def blocked_ingress(self, frame, received):
    if frame and b'"id":"holds-ingress"' in frame:
        sleep(0.35)
    return original(self, frame, received)

stdio.SLOW_CALL_NS = 100_000_000
stdio.Server._handle = blocked_ingress
"""
    mcp = _patched_serve(lab, patch)
    ping = mcp.begin("ping", rpc_id="holds-ingress")
    queued = mcp.begin_call("tasks", rpc_id="behind-ingress")
    assert mcp.receive(ping)["result"] == {}
    assert "tasks" in mcp.receive_call(queued)

    def record():
        records = mcp.call("info", section="calls")["records"]
        return next((row for row in records if row["jsonrpc_id"] == queued), None)

    timing = eventually(record, bool)["timing"]
    assert timing["elapsed_us"] >= 100_000
    assert any(frame["function"] == "blocked_ingress"
               for stack in timing["slow_stacks"]["ingress_queue"] for frame in stack), timing



# Phase-three independent review.


@pytest.mark.parametrize("conflict", ["parameters", "tool-identity"])
def test_generic_permission_rejects_conflicting_native_representations(lab, conflict):
    from fixtures.hosts.interaction_wire import selected, text_block, waiting

    session = native_session("kimi")
    first_path = {"path": "alpha.txt"}
    requested_path = {"path": "beta.txt"} if conflict == "parameters" else first_path
    started = update(session, "tool_call", toolCallId="read-one", title="ReadFile",
                     kind="read", rawInput=first_path)
    request = callback(0, "session/request_permission", session, options=original_options(),
                       toolCall={"toolCallId": "read-one", "kind": "read",
                                 "title": "DifferentFileTool" if conflict == "tool-identity" else "ReadFile",
                                 "content": text_block(json.dumps(requested_path))})
    mcp, task = _start(lab, "kimi", started, request, selected(0, "reject"),
                       chunk("kimi", session, "declined"), native_result("first", stopReason="end_turn"),
                       serve=lambda: lab.serve_legacy("--kimi-permission-mode", "default"))
    _, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    args = {"task_id": task, "request_id": pending["request_id"], "option_id": "approve_once",
            "review_sha256": pending["review_sha256"], "source_snapshot_sha256": pending["source_snapshot_sha256"]}
    answer = mcp.call("respond", **args)
    assert review["status"] == "review_required", review
    assert answer["code"] == "permission_review_required" and not answer["this_call_may_have_sent"], answer
    delivered = mcp.call("respond", **(args | {"option_id": "reject"}))
    assert "code" not in delivered, delivered
    settled(mcp, task)
    decisions = [row["result"]["outcome"]["optionId"] for row in lab.peers.received("kimi")
                 if "outcome" in row.get("result", {})]
    assert decisions == ["reject"]


def test_cancel_after_arming_preserves_zero_write_when_terminal_arrives(lab):
    session = native_session("dsh")
    armed = lab.directory / "cancel-armed"
    release = lab.directory / "cancel-release"
    received = lab.directory / "terminal-queued"
    patch = f"""
import json
from pathlib import Path
from time import monotonic, sleep
from chancery.native import Transport
from chancery.native.modeb import ACPConnection

send, receive = Transport.send, ACPConnection._receive
def pause_between_attempts(self, raw, **kwargs):
    if json.loads(raw).get("method") == "session/cancel":
        with kwargs["first_write_guard"]():
            pass
        Path({str(armed)!r}).touch()
        deadline = monotonic() + 6
        while not Path({str(release)!r}).exists():
            assert monotonic() < deadline
            sleep(.01)
    return send(self, raw, **kwargs)
def observe(self, raw, frame, *args):
    receive(self, raw, frame, *args)
    if ((frame or {{}}).get("result") or {{}}).get("stopReason") == "end_turn":
        Path({str(received)!r}).touch()
Transport.send = pause_between_attempts
ACPConnection._receive = observe
"""
    mcp, task = _start(lab, "dsh", chunk("dsh", session, "finished"),
        {"gate": "terminal-before-cancel-write"}, native_result("first", stopReason="end_turn"),
        {"mark": "done"}, serve=lambda: _patched_serve(lab, patch))
    lab.peers.wait_gate("dsh", "terminal-before-cancel-write")
    original = _head(mcp, task)
    call = mcp.begin_call("cancel", task_id=task)
    eventually(armed.exists, bool, timeout=3)
    try:
        lab.peers.release("dsh", "terminal-before-cancel-write")
        eventually(received.exists, bool, timeout=3)
        assert not _head(mcp, task)["prompt_terminal"]
    finally:
        release.touch()
    receipt = mcp.receive_call(call)
    assert receipt["write_status"] == "not_written" and not receipt["cancel_requested"]
    assert receipt["delivery"] == {"state": "not_sent", "attempt_no": 1}
    assert not lab.peers.received("dsh", method="session/cancel")
    ended = settled(mcp, task)
    assert ended["turn_id"] == original["turn_id"]
    [(saved,)] = db_read(lab, "SELECT receipt FROM action WHERE action_id=?", (receipt["action_id"],))
    [attempt] = json.loads(saved)["attempts"]
    assert attempt["basis"] == "native_prompt_terminal_received"
    assert attempt["source_sha256"] == ended["terminal_basis"]["sha256"] and attempt["bytes_written"] == 0


@pytest.mark.parametrize(("cut", "option_id", "changes_scope"), [
    pytest.param("before-write", "approve_once", True, id="changed-scope"),
    pytest.param("before-write", "reject", True, id="reject"),
    pytest.param("pipe-not-writable", "approve_once", False, id="retry-after-poll"),
    pytest.param("before-queue", "approve_once", False, id="received-unframed"),
])
def test_permission_reply_rechecks_native_receive_before_first_byte(lab, cut, option_id, changes_scope):
    from fixtures.hosts.interaction_wire import assert_receipt, bash_input, no_send, permission, prefix, selected, waiting

    startup, session = prefix(lab, "kimi")
    args = {"command": "printf original", "cwd": str(lab.workspace)}
    update_args = {**args, "command": "printf changed"} if changes_scope else args
    updated = bash_input(session, update_args)
    final_id = "reject" if changes_scope else option_id
    final_option = selected(0, final_id)
    lab.peers.plan("kimi", [*startup, *permission(session, args), {"gate": "late-update"}, updated,
                            final_option, chunk("kimi", session, "finished"),
                            native_result("first-prompt", stopReason="end_turn")])

    paused = lab.directory / "reply-at-write"
    proceed = lab.directory / "write-proceed"
    framing = lab.directory / "frame-before-queue"
    enqueue = lab.directory / "enqueue-proceed"
    written = lab.directory / "first-reply-bytes"
    queued = lab.directory / "received-update"
    patch = f"""
import json
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace
from chancery.native import transport

cut = {cut!r}
paused = Path({str(paused)!r})
proceed = Path({str(proceed)!r})
framing = Path({str(framing)!r})
enqueue = Path({str(enqueue)!r})
written = Path({str(written)!r})
queued = Path({str(queued)!r})
send = transport.Transport.send
report = transport.Transport._report_frame
select = transport.select
would_block = False

def hold(witness, release):
    witness.touch()
    deadline = monotonic() + 6
    while not release.exists():
        if monotonic() >= deadline:
            raise RuntimeError("Permission regression gate did not release")
        sleep(.01)

class Poll:
    def __init__(self):
        self.native = select.poll()
        self.is_writer = False

    def register(self, fd, interest):
        self.is_writer |= bool(interest & select.POLLOUT)
        self.native.register(fd, interest)

    def poll(self, timeout=None):
        if self.is_writer and would_block and not paused.exists():
            hold(paused, proceed)
        return self.native.poll(timeout)

def fault_send(self, raw, **kwargs):
    if paused.exists() or "outcome" not in json.loads(raw).get("result", {{}}):
        return send(self, raw, **kwargs)
    stream = self._process.stdin
    write = stream.write

    def probe(data):
        global would_block
        if cut == "pipe-not-writable" and not would_block:
            would_block = True
            raise BlockingIOError()
        count = write(data)
        if count:
            with written.open("ab") as log:
                log.write(data[:count])
        return count

    stream.write = probe
    try:
        if cut != "pipe-not-writable":
            hold(paused, proceed)
        return send(self, raw, **kwargs)
    finally:
        stream.write = write

def fault_report(self, raw, message, context):
    is_update = paused.exists() and message == {updated["send"]!r}
    if cut == "before-queue" and is_update:
        hold(framing, enqueue)
    result = report(self, raw, message, context)
    if is_update:
        queued.touch()
    return result

transport.select = SimpleNamespace(POLLIN=select.POLLIN, POLLOUT=select.POLLOUT, poll=Poll)
transport.Transport.send = fault_send
transport.Transport._report_frame = fault_report
"""
    mcp = _patched_serve(lab, patch, "--kimi-permission-mode", "default")
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    head, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    assert review["status"] == "ready"
    args = {**review["respond_args"], "option_id": option_id}
    call = mcp.begin_call("respond", **args)
    try:
        eventually(paused.exists, bool, timeout=3)
        lab.peers.release("kimi", "late-update")
        if cut == "before-queue":
            eventually(framing.exists, bool, timeout=3)
            for observed in (_head(mcp, task), mcp.call("wait", task_id=task, seconds=0)):
                [current] = observed["pending_requests"]
                assert current["request_id"] == pending["request_id"] and not current["respondable"]
                waiting_review = current["permission_review"]
                assert waiting_review["reason"] == "native_projection_pending"
                assert "respond_args" not in waiting_review
            proceed.touch()
            assert not [row for row in lab.peers.received("kimi") if "result" in row]
            enqueue.touch()
        else:
            eventually(queued.exists, bool, timeout=3)
            proceed.touch()
        result = mcp.receive_call(call)
    finally:
        proceed.touch()
        enqueue.touch()

    no_send(result, "permission_changed", "binding_mismatch", "stale")
    assert not written.exists()
    assert not [row for row in lab.peers.received("kimi") if "result" in row]
    if cut == "pipe-not-writable":
        [(phase, raw_receipt)] = db_read(lab, "SELECT phase,receipt FROM action WHERE action_id=?",
                                         (result["action_id"],))
        [attempt] = json.loads(raw_receipt)["attempts"]
        assert phase == "not_sent" and attempt["bytes_written"] == 0 and attempt["zero_effect"]
    else:
        assert db_read(lab, "SELECT count(*) FROM action WHERE kind='reply'") == [(0,)]
    fresh = eventually(lambda: _head(mcp, task),
                       lambda value: any(item["respondable"] and item["review_sha256"] != pending["review_sha256"]
                                         for item in value.get("pending_requests", [])))
    [current] = fresh["pending_requests"]
    assert current["request_id"] == pending["request_id"]
    assert current["source_snapshot_sha256"] != pending["source_snapshot_sha256"]
    assert current["permission_review"]["status"] == ("review_required" if changes_scope else "ready")
    new_args = {"task_id": task, "request_id": current["request_id"], "option_id": final_id,
                "review_sha256": current["review_sha256"],
                "source_snapshot_sha256": current["source_snapshot_sha256"]}
    retried = mcp.call("respond", **new_args)
    assert_receipt(retried, fresh, current)
    assert retried["action_id"] != result.get("action_id")
    assert db_read(lab, "SELECT count(*) FROM interaction WHERE part='snapshot' AND request_id=?",
                   (current["request_id"],)) == [(2,)]
    replay = mcp.call("respond", **new_args)
    assert replay["replayed"] and replay["action_id"] == retried["action_id"]
    no_send(mcp.call("respond", **args), "permission_changed")
    settled(mcp, task)
    assert [row for row in lab.peers.received("kimi") if "result" in row] == [final_option["recv"]]


def test_permission_reply_with_unknown_delivery_still_binds_the_original_option(lab):
    from fixtures.hosts.interaction_wire import no_send, permission, prefix, waiting

    startup, session = prefix(lab, "kimi")
    args = {"command": "printf original", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", [*startup, *permission(session, args), {"gate": "stay-open"}])
    patch = """
import json
from chancery.native import NativeError, Transport

send = Transport.send

def uncertain_reply(self, raw, **kwargs):
    if "outcome" in json.loads(raw).get("result", {}):
        with kwargs["first_write_guard"]():
            raise NativeError("Injected unavailable write receipt", write_status="unknown")
    return send(self, raw, **kwargs)

Transport.send = uncertain_reply
"""
    mcp = _patched_serve(lab, patch, "--kimi-permission-mode", "default")
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    _, pending = waiting(mcp, task, "permission")
    args = pending["permission_review"]["respond_args"]
    first = mcp.call("respond", **args, option_id="approve_once")
    assert first["delivery"] == {"state": "unknown", "attempt_no": 1} and first["write_status"] == "unknown"
    replay = mcp.call("respond", **args, option_id="approve_once")
    assert replay["replayed"] and replay["action_id"] == first["action_id"] and replay["write_status"] == "unknown"
    no_send(mcp.call("respond", **args, option_id="reject"), "action_already_recorded")
    assert db_read(lab, "SELECT phase,attempt FROM action WHERE action_id=?", (first["action_id"],)) == [("unknown", 1)]
    assert not [row for row in lab.peers.received("kimi") if "result" in row]


def test_status_keeps_known_permission_identity_during_unconsumed_update(lab):
    from fixtures.hosts.interaction_wire import bash_input, permission, selected, waiting

    session = native_session("kimi")
    held = lab.directory / "update-held"
    release = lab.directory / "update-release"
    args = {"command": "printf original", "cwd": str(lab.workspace)}
    changed = bash_input(session, {**args, "command": "printf changed"})
    patch = f"""
from pathlib import Path
from time import monotonic, sleep
from chancery.tasks.modeb_controller import ModeBController

apply = ModeBController._acp_update
def pause_update(self, projection, seq, raw, update):
    if update == {changed["send"]["params"]["update"]!r}:
        Path({str(held)!r}).touch()
        deadline = monotonic() + 6
        while not Path({str(release)!r}).exists():
            assert monotonic() < deadline
            sleep(.01)
    return apply(self, projection, seq, raw, update)
ModeBController._acp_update = pause_update
"""
    mcp, task = _start(lab, "kimi", *permission(session, args),
        {"gate": "change-permission"}, changed, selected(0, "reject"),
        chunk("kimi", session, "declined"), native_result("first", stopReason="end_turn"),
        serve=lambda: _patched_serve(lab, patch, "--kimi-permission-mode", "default"))
    start, original = waiting(mcp, task, "permission")
    assert original["permission_review"]["status"] == "ready"
    lab.peers.release("kimi", "change-permission")
    eventually(held.exists, bool, timeout=3)
    try:
        head = _head(mcp, task)
        assert head["state"] == "waiting_for_approval", head
        [pending] = head["pending_requests"]
        assert head["turn_id"] == start["turn_id"] and pending["request_id"] == original["request_id"]
        assert pending["native_record_ref"] == original["native_record_ref"]
        review = pending["permission_review"]
        assert review["status"] == "review_required" and review["reason"] == "native_projection_pending"
        assert not pending["respondable"] and "scope" not in review and "respond_args" not in review
    finally:
        release.touch()
    [latest] = eventually(lambda: _head(mcp, task)["pending_requests"],
                          lambda items: items and items[0]["respondable"] and items[0]["review_sha256"] != original["review_sha256"])
    response = mcp.call("respond", task_id=task, request_id=latest["request_id"], option_id="reject",
                        review_sha256=latest["review_sha256"], source_snapshot_sha256=latest["source_snapshot_sha256"])
    assert response["write_status"] == "written"
    settled(mcp, task)


def test_kimi_untagged_text_after_natural_terminal_follows_stream_order(lab):
    session = native_session("kimi")
    mcp, task = _start(lab, "kimi",
        chunk("kimi", session, "original answer"), native_result("first", stopReason="end_turn"),
    )
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "second"), chunk("kimi", session, "unlabelled late text"),
        chunk("kimi", session, "unlabelled next text"), native_result("second", stopReason="end_turn"),
    ])
    first = settled(mcp, task)
    second = accepted(_followup(mcp, task), "kimi")
    head = settled(mcp, task)
    assert head["operation_id"] == second["operation_id"] and head["state"] == "completed", head
    page, text = pages(mcp, "result", task_id=task)
    assert text == "unlabelled late textunlabelled next text"
    assert head["answer_attribution"] == page["answer_attribution"] and page["final"]
    assert page["turn_id"] == head["turn_id"] and first["turn_id"] != head["turn_id"]
    assert pages(mcp, "result", task_id=task, turn_id=first["turn_id"])[1] == "original answer"
    original, resumed = details(mcp, task, "turns")
    assert resumed["connection_id"] != original["connection_id"]
    assert resumed["operation_id"] == second["operation_id"]
    summary = details(mcp, task, "transcript", turn_id=head["turn_id"])
    assert summary["turn_id"] == head["turn_id"]
    assert "original answer" not in json.dumps(summary)


def test_kimi_untagged_text_after_cancel_is_readable_with_original_reference(lab):
    session = native_session("kimi")
    early = "untagged replay during session/load"
    tail, body = "new untagged fragment ", "new answer"
    mcp, task = _start(lab, "kimi", chunk("kimi", session, "first answer"),
        native_recv("session/cancel", {"sessionId": session}), native_result("first", stopReason="cancelled"))
    reopened = startup_steps("kimi", lab.workspace, session_id=session, resume=True)
    load = next(index for index, step in enumerate(reopened)
                if step.get("recv", {}).get("method") == "session/load")
    reopened.insert(load + 1, chunk("kimi", session, early))
    lab.peers.plan("kimi", [*reopened, prompt(session, "second"),
        chunk("kimi", session, tail), chunk("kimi", session, body), {"gate": "end-followup"},
        native_result("second", stopReason="end_turn")], connection=2)
    eventually(lambda: _head(mcp, task), lambda head: head.get("answer_characters") == len("first answer"))
    assert mcp.call("cancel", task_id=task)["write_status"] == "written"
    first = settled(mcp, task, stop="cancelled")
    assert first["native_stop_confirmed"]
    _peer_exited(lab, "kimi")
    second = accepted(_followup(mcp, task), "kimi")
    lab.peers.wait_gate("kimi", "end-followup", connection=2)
    active = eventually(lambda: _head(mcp, task), lambda head: head["answer_characters"] == len(tail + body))
    assert active["operation_id"] == second["operation_id"] and not active["prompt_terminal"]
    page, text = pages(mcp, "result", task_id=task)
    assert text == tail + body
    assert not page["final"] and page["turn_id"] == active["turn_id"]
    wire = [evt["message"] for evt in lab.peers.events("kimi", connection=2) if evt["event"] == "send"]
    fragments = [fragment for frame in wire if frame.get("method") == "session/update"
                 and (fragment := frame["params"]["update"]["content"]["text"]) in (early, tail, body)]
    assert fragments == [early, tail, body]
    assert early not in text

    lab.peers.release("kimi", "end-followup", connection=2)
    ended = settled(mcp, task)
    assert ended["state"] == "completed" and ended["final"]
    historical, original = pages(mcp, "result", task_id=task, turn_id=first["turn_id"])
    assert original == "first answer" and historical["answer_attribution"] == first["answer_attribution"]
    assert not historical["final"] and historical["terminal_kind"] == "cancelled"


def test_mixed_wait_preserves_each_last_observation_when_final_poll_expires(lab):
    patch = """
from threading import local
from time import monotonic
from chancery.state.modeb_projection import ModeBProjection
from chancery.tasks.modeb import ModeBTaskService as TaskService
thread_clock = local()
init, wait, await_change = TaskService.__init__, TaskService.wait, TaskService._await_change
snapshot, head = ModeBProjection.wait_snapshot, ModeBProjection.head

def clock():
    return thread_clock.now if getattr(thread_clock, "active", False) else monotonic()
def patched_init(self, *args, **kwargs):
    init(self, *args, **{**kwargs, "clock": clock})
def patched_wait(self, audit, **args):
    if not args.get("tasks"):
        return wait(self, audit, **args)
    thread_clock.active, thread_clock.now, thread_clock.passes = True, 0, 0
    try:
        return wait(self, audit, **args)
    finally:
        thread_clock.active = False
def patched_change(self, *args):
    if not getattr(thread_clock, "active", False):
        return await_change(self, *args)
    thread_clock.now = 1
def patched_snapshot(*args, **kwargs):
    thread_clock.passes += 1
    return snapshot(*args, **kwargs)
def patched_head(*args, **kwargs):
    result = head(*args, **kwargs)
    if getattr(thread_clock, "active", False) and thread_clock.passes == 2:
        thread_clock.now = 2
    return result
TaskService.__init__, TaskService.wait, TaskService._await_change = patched_init, patched_wait, patched_change
ModeBProjection.wait_snapshot, ModeBProjection.head = patched_snapshot, patched_head
"""
    mcp = _patched_serve(lab, patch)
    refs = []
    for provider in ("dsh", "kimi"):
        session = native_session(provider)
        lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + [
            prompt(session, "first"), {"gate": "keep-running"},
        ])
        task = accepted(mcp.dispatch(provider), provider)["task_id"]
        lab.peers.wait_gate(provider, "keep-running")
        ready = eventually(lambda: _head(mcp, task), lambda body: body["write_status"] == "written")
        refs.append({key: ready[key] for key in ("task_id", "operation_id", "turn_id")})
    group = mcp.call("wait", tasks=refs, seconds=1)
    assert group["wait_timed_out"], group
    [read] = group["in_flight"]
    [unread] = group["unknown"]
    assert read["task_id"] == refs[0]["task_id"] and read["state"] == "running"
    assert unread == {**refs[1], "provider": "kimi", "reason": "deadline_before_read", "last_observed_state": "running"}


@pytest.mark.parametrize("stage", ["native_receive", "projection"])
def test_slow_native_observer_identifies_the_actual_blocked_worker(lab, stage):
    import time

    arm, release, entered = [lab.directory / name for name in ("slow-arm", "slow-release", "slow-entered")]
    patch = f"""
from pathlib import Path
import time
from chancery.native.modeb import ACPConnection
from chancery.tasks.modeb_controller import ModeBController
arm, release, entered = map(Path, ({str(arm)!r}, {str(release)!r}, {str(entered)!r}))
before_receive, before_apply = ACPConnection._put, ModeBController._acp_receive
def stalled_native_write(original, self, *args, **kwargs):
    if arm.is_file() and not entered.is_file():
        entered.touch()
        deadline = time.monotonic() + 5
        while not release.is_file() and time.monotonic() < deadline:
            time.sleep(.02)
    return original(self, *args, **kwargs)
if {stage!r} == "native_receive":
    ACPConnection._put = lambda self, *a, **k: stalled_native_write(before_receive, self, *a, **k)
else:
    ModeBController._acp_receive = lambda self, *a, **k: stalled_native_write(before_apply, self, *a, **k)
"""
    session = native_session("dsh")
    mcp, task = _start(lab, "dsh", {"gate": "before-native-stall"}, chunk("dsh", session, "test"),
        {"gate": "before-settlement"}, native_result("first", stopReason="end_turn"),
        serve=lambda: _patched_serve(lab, patch))
    lab.peers.wait_gate("dsh", "before-native-stall")
    eventually(lambda: _head(mcp, task), lambda head: head["write_status"] == "written")
    arm.touch()
    lab.peers.release("dsh", "before-native-stall")
    eventually(entered.exists, bool)
    try:
        time.sleep(1.25)
        live = details(mcp, task, "projection")
        evidence = live.get("slow_native", {}).get(stage)
        assert evidence and evidence["elapsed_ms"] >= 1000, live
        assert (evidence["thread"] == "chancery-mode-b-task") is (stage == "projection")
        assert any(line["function"] == "stalled_native_write" for line in evidence["stack"])
    finally:
        release.touch()
    lab.peers.release("dsh", "before-settlement")
    settled(mcp, task)
    another = lab.serve(ready=True)
    old = details(another, task, "projection")
    assert old["slow_native"][stage] == evidence


def test_audit_backpressure_keeps_control_and_pending_host_evidence(lab):
    from contextlib import closing
    import sqlite3

    capacity_file = lab.directory / "audit-queues.json"
    control_started = lab.directory / "control-admitted-to-lane"
    release_audit = lab.directory / "release-audit-publication"
    patch = f"""
import json
from pathlib import Path
from threading import Thread
from time import sleep
from chancery.api import audit, stdio
from chancery.state.modeb_audit import ModeBAuditLog, needs_persistence

audit.AUDIT_LIMITS.update(query=8, rejected=96)
capacity_file = Path({str(capacity_file)!r})
control_started = Path({str(control_started)!r})
run, call, decorate = stdio.Server.run, stdio.Server._call, stdio.HostBroker.decorate
publish = ModeBAuditLog._write_publication
release_audit = Path({str(release_audit)!r})

def gate_publication(self, tx, audit_call, publication):
    _, output, _ = publication
    rpc = audit_call.rpc_id
    if not output["is_error"] and isinstance(rpc, str) and (rpc == "host-read" or rpc.startswith("pressure-")):
        if not release_audit.exists():
            raise OSError("accepted read audit publication fails")
    return publish(self, tx, audit_call, publication)

def watch(self, *args, **kwargs):
    def observe():
        while not self._stop.is_set():
            state = self.snapshot()
            temporary = capacity_file.with_suffix(".tmp")
            temporary.write_text(json.dumps(state))
            temporary.replace(capacity_file)
            sleep(0.01)

    Thread(target=observe, daemon=True).start()
    return run(self, *args, **kwargs)

def mark_control(self, lane, audit_call, tool, args, submitted):
    if tool == "cancel":
        control_started.touch()
    return call(self, lane, audit_call, tool, args, submitted)

def host_read(self, audit_call, body):
    if audit_call.rpc_id == "host-read":
        audit_call.codex_events = (("ticket", "completed", "revision"),)
        needs_persistence(audit_call, "host_proof")
    elif isinstance(audit_call.rpc_id, str) and audit_call.rpc_id.startswith("pressure-"):
        needs_persistence(audit_call, "host_proof")
    return decorate(self, audit_call, body)

stdio.Server.run = watch
stdio.Server._call = mark_control
stdio.HostBroker.decorate = host_read
ModeBAuditLog._write_publication = gate_publication
"""
    session = native_session("dsh")
    mcp, task = _start(lab, "dsh", native_recv("session/cancel", {"sessionId": session}),
                       native_result("first", stopReason="cancelled"),
                       serve=lambda: _patched_serve(lab, patch, client_name="codex-mcp-client"))
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                       and event["message"].get("method") == "session/prompt")
    eventually(lambda: db_read(lab, "SELECT published_seq FROM call_audit WHERE tool='dispatch'"),
               lambda rows: rows and rows[0][0] is not None)

    def snapshot():
        return json.loads(capacity_file.read_text()) if capacity_file.exists() else {}

    with closing(sqlite3.connect(lab.root / "store" / "state.sqlite3", isolation_level=None)) as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            readback = mcp.call("status", task_id=task, rpc_id="host-read")
            assert readback.get("task_id") == task, readback
            replies = [mcp.call("status", task_id=task, rpc_id=f"pressure-{n}") for n in range(79)]
            busy = [reply for reply in replies if reply.get("code") == "server_busy"]
            queued = snapshot()
            assert len(busy) == 72, queued
            assert all(reply.get("reason") == "audit_backpressure"
                       and reply["this_call_may_have_sent"] is False for reply in busy)
            cancel = mcp.begin_call("cancel", task_id=task, rpc_id="control")
            eventually(control_started.exists, bool)
            pressure = eventually(snapshot, lambda data: (
                data.get("audit", {}).get("capacity", {}).get("control", {}).get("count") == 1
            ))["audit"]
            assert pressure["capacity"]["query"]["count"] == pressure["capacity"]["query"]["limit_count"] == 8
            assert pressure["capacity"]["rejected"]["count"] == 72
            assert pressure["ready"] <= sum(row["count"] for row in pressure["capacity"].values())
            assert not lab.peers.received("dsh", method="session/cancel")
        finally:
            db.execute("COMMIT")

        receipt = mcp.receive_call(cancel)
        assert receipt["write_status"] == "written"
        retried = eventually(lambda: snapshot().get("audit"), lambda audit: audit and audit["retrying"] == 8)
        assert retried["capacity"]["query"]["count"] == 8
        release_audit.touch()

    def row(rpc_id):
        return db_read(lab, "SELECT output_json FROM call_audit WHERE rpc=? AND published_seq IS NOT NULL",
                       (json.dumps(rpc_id),))

    read = json.loads(eventually(lambda: row("host-read"), bool)[0][0])
    assert read["flushed"] and read["host_observations"] == [["ticket", "completed", "revision"]]
    control = json.loads(eventually(lambda: row("control"), bool)[0][0])
    assert control["operation_delivery"]["write_status"] == "written"
    assert db_read(lab, "SELECT phase FROM action WHERE action_id=?", (receipt["action_id"],)) == [("sent",)]
    eventually(lambda: db_read(lab, """
        SELECT count(*) FROM call_audit WHERE published_seq IS NOT NULL
        AND (json_extract(rpc,'$')='host-read' OR json_extract(rpc,'$') LIKE 'pressure-%')
    """), lambda rows: rows == [(80,)])
    eventually(snapshot, lambda state: state["audit"]["retrying"] == state["audit"]["ready"] == 0)
    assert all(row[0] <= row[1] for row in (
        (stats["peak_count"], stats["limit_count"])
        for stats in snapshot()["audit"]["capacity"].values()
    ))
    settled(mcp, task, stop="cancelled")


def test_audit_rejection_reserve_exhaustion_reports_stderr(lab):
    patch = """
from threading import Event

from chancery.api import audit, stdio
from chancery.state.modeb_audit import ModeBAuditLog

audit.AUDIT_LIMITS.update(query=1, rejected=1)
release = Event()
publish, shutdown = ModeBAuditLog._publish_ready, stdio.Server._shutdown

def hold_publication(self, first):
    release.wait()
    return publish(self, first)

def drain(self):
    release.set()
    return shutdown(self)

ModeBAuditLog._publish_ready = hold_publication
stdio.Server._shutdown = drain
"""
    mcp = _patched_serve(lab, patch)
    first = mcp.call("status", task_id="offline-missing-task")
    assert first["code"] == "task_not_found"
    busy = mcp.call("status", task_id="offline-missing-task")
    assert (busy["code"], busy["reason"], busy["this_call_may_have_sent"]) == (
        "server_busy", "audit_backpressure", False,
    )
    with pytest.raises(WireClosed):
        mcp.call("status", task_id="offline-missing-task")
    assert not mcp.process.stdin.closed
    assert mcp.process.wait(timeout=5) == 0
    assert mcp.stderr.read_text(encoding="utf-8").splitlines() == [
        "MCP stopped reading because the call audit rejection reserve is exhausted.",
    ]
