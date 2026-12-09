"""Independent-review regressions through isolated ACP peers and MCP stdio."""

import base64
from contextlib import closing
from fcntl import LOCK_EX, LOCK_NB, flock
import gzip
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.state import State
from conftest import Mcp, WireClosed
from contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, field_values, native_recv,
    native_result, native_session, pages, plan_acp_resume, prompt, retired, settled,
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


def _tip(lab, task):
    [(rel, offset)] = db_read(lab, """
        SELECT file_rel, byte_offset + byte_length FROM native_member
        WHERE task_id=? ORDER BY first_seq DESC LIMIT 1
    """, (task,))
    return lab.root / "store" / rel, offset


def _native_records(lab, task):
    path, through = _tip(lab, task)
    for line in gzip.decompress(path.read_bytes()[:through]).splitlines():
        record = json.loads(line)
        if record["well_formed"] and record["direction"] == "in":
            yield record, json.loads(base64.b64decode(record["raw"]))


def _retained(lab, task, predicate, *, count=1):
    return eventually(
        lambda: [(record, frame) for record, frame in _native_records(lab, task) if predicate(frame)],
        lambda matches: len(matches) >= count,
    )


def _disposition(lab, task, record):
    return db_read(lab, "SELECT disposition FROM native_event WHERE task_id=? AND seq=?",
                   (task, record["seq"]))


# 1. Explicitly wrong session IDs must not mutate either prompt or close state.
@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_wrong_session_prompt_result_cannot_finish_turn(lab, provider):
    session = native_session(provider)
    other = native_session(provider, "other")
    mcp, task = _start(lab, provider,
        chunk(provider, session, "first answer"),
        native_result("first", sessionId=other, stopReason="end_turn"), {"gate": "right-result"},
        native_result("first", stopReason="end_turn"),
    )
    plan_acp_resume(lab, provider, session, [
        prompt(session, "second"), chunk(provider, session, "second answer"),
        native_result("second", stopReason="end_turn"),
    ])
    lab.peers.wait_gate(provider, "right-result")
    [(wrong_frame, _)] = _retained(lab, task, lambda msg: msg.get("result") ==
                                  {"sessionId": other, "stopReason": "end_turn"})
    head = _head(mcp, task)
    due = db_read(lab, "SELECT reason FROM usage_due WHERE operation_id=?", (head["operation_id"],))
    denied = mcp.call("followup", task_id=task, request_key="premature", instruction="too soon")
    if "code" not in denied:
        lab.peers.wait_for(provider, lambda event: event["event"] == "recv"
                           and event["message"].get("params", {}).get("prompt") ==
                           [{"type": "text", "text": "too soon"}])
    assert (head["prompt_terminal"], due, denied.get("code")) == (False, [], "operation_unsettled"), head
    assert _disposition(lab, task, wrong_frame), wrong_frame
    assert denied["this_call_may_have_sent"] is False
    assert len(lab.peers.received(provider, method="session/prompt")) == 1

    lab.peers.release(provider, "right-result")
    settled(mcp, task)
    followup = accepted(_followup(mcp, task), provider)
    assert settled(mcp, task)["operation_id"] == followup["operation_id"]


def test_wrong_session_dsh_close_result_cannot_close_session(lab):
    session = native_session("dsh")
    other = native_session("dsh", "other")
    mcp, task = _start(lab, "dsh", native_result("first", stopReason="end_turn"))
    plan_acp_resume(lab, "dsh", session, [
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        native_result("close", sessionId=other), {"gate": "right-close"},
        native_result("close"),
    ])
    settled(mcp, task)
    retired(lab, mcp, task)
    requested = mcp.call("close", task_id=task)
    lab.peers.wait_gate("dsh", "right-close", connection=2)
    [(wrong, _)] = _retained(lab, task, lambda msg: msg.get("result") == {"sessionId": other})
    actions = details(mcp, task, "actions")["actions"]
    [close] = [action for action in actions if action["action_id"] == requested["action_id"]]
    assert (_head(mcp, task)["native_session_closed"], close["phase"]) == (False, "sent"), close
    assert _disposition(lab, task, wrong), wrong

    lab.peers.release("dsh", "right-close", connection=2)
    eventually(lambda: _head(mcp, task), lambda head: head["native_session_closed"])
    assert not lab.peers.received("dsh", method="session/close")
    assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1


# 2. A successor must find the original lock identity before claiming a task.
@pytest.mark.parametrize("replacement", [False, True], ids=["missing", "replaced"])
def test_takeover_requires_original_lock_identity(lab, replacement):
    provider = "dsh"
    session = native_session(provider)
    owner, task = _start(lab, provider, native_result("first", stopReason="end_turn"))
    settled(owner, task)
    owner.kill()
    lock = lab.root / "locks" / f"task-{task}.lock"
    first_inode = lock.stat().st_ino
    lock.rename(lock.with_suffix(".lost"))
    if replacement:
        lock.touch(mode=0o600)
        assert lock.stat().st_ino != first_inode
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session, resume=True) + [
        prompt(session, "second"), {"gate": "wrongly-reattached"},
    ], connection=2)
    [(before,)] = db_read(lab, "SELECT owner_epoch FROM task WHERE task_id=?", (task,))
    rival = lab.serve()
    denied = _followup(rival, task)
    if "code" not in denied:
        lab.peers.wait_gate(provider, "wrongly-reattached", connection=2)
    [(after,)] = db_read(lab, "SELECT owner_epoch FROM task WHERE task_id=?", (task,))
    resumed = lab.peers.received(provider, connection=2, method="session/resume")
    attempted = lab.peers.received(provider, connection=2, method="session/prompt")
    assert (after, resumed, attempted) == (before, [], []), denied
    assert denied["code"] in {"owner_conflict", "recovery_unavailable"} and not denied["this_call_may_have_sent"]
    assert lock.exists() is replacement


def _cut_env(lab):
    arm = lab.directory / "journal-cut.json"
    faults = Path(__file__).resolve().parents[1] / "fixtures" / "journal_faults"
    return arm, {"PYTHONPATH": str(faults), "CHANCERY_TEST_JOURNAL_CUT": str(arm)}


def _arm_cut(arm, point, journal, offset, witness, **fields):
    pending = arm.with_suffix(".tmp")
    pending.write_text(json.dumps({"point": point, "journal": str(journal), "offset": offset,
                                   "witness": str(witness), **fields}), encoding="utf-8")
    pending.replace(arm)


# 3. A later batch cannot hide a terminal already received before auto-answering.
def test_auto_permission_cannot_overtake_received_terminal(lab):
    session = native_session("dsh")
    arm, env = _cut_env(lab)
    witness = lab.directory / "projection-held"
    release = lab.directory / "resume-projection"
    updates = [chunk("dsh", session, "x") for _ in range(80)]
    permission = callback("permission", "session/request_permission", session,
                          toolCall={"toolCallId": "sample", "title": "Bash"}, options=original_options())
    mcp, task = _start(lab, "dsh", {"gate": "start-projection-pause"},
        chunk("dsh", session, "prefix"), {"gate": "burst"},
        permission, *updates, native_result("first", stopReason="end_turn"), {"gate": "no-reply"},
        serve=lambda: lab.serve_legacy("--dsh-permission-policy", "reject", env=env),
    )
    lab.peers.wait_gate("dsh", "start-projection-pause")
    eventually(lambda: _head(mcp, task), lambda head: head["acceptance"] == "native_prompt_sent")
    journal, offset = _tip(lab, task)
    _arm_cut(arm, "hold_after_fsync", journal, offset, witness, release=str(release))
    lab.peers.release("dsh", "start-projection-pause")
    eventually(witness.exists, bool)
    try:
        lab.peers.release("dsh", "burst")
        lab.peers.wait_gate("dsh", "no-reply")
        queued = eventually(lambda: _head(mcp, task)["projection"],
                            lambda projection: projection["pending_record_count"] >= len(updates) + 3)
        assert queued["consumed_seq"] < queued["received_seq"]
    finally:
        release.touch()

    settled(mcp, task)
    written = [frame for frame in lab.peers.received("dsh") if frame.get("id") == "permission"]
    attempted = db_read(lab, "SELECT phase FROM action WHERE task_id=? AND kind='reply'", (task,))
    assert (written, attempted) == ([], [])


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
    mcp, task = _start(lab, "dsh", native_result("first", stopReason="end_turn"))
    first = settled(mcp, task)
    retired(lab, mcp, task)
    [first_prompt] = lab.peers.received("dsh", method="session/prompt")
    plan_acp_resume(lab, "dsh", session, [
        prompt(session, "second"),
        {"send": {"id": first_prompt["id"], "result": {"stopReason": "end_turn"}}},
        chunk("dsh", session, "new answer", message="second"), {"gate": "second-result"},
        native_result("second", stopReason="end_turn"),
    ])
    second = accepted(_followup(mcp, task), "dsh")
    lab.peers.wait_gate("dsh", "second-result", connection=2)
    matches = _retained(lab, task,
                        lambda msg: "result" in msg and type(msg.get("id")) is type(first_prompt["id"])
                        and msg["id"] == first_prompt["id"], count=2)
    [(original, _), (late, _)] = matches
    assert original["connection_id"] != late["connection_id"]
    assert (original["operation_id"], original["turn_id"]) == (first["operation_id"], first["turn_id"])
    assert (late["operation_id"], late["turn_id"]) == (None, None), late
    assert late["assignment_basis"] == "unmatched_rpc"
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
    patch = """
from dataclasses import replace
import json
from chancery.tasks.controller import Controller

bind = Controller._frame_binding

def overlapping_usage(self, frame, message):
    update = (message or {}).get("params", {}).get("update", {})
    if frame.prompt is not None and self.epoch == 2 and update.get("sessionUpdate") == "usage_update":
        with self.state.read() as db:
            operation, turn, rpc = db.execute(
                "SELECT operation_id,turn_id,prompt_rpc_json FROM turn WHERE task_id=? AND session_prompt_seq=1",
                (self.task_id,),
            ).fetchone()
        frame = replace(frame, previous_prompt=(operation, turn, json.loads(rpc)))
    return bind(self, frame, message)

Controller._frame_binding = overlapping_usage
"""
    mcp, task = _start(lab, "kimi",
        chunk("kimi", session, "first answer"),
        update(session, usage["sessionUpdate"], used=usage["used"] - 1, size=usage["size"]),
        native_result("first", stopReason="end_turn"), serve=lambda: _patched_serve(lab, patch),
    )
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "second"),
        update(session, usage["sessionUpdate"], used=usage["used"], size=usage["size"]),
        chunk("kimi", session, "ordinary untagged followup text"),
        native_result("second", stopReason="end_turn"),
    ])
    first = settled(mcp, task)

    def original_revision():
        return db_read(lab, "SELECT revision FROM usage_due WHERE operation_id=?", (first["operation_id"],))

    eventually(original_revision, lambda revisions: revisions == [(1,)])
    original_usage = details(mcp, task, "turns")["turns"][0]["last_usage_update"]
    second = accepted(_followup(mcp, task), "kimi")
    assert settled(mcp, task)["operation_id"] == second["operation_id"]
    [(evidence, _)] = _retained(lab, task,
        lambda msg: msg.get("params", {}).get("update") == usage)
    first_turn, second_turn = details(mcp, task, "turns")["turns"]
    assert (first_turn["last_usage_update"], second_turn.get("last_usage_update")) == (original_usage, None), evidence
    assert (evidence["operation_id"], evidence["turn_id"]) == (None, None), evidence
    assert evidence["assignment_basis"] == "ambiguous_session_update", evidence
    window = evidence["receive_window"]
    assert (window["operation_id"], window["turn_id"], window["previous_turn_id"]) == (
        second["operation_id"], second_turn["turn_id"], first["turn_id"],
    )
    [(text_record, _)] = _retained(lab, task, lambda msg:
        msg.get("params", {}).get("update", {}).get("content", {}).get("text") ==
        "ordinary untagged followup text")
    assert text_record["assignment_basis"] == "native_order", text_record
    assert text_record["assignment_limitation"] == "native_message_id_absent", text_record
    assert text_record["receive_window"]["turn_id"] == second_turn["turn_id"]
    assert text_record["receive_window"]["previous_turn_id"] is None
    assert original_revision() == [(1,)]
    assert pages(mcp, "result", task_id=task)[1] == "ordinary untagged followup text"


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
    [(conflicted, _)] = _retained(lab, task, lambda msg: msg == conflict["send"])
    pending = _head(mcp, task)["pending_requests"]
    assert {req["params"]["message"] for req in pending} == {
        "String identity", "Same ID as outbound prompt",
    }, pending
    expected = original["send"]
    exact = [(raw, frame) for raw, frame in _native_records(lab, task) if frame == expected]
    assert len(exact) == 2
    assert _disposition(lab, task, exact[1][0]) == [("duplicate_interaction_request",)]
    conflict_index = _disposition(lab, task, conflicted)
    assert conflict_index and conflict_index != [("duplicate_interaction_request",)]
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
    assert first_close["delivery"]["write_status"] == "written", first_close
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
    _retained(lab, task, lambda msg: msg.get("error") == error)


def _patched_serve(lab, patch, *arguments, ready=True, env=None):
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
        mcp.start({"name": "boundary-regression", "version": "0.0.0"}, "2024-11-05")
    return mcp


def _import_fault(marker, *modules):
    return f"""
from pathlib import Path
from chancery.api.source import SourceIdentity

marker = Path({str(marker)!r})
find_spec = SourceIdentity.find_spec

def fail_import(self, fullname, path=None, target=None):
    if fullname in {modules!r} and marker.exists():
        raise ModuleNotFoundError(f"Injected import failure for {{fullname}}", name=fullname)
    return find_spec(self, fullname, path, target)

SourceIdentity.find_spec = fail_import
"""


@pytest.mark.parametrize(("module", "flag"), [
    ("chancery.tasks.controller", None),
    ("chancery.native", None),
    ("chancery.state.artifact", None),
    ("chancery.hosts.claude", "--claude-hook-wake"),
    ("chancery.hosts.codex", "--codex-desktop-notify"),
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
    assert f"Injected import failure for {module}" in mcp.error_output()
    if (lab.root / "store" / "state.sqlite3").exists():
        assert db_read(lab, "SELECT task_id FROM task") == []
        assert db_read(lab, "SELECT invocation_id FROM call_audit") == []


def test_initialized_controller_admits_and_replays_with_import_fault_armed(lab):
    marker = lab.directory / "fail-import"

    def serve():
        mcp = _patched_serve(lab, _import_fault(marker, "chancery.tasks.controller"))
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
        mcp = _patched_serve(lab, _import_fault(marker, f"chancery.hosts.{host}"), *flags, ready=False)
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
    mcp = _patched_serve(lab, _import_fault(marker, "chancery.native", "chancery.tasks.controller",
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
    session = native_session("kimi")
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session, resume=True, negotiate=False),
        native_recv("session/close", {"sessionId": session}, capture_id="close"), native_result("close"),
    ], connection=2)
    closed = mcp.call("close", task_id=task)
    assert closed["task_closed"] and closed["operation_id"] == original_head["operation_id"]
    observed = eventually(lambda: _head(mcp, task), lambda head: head.get("native_close") == "closed")
    assert observed["task_closed"]
    repeated = mcp.call("close", task_id=task)
    assert repeated["task_closed"] and repeated["replayed"] and repeated["action_id"] == closed["action_id"]
    assert repeated["native_close"] == "closed" and repeated["delivery"]["phase"] == "confirmed"
    refused = _followup(mcp, task)
    assert (refused["accepted"], refused["reason"]) == (False, "task_closed")
    assert not lab.peers.received("kimi", method="session/close")
    assert len(lab.peers.received("kimi", connection=2, method="session/close")) == 1
    assert not lab.peers.received("kimi", connection=2, method="session/prompt")
    assert not lab.peers.events("kimi", connection=3)
    assert mcp.close() == 0


# 8. A written close with no native response ends bounded local observation.
def test_dsh_written_close_records_timeout_without_retry(lab):
    session = native_session("dsh")
    advance = lab.directory / "advance-close-clock"
    patch = f"""
from pathlib import Path
import time
gate = Path({str(advance)!r})
native_now = time.monotonic
native_now_ns = time.monotonic_ns
time.monotonic = lambda: native_now() + (21 if gate.exists() else 0)
time.monotonic_ns = lambda: native_now_ns() + (21_000_000_000 if gate.exists() else 0)
"""
    mcp, task = _start(lab, "dsh", native_result("first", stopReason="end_turn"),
                       serve=lambda: _patched_serve(lab, patch))
    plan_acp_resume(lab, "dsh", session, [
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        {"gate": "no-close-result"},
    ])
    settled(mcp, task)
    retired(lab, mcp, task)
    requested = mcp.call("close", task_id=task)
    lab.peers.wait_gate("dsh", "no-close-result", connection=2)
    first = eventually(lambda: mcp.call("close", task_id=task),
                       lambda reply: reply.get("delivery", {}).get("write_status") == "written")
    assert requested["action_id"] == first["action_id"]
    assert first["delivery"]["write_status"] == "written" and first["delivery"]["native_receipt"] is None
    before = _head(mcp, task)
    assert before["state"] == "closing" and not before["native_session_closed"]
    advance.touch()

    eventually(lambda: _head(mcp, task), lambda head: head.get("native_close") == "unconfirmed")
    observation = details(mcp, task, "actions")
    repeat = mcp.call("close", task_id=task)
    assert repeat["action_id"] == first["action_id"] and repeat["replayed"]
    assert repeat["delivery"]["phase"] == "sent" and repeat["delivery"]["write_status"] == "written"
    assert repeat["delivery"]["attempt_no"] == first["delivery"]["attempt_no"]
    assert repeat["delivery"]["native_receipt"] is None and not repeat["native_session_closed"]
    assert not lab.peers.received("dsh", method="session/close")
    assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1
    assert "native_close_response_timeout" in field_values(observation, "reason"), (
        _head(mcp, task), observation,
    )
    retired(lab, mcp, task, epoch=2)
    assert not lab.peers.events("dsh", connection=3)


# 9. Recovery itself may die after truncate and fsync, so the reason must be durable first.
def test_recovery_preserves_truncated_tail_reason_across_second_crash(lab):
    arm, env = _cut_env(lab)
    w1 = lab.directory / "torn-witness"
    w2 = lab.directory / "truncate-witness"
    session = native_session("kimi")
    first, task = _start(lab, "kimi",
        chunk("kimi", session, "committed answer"), {"gate": "start-torn-append"},
        native_result("first", stopReason="end_turn"),
        serve=lambda: lab.serve(env=env),
    )
    lab.peers.wait_gate("kimi", "start-torn-append")
    before = eventually(lambda: _head(first, task), lambda head: head["answer_characters"] == 16)
    journal, offset = _tip(lab, task)
    prefix = journal.read_bytes()
    assert len(prefix) == offset
    _arm_cut(arm, "torn_append", journal, offset, w1)
    lab.peers.release("kimi", "start-torn-append")
    assert first.process.wait(timeout=5) == 77
    assert w1.exists() and journal.stat().st_size > offset
    # This journal-only case represents a writer from before durable process identities.
    with closing(State(lab.root)) as state, state.write() as db:
        db.execute("UPDATE turn SET native_binding_json=json_remove(native_binding_json,'$.writer_process_identity') "
                   "WHERE turn_id=?", (before["turn_id"],))

    patch = f"""
import os
from pathlib import Path
journal = Path({str(journal)!r})
witness = Path({str(w2)!r})
offset = {offset}
native_fsync = os.fsync

def interrupt_after_truncate(fd):
    native_fsync(fd)
    identity = os.fstat(fd)
    if os.path.samestat(identity, journal.stat()) and identity.st_size == offset:
        witness.write_text(str(identity.st_size))
        os._exit(78)

os.fsync = interrupt_after_truncate
"""
    second = _patched_serve(lab, patch, ready=False)
    greeting = second.request("initialize", {
        "clientInfo": {"name": "boundary-regression", "version": "0.0.0"},
        "protocolVersion": "2024-11-05",
    })
    assert "result" in greeting and second.process.poll() is None
    assert not w2.exists()
    second.notify("notifications/initialized")
    assert second.process.wait(timeout=5) == 78
    assert w2.read_text() == str(offset) and journal.read_bytes() == prefix

    third = lab.serve()
    head = eventually(lambda: _head(third, task), lambda stage: bool(stage.get("observation_end_basis")))
    assert head["operation_id"] == before["operation_id"] and head["turn_id"] == before["turn_id"]
    assert head["state"] == "unknown" and not head["prompt_terminal"]
    assert head["observation_end_basis"]["local_end"]["reason"] == "unfinished_native_member", head
    assert pages(third, "result", task_id=task)[1] == "committed answer"
    assert not lab.peers.events("kimi", connection=2)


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
        prompt(other, "independent"),
        native_recv("session/cancel", {"sessionId": other}),
        native_result("independent", stopReason="cancelled"),
    ])
    arm, env = _cut_env(lab)
    witness = lab.directory / "native-projection-held"
    release = lab.directory / "native-release-projection"
    record_limit = 16
    updates = 96
    patch = f"""
from chancery.tasks import controller
controller.NATIVE_QUEUE_LIMIT_COUNT = {record_limit}
"""
    mcp, task = _start(lab, "dsh",
        {"gate": "first-update"}, chunk("dsh", session, "prefix"), {"gate": "apply-pressure"},
        *[chunk("dsh", session, "x") for _ in range(updates)],
        native_result("first", stopReason="end_turn"), {"gate": "keep-open"},
        serve=lambda: _patched_serve(lab, patch, env=env),
    )
    lab.peers.wait_gate("dsh", "first-update")
    eventually(lambda: _head(mcp, task), lambda head: head["acceptance"] == "native_prompt_sent")
    independent = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
    eventually(lambda: _head(mcp, independent), lambda head: head["acceptance"] == "native_prompt_sent")
    journal, offset = _tip(lab, task)
    _arm_cut(arm, "hold_after_fsync", journal, offset, witness, release=str(release))
    lab.peers.release("dsh", "first-update")
    eventually(witness.exists, bool)
    try:
        lab.peers.release("dsh", "apply-pressure")
        projection = eventually(
            lambda: _head(mcp, task)["projection"],
            lambda p: p.get("native_queue", {}).get("backpressure_count", 0) > 0
            or p["pending_record_count"] > record_limit,
        )
        assert projection["pending_record_count"] <= record_limit, projection
        queue = projection["native_queue"]
        assert queue["backpressure_count"] > 0 and queue["limit_count"] == record_limit
        assert 0 < queue["count"] <= queue["peak_count"] <= queue["limit_count"]
        assert 0 < queue["bytes"] <= queue["peak_bytes"] <= queue["limit_bytes"]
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
        database_size = snapshot.getmember("state.sqlite3").size
    archived = sum(row["bytes"] for row in manifest["files"])
    assert manifest["cut"]["task_seq"] == 1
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
    assert not list((target / "locks").glob("task-*.lock"))

    env["CHANCERY_TEST_FREE"] = str(peak)
    assert success(lab.cli(*args, env=env))["status"] == "restored"
    reader = lab.serve(root=target)
    assert facts(reader, receipt) == before
    assert reader.close() == 0



# Phase 3 host review.
def test_codex_tick_prunes_stale_waits_in_bounded_writes(tmp_path):
    from chancery.hosts import codex, codex_wait

    thread, other_thread, dead, live = (str(uuid4()) for _ in range(4))
    wire = {"home": "fixture", "sqlite_home": None}
    context = codex.dumps(wire)
    with closing(State(tmp_path / "state")) as state:
        live_lease = codex_wait._lease_path(state, live)
        live_lease.touch(mode=0o600, exist_ok=False)
        with live_lease.open("r+b") as lease:
            flock(lease, LOCK_EX | LOCK_NB)
            with state.write() as db:
                db.execute("INSERT INTO codex_turn(host_session,host_context,turn_id,phase) VALUES(?,?,?,'idle')",
                           (thread, context, "foreground"))
                db.executemany("INSERT INTO host_wait VALUES(?,?,?,?)", [
                    ("wait-dead", "stale", thread, dead),
                    ("wait-live", "live", thread, live),
                    *(("wait-dead", f"task-{index}", other_thread, dead) for index in range(codex.READ_BATCH)),
                ])
            worker = SimpleNamespace(state=state, context=context, wire=SimpleNamespace(identity=lambda: wire))

            with state.read() as db:
                assert db.execute("PRAGMA query_only").fetchone()[0] == 1
                held, stale = codex_wait.inspect_waits(state, db, thread)
                assert held == {"live"} and set(stale) == {dead}
                assert db.execute("SELECT count(*) FROM host_wait").fetchone()[0] == codex.READ_BATCH + 2

            codex.Codex._tick(worker, thread)
            with state.read() as db:
                assert [row[0] for row in db.execute("SELECT task_id FROM host_wait ORDER BY rowid")] == ["stale", "live"]

            codex.Codex._tick(worker, thread)
            with state.read() as db:
                assert [row[0] for row in db.execute("SELECT task_id FROM host_wait")] == ["live"]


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
        [(claim,)] = eventually(lambda: db_read(lab, """
            SELECT delivery_claim_json FROM host_event JOIN host_subscription USING(ticket)
            WHERE operation_id=? AND event_key='completed'
        """, (task["operation_id"],)), bool)
        assert claim is None and queue.events("enqueue") == []
        if disconnect:
            waiter.kill()
    finally:
        release.touch()
    if not disconnect:
        head = waiter.receive_call(request)
        assert head["prompt_terminal"] is bool(seconds)
        if seconds:
            def consumed():
                return db_read(lab, """
                    SELECT consumption_json FROM host_event JOIN host_subscription USING(ticket)
                    WHERE operation_id=? AND event_key='completed'
                """, (task["operation_id"],))

            [(proof,)] = eventually(consumed, lambda rows: rows and rows[0][0])
            assert json.loads(proof)["frame_bytes"] == waiter.wire_size(request)
            assert db_read(lab, "SELECT connection_id FROM host_wait") == []
            owner.close()
            assert queue.events("enqueue") == []
            return
    reminder = queue.enqueued()
    [pending] = _notification(owner, reminder)["pending"]
    assert pending["operation_id"] == task["operation_id"] and pending["prompt_terminal"] is True
    assert db_read(lab, "SELECT connection_id FROM host_wait") == []
    if disconnect:
        assert not list((lab.root / "locks").glob("host-wait-*.lock"))


def test_phase3_claude_hook_falls_back_when_owner_has_unprojected_range_update(lab):
    from contract.test_hosts import _claude_claims, _claude_dispatch, _hook_event
    from fixtures.hosts.interaction_wire import assert_original_read, bash_input, permission, prefix, waiting

    start, session = prefix(lab, "kimi")
    old = {"command": "printf old", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", [*start, *permission(session, old), {"gate": "send-conflicting-update"},
                            bash_input(session, dict(old, command="printf different")), {"gate": "stay-open"}])
    arm, env = _cut_env(lab)
    owner = lab.serve_legacy("--claude-hook-wake", "--kimi-permission-mode", "default",
                      env=env, client_name="claude-code")
    task, payload = _claude_dispatch(lab, owner)
    _, before = waiting(owner, task["task_id"], "permission")
    assert before["permission_review"]["status"] == "ready"
    path, offset = _tip(lab, task["task_id"])
    paused = lab.directory / "claude-update-durable"
    release = lab.directory / "claude-project-update"
    _arm_cut(arm, "hold_after_fsync", path, offset, paused, release=str(release))
    try:
        lab.peers.release("kimi", "send-conflicting-update")
        eventually(paused.exists, bool)
        assert path.stat().st_size > offset
        event = _hook_event(lab, payload)
        assert event["ref"]["request_id"] == before["request_id"], event
        assert "permission" not in event
        assert_original_read(event, event["ref"])
        [claim] = _claude_claims(lab, task).values()
        assert claim["fallback_reason"] == "journal_tail_unverified"
        assert claim["review_generation"] == before["generation"] and claim["review_status"] == "ready"
    finally:
        release.touch()
    after = eventually(lambda: _head(owner, task["task_id"]).get("pending_requests", []),
                       lambda rows: bool(rows) and rows[0]["generation"] > before["generation"]
                       and rows[0]["permission_review"]["status"] == "review_required"
                       and rows[0]["permission_review"].get("reason") not in {
                           "native_projection_pending", "permission_review_pending",
                       })
    assert after[0]["generation"] > before["generation"]


def test_phase3_claude_hook_falls_back_when_projected_tail_is_unavailable(lab):
    from contract.test_hosts import _claude_claims, _claude_dispatch, _hook_event, _known_event
    from fixtures.hosts.interaction_wire import assert_original_read, permission, prefix, waiting

    startup, session = prefix(lab, "kimi")
    args = {"command": "printf '蓝色🙂'", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", [*startup, *permission(session, args), {"gate": "stay-pending"}])
    mcp = lab.serve_legacy("--claude-hook-wake", "--kimi-permission-mode", "default", client_name="claude-code")
    dispatch, payload = _claude_dispatch(lab, mcp)
    head, pending = waiting(mcp, dispatch["task_id"], "permission")
    assert pending["permission_review"]["status"] == "ready"
    path, offset = _tip(lab, dispatch["task_id"])
    assert path.stat().st_size == offset
    held = path.rename(lab.directory / "held-native-tail")
    try:
        event = _hook_event(lab, payload)
    finally:
        held.rename(path)
    _known_event(event, head, kind="needs_interaction", request=pending)
    assert "permission" not in event
    assert_original_read(event, head)
    [claim] = _claude_claims(lab, dispatch).values()
    assert claim["fallback_reason"] == "journal_tail_unverified"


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
from chancery.tasks import TaskService

call = TaskService.call

def omit_stop_reason(self, tool, args, audit):
    body = call(self, tool, args, audit)
    if tool == "tasks":
        body["tasks"][0].pop("stop_reason")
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
    [(output,)] = eventually(lambda: db_read(lab, """
        SELECT output_json FROM call_audit WHERE tool='tasks' AND published_seq IS NOT NULL
    """), bool)
    audit = json.loads(output)
    assert audit["flushed"] and audit["bytes_written"] == mcp.wire_size(rpc_id)
    assert "host_observations" not in audit
    assert db_read(lab, "SELECT consumption_json FROM host_event WHERE event_key='completed'") == [(None,)]


@pytest.mark.parametrize("section", ["diagnostics", "observation"])
def test_codex_observation_end_without_recorded_time_does_not_consume(lab, section):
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
from chancery.tasks import TaskService

call = TaskService.call

def omit_observation_time(self, tool, args, audit):
    body = call(self, tool, args, audit)
    if tool == "result" and body["source"] in ("diagnostics", "observation"):
        details = json.loads(body["text"])
        item = details["diagnostics"][0] if body["source"] == "diagnostics" else details
        item["observation_end_basis"]["local_end"].pop("recorded_at")
        text = dumps(details)
        body.update(text=text, next_offset=len(text), total_characters=len(text), snapshot_sha256=digest(text))
    return body

TaskService.call = omit_observation_time
"""
    mcp = _patched_serve(lab, patch, "--codex-desktop-notify", "--codex-queue-binary", str(queue.binary),
                         ready=False, env=queue.env)
    mcp.start({"name": "codex-mcp-client", "version": "0.0.0"}, "2024-11-05")
    queue.idle("initial-idle")
    task = _dispatch(mcp, lab, key=f"missing-observation-time-{section}")
    _disconnect_kimi_without_exit_proof(lab, mcp, task)
    _ended_observation(mcp, task["task_id"])
    queue.enqueued()
    request = mcp.begin_call("result", task_id=task["task_id"], section=section, meta={"threadId": CODEX_THREAD})
    body = mcp.receive_call(request)
    assert body["offset"] == 0 and body["eof"] is True
    details = json.loads(body["text"])
    item = details["diagnostics"][0] if section == "diagnostics" else details
    assert "recorded_at" not in item["observation_end_basis"]["local_end"]
    _, _, audit = _read_audit(lab, mcp, request)
    assert "host_observations" not in audit
    assert db_read(lab, "SELECT consumption_json FROM host_event WHERE event_key='observation_ended'") == [(None,)]


def test_phase3_codex_consumption_checks_default_ceiling_and_skips_published_audit_history(lab):
    from chancery.hosts import codex
    from chancery.state import State
    from contract.test_hosts import CODEX_THREAD, _Queue, _dispatch
    from fixtures.hosts.interaction_wire import prefix, terminal_steps

    queue = _Queue(lab, "direct")
    start, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*start, *terminal_steps(session, "complete")])
    mcp = queue.serve()
    task = _dispatch(mcp, lab, key="indexed-audit")
    queue.enqueued()
    mcp.close()
    state = State(lab.root)
    try:
        with state.write() as db:
            [event] = db.execute("SELECT ticket,event_key,event_revision FROM host_event").fetchall()
            assert event["event_key"] == "completed"
            seq = db.execute("SELECT MAX(published_seq) FROM call_audit").fetchone()[0]
            stream = {"client_meta": {"threadId": CODEX_THREAD}, "client_info": {"name": "codex-mcp-client"}}
            insert = """
                INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,timing_json,output_json)
                VALUES(?,?,'fixture',?,'{}',?)
            """
            db.executemany(insert, ((f"old-unrelated-{i}", seq+i, "info", "{}") for i in range(1, 2001)))
            ceiling = codex.CODEX_CEILING_BYTES
            good = {**stream, "flushed": True, "is_error": False, "frame_bytes": ceiling, "bytes_written": ceiling,
                    "host_observations": [list(event)]}
            db.execute(insert, ("confirmed-read", seq+2001, "wait", json.dumps(good)))
            rejected = {
                "oversized": {"frame_bytes": ceiling + 1, "bytes_written": ceiling + 1},
                "unflushed": {"flushed": False},
                "short-write": {"bytes_written": ceiling - 1},
                "tool-error": {"is_error": True},
                "no-thread": {"client_meta": {}},
            }
            for number, (revision, changes) in enumerate(rejected.items(), start=seq+2002):
                db.execute("""
                    INSERT INTO host_event(ticket,event_key,event_revision,orig_ref_json,observed_json)
                    SELECT ticket,event_key,?,orig_ref_json,observed_json FROM host_event
                    WHERE ticket=? AND event_revision=?
                """, (revision, event["ticket"], event["event_revision"]))
                bad = {**good, **changes, "host_observations": [[event["ticket"], event["event_key"], revision]]}
                db.execute(insert, (revision, number, "wait", json.dumps(bad)))
            assert codex._verify_read_batch(db)
            consumption = dict(db.execute("""
                SELECT e.event_revision,e.consumption_json FROM host_event e JOIN host_subscription s USING(ticket)
                WHERE operation_id=?
            """, (task["operation_id"],)))
            proof = json.loads(consumption.pop(event["event_revision"]))
            assert proof["invocation_id"] == "confirmed-read" and proof["frame_bytes"] == ceiling
            assert consumption == dict.fromkeys(rejected)

        # A second worker must share the frontier and spend bounded work despite old audits.
        with state.write() as db:
            steps = []
            db.set_progress_handler(lambda: steps.append(1) or 0, 25)
            assert codex._verify_read_batch(db)
            db.set_progress_handler(None, 0)
            assert len(steps) < 20, f"empty increment consumed at least {25 * len(steps)} SQLite VM steps"
    finally:
        state.close()


# Phase 3 API boundaries.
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

    assert mcp.receive_call(cancel)["delivery"]["write_status"] == "written"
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
                lab, "SELECT rpc_id_json,published_seq,invocation_id FROM call_audit WHERE published_seq IS NOT NULL",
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
stdio.OUTPUT_LIMITS["control"] = (32, 1_600)
original = stdio.HostBroker.decorate

def expand(self, call, body):
    body = original(self, call, body)
    return {**body, "padding": "x" * 2_000} if call.tool == "cancel" else body

stdio.HostBroker.decorate = expand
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
stdio.OUTPUT_LIMITS["control"] = (32, 1_600)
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
    assert receipt["request_key"] == "first" and receipt["action_id"]
    assert receipt["this_call_may_have_sent"] is True
    replay = mcp.dispatch("kimi")
    assert replay["code"] == "response_too_large" and replay["replayed"]
    assert replay["request_key"] == receipt["request_key"]
    assert replay.get("action_id") == receipt["action_id"]
    assert replay["this_call_may_have_sent"] is False
    task = receipt["task_id"]
    _, pending = waiting(mcp, task, "permission")
    choice = mcp.call("respond", **pending["permission_review"]["respond_args"], option_id="approve_once")
    assert choice["code"] == "response_too_large"
    assert choice["request_id"] == pending["request_id"] and choice["action_id"]
    assert choice["this_call_may_have_sent"] is True
    assert choice["delivery"]["write_status"] == "written"
    assert choice["delivery"]["phase"] in {"sent", "confirmed"}
    settled(mcp, task)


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
    assert timing["ingress_ms"] >= 100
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
    args = {**review["respond_args"], "option_id": "approve_once"}
    answer = mcp.call("respond", **args)
    assert review["status"] == "review_required", review
    assert answer["code"] == "permission_review_required" and not answer["this_call_may_have_sent"], answer
    delivered = mcp.call("respond", task_id=task, request_id=pending["request_id"], option_id="reject")
    assert "code" not in delivered, delivered
    settled(mcp, task)
    decisions = [row["result"]["outcome"]["optionId"] for row in lab.peers.received("kimi")
                 if "outcome" in row.get("result", {})]
    assert decisions == ["reject"]


def test_cancel_after_outbound_journal_preserves_zero_write_when_terminal_arrives(lab):
    session = native_session("dsh")
    arm, env = _cut_env(lab)
    witness, release = [lab.directory / name for name in ("cancel-append-held", "cancel-append-release")]
    mcp, task = _start(lab, "dsh", chunk("dsh", session, "finished"),
        {"gate": "terminal-before-cancel-write"}, native_result("first", stopReason="end_turn"),
        {"gate": "stay-open"}, serve=lambda: lab.serve(env=env))
    lab.peers.wait_gate("dsh", "terminal-before-cancel-write")
    original = eventually(lambda: _head(mcp, task), lambda head: head["answer_characters"] == 8)
    journal, offset = _tip(lab, task)
    _arm_cut(arm, "hold_after_fsync", journal, offset, witness, release=str(release))
    call = mcp.begin_call("cancel", task_id=task)
    eventually(witness.exists, bool)
    try:
        lab.peers.release("dsh", "terminal-before-cancel-write")
        lab.peers.wait_gate("dsh", "stay-open")
        observed = eventually(lambda: _head(mcp, task),
                              lambda head: head["projection"]["pending_record_count"] == 1)
        assert not observed["prompt_terminal"]
    finally:
        release.touch()
    receipt = mcp.receive_call(call)
    assert receipt["delivery"]["write_status"] == "not_written", receipt
    assert not lab.peers.received("dsh", method="session/cancel")
    assert settled(mcp, task)["turn_id"] == original["turn_id"]
    [saved], = db_read(lab, "SELECT receipt_json FROM action WHERE action_id=?", (receipt["action_id"],))
    reason = json.loads(saved)["write_error"]
    assert reason["origin"] == "native_prompt_terminal_received"
    assert reason["raw_error"]["native_record_ref"]["seq"] > 0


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
    if cut == "before-queue" and paused.exists() and message == {updated["send"]!r}:
        hold(framing, enqueue)
    return report(self, raw, message, context)

transport.select = SimpleNamespace(POLLIN=select.POLLIN, POLLOUT=select.POLLOUT, poll=Poll)
transport.Transport.send = fault_send
transport.Transport._report_frame = fault_report
"""
    mcp = _patched_serve(lab, patch, "--kimi-permission-mode", "default")
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    head, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    assert review["status"] == "ready"
    args = {"task_id": task, "request_id": pending["request_id"], "option_id": option_id}
    if option_id != "reject":
        args["review_sha256"] = review["review_sha256"]
    call = mcp.begin_call("respond", **args)
    try:
        eventually(paused.exists, bool)
        lab.peers.release("kimi", "late-update")
        if cut == "before-queue":
            eventually(framing.exists, bool)
            status = _head(mcp, task)
            waited = mcp.call("wait", task_id=task, seconds=0)
            assert waited["wait_timed_out"] is True
            for head_during_update in (status, waited):
                assert head_during_update["projection"]["pending_record_count"] == 0
                [current] = head_during_update["pending_requests"]
                assert current["request_id"] == pending["request_id"]
                pending_review = current["permission_review"]
                assert pending_review["status"] == "review_required"
                assert pending_review["reason"] == "native_projection_pending"
                assert "respond_args" not in pending_review
        else:
            eventually(lambda: _head(mcp, task)["projection"]["pending_record_count"], lambda count: count == 1)
        proceed.touch()
        result = mcp.receive_call(call)
    finally:
        proceed.touch()
        enqueue.touch()

    if option_id == "reject":
        assert_receipt(result, head, pending)
        assert json.loads(written.read_bytes()) == final_option["recv"]
    else:
        no_send(result, "permission_changed")
        assert not written.exists()
        assert not [row for row in lab.peers.received("kimi") if "result" in row]
        [(phase, receipt)] = db_read(lab, "SELECT phase,receipt_json FROM action WHERE action_id=?", (result["action_id"],))
        assert phase == "not_sent" and json.loads(receipt)["write_status"] == "not_written"
        fresh = eventually(lambda: _head(mcp, task),
                           lambda value: any(item["generation"] > pending["generation"]
                                             and item["permission_review"].get("latest_native_frontier") is not None
                                             for item in value.get("pending_requests", [])))
        [current] = fresh["pending_requests"]
        assert current["request_id"] == pending["request_id"]
        new_review = current["permission_review"]
        assert new_review["review_sha256"] != review["review_sha256"]
        if changes_scope:
            assert new_review["status"] == "review_required" and new_review["reason"] == "scope_changed_after_request"
            next_args = {"task_id": task, "request_id": current["request_id"], "option_id": final_id}
        else:
            assert new_review["status"] == "ready"
            next_args = {**new_review["respond_args"], "option_id": final_id}
        retried = mcp.call("respond", **next_args)
        assert_receipt(retried, fresh, current)
        assert retried["action_id"] == result["action_id"] and retried["delivery"]["attempt_no"] == 2
        replay = mcp.call("respond", **next_args)
        assert replay["replayed"] and replay["action_id"] == result["action_id"]
        if changes_scope:
            no_send(mcp.call("respond", **args), "binding_mismatch")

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
        raise NativeError("Injected unavailable write receipt", write_status="unknown")
    return send(self, raw, **kwargs)

Transport.send = uncertain_reply
"""
    mcp = _patched_serve(lab, patch, "--kimi-permission-mode", "default")
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    _, pending = waiting(mcp, task, "permission")
    first = mcp.call("respond", **pending["permission_review"]["respond_args"], option_id="approve_once")
    assert first["delivery"]["phase"] == "unknown" and first["delivery"]["write_status"] == "unknown"
    no_send(mcp.call("respond", task_id=task, request_id=pending["request_id"], option_id="reject"), "binding_mismatch")
    assert db_read(lab, "SELECT phase,attempt_no FROM action WHERE action_id=?", (first["action_id"],)) == [("unknown", 1)]


def test_status_keeps_known_permission_identity_during_unconsumed_update(lab):
    from fixtures.hosts.interaction_wire import bash_input, permission, selected, waiting

    session = native_session("kimi")
    arm, env = _cut_env(lab)
    witness, release = [lab.directory / name for name in ("update-append-held", "update-append-release")]
    args = {"command": "printf original", "cwd": str(lab.workspace)}
    mcp, task = _start(lab, "kimi", *permission(session, args),
        {"gate": "change-permission"}, bash_input(session, {**args, "command": "printf changed"}), selected(0, "reject"),
        chunk("kimi", session, "declined"), native_result("first", stopReason="end_turn"),
        serve=lambda: lab.serve_legacy("--kimi-permission-mode", "default", env=env))
    start, original = waiting(mcp, task, "permission")
    assert original["permission_review"]["status"] == "ready"
    journal, offset = _tip(lab, task)
    _arm_cut(arm, "hold_after_fsync", journal, offset, witness, release=str(release))
    lab.peers.release("kimi", "change-permission")
    eventually(witness.exists, bool)
    try:
        head = _head(mcp, task)
        assert head["projection"]["pending_record_count"] == 1
        assert head["state"] == "waiting_for_approval", head
        [pending] = head["pending_requests"]
        assert head["turn_id"] == start["turn_id"] and pending["request_id"] == original["request_id"]
        assert pending["native_record_ref"] == original["native_record_ref"]
        review = pending["permission_review"]
        assert review["status"] == "review_required" and review["reason"] == "native_projection_pending"
        assert "scope" not in review and "respond_args" not in review
    finally:
        release.touch()
    eventually(lambda: _head(mcp, task), lambda value: not value["projection"]["pending_record_count"])
    mcp.call("respond", task_id=task, request_id=original["request_id"], option_id="reject")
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
    assert head["answer_attribution"] == page["answer_attribution"] == {
        "state": "limited", "complete": True, "final_separated": False,
        "reason": "native_final_message_marker_unavailable",
    }
    assert pages(mcp, "result", task_id=task, turn_id=first["turn_id"])[1] == "original answer"
    [original, resumed] = details(mcp, task, "turns")["turns"]
    assert resumed["connection_id"] != original["connection_id"]
    assert resumed["native_binding"]["previous_turn_id"] == first["turn_id"]
    retained = _retained(lab, task, lambda msg:
        msg.get("params", {}).get("update", {}).get("content", {}).get("text", "").startswith("unlabelled"), count=2)
    for raw, _ in retained:
        assert (raw["operation_id"], raw["turn_id"]) == (second["operation_id"], head["turn_id"]), raw
        assert raw["assignment_basis"] == "native_order"
        assert raw["receive_window"]["previous_turn_id"] is None
        assert raw["receive_window"]["turn_id"] == head["turn_id"]
        assert "previous_stop_reason" not in raw["receive_window"]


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
    assert mcp.call("cancel", task_id=task)["delivery"]["write_status"] == "written"
    first = settled(mcp, task, stop="cancelled")
    assert first["native_stop_confirmed"]
    retired(lab, mcp, task)
    second = accepted(_followup(mcp, task), "kimi")
    lab.peers.wait_gate("kimi", "end-followup", connection=2)
    active = eventually(lambda: _head(mcp, task), lambda head: head["answer_characters"] == len(tail + body))
    assert active["operation_id"] == second["operation_id"] and not active["prompt_terminal"]
    page, text = pages(mcp, "result", task_id=task)
    assert text == tail + body
    assert "answer_attribution" not in active and "answer_attribution" not in page

    records = {frame["params"]["update"]["content"]["text"]: raw for raw, frame in _retained(
        lab, task, lambda msg: msg.get("params", {}).get("update", {}).get("content", {}).get("text")
        in (early, tail, body), count=3)}
    assert records[early]["turn_id"] is None and records[early]["receive_window"] is None
    assert records[early]["assignment_basis"] == "startup"
    assert records[early]["seq"] < records[tail]["seq"]
    for fragment in (tail, body):
        raw = records[fragment]
        assert (raw["operation_id"], raw["turn_id"]) == (second["operation_id"], active["turn_id"])
        assert raw["connection_id"] == records[early]["connection_id"]
        assert _disposition(lab, task, raw) == [("answer_update",)]

    lab.peers.release("kimi", "end-followup", connection=2)
    ended = settled(mcp, task)
    assert ended["state"] == "completed"
    assert ended["answer_attribution"]["complete"] is True
    assert ended["answer_attribution"]["final_separated"] is False
    historical, original = pages(mcp, "result", task_id=task, turn_id=first["turn_id"])
    assert original == "first answer" and historical["answer_attribution"] == first["answer_attribution"]
    assert historical["answer_attribution"]["complete"] is False
    assert historical["answer_attribution"]["final_separated"] is False


def test_mixed_wait_preserves_each_last_observation_when_final_poll_expires(lab):
    patch = """
from threading import local
from time import monotonic
from chancery.tasks import TaskService, reads
thread_clock = local()
init, wait, await_change = TaskService.__init__, TaskService.wait, TaskService._await_change
snapshot, head = reads.mixed_snapshot, reads.WaitHeads.head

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
def patched_snapshot(*args, **kwargs):
    thread_clock.passes += 1
    return snapshot(*args, **kwargs)
def patched_head(*args, **kwargs):
    result = head(*args, **kwargs)
    if getattr(thread_clock, "active", False) and thread_clock.passes == 2:
        thread_clock.now = 2
    return result
TaskService.__init__, TaskService.wait, TaskService._await_change = patched_init, patched_wait, patched_change
reads.mixed_snapshot, reads.WaitHeads.head = patched_snapshot, patched_head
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
        ready = eventually(lambda: _head(mcp, task), lambda body: body["acceptance"] == "native_prompt_sent")
        refs.append({key: ready[key] for key in ("task_id", "operation_id", "turn_id")})
    group = mcp.call("wait", tasks=refs, seconds=1)
    assert group["wait_timed_out"] and not group["unknown"], group
    assert [item["task_id"] for item in group["in_flight"]] == [ref["task_id"] for ref in refs]


@pytest.mark.parametrize("stage", ["native_journal", "projection"])
def test_slow_native_observer_identifies_the_actual_blocked_worker(lab, stage):
    import time

    arm, release, entered = [lab.directory / name for name in ("slow-arm", "slow-release", "slow-entered")]
    patch = f"""
from pathlib import Path
import time
from chancery.state.journal import Journal
from chancery.tasks.projection import Projection
arm, release, entered = map(Path, ({str(arm)!r}, {str(release)!r}, {str(entered)!r}))
before_append, before_apply = Journal.append, Projection.apply
def stalled_native_write(original, self, *args, **kwargs):
    if arm.is_file() and not entered.is_file():
        entered.touch()
        deadline = time.monotonic() + 5
        while not release.is_file() and time.monotonic() < deadline:
            time.sleep(.02)
    return original(self, *args, **kwargs)
if {stage!r} == "native_journal":
    Journal.append = lambda self, *a, **k: stalled_native_write(before_append, self, *a, **k)
else:
    Projection.apply = lambda self, *a, **k: stalled_native_write(before_apply, self, *a, **k)
"""
    session = native_session("dsh")
    mcp, task = _start(lab, "dsh", {"gate": "before-native-stall"}, chunk("dsh", session, "test"),
        {"gate": "before-settlement"}, native_result("first", stopReason="end_turn"),
        serve=lambda: _patched_serve(lab, patch))
    lab.peers.wait_gate("dsh", "before-native-stall")
    eventually(lambda: _head(mcp, task), lambda head: head["acceptance"] == "native_prompt_sent")
    arm.touch()
    lab.peers.release("dsh", "before-native-stall")
    eventually(entered.exists, bool)
    try:
        time.sleep(1.25)
        live = details(mcp, task, "projection")
        evidence = live.get("slow_native", {}).get(stage)
        assert evidence and evidence["elapsed_ms"] >= 1000, live
        assert evidence["thread"].startswith("chancery-task-")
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
    patch = f"""
import json
from pathlib import Path
from threading import Thread
from time import sleep
from chancery.api import audit, stdio

if hasattr(audit, "AUDIT_LIMITS"):
    audit.AUDIT_LIMITS.update(query=8, rejected=96)
capacity_file = Path({str(capacity_file)!r})
control_started = Path({str(control_started)!r})
run, call, decorate = stdio.Server.run, stdio.Server._call, stdio.HostBroker.decorate

def watch(self, *args, **kwargs):
    def observe():
        while not self._stop.is_set():
            state = self.snapshot()
            if "audit" not in state:
                state["legacy_audit_ready"] = self.audit._queue.qsize()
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
        audit_call.record_host_reply(None, [("ticket", "completed:turn", "revision")])
    return decorate(self, audit_call, body)

stdio.Server.run = watch
stdio.Server._call = mark_control
stdio.HostBroker.decorate = host_read
"""
    session = native_session("dsh")
    mcp, task = _start(lab, "dsh", native_recv("session/cancel", {"sessionId": session}),
                       native_result("first", stopReason="cancelled"), serve=lambda: _patched_serve(lab, patch))
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv"
                       and event["message"].get("method") == "session/prompt")
    eventually(lambda: db_read(lab, "SELECT published_seq FROM call_audit WHERE tool='dispatch'"),
               lambda rows: rows and rows[0][0] is not None)

    def snapshot():
        return json.loads(capacity_file.read_text()) if capacity_file.exists() else {}

    with closing(sqlite3.connect(lab.root / "store" / "state.sqlite3", isolation_level=None)) as db:
        db.execute("""
            CREATE TRIGGER fail_host_read_publication BEFORE INSERT ON call_audit
            WHEN json_extract(NEW.output_json,'$.is_error')=0 AND
              (json_extract(NEW.rpc_id_json,'$')='host-read' OR json_extract(NEW.rpc_id_json,'$') LIKE 'pressure-%')
            BEGIN SELECT RAISE(ABORT, 'accepted read audit publication fails'); END
        """)
        db.execute("BEGIN IMMEDIATE")
        try:
            assert mcp.call("status", task_id=task, rpc_id="host-read")["task_id"] == task
            replies = [mcp.call("status", task_id=task, rpc_id=f"pressure-{n}") for n in range(79)]
            busy = [reply for reply in replies if reply.get("code") == "server_busy"]
            queued = snapshot()
            if "legacy_audit_ready" in queued:
                queued = eventually(snapshot, lambda data: data.get("legacy_audit_ready", 0) >= 79)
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
        assert receipt["delivery"]["write_status"] == "written"
        retried = eventually(snapshot, lambda state: state["audit"]["retrying"] == 8)["audit"]
        assert retried["capacity"]["query"]["count"] == retried["retrying"]
        db.execute("DROP TRIGGER fail_host_read_publication")

    def row(rpc_id):
        return db_read(lab, "SELECT output_json FROM call_audit WHERE rpc_id_json=? AND published_seq IS NOT NULL",
                       (json.dumps(rpc_id),))

    read = json.loads(eventually(lambda: row("host-read"), bool)[0][0])
    assert read["flushed"] and read["host_observations"] == [["ticket", "completed:turn", "revision"]]
    assert read["audit_errors"][0]["stage"] == "publish"
    control = json.loads(eventually(lambda: row("control"), bool)[0][0])
    assert control["admitted"] and control["action_id"] == receipt["action_id"]
    assert control["delivery"]["write_status"] == "written"
    eventually(lambda: db_read(lab, """
        SELECT count(*) FROM call_audit WHERE published_seq IS NOT NULL
        AND (json_extract(rpc_id_json,'$')='host-read' OR json_extract(rpc_id_json,'$') LIKE 'pressure-%')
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

audit.AUDIT_LIMITS.update(query=1, rejected=1)
release = Event()
publish, shutdown = audit.AuditLog._publish_ready, stdio.Server._shutdown

def hold_publication(self, first):
    release.wait()
    return publish(self, first)

def drain(self):
    release.set()
    return shutdown(self)

audit.AuditLog._publish_ready = hold_publication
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
