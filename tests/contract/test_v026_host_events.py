"""The public receipt, native hook, and original read must describe the same operation."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
import os
from shutil import copy2
from uuid import uuid4

import pytest

from chancery.api.stdio import _tool_body
from chancery.hosts import CODEX_CEILING_BYTES, claude_liveness, events
from chancery.state import State
from chancery.state.v026 import OperationRef
from chancery.tasks.records import set_outcome
from fixtures.hosts.interaction_wire import (
    assert_interaction_hint, assert_original_read, callback, permission, prefix, reply, terminal_steps, until, update,
    waiting,
)
from tests.contract.mcp_cases import db_read, pages, plan_acp_resume, prompt, ref, retired
from tests.contract.test_hosts import CODEX_THREAD, OTHER_THREAD, _Queue, _dispatch, _notification, _queue_args
from tests.contract.test_v024_codex_callbacks import callbacks, reply_args, verify_wire_reply
from tests.contract.test_v025_hosts import ClaudeHooks
from tests.contract.test_v026_agy_respond import _recorded, _start
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from tests.contract.v024_cases import connect, dispatch_args
from tests.contract.v024_codex_cases import final_turn, opening, successful_plan
from tests.peers.codex_frames import agent_message_steps, callback_step, turn_steps
from tests.peers.control import BINARIES, startup_steps
from tests.unit.codex_service_cases import child_probe


@pytest.mark.parametrize(("provider", "with_env"), [
    ("codex", True), ("kimi", True), ("dsh", True), ("kimi", False),
])
def test_claude_project_hook_receipt_matches_inline_completion(lab, provider, with_env):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    if provider == "codex":
        plan = successful_plan(lab)
    else:
        startup, native = prefix(lab, provider)
        plan = [*startup, *terminal_steps(native, "offline answer")]
    lab.peers.plan(provider, plan)
    env = {"CLAUDE_CODE_SESSION_ID": session} if with_env else None
    mcp = connect(lab, "--claude-hook-wake", env=env, codex=provider == "codex")
    receipt, payload = hooks.call(mcp, "dispatch", dispatch_args(lab, provider, "project-wake"),
                                  session, "toolu_project_wake")
    [event] = hooks.deliveries(hooks.start_watch(payload))
    assert event["event"] == "completed" and event["ref"]["operation_id"] == receipt["operation_id"]
    assert 'section="configuration"' in event["hint"] and "unknown" in event["hint"]
    notice = receipt["notification"]
    assert (notice["mode"], notice["bound"], notice["can_end_turn"]) == ("event_wake", True, True)
    assert {"completed", "failed", "start_failed", "start_unconfirmed", "observation_ended",
            "needs_interaction", "stuck", "progress"} == set(notice["events"])
    [(bound, operation)] = db_read(lab, """
        SELECT host_session,operation_id FROM v026_subscription WHERE ticket=? AND state='active'
    """, (notice["ticket"],))
    assert (bound, operation) == (session, receipt["operation_id"])
    assert db_read(lab, """
        SELECT e.kind,d.state FROM v026_event e JOIN v026_delivery d USING(event_id)
        WHERE d.ticket=? AND e.operation_id=?
    """, (notice["ticket"], receipt["operation_id"])) == [("completed", "host_received")]
    wait = mcp.call("wait", **notice["read"]["arguments"])
    [original] = wait["completed"]
    assert original["operation_id"] == event["ref"]["operation_id"] and original["prompt_terminal"]
    assert 'section="configuration"' in original["hint"] and "unknown" in original["hint"]
    single = mcp.call("wait", task_id=original["task_id"], seconds=0)
    assert single["hint"] == original["hint"]
    if not with_env:
        assert mcp.call("tasks", scope="mine")["scope_basis"] == "connection"


@pytest.mark.parametrize("proof", ["missing", "different"])
def test_claude_project_hook_receipt_requires_matching_session_proof(lab, proof):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    startup, native = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, *terminal_steps(native, "offline answer")])
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    if proof == "different":
        receipt, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, "kimi", "missing-proof"),
                                str(uuid4()), "toolu_missing_proof")
    else:
        receipt = mcp.dispatch("kimi", key="missing-proof")
    assert receipt["notification"]["mode"] == "wait_only"
    assert not receipt["notification"]["bound"] and not receipt["notification"]["can_end_turn"]


@pytest.mark.parametrize("host", ["claude", "codex"])
@pytest.mark.parametrize(("failure", "expected", "prompt_terminal"), [
    ("session/new", "start_failed", False),
    ("session/prompt", "failed", True),
])
def test_native_rpc_failure_uses_the_original_event_class(lab, host, failure, expected, prompt_terminal):
    error = {"send": {"error": {"code": -32603, "message": "offline native RPC error"}}}
    if failure == "session/new":
        plan = startup_steps("kimi", lab.workspace, negotiate=False)
        capture = next(step["capture_id"] for step in plan if step.get("recv", {}).get("method") == failure)
        plan = plan[:next(i for i, step in enumerate(plan) if step.get("reply_to") == capture)]
    else:
        plan, _ = prefix(lab, "kimi")
        capture = next(step["capture_id"] for step in plan if step.get("recv", {}).get("method") == failure)
    lab.peers.plan("kimi", [*plan, {**error, "reply_to": capture}])
    if host == "claude":
        hooks, session = ClaudeHooks(lab), str(uuid4())
        mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
        receipt, payload = hooks.call(mcp, "dispatch", dispatch_args(lab, "kimi", "rpc-failure"),
                                      session, "toolu_rpc_failure")
        [event] = hooks.deliveries(hooks.start_watch(payload))
    else:
        queue = _Queue(lab, "direct")
        mcp = queue.serve()
        receipt = _dispatch(mcp, lab, key="rpc-failure")
        [event] = _notification(mcp, queue.enqueued())["pending"]
    assert event["event"] == expected and event["prompt_terminal"] is prompt_terminal, event
    assert event.get("ref", event)["operation_id"] == receipt["operation_id"]
    assert expected in receipt["notification"]["events"]
    current = mcp.call("status", task_id=receipt["task_id"])
    assert current["operation_id"] == receipt["operation_id"] and current["prompt_terminal"] is prompt_terminal
    assert current["write_status"] == ("written" if prompt_terminal else "not_written")
    assert len(lab.peers.received("kimi", method="session/prompt")) == int(prompt_terminal)
    assert db_read(lab, "SELECT kind FROM v026_event WHERE operation_id=?", (receipt["operation_id"],)) == [(expected,)]


def test_claude_agy_endpoint_failure_retains_native_terminal_separately(lab, enable_agy):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    prompt, update_frame, terminal = [frame["message"] for frame in _recorded("agy-endpoint-error")]
    native = prompt["params"]["sessionId"]
    lab.peers.plan("agy", [*_start(lab, native),
                           {"recv": {"method": "session/prompt", "params": {"sessionId": native}},
                            "capture_id": "prompt"},
                           {"send": update_frame}, {"send": {"result": terminal["result"]}, "reply_to": "prompt"}])
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    receipt, payload = hooks.call(mcp, "dispatch", dispatch_args(lab, "agy", "endpoint", model="gemini-4-neon"),
                                  session, "toolu_agy_endpoint")
    [event] = hooks.deliveries(hooks.start_watch(payload))
    assert event["ref"]["operation_id"] == receipt["operation_id"]
    assert event["event"] == "completed" and event["business_state"] == "unknown"
    assert event["terminal_kind"] == "native_stop" and event["stop_reason"] == "end_turn"
    assert event["prompt_terminal"] is True and event["final"] is False
    assert event["business_outcome"]["reason"] == "endpoint_warning_unverified"
    assert "generating and executing" not in str(event)


def _codex_receipt_dispatch(lab, mcp, provider, key, *, connection=1):
    if provider == "agy":
        session = f"offline-agy-{connection}"
        startup = [*_start(lab, session), prompt(session, "first-prompt")]
        settings = {"model": "gemini-4-neon"}
    else:
        startup, session = prefix(lab, provider, connection=connection)
        settings = {}
    lab.peers.plan(provider, [*startup, *terminal_steps(session, "offline answer")], connection=connection)
    return mcp.call("dispatch", **dispatch_args(lab, provider, key, **settings), meta={"threadId": CODEX_THREAD})


def _codex_wait_from_receipt(mcp, receipt):
    read = receipt["notification"]["read"]
    assert read["tool"] == "wait"
    return until(lambda: mcp.call("wait", **read["arguments"]), lambda view: view["completed"],
                 description="the original operation was not readable")["completed"]


def _assert_codex_stop_unobserved(lab, receipt):
    notice = receipt["notification"]
    assert (notice["mode"], notice["bound"], notice["can_end_turn"]) == ("event_wake", True, False), notice
    assert notice["reason"] == "hook_stop_unobserved"
    assert db_read(lab, "SELECT state,operation_id FROM v026_subscription WHERE ticket=?",
                   (notice["ticket"],)) == [("active", receipt["operation_id"])]


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_codex_prompt_hook_alone_does_not_authorize_ending_the_turn(lab, enable_agy, provider):
    queue = _Queue(lab, "direct")
    mcp = queue.serve("--agy-binary", BINARIES["agy"], idle=False)
    queue.start("prompt-hook-only")
    assert db_read(lab, "SELECT turn_id,phase FROM codex_turn") == [("prompt-hook-only", "busy")]
    first = _codex_receipt_dispatch(lab, mcp, provider, "before-stop")
    assert first["completion_notification"]["reason"] == "awaiting_turn_completion"
    _assert_codex_stop_unobserved(lab, first)
    [original] = _codex_wait_from_receipt(mcp, first)
    assert original["operation_id"] == first["operation_id"] and original["prompt_terminal"]

    # No Stop is needed on the original busy thread to prove the installation.
    queue.idle("first-stop", thread=OTHER_THREAD)
    later = _codex_receipt_dispatch(lab, mcp, provider, "after-stop", connection=2)
    notice = later["notification"]
    assert (notice["mode"], notice["bound"], notice["can_end_turn"]) == ("event_wake", True, True), notice
    assert notice["reason"] == "awaiting_turn_completion"
    _codex_wait_from_receipt(mcp, later)
    event = _notification(mcp, queue.stop("prompt-hook-only"))
    assert {item["operation_id"] for item in event["pending"]} == {
        first["operation_id"], later["operation_id"],
    }


def test_codex_followup_requires_stop_from_the_same_home_and_installation(lab, monkeypatch):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("followup-original")
    queue.idle("different-home", thread=OTHER_THREAD, env={"CODEX_HOME": str(lab.directory / "other-home")})
    alternate = lab.directory / "other-installation" / "chancery"
    alternate.parent.mkdir()
    copy2(lab.command, alternate)
    with monkeypatch.context() as patch:
        patch.setattr(lab, "command", alternate)
        queue.idle("different-installation", thread=OTHER_THREAD)
    queue.start("interrupted", thread=OTHER_THREAD)
    interruption = queue.hook("Interrupt", "interrupted", thread=OTHER_THREAD)
    assert (interruption.returncode, interruption.stdout, interruption.stderr) == (0, "", "")
    subagent = queue.hook("Stop", "interrupted", thread=OTHER_THREAD, stop_hook_active=False, agent_type="worker")
    assert (subagent.returncode, subagent.stdout, subagent.stderr) == (0, "", "")

    first = _codex_receipt_dispatch(lab, mcp, "kimi", "first-dispatch")
    _codex_wait_from_receipt(mcp, first)
    task = first["task_id"]
    retired(lab, mcp, task)
    session = "offline-kimi-1"

    def followup(connection, key):
        plan_acp_resume(lab, "kimi", session, [prompt(session, "followup"),
                        *terminal_steps(session, "offline followup", binding="followup")], connection=connection)
        return mcp.call("followup", task_id=task, instruction=key, request_key=key, meta={"threadId": CODEX_THREAD})

    before = followup(2, "first-followup")
    _assert_codex_stop_unobserved(lab, before)
    _codex_wait_from_receipt(mcp, before)
    retired(lab, mcp, task, epoch=2)
    assert queue.stop("stop-on-another-thread", thread=str(uuid4())) is None
    assert mcp.close() == 0
    mcp = queue.serve(idle=False)
    after = followup(3, "second-followup")
    assert after["notification"]["can_end_turn"] is True, after["notification"]
    [original] = _codex_wait_from_receipt(mcp, after)
    assert original["operation_id"] == after["operation_id"] and original["prompt_terminal"]


def test_codex_stop_uses_the_original_periodic_and_quiet_events(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("original")
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, update(session, "agent_message_chunk", content={"type": "text", "text": "offline activity"}),
        {"gate": "finish"}, *terminal_steps(session, "offline final answer"),
    ])
    receipt = mcp.call("dispatch", **dispatch_args(lab, "kimi", "codex-quiet", progress_interval_seconds=300),
                       meta={"threadId": CODEX_THREAD})
    lab.peers.wait_gate("kimi", "finish")
    task, operation = receipt["task_id"], receipt["operation_id"]
    until(lambda: mcp.call("status", task_id=task), lambda row: row.get("native_start_evidence") is not None,
          description="offline activity not saved")
    old = (datetime.now(UTC) - timedelta(seconds=1801)).isoformat()
    with closing(State(lab.root)) as state, state.write() as db:
        db.execute("UPDATE operation SET accepted_at=? WHERE operation_id=?", (old, operation))
        db.execute("""UPDATE turn SET outcome_json=json_set(outcome_json,'$.wake_activity.stamp',?)
                      WHERE operation_id=?""", (old, operation))
    notice = queue.stop("original")
    assert notice is not None, "no Codex Stop notification for due progress and quiet"
    view = _notification(mcp, notice)
    assert {event["event"] for event in view["pending"]} == {"progress", "stuck"}
    assert all(event["operation_id"] == operation for event in view["pending"])
    assert queue.stop("original", continued=True) is None
    lab.peers.release("kimi", "finish")


@pytest.mark.parametrize("kind", ["question", "permission"])
def test_codex_stop_read_keeps_the_request_at_the_json_rpc_ceiling(lab, kind):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("request-ceiling")
    startup, session = prefix(lab, "kimi")
    if kind == "question":
        requests = [callback(0, "elicitation/create", session, toolCallId="form", mode="form",
                             message="请选择", requestedSchema={"type": "object", "properties": {}})]
    else:
        requests = permission(session, {"command": "printf fixture-only"})
    lab.peers.plan("kimi", [*startup, *requests, {"gate": "finish"}, *terminal_steps(session, "done")])
    label = "待" * 40
    metadata = {"threadId": CODEX_THREAD}
    receipt = mcp.call("dispatch", **dispatch_args(lab, "kimi", "first-request-ceiling", label=label), meta=metadata)
    head, request = waiting(mcp, receipt["task_id"], kind)
    diagnostics = [
        {"code": "native_turn_settings_read_failed", "method": "thread/read", "count": 2, "affects_execution": False},
        {"code": "progress_unavailable", "count": 1},
    ]
    with closing(State(lab.root)) as state, state.write() as db:
        db.execute("UPDATE turn SET outcome_json=json_set(outcome_json, '$.progress_diagnostics', json(?)) WHERE turn_id=?",
                   (json.dumps(diagnostics), head["turn_id"]))
    notice = queue.stop("request-ceiling")
    assert notice is not None
    arguments = _queue_args(notice)
    first_id = mcp.begin_call("wait", **arguments, meta=metadata, rpc_id="first")
    first = mcp.receive_call(first_id)
    [original] = first["pending"]
    assert original["kind"] == kind and len(original["diagnostic_summary"]) == 2
    assert original["prompt_terminal"] is original["final"] is False
    assert original["ref"] == ref(head)
    for delta in (-1, 0, 1):
        padding = CODEX_CEILING_BYTES + delta - mcp.wire_size(first_id)
        ident = first_id + "界" * (padding // 3) + "x" * (padding % 3)
        mcp.capture_wire(ident)
        rpc = mcp.begin_call("wait", **arguments, meta=metadata, rpc_id=ident)
        body = mcp.receive_call(rpc)
        frame = mcp.raw_frame(rpc)
        [event] = body["pending"]
        assert "next_read" not in body and frame.endswith(b"\n") and len(frame) <= CODEX_CEILING_BYTES
        assert ref(event) == ref(head) and event["kind"] == kind and event["request_id"] == request["request_id"]
        assert event["generation"] == request["generation"]
        assert event["ref"] == ref(head) and event["prompt_terminal"] is event["final"] is False
        assert event["read"] == {"tool": "wait", "arguments": {"tasks": [ref(head)], "seconds": 0}}
        assert_interaction_hint(event)
        assert b"fixture-only" not in frame
        if delta <= 0:
            assert event == original and len(frame) == CODEX_CEILING_BYTES + delta
        else:
            assert event["details_truncated"] and len(event["diagnostics"]) == 2 and "label" not in event

    reference = {key: original[key] for key in (
        "task_id", "operation_id", "turn_id", "event", "ref", "read", "prompt_terminal", "final",
        "kind", "request_id", "generation",
    )}
    short = "按 read 核对原问题。" if kind == "question" else "按 read 核对原权限。"
    for cell in (reference, {**reference, "hint": short}, {**reference, "hint": original["hint"]}):
        expected_page = {**first, "pending": [cell]}
        padding = CODEX_CEILING_BYTES - len(_tool_body("band", expected_page, False))
        ident = "band" + "界" * (padding // 3) + "x" * (padding % 3)
        mcp.capture_wire(ident)
        rpc = mcp.begin_call("wait", **arguments, meta=metadata, rpc_id=ident)
        cropped = mcp.receive_call(rpc)
        assert cropped == expected_page
        frame = mcp.raw_frame(rpc)
        assert frame.endswith(b"\n") and len(frame) == CODEX_CEILING_BYTES
    lab.peers.release("kimi", "finish")


def test_codex_cropped_completion_can_read_the_original_configuration(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("configuration-ceiling")
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, *terminal_steps(session, "offline result")])
    receipt = _dispatch(mcp, lab, key="configuration-ceiling")
    head = until(lambda: mcp.call("status", task_id=receipt["task_id"]), lambda row: row["prompt_terminal"],
                 description="original turn did not finish")
    notice = queue.stop("configuration-ceiling")
    assert notice is not None
    rpc = mcp.begin_call("wait", **_queue_args(notice), meta={"threadId": CODEX_THREAD}, rpc_id="界" * 10300)
    [completed] = mcp.receive_call(rpc)["pending"]
    assert mcp.wire_size(rpc) <= CODEX_CEILING_BYTES
    assert completed["details_truncated"] and completed["event"] == "completed" and ref(completed) == ref(head)
    assert "turn_configuration" not in completed and "turn_configuration.effective.fields.<字段>" in completed["hint"]
    page, text = pages(mcp, "result", task_id=completed["task_id"], turn_id=completed["turn_id"],
                       section="configuration", limit=256)
    assert ref(page) == ref(head)
    outcome = json.loads(text)["turn_configuration"]["effective"]["fields"]
    assert all(ref(field["binding"]) == ref(head) for field in outcome.values())


@pytest.mark.parametrize("frontier", ["durable", "partial"])
def test_codex_wait_pins_original_read_while_native_evidence_is_unprojected(lab, frontier):
    held, released = lab.directory / "durable-evidence", lab.directory / "apply-evidence"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.codex_controller import CodexController

        received = CodexController._after_received_record
        def hold_projection(self, raw):
            received(self, raw)
            if raw.get("method") == "item/agentMessage/delta" and not Path({str(held)!r}).exists():
                Path({str(held)!r}).touch()
                deadline = monotonic() + 5
                while not Path({str(released)!r}).exists() and monotonic() < deadline:
                    sleep(.005)
                assert Path({str(released)!r}).exists()
        CodexController._after_received_record = hold_projection
    """) if frontier == "durable" else None
    question, answer = callbacks(lab, "question")
    activity = agent_message_steps(text="离线过程", phase="commentary")
    if frontier == "partial":
        line = json.dumps(activity[1]["send"], ensure_ascii=False) + "\n"
        cut = line.index('"params"')
        activity[1:2] = [{"gate": "before-prefix"}, {"raw": line[:cut]},
                         {"gate": "finish-prefix"}, {"raw": line[cut:]}]
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *question, {"gate": "record"},
        *activity, {"recv": {"id": 0, "result": answer}},
        *final_turn(lab, text="original answer"),
    ])
    mcp = connect(lab, codex=True, env=env)
    task = mcp.dispatch("codex")
    before, request = waiting(mcp, task["task_id"], "question")
    assert_interaction_hint(before)
    lab.peers.wait_gate("codex", "record")
    lab.peers.release("codex", "record")
    try:
        if frontier == "durable":
            until(held.exists, bool, description="native record was not held after its durable receipt")
        else:
            # The preceding complete item/started frame publishes last_activity_at.
            # Let it settle before measuring the revision caused by the partial frame.
            lab.peers.wait_gate("codex", "before-prefix")
            activity_at = before.get("progress", {}).get("last_activity_at")
            before = until(lambda: mcp.call("status", task_id=task["task_id"]),
                           lambda body: bool(body.get("pending_requests"))
                           and body.get("progress", {}).get("last_activity_at") not in (None, activity_at),
                           description="complete frame was not projected before the partial frame")
            lab.peers.release("codex", "before-prefix")
            lab.peers.wait_gate("codex", "finish-prefix")
        head = until(lambda: mcp.call("status", task_id=task["task_id"]),
                     lambda body: body.get("pending_requests_limitation") == "native_projection_pending"
                     and bool(body["projection"]["pending_record_count"]) == (frontier == "durable"),
                     description="native pending evidence did not change request readiness")
        assert ref(head) == ref(before)
        assert head["revision"] != before["revision"]
        changed = mcp.call("status", task_id=task["task_id"], since_revision=before["revision"])
        assert not changed.get("unchanged") and changed["revision"] == head["revision"]
        assert changed["pending_requests_limitation"] == "native_projection_pending"
        single = mcp.call("wait", task_id=task["task_id"], seconds=0)
        conditional = mcp.call("wait", task_id=task["task_id"], since_revision=before["revision"], seconds=0)
        mixed = mcp.call("wait", tasks=[ref(before)], seconds=0)
        assert single["wait_timed_out"] and mixed["wait_timed_out"] and not mixed["needs_interaction"]
        assert not conditional["wait_timed_out"] and conditional["revision"] == head["revision"]
        [in_flight] = mixed["in_flight"]
        for item in (single, conditional, in_flight):
            assert item["pending_requests_limitation"] == "native_projection_pending"
            assert_original_read(item, head)
    finally:
        if frontier == "durable":
            released.touch()
        else:
            lab.peers.release("codex", "finish-prefix")
    after, current = waiting(mcp, task["task_id"], "question")
    assert ref(after) == ref(before) and current["request_id"] == request["request_id"]
    assert_interaction_hint(after)
    reply = mcp.call("respond", **reply_args(current, task, "question", answer))
    assert reply["delivery"]["write_status"] == "written"
    until(lambda: mcp.call("status", task_id=task["task_id"]), lambda row: row["prompt_terminal"],
          description="original prompted response did not settle")
    verify_wire_reply(lab, 0, answer)


@pytest.mark.parametrize("channel", [
    "dsh-watch", "dsh-schedule", "claude-rewake", "claude-catchup", "codex-stop", "codex-context",
])
def test_half_frame_reminders_only_read_the_original_operation(lab, channel):
    startup, session = prefix(lab, "kimi")
    form = callback(0, "elicitation/create", session, mode="form", toolCallId="form", message="请选择",
                    requestedSchema={"type": "object", "properties": {}})
    wire = json.dumps(form["send"], ensure_ascii=False) + "\n"
    cut = wire.index('"params"')
    expected = reply(0, action="accept", content={})
    lab.peers.plan("kimi", [
        *startup, form, {"gate": "start-split"}, {"raw": wire[:cut]}, {"gate": "finish-split"},
        {"raw": wire[cut:]}, expected, *terminal_steps(session, "original answer"),
    ])
    host, transport = channel.split("-")
    if host == "claude":
        host_session = str(uuid4())
        hooks = ClaudeHooks(lab)
        mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": host_session})
        receipt, hook_payload = hooks.call(mcp, "dispatch", dispatch_args(lab, "kimi", "half-frame"),
                                           host_session, "toolu_half_frame")
    elif host == "codex":
        queue = _Queue(lab, "direct")
        mcp = queue.serve(idle=transport == "context")
        if transport == "stop":
            queue.start("half-frame")
        receipt = _dispatch(mcp, lab, key="half-frame")
    else:
        flags = ("--dsh-web-scheduled-check",) if transport == "schedule" else ()
        mcp = connect(lab, *flags, family=host)
        receipt = mcp.dispatch("kimi", progress_interval_seconds=300)
    task = receipt["task_id"]
    before, request = waiting(mcp, task, "question")
    lab.peers.release("kimi", "start-split")
    lab.peers.wait_gate("kimi", "finish-split")
    partial = until(
        lambda: mcp.call("status", task_id=task),
        lambda head: head.get("pending_requests_limitation") == "native_projection_pending"
        and head["projection"]["pending_record_count"] == 0,
        description="half-frame did not block the current request",
    )
    try:
        if channel == "dsh-watch":
            process = lab.cli(*_watch_argv(receipt)[1:], env=_watch_env("dsh", "offline-dsh"))
            assert process.returncode == 0 and len(process.stdout.encode("utf-8")) <= 1024
            event = json.loads(process.stdout)
            assert set(event["read"]["arguments"]) == {"notification_id", "seconds"}
            readback = mcp.call("wait", **event["read"]["arguments"])
            assert not readback["superseded"] and readback["generation"] == request["generation"]
            assert readback["pending_requests_limitation"] == "native_projection_pending"
            assert_original_read(readback, before)
        elif channel == "dsh-schedule":
            event = mcp.call("wait", **receipt["notification"]["read"]["arguments"])
            assert event["pending_requests_limitation"] == "native_projection_pending"
        elif channel == "claude-rewake":
            [event] = hooks.deliveries(hooks.start_watch(hook_payload))
        elif channel == "claude-catchup":
            with closing(State(lab.root)) as state, claude_liveness.lease(state, receipt["claude_wakeup"]["ticket"]) as fd:
                assert fd is not None and os.pwrite(fd, uuid4().bytes, 0) == 16
            [hook] = hooks.matching("UserPromptSubmit", "")
            process = hooks.launch(hook, {"hook_event_name": "UserPromptSubmit", "session_id": host_session})
            assert process.wait(timeout=5) == 0 and process.stderr.read() == b""
            event = json.loads(json.loads(process.stdout.read())["hookSpecificOutput"]["additionalContext"])
        elif channel == "codex-stop":
            notice = queue.stop("half-frame")
            [event] = _notification(mcp, notice)["pending"]
            assert event["pending_requests_limitation"] == "native_projection_pending"
        else:
            marker = queue.enqueued()["message"]
            assert "respond" not in marker
            context = queue.start("half-frame-context", prompt=marker)
            [event] = context["events"]

        assert event["event"] == "needs_interaction" and event["kind"] == "question"
        identity = event.get("ref", event)
        assert ref(identity) == ref(partial)
        assert event.get("request_id", identity.get("request_id")) == request["request_id"]
        assert event["generation"] == request["generation"]
        if channel == "dsh-watch":
            assert event["read"]["tool"] == "wait" and "respond" not in event["hint"]
        else:
            assert_original_read(event, partial)
        assert not [row for row in lab.peers.received("kimi") if "result" in row]
    finally:
        lab.peers.release("kimi", "finish-split")

    after, pending = waiting(mcp, task, "question")
    assert ref(after) == ref(before) and pending["request_id"] == request["request_id"]
    assert "action" in after["hint"] and "content" in after["hint"]
    outcome = mcp.call("respond", task_id=task, request_id=pending["request_id"], content={})
    assert outcome["delivery"]["write_status"] == "written"
    until(lambda: mcp.call("status", task_id=task), lambda head: head["prompt_terminal"],
          description="authorised original reply did not settle")
    assert [row for row in lab.peers.received("kimi") if "result" in row] == [expected["recv"]]


@pytest.mark.parametrize("provider", ["codex", "kimi", "dsh", "agy"])
def test_actionable_diagnostic_has_its_own_event_with_recent_activity_and_no_interval(lab, enable_agy, provider):
    steps = [*opening(lab), *turn_steps(), {"gate": "finish"}, *final_turn(lab)] if provider == "codex" else None
    if provider != "codex":
        if provider == "agy":
            session = "offline-agy-diagnostic"
            steps = [*_start(lab, session), {"recv": {"method": "session/prompt"}, "capture_id": "first-prompt"}]
        else:
            steps, session = prefix(lab, provider)
        steps += [update(session, "agent_message_chunk", content={"type": "text", "text": "recent activity"}),
                  {"gate": "finish"}, *terminal_steps(session, "offline answer")]
    lab.peers.plan(provider, steps)
    mcp = connect(lab, codex=provider == "codex")
    selection = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = mcp.dispatch(provider, **selection)
    assert "code" not in receipt, receipt
    lab.peers.wait_gate(provider, "finish")
    head = until(lambda: mcp.call("status", task_id=receipt["task_id"]),
                 lambda row: row.get("native_start_evidence"), description="original turn was not started")
    op = OperationRef(provider, head["task_id"], head["operation_id"])
    at = datetime.now(UTC)
    stamp = (at - timedelta(seconds=1)).isoformat()
    tables = ("codex_operation", "codex_task_turn") if provider == "codex" else ("operation", "turn")
    code = "native_callback_id_conflict" if provider == "codex" else "native_callback_conflict"
    method = "item/commandExecution/requestApproval" if provider == "codex" else "session/request_permission"
    diagnostic = {"code": code, "method": method, "operation_id": op.operation_id, "turn_id": head["turn_id"],
                  "native_record_ref": {"seq": 21}}
    try:
        with closing(State(lab.root)) as state:
            with state.write() as db:
                db.execute(f"UPDATE {tables[0]} SET accepted_at=? WHERE operation_id=?",
                           ((at - timedelta(minutes=6)).isoformat(), op.operation_id))
                db.execute(f"""
                    UPDATE {tables[1]} SET outcome_json=json_set(outcome_json,
                        '$.progress.last_activity_at',?,'$.wake_activity.stamp',?)
                    WHERE turn_id=?
                """, (stamp, stamp, head["turn_id"]))
                if provider == "codex":
                    db.execute("""
                        UPDATE codex_task_turn SET outcome_json=json_set(outcome_json,'$.progress_diagnostics',json(?))
                        WHERE turn_id=?
                    """, ('[{"code":"native_payload_unrecognized","method":"thread/read","affects_execution":false,"count":2},'
                          '{"code":"native_payload_unrecognized","method":"thread/turns/list","affects_execution":false,"count":3}]',
                          head["turn_id"]))
                assert list(events.current(db, state.state_root_id, op, at=at)) == []
                if provider == "codex":
                    progress = events.reminder_turn_fields(db, {**ref(head), "event": "progress"}, provider=provider)
                    assert {row.get("method"): row["count"] for row in progress["diagnostic_summary"]} == {
                        "thread/read": 2, "thread/turns/list": 3,
                    }
                set_outcome(db, op.operation_id, provider=provider, diagnostic=diagnostic)
                set_outcome(db, op.operation_id, provider=provider, diagnostic=diagnostic)
            with state.read() as db:
                [event] = events.current(db, state.state_root_id, op, at=at)
                item = events.reminder_item(db, event)
                assert ref(item) == ref(head) and item["event"] == "needs_interaction" and item["kind"] == "diagnostic"
                assert "request_id" not in item and item["prompt_terminal"] is False
                assert any(row["code"] == code and row["method"] == method for row in item["diagnostic_summary"])
                if provider == "codex":
                    assert {row["method"]: row["count"] for row in item["diagnostic_summary"]
                            if row["code"] == "native_payload_unrecognized"} == {"thread/read": 2, "thread/turns/list": 3}
    finally:
        lab.peers.release(provider, "finish")
    assert mcp.close() == 0


def test_codex_stop_delivers_native_callback_conflict_once_without_progress_schedule(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("original")
    startup, session = prefix(lab, "kimi")
    conflict = permission(session, {"command": "printf original"}, identity=17)
    changed = permission(session, {"command": "printf changed"}, identity=17)[-1]
    lab.peers.plan("kimi", [*startup, *conflict, changed, {"gate": "finish"}, *terminal_steps(session, "offline answer")])
    receipt = _dispatch(mcp, lab, key="live-conflict")
    task = receipt["task_id"]
    lab.peers.wait_gate("kimi", "finish")
    head = until(lambda: mcp.call("status", task_id=task),
                 lambda row: (row.get("diagnostic") or {}).get("origin") == "native_callback_conflict",
                 description="native conflict was not saved")
    try:
        notice = queue.stop("original")
        assert notice is not None, "no standalone notification for a native callback conflict"
        [item] = _notification(mcp, notice)["pending"]
        assert ref(item) == ref(head) and item["kind"] == "diagnostic"
        assert item["diagnostic_summary"][0]["code"] == "native_callback_conflict"
        assert queue.stop("original", continued=True) is None
    finally:
        lab.peers.release("kimi", "finish")
    assert mcp.close() == 0


def test_claude_delivers_native_codex_callback_conflict_and_then_completion(lab):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    first = callback_step("command-original", workspace=lab.workspace, rpc_id=17)
    changed = callback_step("command-original", workspace=lab.workspace, rpc_id=17)
    changed["send"]["params"]["command"] = "printf changed"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), first, changed,
                             {"gate": "finish"}, *final_turn(lab)])
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session}, codex=True)
    receipt, payload = hooks.call(mcp, "dispatch", dispatch_args(lab, "codex", "codex-conflict"),
                                  session, "toolu_codex_conflict")
    lab.peers.wait_gate("codex", "finish")
    head = until(lambda: mcp.call("status", task_id=receipt["task_id"]),
                 lambda row: (row.get("diagnostic") or {}).get("code") == "native_callback_id_conflict",
                 description="the Codex callback conflict was not saved")
    try:
        [event] = hooks.deliveries(hooks.start_watch(payload))
        assert event["ref"] == ref(head) and event["event"] == "needs_interaction"
        assert event["kind"] == "diagnostic" and event["prompt_terminal"] is False
        assert event["read"]["arguments"]["tasks"] == [ref(head)]
        assert {"severity": "error", "code": "native_callback_id_conflict", "count": 1,
                "method": first["send"]["method"]} in event["diagnostics"]
    finally:
        lab.peers.release("codex", "finish")
    stop = {"hook_event_name": "Stop", "session_id": session, "cwd": str(lab.workspace)}
    [done] = hooks.deliveries(hooks.start_watch(stop))
    assert done["event"] == "completed" and done["ref"] == ref(head) and done["prompt_terminal"] is True
    assert hooks.deliveries(hooks.start_watch(stop)) == []
    assert mcp.close() == 0


def test_claude_consumes_a_saved_terminal_after_the_final_flag_is_corrected(lab):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    startup, native_session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, *terminal_steps(native_session, "recorded body")])
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    receipt, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, "kimi", "legacy-final"), session, "toolu_legacy")
    task, op = receipt["task_id"], receipt["operation_id"]
    turn, = until(lambda: db_read(lab, "SELECT turn_id FROM turn WHERE operation_id=? AND terminal_kind='native_stop'",
                                  (op,)), bool, description="the original terminal was not recorded")
    with closing(State(lab.root)) as state, state.write() as db:
        sub = db.execute("SELECT * FROM host_subscription WHERE operation_id=?", (op,)).fetchone()
        (key, revision, item), = events.candidates(db, sub)
        events.save(db, sub["ticket"], [(key, revision, {**item, "final": True})])
    original = {"task_id": task, "operation_id": op, "turn_id": turn[0]}
    args = {"tasks": [original], "seconds": 0}
    reply, payload = hooks.call(mcp, "wait", args, session, "toolu_legacy_read")
    [view] = reply["completed"]
    assert ref(view) == original and view["final"] is False and view["business_outcome"]["state"] == "unknown"
    assert view["claude_wakeup"]["proofs"][0]["event_revision"] == revision
    consumers = [hook for hook in hooks.matching("PostToolUse", payload["tool_name"]) if not hook.get("asyncRewake")]
    assert consumers
    for hook in consumers:
        child = hooks.launch(hook, payload)
        assert child.wait(timeout=5) == 0, child.stderr.read()
    facts, = db_read(lab, "SELECT consumption_json FROM host_event WHERE event_key=? AND event_revision=?",
                     (key, revision))
    assert json.loads(facts[0])["source"] == "claude_hook"
    assert mcp.close() == 0


@pytest.mark.parametrize(("host", "write_status", "provider"), [
    ("claude", "not_started", "kimi"), ("claude", "not_started", "codex"), ("claude", "not_started", "agy"),
    ("codex", "not_started", "kimi"), ("codex-idle", "not_started", "kimi"),
    ("kimi", "unknown", "dsh"), ("dsh", "not_started", "kimi"), ("schedule", "not_started", "kimi"),
])
def test_original_startup_stall_is_visible_before_a_turn_exists(lab, enable_agy, monkeypatch, host, write_status, provider):
    from io import BytesIO

    from chancery.hosts.watch import WATCH_SECONDS, run_ticket
    from tests.contract.test_hosts import _child_patch
    from chancery.tasks.records import prompt_action, transition_action

    monkeypatch.setitem(WATCH_SECONDS, "dsh", .2)
    monkeypatch.setitem(WATCH_SECONDS, "kimi", .2)
    if provider == "codex":
        steps = successful_plan(lab)
        prompt_method = "turn/start"
    elif provider == "agy":
        session = "offline-agy-startup"
        steps = [*_start(lab, session), {"recv": {"method": "session/prompt"}, "capture_id": "first-prompt"},
                 *terminal_steps(session, "offline done")]
        prompt_method = "session/prompt"
    else:
        startup, session = prefix(lab, provider)
        steps = [*startup, *terminal_steps(session, "offline done")]
        prompt_method = "session/prompt"
    lab.peers.plan(provider, [{"gate": "before-launch"}, *steps])
    settings = {"progress_interval_seconds": 300} if host == "schedule" else {}
    args = dispatch_args(lab, provider, "before-first-write", **settings)
    if host == "claude":
        hooks, caller = ClaudeHooks(lab), str(uuid4())
        mcp = connect(lab, "--claude-hook-wake", codex=provider == "codex", env={"CLAUDE_CODE_SESSION_ID": caller})
        receipt, payload = hooks.call(mcp, "dispatch", args, caller, "toolu_before_first_write")
    elif host in {"codex", "codex-idle"}:
        queue = _Queue(lab, "direct")
        mcp = queue.serve(idle=host == "codex-idle")
        if host == "codex":
            queue.start("original")
        receipt = mcp.call("dispatch", **args, meta={"threadId": CODEX_THREAD})
    else:
        flags = ("--dsh-web-scheduled-check",) if host == "schedule" else ()
        mcp = connect(lab, *flags, family="dsh" if host == "schedule" else host)
        receipt = mcp.call("dispatch", **args)
    lab.peers.wait_gate(provider, "before-launch")
    task, op = receipt["task_id"], receipt["operation_id"]
    assert receipt["turn_id"] is None
    old = (datetime.now(UTC) - timedelta(minutes=19)).isoformat()
    with closing(State(lab.root)) as state:
        with state.write() as db:
            table = "codex_operation" if provider == "codex" else "operation"
            db.execute(f"UPDATE {table} SET accepted_at=? WHERE operation_id=?", (old, op))
            if write_status == "unknown":
                action = prompt_action(db, op, provider)
                transition_action(db, action, "attempting", provider=provider, write_status="unknown")
        try:
            if host == "claude":
                lab.env.update(_child_patch(lab, "from chancery.hosts import claude\nclaude.WATCH_SECONDS = .5\n"))
                [item] = hooks.deliveries(hooks.start_watch(payload))
            elif host == "codex":
                notice = queue.stop("original")
                assert notice is not None
                [item] = _notification(mcp, notice)["pending"]
            elif host == "codex-idle":
                [notice] = until(lambda: queue.events("enqueue"), bool, timeout=5,
                                 description="idle queue did not wake for the original startup")
                [item] = _notification(mcp, notice)["pending"]
            elif host == "schedule":
                item = mcp.call("wait", **receipt["notification"]["read"]["arguments"])
                assert item["scheduled_check"]["allow_reschedule"]
            else:
                output = BytesIO()
                key = "DSH_SESSION_ID" if host == "dsh" else "KIMI_CODE_SESSION_ID"
                assert run_ticket(lab.root, receipt["notification"]["ticket"], output,
                                  environ={key: "offline-startup"}) == 0
                item = json.loads(output.getvalue())
            assert item["event"] == "stuck" and item["quiet_phase"] == "waiting_start"
            assert item["write_status"] == write_status and item["prompt_terminal"] is False
            original = item.get("ref", item)
            assert original["operation_id"] == op and original.get("turn_id") is None
            expected_action = "原请求键" if write_status == "unknown" else "cancel"
            assert expected_action in item["hint"]
            status = mcp.call("status", task_id=task)
            listed = next(row for row in mcp.call("tasks")["tasks"] if row["task_id"] == task)
            [waiting] = mcp.call("wait", tasks=[{"task_id": task, "operation_id": op}], seconds=0)["in_flight"]
            for head in (status, waiting, listed):
                assert head["operation_id"] == op and head["turn_id"] is None
                assert head["write_status"] == write_status
                assert head["progress"]["waiting_start_seconds"] >= 19 * 60
            assert lab.peers.received(provider, method=prompt_method) == []
        finally:
            if write_status == "unknown":
                with state.write() as db:
                    db.execute("UPDATE action SET phase='intent',attempt_no=0,receipt_json=NULL WHERE action_id=?",
                               (action["action_id"],))
            lab.peers.release(provider, "before-launch")


def test_agy_caller_can_read_the_original_operation_from_its_wait_only_receipt(lab, enable_agy):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "before-terminal"}, *terminal_steps(session, "offline done")])
    env = child_probe(lab, """
        from chancery.hosts import agy
        agy.native_owner = lambda: None
    """)
    mcp = lab.serve(client_name="antigravity-client", client_version="v1.0.0", env=env)
    receipt = mcp.dispatch("kimi", key="agy-origin")
    channel = receipt["notification"]
    assert (channel["host"], channel["mode"], channel["bound"], channel["can_end_turn"]) == (
        "agy", "wait_only", False, False,
    )
    assert channel["reason"] == "agy_origin_unverified"
    assert channel["read"]["arguments"]["tasks"] == [
        {"task_id": receipt["task_id"], "operation_id": receipt["operation_id"]},
    ]
    lab.peers.wait_gate("kimi", "before-terminal")
    lab.peers.release("kimi", "before-terminal")
    read = channel["read"]
    complete = until(lambda: mcp.call(read["tool"], **read["arguments"]),
                     lambda value: value["completed"], description="agy fallback did not read original terminal")
    [item] = complete["completed"]
    assert item["operation_id"] == receipt["operation_id"] and item["prompt_terminal"]
