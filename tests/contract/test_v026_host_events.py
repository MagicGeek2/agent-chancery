"""The public receipt, native hook, and original read must describe the same operation."""

from datetime import UTC, datetime, timedelta
import json
from shutil import copy2
from uuid import uuid4

import pytest

from chancery.hosts import CODEX_CEILING_BYTES
from chancery.state.modeb_store import ModeBState, Ref
from fixtures.hosts.interaction_wire import (
    assert_original_read, callback, permission, prefix, reply, terminal_steps, until, update, waiting,
)
from tests.contract.mcp_cases import db_read, pages, plan_acp_resume, prompt, ref, retired
from tests.contract.test_codex_hooks import _host_turn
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
        SELECT s.session,o.operation_id FROM subscription s JOIN operation o ON o.id=s.op
        WHERE s.ticket=? AND s.state='active'
    """, (notice["ticket"],))
    assert (bound, operation) == (session, receipt["operation_id"])
    assert db_read(lab, """
        SELECT CASE d.event_key WHEN 'answer_final' THEN 'completed' ELSE d.event_key END,d.state
        FROM delivery d JOIN subscription s ON s.id=d.sub JOIN operation o ON o.id=d.op
        WHERE s.ticket=? AND o.operation_id=? AND d.state='host_received'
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
    assert db_read(lab, """
        SELECT d.event_key FROM delivery d JOIN operation o ON o.id=d.op
        WHERE o.operation_id=? AND d.state='event'
    """, (receipt["operation_id"],)) == [(expected,)]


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
    assert event["terminal_kind"] == "completed" and event["stop_reason"] == "end_turn"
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
    assert db_read(lab, """
        SELECT s.state,o.operation_id FROM subscription s JOIN operation o ON o.id=s.op WHERE s.ticket=?
    """, (notice["ticket"],)) == [("active", receipt["operation_id"])]


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_codex_prompt_hook_alone_does_not_authorize_ending_the_turn(lab, enable_agy, provider):
    queue = _Queue(lab, "direct")
    mcp = queue.serve("--agy-binary", BINARIES["agy"], idle=False)
    queue.start("prompt-hook-only")
    assert _host_turn(lab) == ("prompt-hook-only", "busy")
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
    operation = receipt["operation_id"]
    old = int((datetime.now(UTC) - timedelta(seconds=1801)).timestamp() * 1_000_000)
    with ModeBState.open(lab.root) as state, state.write() as tx:
        tx._db.execute("UPDATE operation SET accepted_us=? WHERE operation_id=?", (old, operation))
        row = tx._db.execute("""
            UPDATE turn SET progress=json_set(progress,'$.activity.observed_us',?)
            WHERE op=(SELECT id FROM operation WHERE operation_id=?)
            AND json_extract(progress,'$.activity.phase')='model' RETURNING turn_id
        """, (old, operation)).fetchone()
        assert row is not None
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
    notice = queue.stop("request-ceiling")
    assert notice is not None
    arguments = _queue_args(notice)

    def read(ident):
        mcp.capture_wire(ident)
        rpc = mcp.begin_call("wait", **arguments, meta=metadata, rpc_id=ident)
        body = mcp.receive_call(rpc)
        [event] = body["pending"] + body["processed"]
        return event, mcp.raw_frame(rpc)

    original, frame = read("first")
    assert original["kind"] == kind and not original["prompt_terminal"] and not original["final"]
    assert original["ref"] == ref(head)
    for delta in (-1, 0, 1):
        padding = CODEX_CEILING_BYTES + delta - len(frame)
        ident = "first" + "界" * (padding // 3) + "x" * (padding % 3)
        event, encoded = read(ident)
        assert encoded.endswith(b"\n") and len(encoded) <= CODEX_CEILING_BYTES
        assert event["ref"] == ref(head) and event["kind"] == kind
        assert event["request_id"] == request["request_id"] and event["generation"] == request["generation"]
        assert event["prompt_terminal"] is event["final"] is False
        assert event["read"] == {"tool": "wait", "arguments": {"tasks": [ref(head)], "seconds": 0}}
        assert b"fixture-only" not in encoded and "respond_args" not in event
        if delta <= 0:
            assert event == original and len(encoded) == CODEX_CEILING_BYTES + delta
        else:
            assert event["details_truncated"] and "label" not in event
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
    assert completed["details_truncated"] and completed["event"] == "completed" and completed["ref"] == ref(head)
    assert "turn_configuration" not in completed and "turn_configuration.effective.fields.<字段>" in completed["hint"]
    page, text = pages(mcp, "result", task_id=completed["ref"]["task_id"], turn_id=completed["ref"]["turn_id"],
                       section="configuration", limit=256)
    assert ref(page) == ref(head)
    configuration = json.loads(text)
    assert configuration["effective"] == head["configuration"]["effective"]
    assert configuration["session_id"] == session


@pytest.mark.parametrize("frontier", ["durable", "partial"])
def test_codex_wait_pins_original_read_while_native_evidence_is_unprojected(lab, frontier):
    held, released = lab.directory / "durable-evidence", lab.directory / "apply-evidence"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.codex import CodexDriver

        receive = CodexDriver._turn_notification
        def hold_projection(self, method, params, turn, record):
            if method == "item/agentMessage/delta" and not Path({str(held)!r}).exists():
                Path({str(held)!r}).touch()
                deadline = monotonic() + 5
                while not Path({str(released)!r}).exists() and monotonic() < deadline:
                    sleep(.005)
                assert Path({str(released)!r}).exists()
            return receive(self, method, params, turn, record)
        CodexDriver._turn_notification = hold_projection
    """) if frontier == "durable" else None
    question, answer = callbacks(lab, "question")
    activity = agent_message_steps(text="离线过程", phase="commentary")
    if frontier == "partial":
        line = json.dumps(activity[1]["send"], ensure_ascii=False, separators=(",", ":")) + "\n"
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
    assert request["respondable"] and request["request_read"]["arguments"]["request_id"] == request["request_id"]
    lab.peers.wait_gate("codex", "record")
    lab.peers.release("codex", "record")
    try:
        if frontier == "durable":
            until(held.exists, bool, description="native record was not held after its durable receipt")
        else:
            # The preceding complete item/started frame publishes last_activity_at.
            # Let it settle before measuring the revision caused by the partial frame.
            lab.peers.wait_gate("codex", "before-prefix")
            through_seq = before["progress"]["through_seq"]
            before = until(lambda: mcp.call("status", task_id=task["task_id"]),
                           lambda body: bool(body.get("pending_requests"))
                           and body["progress"]["through_seq"] > through_seq,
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
    assert current["respondable"] and current["request_read"] == request["request_read"]
    reply = mcp.call("respond", **reply_args(current, task, "question", answer))
    assert reply["write_status"] == "written"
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
    wire = json.dumps(form["send"], ensure_ascii=False, separators=(",", ":")) + "\n"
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
            assert "respond_args" not in readback
            assert_original_read(readback, before)
        elif channel == "dsh-schedule":
            event = mcp.call("wait", **receipt["notification"]["read"]["arguments"])
        elif channel == "claude-rewake":
            [event] = hooks.deliveries(hooks.start_watch(hook_payload))
        elif channel == "claude-catchup":
            [hook] = hooks.matching("UserPromptSubmit", "")
            process = hooks.launch(hook, {"hook_event_name": "UserPromptSubmit", "session_id": host_session})
            assert process.wait(timeout=5) == 0 and process.stderr.read() == b""
            event = json.loads(json.loads(process.stdout.read())["hookSpecificOutput"]["additionalContext"])
        elif channel == "codex-stop":
            notice = queue.stop("half-frame")
            [event] = _notification(mcp, notice)["pending"]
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
        assert "respond_args" not in event and partial["pending_requests_limitation"] == "native_projection_pending"
        if channel == "dsh-watch":
            assert event["read"]["tool"] == "wait" and "respond" not in event["hint"]
        elif channel == "dsh-schedule":
            assert event["read"] == receipt["notification"]["read"]
            assert "respond" not in event.get("hint", "")
        else:
            assert_original_read(event, partial)
        assert not [row for row in lab.peers.received("kimi") if "result" in row]
    finally:
        lab.peers.release("kimi", "finish-split")

    after, pending = waiting(mcp, task, "question")
    assert ref(after) == ref(before) and pending["request_id"] == request["request_id"]
    assert "action" in after["hint"] and "content" in after["hint"]
    outcome = mcp.call("respond", task_id=task, request_id=pending["request_id"], content={})
    assert outcome["write_status"] == "written"
    until(lambda: mcp.call("status", task_id=task), lambda head: head["prompt_terminal"],
          description="authorised original reply did not settle")
    assert [row for row in lab.peers.received("kimi") if "result" in row] == [expected["recv"]]


@pytest.mark.parametrize("provider", ["codex", "kimi", "dsh", "agy"])
def test_actionable_diagnostic_has_its_own_event_with_recent_activity_and_no_interval(lab, enable_agy, provider):
    from chancery.hosts.modeb import delivery_rows, item_for
    from chancery.hosts.wake_plan import refresh_progress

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
    session_id = str(uuid4())
    hooks = ClaudeHooks(lab)
    mcp = connect(lab, "--claude-hook-wake", codex=provider == "codex", env={"CLAUDE_CODE_SESSION_ID": session_id})
    selection = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, provider, "diagnostic", **selection),
                            session_id, "toolu_standalone_diagnostic")
    assert "code" not in receipt, receipt
    lab.peers.wait_gate(provider, "finish")
    head = until(lambda: mcp.call("status", task_id=receipt["task_id"]),
                 lambda row: row.get("native_start_evidence"), description="original turn was not started")
    op = Ref(head["task_id"], head["operation_id"], head["turn_id"], provider)
    ticket = receipt["claude_wakeup"]["ticket"]
    code = "native_callback_id_conflict" if provider == "codex" else "native_callback_conflict"
    method = "item/commandExecution/requestApproval" if provider == "codex" else "session/request_permission"
    evidence = {"reason": code, "source_ref": {"method": method, "seq": 21}}
    try:
        with ModeBState.open(lab.root) as state:
            refresh_progress(state, ticket)
            with state.read() as db:
                assert delivery_rows(db, ticket=ticket) == []
            with state.write() as tx:
                assert state.notification_store.publish_event(tx, op, "diagnostic", "native-callback-conflict", evidence)
                assert not state.notification_store.publish_event(tx, op, "diagnostic", "native-callback-conflict", evidence)
            with state.read() as db:
                [event] = delivery_rows(db, ticket=ticket)
                item = item_for(event)
                assert ref(item) == ref(head) and item["event"] == "needs_interaction" and item["kind"] == "diagnostic"
                assert "request_id" not in item and item["prompt_terminal"] is False
                assert any(row["code"] == code and row["method"] == method for row in item["diagnostic_summary"])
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


def test_claude_consumes_an_original_terminal_with_unverified_answer(lab):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    startup, native_session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, *terminal_steps(native_session, " ")])
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    receipt, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, "kimi", "original-without-body"),
                            session, "toolu_no_final_answer")
    head = until(lambda: mcp.call("status", task_id=receipt["task_id"]), lambda row: row["prompt_terminal"],
                 description="the original terminal was not recorded")
    original = ref(head)
    ticket = receipt["claude_wakeup"]["ticket"]
    [(revision,)] = db_read(lab, """
        SELECT d.revision FROM delivery d JOIN subscription s ON s.id=d.sub
        WHERE s.ticket=? AND d.event_key='completed'
    """, (ticket,))
    args = {"tasks": [original], "seconds": 0}
    reply, payload = hooks.call(mcp, "wait", args, session, "toolu_read_no_final")
    [view] = reply["completed"]
    assert ref(view) == original and not view["final"] and view["business_outcome"] == "unknown"
    assert view["claude_wakeup"]["proofs"][0]["event_revision"] == revision
    consumers = [hook for hook in hooks.matching("PostToolUse", payload["tool_name"]) if not hook.get("asyncRewake")]
    assert consumers
    for hook in consumers:
        child = hooks.launch(hook, payload)
        assert child.wait(timeout=5) == 0, child.stderr.read()
    [(state, facts)] = db_read(lab, """
        SELECT d.state,d.consumption FROM delivery d JOIN subscription s ON s.id=d.sub
        WHERE s.ticket=? AND d.event_key='completed' AND d.revision=?
    """, (ticket, revision))
    assert state == "consumed" and json.loads(facts)["invocation_id"]
    assert mcp.close() == 0


@pytest.mark.parametrize(("host", "write_status", "provider"), [
    ("claude", "not_started", "kimi"), ("claude", "not_started", "codex"), ("claude", "not_started", "agy"),
    ("codex", "not_started", "kimi"), ("codex-idle", "not_started", "kimi"),
    ("kimi", "not_started", "dsh"), ("dsh", "not_started", "kimi"), ("schedule", "not_started", "kimi"),
])
def test_original_startup_stall_is_visible_before_a_turn_exists(lab, enable_agy, monkeypatch, host, write_status, provider):
    from io import BytesIO

    from chancery.hosts.modeb_watch import WATCH_SECONDS, run_ticket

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
    old = int((datetime.now(UTC) - timedelta(minutes=19)).timestamp() * 1_000_000)
    with ModeBState.open(lab.root) as state:
        with state.write() as tx:
            tx._db.execute("UPDATE operation SET accepted_us=? WHERE operation_id=?", (old, op))
        try:
            if host == "claude":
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
            assert "cancel" in item["hint"]
            status = mcp.call("status", task_id=task)
            listed = next(row for row in mcp.call("tasks")["tasks"] if row["task_id"] == task)
            [waiting] = mcp.call("wait", tasks=[{"task_id": task, "operation_id": op}], seconds=0)["in_flight"]
            for head in (status, waiting, listed):
                assert head["operation_id"] == op and head["turn_id"] is None
                assert head["write_status"] == write_status
                assert head["progress"]["waiting_start_seconds"] >= 19 * 60
            assert lab.peers.received(provider, method=prompt_method) == []
        finally:
            lab.peers.release(provider, "before-launch")


def test_agy_caller_can_read_the_original_operation_from_its_wait_only_receipt(lab, enable_agy):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "before-terminal"}, *terminal_steps(session, "offline done")])
    owner_checked = lab.directory / "agy-checked-native-owner"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.hosts import agy

        def unknown_owner():
            Path({str(owner_checked)!r}).touch()
            return None

        agy.native_owner = unknown_owner
    """)
    mcp = lab.serve(client_name="antigravity-client", client_version="v1.0.0", env=env)
    receipt = mcp.dispatch("kimi", key="agy-origin")
    assert owner_checked.exists()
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
