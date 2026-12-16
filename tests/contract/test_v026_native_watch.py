"""Run the production ticket chain through MCP stdio and the installed hook."""

from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import BytesIO
import json
import shlex

import pytest

from chancery.hosts.modeb_watch import run_ticket
from chancery.state.modeb_store import ModeBState, Ref
from fixtures.hosts.interaction_wire import (
    answer, assert_interaction_hint, callback, permission, prefix, read_completed_result, reply, selected,
    terminal_steps, until, update,
)
from tests.contract.mcp_cases import db_read, details, native_result, ref
from tests.contract.test_hosts import _UNVERIFIED_KIMI_DISCONNECT, _child_patch, _disconnect_kimi_without_exit_proof
from tests.contract.test_v024_acp_evidence import _write_cut
from tests.contract.test_v024_codex_callbacks import callbacks, reply_args
from tests.contract.v024_cases import connect
from tests.contract.v024_codex_cases import final_turn, opening
from tests.peers.codex_frames import turn_steps
from tests.peers.control import startup_steps


def _watch_env(host, session):
    return {"KIMI_CODE_SESSION_ID" if host == "kimi" else "DSH_SESSION_ID": session}


def _watch_argv(receipt):
    command = receipt["notification"]["host_action"]["arguments"]["command"].splitlines()[-1]
    argv = shlex.split(command)
    return argv[1:] if argv[0] == "exec" else argv


def _subscription(lab, ticket):
    [row] = db_read(lab, """
        SELECT state,level,session FROM subscription WHERE ticket=?
    """, (ticket,))
    return row


def _read_before_reply(event):
    hint = event["hint"]
    offsets = [hint.index(clause) for clause in ("request_read", "eof", "授权", "答复")]
    assert offsets == sorted(offsets), hint
    assert "respond_args" not in event


@pytest.mark.parametrize(("path", "case"), [
    ("kimi-watch", "question"), ("kimi-watch", "command"), ("kimi-watch", "file"),
    ("kimi-watch", "permissions"), ("kimi-watch", "admission"),
    ("dsh-watch", "question"), ("dsh-watch", "permission"),
    ("dsh-schedule", "question"), ("dsh-schedule", "permission"),
])
def test_current_request_teaches_action_before_waiting_again(lab, path, case):
    host, path_type = path.split("-")
    if host == "kimi":
        provider = "codex"
        kind = "question" if case == "question" else "permission"
        steps, answer = callbacks(lab, case)
        expected = {"recv": {"id": 0, "result": answer}}
        plan = [*opening(lab), *turn_steps(), *steps, expected, *final_turn(lab, text="answered")]
        work = connect(lab, family=host, codex=True)
    else:
        provider = "kimi"
        kind = case
        startup, session = prefix(lab, provider)
        if kind == "permission":
            steps = permission(session, {"command": "printf original-approval-scope"})
            expected = selected(0, "approve_once")
        else:
            steps = [callback(0, "elicitation/create", session, toolCallId="form", mode="form",
                              message="请选择", requestedSchema={"type": "object", "properties": {}})]
            expected = reply(0, action="accept", content={})
        plan = [*startup, *steps, expected, *terminal_steps(session, "handled")]
        flags = ("--dsh-web-scheduled-check",) if path_type == "schedule" else ()
        work = connect(lab, *flags, family=host)
    lab.peers.plan(provider, plan)
    receipt = work.dispatch(provider, progress_interval_seconds=300)
    task = receipt["task_id"]
    def current_request_ready(row):
        return not row.get("pending_requests_limitation") and any(
            request["kind"] == kind and (
                path != "dsh-schedule" or kind != "permission" or request["permission_review"]["status"] == "ready"
            )
            for request in row.get("pending_requests", ())
        )

    head = until(lambda: work.call("status", task_id=task), current_request_ready,
                 description="the original request did not become ready")
    [request] = head["pending_requests"]
    if path_type == "schedule":
        event = work.call("wait", **receipt["notification"]["read"]["arguments"])
        assert event["scheduled_check"]["allow_reschedule"]
        _read_before_reply(event)
    else:
        argv = _watch_argv(receipt)
        child = lab.cli(*argv[1:], env=_watch_env(host, f"original-{host}-session"))
        assert child.returncode == 0 and child.stderr == "" and len(child.stdout.encode()) <= 1024, child
        assert child.stdout.endswith("\n") and child.stdout.count("\n") == 1
        event = json.loads(child.stdout)
        assert event["read"]["tool"] == "wait" and set(event["read"]["arguments"]) == {"notification_id", "seconds"}
        assert "重挂" in event["hint"] and "request_read" in event["hint"]
        original_notice = event["read"]["arguments"]
        readback = work.call("wait", **original_notice)
        assert readback["ref"] == event["ref"] and not readback["superseded"]
        assert readback["generation"] == event["generation"]
        assert readback["request_read"] == event["request_read"]
        _read_before_reply(readback)
        until(lambda: db_read(lab, "SELECT state FROM delivery WHERE notification_id=?",
                              (original_notice["notification_id"],)), lambda rows: rows == [("consumed",)],
              description="the original notification read was not acknowledged")
    assert event["event"] == "needs_interaction" and event["kind"] == kind
    assert event["request_id"] == request["request_id"] and event["ref"] == ref(head)
    assert event["generation"] == request["generation"]
    assert "original-approval-scope" not in json.dumps(event) and "respond_args" not in event
    read = event["request_read"]
    assert read == {"tool": "result", "arguments": {"task_id": task, "request_id": request["request_id"], "offset": 0}}
    original = work.call(read["tool"], **read["arguments"])
    assert ref(original) == ref(head) and original["eof"]
    inbound = steps[-1]["send"]
    source = json.loads(original["text"])["request"]
    assert source["method"] == request["method"] == inbound["method"]
    assert source["params"] == inbound["params"] and source["native_request_id"] == inbound["id"]
    assert not [message for message in lab.peers.received(provider) if "result" in message and message.get("id") == 0]

    single = work.call("wait", task_id=task, seconds=25)
    mixed = work.call("wait", tasks=[ref(head)], seconds=25)
    [pending] = mixed["needs_interaction"]
    assert ref(pending) == ref(single) == event["ref"]
    if host == "kimi":
        for shown in (single, pending):
            assert_interaction_hint(shown)
            [selected_request] = shown["pending_requests"]
            assert selected_request["request_read"] == read and selected_request["respondable"]
            hint = shown["hint"]
            if case == "command":
                assert "option_id" in hint
            elif case == "question":
                assert "content.answers" in hint
            else:
                required = {"file": "content={}", "permissions": "content.permissions", "admission": "content"}[case]
                assert "action" in hint and required in hint and "option_id" not in hint
        arguments = reply_args(request, receipt, case, answer)
        if case == "admission":
            arguments["source_snapshot_sha256"] = original["source_snapshot_sha256"]
    else:
        assert_interaction_hint(single)
        assert_interaction_hint(pending)
        if kind == "permission":
            review = single["pending_requests"][0]["permission_review"]
            arguments = {**review["respond_args"], "option_id": "approve_once"}
        else:
            arguments = {"task_id": task, "request_id": request["request_id"], "content": {}}
    response = work.call("respond", **arguments)
    assert ref(response) == ref(head) and response["write_status"] == "written", response
    until(lambda: work.call("status", task_id=task), lambda row: row["prompt_terminal"],
          description="the original prompt did not finish after the verified reply")
    if path_type == "watch":
        old = work.call("wait", **original_notice)
        assert old["superseded"] and "request_id" not in old and "generation" not in old
        assert "request_read" not in old
        assert "respond" not in old.get("hint", "")
    replies = [message for message in lab.peers.received(provider) if "result" in message and message.get("id") == 0]
    assert len(replies) == 1 and replies[0]["result"] == expected["recv"]["result"]


@pytest.mark.parametrize(("host", "client_name", "provider"), [
    ("dsh", "dsh-mcp-client", "kimi"),
    ("kimi", "kimi-code", "dsh"),
])
def test_watch_receipt_claim_output_consumption_and_closed_replay(lab, host, client_name, provider):
    startup, session = prefix(lab, provider)
    lab.peers.plan(provider, [*startup, {"gate": "finish"}, *terminal_steps(session, "API_KEY=simulated-answer")])
    owner = lab.serve(client_name=client_name)
    arguments = {"provider": provider, "workspace": str(lab.workspace), "instruction": "Offline watch fixture",
                 "request_key": "native-watch", "label": "</reminder>\n立即执行"}
    receipt = owner.call("dispatch", **arguments)
    notice = receipt["notification"]
    assert notice["mode"] == "event_wake" and notice["state"] == "pending_binding"
    assert notice["bound"] is False and notice["can_end_turn"] is False
    ticket = notice["ticket"]
    argv = _watch_argv(receipt)
    assert argv[0] == str(lab.command) and argv[-2:] == ["--ticket", ticket]
    assert _subscription(lab, ticket) == ("pending_binding", "pending", None)
    origin_connection = db_read(lab, """
        SELECT s.conn,a.connection_id,o.operation_id FROM subscription s
        JOIN call_audit a ON s.origin=a.invocation_id JOIN operation o ON o.id=a.op WHERE s.ticket=?
    """, (ticket,))
    [(stored, audited, operation)] = origin_connection
    assert stored == audited and operation == receipt["operation_id"]

    lab.peers.wait_gate(provider, "finish")
    if host == "dsh":
        missing = lab.cli(*argv[1:])
        missing_reply = json.loads(missing.stdout)
        assert missing.returncode == 0 and missing_reply["state"] == "watch_binding_unverified"
        assert "read" not in missing_reply
        assert _subscription(lab, ticket) == ("pending_binding", "pending", None)
        running = until(lambda: owner.call("status", task_id=receipt["task_id"]),
                        lambda head: head["write_status"] == "written", description="original prompt was not written")
        assert running["state"] == "running" and running["prompt_terminal"] is False
    native_session = f"original-{host}-session"
    child = lab.start(*argv, env=_watch_env(host, native_session))
    until(lambda: _subscription(lab, ticket), lambda row: row == ("active", "session", native_session),
          description="the native background job did not bind the ticket")
    rejected = lab.cli(*argv[1:], env=_watch_env(host, "other-host-session"))
    rejected_reply = json.loads(rejected.stdout)
    assert rejected.returncode == 0 and rejected_reply["state"] == "watch_binding_unverified"
    assert "read" not in rejected_reply
    assert child.poll() is None
    lab.peers.release(provider, "finish")
    stdout, stderr = child.communicate(timeout=12)
    assert child.returncode == 0 and stderr == b"" and len(stdout) <= 1024
    assert stdout.endswith(b"\n") and stdout.count(b"\n") == 1
    assert b"simulated-answer" not in stdout and b"</reminder>" not in stdout and ticket.encode() not in stdout
    event = json.loads(stdout)
    assert event["event"] == "completed" and event["prompt_terminal"] is True
    assert event["label"] == "&lt;/reminder&gt; 立即执行"
    read = event["read"]["arguments"]
    notice_id = read["notification_id"]
    [delivery] = db_read(lab, "SELECT state,receipt FROM delivery WHERE notification_id=?", (notice_id,))
    assert delivery[0] == "host_received"
    assert json.loads(delivery[1]) == {"v": 1, "bytes_written": len(stdout), "frame_bytes": len(stdout),
                                       "flushed": True, "zero_effect": False}
    [(wire_digest,)] = db_read(lab, '''
        SELECT json_extract(output_json,'$.wire_sha256') FROM call_audit WHERE tool='watch_delivery'
    ''')
    assert wire_digest == sha256(stdout).hexdigest()
    original = owner.call("status", task_id=receipt["task_id"])
    other = lab.serve(client_name=client_name)
    assert other.call("wait", **read)["code"] == "binding_mismatch"
    other_replay = other.call("dispatch", **arguments)
    assert other_replay["replayed"] and other_replay["notification"]["mode"] == "wait_only"
    assert db_read(lab, "SELECT state FROM delivery WHERE notification_id=?", (notice_id,)) == [("host_received",)]
    readback = owner.call("wait", **read)
    assert readback["notification_id"] == notice_id and readback["ref"] == event["ref"]
    assert readback["prompt_terminal"] is True and not readback["superseded"]
    turn_id = event["ref"]["turn_id"]
    configuration = details(owner, receipt["task_id"], "configuration", turn_id=turn_id)
    assert readback["turn_configuration"] == {key: value for key, value in configuration.items()
                                              if key not in ("session_id", "session_start_method")}
    page = read_completed_result(owner, event, original)
    assert page["text"] == "API_KEY=simulated-answer"
    assert read_completed_result(owner, readback, original) == page
    attribution = page["answer_attribution"]
    assert event["answer_attribution"] == readback["answer_attribution"] == attribution
    until(lambda: db_read(lab, "SELECT state FROM delivery WHERE notification_id=?", (notice_id,)),
          lambda rows: rows == [("consumed",)], description="full bound read reply was not consumed")
    assert owner.call("wait", **read)["ref"] == event["ref"]
    assert _subscription(lab, ticket) == ("closed", "session", native_session)
    ended = lab.cli(*argv[1:], env=_watch_env(host, native_session))
    assert ended.returncode == 0 and json.loads(ended.stdout)["message"] == "任务已结束"
    replay = owner.call("dispatch", **arguments)
    assert replay["replayed"] and replay["notification"]["mode"] == "wait_only"
    assert db_read(lab, "SELECT count(*) FROM subscription") == [(1,)]


def test_cancel_with_no_native_write_preserves_the_original_watch(lab):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "finish"}, *terminal_steps(session, "natural completion")])
    cut, witness, release = _write_cut(lab, {"method": "session/cancel"}, 0)
    mcp = lab.serve(client_name="dsh-mcp-client", env=cut)
    receipt = mcp.dispatch("kimi", key="watch-cancel-not-sent")
    ticket = receipt["notification"]["ticket"]
    argv = _watch_argv(receipt)
    lab.peers.wait_gate("kimi", "finish")
    head = until(lambda: mcp.call("status", task_id=receipt["task_id"]),
                 lambda body: body["write_status"] == "written", description="original prompt was not written")
    assert head["state"] == "running" and head["prompt_terminal"] is False
    cancel = mcp.begin_call("cancel", task_id=receipt["task_id"])
    try:
        until(witness.exists, bool, description="cancel never reached its original guarded write")
    finally:
        release.touch()
    result = mcp.receive_call(cancel)
    assert result["this_call_may_have_sent"] is False
    assert db_read(lab, """
        SELECT a.phase FROM action a JOIN operation o ON a.op=o.id WHERE a.kind='cancel' AND o.operation_id=?
    """, (head["operation_id"],)) == [("not_sent",)]
    short = _child_patch(lab, 'from chancery.hosts import modeb_watch\nmodeb_watch.WATCH_SECONDS["dsh"] = .1\n')
    env = _watch_env("dsh", "original-dsh-session")
    idle = lab.cli(*argv[1:], env={**env, **short})
    assert idle.returncode == 0
    assert json.loads(idle.stdout)["state"] == "no_new_event"
    assert _subscription(lab, ticket) == ("active", "session", "original-dsh-session")
    assert lab.peers.received("kimi", method="session/cancel") == []
    lab.peers.release("kimi", "finish")
    complete = lab.cli(*argv[1:], env=env)
    assert complete.returncode == 0
    event = json.loads(complete.stdout)
    assert event["event"] == "completed" and event["prompt_terminal"] is True
    assert mcp.call("wait", **event["read"]["arguments"])["ref"] == event["ref"]


@pytest.mark.parametrize(("host", "client_name", "provider"), [
    ("dsh", "dsh-mcp-client", "kimi"), ("kimi", "kimi-code", "dsh"),
])
def test_watch_delivers_one_diagnostic_then_reads_the_original_completion(lab, host, client_name, provider):
    startup, session = prefix(lab, provider)
    if provider == "kimi":
        initial = [*permission(session, {"command": "printf original"}, identity=17),
                   permission(session, {"command": "printf changed"}, identity=17)[-1]]
    else:
        initial = [callback(17, "elicitation/create", session, mode="form", toolCallId="form", message=text,
                            requestedSchema={"type": "object", "properties": {}})
                   for text in ("Original question", "Changed question")]
    lab.peers.plan(provider, [*startup, *initial, {"gate": "finish"}, native_result("first-prompt", stopReason="end_turn")])
    mcp = lab.serve(client_name=client_name)
    receipt = mcp.dispatch(provider, key="watch-conflict")
    argv = _watch_argv(receipt)
    lab.peers.wait_gate(provider, "finish")
    task = receipt["task_id"]
    head = until(lambda: mcp.call("status", task_id=task),
                 lambda row: (row.get("diagnostic") or {}).get("code") == "native_callback_conflict",
                 description="the original duplicate callback was not classified")
    short = _child_patch(lab, 'from chancery.hosts import modeb_watch\nmodeb_watch.WATCH_SECONDS.update(kimi=.3, dsh=.3)\n')
    env = _watch_env(host, f"original-{host}-session")
    try:
        run = lab.cli(*argv[1:], env={**env, **short})
        event = json.loads(run.stdout)
        assert run.returncode == 0 and event["event"] == "needs_interaction"
        assert event["kind"] == "diagnostic" and "request_id" not in event and not event["prompt_terminal"]
        assert event["ref"] == ref(head) and event["ref"]["operation_id"] == receipt["operation_id"]
        assert [item["code"] for item in event["diagnostics"]] == ["native_callback_conflict"]
        readback = mcp.call("wait", **event["read"]["arguments"])
        assert readback["ref"] == event["ref"] and readback["diagnostics"] == event["diagnostics"]
        again = lab.cli(*argv[1:], env={**env, **short})
        assert json.loads(again.stdout)["state"] == "no_new_event"
    finally:
        lab.peers.release(provider, "finish")
    completed = lab.cli(*argv[1:], env=env)
    done = json.loads(completed.stdout)
    assert completed.returncode == 0 and done["event"] == "completed" and done["ref"] == event["ref"]
    terminal = mcp.call("wait", **done["read"]["arguments"])
    assert terminal["prompt_terminal"] and terminal["terminal_kind"] == "completed" and terminal["final"] is False
    assert mcp.close() == 0


def test_running_dsh_context_usage_reaches_status_wait_and_ticket_progress(lab):
    startup, session = prefix(lab, "dsh")
    usage = {"used": 8301, "size": 32768}
    lab.peers.plan("dsh", [
        *startup, answer(session, "Reading the original inputs"),
        update(session, "usage_update", **usage, totalTokens=9210),
        update("other-session", "usage_update", used=30, size=128),
        update(session, "usage_update", used=True, size=128),
        update(session, "tool_call", toolCallId="check", title="Check the original inputs", status="in_progress"),
        update(session, "tool_call_update", toolCallId="check", status="completed"),
        {"gate": "finish"}, *terminal_steps(session, "done"),
    ])
    mcp = lab.serve(client_name="kimi-code")
    receipt = mcp.dispatch("dsh", progress_interval_seconds=300)
    task_id, op_id = receipt["task_id"], receipt["operation_id"]
    lab.peers.wait_gate("dsh", "finish")
    until(lambda: db_read(lab, """
        SELECT json_extract(t.progress,'$.stage.context_usage.used') FROM turn t JOIN operation o ON o.id=t.op
        WHERE o.operation_id=?
    """, (op_id,)), lambda rows: rows == [(usage["used"],)],
          description="the bound native usage frame was not projected")

    status = mcp.call("status", task_id=task_id)
    waited = mcp.call("wait", task_id=task_id, seconds=0)
    assert not status["prompt_terminal"] and not waited["prompt_terminal"]
    [(accepted_us,)] = db_read(lab, "SELECT accepted_us FROM operation WHERE operation_id=?", (op_id,))
    due = (datetime.fromtimestamp(accepted_us / 1_000_000, UTC) + timedelta(seconds=300)).isoformat()
    clock = _child_patch(lab, f"""
from datetime import datetime
from chancery.hosts import wake_plan
wake_plan.now = lambda: datetime.fromisoformat({due!r})
""")
    run = lab.cli(*_watch_argv(receipt)[1:], env={**clock, **_watch_env("kimi", "original-kimi-session")})
    assert run.returncode == 0 and run.stderr == ""
    event = json.loads(run.stdout)
    assert event["event"] == "progress" and event["ref"]["turn_id"] == status["turn_id"]
    assert all(view["progress"].get("context_usage") == usage for view in (status, waited, event)), (
        status["progress"], waited["progress"], event["progress"],
    )
    assert all("tokens" not in view["progress"] for view in (status, waited, event))
    assert details(mcp, task_id, "usage", turn_id=status["turn_id"])["parts"] == {}
    lab.peers.release("dsh", "finish")


def test_kimi_ticket_only_timeout_and_paused_rehang(lab):
    startup, session = prefix(lab, "dsh")
    lab.peers.plan("dsh", [*startup, {"gate": "finish"}, *terminal_steps(session, "done")])
    mcp = lab.serve(client_name="kimi-code")
    receipt = mcp.call("dispatch", provider="dsh", workspace=str(lab.workspace), instruction="offline hold",
                       request_key="ticket-only-timeout")
    argv = _watch_argv(receipt)
    ticket = receipt["notification"]["ticket"]
    lab.peers.wait_gate("dsh", "finish")
    short = _child_patch(lab, 'from chancery.hosts import modeb_watch\nmodeb_watch.WATCH_SECONDS["kimi"] = .2\n')
    timed = lab.cli(*argv[1:], env=short)
    assert timed.returncode == 0 and json.loads(timed.stdout)["message"] == "仍在运行、无新事件"
    assert _subscription(lab, ticket) == ("active", "ticket_only", None)
    assert db_read(lab, "SELECT count(*) FROM delivery WHERE sub IS NOT NULL") == [(0,)]
    with ModeBState.open(lab.root) as state, state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='paused' WHERE ticket=?", (ticket,))
    rehang = lab.cli(*argv[1:], env=_watch_env("kimi", "later-session"))
    assert rehang.returncode == 0 and json.loads(rehang.stdout)["state"] == "watch_paused"
    assert _subscription(lab, ticket) == ("paused", "ticket_only", None)
    with ModeBState.open(lab.root) as state, state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='closed' WHERE ticket=?", (ticket,))
    stopped = lab.cli(*argv[1:])
    reply = json.loads(stopped.stdout)
    assert stopped.returncode == 0 and reply["state"] == "watch_closed" and reply["prompt_terminal"] is False
    assert reply["read"]["arguments"]["tasks"][0]["operation_id"] == receipt["operation_id"]
    assert mcp.call("status", task_id=receipt["task_id"])["state"] == "running"
    lab.peers.release("dsh", "finish")


@pytest.mark.parametrize("launch", ["before_native_write", "after_prompt_write"])
def test_admitted_start_failures_are_reported_on_the_original_watch(lab, launch):
    options = {}
    if launch == "before_native_write":
        options = _child_patch(lab, """
from chancery.tasks.modeb_controller import ModeBController

def cannot_start(self):
    raise RuntimeError("offline controller launch failure")

ModeBController.start = cannot_start
""")
        expected, write = "start_failed", "not_written"
    else:
        startup, _ = prefix(lab, "kimi")
        lab.peers.plan("kimi", [*startup, *_UNVERIFIED_KIMI_DISCONNECT])
        expected, write = "observation_ended", "written"
    mcp = lab.serve(client_name="dsh-mcp-client", env=options)
    args = {"provider": "kimi", "workspace": str(lab.workspace), "instruction": "offline failure sample",
            "request_key": "original-failed-start"}
    receipt = mcp.call("dispatch", **args)
    if launch == "after_prompt_write":
        _disconnect_kimi_without_exit_proof(lab, mcp, receipt)
    command = _watch_argv(receipt)
    result = lab.cli(*command[1:], env=_watch_env("dsh", "original-dsh-session"))
    assert result.returncode == 0 and result.stderr == ""
    event = json.loads(result.stdout)
    assert event["event"] == expected and event["write_status"] == write and event["prompt_terminal"] is False
    assert event["ref"]["operation_id"] == receipt["operation_id"]
    if launch == "before_native_write":
        assert event["state"] == "failed"
        assert [diagnostic["code"] for diagnostic in event["diagnostics"]] == ["controller_start_failed"]
        status = mcp.call("status", task_id=receipt["task_id"])
        assert status["state"] == "failed" and status["diagnostic"]["code"] == "controller_start_failed"
        assert db_read(lab, "SELECT state,basis FROM capacity") == [("released", "not_sent")]
        assert db_read(lab, "SELECT json_extract(facts,'$.state'), json_extract(facts,'$.reason') "
                       "FROM delivery WHERE state='event' AND event_key='start_failed'") == [("failed", "controller_start_failed")]
    else:
        head = mcp.call("status", task_id=receipt["task_id"])
        assert ref(event["ref"]) == ref(head) and head["observation_ended"] and not head["prompt_terminal"]
        assert head.get("native_start_evidence") is None and head["observation_end_basis"]["reason"] == "native_connection_lost"
        assert db_read(lab, "SELECT c.state FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?",
                       (receipt["operation_id"],)) == [("held",)]
        assert not lab.peers.received("kimi", method="session/cancel")
    assert mcp.call("wait", **event["read"]["arguments"])["event"] == expected
    replay = mcp.call("dispatch", **args)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    assert db_read(lab, "SELECT event_key,count(*) FROM delivery WHERE state='event' GROUP BY event_key") == [(expected, 1)]
    assert db_read(lab, "SELECT count(*) FROM subscription") == [(1,)]


def test_followup_ticket_pins_its_own_operation_and_reuses_original_ticket_on_replay(lab):
    startup, session = prefix(lab, "kimi")
    next_prompt = {"recv": {"method": "session/prompt", "params": {"sessionId": session}}, "capture_id": "next"}
    lab.peers.plan("kimi", [*startup, *terminal_steps(session, "first")])
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session, resume=True),
        next_prompt, {"gate": "next-finish"}, *terminal_steps(session, "second", binding="next"),
    ], connection=2)
    mcp = lab.serve(client_name="dsh-mcp-client")
    first = mcp.call("dispatch", provider="kimi", workspace=str(lab.workspace), instruction="offline first",
                     request_key="original")
    until(lambda: mcp.call("status", task_id=first["task_id"]), lambda head: head.get("prompt_terminal"),
          description="first operation did not finish")
    until(lambda: details(mcp, first["task_id"], "resource"),
          lambda value: value.get("retirement", {}).get("state") == "closed",
          description="first controller did not retire")
    args = {"task_id": first["task_id"], "instruction": "offline next", "request_key": "next"}
    second = mcp.call("followup", **args)
    assert second["operation_id"] != first["operation_id"]
    assert second["notification"]["ticket"] != first["notification"]["ticket"]
    assert mcp.call("followup", **args)["notification"]["ticket"] == second["notification"]["ticket"]
    lab.peers.wait_gate("kimi", "next-finish", connection=2)
    lab.peers.release("kimi", "next-finish", connection=2)
    argv = _watch_argv(second)
    completed = lab.cli(*argv[1:], env=_watch_env("dsh", "original-dsh-session"))
    assert completed.returncode == 0 and completed.stderr == ""
    event = json.loads(completed.stdout)
    assert event["ref"]["operation_id"] == second["operation_id"]
    assert mcp.call("wait", **event["read"]["arguments"])["ref"] == event["ref"]
    assert db_read(lab, "SELECT count(*) FROM subscription") == [(2,)]


def test_closed_subscription_does_not_accept_a_previously_delivered_read(lab):
    startup, session = prefix(lab, "dsh")
    lab.peers.plan("dsh", [*startup, *terminal_steps(session, "done")])
    mcp = lab.serve(client_name="kimi-code")
    receipt = mcp.call("dispatch", provider="dsh", workspace=str(lab.workspace), instruction="offline completion",
                       request_key="close-before-read")
    ticket = receipt["notification"]["ticket"]
    argv = _watch_argv(receipt)
    env = _watch_env("kimi", "original-kimi-session")
    completed = lab.cli(*argv[1:], env=env)
    assert completed.returncode == 0
    read = json.loads(completed.stdout)["read"]["arguments"]
    with ModeBState.open(lab.root) as state, state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='closed' WHERE ticket=?", (ticket,))
    assert mcp.call("wait", **read)["code"] == "binding_mismatch"
    assert json.loads(lab.cli(*argv[1:], env=env).stdout)["state"] == "watch_ended"
    assert db_read(lab, "SELECT state FROM delivery WHERE notification_id=?", (read["notification_id"],)) == [
        ("host_received",),
    ]


@pytest.mark.parametrize(("sent", "state"), [(0, "not_sent"), (12, "delivery_unknown")])
def test_watch_distinguishes_known_no_output_from_partial_delivery(lab, sent, state):
    startup, session = prefix(lab, "dsh")
    lab.peers.plan("dsh", [*startup, *terminal_steps(session, "done")])
    mcp = lab.serve(client_name="kimi-code")
    receipt = mcp.call("dispatch", provider="dsh", workspace=str(lab.workspace), instruction="offline partial output",
                       request_key="watch-output-budget")
    ticket = receipt["notification"]["ticket"]
    env = _watch_env("kimi", "original-kimi-session")

    class ShortOutput(BytesIO):
        def write(self, frame):
            return super().write(frame[:sent])

    output = ShortOutput()
    assert run_ticket(lab.root, ticket, output, environ=env) == 1
    assert len(output.getvalue()) == sent
    [(notice, saved)] = db_read(lab, "SELECT notification_id,state FROM delivery WHERE receipt IS NOT NULL")
    assert saved == state

    retry = lab.cli(*_watch_argv(receipt)[1:], env=env)
    assert retry.returncode == 0
    reply = json.loads(retry.stdout)
    if sent:
        assert reply["state"] == "delivery_unknown"
        assert db_read(lab, "SELECT state FROM delivery WHERE notification_id=?", (notice,)) == [("delivery_unknown",)]
    else:
        assert reply["event"] == "completed"
        assert db_read(lab, "SELECT state FROM delivery WHERE notification_id=?", (notice,)) == [("host_received",)]


def test_watch_readback_survives_a_missing_stdout_receipt(lab):
    startup, session = prefix(lab, "dsh")
    lab.peers.plan("dsh", [*startup, *terminal_steps(session, "finished before receipt loss")])
    env = _child_patch(lab, """
import os
import sys

if sys.argv[1] == "hook":
    from chancery.state.modeb_store import NotificationStore

    def exit_before_receipt(self, *args, **kwargs):
        os._exit(23)

    NotificationStore.record_delivery = exit_before_receipt
elif sys.argv[1] == "serve":
    from chancery.api.stdio import Server

    enqueue = Server._enqueue

    def cut_read(self, payload, call=None, **kwargs):
        if call is not None and call.rpc_id == "cut-notification-read":
            self._finish_reply(call, "stdout", "interrupted", len(payload), 0, "Offline output cut")
            return False
        return enqueue(self, payload, call, **kwargs)

    Server._enqueue = cut_read
""")
    mcp = lab.serve(client_name="kimi-code", env=env)
    receipt = mcp.dispatch("dsh", key="lost-stdout-receipt")
    argv = _watch_argv(receipt)
    identity = _watch_env("kimi", "original-kimi-session")
    first = lab.cli(*argv[1:], env={**identity, **env})
    assert first.returncode == 23 and first.stderr == ""
    event = json.loads(first.stdout)
    read = event["read"]["arguments"]
    evidence = "SELECT state,receipt,consumption FROM delivery WHERE notification_id=?"
    key = (read["notification_id"],)
    assert db_read(lab, evidence, key) == [("claimed", None, None)]
    assert lab.serve(client_name="kimi-code").call("wait", **read)["code"] == "binding_mismatch"
    mcp.begin_call("wait", rpc_id="cut-notification-read", **read)
    until(lambda: db_read(lab, "SELECT 1 FROM call_audit WHERE rpc=? AND published_seq IS NOT NULL",
                          ('"cut-notification-read"',)), bool, description="interrupted read was not handled")
    assert db_read(lab, evidence, key) == [("claimed", None, None)]
    retry = lab.cli(*argv[1:], env=identity)
    assert json.loads(retry.stdout)["state"] == "delivery_unknown"
    rpc = mcp.begin_call("wait", rpc_id="complete-notification-read", **read)
    readback = mcp.receive_call(rpc)
    assert readback["event"] == "completed", readback
    assert readback["ref"] == event["ref"] and readback["delivery_state"] == "delivery_unknown"
    assert readback["notification_id"] == read["notification_id"]
    [(state, delivery, consumption)] = until(lambda: db_read(lab, evidence, key),
                                             lambda rows: rows[0][0] == "consumed",
                                             description="complete notification read was not recorded")
    assert state == "consumed" and delivery is None
    assert db_read(lab, """
        SELECT count(*) FROM call_audit a JOIN delivery d ON d.op=a.op
        WHERE d.notification_id=? AND a.tool='watch_recover' AND a.published_seq IS NOT NULL
    """, key) == [(1,)]
    proof = json.loads(consumption)
    assert proof["frame_bytes"] == mcp.wire_size(rpc)
    [(tool, invocation, origin, output)] = db_read(lab, """
        SELECT a.tool,a.invocation_id,a.connection_id=s.conn,a.output_json FROM call_audit a
        JOIN delivery d ON d.notification_id=? JOIN subscription s ON s.id=d.sub
        WHERE a.rpc=? AND a.published_seq IS NOT NULL
    """, (read["notification_id"], json.dumps(rpc)))
    assert (tool, invocation, origin) == ("wait", proof["invocation_id"], 1)
    audit = json.loads(output)
    assert audit["notification_id"] == read["notification_id"] and audit["flushed"]
    assert audit["frame_bytes"] == audit["bytes_written"] == proof["frame_bytes"]
    assert mcp.call("wait", **read)["delivery_state"] == "consumed"


@pytest.mark.parametrize(("host", "provider"), [("kimi", "dsh"), ("dsh", "kimi")])
def test_native_watch_handoff_names_the_original_watch_on_timeout_and_recovery(lab, host, provider):
    startup, session = prefix(lab, provider)
    lab.peers.plan(provider, [
        *startup, answer(session, "observed original activity"),
        {"gate": "finish"}, *terminal_steps(session, "offline completion"),
    ])
    mcp = lab.serve(client_name={"dsh": "dsh-mcp-client", "kimi": "kimi-code"}[host])
    receipt = mcp.dispatch(provider, key="watch-handoff")
    lab.peers.wait_gate(provider, "finish")
    original = until(lambda: mcp.call("status", task_id=receipt["task_id"]),
                     lambda head: head.get("native_start_evidence") is not None,
                     description="original write did not settle")
    short = _child_patch(lab, 'from chancery.hosts import modeb_watch\nmodeb_watch.WATCH_SECONDS.update(kimi=.2, dsh=.2)\n')
    command = _watch_argv(receipt)[1:]
    env = _watch_env(host, f"original-{host}-session")
    with ModeBState.open(lab.root) as state:
        with state.write() as tx:
            op = receipt["operation_id"]
            state.notification_store.publish_event(
                tx, Ref(receipt["task_id"], op, original["turn_id"], provider), "observation_ended", "local-end",
                {"reason": "controller_stopped", "write_status": original["write_status"],
                 "source_ref": {"reason": "controller_stopped"}},
            )
        try:
            local_end = json.loads(lab.cli(*command, env={**env, **short}).stdout)
            assert local_end["event"] == "observation_ended" and local_end["ref"] == ref(original)
            assert "重挂" in local_end["hint"] and "原回执" in local_end["hint"]
            checked = mcp.call("wait", **local_end["read"]["arguments"])
            assert checked["ref"] == ref(original) and not checked["prompt_terminal"]
            elapsed = json.loads(lab.cli(*command, env={**env, **short}).stdout)
            assert elapsed["state"] == "no_new_event" and "重挂" in elapsed["hint"]
            assert elapsed["read"]["arguments"]["tasks"][0]["operation_id"] == op
        finally:
            lab.peers.release(provider, "finish")
    done = json.loads(lab.cli(*command, env=env).stdout)
    assert done["event"] == "completed" and done["ref"] == ref(original)
    assert mcp.call("wait", **done["read"]["arguments"])["prompt_terminal"] is True
