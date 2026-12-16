"""Keep Codex terminal evidence and its reminder on separate timelines."""

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
import shlex
from uuid import uuid4

import pytest

from chancery.api.stdio import _tool_body
from chancery.hosts import claude, events, render
from chancery.hosts.modeb import delivery_rows, item_for
from chancery.state.modeb_store import ModeBState, NativeBinding, Ref, TerminalEvidence
from contract.mcp_cases import accepted, db_read, eventually, ref
from peers.codex_frames import (
    agent_message_steps, terminal_turn, turn_steps,
)
from unit.codex_service_cases import (
    final_page, head_when, item_query, opening, serve_codex, terminal_frame,
)
from tests.unit.test_modeb_hosts import _mcp, _result, state as state


def _watch_argv(receipt):
    argv = shlex.split(receipt["notification"]["host_action"]["arguments"]["command"].splitlines()[-1])
    return argv[1:] if argv[0] == "exec" else argv


def _watch_env(host, session):
    assert host == "dsh"
    return {"DSH_SESSION_ID": session}


def _events(state, receipt):
    with state.read() as db:
        return [item_for(row) for row in delivery_rows(db, ticket=receipt["notification"]["ticket"])]


@pytest.mark.parametrize("slow", [False, True], ids=["fast", "slow"])
def test_initial_watch_frame_waits_for_the_original_verified_answer(lab, slow):
    text = '原文应通过原轮读取。引号 " 与转义 \。\n' * (1800 if slow else 1)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query(), "capture_id": "first-answer"},
        *([{"gate": "before-answer"}] if slow else ()),
        {"send": final_page(text), "reply_to": "first-answer"},
    ])
    mcp = serve_codex(lab, client_name="dsh-mcp-client")
    receipt = accepted(mcp.dispatch("codex"), "codex")
    argv = _watch_argv(receipt)
    host_env = _watch_env("dsh", "original-dsh-session")
    running = lab.start(*argv, env=host_env) if slow else None
    with ModeBState.open(lab.root) as state:
        if slow:
            lab.peers.wait_gate("codex", "before-answer")
            head = head_when(mcp, receipt, lambda row: row["prompt_terminal"])
            view = mcp.call("wait", task_id=head["task_id"], seconds=0)
            assert ref(view) == ref(head) and view["prompt_terminal"] is True
            assert view["final"] is False and view["answer_pending"] is True
            assert _events(state, receipt) == []
            eventually(lambda: db_read(lab, "SELECT state FROM subscription WHERE ticket=?",
                                       (receipt["notification"]["ticket"],)), lambda rows: rows == [("active",)])
            assert running.poll() is None
            lab.peers.release("codex", "before-answer")
        final = head_when(mcp, receipt, lambda row: row["prompt_terminal"] and row["final"])
        assert not final.get("answer_pending")
        if running is not None:
            wire, errors = running.communicate(timeout=8)
            assert running.returncode == 0 and not errors
        else:
            run = lab.cli(*argv[1:], env=host_env)
            assert run.returncode == 0 and not run.stderr, run
            wire = run.stdout.encode()
        assert len(wire) <= 1024
        notice = json.loads(wire)
        assert notice["event"] == "completed" and notice["prompt_terminal"] is notice["final"] is True
        assert notice["ref"] == ref(final) and "原文应通过原轮读取".encode() not in wire
        result = mcp.call(notice["read"]["tool"], **notice["read"]["arguments"])
        assert result["ref"] == ref(final) and result["final"] is True
        [event] = _events(state, receipt)
        assert event["event"] == "completed" and event["final"] is True
    assert mcp.close() == 0


def test_late_final_has_its_own_revision_after_pending_was_consumed_on_the_original_turn(state):
    from chancery.hosts.modeb_watch import run_ticket

    reason = "native_final_answer_missing"
    text = "原轮正文在进程退出后到达。"
    with _mcp(state, None, client="dsh-mcp-client") as (mcp, _):
        receipt, _ = mcp.call("dispatch", {"provider": "codex", "workspace": "workspace",
                                          "instruction": "original prompt", "request_key": "original"})
        ticket = receipt["notification"]["ticket"]
        original = Ref(receipt["task_id"], receipt["operation_id"], None, "codex")
        with state.leases.try_acquire("task", original.task_id, owner_id="writer") as lease:
            with state.write() as tx:
                owner = tx.claim_owner(original.task_id, 0, lease=lease)
                binding = NativeBinding("profile", str(uuid4()), "native-connection", owner.epoch, 1, "original-turn")
                original = tx.bind_turn(original, binding, {}, lease=lease)
                tx.record_terminal(original, TerminalEvidence("completed", binding, {"reason": "completed"}),
                                   defer_completion=True)
                tx.finish_codex_answer(original, reason=reason)
        out = BytesIO()
        host_env = _watch_env("dsh", "original-dsh-session")
        assert run_ticket(state.root, ticket, out, environ=host_env) == 0
        first = json.loads(out.getvalue())
        args = first["read"]["arguments"]
        assert first["prompt_terminal"] and not first["final"] and first["final_reason"] == reason
        read, _ = mcp.call("wait", args)
        assert read["final"] is False
        eventually(lambda: _result(state, ticket)["completed"][0], lambda phase: phase == "consumed")

        with state.write() as tx:
            assert tx.publish_answer(original, text)
        with ThreadPoolExecutor(max_workers=2) as readers:
            one, two = tuple(readers.map(lambda _: _events(state, receipt), range(2)))
        assert one == two and [row["final"] for row in one] == [False, True]
        assert one[0]["event_revision"] != one[1]["event_revision"]
        assert [ref(row) for row in one] == [first["ref"], first["ref"]]
        out = BytesIO()
        assert run_ticket(state.root, ticket, out, environ=host_env) == 0
        later = json.loads(out.getvalue())
        assert later["ref"] == first["ref"] and later["final"] is True
        assert later["read"]["arguments"]["notification_id"] != args["notification_id"]
        verified, _ = mcp.call("wait", later["read"]["arguments"])
        assert verified["final"] is True
        old, _ = mcp.call("wait", args)
        assert old["final"] is False and old["final_reason"] == reason and old["superseded"] is True


@pytest.mark.parametrize(("status", "event", "reason"), [
    ("failed", "failed", "native_turn_failed"),
    ("interrupted", "completed", "native_cancelled"),
    ("completed", "completed", "native_protocol_unsupported"),
])
def test_failed_cancelled_and_unsupported_answer_observations_notify_promptly(lab, status, event, reason):
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn(status=status)),
        {"recv": item_query(), "capture_id": "history"},
        {"send": {"error": {"code": -32601, "message": "offline history method unavailable"}}, "reply_to": "history"},
    ])
    mcp = serve_codex(lab, client_name="dsh-mcp-client")
    receipt = accepted(mcp.dispatch("codex"), "codex")
    with ModeBState.open(lab.root) as state:
        argv, host_env = _watch_argv(receipt)[1:], _watch_env("dsh", "original-session")
        wire = lab.cli(*argv, env=host_env)
        item = json.loads(wire.stdout)
        assert wire.returncode == 0 and item["event"] == event
        [published] = _events(state, receipt)
        assert published["event"] == event
        assert published["prompt_terminal"] is True and published["final"] is False
        assert item["prompt_terminal"] is True and item["final"] is False
        assert "answer_pending" not in item
        assert item["final_reason"] == reason
        assert item["ref"]["operation_id"] == receipt["operation_id"]
    assert mcp.close() == 0


@pytest.mark.parametrize(("fact", "expected"), [
    ({"prompt_terminal": True, "final": True}, {"prompt_terminal": True, "final": True}),
    ({"prompt_terminal": True, "answer_pending": True, "final_reason": "native_final_answer_missing"},
     {"prompt_terminal": True, "final": False, "answer_pending": True, "final_reason": "native_final_answer_missing"}),
    ({"prompt_terminal": True}, {"prompt_terminal": True, "final": False,
                                 "final_reason": "native_final_answer_unverified"}),
    ({"event": "observation_ended", "prompt_terminal": False, "write_status": "written"},
     {"prompt_terminal": False, "final": False, "write_status": "written", "write_status_scope": "business_action"}),
    ({"event": "progress", "prompt_terminal": False}, {"prompt_terminal": False, "final": False}),
    ({"event": "stuck", "prompt_terminal": False, "quiet_phase": "waiting_start"},
     {"prompt_terminal": False, "final": False}),
    ({"event": "needs_interaction", "prompt_terminal": False, "kind": "question", "request_id": "question",
      "generation": 2}, {"prompt_terminal": False, "final": False}),
    ({"event": "start_unconfirmed", "prompt_terminal": False, "write_status": "unknown"},
     {"prompt_terminal": False, "final": False}),
])
def test_short_frames_keep_original_reference_and_facts_in_their_actual_wire_encoding(monkeypatch, fact, expected):
    monkeypatch.setattr(claude, "CLAUDE_CEILING_BYTES", 1024)
    body = {"event": "completed", "task_id": "task-" + '字"\\' * 6, "operation_id": "original-operation",
            "turn_id": "original-turn", "turn_configuration": {"opaque": '正文 " 转义 \\' * 9000}, **fact}
    notice = "fixture-notification"
    frame = render.notification_frame(body, ceiling=1024, notification_id=notice)
    assert len(frame) <= 1024 and frame.endswith(b"\n")
    compact = json.loads(frame)
    assert compact["read"] == render.notification_entry(notice)
    frame, _ = claude._frame(body, encode=lambda value: claude._catchup_context(value, "UserPromptSubmit"))
    assert len(frame) <= 1024
    claude_view = json.loads(json.loads(frame)["hookSpecificOutput"]["additionalContext"])
    envelope = lambda item: _tool_body('quoted"rpc\\号', {"pending": [item]}, False)
    codex_view, _ = render.notification_body(body, fits=lambda item: len(envelope(item)) <= 1024)
    assert len(envelope(codex_view)) <= 1024
    for view in (compact, claude_view, codex_view):
        assert {key: view["ref"][key] for key in events.REF_FIELDS} == ref(body)
        assert expected.items() <= view.items() and "turn_configuration" not in view
    for view in (claude_view, codex_view):
        assert view["read"] == render.wait_entry(body)


def test_impossible_original_reference_reports_a_budget_error(monkeypatch):
    monkeypatch.setattr(claude, "CLAUDE_CEILING_BYTES", 1024)
    body = {"event": "completed", "task_id": '"' * 1100, "operation_id": "original", "turn_id": "turn",
            "prompt_terminal": True, "final": True}
    with pytest.raises(render.NotificationBudgetError) as error:
        render.notification_frame(body, ceiling=1024)
    assert error.value.code == "notification_frame_budget"
    with pytest.raises(render.NotificationBudgetError):
        claude._frame(body)
    with pytest.raises(render.NotificationBudgetError):
        render.notification_body(body, fits=lambda item: len(_tool_body(1, item, False)) <= 1024)


@pytest.mark.parametrize("terminal", [False, True])
def test_exact_minimum_four_fields_can_be_rendered_even_when_extras_do_not_fit(monkeypatch, terminal):
    item = {"event": "completed" if terminal else "progress", "prompt_terminal": terminal, "final": False,
            "task_id": "original-task", "operation_id": "original-operation", "turn_id": "original-turn"}
    expected = {"ref": ref(item), "read": render.wait_entry(item), "prompt_terminal": terminal, "final": False}
    ceiling = len(render.json_line(expected))
    monkeypatch.setattr(claude, "CLAUDE_CEILING_BYTES", ceiling)
    assert json.loads(render.notification_frame(item, ceiling=ceiling)) == expected
    assert json.loads(claude._frame(item)[0]) == expected
    assert render.notification_body(item, fits=lambda body: len(render.json_line(body)) <= ceiling)[0] == expected
    with pytest.raises(render.NotificationBudgetError):
        render.notification_frame(item, ceiling=ceiling - 1)


@pytest.mark.parametrize("scheduled", [False, True], ids=["native-watch", "dsh-scheduled"])
@pytest.mark.parametrize("conflict", [False, True], ids=["verified", "unverified"])
def test_codex_terminal_debt_keeps_channel_open_until_the_settled_revision(lab, scheduled, conflict):
    live_text = "original live answer"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *agent_message_steps(text=live_text), terminal_frame(terminal_turn()),
        {"recv": item_query(), "capture_id": "answer-read"}, {"gate": "prove-answer"},
        {"send": final_page("conflicting history" if conflict else live_text), "reply_to": "answer-read"},
    ])
    options = ("--dsh-web-scheduled-check",) if scheduled else ()
    owner = serve_codex(lab, *options, client_name="dsh-mcp-client")
    receipt = accepted(owner.dispatch("codex", progress_interval_seconds=300), "codex")
    lab.peers.wait_gate("codex", "prove-answer")
    pending = head_when(owner, receipt, lambda body: body["prompt_terminal"])
    assert pending["answer_pending"] and pending["final"] is False
    ticket = receipt["notification"]["ticket"]
    child = None
    if scheduled:
        args = receipt["notification"]["read"]["arguments"]
        check = owner.call("wait", **args)
        assert check["state"] == "no_new_event" and check["scheduled_check"]["allow_reschedule"] is True
        assert check["scheduled_check"]["next_at"]
    else:
        child = lab.start(*_watch_argv(receipt), env=_watch_env("dsh", "original-session"))
        eventually(lambda: db_read(lab, "SELECT state FROM subscription WHERE ticket=?", (ticket,)),
                   lambda rows: rows == [("active",)])
        assert child.poll() is None
    lab.peers.release("codex", "prove-answer")
    with ModeBState.open(lab.root) as state:
        [settled] = eventually(lambda: _events(state, receipt), bool)
        assert settled["event_revision"] == "terminal"
        assert settled["final"] is (not conflict) and "answer_pending" not in settled
        if conflict:
            assert settled["final_reason"] == "native_answer_source_conflict"
    if scheduled:
        notice = owner.call("wait", **args)
        assert notice["scheduled_check"]["allow_reschedule"] is False
        assert notice["scheduled_check"]["next_at"] is None
    else:
        wire, errors = child.communicate(timeout=8)
        assert child.returncode == 0 and not errors
        first = json.loads(wire)
        notice = owner.call("wait", **first["read"]["arguments"])
        assert first["ref"] == notice["ref"] and first["final"] is notice["final"]
    assert notice["event"] == "completed" and notice["ref"] == ref(pending)
    assert notice["prompt_terminal"] is True and notice["final"] is (not conflict)
    assert "answer_pending" not in notice
    eventually(lambda: db_read(lab, "SELECT state FROM subscription WHERE ticket=?", (ticket,)),
               lambda rows: rows == [("closed",)])
