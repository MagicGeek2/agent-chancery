"""Keep Codex terminal evidence and its reminder on separate timelines."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
import json

import pytest

from chancery.api.stdio import _tool_body
from chancery.hosts import claude, codex, events, render, wake_plan
from chancery.state import State
from chancery.state.v026 import OperationRef
from chancery.state.v026_notifications import notifications
from contract.mcp_cases import accepted, db_read, eventually, ref
from peers.codex_frames import (
    TURN_ID, agent_message_steps, history_steps, plan_codex_resume, terminal_turn, turn_steps,
)
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from unit.codex_service_cases import (
    SECOND_TURN, final_page, finish_turn, head_when, item_query, opening, serve_codex, terminal_frame,
    wait_for_codex_retirement,
)
from unit.test_codex_pending_answers import _observation, _observation_clock


def _origin(receipt):
    return OperationRef("codex", receipt["task_id"], receipt["operation_id"])


def _events(state, receipt):
    with state.read() as db:
        return tuple(events.current(db, state.state_root_id, _origin(receipt), at=wake_plan.now()))


@pytest.mark.parametrize("slow", [False, True], ids=["fast", "slow"])
def test_initial_watch_frame_waits_for_the_original_verified_answer(lab, slow, monkeypatch):
    text = '原文应通过原轮读取。引号 " 与转义 \\。\n' * (1800 if slow else 1)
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
    # The transport's early-wait guard arrives on Flow D.
    running = lab.start(*argv, env=host_env) if slow and hasattr(notifications, "close_settled") else None
    with closing(State(lab.root)) as state:
        if slow:
            lab.peers.wait_gate("codex", "before-answer")
            head = head_when(mcp, receipt, lambda row: row["prompt_terminal"])
            [waiting] = mcp.call("wait", tasks=[ref(head)], seconds=0)["completed"]
            for view in (head, waiting):
                assert ref(view) == ref(head) and view["prompt_terminal"] is True
                assert view["final"] is False and view["answer_pending"] is True
            assert _events(state, receipt) == ()
            with state.read() as db:
                assert events.codex_completion_pending(db, _origin(receipt))
                watch = claude._scan(db, {**ref(receipt), "provider": "codex", "ticket": "fixture-watch",
                                          "host_session": "fixture-session"}, wake_plan.now())
                assert watch.wait and not watch.pending
            # The native peer still cannot answer while an unrelated writer acquires SQLite.
            with state.write(timeout=.25) as db:
                capacity = db.execute("SELECT state FROM v026_capacity WHERE operation_id=?",
                                      (receipt["operation_id"],)).fetchone()
                assert capacity[0] == "released"
            if running is not None:
                eventually(lambda: db_read(lab, "SELECT state FROM v026_subscription WHERE ticket=?",
                                           (receipt["notification"]["ticket"],)), lambda rows: rows == [("active",)])
                assert running.poll() is None
            lab.peers.release("codex", "before-answer")
        final = head_when(mcp, receipt, lambda row: row["prompt_terminal"] and row["final"])
        assert final["answer_characters"] == len(text) and not final.get("answer_pending")
        if slow:
            with state.read() as db, monkeypatch.context() as adapter:
                native_at, proved_at = db.execute("""
                    SELECT t.terminal_at,b.observed_at FROM codex_task_turn t
                    JOIN v026_business_outcome b USING(task_id,operation_id) WHERE t.operation_id=?
                """, (receipt["operation_id"],)).fetchone()
                assert native_at < proved_at
                plan = {"closed_at": None, "watch_until": native_at, "watch_rehang_pending": False}
                adapter.setattr(wake_plan, "open_plan", lambda *_: plan)
                watch = claude._scan(db, {**ref(receipt), "provider": "codex", "ticket": "late-watch",
                                          "host_session": "fixture-session"}, datetime.fromisoformat(proved_at))
                [(_, _, eligible)] = watch.pending
                assert eligible["final"] is True and ref(eligible) == ref(final)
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
        if running is not None:
            eventually(lambda: db_read(lab, "SELECT state FROM v026_subscription WHERE ticket=?",
                                       (receipt["notification"]["ticket"],)), lambda rows: rows == [("closed",)])
            closed = lab.cli(*argv[1:], env=host_env)
            terminal = json.loads(closed.stdout)
            assert closed.returncode == 0 and terminal["ref"] == ref(final)
            assert terminal["final"] is True and terminal["read"] == render.wait_entry(final)
        assert [(row["kind"], row["revision"].split(":")[-1]) for row in _events(state, receipt)] == [
            ("completed", "final"),
        ]
    assert mcp.close() == 0


def test_late_final_has_its_own_revision_after_pending_was_consumed_on_the_original_turn(lab):
    env, set_time = _observation_clock(lab)
    terminal = terminal_turn()
    text = "原轮正文在进程退出后到达。"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal),
        *history_steps(lab.workspace, items={TURN_ID: [[]]}),
    ])
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN), *history_steps(lab.workspace, turns=[[terminal]]),
        {"recv": item_query(), "capture_id": "early-read"},
        {"send": {"error": {"code": -32603, "message": "fixture delay"}}, "reply_to": "early-read"},
        {"gate": "original-final"}, *agent_message_steps(text=text)[1:],
        {"recv": item_query(), "capture_id": "late-read"},
        {"send": final_page(text), "reply_to": "late-read"},
        {"gate": "release-followup"}, *finish_turn(lab, turn_id=SECOND_TURN),
    ])
    mcp = serve_codex(lab, env=env, client_name="dsh-mcp-client")
    first = accepted(mcp.dispatch("codex"), "codex")
    original = _origin(first)
    ticket = first["notification"]["ticket"]
    wait_for_codex_retirement(lab, first["task_id"])
    assert any(row["event"] == "exit" for row in lab.peers.events("codex", connection=1))
    _, expires, *_ = _observation(lab)
    followup = accepted(mcp.call("followup", task_id=first["task_id"], request_key="new-turn-in-original-thread",
                                instruction="Leave a followup running while the original settles"), "codex")
    lab.peers.wait_for("codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "turn/start",
                       connection=2)
    set_time(expires - .125)
    lab.peers.wait_gate("codex", "original-final", connection=2)
    eventually(lambda: _observation(lab), lambda row: row[4] == expires - .125 and row[5] is None)
    set_time(expires)
    eventually(lambda: _observation(lab), lambda row: row[3] == expires)

    argv, host_env = _watch_argv(first)[1:], _watch_env("dsh", "original-dsh-session")
    pending = lab.cli(*argv, env=host_env)
    assert pending.returncode == 0 and not pending.stderr
    item = json.loads(pending.stdout)
    assert item["prompt_terminal"] is True and item["final"] is False and item["answer_pending"] is True
    assert item["final_reason"] == "native_final_answer_missing"
    assert item["ref"]["operation_id"] == original.operation_id
    args = item["read"]["arguments"]

    with closing(State(lab.root)) as state:
        with state.read() as db:
            assert events.codex_completion_owed(db, ticket, original)
        if not hasattr(notifications, "close_settled"):
            # Flow D consumes the pending delivery while retaining the active subscription.
            # Seed that transport state for the base worktree until Flow D is integrated.
            with state.write() as db:
                changed = db.execute("""
                    UPDATE v026_delivery SET state='consumed' WHERE notification_id=? AND state='host_received'
                """, (args["notification_id"],)).rowcount
                assert changed == 1
        assert mcp.call("wait", **args)["final"] is False
        eventually(lambda: db_read(lab, "SELECT state FROM v026_delivery WHERE notification_id=?",
                                   (args["notification_id"],)), lambda rows: rows == [("consumed",)])
        assert db_read(lab, "SELECT state FROM v026_subscription WHERE ticket=?", (ticket,)) == [("active",)]

        lab.peers.release("codex", "original-final", connection=2)
        lab.peers.wait_gate("codex", "release-followup", connection=2)
        with ThreadPoolExecutor(max_workers=2) as readers:
            def final_event():
                return eventually(lambda: _events(state, first),
                                  lambda rows: len(rows) == 1 and rows[0]["facts"]["final"] is True)[0]

            one, two = tuple(readers.map(lambda _: final_event(), range(2)))
        assert one == two and one["revision"].endswith(":final")
        with state.read() as db:
            assert events.codex_completion_owed(db, ticket, original)
        run = lab.cli(*argv, env=host_env)
        assert run.returncode == 0 and not run.stderr
        final = json.loads(run.stdout)
        assert final["ref"] == item["ref"] and final["final"] is True
        assert final["read"]["arguments"]["notification_id"] != args["notification_id"]
        old = mcp.call("wait", **args)
        assert old["final"] is False and old["answer_pending"] is True and old["superseded"] is True
        assert old["final_reason"] == item["final_reason"]
        assert mcp.call("wait", **final["read"]["arguments"])["final"] is True
        for _ in range(2):
            assert mcp.call("wait", **args)["final"] is False
        assert db_read(lab, "SELECT revision FROM v026_event WHERE operation_id=? ORDER BY event_id",
                       (original.operation_id,)) == [(one["revision"].removesuffix(":final") + ":answer_pending",),
                                                      (one["revision"],)]
        with state.read() as db:
            assert not events.codex_completion_owed(db, ticket, original)
        answer = mcp.call("result", task_id=first["task_id"], turn_id=item["ref"]["turn_id"])
        assert answer["text"] == text and answer["final"] is True and ref(answer) == item["ref"]
        assert mcp.call("status", task_id=first["task_id"])["operation_id"] == followup["operation_id"]
    lab.peers.release("codex", "release-followup", connection=2)
    head_when(mcp, followup, lambda head: head["final"])
    assert [len(lab.peers.received("codex", connection=number, method="turn/start")) for number in (1, 2)] == [1, 1]
    assert mcp.close() == 0


@pytest.mark.parametrize("legacy_final", [False, True], ids=["unproved-legacy", "verified-legacy"])
def test_existing_native_revision_keeps_its_identity_on_upgrade(lab, legacy_final):
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab)])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head_when(mcp, receipt, lambda row: row["final"])
    with closing(State(lab.root)) as state:
        [current] = _events(state, receipt)
        revision = current["revision"].removesuffix(":final")
        historical = {**current, "revision": revision, "facts": {**current["facts"], "final": legacy_final}}
        with state.write() as db:
            notifications.publish(db, historical)
        [next_event] = _events(state, receipt)
        assert next_event["revision"] == (revision if legacy_final else current["revision"])
        assert next_event["facts"]["final"] is True
        with state.read() as db:
            assert events.reminder_item(db, historical)["final"] is legacy_final
    assert mcp.close() == 0


@pytest.mark.parametrize(("status", "event", "reason"), [
    ("failed", "failed", "native_turn_failed"),
    ("interrupted", "completed", "native_cancelled"),
    ("completed", "completed", "native_protocol_unsupported"),
])
def test_failed_cancelled_and_unsupported_answer_observations_notify_promptly(lab, status, event, reason):
    env, _ = _observation_clock(lab)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn(status=status)),
        {"recv": item_query(), "capture_id": "history"},
        {"send": {"error": {"code": -32601, "message": "offline history method unavailable"}}, "reply_to": "history"},
    ])
    mcp = serve_codex(lab, env=env, client_name="dsh-mcp-client")
    receipt = accepted(mcp.dispatch("codex"), "codex")
    with closing(State(lab.root)) as state:
        [published] = eventually(lambda: _events(state, receipt), bool)
        assert published["kind"] == event
        assert published["facts"]["prompt_terminal"] is True and published["facts"]["final"] is False
        argv, host_env = _watch_argv(receipt)[1:], _watch_env("dsh", "original-session")
        wire = lab.cli(*argv, env=host_env)
        item = json.loads(wire.stdout)
        assert wire.returncode == 0 and item["event"] == event
        assert item["prompt_terminal"] is True and item["final"] is False
        assert item["answer_pending"] is True if status == "completed" else "answer_pending" not in item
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
    monkeypatch.setattr(codex, "CODEX_CEILING_BYTES", 1024)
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
    codex_view = codex._notification_minimum(body, "pending", lambda item: len(envelope(item)) <= 1024)
    assert len(envelope(codex_view)) <= 1024
    wire, _ = codex._prompt_context(notice, [({"ticket": "ticket", "event_key": "completed",
                                             "event_revision": "final"}, body)])
    assert len(wire) <= 1024
    [prompt_view] = json.loads(json.loads(wire)["hookSpecificOutput"]["additionalContext"])["events"]
    for view in (compact, claude_view, codex_view, prompt_view):
        assert {key: view["ref"][key] for key in events.REF_FIELDS} == ref(body)
        assert expected.items() <= view.items() and "turn_configuration" not in view
    for view in (claude_view, codex_view, prompt_view):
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
        codex._notification_minimum(body, "pending", lambda item: len(_tool_body(1, item, False)) <= 1024)


@pytest.mark.parametrize("terminal", [False, True])
def test_exact_minimum_four_fields_can_be_rendered_even_when_extras_do_not_fit(monkeypatch, terminal):
    item = {"event": "completed" if terminal else "progress", "prompt_terminal": terminal, "final": False,
            "task_id": "original-task", "operation_id": "original-operation", "turn_id": "original-turn"}
    expected = {"ref": ref(item), "read": render.wait_entry(item), "prompt_terminal": terminal, "final": False}
    ceiling = len(render.json_line(expected))
    monkeypatch.setattr(claude, "CLAUDE_CEILING_BYTES", ceiling)
    assert json.loads(render.notification_frame(item, ceiling=ceiling)) == expected
    assert json.loads(claude._frame(item)[0]) == expected
    assert codex._notification_minimum(item, "pending", lambda body: len(render.json_line(body)) <= ceiling) == expected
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
        eventually(lambda: db_read(lab, "SELECT state FROM v026_subscription WHERE ticket=?", (ticket,)),
                   lambda rows: rows == [("active",)])
        assert child.poll() is None
    lab.peers.release("codex", "prove-answer")
    with closing(State(lab.root)) as state:
        [settled] = eventually(lambda: _events(state, receipt), bool)
        expected = "answer_unverified" if conflict else "final"
        assert settled["revision"].endswith(":" + expected)
        assert settled["facts"]["final"] is (not conflict) and "answer_pending" not in settled["facts"]
        if conflict:
            assert settled["facts"]["final_reason"] == "native_answer_source_conflict"
        with state.read() as db:
            from chancery.tasks.records import pending_codex_answers

            assert not events.codex_completion_pending(db, _origin(receipt)) and not pending_codex_answers(db)
            assert events.codex_completion_owed(db, ticket, _origin(receipt))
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
    eventually(lambda: db_read(lab, "SELECT state FROM v026_subscription WHERE ticket=?", (ticket,)),
               lambda rows: rows == [("closed",)])
