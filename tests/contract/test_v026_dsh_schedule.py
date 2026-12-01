"""One-shot DSH Web advice from the original dispatch connection."""

from contextlib import closing
import json
from types import SimpleNamespace

import pytest

from chancery.hosts import scheduled
from chancery.state import State
from chancery.state.policy_file import write_policy
from chancery.state.v026_notifications import notifications
from fixtures.hosts.interaction_wire import answer, permission, prefix, read_completed_result, terminal_steps, until
from tests.contract.mcp_cases import db_read, details, eventually, ref
from tests.contract.v024_cases import connect, dispatch_args, paused_startup_recovery, plan_acp


FLAG = "--dsh-web-scheduled-check"


@pytest.mark.parametrize(("flags", "family", "explicit", "default", "expected"), [
    ((), "dsh", 300, 0, "event_wake"),
    ((FLAG,), "claude", 300, 0, "wait_only"),
    ((FLAG,), "dsh", None, 0, "wait_only"),
    ((FLAG,), "dsh", None, 600, "scheduled_check"),
    ((FLAG,), "dsh", 300, 600, "scheduled_check"),
])
def test_schedule_requires_a_web_route_and_a_positive_effective_interval(lab, flags, family, explicit, default, expected):
    if default:
        with closing(State(lab.root)):
            write_policy(lab.root, f"schema=1\n[notifications]\nprogress_interval_seconds={default}\n".encode())
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "finish"}, *terminal_steps(session, "done")])
    mcp = connect(lab, *flags, family=family)
    args = dispatch_args(lab, "kimi", "schedule-mode", progress_interval_seconds=explicit)
    if explicit is None:
        args.pop("progress_interval_seconds")
    receipt = mcp.call("dispatch", **args)
    assert "notification" in receipt, receipt
    notice = receipt["notification"]
    assert notice["mode"] == expected
    if expected == "scheduled_check":
        assert notice["bound"] is True and notice["can_end_turn"] is False
        assert notice["scheduled_check"]["interval_seconds"] == (explicit or default)
        assert notice["host_action"]["kind"] == "one_shot_schedule"
        assert notice["host_action"]["message"].startswith("机枢院提醒")
        assert receipt["operation_id"] not in notice["host_action"]["message"]
        assert mcp.call("dispatch", **args)["notification"]["ticket"] == notice["ticket"]
    lab.peers.release("kimi", "finish")


def test_schedule_reads_event_idle_pause_resume_and_terminal_from_its_origin(lab):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "finish"}, *terminal_steps(session, "scheduled result")])
    owner = connect(lab, FLAG, family="dsh")
    receipt = owner.call("dispatch", **dispatch_args(lab, "kimi", "schedule-read", progress_interval_seconds=300))
    assert "notification" in receipt, receipt
    notice = receipt["notification"]
    assert notice["mode"] == "scheduled_check"
    ticket = notice["ticket"]
    read = notice["read"]["arguments"]
    assert read == {"notification_id": ticket, "seconds": 0}
    assert notice["fallback_read"]["arguments"]["tasks"][0]["operation_id"] == receipt["operation_id"]
    lab.peers.wait_gate("kimi", "finish")

    other = connect(lab, FLAG, family="dsh")
    assert other.call("wait", **read)["code"] == "binding_mismatch"
    assert db_read(lab, """
        SELECT s.binding_level,s.connection_id=a.connection_id,s.operation_id=a.operation_id
        FROM v026_subscription s JOIN call_audit a ON s.origin_invocation_id=a.invocation_id WHERE s.ticket=?
    """, (ticket,)) == [("origin_connection", 1, 1)]
    result = owner.call("wait", **read)
    assert result["state"] == "no_new_event" and "event" not in result
    assert result["scheduled_check"]["allow_reschedule"] and result["scheduled_check"]["interval_seconds"] == 300
    assert result["scheduled_check"]["revision"] == owner.call("wait", **read)["scheduled_check"]["revision"]
    assert result["ref"]["operation_id"] == receipt["operation_id"]

    with closing(State(lab.root)) as state, state.write() as db:
        notifications.set_subscription_state(db, ticket, "paused")
    paused = owner.call("wait", **read)
    assert paused["state"] == "check_paused" and not paused["scheduled_check"]["allow_reschedule"]
    assert paused["scheduled_check"]["next_at"] is None
    with closing(State(lab.root)) as state, state.write() as db:
        notifications.set_subscription_state(db, ticket, "active")
    assert owner.call("wait", **read)["scheduled_check"]["allow_reschedule"]

    lab.peers.release("kimi", "finish")
    original = until(lambda: owner.call("status", task_id=receipt["task_id"]),
                     lambda row: row.get("prompt_terminal") is True,
                     description="original scheduled operation did not finish")
    complete = owner.call("wait", **read)
    assert complete["event"] == "completed" and complete["ref"] == result["ref"] | {"turn_id": complete["ref"]["turn_id"]}
    assert complete["prompt_terminal"] is True and not complete["scheduled_check"]["allow_reschedule"]
    assert complete["scheduled_check"]["next_at"] is None
    page = read_completed_result(owner, complete, original)
    assert page["text"] == "scheduled result" and page["answer_attribution"] == complete["answer_attribution"]
    until(lambda: db_read(lab, """SELECT state FROM v026_delivery WHERE ticket=?""", (ticket,)),
          lambda rows: rows == [("consumed",)], description="the scheduled read did not record consumption")
    final = owner.call("wait", **read)
    assert final["state"] == "check_closed" and "event" not in final
    assert not final["scheduled_check"]["allow_reschedule"]
    [(saved,)] = db_read(lab, "SELECT schedule_json FROM v026_subscription WHERE ticket=?", (ticket,))
    assert json.loads(saved)["allow_reschedule"] is False and json.loads(saved)["next_at"] is None


def test_schedule_reports_pending_recovery_even_after_consuming_its_notice(lab):
    startup, _ = prefix(lab, "kimi")
    lab.peers.plan("kimi", startup)
    owner = connect(lab, FLAG, family="dsh")
    receipt = owner.call("dispatch", **dispatch_args(lab, "kimi", "schedule-recovery", progress_interval_seconds=300))
    task = receipt["task_id"]
    ticket = receipt["notification"]["ticket"]
    original = eventually(lambda: owner.call("status", task_id=task),
                          lambda body: body["write_status"] == "written" and body.get("turn_id"))
    [(connection,)] = db_read(lab, "SELECT connection_id FROM v026_subscription WHERE ticket=?", (ticket,))
    assert owner.kill() < 0
    lab.peers.wait_for("kimi", lambda row: row["event"] == "exit")
    with paused_startup_recovery(lab, after_scan=True) as (env, paused):
        reader = connect(lab, env=env)
        paused()
        assert reader.call("status", task_id=task)["recovery"]["state"] == "in_progress"
        # Call the scheduled read with the saved origin connection binding.
        call = SimpleNamespace(log=SimpleNamespace(connection_id=connection), invocation_id="offline-schedule-read",
                               ensure_durable=lambda db: None, schedule_reply=True)
        with closing(State(lab.root)) as state:
            first = scheduled.read(state, call, ticket)
            assert first["recovery"]["state"] == "in_progress" and first["state"] == "recovery_in_progress"
            assert first["ref"] == ref(original)
            scheduled.finish_read(state, call, flushed=True, sent=1)
            repeated = scheduled.read(state, call, ticket)
            assert repeated["ref"] == first["ref"] and repeated["recovery"] == first["recovery"]
            assert repeated["state"] == "recovery_in_progress" and repeated["scheduled_check"]["allow_reschedule"]
            assert "event" not in repeated
        assert db_read(lab, "SELECT state FROM v026_delivery WHERE ticket=?", (ticket,)) == [("consumed",)]


def test_schedule_followup_keeps_its_own_operation_and_inherited_interval(lab):
    plan_acp(lab, "kimi", "first", followup=("second", "followup answer"))
    owner = connect(lab, FLAG, family="dsh")
    first = owner.call("dispatch", **dispatch_args(lab, "kimi", "first", instruction="first",
                                                  progress_interval_seconds=300))
    task = first["task_id"]
    until(lambda: details(owner, task, "resource"), lambda value: value.get("retirement", {}).get("state") == "closed",
          description="original scheduled operation did not retire")
    second = owner.call("followup", task_id=task, request_key="second", instruction="second")
    assert second["notification"]["mode"] == "scheduled_check"
    assert first["operation_id"] != second["operation_id"]
    assert first["notification"]["ticket"] != second["notification"]["ticket"]
    assert db_read(lab, "SELECT DISTINCT progress_interval_seconds FROM v026_subscription") == [(300,)]
    for original in (first, second):
        read = original["notification"]["read"]["arguments"]
        event = until(lambda: owner.call("wait", **read), lambda reply: reply.get("event") == "completed",
                      description="scheduled completion missing")
        assert event["operation_id"] == original["operation_id"] and event["prompt_terminal"]
        assert not event["scheduled_check"]["allow_reschedule"]


@pytest.mark.parametrize("terminal_first", (False, True))
def test_schedule_reads_a_diagnostic_before_the_progress_interval_is_due(lab, terminal_first):
    startup, session = prefix(lab, "kimi")
    first = permission(session, {"command": "printf original"}, identity=17)
    changed = permission(session, {"command": "printf changed"}, identity=17)[-1]
    lab.peers.plan("kimi", [*startup, *first, changed, {"gate": "finish"}, *terminal_steps(session, "done")])
    mcp = connect(lab, FLAG, family="dsh")
    receipt = mcp.dispatch("kimi", progress_interval_seconds=300)
    task = receipt["task_id"]
    lab.peers.wait_gate("kimi", "finish")
    until(lambda: mcp.call("status", task_id=task),
          lambda row: (row.get("diagnostic") or {}).get("origin") == "native_callback_conflict",
          description="the conflicting native callback was not recorded")
    read = receipt["notification"]["read"]["arguments"]
    try:
        if terminal_first:
            lab.peers.release("kimi", "finish")
            until(lambda: mcp.call("status", task_id=task), lambda row: row["prompt_terminal"],
                  description="the original native terminal was not recorded")
        event = mcp.call("wait", **read)
        assert event["kind"] == "diagnostic" and event["operation_id"] == receipt["operation_id"]
        assert event["diagnostics"][0]["code"] == "native_callback_conflict"
        assert event["scheduled_check"]["allow_reschedule"] is (not terminal_first) and not event["prompt_terminal"]
        if not terminal_first:
            assert mcp.call("wait", **read)["state"] == "no_new_event"
    finally:
        if not terminal_first:
            lab.peers.release("kimi", "finish")
    done = until(lambda: mcp.call("wait", **read), lambda row: row.get("event") == "completed",
                 description="the same schedule did not return the native completion")
    assert done["ref"] == event["ref"] and done["prompt_terminal"]
    assert mcp.call("wait", **read)["state"] == "check_closed"
    assert mcp.close() == 0


def test_schedule_preserves_next_check_when_an_ended_observation_is_being_recovered(lab, monkeypatch):
    from chancery.hosts import notifications as reminders
    from chancery.tasks.records import set_outcome

    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, answer(session, "observed original activity"),
        {"gate": "finish"}, *terminal_steps(session, "offline terminal"),
    ])
    mcp = connect(lab, FLAG, family="dsh")
    receipt = mcp.dispatch("kimi", progress_interval_seconds=300)
    lab.peers.wait_gate("kimi", "finish")
    original = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                          lambda head: head.get("native_start_evidence") is not None)
    ticket = receipt["notification"]["ticket"]
    op = receipt["operation_id"]
    [(connection,)] = db_read(lab, "SELECT connection_id FROM v026_subscription WHERE ticket=?", (ticket,))
    call = SimpleNamespace(log=SimpleNamespace(connection_id=connection), invocation_id="offline-local-end",
                           ensure_durable=lambda db: None, schedule_reply=True)
    recovery = {"state": "in_progress", "reason": "recovery_in_progress"}
    monkeypatch.setattr(reminders, "operation_recovery", lambda *_: recovery)
    with closing(State(lab.root)) as state:
        with state.write() as db:
            set_outcome(db, op, provider="kimi", state="interrupted", observation_end_basis={
                "local_end": {"reason": "controller_stopped", "recorded_at": "2026-11-30T00:00:00Z"},
            })
            db.execute("UPDATE task SET active_operation_id=NULL WHERE task_id=?", (receipt["task_id"],))
        try:
            local_end = scheduled.read(state, call, ticket)
            assert local_end["event"] == "observation_ended" and local_end["ref"] == ref(original)
            assert local_end["scheduled_check"]["allow_reschedule"] and not local_end["prompt_terminal"]
            scheduled.finish_read(state, call, flushed=True, sent=1)
        finally:
            with state.write() as db:
                set_outcome(db, op, provider="kimi", state="running", observation_end_basis=None)
                db.execute("UPDATE task SET active_operation_id=? WHERE task_id=?", (op, receipt["task_id"]))
            lab.peers.release("kimi", "finish")
        eventually(lambda: mcp.call("status", task_id=receipt["task_id"]), lambda head: head["prompt_terminal"])
        call.invocation_id = "offline-finished"
        finished = scheduled.read(state, call, ticket)
        assert finished["event"] == "completed" and finished["ref"] == ref(original)
        assert not finished["scheduled_check"]["allow_reschedule"]
