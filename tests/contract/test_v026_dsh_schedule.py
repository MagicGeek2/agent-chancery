"""One-shot DSH Web advice from the original dispatch connection."""

from contextlib import closing
import json

import pytest

from chancery.hosts.modeb import Broker
from chancery.state.generation import open_state
from chancery.state.modeb_audit import AuditCall, ModeBAuditLog
from fixtures.hosts.interaction_wire import answer, permission, prefix, read_completed_result, terminal_steps, until
from tests.contract.mcp_cases import db_read, details, eventually, ref
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.unit.test_modeb_hosts import _call, _publish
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
        publish_fixture_policy(lab.root, f"schema=1\n[notifications]\nprogress_interval_seconds={default}\n".encode())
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
        SELECT s.level,s.conn=a.connection_id,s.op=a.op
        FROM subscription s JOIN call_audit a ON s.origin=a.invocation_id WHERE s.ticket=?
    """, (ticket,)) == [("origin_connection", 1, 1)]
    result = owner.call("wait", **read)
    assert result["state"] == "no_new_event" and "event" not in result
    assert result["scheduled_check"]["allow_reschedule"] and result["scheduled_check"]["interval_seconds"] == 300
    assert result["scheduled_check"]["revision"] == owner.call("wait", **read)["scheduled_check"]["revision"]
    assert result["ref"]["operation_id"] == receipt["operation_id"]

    with closing(open_state(lab.root)) as state, state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='paused' WHERE ticket=?", (ticket,))
    paused = owner.call("wait", **read)
    assert paused["state"] == "check_paused" and not paused["scheduled_check"]["allow_reschedule"]
    assert paused["scheduled_check"]["next_at"] is None
    with closing(open_state(lab.root)) as state, state.write() as tx:
        tx._db.execute("UPDATE subscription SET state='active' WHERE ticket=?", (ticket,))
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
    until(lambda: db_read(lab, """SELECT d.state FROM delivery d JOIN subscription s ON s.id=d.sub WHERE s.ticket=? AND d.event_key<>'answer_final'""", (ticket,)),
          lambda rows: rows == [("consumed",)], description="the scheduled read did not record consumption")
    final = owner.call("wait", **read)
    assert final["state"] == "check_closed" and "event" not in final
    assert not final["scheduled_check"]["allow_reschedule"]
    [(saved,)] = db_read(lab, "SELECT schedule FROM subscription WHERE ticket=?", (ticket,))
    assert json.loads(saved)["progress_interval_seconds"] == 300


def test_schedule_reports_pending_recovery_even_after_consuming_its_notice(lab):
    startup, _ = prefix(lab, "kimi")
    lab.peers.plan("kimi", startup)
    owner = connect(lab, FLAG, family="dsh")
    receipt = owner.call("dispatch", **dispatch_args(lab, "kimi", "schedule-recovery", progress_interval_seconds=300))
    task = receipt["task_id"]
    ticket = receipt["notification"]["ticket"]
    original = eventually(lambda: owner.call("status", task_id=task),
                          lambda body: body["write_status"] == "written" and body.get("turn_id"))
    [(connection,)] = db_read(lab, "SELECT conn FROM subscription WHERE ticket=?", (ticket,))
    assert owner.kill() < 0
    lab.peers.wait_for("kimi", lambda row: row["event"] == "exit")
    with paused_startup_recovery(lab, after_scan=True) as (env, paused):
        reader = connect(lab, env=env)
        paused()
        assert reader.call("status", task_id=task)["recovery"]["state"] == "in_progress"
        # Call the scheduled read with the saved origin connection binding.
        with closing(open_state(lab.root)) as state:
            log = ModeBAuditLog(state)
            log.connection_id = connection
            broker = Broker(state, {"dsh_web_scheduled_check": True}, connection, command=lab.command,
                            state_dir=lab.root, codex_enabled=False)
            call = AuditCall(log, 1, "wait", {}, {"name": "dsh-mcp-client"}, {}, 0, 0)
            first = broker._scheduled_read(call, ticket)
            assert first["recovery"]["state"] == "in_progress" and first["state"] == "recovery_in_progress"
            assert first["ref"] == ref(original)
            broker.record_reply(call, first)
            _publish(log, call, body=first)
            repeated = broker._scheduled_read(_call(log, None, None, None, tool="wait", rpc=2), ticket)
            assert repeated["ref"] == first["ref"] and repeated["recovery"] == first["recovery"]
            assert repeated["state"] == "recovery_in_progress" and repeated["scheduled_check"]["allow_reschedule"]
            assert "event" not in repeated
        assert db_read(lab, "SELECT d.state FROM delivery d JOIN subscription s ON s.id=d.sub WHERE s.ticket=? AND d.event_key<>'answer_final'", (ticket,)) == [("consumed",)]


def test_schedule_followup_keeps_its_own_operation_and_inherited_interval(lab):
    plan_acp(lab, "kimi", "first", followup=("second", "followup answer"))
    owner = connect(lab, FLAG, family="dsh")
    first = owner.call("dispatch", **dispatch_args(lab, "kimi", "first", instruction="first",
                                                  progress_interval_seconds=300))
    task = first["task_id"]
    until(lambda: owner.call("status", task_id=task), lambda value: value["prompt_terminal"],
          description="original native terminal was not recorded")
    until(lambda: details(owner, task, "resource"), lambda value: value.get("attached") is False,
          description="original scheduled operation did not retire")
    second = owner.call("followup", task_id=task, request_key="second", instruction="second")
    assert "notification" in second, second
    assert second["notification"]["mode"] == "scheduled_check"
    assert first["operation_id"] != second["operation_id"]
    assert first["notification"]["ticket"] != second["notification"]["ticket"]
    assert db_read(lab, "SELECT DISTINCT json_extract(schedule,'$.progress_interval_seconds') FROM subscription") == [(300,)]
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
    # The callback writes a diagnostic. Let dispatch bind the scheduled read before that writer can run.
    lab.peers.plan("kimi", [startup[0], {"gate": "schedule-bound"}, *startup[1:], *first, changed,
                            {"gate": "finish"}, *terminal_steps(session, "done")])
    mcp = connect(lab, FLAG, family="dsh")
    receipt = mcp.dispatch("kimi", progress_interval_seconds=300)
    task = receipt["task_id"]
    notice = receipt["notification"]
    assert notice["mode"] == "scheduled_check" and notice["bound"] is True, notice
    read = notice["read"]["arguments"]
    assert read == {"notification_id": notice["ticket"], "seconds": 0}
    lab.peers.release("kimi", "schedule-bound")
    lab.peers.wait_gate("kimi", "finish")
    until(lambda: mcp.call("status", task_id=task),
          lambda row: (row.get("diagnostic") or {}).get("origin") == "native_callback_conflict",
          description="the conflicting native callback was not recorded")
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


def test_schedule_preserves_next_check_when_an_ended_observation_is_being_recovered(lab):
    from chancery.state.modeb_store import Ref

    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, answer(session, "observed original activity"),
        {"gate": "finish"}, *terminal_steps(session, "offline terminal"),
    ])
    mcp = connect(lab, FLAG, family="dsh")
    receipt = mcp.dispatch("kimi", progress_interval_seconds=300)
    lab.peers.wait_gate("kimi", "finish")
    original = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                          lambda head: bool(head.get("turn_id")) and head["write_status"] == "written")
    ticket = receipt["notification"]["ticket"]
    op = receipt["operation_id"]
    ref_saved = Ref(original["task_id"], op, original["turn_id"], original["provider"])
    with closing(open_state(lab.root)) as state:
        with state.write() as tx:
            state.notification_store.publish_event(tx, ref_saved, "observation_ended", "offline-local-end", {
                "reason": "controller_stopped", "source_ref": {"reason": "controller_stopped"},
            })
        read = receipt["notification"]["read"]["arguments"]
        local_end = mcp.call("wait", **read)
        assert local_end["event"] == "observation_ended" and local_end["ref"] == ref(original)
        assert local_end["scheduled_check"]["allow_reschedule"] and not local_end["prompt_terminal"]
        assert mcp.call("wait", **read)["scheduled_check"]["allow_reschedule"]
        lab.peers.release("kimi", "finish")
        eventually(lambda: mcp.call("status", task_id=receipt["task_id"]), lambda head: head["prompt_terminal"])
        finished = mcp.call("wait", **read)
        assert finished["event"] == "completed" and finished["ref"] == ref(original)
        assert not finished["scheduled_check"]["allow_reschedule"]
