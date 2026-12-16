"""Codex turn hook and desktop queue contract through independent local processes."""

from contextlib import closing
import json
import sqlite3
import subprocess
from time import sleep, time_ns

import pytest

from chancery.hosts import CODEX_CEILING_BYTES, modeb_codex
from chancery.common import fingerprint
from chancery.hosts.codex_wire import QUEUE_TIMEOUT, host_context
from chancery.state.modeb_store import ModeBState
from contract.test_hosts import (
    CODEX_THREAD, OTHER_THREAD, _Queue, _child_patch, _dispatch, _notification, _notify_status,
    _queue_args, _read_audit, _terminal, _wait_for_read_audit,
)
from fixtures.hosts import codex_queue
from fixtures.hosts.interaction_wire import (
    assert_receipt, permission, prefix, read_completed_result, selected, terminal_steps, until, update, waiting,
)
from mcp_cases import db_read, details, eventually, ref
from tests.contract.v024_cases import paused_startup_recovery

META = {"threadId": CODEX_THREAD}


def _completion(lab, mcp, provider, key, *, gate=None, connection=1):
    start, session = prefix(lab, provider, connection=connection)
    gated = [{"gate": gate}] if gate else []
    lab.peers.plan(provider, [*start, *gated, *terminal_steps(session, f"Offline result {key}")],
                   connection=connection)
    task = _dispatch(mcp, lab, provider=provider, key=key)
    assert task["task_id"], task
    if gate:
        lab.peers.wait_gate(provider, gate)
    else:
        _terminal(mcp, task["task_id"])
    return task


def _consume(lab, mcp, task):
    rpc = mcp.begin_call("wait", task_id=task, seconds=3, meta=META)
    assert mcp.receive_call(rpc)["prompt_terminal"] is True
    _read_audit(lab, mcp, rpc)


def _slot(lab):
    slots = []
    with ModeBState.open(lab.root) as state, state.read() as db:
        groups = db.execute("""
            SELECT json_extract(g.value,'$.group_id') AS id,m.value
            FROM state_meta g JOIN state_meta m
                ON m.ns='host' AND m.k='notice-group/'||json_extract(g.value,'$.group_id')
            WHERE g.ns='host' AND g.k LIKE 'active-reminder/%'
        """).fetchall()
        for group in groups:
            saved = json.loads(group["value"])
            slot = modeb_codex._queue_slot(db, state, group["id"], saved["session"], saved["context"])
            if slot is None or not slot[0]:
                continue
            delivery = modeb_codex._group_delivery(db, group["id"])
            queued = delivery is not None and json.loads(delivery["output_json"]).get("flushed") is True
            slots.append((group["id"], "queued" if queued else "unknown"))
    return slots


def _host_turn(lab):
    with ModeBState.open(lab.root) as state, state.read() as db:
        boundary = modeb_codex._turn(db, state, CODEX_THREAD, fingerprint(host_context(lab.env)))
        return None if boundary is None else (boundary[3], boundary[2])


def _age_slot(lab, notification, age_ns=(QUEUE_TIMEOUT + 1) * 1_000_000_000 + 1):
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        (changed,) = db.execute("""
            UPDATE call_audit SET timing_json=json_set(timing_json,'$.received_ns',?)
            WHERE tool='codex_notification_claim' AND json_extract(identity_json,'$.lineage.group_id')=?
            RETURNING invocation_id
        """, (time_ns() - age_ns, notification)).fetchone()
        assert changed


def test_codex_stop_and_notification_read_report_pending_original_recovery(lab):
    queue = _Queue(lab, "direct")
    queue.start("before-crash")
    owner = queue.serve(idle=False)
    task = _completion(lab, owner, "kimi", "pending-recovery", gate="original-live")
    original = until(lambda: owner.call("status", task_id=task["task_id"], meta=META),
                     lambda body: body["state"] == "running" and body.get("turn_id"),
                     description="original operation never became active")
    assert owner.kill() < 0
    eventually(lambda: lab.peers.events("kimi"), lambda rows: any(row["event"] == "exit" for row in rows))
    with paused_startup_recovery(lab, after_scan=True) as (env, paused):
        reader = queue.serve(idle=False, env=env)
        paused()
        assert reader.call("status", task_id=task["task_id"], meta=META)["recovery"]["state"] == "in_progress"
        notice = queue.stop("before-crash")
        assert notice is not None
        [item] = _notification(reader, notice)["pending"]
        assert ref(item) == ref(original)
        assert item["state"] == "recovery_in_progress" and item["recovery"]["state"] == "in_progress"
        assert "progress" not in item


def test_codex_busy_kimi_terminal_consumed_through_wait(lab):
    queue = _Queue(lab, "direct")
    queue.start("origin")  # The hook can observe a turn before the MCP first starts.
    mcp = queue.serve(idle=False)
    task = _completion(lab, mcp, "kimi", "k-finished", gate="finish")
    rpc = mcp.begin_call("wait", task_id=task["task_id"], seconds=25, meta=META)
    until(lambda: db_read(lab, "SELECT 1 FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'"), bool, description="ordinary wait did not register")
    lab.peers.release("kimi", "finish")
    assert mcp.receive_call(rpc)["prompt_terminal"] is True
    invocation, _, _ = _read_audit(lab, mcp, rpc)
    assert queue.stop("origin") is None
    proofs = db_read(lab, "SELECT consumption FROM delivery WHERE state='consumed' AND consumption IS NOT NULL")
    assert proofs and {json.loads(row[0])["invocation_id"] for row in proofs} == {invocation}
    assert _slot(lab) == [] and queue.events() == []


def test_codex_busy_dsh_consumed_and_other_candidate_continues_the_same_turn(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("origin")
    dsh = _completion(lab, mcp, "dsh", "d-consumed")
    _consume(lab, mcp, dsh["task_id"])
    kimi = _completion(lab, mcp, "kimi", "k-pending")
    assert _slot(lab) == [] and queue.events() == []
    notice = queue.stop("origin")
    rpc = mcp.begin_call("wait", rpc_id="stop-notice-read", meta=META, **_queue_args(notice))
    view = mcp.receive_call(rpc)
    [item] = view["pending"]
    assert item["task_id"] == kimi["task_id"]
    configuration = details(mcp, item["task_id"], "configuration", turn_id=item["turn_id"])
    assert item["turn_configuration"] == {key: value for key, value in configuration.items()
                                         if key not in ("session_id", "session_start_method")}
    assert item["answer_attribution"] == _terminal(mcp, item["task_id"])["answer_attribution"]
    invocation, _, _ = _read_audit(lab, mcp, rpc)
    assert queue.stop("origin") is None  # Duplicate initial hook.
    assert db_read(lab, """
        SELECT json_extract(value,'$.state') FROM state_meta WHERE ns='host' AND k LIKE 'turn/%'
    """) == [("continuing:origin",)]
    assert queue.stop("origin", continued=True) is None
    readback = _notification(mcp, notice)
    assert readback["delivery_state"] == "stop_output" and readback["source"] == "stop"
    [processed] = readback["processed"]
    assert processed["task_id"] == kimi["task_id"] and processed["processing_basis"]["invocation_id"] == invocation
    assert queue.events() == []


def test_codex_stop_coalesces_both_providers_and_can_pick_a_new_event_in_the_same_turn(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("coalesced")
    tasks = [_completion(lab, mcp, p, p) for p in ("kimi", "dsh")]
    notice = queue.stop("coalesced")
    assert {ref(item)["task_id"] for item in _notification(mcp, notice)["pending"]} == {
        task["task_id"] for task in tasks
    }
    later = _completion(lab, mcp, "dsh", "later-in-continuation", connection=2)
    [item] = _notification(mcp, queue.stop("coalesced", continued=True))["pending"]
    assert item["task_id"] == later["task_id"]
    assert queue.stop("coalesced", continued=True) is None
    assert db_read(lab, """
        SELECT DISTINCT json_extract(identity_json,'$.lineage.host_sequence')
        FROM call_audit WHERE tool='codex_notification_claim'
    """) == [(1,)]
    assert queue.events() == []


def test_codex_idle_new_event_is_queued_once_and_exact_marker_releases_the_slot(lab):
    queue = _Queue(lab, "direct")
    first = queue.serve()
    second = queue.serve()
    task = _completion(lab, first, "kimi", "post-stop", gate="after-idle")
    lab.peers.release("kimi", "after-idle")
    item = queue.enqueued()
    notification = _queue_args(item)["notification_id"]
    until(lambda: _slot(lab), lambda rows: rows == [(notification, "queued")], description="missing receipt")
    view = _notification(second, item)
    assert [pending["task_id"] for pending in view["pending"]] == [task["task_id"]]
    queue.idle("public-id-only", prompt=item["message"].split("。", 1)[1])
    queue.start("foreign-thread", thread=OTHER_THREAD, prompt=item["message"])
    assert _slot(lab) == [(notification, "queued")]
    queue.take(item, "queued-message")
    assert _slot(lab) == []
    assert _notification(first, item)["prompt_seen_turn_id"] == "queued-message"
    assert queue.stop("queued-message") is None
    later = _completion(lab, second, "dsh", "later-idle")
    next_item = queue.enqueued(2)
    assert [row[0] for row in queue.pending()] == [next_item["id"]]
    assert len(queue.events()) == 2 and next_item["id"] != item["id"]
    assert [row["task_id"] for row in _notification(second, next_item)["pending"]] == [later["task_id"]]
    # The queued reference still works when the MCP worker is switched off.
    disabled = queue.serve(enabled=False, idle=False)
    assert _notification(disabled, item)["delivery_state"] == "prompt_seen"


def test_codex_busy_long_permission_written_before_native_confirmation(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve("--kimi-permission-mode", "default", idle=False)
    queue.start("long-command")
    start, session = prefix(lab, "kimi")
    proof = update(session, "tool_call_update", toolCallId="offline-bash", status="completed")
    command = {"command": "sleep 20", "cwd": str(lab.workspace)}
    lab.peers.plan("kimi", [*start, *permission(session, command), selected(0, "approve_once"),
                            {"gate": "after-command"}, proof, {"gate": "finish"},
                            *terminal_steps(session, "long command finished")])
    task = _dispatch(mcp, lab, key="long-command")["task_id"]
    head, request = waiting(mcp, task, "permission")
    rpc = mcp.begin_call("respond", **request["permission_review"]["respond_args"], option_id="approve_once", meta=META)
    receipt = mcp.receive_call(rpc)
    assert_receipt(receipt, head, request)
    _read_audit(lab, mcp, rpc)
    lab.peers.wait_gate("kimi", "after-command")
    assert receipt["delivery"]["state"] == "sent" and receipt["write_status"] == "written"
    [(phase, evidence)] = db_read(lab, "SELECT phase,receipt FROM action WHERE action_id=?", (receipt["action_id"],))
    assert phase == "sent" and json.loads(evidence)["attempts"][-1]["native_confirmed"] is False
    assert queue.stop("long-command") is None
    assert queue.events() == [] and _slot(lab) == []
    lab.peers.release("kimi", "after-command")
    lab.peers.wait_gate("kimi", "finish")
    lab.peers.release("kimi", "finish")
    wake = queue.enqueued()
    queue.take(wake, "terminal-wake")
    readback = _notification(mcp, wake)
    assert readback["pending"] == []
    [item] = readback["processed"]
    assert item["event"] == "completed" and item["task_id"] == task
    assert item["processing_basis"]["source"] == "codex_prompt_hook"
    assert queue.stop("terminal-wake") is None and len(queue.events()) == 1


@pytest.mark.parametrize("present", ["missing", "stop-only", "start-only", "missing-stop", "missing-interrupt",
                                     "wrong-home", "unpaired-end"])
def test_codex_missing_or_partial_hooks_allow_ordinary_wait(lab, present):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    if present == "stop-only":
        assert queue.stop("turn") is None
    elif present == "start-only":
        queue.start("turn")
    elif present == "missing-stop":
        queue.start("previously-interrupted")
        assert queue.hook("Interrupt", "previously-interrupted").stdout == ""
        queue.start("turn")  # A normal end went unobserved.
    elif present == "missing-interrupt":
        queue.idle("previously-normal")
        queue.start("turn")  # An interruption went unobserved.
    elif present == "wrong-home":
        queue.idle("turn", env={"CODEX_HOME": str(lab.directory / "other-home")})
    elif present == "unpaired-end":
        queue.idle("earlier")
        assert queue.stop("no-start") is None
    task = _completion(lab, mcp, "kimi", present)
    readback = mcp.call("wait", task_id=task["task_id"], seconds=0, meta=META)
    status = readback["completion_notification"]
    assert status["fallback"] == "wait"
    if present in ("start-only", "missing-stop", "missing-interrupt"):
        expected = "awaiting_turn_completion"
    elif present == "unpaired-end":
        expected = "hook_turn_start_unobserved"
    else:
        expected = "hook_turn_unobserved"
    assert status["reason"] == expected
    assert readback["prompt_terminal"] is True and _slot(lab) == [] and queue.events() == []


def test_codex_interrupt_holds_notifications_until_the_next_normal_stop(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("first")
    queue.start("subagent", agent_type="worker")
    queue.start("current")
    assert queue.stop("first") is None
    run = queue.hook("SubagentStop", "current", stop_hook_active=False, agent_id="agent")
    assert (run.returncode, run.stdout, run.stderr) == (0, "", "")
    for name in ("first", "subagent"):
        run = queue.hook("Interrupt", name)
        assert (run.returncode, run.stdout, run.stderr) == (0, "", "")
    task = _completion(lab, mcp, "dsh", "finish-after-interrupt", gate="after-interrupt")
    initial = task["completion_notification"]
    assert initial["reason"] == "awaiting_turn_completion" and initial["fallback"] == "wait"
    assert initial["state"] == "unknown"
    assert _slot(lab) == [] and queue.events() == []
    run = queue.hook("Interrupt", "current")
    assert (run.returncode, run.stdout, run.stderr) == (0, "", "")
    assert queue.stop("current") is None
    assert _host_turn(lab) == ("current", "interrupted")
    lab.peers.release("dsh", "after-interrupt")
    _terminal(mcp, task["task_id"])

    # An oversized read checks the fallback without consuming the pending event.
    rpc = mcp.begin_call("wait", task_id=task["task_id"], seconds=0, meta=META,
                         rpc_id="interrupted-" + "r" * CODEX_CEILING_BYTES)
    result = mcp.receive_call(rpc)
    assert result["prompt_terminal"] is True
    assert result["completion_notification"]["reason"] == "hook_turn_interrupted"
    assert result["completion_notification"]["fallback"] == "wait"
    _, seq, audit = _read_audit(lab, mcp, rpc)
    assert audit["frame_bytes"] > CODEX_CEILING_BYTES
    _wait_for_read_audit(lab, seq)
    assert _slot(lab) == [] and queue.events() == []

    queue.start("next-user-turn")
    notice = queue.stop("next-user-turn")
    view = _notification(mcp, notice)
    assert view["delivery_state"] == "stop_output"
    assert [item["task_id"] for item in view["pending"]] == [task["task_id"]]
    assert db_read(lab, """
        SELECT json_extract(identity_json,'$.lineage.host_turn_id') FROM call_audit
        WHERE tool='codex_notification_claim' AND json_extract(identity_json,'$.lineage.group_id')=?
    """, (view["notification_id"],)) == [("next-user-turn",)]
    assert queue.stop("next-user-turn", continued=True) is None
    assert _slot(lab) == [] and queue.events() == []

    later = _completion(lab, mcp, "kimi", "finish-after-normal-stop")
    queued = queue.enqueued()
    assert [item["task_id"] for item in _notification(mcp, queued)["pending"]] == [later["task_id"]]
    assert len(queue.events()) == 1


def test_codex_interrupt_supersedes_the_stop_of_a_turn_continued_by_another_hook(lab):
    queue = _Queue(lab, "direct")
    queue.idle("original")
    # Our Stop passed, but a different hook kept the same turn running.
    run = queue.hook("Interrupt", "original")
    assert (run.returncode, run.stdout, run.stderr) == (0, "", "")
    assert queue.stop("original", continued=True) is None
    assert _host_turn(lab) == ("original", "interrupted")


@pytest.mark.parametrize("concurrent", ["other-stop", "start-after-claim"])
def test_codex_external_turn_race_can_only_leave_one_stale_wake(lab, concurrent):
    queue = _Queue(lab, "direct")
    if concurrent == "start-after-claim":
        env, paused, resume = _send_cut(lab, "after-reserve")
    else:
        env, paused, resume = None, None, None
    mcp = queue.serve(idle=False, env=env)
    queue.idle("origin")
    task = _completion(lab, mcp, "dsh", concurrent)
    if paused:
        until(paused.exists, bool, description="sender did not commit its reservation")
        queue.start("new-user-message")
        _consume(lab, mcp, task["task_id"])
        resume.touch()
        assert queue.stop("new-user-message") is None
    item = queue.enqueued()
    if concurrent == "other-stop":
        # Another handler blocked the original Stop after our handler passed it.
        _consume(lab, mcp, task["task_id"])
        assert queue.stop("origin", continued=True) is None
    _notify_status(mcp, task["task_id"], lambda value: value["state"] == "queued", "missing direct receipt")
    assert len(queue.pending()) == len(queue.events()) == 1
    queue.take(item, "one-stale-round")
    view = _notification(mcp, item)
    assert view["pending"] == view["unknown"] == []
    assert [row["task_id"] for row in view["processed"]] == [task["task_id"]]
    assert queue.stop("one-stale-round") is None
    assert queue.pending() == [] and len(queue.events()) == 1


def _send_cut(lab, boundary):
    paused, resume = lab.directory / "sender-paused", lab.directory / "sender-resume"
    env = _child_patch(lab, f"""
from pathlib import Path
from time import sleep
from chancery.hosts import codex_wire, modeb_codex
from chancery.hosts.codex_wire import Wire

paused = Path({str(paused)!r})
resume = Path({str(resume)!r})

def cut():
    if not paused.exists():
        paused.touch()
        while not resume.exists():
            sleep(.005)

boundary = {boundary!r}
deliver = modeb_codex._deliver
enqueue = Wire.enqueue
eligible = modeb_codex._eligible
group_send = modeb_codex._enqueue_group
run = codex_wire.subprocess.run
sent = False

def before_reserve(db, state, thread, context, **options):
    result = eligible(db, state, thread, context, **options)
    if boundary == "before-reserve" and result[0] and db.execute("PRAGMA query_only").fetchone()[0]:
        cut()
    return result

def before_and_after(state, thread, context, **options):
    global sent
    wire = options.get("wire")
    result = deliver(state, thread, context, **options)
    if boundary == "after-receipt" and wire is not None and sent:
        cut()
    return result

def around_enqueue(self, *args):
    global sent
    receipt = enqueue(self, *args)
    if boundary == "after-cli":
        cut()
    sent = True
    return receipt

def before_group_send(*args):
    if boundary == "after-reserve":
        cut()
    return group_send(*args)

def before_cli(args, **options):
    if boundary == "before-cli-launch" and args[1:2] == ["queue"]:
        cut()
    return run(args, **options)

modeb_codex._eligible = before_reserve
modeb_codex._deliver = before_and_after
modeb_codex._enqueue_group = before_group_send
Wire.enqueue = around_enqueue
codex_wire.subprocess.run = before_cli
""")
    return env, paused, resume


@pytest.mark.parametrize("mode", ["exit", "pause"])
@pytest.mark.parametrize("boundary", ["before-reserve", "after-reserve", "after-cli", "after-receipt"])
def test_codex_two_processes_at_each_send_boundary(lab, boundary, mode):
    queue = _Queue(lab, "direct")
    env, paused, resume = _send_cut(lab, boundary)
    first = queue.serve(env=env)
    old = _completion(lab, first, "kimi", "old")
    until(paused.exists, bool, description=f"first MCP never reached {boundary}")
    if mode == "exit":
        first.kill()
    second = queue.serve()
    if boundary == "before-reserve":
        sent = queue.enqueued()
        if mode == "pause":
            resume.touch()
            first.close()
        assert len(queue.events()) == 1 and _slot(lab)[0][0] == _queue_args(sent)["notification_id"]
        assert [item["task_id"] for item in _notification(second, sent)["pending"]] == [old["task_id"]]
        return

    [(notification, phase)] = _slot(lab)
    unknown = boundary != "after-receipt"
    assert phase == ("unknown" if unknown else "queued")
    old_view = second.call("wait", notification_id=notification, seconds=0, meta=META)
    assert old_view["delivery_state"] == phase and old_view["fallback"] == "wait"
    assert old_view["pending"][0]["task_id"] == old["task_id"]
    # An interruption ends the turn but does not qualify as a normal end for recovery.
    queue.start("interrupted")
    assert queue.hook("Interrupt", "interrupted").stdout == ""
    assert _slot(lab) == [(notification, phase)]
    newer = _completion(lab, second, "dsh", "new", gate="arrives-after-stop")
    queue.start("recovery")
    assert _slot(lab) == [(notification, phase)]
    assert queue.stop("recovery") is None
    assert _slot(lab) == [(notification, phase)]
    lab.peers.release("dsh", "arrives-after-stop")
    _terminal(second, newer["task_id"])
    if not unknown:
        assert len(queue.events()) == 1 and len(queue.pending()) == 1
        assert not second.call("wait", notification_id=notification, seconds=0, meta=META).get("possible_overlap")
        if mode == "pause":
            resume.touch()
            first.close()
        return

    # The already-recorded normal end suffices once the full send window expires.
    _age_slot(lab, notification)
    expected = 2 if boundary == "after-cli" else 1
    fresh = queue.enqueued(expected)
    new_id = _queue_args(fresh)["notification_id"]
    assert new_id != notification
    assert _notification(second, fresh)["pending"][0]["task_id"] == newer["task_id"]
    current = second.call("wait", notification_id=notification, seconds=0, meta=META)
    assert current["delivery_state"] == "unknown" and current["reason"] == "queue_send_unconfirmed"
    assert current["possible_overlap"] is True and current["fallback"] == "wait"
    assert current["release_reason"] == "later_normal_turn_and_cli_grace_elapsed"
    if mode == "pause":
        resume.touch()
        if boundary == "after-cli":
            until(lambda: second.call("wait", notification_id=notification, seconds=0, meta=META),
                  lambda current: current["delivery_state"] == "queued" and current["possible_overlap"],
                  description="late receipt was not merged into its old notification")
        first.close()
    assert len(queue.events()) == len(queue.pending()) == expected
    assert _slot(lab)[0][0] == new_id
    # No source replays the initial CLI. If it was sent, its own marker can still be recognized.
    old_items = [item for item in queue.events() if _queue_args(item)["notification_id"] == notification]
    assert len(old_items) == expected - 1
    if old_items:
        queue.take(old_items[0], "old-wake")
        assert _slot(lab)[0][0] == new_id
        current = _notification(second, old_items[0])
        assert current["delivery_state"] == "prompt_seen" and current["possible_overlap"] is True
        assert queue.stop("old-wake") is None


@pytest.mark.parametrize("mode", ["lost", "wrong-thread", "sqlite-receipt", "cli-io"])
def test_codex_unconfirmed_cli_receipt_can_overlap_only_after_a_normal_turn(lab, mode):
    queue = _Queue(lab, mode)
    env = None
    if mode == "sqlite-receipt":
        env = _child_patch(lab, """
import sqlite3
from chancery.state.modeb_store import NotificationStore

record = NotificationStore.record_delivery
failure_injected = False
def first_write_fails(self, tx, claim, receipt, **kwargs):
    global failure_injected
    if claim.recipient.host == "codex" and not failure_injected:
        failure_injected = True
        raise sqlite3.OperationalError("injected busy writing receipt")
    return record(self, tx, claim, receipt, **kwargs)
NotificationStore.record_delivery = first_write_fails
""")
    elif mode == "cli-io":
        env = _child_patch(lab, """
from chancery.hosts.codex_wire import subprocess

run = subprocess.run
calls = 0
def lose_output(argv, **kwargs):
    global calls
    result = run(argv, **kwargs)
    if argv[1:2] == ["queue"]:
        calls += 1
        if calls == 1:
            raise OSError("injected I/O failure after CLI submitted the message")
    return result
subprocess.run = lose_output
""")
    mcp = queue.serve(env=env)
    _completion(lab, mcp, "kimi", "receipt-failure")
    old = queue.enqueued()
    reason = {"sqlite-receipt": "queue_send_unconfirmed", "cli-io": "queue_execution_unconfirmed"}.get(
        mode, "queue_receipt_unconfirmed")
    before = until(lambda: _notification(mcp, old), lambda view: view["reason"] == reason,
                   description="unknown queue result was not recorded")
    assert before["delivery_state"] == "unknown" and before["fallback"] == "wait"
    assert before["queue_message_id"] is None and not before.get("possible_overlap")
    queue.idle("normal-after-unknown")
    _age_slot(lab, _queue_args(old)["notification_id"])
    (queue.control / "mode").write_text("direct", encoding="utf-8")
    later = _completion(lab, mcp, "dsh", "only-after-recovery")
    new = queue.enqueued(2)
    assert _notification(mcp, new)["pending"][0]["task_id"] == later["task_id"]
    assert _notification(mcp, old)["possible_overlap"] is True
    assert len(queue.events()) == len(queue.pending()) == 2


def test_codex_receipt_after_the_prompt_does_not_restore_the_old_slot(lab):
    queue = _Queue(lab, "direct")
    env, paused, resume = _send_cut(lab, "after-cli")
    first = queue.serve(env=env)
    _completion(lab, first, "kimi", "old")
    until(paused.exists, bool, description="first sender did not pause before saving its receipt")
    old = queue.enqueued()
    second = queue.serve()
    queue.take(old, "before-receipt")
    assert _notification(second, old)["delivery_state"] == "prompt_seen"
    assert queue.stop("before-receipt") is None
    _completion(lab, second, "dsh", "new")
    fresh = queue.enqueued(2)
    resume.touch()
    first.close()
    view = _notification(second, old)
    assert view["delivery_state"] == "prompt_seen" and view["queue_message_id"] == old["id"]
    assert not view.get("possible_overlap")
    assert _slot(lab)[0][0] == _queue_args(fresh)["notification_id"]
    assert [identity for identity, _ in queue.pending()] == [fresh["id"]]


def test_codex_normal_turn_keeps_a_slot_before_its_claim_deadline(lab):
    queue = _Queue(lab, "delayed-receipt")
    owner = queue.serve()
    other = queue.serve()
    _completion(lab, owner, "kimi", "first-send", gate="first")
    next_task = _completion(lab, other, "dsh", "new-after-normal-stop", gate="next")
    lab.peers.release("kimi", "first")
    old = queue.enqueued()
    notice = _queue_args(old)["notification_id"]
    queue.idle("normal-turn-during-cli")
    assert _slot(lab) == [(notice, "unknown")]
    lab.peers.release("dsh", "next")
    _terminal(other, next_task["task_id"])
    assert _slot(lab) == [(notice, "unknown")]
    (queue.control / "allow-receipt").touch()
    until(lambda: _slot(lab), lambda rows: rows == [(notice, "queued")], description="successful receipt missing")
    assert [row[0] for row in queue.pending()] == [old["id"]]
    assert len(queue.events()) == 1 and not _notification(other, old).get("possible_overlap")


def test_codex_two_timed_releases_can_leave_three_successful_queue_entries(lab):
    queue = _Queue(lab, "direct")
    first, second = queue.serve(), queue.serve()
    entries, tasks = [], []
    for number, (mcp, provider, connection) in enumerate(((first, "kimi", 1), (second, "dsh", 1),
                                                         (second, "kimi", 2)), 1):
        if entries:
            _age_slot(lab, _queue_args(entries[-1])["notification_id"])
            queue.idle(f"ordinary-turn-{number}")
        tasks.append(_completion(lab, mcp, provider, f"queued-{number}", connection=connection))
        entry = queue.enqueued(number)
        entries.append(entry)
        notice_id = _queue_args(entry)["notification_id"]
        until(lambda: _slot(lab), lambda rows: rows == [(notice_id, "queued")], description="receipt missing")
        assert [row[0] for row in queue.pending()] == [item["id"] for item in entries]

    assert len(queue.events()) == len({_queue_args(item)["notification_id"] for item in entries}) == 3
    for entry, task in zip(entries[:2], tasks[:2], strict=True):
        view = _notification(second, entry)
        assert view["delivery_state"] == "queued" and view["queue_message_id"] == entry["id"]
        assert view["possible_overlap"] is True and view["fallback"] == "wait"
        assert view["release_reason"] == "later_normal_turn_and_cli_grace_elapsed"
        assert task["task_id"] in {item["task_id"] for item in view["pending"] + view["processed"]}
    assert not _notification(second, entries[-1]).get("possible_overlap")


def test_codex_timed_release_marks_overlap_when_a_delayed_cli_is_still_running(lab):
    queue = _Queue(lab, "delayed-receipt")
    env, paused, resume = _send_cut(lab, "before-cli-launch")
    owner = queue.serve(env=env)
    original = _completion(lab, owner, "kimi", "late-launch")
    until(paused.exists, bool, description="the sender did not pause after computing the subprocess timeout")
    [(notice_id, phase)] = _slot(lab)
    assert phase == "unknown"
    other = queue.serve()
    queue.idle("normal-turn-before-cli")
    newer = _completion(lab, other, "dsh", "after-timed-release", gate="late-terminal")

    # Advance the persisted age through the pre-launch pause, then beyond the recovery window.
    _age_slot(lab, notice_id, 4_400_000_000)
    resume.touch()
    old = queue.enqueued()
    assert _queue_args(old)["notification_id"] == notice_id
    _age_slot(lab, notice_id)
    lab.peers.release("dsh", "late-terminal")
    fresh = queue.enqueued(2)
    view = _notification(other, old)
    assert view["delivery_state"] == "unknown" and view["queue_message_id"] is None
    assert view["possible_overlap"] is True and view["fallback"] == "wait"
    assert view["release_reason"] == "later_normal_turn_and_cli_grace_elapsed"
    assert {item["task_id"] for item in view["pending"]} == {original["task_id"]}
    assert {item["task_id"] for item in _notification(other, fresh)["pending"]} == {newer["task_id"]}
    assert [row[0] for row in queue.pending()] == [old["id"], fresh["id"]]

    (queue.control / "allow-receipt").touch()
    for entry in (old, fresh):
        confirmed = until(lambda: _notification(other, entry), lambda notice: notice["delivery_state"] == "queued",
                          description="late CLI receipt was not retained")
        assert confirmed["queue_message_id"] == entry["id"]
        if entry is old:
            assert confirmed["possible_overlap"] is True and confirmed["fallback"] == "wait"
            assert confirmed["release_reason"] == "later_normal_turn_and_cli_grace_elapsed"
    assert len(queue.events()) == 2


def test_codex_expired_window_before_cli_falls_back_to_the_original_wait(lab):
    queue = _Queue(lab, "direct")
    env, paused, resume = _send_cut(lab, "after-reserve")
    mcp = queue.serve(env=env)
    task = _completion(lab, mcp, "kimi", "expired-before-cli")
    until(paused.exists, bool, description="the sender did not pause before checking the send window")
    [(notice_id, phase)] = _slot(lab)
    assert phase == "unknown"
    _age_slot(lab, notice_id, 5_350_000_000)
    resume.touch()
    result = until(lambda: mcp.call("wait", task_id=task["task_id"], seconds=0, meta=META),
                   lambda body: body["completion_notification"]["reason"] == "queue_send_deadline_elapsed",
                   description="the expired window was not recorded")
    assert result["task_id"] == task["task_id"] and result["prompt_terminal"] is True
    notice = result["completion_notification"]
    assert notice["notification_id"] == notice_id and notice["fallback"] == "wait"
    assert notice["state"] == "unknown" and notice["queue_message_id"] is None
    assert not notice.get("possible_overlap")
    assert _slot(lab) == [(notice_id, "unknown")] and queue.events() == []


def _failed_prompt(lab, queue, turn, **fields):
    env = _child_patch(lab, "from chancery.hosts import modeb_codex\nmodeb_codex.PROMPT_WRITE_SECONDS = .75\n")
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db:
        db.execute("BEGIN IMMEDIATE")
        queue.start(turn, env=env, **fields)
    assert db_read(lab, """
        SELECT 1 FROM call_audit WHERE tool='codex_prompt_submit'
        AND json_extract(identity_json,'$.lineage.host_turn_id')=?
    """, (turn,)) == []


def test_codex_prompt_retries_a_real_sqlite_write_lock_within_the_hook_budget(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    retrying = lab.directory / "prompt-retrying"
    env = _child_patch(lab, f"""
from pathlib import Path
from chancery import hosts

sleep = hosts.sleep
def report_retry(seconds):
    Path({str(retrying)!r}).touch()
    sleep(seconds)
hosts.sleep = report_retry
""")
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db:
        db.execute("BEGIN IMMEDIATE")
        hook = lab.start(lab.command, "hook", "codex", "--state-dir", lab.root, env=env, text=True)
        hook.stdin.write(json.dumps({"hook_event_name": "UserPromptSubmit", "session_id": CODEX_THREAD,
                                     "turn_id": "retry", "prompt": "user starts a turn"}))
        hook.stdin.close()
        until(retrying.exists, bool, description="the first locked write did not cause a retry")
        db.commit()
        assert hook.wait(timeout=30) == 0 and hook.stdout.read() == hook.stderr.read() == ""
    task = _completion(lab, mcp, "dsh", "during-retried-round")
    assert _slot(lab) == [] and queue.pending() == []
    [item] = _notification(mcp, queue.stop("retry"))["pending"]
    assert item["task_id"] == task["task_id"]


def test_codex_unsubscribed_prompt_does_not_wait_for_a_busy_database(lab):
    queue = _Queue(lab, "direct")
    queue.serve()
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db:
        db.execute("BEGIN IMMEDIATE")
        result = lab.cli("hook", "codex", "--state-dir", lab.root, input={
            "hook_event_name": "UserPromptSubmit", "session_id": OTHER_THREAD,
            "turn_id": "unrelated-prompt", "prompt": "A regular user input",
        }, timeout=2)
        assert (result.returncode, result.stdout, result.stderr) == (0, "", "")
        assert db.execute("""
            SELECT 1 FROM state_meta WHERE ns='host' AND k GLOB 'turn/*'
            AND json_extract(value,'$.state')='busy:unrelated-prompt'
        """).fetchone() is None


def test_codex_queue_marker_adds_context_only_to_the_bound_thread_once(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    task = _completion(lab, mcp, "kimi", "marker-context")
    assert task["notification"]["mode"] == "event_wake"
    assert task["notification"]["bound"] and task["notification"]["can_end_turn"]
    queued = queue.enqueued()
    marker = queued["message"]
    assert marker.startswith("机枢院提醒 [") and "事件入口 wait" in marker
    assert "调用" not in marker and task["task_id"] not in marker
    assert queue.start("forged-marker", prompt=marker + "extra") is None
    assert queue.start("wrong-thread", prompt=marker, thread=OTHER_THREAD) is None
    assert queue.start("wrong-context", prompt=marker, env={"CODEX_HOME": str(lab.directory / "other-home")}) is None
    assert db_read(lab, "SELECT 1 FROM delivery WHERE state='consumed'") == []
    context = queue.start("original-marker", prompt=marker)
    assert context["notification_id"] == _queue_args(queued)["notification_id"]
    [event] = context["events"]
    assert event["ref"]["operation_id"] == task["operation_id"] and event["event"] == "completed"
    [(saved, audit)] = db_read(lab, """
        SELECT d.consumption,a.output_json FROM delivery d JOIN call_audit a
        ON a.invocation_id=json_extract(d.consumption,'$.invocation_id')
        WHERE d.state='consumed' AND a.tool='codex_prompt_group_delivery'
    """)
    assert json.loads(saved)["frame_bytes"] == json.loads(audit)["bytes_written"]
    readback = _notification(mcp, queued)
    assert readback["pending"] == [] and readback["processed"][0]["ref"] == event["ref"]
    assert queue.start("replayed-marker", prompt=marker) is None
    original = _terminal(mcp, task["task_id"])
    page = read_completed_result(mcp, event, original, meta=META)
    assert page["text"] == "Offline result marker-context" and page["answer_attribution"] == event["answer_attribution"]
    with ModeBState.open(lab.root) as reopened, reopened.read() as db:
        assert db.execute("SELECT count(*) FROM delivery WHERE state='consumed'").fetchone()[0] == 1


def test_codex_queue_marker_short_output_leaves_its_original_event_readable(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    task = _completion(lab, mcp, "kimi", "short-marker-detail")
    queued = queue.enqueued()
    env = _child_patch(lab, """
import sys
from types import SimpleNamespace

stdout = sys.stdout
output = stdout.buffer
sys.stdout = SimpleNamespace(flush=stdout.flush, buffer=SimpleNamespace(
    write=lambda frame: output.write(frame[:16]), flush=output.flush,
))
""")
    run = queue.hook("UserPromptSubmit", "short-marker", prompt=queued["message"], env=env)
    assert (run.returncode, len(run.stdout), run.stderr) == (0, 16, "")
    assert db_read(lab, "SELECT consumption FROM delivery WHERE state='consumed'") == []
    assert queue.start("replayed-short-marker", prompt=queued["message"]) is None
    readback = _notification(mcp, queued)
    assert readback["delivery_state"] == "prompt_seen"
    [pending] = readback["pending"]
    assert pending["operation_id"] == task["operation_id"] and pending["prompt_terminal"] is True


def test_codex_notification_read_is_bounded_to_its_claimed_revisions_and_context(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    task = _completion(lab, mcp, "kimi", "single-claimed-original")
    queued = queue.enqueued()
    notice = _queue_args(queued)
    from chancery.hosts.modeb import delivery_rows
    from chancery.state.modeb_schema import read_meta
    from tests.unit.test_modeb_hosts import _subscribe, _terminal as seed_terminal

    unrelated = {}
    key = f"notice-group/{notice['notification_id']}"
    with ModeBState.open(lab.root) as state:
        with state.read() as db:
            group = read_meta(db, "host", key)
        for index in range(127):
            operation = seed_terminal(state, f"unrelated-{index}", answer=None)
            ticket = _subscribe(state, operation, group["session"], group["context"])
            with state.read() as db:
                row, = delivery_rows(db, ticket=ticket, key="completed")
            unrelated[operation.operation_id] = row["notification_id"]
    rpc = mcp.begin_call("wait", meta=META, **notice)
    view = mcp.receive_call(rpc)
    assert mcp.wire_size(rpc) <= CODEX_CEILING_BYTES
    [original] = view["pending"]
    assert original["operation_id"] == task["operation_id"]
    assert view["processed"] == view["unknown"] == []
    other_context = queue.serve(enabled=False, idle=False, env={"CODEX_HOME": str(lab.directory / "other-home")})
    assert other_context.call("wait", meta=META, **notice)["code"] == "binding_mismatch"

    # Groups already persisted with more claims than fit one frame still page exactly.
    with ModeBState.open(lab.root) as state, state.write() as tx:
        tx.put_meta("host", key, {**group, "events": [*group["events"], *unrelated.values()]})
    remaining = {*unrelated, task["operation_id"]}
    read = notice
    pages = 0
    while read:
        rpc = mcp.begin_call("wait", meta=META, **read)
        page = mcp.receive_call(rpc)
        assert mcp.wire_size(rpc) <= CODEX_CEILING_BYTES
        operations = {event["operation_id"] for bucket in ("pending", "processed", "unknown") for event in page[bucket]}
        assert operations and operations <= remaining
        remaining -= operations
        pages += 1
        read = page.get("next_read", {}).get("arguments")
    assert pages > 1 and not remaining


def test_codex_prompt_retry_exhaustion_can_leave_one_stale_wake(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    _failed_prompt(lab, queue, "unrecorded-turn")
    task = _completion(lab, mcp, "kimi", "completed-in-unrecorded-round")
    old = queue.enqueued()
    _consume(lab, mcp, task["task_id"])
    assert queue.stop("unrecorded-turn") is None
    later = _completion(lab, mcp, "dsh", "while-start-unobserved")
    state = mcp.call("wait", task_id=later["task_id"], seconds=0, meta=META)["completion_notification"]
    assert state["reason"] == "hook_turn_start_unobserved" and state["fallback"] == "wait"
    assert len(queue.events()) == len(queue.pending()) == 1
    queue.take(old, "one-stale-wake")
    readback = _notification(mcp, old)
    assert [item["task_id"] for item in readback["processed"]] == [task["task_id"]]
    assert queue.stop("one-stale-wake") is None and queue.pending() == []


def test_codex_recovers_a_confirmed_queue_slot_when_the_marker_write_was_lost(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    _completion(lab, mcp, "kimi", "confirmed-but-lost-marker")
    old = queue.enqueued()
    notice = _queue_args(old)["notification_id"]
    until(lambda: _slot(lab), lambda rows: rows == [(notice, "queued")], description="missing first receipt")
    with closing(codex_queue.connect(queue.home)) as db:
        codex_queue.take(db, old["id"])
    _failed_prompt(lab, queue, "marker-not-recorded", prompt=old["message"])
    assert queue.stop("marker-not-recorded") is None
    _age_slot(lab, notice)
    queue.start("interruption-only")
    assert queue.hook("Interrupt", "interruption-only").stdout == ""
    assert _slot(lab) == [(notice, "queued")] and queue.pending() == []
    queue.idle("normal-after-missed-marker")
    until(lambda: _slot(lab), lambda rows: not rows, description="confirmed slot was not recovered")
    queue.idle("second-normal-round")
    newer = _completion(lab, mcp, "dsh", "after-recovery-of-known-slot")
    fresh = queue.enqueued(2)
    assert newer["task_id"] in {item["task_id"] for item in _notification(mcp, fresh)["pending"]}
    view = _notification(mcp, old)
    assert view["delivery_state"] == "queued" and view["queue_message_id"] == old["id"]
    assert view["possible_overlap"] is True and view["fallback"] == "wait"
    assert view["release_reason"] == "later_normal_turn_and_cli_grace_elapsed" and "prompt_seen_turn_id" not in view
    assert [row[0] for row in queue.pending()] == [fresh["id"]]


@pytest.mark.parametrize("fault", ["crash", "timeout", "after-reserve", "short-output", "sqlite-busy"])
def test_codex_hook_failure_preserves_pending_work_and_describes_fallback(lab, fault):
    queue = _Queue(lab, "direct")
    fault_entered = lab.directory / "stop-timeout-entered"
    resume_replay = lab.directory / "resume-boundary-replay"
    before_reservation = fault in ("crash", "timeout", "sqlite-busy")
    env = _child_patch(lab, f"""
import os
from pathlib import Path
from signal import pause
import sys
from chancery.hosts import modeb_codex

emit = modeb_codex._write
fault = {fault!r}
replay = modeb_codex.recover_ends

def held_replay(*args, **kwargs):
    if not Path({str(resume_replay)!r}).exists():
        if kwargs.get("leased") is not None:
            kwargs["leased"].append("fixture")
        return
    return replay(*args, **kwargs)

def missing_end(*args, **kwargs):
    if fault == "timeout":
        Path({str(fault_entered)!r}).touch()
        pause()
    os._exit(91)

class ShortOutput:
    def write(self, data):
        return len(data) - 1

def broken_output(output, frame):
    if fault == "after-reserve":
        os._exit(92)
    return emit(ShortOutput(), frame)

if sys.argv[1:2] == ["serve"] and {before_reservation!r}:
    modeb_codex.recover_ends = held_replay
elif sys.argv[1:3] == ["hook", "codex"] and fault in ("crash", "timeout"):
    modeb_codex._apply_end = missing_end
elif sys.argv[1:3] == ["hook", "codex"] and fault in ("after-reserve", "short-output"):
    modeb_codex._write = broken_output
""")
    mcp = queue.serve(idle=False, env=env)
    queue.start("stop-fault")
    task = _completion(lab, mcp, "kimi", fault)
    if fault == "sqlite-busy":
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db:
            db.execute("BEGIN IMMEDIATE")
            run = queue.hook("Stop", "stop-fault", stop_hook_active=False, env=env)
            assert (run.returncode, run.stdout, run.stderr) == (0, "", "")
    elif fault == "timeout":
        hook = lab.start(lab.command, "hook", "codex", "--state-dir", lab.root, env=env, text=True)
        try:
            hook.stdin.write(json.dumps({"hook_event_name": "Stop", "session_id": CODEX_THREAD,
                                         "turn_id": "stop-fault", "stop_hook_active": False}))
            hook.stdin.close()
            until(fault_entered.exists, bool, description="Stop did not enter the injected stall")
            with pytest.raises(subprocess.TimeoutExpired):
                hook.wait(timeout=.5)
        finally:
            if hook.poll() is None:
                hook.kill()
            hook.wait(timeout=30)
    else:
        run = queue.hook("Stop", "stop-fault", stop_hook_active=False, env=env)
        assert run.returncode == {"crash": 91, "after-reserve": 92, "short-output": 0}[fault]
        assert (run.stdout, run.stderr) == ("", "")
    rpc = mcp.begin_call("wait", rpc_id="stop-fallback", task_id=task["task_id"], seconds=0, meta=META)
    original = mcp.receive_call(rpc)
    status = original["completion_notification"]
    assert original["prompt_terminal"] is True and _slot(lab) == [] and queue.events() == []
    assert status["state"] == "unknown" and status["fallback"] == "wait"
    reason = {"after-reserve": "stop_output_unconfirmed", "short-output": "stop_output_failed"}.get(
        fault, "awaiting_turn_completion")
    assert status["reason"] == reason
    if "notification_id" in status:
        old = mcp.call("wait", notification_id=status["notification_id"], seconds=0, meta=META)
        assert old["delivery_state"] == "unknown" and old["reason"] == reason and old["fallback"] == "wait"
        [item] = old["processed"] or old["pending"]
        assert item["task_id"] == task["task_id"]
    if before_reservation:
        # Verify the fallback before replay can change the host turn to idle.
        # Then recover the boundary and ensure the audited read prevents a wake.
        _, seq, _ = _read_audit(lab, mcp, rpc)
        _wait_for_read_audit(lab, seq)
        resume_replay.touch()
        until(lambda: _host_turn(lab), lambda turn: turn == ("stop-fault", "idle"),
              description="the abandoned Stop boundary was not recovered")
        assert _slot(lab) == [] and queue.events() == []


@pytest.mark.parametrize("sample", ["permission-reply", "oversized-terminal"])
def test_codex_stop_keeps_unpublished_wait_in_the_same_turn(lab, sample):
    queue = _Queue(lab, "direct")
    waiting_audit, allow_wait = lab.directory / "wait-audit-held", lab.directory / "allow-wait-audit"
    replying_audit, allow_reply = lab.directory / "reply-audit-held", lab.directory / "allow-reply-audit"
    env = _child_patch(lab, f"""
from pathlib import Path
from time import sleep
from chancery.state.modeb_audit import ModeBAuditLog

publish = ModeBAuditLog._publish_ready
def delay_publication(self, call):
    if isinstance(call.rpc_id, str) and call.rpc_id.startswith("held-wait-"):
        entered, ready = {str(waiting_audit)!r}, {str(allow_wait)!r}
    elif call.rpc_id == "held-respond":
        entered, ready = {str(replying_audit)!r}, {str(allow_reply)!r}
    else:
        return publish(self, call)
    Path(entered).touch()
    while not Path(ready).exists():
        sleep(.005)
    return publish(self, call)
ModeBAuditLog._publish_ready = delay_publication
""")
    mcp = queue.serve("--kimi-permission-mode", "default", idle=False, env=env)
    queue.start("publishing")
    interaction = sample == "permission-reply"
    if interaction:
        start, session = prefix(lab, "kimi")
        command = {"command": "sleep 20", "cwd": str(lab.workspace)}
        lab.peers.plan("kimi", [*start, {"gate": "provider-reply"}, *permission(session, command),
                                selected(0, "approve_once"), {"gate": "hold-native-confirmation"}])
        task = _dispatch(mcp, lab, provider="kimi", key=sample)
        lab.peers.wait_gate("kimi", "provider-reply")
    else:
        task = _completion(lab, mcp, "kimi", sample, gate="provider-reply")
    wait_rpc = mcp.begin_call("wait", task_id=task["task_id"], seconds=25, meta=META,
                              rpc_id="held-wait-" + ("permission" if interaction else "r" * 35_425))
    until(lambda: db_read(lab, "SELECT 1 FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'"), bool, description="ordinary wait did not register")
    lab.peers.release("kimi", "provider-reply")
    head = mcp.receive_call(wait_rpc)
    until(waiting_audit.exists, bool, description="wait was not blocked after writing stdout")
    if interaction:
        [request] = head["pending_requests"]
        reply_rpc = mcp.begin_call("respond", **request["permission_review"]["respond_args"],
                                   option_id="approve_once", meta=META, rpc_id="held-respond")
        receipt = mcp.receive_call(reply_rpc)
        assert_receipt(receipt, head, request)
        assert mcp.wire_size(reply_rpc) <= CODEX_CEILING_BYTES
        lab.peers.wait_gate("kimi", "hold-native-confirmation")
    else:
        assert head["prompt_terminal"] is True and mcp.wire_size(wait_rpc) > CODEX_CEILING_BYTES

    assert db_read(lab, "SELECT 1 FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'") == [(1,)]
    notice = queue.stop("publishing")
    assert notice is not None and queue.events() == [] and _slot(lab) == []
    allow_wait.touch()
    _read_audit(lab, mcp, wait_rpc)
    assert db_read(lab, "SELECT 1 FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'") == []
    if interaction:
        until(replying_audit.exists, bool, description="respond was not blocked after publishing wait")
        assert db_read(lab, "SELECT published_seq FROM call_audit WHERE tool='respond'") == [(None,)]
        assert queue.events() == [] and _slot(lab) == []
        allow_reply.touch()
        invocation, _, _ = _read_audit(lab, mcp, reply_rpc)
    view = _notification(mcp, notice)
    [item] = view["confirmation_pending" if interaction else "pending"]
    assert item["task_id"] == task["task_id"]
    if interaction:
        assert ref(item) == ref(head) and item["request_id"] == request["request_id"]
        assert item["reason"] == "reply_written_native_confirmation_pending"
        [action] = [row for row in details(mcp, task["task_id"], "actions")
                    if row["action_id"] == receipt["action_id"]]
        assert item["reply_basis"] == {
            "source": "codex_respond", "invocation_id": invocation,
            "connection_id": mcp.call("info")["connection_id"], "frame_bytes": mcp.wire_size(reply_rpc),
            "action_id": receipt["action_id"], "attempt_no": action["attempt"],
            "generation": request["generation"],
        }
        assert action["phase"] == "sent" and action["kind"] == "reply"
    assert queue.stop("publishing", continued=True) is None
    assert _host_turn(lab) == ("publishing", "idle")
    assert queue.events() == [] and _slot(lab) == []


@pytest.mark.parametrize("lock_stage", ["unlocked", "registration", "publication"])
def test_codex_wait_registration_controls_idle_wake_under_write_contention(lab, lock_stage):
    queue = _Queue(lab, "direct")
    allow_tick, tick_done = (lab.directory / name for name in ("allow-tick", "tick-done"))
    allow_audit, writing_audit = (lab.directory / name for name in ("allow-read-audit", "writing-read-audit"))
    rpc_id = "read-before-idle-wake"
    env = _child_patch(lab, f"""
from pathlib import Path
from time import sleep
from chancery.hosts import modeb_codex
from chancery.state.modeb_audit import ModeBAuditLog

tick = modeb_codex._deliver
publish = ModeBAuditLog._publish_ready

def gated_tick(*args, **options):
    if options.get("wire") is None or Path({str(allow_tick)!r}).exists():
        result = tick(*args, **options)
        Path({str(tick_done)!r}).touch()
        return result
    return False

def gated_audit(self, call):
    if call.rpc_id == {rpc_id!r}:
        while not Path({str(allow_audit)!r}).exists():
            sleep(.005)
        Path({str(writing_audit)!r}).touch()
    return publish(self, call)

modeb_codex._deliver = gated_tick
ModeBAuditLog._publish_ready = gated_audit
""")
    owner = queue.serve(idle=False, env=env)
    reader = owner if lock_stage == "publication" else queue.serve(idle=False, env=env)
    waiting_sql = """SELECT paths.value FROM state_meta m JOIN json_each(m.value,'$.bindings') paths
                     WHERE m.ns='host' AND m.k LIKE 'wait/%'"""
    if lock_stage == "publication":
        queue.start("original-turn")
        start, session = prefix(lab, "dsh")
        lab.peers.plan("dsh", [*start, {"gate": "finish-task"}, *terminal_steps(session, "Done")])
        task = _dispatch(owner, lab, provider="dsh", key="idle-wake-lock-test")["task_id"]
        lab.peers.wait_gate("dsh", "finish-task")
        reader.begin_call("wait", task_id=task, seconds=25, meta=META, rpc_id=rpc_id)
        until(lambda: db_read(lab, waiting_sql), lambda rows: rows == [(task,)],
              description="wait did not register before the thread went idle")
        assert queue.stop("original-turn") is None
        lab.peers.release("dsh", "finish-task")
    else:
        queue.idle("original-turn")
        task = _completion(lab, owner, "dsh", "idle-wake-lock-test")["task_id"]

    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        if lock_stage == "registration":
            db.execute("BEGIN IMMEDIATE")
        if lock_stage != "publication":
            reader.begin_call("wait", task_id=task, seconds=0, meta=META, rpc_id=rpc_id)
        assert reader.receive_call(rpc_id, timeout=1)["prompt_terminal"] is True
        expected_waits = [] if lock_stage == "registration" else [(task,)]
        assert db.execute(waiting_sql).fetchall() == expected_waits
        if lock_stage == "publication":
            db.execute("BEGIN IMMEDIATE")
            allow_audit.touch()
            until(writing_audit.exists, bool, description="audit publication did not start")
            sleep(.2)
            assert db.execute(waiting_sql).fetchall() == [(task,)]
            assert not db.execute("SELECT 1 FROM call_audit WHERE rpc=? AND published_seq IS NOT NULL",
                                  (json.dumps(rpc_id),)).fetchone()

    allow_tick.touch()
    with ModeBState.open(lab.root) as state:
        state.changes.publish()
    until(tick_done.exists, bool, description="idle worker did not check for a reminder")
    if lock_stage == "registration":
        notice = queue.enqueued()
    else:
        assert queue.events() == []
    allow_audit.touch()
    invocation, seq, audit = _read_audit(lab, reader, rpc_id)
    observations = audit["host_observations"]
    assert len({ticket for ticket, _, _ in observations}) == 1
    assert {kind for _, kind, _ in observations} <= {"completed", "answer_final"}
    _wait_for_read_audit(lab, seq)
    assert db_read(lab, waiting_sql) == []
    if lock_stage == "registration":
        queue.take(notice, "stale-wake")
        view = _notification(reader, notice)
        assert view["pending"] == [] and [item["task_id"] for item in view["processed"]] == [task]
        assert view["processed"][0]["processing_basis"]["invocation_id"] == invocation
        assert queue.stop("stale-wake") is None and len(queue.events()) == 1
    else:
        assert queue.events() == []


@pytest.mark.parametrize("enabled", [False, True], ids=["reminders-off", "reminders-on"])
def test_codex_status_wait_and_notification_return_during_an_external_write_lock(lab, enabled):
    queue = _Queue(lab, "direct")
    env = _child_patch(lab, "from chancery.state import modeb_audit\nmodeb_audit._verify_reads = lambda *args, **kwargs: False\n")
    owner = queue.serve(idle=False, env=env)
    queue.start("original")
    old = _completion(lab, owner, "dsh", "old-completion")
    notice = queue.stop("original")
    assert notice is not None
    rpc = owner.begin_call("status", task_id=old["task_id"], meta=META, rpc_id="published-consumption")
    assert owner.receive_call(rpc)["prompt_terminal"] is True
    invocation, _, _ = _read_audit(lab, owner, rpc)
    new = _completion(lab, owner, "kimi", "new-completion")
    owner.close()
    reader = queue.serve(enabled=enabled, idle=False, env=env)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("BEGIN IMMEDIATE")
        status = reader.begin_call("status", task_id=new["task_id"], meta=META, rpc_id="locked-status")
        assert reader.receive_call(status, timeout=1)["prompt_terminal"] is True
        wait = reader.begin_call("wait", task_id=old["task_id"], seconds=0, meta=META, rpc_id="locked-wait")
        assert reader.receive_call(wait, timeout=1)["prompt_terminal"] is True
        notification = reader.begin_call("wait", meta=META, rpc_id="locked-notification", **_queue_args(notice))
        view = reader.receive_call(notification, timeout=1)
        assert view["pending"] == [] and view["unknown"] == []
        [processed] = view["processed"]
        assert processed["task_id"] == old["task_id"] and processed["processing_basis"]["invocation_id"] == invocation
        assert db.execute("SELECT consumption FROM delivery WHERE state='consumed'").fetchall() == []
        assert db.execute("SELECT 1 FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'").fetchall() == []
    if not enabled:
        for rpc in (status, wait, notification):
            assert not any(json.loads(raw).get("host_observations") for raw, in db_read(
                lab, "SELECT output_json FROM call_audit WHERE rpc=? AND published_seq IS NOT NULL", (json.dumps(rpc),),
            ))
        assert db_read(lab, "SELECT consumption FROM delivery WHERE state='consumed'") == []
        assert db_read(lab, "SELECT 1 FROM state_meta WHERE ns='host' AND k LIKE 'wait/%'") == []


def test_codex_stop_adoption_stays_unknown_when_another_hook_continues_the_same_turn(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve(idle=False)
    queue.start("ignored-output")
    task = _completion(lab, mcp, "dsh", "stop-exits-after-writing")
    env = _child_patch(lab, """
import os
from chancery.hosts import modeb_codex

deliver = modeb_codex._deliver
def emit_and_exit(*args, **options):
    result = deliver(*args, **options)
    if options.get("stop_output") is not None:
        os._exit(9)
    return result
modeb_codex._deliver = emit_and_exit
""")
    run = queue.hook("Stop", "ignored-output", stop_hook_active=False, env=env)
    assert run.returncode == 9 and not run.stderr
    output = json.loads(run.stdout)
    assert output["decision"] == "block"
    notice = {"message": output["reason"]}
    identifier = _queue_args(notice)["notification_id"]
    status_rpc = mcp.begin_call("status", task_id=task["task_id"], meta=META)
    status = mcp.receive_call(status_rpc)["completion_notification"]
    assert status["state"] == "stop_output" and status["reason"] == "stop_stdout_written"
    assert status["host_adoption"] == "unknown" and status["fallback"] == "wait"
    assert status["notification_id"] == identifier
    proof = """SELECT output_json FROM call_audit WHERE tool='codex_notification_delivery'
               AND json_extract(identity_json,'$.lineage.group_id')=?"""
    stored = db_read(lab, proof, (identifier,))
    # Another hook continued the original turn. The caller got the ID from status.
    rpc = mcp.begin_call("wait", rpc_id="same-turn-notice-read", meta=META,
                         notification_id=status["notification_id"], seconds=0)
    view = mcp.receive_call(rpc)
    assert view["delivery_state"] == "stop_output" and view["host_adoption"] == "unknown"
    assert view["fallback"] == "wait" and "host_adoption_basis" not in view
    status_invocation, _, status_audit = _read_audit(lab, mcp, status_rpc)
    assert status_audit["is_error"] is False
    assert queue.stop("ignored-output", continued=True) is None
    final = _notification(mcp, notice)
    assert final["delivery_state"] == "stop_output" and final["host_adoption"] == "unknown"
    [item] = final["processed"]
    assert item["task_id"] == task["task_id"]
    assert item["processing_basis"]["invocation_id"] == status_invocation
    assert db_read(lab, proof, (identifier,)) == stored
    assert "seen" not in json.loads(stored[0][0]) and queue.events() == []


def test_codex_private_queue_receipt_limit_counts_raw_bytes(lab):
    queue = _Queue(lab, "invalid-utf8")
    mcp = queue.serve()
    _completion(lab, mcp, "dsh", "invalid-queue-receipt")
    notice = queue.enqueued()
    identifier = _queue_args(notice)["notification_id"]
    until(lambda: _notification(mcp, notice), lambda view: view["reason"] == "queue_receipt_unconfirmed",
          description="invalid receipt was not recorded")
    [(raw,)] = db_read(lab, """
        SELECT output_json FROM call_audit WHERE tool='codex_notification_delivery'
        AND json_extract(identity_json,'$.lineage.group_id')=?
    """, (identifier,))
    receipt = json.loads(raw)["queue_receipt"]
    assert receipt["stdout"] == "\\xff" * 4096 and len(receipt["stdout"].encode()) == 16384
    assert receipt["stdout_truncated"] is False and receipt["queue_message_id"] is None
