"""Recover original reminders after both registered Claude hooks exit."""

from contextlib import closing
from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3
from uuid import uuid4

import pytest

from chancery.state.modeb_store import ModeBState
from tests.contract.mcp_cases import db_read, eventually
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v025_hosts import ClaudeHooks
from tests.contract.v024_cases import connect, dispatch_args, plan_acp


EXIT_CONTROL = """
import os
import sys
import threading
import time
from pathlib import Path

if sys.argv[1:3] == ['hook', 'watch']:
    from chancery.hosts import modeb_claude
    original = modeb_claude._observe

    def instrument(state, session, output, *, hook_event, **kwargs):
        root = Path(__file__).parent
        if hook_event == 'Stop':
            acquire = state.leases.try_acquire
            def observed_owner(kind, key, **options):
                lease = acquire(kind, key, **options)
                if kind == 'host' and key.startswith('watch:') and lease is None:
                    (root/'standby-ready').touch()
                return lease
            state.leases.try_acquire = observed_owner
        def await_exit():
            while True:
                if (root/'exit-all').is_file() or (hook_event == 'PostToolUse' and (root/'exit-primary').is_file()):
                    os._exit(74)
                time.sleep(.005)
        threading.Thread(target=await_exit, daemon=True).start()
        return original(state, session, output, hook_event=hook_event, **kwargs)

    modeb_claude._observe = instrument
"""
HOOK_EVENTS = ("UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop")


def run_hook(hooks, event, session, *, tool_name="Read"):
    payload = {"hook_event_name": event, "session_id": session}
    if event == "UserPromptSubmit":
        payload["prompt"] = "offline boundary check"
    elif event in {"PreToolUse", "PostToolUse"}:
        payload.update(tool_name=tool_name, tool_use_id="toolu_unrelated", tool_input={"file_path": "example"})
    if event in {"PostToolUse", "Stop"}:
        return hooks.deliveries(hooks.start_watch(payload))

    matching = hooks.matching(event, payload.get("tool_name", ""))
    if not matching:
        return []
    [hook] = matching
    assert not hook.get("asyncRewake")
    child = hooks.launch(hook, payload)
    assert child.wait(timeout=5) == 0, child.stderr.read()
    assert child.stderr.read() == b""
    out = child.stdout.read()
    if not out:
        return []
    envelope = json.loads(out)
    assert set(envelope) == {"hookSpecificOutput"}
    context = envelope["hookSpecificOutput"]
    assert set(context) == {"hookEventName", "additionalContext"}
    assert context["hookEventName"] == event
    return [json.loads(context["additionalContext"])]


def source(lab, patch=None):
    session = str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session, **(patch or {})})
    hooks = ClaudeHooks(lab)
    plan_acp(lab, "kimi", "offline review", gates=["release"])
    args = dispatch_args(lab, "kimi", "review", "offline review")
    reply, post = hooks.call(mcp, "dispatch", args, session, "toolu_review")
    return mcp, hooks, reply, post, {"hook_event_name": "Stop", "session_id": session}


def lock_held(lab, ticket):
    with ModeBState.open(lab.root) as state:
        lease = state.leases.try_acquire("host", f"watch:{ticket}")
        if lease is None:
            return True
        lease.release()
        return False


def exit_listeners(lab, hooks, ticket, post, stop, *, all_exit=True, patch=None):
    patch = patch or _child_patch(lab, EXIT_CONTROL)
    lab.env.update(patch)
    try:
        [primary] = hooks.start_watch(post)
        eventually(lambda: lock_held(lab, ticket), bool, timeout=4)
        eventually(lambda: loss_row(lab, ticket)[1], bool, timeout=4)
        [standby] = hooks.start_watch(stop)
        root = Path(patch["PYTHONPATH"])
        eventually((root / "standby-ready").exists, bool, timeout=4)
        assert primary.poll() is None and standby.poll() is None
        (root / ("exit-all" if all_exit else "exit-primary")).touch()
        for child in ([primary, standby] if all_exit else [primary]):
            assert child.wait(timeout=4) == 74
            assert child.stdout.read() == child.stderr.read() == b""
    finally:
        del lab.env["PYTHONPATH"]
    if all_exit:
        eventually(lambda: not lock_held(lab, ticket), bool)
    else:
        eventually(lambda: lock_held(lab, ticket), bool, timeout=4)
        assert standby.poll() is None
    return standby


def loss_row(lab, ticket):
    return db_read(lab, """
        SELECT coalesce(json_extract(binding,'$.watch_loss_count'),0),
               json_extract(binding,'$.watch_started_at'),json_extract(binding,'$.watch_last_loss.reason')
        FROM subscription WHERE ticket=?
    """, (ticket,))[0]


def terminal_before_deadline(lab, operation, until):
    [row] = eventually(lambda: db_read(lab, """
        SELECT b.turn_id,b.terminal_kind,b.terminal_us FROM turn b JOIN operation o ON o.id=b.op
        WHERE o.operation_id=? AND b.terminal_us IS NOT NULL
    """, (operation,)), bool)
    turn, kind, at = row
    assert kind == "completed" and datetime.fromtimestamp(at / 1_000_000, UTC) < until
    return turn


def claim_rows(lab, ticket):
    return db_read(lab, """
        SELECT d.event_key,d.state FROM delivery d JOIN subscription s ON s.id=d.sub
        WHERE s.ticket=? AND d.claim IS NOT NULL
    """, (ticket,))


@pytest.mark.parametrize("trigger", (*HOOK_EVENTS, None), ids=(*HOOK_EVENTS, "standby-remains"))
def test_first_boundary_after_watch_loss(lab, trigger):
    mcp, hooks, receipt, post, stop = source(lab)
    lab.peers.wait_gate("kimi", "release")
    task, operation = receipt["task_id"], receipt["operation_id"]
    ticket = receipt["claude_wakeup"]["ticket"]
    session = stop["session_id"]
    note = receipt["notification"]
    assert note["can_end_turn"] is True
    until = datetime.fromisoformat(note["watch_until"])
    assert datetime.now(UTC) < until
    try:
        standby = exit_listeners(lab, hooks, ticket, post, stop, all_exit=trigger is not None)
    finally:
        lab.peers.release("kimi", "release")
    turn = terminal_before_deadline(lab, operation, until)

    if trigger is None:
        [frame] = hooks.deliveries([standby])
        assert loss_row(lab, ticket)[0] == 0
    else:
        assert claim_rows(lab, ticket) == []
        assert run_hook(hooks, trigger, str(uuid4())) == []
        [frame] = run_hook(hooks, trigger, session)
        assert "保留监听 hook" in note["hint"]

    assert frame["event"] == "completed"
    assert frame["ref"]["operation_id"] == operation and frame["ref"]["turn_id"] == turn
    status = mcp.call("status", task_id=task)
    if trigger is None:
        assert "claude_watch" not in status
    else:
        loss = status["claude_watch"]
        assert loss["loss_count"] == 1 and loss["last_loss"]["reason"] == "watch_replaced"
        assert datetime.fromisoformat(loss["last_loss"]["detected_at"]) < until
        foreign = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": str(uuid4())})
        assert "claude_watch" not in foreign.call("status", task_id=task)
    [done] = mcp.call(note["read"]["tool"], **note["read"]["arguments"])["completed"]
    assert done["operation_id"] == operation and done["turn_id"] == turn and done["prompt_terminal"]
    assert len([row for row in claim_rows(lab, ticket) if row[1] == "host_received"]) == 1


@pytest.mark.parametrize("trigger,tool_name", [
    *((event, "Read") for event in HOOK_EVENTS), ("PreToolUse", "mcp__agent_chancery__status"),
], ids=(*HOOK_EVENTS, "PreToolUse-service"))
def test_lost_watch_points_to_original_wait_during_write_contention(lab, trigger, tool_name):
    mcp, hooks, receipt, post, stop = source(lab)
    ticket = receipt["claude_wakeup"]["ticket"]
    operation = receipt["operation_id"]
    until = datetime.fromisoformat(receipt["notification"]["watch_until"])
    lab.peers.wait_gate("kimi", "release")
    try:
        exit_listeners(lab, hooks, ticket, post, stop)
    finally:
        lab.peers.release("kimi", "release")
    turn = terminal_before_deadline(lab, operation, until)
    with ModeBState.open(lab.root) as state, closing(sqlite3.connect(state.db_path)) as rival:
        rival.execute("BEGIN IMMEDIATE")
        try:
            [fallback] = run_hook(hooks, trigger, stop["session_id"], tool_name=tool_name)
            assert fallback["event"] == "watch_lost"
            assert claim_rows(lab, ticket) == []
        finally:
            rival.rollback()
    [done] = mcp.call(fallback["read"]["tool"], **fallback["read"]["arguments"])["completed"]
    assert done["operation_id"] == operation and done["turn_id"] == turn
    print(f"BUSY {trigger} {tool_name} no claim under write lock, original wait verified")


@pytest.mark.parametrize("finder", ("hook", "status"))
def test_loss_is_reconciled_without_monitor(lab, finder):
    mcp, hooks, receipt, post, stop = source(lab)
    ticket = receipt["claude_wakeup"]["ticket"]
    task, operation = receipt["task_id"], receipt["operation_id"]
    until = datetime.fromisoformat(receipt["notification"]["watch_until"])
    lab.peers.wait_gate("kimi", "release")
    try:
        exit_listeners(lab, hooks, ticket, post, stop)
        assert loss_row(lab, ticket)[0] == 0
        if finder == "status":
            # A same-operation loss can be observed even while the peer is still running.
            first = mcp.call("status", task_id=task)
            assert first["claude_watch"]["last_loss"]["reason"] == "watch_replaced"
            assert first["prompt_terminal"] is False
    finally:
        lab.peers.release("kimi", "release")
    turn = terminal_before_deadline(lab, operation, until)
    [frame] = run_hook(hooks, "UserPromptSubmit", stop["session_id"])
    assert frame["event"] == "completed" and frame["ref"]["turn_id"] == turn
    info = mcp.call("status", task_id=task)["claude_watch"]
    assert info["loss_count"] == 1 and info["last_loss"]["reason"] == "watch_replaced"
    assert len([row for row in claim_rows(lab, ticket) if row[1] == "host_received"]) == 1
    print(f"LAZY {finder} reconciled the original loss with periodic observation disabled")


def test_next_hook_points_to_another_open_original_operation(lab):
    mcp, hooks, first, post, stop = source(lab)
    session = stop["session_id"]
    plan_acp(lab, "kimi", "second offline operation", connection=2, gates=["release"])
    second, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, "kimi", "second", "second offline operation"),
                           session, "toolu_second")
    ops = {item["operation_id"] for item in (first, second)}
    tickets = [item["claude_wakeup"]["ticket"] for item in (first, second)]
    for number in (1, 2):
        lab.peers.wait_gate("kimi", "release", connection=number)
    try:
        exit_listeners(lab, hooks, tickets[0], post, stop)
    finally:
        for number in (1, 2):
            lab.peers.release("kimi", "release", connection=number)

    for item in (first, second):
        terminal_before_deadline(lab, item["operation_id"], datetime.fromisoformat(item["notification"]["watch_until"]))
    [frame] = run_hook(hooks, "UserPromptSubmit", session)
    assert frame["event"] == "completed" and frame["ref"]["operation_id"] in ops
    [other] = ops - {frame["ref"]["operation_id"]}
    read = frame["other_read"]
    [done] = mcp.call(read["tool"], **read["arguments"])["completed"]
    assert done["operation_id"] == other and done["prompt_terminal"]
    print("MULTI first hook delivered one original terminal and furnished a usable original wait for the other")
