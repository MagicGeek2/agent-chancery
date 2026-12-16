"""§7: session-scoped tasks and installed Claude hook behavior."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import re
import sqlite3
from uuid import uuid4

import pytest

from fixtures.hosts.interaction_wire import update
from tests.contract.mcp_cases import accepted, chunk, db_read, details, eventually, native_result, native_session, prompt, ref, settled
from tests.contract.test_hosts import _child_patch, _claude_call
from tests.contract.v024_cases import connect, dispatch_args, paused_startup_recovery, plan_acp
from tests.contract.v024_codex_cases import begin_codex, opening
from tests.contract.v025_cases import discover
from tests.peers.codex_frames import THREAD_ID, TURN_ID, agent_message_steps, command_steps, turn_steps
from tests.peers.control import startup_steps


def ids(mcp, **kwargs):
    reply = mcp.call("tasks", **kwargs)
    assert "code" not in reply, reply
    return {row["task_id"] for row in reply["tasks"]}, reply


@pytest.mark.parametrize("family", ("codex", "claude"))
def test_connection_scoped_tasks_filter_before_paging_and_do_not_survive_reconnect(lab, family):
    env = {"CLAUDE_CODE_SESSION_ID": str(uuid4())} if family == "claude" else None
    one = connect(lab, family=family, env=env)
    discover(one, "tasks", parameter="scope")
    two = connect(lab, family=family, env=env)
    tasks = []
    for index, owner in enumerate((one, two, one), 1):
        text = "Connection-scoped offline work"
        plan_acp(lab, "dsh", text, connection=index)
        result = accepted(owner.dispatch("dsh", key=f"scope-{index}", instruction=text), "dsh")
        tasks.append(settled(owner, result["task_id"])["task_id"])
    assert ids(one)[0] == ids(two, scope="all")[0] == set(tasks)
    page_ids, first = ids(one, scope="mine", limit=1)
    assert page_ids == {tasks[2]} and first["next_cursor"]
    next_ids, next_page = ids(one, scope="mine", cursor=first["next_cursor"], limit=1)
    assert next_ids == {tasks[0]} and next_page["next_cursor"] is None
    assert first["scope_basis"] == "connection"
    assert ids(two, scope="mine")[0] == {tasks[1]}
    assert one.close() == 0
    replacement = connect(lab, family=family, env=env)
    assert ids(replacement, scope="mine")[0] == set()
    assert ids(replacement)[0] == set(tasks)


class ClaudeHooks:
    def __init__(self, lab):
        from chancery.hosts import claude

        self.lab = lab
        assert hasattr(claude, "hook_settings"), "missing the v0.2.5 Claude hooks"
        self.events = claude.hook_settings(lab.command, lab.root)["hooks"]

    def matching(self, event, name):
        return [
            hook
            for group in self.events.get(event, [])
            if not group.get("matcher") or re.fullmatch(group["matcher"], name)
            for hook in group["hooks"]
        ]

    def launch(self, hook, payload):
        child = self.lab.start("/bin/sh", "-c", hook["command"])
        child.stdin.write(json.dumps(payload).encode())
        child.stdin.close()
        return child

    def before(self, tool, args, session, tool_use_id):
        name = f"mcp__agent_chancery__{tool}"
        payload = {
            "hook_event_name": "PreToolUse", "cwd": str(self.lab.workspace),
            "tool_name": name, "tool_input": args, "session_id": session, "tool_use_id": tool_use_id,
        }
        hooks = self.matching("PreToolUse", name)
        assert hooks, f"missing project identity hook for {tool}"
        for hook in hooks:
            child = self.launch(hook, payload)
            assert child.wait(timeout=5) == 0, child.stderr.read()

    def watchers(self, payload):
        return [hook for hook in self.matching(payload["hook_event_name"], payload.get("tool_name", ""))
                if hook.get("asyncRewake")]

    def start_watch(self, payload):
        watchers = self.watchers(payload)
        assert watchers and all(hook["timeout"] == 7200 for hook in watchers)
        return [self.launch(hook, payload) for hook in watchers]

    @staticmethod
    def deliveries(processes):
        events = []
        for child in processes:
            code = child.wait(timeout=7)
            stdout, stderr = child.stdout.read(), child.stderr.read().decode()
            assert code in (0, 2), (code, stdout, stderr)
            if code == 2:
                events.extend(json.loads(line) for line in stderr.splitlines() if line)
        return events

    def call(self, mcp, tool, args, session, tool_use_id):
        self.before(tool, args, session, tool_use_id)
        reply, payload = _claude_call(mcp, tool, args, tool_use_id)
        return reply, payload | {"session_id": session, "tool_input": args, "cwd": str(self.lab.workspace)}


def _uclock(at):
    return int(at.timestamp() * 1_000_000)


def _progress_due(lab, operation, revision=1, at=None):
    at = at or datetime.now(UTC)
    accepted = _uclock(at - timedelta(seconds=300 * revision + 1))
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE operation SET accepted_us=? WHERE operation_id=?", (accepted, operation))


def test_claude_session_reconnect_and_clear_keep_original_owner(lab):
    hooks = ClaudeHooks(lab)
    old_id, other_id, cleared_id = (str(uuid4()) for _ in range(3))

    def service(session):
        return connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})

    def task(client, native_session, number):
        instruction = f"Offline exercise {number}"
        plan_acp(lab, "dsh", instruction, connection=number)
        args = dispatch_args(lab, "dsh", f"claude-group-{number}", instruction)
        out, payload = hooks.call(client, "dispatch", args, native_session, f"toolu_case{number}")
        head = settled(client, out["task_id"])
        return head, payload

    old, other = service(old_id), service(other_id)
    discover(old, "tasks", parameter="scope")
    first, _ = task(old, old_id, 1)
    second, _ = task(other, other_id, 2)
    first_scope, _ = hooks.call(old, "tasks", {"scope": "mine"}, old_id, "toolu_first_read")
    assert {row["task_id"] for row in first_scope["tasks"]} == {first["task_id"]}
    second_scope, _ = hooks.call(other, "tasks", {"scope": "mine"}, other_id, "toolu_second_read")
    assert {row["task_id"] for row in second_scope["tasks"]} == {second["task_id"]}
    assert old.close() == 0
    reopened = service(old_id)
    recaptured, _ = hooks.call(reopened, "tasks", {"scope": "mine"}, old_id, "toolu_reconnect")
    assert {row["task_id"] for row in recaptured["tasks"]} == {first["task_id"]}
    assert recaptured["scope_basis"] == "session"

    uncertain, _ = task(reopened, cleared_id, 3)
    fallback, _ = hooks.call(reopened, "tasks", {"scope": "mine"}, cleared_id, "toolu_cleared")
    assert {row["task_id"] for row in fallback["tasks"]} == {uncertain["task_id"]}
    assert fallback["scope_basis"] == "connection"
    assert fallback["scope_reason"] == "session_id_mismatch"
    evidence = db_read(lab, '''
        SELECT c.granularity,json_extract(a.identity_json,'$.host_session'),json_extract(m.value,'$.session')
        FROM task t JOIN operation o ON (o.task,o.provider)=(t.id,t.provider)
        JOIN capacity c ON c.op=o.id JOIN call_audit a ON a.op=o.id AND a.tool='dispatch'
        JOIN state_meta m ON m.ns='caller' AND json_extract(m.value,'$.claim_id')=a.invocation_id
        WHERE t.task_id IN (?,?) ORDER BY o.id
    ''', (first["task_id"], uncertain["task_id"]))
    assert evidence == [("session", old_id, old_id), ("connection", None, cleared_id)]


def test_claude_progress_rehang_and_concurrent_terminal_watch_deliver_once(lab):
    hooks = ClaudeHooks(lab)
    session = str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    discover(mcp, "dispatch", parameter="progress_interval_seconds")
    instruction = "Keep this synthetic task in flight."
    native = native_session("kimi", "watch-active")
    usage = {"used": 530, "size": 1048576}
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=native), prompt(native, "current", instruction),
        chunk("kimi", native, "original native activity"), update(native, "usage_update", **usage),
        {"gate": "finish-original"},
        native_result("current", stopReason="end_turn"),
    ])
    task_args = dispatch_args(lab, "kimi", "continuous-wake", instruction, label="跨提醒",
                              progress_interval_seconds=300)
    receipt, original = hooks.call(mcp, "dispatch", task_args, session, "toolu_wake_start")
    lab.peers.wait_gate("kimi", "finish-original")
    watchers = hooks.start_watch(original)
    _progress_due(lab, receipt["operation_id"])
    [progress] = hooks.deliveries(watchers)
    assert progress["event"] == "progress"
    assert progress["ref"]["operation_id"] == receipt["operation_id"]
    assert progress["progress"]["activity"] == {"phase": "model"}
    assert "跨提醒" in json.dumps(progress, ensure_ascii=False)

    _, status_payload = _claude_call(mcp, "status", {"task_id": receipt["task_id"]}, "toolu_rehang")
    next_payload = status_payload | {"session_id": session, "cwd": str(lab.workspace),
                                    "tool_input": {"task_id": receipt["task_id"]}}
    if not hooks.watchers(next_payload):
        next_payload = {"hook_event_name": "Stop", "session_id": session, "cwd": str(lab.workspace)}
    watch = hooks.start_watch(next_payload)
    duplicate = hooks.start_watch(next_payload)
    lab.peers.release("kimi", "finish-original")
    final = settled(mcp, receipt["task_id"])
    [event] = hooks.deliveries(watch + duplicate)
    assert event["event"] == "completed" and event["ref"]["turn_id"] == final["turn_id"]
    assert event["answer_attribution"] == final["answer_attribution"]
    configuration = details(mcp, final["task_id"], "configuration", turn_id=final["turn_id"])
    if "turn_configuration" in event:
        assert event["turn_configuration"] == {key: value for key, value in configuration.items()
                                               if key not in ("session_id", "session_start_method")}
    else:
        assert event["details_truncated"] and event["configuration_read"] == final["configuration_read"]


@pytest.mark.parametrize("provider", ("codex", "dsh"))
def test_claude_periodic_notice_keeps_original_write_or_tool_progress(lab, provider):
    hooks = ClaudeHooks(lab)
    host_session = str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", codex=provider == "codex", env={"CLAUDE_CODE_SESSION_ID": host_session})
    context_usage = {"used": 8122, "size": 1048576}
    text = "I read the original input."
    if provider == "codex":
        steps = [
            *opening(lab), *turn_steps(), *command_steps(lab.workspace, command="cat input.txt"),
            {"send": {"method": "turn/diff/updated", "params": {
                "threadId": THREAD_ID, "turnId": TURN_ID,
                "diff": "diff --git a/one.txt b/one.txt\ndiff --git a/two.txt b/two.txt\n",
            }}},
            *agent_message_steps(text=text, phase="commentary"),
        ]
        expected = {"state": "completed", "title": "Command"}
    else:
        session = native_session(provider, "tool-progress")
        steps = [
            *startup_steps(provider, lab.workspace, session_id=session), prompt(session, "original"),
            update(session, "tool_call", toolCallId="read", kind="read", title="Original input", status="in_progress"),
            chunk(provider, session, text), update(session, "usage_update", **context_usage),
        ]
        expected = {"state": "in_progress", "title": "Original input"}
    lab.peers.plan(provider, [*steps, {"gate": "keep-original-active"}])
    args = dispatch_args(lab, provider, "periodic-complete", progress_interval_seconds=300)
    receipt, payload = hooks.call(mcp, "dispatch", args, host_session, "toolu_periodic_complete")
    lab.peers.wait_gate(provider, "keep-original-active")
    original = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                          lambda row: row["write_status"] == "written"
                          and row["progress"].get("last_tool", {}).get("state") == expected["state"])
    watchers = hooks.start_watch(payload)
    _progress_due(lab, receipt["operation_id"])
    [event] = hooks.deliveries(watchers)
    assert event["event"] == "progress" and event["ref"]["operation_id"] == receipt["operation_id"]
    assert event["progress"]["last_tool"] == expected
    assert {key: original["progress"]["last_tool"][key] for key in expected} == expected


def test_claude_stop_delivers_after_the_previous_progress_watch_deadline(lab):
    hooks = ClaudeHooks(lab)
    session = str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    instruction = "Wait for a new watcher before completing."
    plan_acp(lab, "kimi", instruction, gates=("finish-after-old-deadline",))
    args = dispatch_args(lab, "kimi", "renew-watch", instruction, progress_interval_seconds=300)
    receipt, original = hooks.call(mcp, "dispatch", args, session, "toolu_renew_watch")
    ticket = receipt["claude_wakeup"]["ticket"]
    lab.peers.wait_gate("kimi", "finish-after-old-deadline")

    # Control the hook's wall clock and witness its scan of a still-live task.
    # The subprocess deadline, stderr delivery, MCP and Kimi peer stay real.
    instrumentation = _child_patch(lab, """
from datetime import datetime
from pathlib import Path
import sys

if sys.argv[1:3] == ["hook", "watch"]:
    from chancery.hosts import modeb_claude, wake_plan

    clock = Path(__file__).with_name("watch-clock")
    witness = clock.with_name("watch-scan")
    wake_plan.now = lambda: datetime.fromisoformat(clock.read_text())
    scan = modeb_claude._rows

    def observe_scan(*args, **options):
        row, pending = scan(*args, **options)
        if row is not None and row["active"]:
            witness.write_text(wake_plan.now().isoformat())
        return row, pending

    modeb_claude._rows = observe_scan
""")
    lab.env.update(instrumentation)
    directory = Path(instrumentation["PYTHONPATH"])
    clock = directory / "watch-clock"
    witness = directory / "watch-scan"

    def set_clock(at):
        update = clock.with_suffix(".new")
        update.write_text(at.isoformat(), encoding="utf-8")
        update.replace(clock)

    def scanned_at():
        return witness.read_text(encoding="utf-8") if witness.exists() else None

    # Keep the synthetic deadline earlier than the peer's real terminal timestamp.
    started = datetime.now(UTC) - timedelta(seconds=10)
    old_deadline = started + timedelta(seconds=2)
    set_clock(started)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE subscription SET binding=json_set(binding,'$.watch_until_us',?) WHERE ticket=?",
                   (_uclock(old_deadline), ticket))
    _progress_due(lab, receipt["operation_id"], at=started)
    watcher = hooks.start_watch(original)
    [progress] = hooks.deliveries(watcher)
    assert progress["event"] == "progress" and progress["ref"]["operation_id"] == receipt["operation_id"]

    stop = {"hook_event_name": "Stop", "session_id": session, "cwd": str(lab.workspace)}
    pickup = started + timedelta(seconds=1)
    set_clock(pickup)
    [resumed] = hooks.start_watch(stop)
    eventually(scanned_at, lambda stamp: stamp == pickup.isoformat())

    after_old_deadline = started + timedelta(seconds=3)
    set_clock(after_old_deadline)
    eventually(lambda: (resumed.poll(), scanned_at()),
               lambda seen: seen[0] is not None or seen[1] == after_old_deadline.isoformat())
    lab.peers.release("kimi", "finish-after-old-deadline")
    final = settled(mcp, receipt["task_id"])
    assert final["terminal_kind"] == "completed"
    [(terminal_at,)] = db_read(lab, "SELECT terminal_us FROM turn WHERE turn_id=?", (final["turn_id"],))
    assert terminal_at > _uclock(old_deadline)

    delivered = hooks.deliveries([resumed])
    assert (resumed.returncode, [notice["event"] for notice in delivered]) == (2, ["completed"])
    assert delivered[0]["ref"] == {key: final[key] for key in ("task_id", "operation_id", "turn_id")}
    [(renewed,)] = db_read(lab, "SELECT json_extract(binding,'$.watch_until_us') FROM subscription WHERE ticket=?",
                           (ticket,))
    assert abs(renewed - _uclock(pickup + timedelta(seconds=7190))) < 500_000
    assert hooks.deliveries(hooks.start_watch(stop)) == []
    assert mcp.close() == 0


def test_claude_original_watch_report_is_explicit_while_recovery_is_queued(lab):
    hooks = ClaudeHooks(lab)
    session = str(uuid4())
    owner = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    plan_acp(lab, "kimi", "original Claude task", gates=("hold-before-crash",))
    args = dispatch_args(lab, "kimi", "original-for-watch", "original Claude task", progress_interval_seconds=300)
    receipt, payload = hooks.call(owner, "dispatch", args, session, "toolu_original_before_crash")
    lab.peers.wait_gate("kimi", "hold-before-crash")
    head = eventually(lambda: owner.call("status", task_id=receipt["task_id"]),
                      lambda view: view.get("turn_id") and view["state"] == "running")
    eventually(lambda: db_read(lab, "SELECT published_seq FROM call_audit WHERE invocation_id=?",
                               (receipt["claude_wakeup"]["invocation_id"],)),
               lambda rows: rows and rows[0][0] is not None)
    assert owner.kill() < 0
    eventually(lambda: lab.peers.events("kimi"), lambda rows: any(row["event"] == "exit" for row in rows))
    with paused_startup_recovery(lab, after_scan=True) as (env, paused):
        reader = connect(lab, env=env)
        paused()
        assert reader.call("status", task_id=head["task_id"])["recovery"]["state"] == "in_progress"
        [item] = hooks.deliveries(hooks.start_watch({"hook_event_name": "Stop", "session_id": session}))
        assert item["ref"] == ref(head)
        assert item["state"] == "recovery_in_progress" and item["recovery"]["state"] == "in_progress"
        assert "progress" not in item


def test_claude_mixed_subscriptions_survive_progress_from_the_other_task(lab):
    hooks = ClaudeHooks(lab)
    session = str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})

    def dispatch(provider, key, **settings):
        instruction = f"Finish the gated {provider} check."
        native = native_session(provider, key)
        lab.peers.plan(provider, [
            *startup_steps(provider, lab.workspace, session_id=native),
            prompt(native, key, instruction), chunk(provider, native, "original work is running"),
            {"gate": key}, native_result(key, stopReason="end_turn"),
        ])
        receipt, payload = hooks.call(mcp, "dispatch", dispatch_args(lab, provider, key, instruction, **settings),
                                      session, f"toolu_{key}")
        lab.peers.wait_gate(provider, key)
        return receipt, payload

    a, original = dispatch("kimi", "first", progress_interval_seconds=300)
    _progress_due(lab, a["operation_id"])
    watcher = hooks.start_watch(original)
    [first] = hooks.deliveries(watcher)
    assert first["event"] == "progress" and first["ref"]["operation_id"] == a["operation_id"]

    b, second = dispatch("dsh", "second")
    _progress_due(lab, a["operation_id"], revision=2)
    [other_progress] = hooks.deliveries(hooks.start_watch(second))
    assert other_progress["event"] == "progress" and other_progress["ref"]["operation_id"] == a["operation_id"]

    lab.peers.release("kimi", "first")
    lab.peers.release("dsh", "second")
    stop = {"hook_event_name": "Stop", "session_id": session}
    [one] = hooks.deliveries(hooks.start_watch(stop))
    post = {"hook_event_name": "PostToolUse", "session_id": session, "tool_name": "Read"}
    [two] = hooks.deliveries(hooks.start_watch(post))
    assert hooks.deliveries(hooks.start_watch(stop)) == []
    assert [row["event"] for row in (one, two)] == ["completed", "completed"]
    assert {row["ref"]["operation_id"] for row in (one, two)} == {a["operation_id"], b["operation_id"]}
    assert {row["ref"]["task_id"] for row in (one, two)} == {a["task_id"], b["task_id"]}


@pytest.mark.parametrize(("phase", "limit"), (("waiting_start", 300), ("other", 300),
                                              ("model", 900), ("tool", 1800)))
def test_live_reminder_threshold_uses_bound_native_activity(lab, phase, limit):
    mcp = connect(lab, codex=True)
    discover(mcp, "dispatch", parameter="progress_interval_seconds")
    from chancery.hosts import wake_plan
    from chancery.hosts.modeb import scope, subscription
    from chancery.state.modeb_store import ModeBState, Ref
    from tests.unit.test_modeb_hosts import _subscribe

    steps = [*opening(lab)]
    command = command_steps(lab.workspace, command="fixture-probe")
    if phase == "waiting_start":
        steps.extend(turn_steps()[:1])
    else:
        steps.extend(turn_steps())
        if phase == "tool":
            steps.append(command[0])
        if phase == "other":
            steps.extend(command)
        if phase == "model":
            assert steps[-1]["send"]["method"] == "turn/started"
    steps.append({"gate": "bound-clock"})
    lab.peers.plan("codex", steps)
    receipt, _ = begin_codex(mcp, lab, progress_interval_seconds=300)
    lab.peers.wait_gate("codex", "bound-clock")
    status = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                        lambda row: row.get("turn_id") and row.get("write_status") == "written")

    with ModeBState.open(lab.root) as state:
        operation = Ref(status["task_id"], status["operation_id"], status["turn_id"], "codex")
        session = str(uuid4())
        ticket = _subscribe(state, operation, session, session, host="claude")

        def activity():
            with state.read() as db:
                return wake_plan._activity(db, subscription(db, ticket))

        observed_phase, at, seq = eventually(activity, lambda value: value is not None and value[0] == phase)
        assert observed_phase == phase and (seq > 0) is (phase != "waiting_start")
        with state.read() as db:
            row = subscription(db, ticket)
            assert scope(row) == operation
            assert not wake_plan._due_events(state, db, row, at + (limit - 1) * 1_000_000)
            (key, revision, payload), = wake_plan._due_events(state, db, row, at + limit * 1_000_000)
            assert key == "stuck" and revision == f"quiet:{phase}:{seq}:{at}" and payload["quiet_phase"] == phase
            assert [later_revision for _, later_revision, _ in wake_plan._due_events(
                state, db, row, at + (limit + 1) * 1_000_000,
            )] == [revision]
    lab.peers.release("codex", "bound-clock")


def test_claude_stop_can_take_over_after_a_verified_dispatch_without_post_tool(lab):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    plan_acp(lab, "kimi", "offline first completion")
    args = dispatch_args(lab, "kimi", "stop-without-post", "offline first completion")
    receipt, _ = hooks.call(mcp, "dispatch", args, session, "toolu_stop_without_post")
    task = settled(mcp, receipt["task_id"])
    stop = {"hook_event_name": "Stop", "session_id": session}
    assert hooks.deliveries(hooks.start_watch(stop | {"session_id": str(uuid4())})) == []
    [event] = hooks.deliveries(hooks.start_watch(stop))
    assert event["event"] == "completed" and event["ref"] == ref(task)
    reminder = receipt["notification"]
    assert reminder["mode"] == "event_wake" and reminder["can_end_turn"] is True
    assert "结束当前调用轮" in reminder["hint"] and "等提醒开启新一轮" in reminder["hint"]
    assert "确认漏收" in reminder["hint"] and "notification.read" in reminder["hint"]
    read = reminder["read"]
    assert read["tool"] == "wait" and read["arguments"]["seconds"] == 0
    [original] = read["arguments"]["tasks"]
    assert original["task_id"] == receipt["task_id"] and original["operation_id"] == receipt["operation_id"]
    assert hooks.deliveries(hooks.start_watch(stop)) == []


@pytest.mark.parametrize("stage", ["identity", "arm", "claim"])
def test_claude_hook_retries_a_real_sqlite_lock_during_its_window(lab, stage):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    plan_acp(lab, "kimi", "offline locked hook", gates=("arm",) if stage == "arm" else ())
    args = dispatch_args(lab, "kimi", "locked-hook", "offline locked hook")
    use_id = "toolu_locked_hook"
    instrumentation = _child_patch(lab, """
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import sys

if sys.argv[1] == "hook":
    from chancery.state.modeb_store import ModeBState
    from chancery.hosts import claude, write_busy

    claude.WATCH_SECONDS = 4
    write = ModeBState.write

    @contextmanager
    def short_write(self, **options):
        options["timeout"] = .03
        try:
            with write(self, **options) as tx:
                yield tx
        except sqlite3.OperationalError as error:
            if write_busy(error):
                Path(__file__).with_name("saw-busy").touch()
            raise

    ModeBState.write = short_write
""")
    lab.env.update(instrumentation)
    witness = Path(instrumentation["PYTHONPATH"]) / "saw-busy"
    if stage == "identity":
        event = "PreToolUse"
        payload = {"hook_event_name": event, "session_id": session,
                   "tool_name": "mcp__agent_chancery__dispatch", "tool_use_id": use_id}
        [command] = hooks.matching(event, payload["tool_name"])
    else:
        receipt, payload = hooks.call(mcp, "dispatch", args, session, use_id)
        assert receipt["notification"]["mode"] == "event_wake"
        if stage == "arm":
            lab.peers.wait_gate("kimi", "arm")
        else:
            task = settled(mcp, receipt["task_id"])
            payload = {"hook_event_name": "Stop", "session_id": session}
        [command] = hooks.watchers(payload)

    witness.unlink(missing_ok=True)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as blocker:
        blocker.execute("BEGIN IMMEDIATE")
        hook = hooks.launch(command, payload)
        eventually(witness.exists, bool, timeout=3)
        blocker.rollback()

    if stage == "identity":
        assert hook.wait(timeout=5) == 0
        receipt, _ = _claude_call(mcp, "dispatch", args, use_id)
        assert receipt["notification"]["bound"] is True
    else:
        if stage == "arm":
            lab.peers.release("kimi", "arm")
            task = settled(mcp, receipt["task_id"])
        [notice] = hooks.deliveries([hook])
        assert notice["event"] == "completed" and notice["ref"] == ref(task)
        assert hooks.deliveries(hooks.start_watch({"hook_event_name": "Stop", "session_id": session})) == []


def test_claude_watch_reopens_the_isolated_root_after_sqlite_busy(lab):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    plan_acp(lab, "kimi", "offline startup busy")
    args = dispatch_args(lab, "kimi", "startup-busy", "offline startup busy")
    receipt, payload = hooks.call(mcp, "dispatch", args, session, "toolu_startup_busy")
    task = settled(mcp, receipt["task_id"])
    lab.env.update(_child_patch(lab, """
import sqlite3
import sys

if sys.argv[1:3] == ["hook", "watch"]:
    from chancery.hosts import cli

    open_state = cli.open_host_state

    def busy_once(*args, **kwargs):
        cli.open_host_state = open_state
        error = sqlite3.OperationalError("offline busy while opening the state root")
        error.sqlite_errorcode = sqlite3.SQLITE_BUSY_RECOVERY
        raise error

    cli.open_host_state = busy_once
"""))
    [notice] = hooks.deliveries(hooks.start_watch(payload))
    assert notice["event"] == "completed" and notice["ref"] == ref(task)


def test_claude_can_bind_the_saved_pre_tool_proof_if_the_early_claim_was_busy(lab):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    early = _child_patch(lab, """
import sys

if sys.argv[1] == "serve":
    from chancery.hosts.modeb import Broker
    from chancery.state.modeb_store import ModeBError

    identity = Broker._claude_identity
    def force_early_timeout(self, call, *, defer_busy=True):
        if call.tool != "dispatch" or not defer_busy:
            return identity(self, call, defer_busy=defer_busy)
        write = self.state.write

        def busy(**options):
            raise ModeBError("busy", "early identity write contended")

        self.state.write = busy
        try:
            return identity(self, call, defer_busy=defer_busy)
        finally:
            self.state.write = write

    Broker._claude_identity = force_early_timeout
""")
    mcp = connect(lab, "--claude-hook-wake", env={**early, "CLAUDE_CODE_SESSION_ID": session})
    plan_acp(lab, "kimi", "offline delayed session proof")
    args = dispatch_args(lab, "kimi", "delayed-session-proof", "offline delayed session proof")
    receipt, _ = hooks.call(mcp, "dispatch", args, session, "toolu_delayed_session_proof")
    assert receipt["notification"]["bound"] is True
    task = settled(mcp, receipt["task_id"])
    stop = {"hook_event_name": "Stop", "session_id": session}
    [event] = hooks.deliveries(hooks.start_watch(stop))
    assert event["event"] == "completed" and event["ref"] == ref(task)
