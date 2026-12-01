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
from tests.peers.codex_frames import THREAD_ID, TURN_ID, agent_message_steps, command_steps, frame, turn_steps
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
    [retained] = db_read(lab, "SELECT session_id,source FROM v025_caller_session WHERE kind='task' AND ref=?",
                         (first["task_id"],))
    assert retained == (old_id, "process_env")
    evidence = db_read(
        lab, "SELECT process_session_id,hook_session_id,source FROM v025_caller_session WHERE kind='connection'",
    )
    assert (old_id, cleared_id, "uncertain") in evidence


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
    once = eventually(lambda: db_read(lab, "SELECT ticket FROM v025_wake_plan WHERE operation_id=?",
                                      (receipt["operation_id"],)), bool)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE ticket=?",
                   ("2000-01-01T00:00:00.000000Z", once[0][0]))
    [progress] = hooks.deliveries(watchers)
    assert progress["event"] == "progress"
    assert progress["ref"]["operation_id"] == receipt["operation_id"]
    assert progress["progress"]["context_usage"] == usage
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
    assert event["turn_configuration"] == details(
        mcp, final["task_id"], "configuration", turn_id=final["turn_id"],
    )["turn_configuration"]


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
        expected = {"changed_file_count": 2}
    else:
        session = native_session(provider, "tool-progress")
        steps = [
            *startup_steps(provider, lab.workspace, session_id=session), prompt(session, "original"),
            update(session, "tool_call", toolCallId="read", kind="read", title="Original input", status="in_progress"),
            chunk(provider, session, text), update(session, "usage_update", **context_usage),
        ]
        expected = {"context_usage": context_usage}
    lab.peers.plan(provider, [*steps, {"gate": "keep-original-active"}])
    args = dispatch_args(lab, provider, "periodic-complete", progress_interval_seconds=300)
    receipt, payload = hooks.call(mcp, "dispatch", args, host_session, "toolu_periodic_complete")
    lab.peers.wait_gate(provider, "keep-original-active")
    def snapshot():
        return mcp.call("status", task_id=receipt["task_id"]).get("progress", {})

    original = eventually(snapshot, lambda row: row.get("recent_tools") and row.get("latest_commentary") == text
                          and all(row.get(key) == value for key, value in expected.items()))
    watchers = hooks.start_watch(payload)
    ticket = receipt["claude_wakeup"]["ticket"]
    eventually(lambda: db_read(lab, "SELECT ticket FROM v025_wake_plan WHERE ticket=?", (ticket,)), bool)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE ticket=?",
                   ("2000-01-01T00:00:00.000000Z", ticket))
    [event] = hooks.deliveries(watchers)
    assert event["event"] == "progress" and event["ref"]["operation_id"] == receipt["operation_id"]
    keys = (*expected, "recent_tools", "latest_commentary")
    assert {key: event["progress"][key] for key in keys} == {key: original[key] for key in keys}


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
    from chancery.hosts import claude, wake_plan

    clock = Path(__file__).with_name("watch-clock")
    witness = clock.with_name("watch-scan")
    wake_plan.now = lambda: datetime.fromisoformat(clock.read_text())
    scan = claude._scan

    def observe_scan(db, sub, at, **options):
        view = scan(db, sub, at, **options)
        if view.wait:
            witness.write_text(at.isoformat())
        return view

    claude._scan = observe_scan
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
    watcher = hooks.start_watch(original)
    eventually(lambda: db_read(lab, "SELECT ticket FROM v025_wake_plan WHERE ticket=?", (ticket,)), bool)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE host_subscription SET binding_json=json_set(binding_json,'$.watch_until',?) WHERE ticket=?",
                   (old_deadline.isoformat(timespec="microseconds").replace("+00:00", "Z"), ticket))
        db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE ticket=?",
                   (started.isoformat(timespec="microseconds").replace("+00:00", "Z"), ticket))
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
    assert final["terminal_kind"] == "native_stop"
    [(terminal_at,)] = db_read(lab, "SELECT terminal_at FROM turn WHERE turn_id=?", (final["turn_id"],))
    assert datetime.fromisoformat(terminal_at) > old_deadline

    delivered = hooks.deliveries([resumed])
    assert (resumed.returncode, [notice["event"] for notice in delivered]) == (2, ["completed"])
    assert delivered[0]["ref"] == {key: final[key] for key in ("task_id", "operation_id", "turn_id")}
    [(renewed,)] = db_read(lab, "SELECT json_extract(binding_json,'$.watch_until') FROM host_subscription WHERE ticket=?",
                           (ticket,))
    assert datetime.fromisoformat(renewed) == pickup + timedelta(seconds=7190)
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
    assert owner.kill() < 0
    eventually(lambda: lab.peers.events("kimi"), lambda rows: any(row["event"] == "exit" for row in rows))
    with paused_startup_recovery(lab, after_scan=True) as (env, paused):
        reader = connect(lab, env=env)
        paused()
        assert reader.call("status", task_id=head["task_id"])["recovery"]["state"] == "in_progress"
        lab.env.update(_child_patch(lab, "from chancery.hosts import claude\nclaude.WATCH_SECONDS = 1\n"))
        [item] = hooks.deliveries(hooks.start_watch(payload))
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

    def progress_is_due(operation, revision):
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
            db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE operation_id=?",
                       (f"2000-01-01T00:00:0{revision}.000000Z", operation))

    a, original = dispatch("kimi", "first", progress_interval_seconds=300)
    watcher = hooks.start_watch(original)
    eventually(lambda: db_read(lab, "SELECT ticket FROM v025_wake_plan WHERE operation_id=?",
                               (a["operation_id"],)), bool)
    progress_is_due(a["operation_id"], 1)
    [first] = hooks.deliveries(watcher)
    assert first["event"] == "progress" and first["ref"]["operation_id"] == a["operation_id"]

    b, second = dispatch("dsh", "second")
    progress_is_due(a["operation_id"], 2)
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
    from chancery.tasks.records import turn_row

    steps = [*opening(lab)]
    command = command_steps(lab.workspace, command="fixture-probe")
    if phase == "waiting_start":
        steps.extend(turn_steps()[:2])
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

    def activity():
        status = mcp.call("status", task_id=receipt["task_id"])
        if not status.get("turn_id") or status.get("write_status") != "written":
            return None
        database = (lab.root / "store/state.sqlite3").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(database, uri=True)) as db:
            db.row_factory = sqlite3.Row
            turn = turn_row(db, receipt["operation_id"], "codex")
            task = db.execute("SELECT * FROM codex_task WHERE task_id=?", (receipt["task_id"],)).fetchone()
            facts = json.loads(turn["outcome_json"])
            return wake_plan._activity(db, task, turn, facts, facts.get("progress") or {})

    reference = eventually(activity, lambda value: value is not None and value.phase == phase)
    at = datetime.fromisoformat(reference.stamp)
    future = (at + timedelta(hours=2)).isoformat().replace("+00:00", "Z")
    plan = {key: receipt[key] for key in ("provider", "task_id", "operation_id")} | {"progress_due_at": future}
    with closing(sqlite3.connect((lab.root / "store/state.sqlite3").as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        task = db.execute("SELECT * FROM codex_task WHERE task_id=?", (receipt["task_id"],)).fetchone()
        assert not list(wake_plan.live_events(db, plan, task, at + timedelta(seconds=limit - 1)))
        [reminder] = list(wake_plan.live_events(db, plan, task, at + timedelta(seconds=limit)))
        kind, revision, payload = reminder
        assert kind == "stuck" and revision == reference.revision and payload["quiet_phase"] == phase
        assert payload["operation_id"] == receipt["operation_id"] and payload["turn_id"]
        assert [reminder] == list(wake_plan.live_events(db, plan, task, at + timedelta(seconds=limit + 1)))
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
    from chancery.hosts import claude
    from chancery.state import State

    hooks, session = ClaudeHooks(lab), str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    plan_acp(lab, "kimi", "offline locked hook")
    args = dispatch_args(lab, "kimi", "locked-hook", "offline locked hook")
    use_id = "toolu_locked_hook"
    instrumentation = _child_patch(lab, """
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import sys

if sys.argv[1] == "hook":
    from chancery.state import State
    from chancery.hosts import claude, write_busy

    claude.WATCH_SECONDS = 2
    write = State.write

    @contextmanager
    def short_write(self, *, timeout=None):
        try:
            with write(self, timeout=.03) as db:
                yield db
        except sqlite3.OperationalError as error:
            if write_busy(error):
                Path(__file__).with_name("saw-busy").touch()
            raise

    State.write = short_write
""")
    lab.env.update(instrumentation)
    witness = Path(instrumentation["PYTHONPATH"]) / "saw-busy"
    if stage == "identity":
        event = "PreToolUse"
        payload = {"hook_event_name": event, "session_id": session,
                   "tool_name": "mcp__agent_chancery__dispatch", "tool_use_id": use_id}
        [command] = hooks.matching(event, payload["tool_name"])
    else:
        receipt, payload = _claude_call(mcp, "dispatch", args, use_id)
        payload["session_id"] = session
        assert receipt["notification"]["mode"] == "wait_only"
        task = settled(mcp, receipt["task_id"])
        if stage == "claim":
            [parsed] = claude.hook_payload(payload, "watch", "agent_chancery")
            with closing(State(lab.root)) as state:
                assert claude._verified(state, payload, "watch", parsed, shared=True)
            payload = {"hook_event_name": "Stop", "session_id": session}
        [command] = hooks.watchers(payload)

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
    from chancery.state import State

    open_state = State.__init__

    def busy_once(self, *args, **kwargs):
        State.__init__ = open_state
        error = sqlite3.OperationalError("offline busy while opening the state root")
        error.sqlite_errorcode = sqlite3.SQLITE_BUSY_RECOVERY
        raise error

    State.__init__ = busy_once
"""))
    [notice] = hooks.deliveries(hooks.start_watch(payload))
    assert notice["event"] == "completed" and notice["ref"] == ref(task)


def test_claude_can_bind_the_saved_pre_tool_proof_if_the_early_claim_was_busy(lab):
    hooks, session = ClaudeHooks(lab), str(uuid4())
    early = _child_patch(lab, """
import sys

if sys.argv[1] == "serve":
    # Leave the matched PreToolUse row unclaimed, as a timed-out early write would.
    from chancery.hosts import broker

    observe_call = broker.observe_call

    def skip_early_dispatch_claim(state, call, timeout, **kwargs):
        if call.tool != "dispatch":
            observe_call(state, call, timeout, **kwargs)

    broker.observe_call = skip_early_dispatch_claim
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
