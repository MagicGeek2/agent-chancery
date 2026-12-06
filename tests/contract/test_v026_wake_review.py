"""Regression coverage for verified wake boundaries and original-operation delivery."""

from contextlib import closing, contextmanager
from io import BytesIO
import json
import os
from pathlib import Path
import sqlite3
from threading import Event, Thread
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.common import dumps, fingerprint
from chancery.hosts import CLAUDE_CEILING_BYTES, claude, claude_liveness, codex, wake_plan, watch
from chancery.state import State
from fixtures.hosts.interaction_wire import read_completed_result
from tests.contract.mcp_cases import db_read, eventually, settled
from tests.contract.test_hosts import CODEX_THREAD, _Queue, _child_patch
from tests.contract.test_v025_hosts import ClaudeHooks
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from tests.contract.v024_cases import connect, dispatch_args, plan_acp
from tests.unit import test_b2_claude as w
from tests.unit.test_b2_claude import clock, wake_state



def counts(lab, op):
    return [
        db_read(lab, f"SELECT COUNT(*) FROM {table} WHERE operation_id=?", (op,))[0][0]
        for table in ("host_subscription", "v025_wake_plan", "v026_subscription")
    ]


def source(lab, patch=None):
    session = str(uuid4())
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session, **(patch or {})})
    hooks = ClaudeHooks(lab)
    plan_acp(lab, "kimi", "offline review", gates=["release"])
    args = dispatch_args(lab, "kimi", "review", "offline review")
    reply, post = hooks.call(mcp, "dispatch", args, session, "toolu_review")
    return mcp, hooks, reply, post, {"hook_event_name": "Stop", "session_id": session}


@pytest.mark.parametrize("tool", ["dispatch", "followup"])
def test_registration_write_busy(lab, tool):
    patch = _child_patch(lab, """
import sqlite3
import sys
from contextlib import closing
from threading import Event, Thread
from time import sleep

if sys.argv[1] == 'serve':
    from chancery.hosts import claude
    decorate = claude.decorate

    class ShortWrite:
        def __init__(self, state):
            self.state = state

        def write(self, *, timeout=None):
            return self.state.write(timeout=.025)

    def hold(state, call, body):
        if call.tool != 'target-tool':
            return decorate(state, call, body)
        locked = Event()

        def keep_lock():
            with closing(sqlite3.connect(state.db_path)) as writer:
                writer.execute('BEGIN IMMEDIATE')
                locked.set()
                sleep(.25)
                writer.rollback()

        holder = Thread(target=keep_lock)
        holder.start()
        try:
            assert locked.wait(2)
            return decorate(ShortWrite(state), call, body)
        finally:
            holder.join(2)

    claude.decorate = hold
""".replace("target-tool", tool))
    if tool == "dispatch":
        mcp, hooks, reply, _, stop = source(lab, patch)
        lab.peers.release("kimi", "release")
    else:
        session = str(uuid4())
        mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session, **patch})
        hooks = ClaudeHooks(lab)
        plan_acp(lab, "kimi", "first", followup=("second", "offline followup"))
        first, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, "kimi", "first", "first"), session, "toolu_first")
        settled(mcp, first["task_id"])
        stop = {"hook_event_name": "Stop", "session_id": session}
        [completed] = hooks.deliveries(hooks.start_watch(stop))
        assert completed["ref"]["operation_id"] == first["operation_id"]
        reply, _ = hooks.call(mcp, "followup", {"task_id": first["task_id"], "request_key": "second",
                                                "instruction": "second"}, session, "toolu_followup")
        assert reply["operation_id"] != first["operation_id"]
    settled(mcp, reply["task_id"])
    notice = reply["notification"]
    assert notice["can_end_turn"] and notice["watch_until"]
    assert counts(lab, reply["operation_id"]) == [1, 1, 1]
    [terminal] = hooks.deliveries(hooks.start_watch(stop))
    assert terminal["event"] == "completed" and terminal["ref"]["operation_id"] == reply["operation_id"]
    assert hooks.deliveries(hooks.start_watch(stop)) == []


def test_early_stop(lab):
    patch = _child_patch(
        lab,
        """
import sys
from pathlib import Path
from time import monotonic, sleep
if sys.argv[1] == 'serve':
    from chancery.api.audit import AuditLog
    p = Path(__file__).parent
    orig = AuditLog._publish_ready
    def delay(self, call):
        if call.tool == 'dispatch':
            (p / 'received').touch()
            deadline = monotonic()+8
            while not (p / 'publish').exists() and monotonic()<deadline: sleep(.01)
        return orig(self,call)
    AuditLog._publish_ready = delay
elif sys.argv[1:3] == ['hook', 'watch']:
    from chancery.hosts import wake_plan
    subscriptions = wake_plan.subscriptions
    def witness(*args, **kwargs):
        result = subscriptions(*args, **kwargs)
        Path(__file__).with_name('scanned').touch()
        return result
    wake_plan.subscriptions = witness
""",
    )
    mcp, hooks, r, _, stop = source(lab, patch)
    p = Path(patch["PYTHONPATH"])
    op = r["operation_id"]
    eventually(lambda: (p / "received").exists(), bool)
    assert counts(lab, op) == [1, 1, 1]
    assert r["notification"]["can_end_turn"]
    assert db_read(
        lab, "select published_seq from call_audit where operation_id=? and tool='dispatch'", (op,)
    ) == [(None,)]
    lab.env.update(patch)
    [watcher] = hooks.start_watch(stop)
    try:
        eventually((p / "scanned").exists, bool, timeout=5)
        # Keep the audit unpublished past several polls of this actual hook.
        time.sleep(.35)
        assert watcher.poll() is None
    finally:
        (p / "publish").touch()
        lab.peers.release("kimi", "release")
    [notice] = hooks.deliveries([watcher])
    assert notice["event"] == "completed" and notice["ref"]["operation_id"] == op
    assert hooks.deliveries(hooks.start_watch(stop)) == []


def test_delay_extends_plan_beyond_hook(wake_state, clock, monkeypatch):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = w._sample(monkeypatch, clock)
    post, ref = w._original(wake_state, interval=None)
    inv = claude.hook_payload(post, "watch", w.SERVICE)[0][2]["invocation_id"]

    def setpub(seq):
        with wake_state.write() as db:
            db.execute("update call_audit set published_seq=? where invocation_id=?", (seq, inv))

    setpub(None)
    clock.at(4, lambda: setpub(1))
    assert w._hook(wake_state, post) == 0
    assert clock.seconds == 10 and w._watch_until(wake_state, ref) == w._stamp(10)
    assert not emitted
    clock.sleep(2)
    w._finish(wake_state, ref, 12)
    assert w._hook(wake_state, w._stop()) == 0
    assert not emitted


def test_expired_replay(lab):
    patch = _child_patch(lab, "from chancery.hosts import claude\nclaude.WATCH_SECONDS = 1.5\n")
    mcp, hooks, r, post, stop = source(lab, patch)
    lab.env.update(patch)
    ticket = r["claude_wakeup"]["ticket"]
    assert hooks.deliveries(hooks.start_watch(post)) == []
    assert hooks.deliveries(hooks.start_watch(stop)) == []
    assert db_read(lab, "select closed_at is not null from v025_wake_plan where ticket=?", (ticket,)) == [
        (1,)
    ]
    args = dispatch_args(lab, "kimi", "review", "offline review")
    replay, again = hooks.call(mcp, "dispatch", args, stop["session_id"], "toolu_review_replay")
    assert replay["replayed"] and replay["operation_id"] == r["operation_id"]
    assert replay["notification"]["mode"] == "wait_only" and not replay["notification"]["can_end_turn"]
    lab.peers.release("kimi", "release")
    result = settled(mcp, r["task_id"])
    assert result["operation_id"] == r["operation_id"]
    assert hooks.deliveries(hooks.start_watch(again)) == hooks.deliveries(hooks.start_watch(stop)) == []


def test_window_edge_question(wake_state, clock, monkeypatch):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = w._sample(monkeypatch, clock)
    [r] = w._arm_tasks(wake_state, clock, [(0, None)])
    with closing(sqlite3.connect(wake_state.db_path)) as block:

        def question():
            with wake_state.write() as db:
                task, op, turn = (r[k] for k in ("task_id", "operation_id", "turn_id"))
                db.execute(
                    """insert into codex_interaction values('req',?,?,?,'native-conn-task-1','1',
                      'item/tool/requestUserInput',1,'{"kind":"question"}','pending')""",
                    (task, op, turn),
                )
            block.execute("BEGIN IMMEDIATE")

        clock.at(8, question)
        clock.at(11, block.rollback)
        clock.sleep(5)
        assert w._hook(wake_state, w._stop()) == 2
    [(received, reminder)] = emitted
    assert received >= 11 and reminder["event"] == "needs_interaction"
    assert reminder["ref"]["request_id"] == "req"
    assert w._hook(wake_state, w._stop()) == 0


def test_verified_respond_watch_renews_only_after_it_holds_the_lease(wake_state, clock, monkeypatch):
    from contextlib import ExitStack

    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = w._sample(monkeypatch, clock)
    [refs] = w._arm_tasks(wake_state, clock, [(0, None)])
    clock.sleep(6)
    inv = str(uuid4())
    response = {**{name: refs[name] for name in ("task_id", "operation_id", "turn_id")}, "provider": "codex"}
    response["claude_wakeup"] = {"ticket": refs["ticket"], "invocation_id": inv, "arm": True, **response}
    post = {"hook_event_name": "PostToolUse", "session_id": w.SESSION_A, "tool_use_id": "respond-id",
            "tool_name": f"mcp__{w.SERVICE}__respond", "tool_response": [{"type": "text", "text": dumps(response)}]}
    with wake_state.write() as db:
        db.execute("""
            INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,provider,task_id,operation_id,
                                   timing_json,output_json)
            VALUES(?,2,'mcp-connection','respond','codex',?,?,'{}',?)
        """, (inv, refs["task_id"], refs["operation_id"], dumps({
            "received_at": w._stamp(6), "client_meta": {"claudecode/toolUseId": "respond-id"},
            "host_body_sha256": fingerprint(response), "flushed": True, "frame_bytes": 200, "bytes_written": 200,
        })))
    with ExitStack() as original:
        assert original.enter_context(claude._watch_lock(wake_state, refs["ticket"]))

        def release():
            assert w._watch_until(wake_state, refs) == w._stamp(10)
            with wake_state.read() as db:
                [sub] = wake_plan.subscriptions(db, w.SESSION_A)
                assert not claude._scan(db, sub, clock.now()).retire
            original.close()

        clock.at(12, release)
        clock.at(13, lambda: w._finish(wake_state, refs, 13))
        assert w._hook(wake_state, post) == 2
    [(received, notice)] = emitted
    assert received == 13 and notice["event"] == "completed"
    assert w._watch_until(wake_state, refs) == w._stamp(16)


@pytest.mark.parametrize("phase, threshold", [("model", 900), ("tool", 1800), ("waiting_start", 300)])
def test_window_edge_quiet(wake_state, clock, monkeypatch, phase, threshold):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = w._sample(monkeypatch, clock)
    post, refs = w._original(wake_state, phase=phase, start_at=8 - threshold, interval=None)
    [parsed] = claude.hook_payload(post, "watch", w.SERVICE)
    assert claude._verified(wake_state, post, "watch", parsed, shared=True)
    with closing(sqlite3.connect(wake_state.db_path)) as block:
        clock.at(7, lambda: block.execute("BEGIN IMMEDIATE"))
        clock.at(11, block.rollback)
        clock.sleep(5)
        assert w._hook(wake_state, w._stop()) == 2
    [(at, reminder)] = emitted
    assert at >= 11 and reminder["event"] == "stuck" and reminder["quiet_phase"] == phase
    assert reminder["ref"]["operation_id"] == refs["operation_id"]


def test_claim_before_stdout_exit(lab):
    mcp, hooks, r, post, stop = source(lab)
    lab.peers.release("kimi", "release")
    settled(mcp, r["task_id"])
    patch = _child_patch(
        lab,
        """
import os
import sys
if sys.argv[1:3]==['hook','watch']:
    from chancery.hosts import claude
    claude._write_frame = lambda *args: os._exit(73)
""",
    )
    lab.env.update(patch)
    [child] = hooks.start_watch(post)
    assert child.wait(timeout=5) == 73 and child.stderr.read() == b"" and child.stdout.read() == b""
    del lab.env["PYTHONPATH"]
    ticket = r["claude_wakeup"]["ticket"]
    row = db_read(lab, "select closed_at is not null from v025_wake_plan where ticket=?", (ticket,))
    direct = db_read(lab, "select state from v026_delivery where ticket=?", (r["notification"]["ticket"],))
    assert row == [(0,)] and direct == [("claimed",)]
    [warning] = hooks.deliveries(hooks.start_watch(stop))
    assert warning["event"] == "delivery_unknown"
    read = warning["read"]["arguments"]
    assert read["tasks"][0]["operation_id"] == r["operation_id"]
    assert db_read(lab, "select state from v026_delivery where ticket=?", (r["notification"]["ticket"],)) == [
        ("delivery_unknown",)
    ]
    for payload in (stop, post):
        assert hooks.deliveries(hooks.start_watch(payload)) == []


def test_claude_live_standby_recovers_an_exit_before_stdout(lab):
    mcp, hooks, reply, post, stop = source(lab)
    crash = _child_patch(lab, """
import os
import sys
if sys.argv[1:3] == ['hook', 'watch']:
    from chancery.hosts import claude
    claude._write_frame = lambda *args: os._exit(73)
""")
    ticket = reply["claude_wakeup"]["ticket"]

    def held(handoff=False):
        with closing(State(lab.root)) as state, claude._watch_lock(state, ticket, handoff=handoff) as free:
            return not free

    lab.env.update(crash)
    [primary] = hooks.start_watch(post)
    try:
        eventually(held, bool, timeout=5)
        del lab.env["PYTHONPATH"]
        [standby] = hooks.start_watch(stop)
        eventually(lambda: held(handoff=True), bool, timeout=5)
    finally:
        lab.peers.release("kimi", "release")
    assert primary.wait(timeout=5) == 73
    assert primary.stdout.read() == primary.stderr.read() == b""
    [warning] = hooks.deliveries([standby])
    assert warning["event"] == "delivery_unknown"
    assert warning["ref"]["operation_id"] == reply["operation_id"]
    assert db_read(lab, "SELECT state FROM v026_delivery WHERE ticket=?", (reply["notification"]["ticket"],)) == [
        ("delivery_unknown",)
    ]
    settled(mcp, reply["task_id"])


def test_claude_foreground_catchup_keeps_the_completed_turn_and_other_read(lab):
    mcp, hooks, first, _, stop = source(lab)
    plan_acp(lab, "dsh", "other offline task", gates=["release"])
    other, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, "dsh", "other", "other offline task"),
                         stop["session_id"], "toolu_other_review")
    lab.peers.release("kimi", "release")
    original = settled(mcp, first["task_id"])
    with closing(State(lab.root)) as state, claude_liveness.lease(state, first["claude_wakeup"]["ticket"]) as fd:
        # The prior listener released its lease without clearing this marker.
        assert fd is not None and os.pwrite(fd, uuid4().bytes, 0) == 16
    [hook] = hooks.matching("UserPromptSubmit", "")
    process = hooks.launch(hook, {**stop, "hook_event_name": "UserPromptSubmit"})
    assert process.wait(timeout=5) == 0 and process.stderr.read() == b""
    wire = process.stdout.read()
    assert wire.endswith(b"\n") and len(wire) <= CLAUDE_CEILING_BYTES
    context = json.loads(wire)["hookSpecificOutput"]
    assert context["hookEventName"] == "UserPromptSubmit"
    notice = json.loads(context["additionalContext"])
    assert notice["configuration_read"]["arguments"] == original["configuration_read"]["arguments"]
    assert notice["other_read"] == {"tool": "wait", "arguments": {"seconds": 0, "tasks": [
        {key: other[key] for key in ("task_id", "operation_id")},
    ]}}
    assert read_completed_result(mcp, notice, original)["text"] == "kimi offline answer"
    [(state, evidence)] = db_read(lab, "SELECT state,delivery_json FROM v026_delivery WHERE ticket=?",
                                 (first["notification"]["ticket"],))
    assert state == "host_received"
    assert json.loads(evidence)["frame_bytes"] == len(wire)
    lab.peers.release("dsh", "release")


def test_schedule_dual_reads(lab):
    patch = _child_patch(
        lab,
        """
from pathlib import Path
from time import monotonic,sleep
import sys
if sys.argv[1]=='serve':
    from chancery.hosts import scheduled
    read = scheduled.read
    p = Path(__file__).parent
    def delayed(state, call, ticket):
        result = read(state, call, ticket)
        if call.rpc_id == 'first' and result and result.get('event'):
            (p/'one').touch()
            deadline=monotonic()+4
            while not (p/'two').exists() and monotonic()<deadline: sleep(.01)
        if call.rpc_id == 'second': (p/'two').touch()
        return result
    scheduled.read=delayed
""",
    )
    mcp = connect(lab, "--dsh-web-scheduled-check", family="dsh", env=patch)
    plan_acp(lab, "kimi", "scheduled review")
    r = mcp.call(
        "dispatch",
        **dispatch_args(lab, "kimi", "schedule", "scheduled review", progress_interval_seconds=300),
    )
    settled(mcp, r["task_id"])
    args = r["notification"]["read"]["arguments"]
    mcp.begin_call("wait", rpc_id="first", **args)
    eventually(lambda: (Path(patch["PYTHONPATH"]) / "one").exists(), bool)
    mcp.begin_call("wait", rpc_id="second", **args)
    rows = [mcp.receive_call(i) for i in ("first", "second")]
    assert rows[0]["event"] == "completed"
    assert rows[0]["ref"]["operation_id"] == r["operation_id"]
    assert rows[1].get("event") is None and rows[1]["state"] == "check_in_progress"
    assert mcp.call("wait", **args)["state"] == "check_closed"


def test_schedule_stops_with_backlog(lab):
    from fixtures.hosts.interaction_wire import prefix, permission, terminal_steps

    startup, session = prefix(lab, "kimi")
    first = permission(session, {"command": "printf first"}, identity=17)
    changed = permission(session, {"command": "printf changed"}, identity=17)[-1]
    lab.peers.plan(
        "kimi", [*startup, *first, changed, {"gate": "release"}, *terminal_steps(session, "done")]
    )
    mcp = connect(lab, "--dsh-web-scheduled-check", family="dsh")
    r = mcp.dispatch("kimi", progress_interval_seconds=300)
    lab.peers.wait_gate("kimi", "release")
    eventually(
        lambda: mcp.call("status", task_id=r["task_id"]),
        lambda row: (row.get("diagnostic") or {}).get("origin") == "native_callback_conflict",
    )
    lab.peers.release("kimi", "release")
    eventually(lambda: mcp.call("status", task_id=r["task_id"]), lambda row: row["prompt_terminal"])
    read = r["notification"]["read"]["arguments"]
    first = mcp.call("wait", **read)
    assert first["kind"] == "diagnostic" and not first["prompt_terminal"]
    assert not first["scheduled_check"]["allow_reschedule"] and first["scheduled_check"]["next_at"] is None
    proof = db_read(
        lab,
        """select e.kind,d.state from v026_delivery d join v026_event e using(event_id)
                     where d.ticket=? and e.kind='completed'""",
        (r["notification"]["ticket"],),
    )
    assert proof == [("completed", "pending")]
    assert first["pending_event"] and first["next_read"]["tool"] == "wait"
    terminal = mcp.call("wait", **first["next_read"]["arguments"])
    assert terminal["event"] == "completed" and terminal["ref"]["operation_id"] == r["operation_id"]
    assert not terminal["scheduled_check"]["allow_reschedule"]
    assert mcp.call("wait", **read)["state"] == "check_closed"


@pytest.mark.parametrize("host,provider", [("dsh", "kimi"), ("kimi", "dsh")])
def test_native_busy_binding(lab, host, provider):
    mcp = connect(lab, family=host)
    plan_acp(lab, provider, "watch binding", gates=["release"])
    reply = mcp.call("dispatch", **dispatch_args(lab, provider, "bind", "watch binding"))
    args = _watch_argv(reply)[1:]
    identity = _watch_env(host, "original-session")
    short = _child_patch(lab, """
from chancery.hosts import watch
watch.WATCH_SECONDS.update(dsh=.4, kimi=.4)
""")
    lab.peers.wait_gate(provider, "release")
    try:
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as block:
            block.execute("BEGIN IMMEDIATE")
            result = lab.cli(*args, env={**identity, **short}, timeout=5)
            block.rollback()
    finally:
        lab.peers.release(provider, "release")
    assert result.returncode == 0 and json.loads(result.stdout)["state"] == "watch_unavailable"
    assert json.loads(result.stdout)["hint"]
    assert db_read(lab, "select state from v026_subscription where ticket=?", (reply["notification"]["ticket"],)) == [
        ("pending_binding",)
    ]
    settled(mcp, reply["task_id"])
    terminal = lab.cli(*args, env=identity)
    assert json.loads(terminal.stdout)["event"] == "completed"


@pytest.mark.parametrize("event", ["Stop", "Interrupt"])
def test_codex_stop_busy(lab, event):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    queue.start("review-active")
    plan_acp(lab, "kimi", "queue review", gates=["release"])
    reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "codex-stop", "queue review"),
                     meta={"threadId": CODEX_THREAD})
    assert reply["notification"]["can_end_turn"]
    lab.peers.wait_gate("kimi", "release")
    lab.env.update(_child_patch(lab, """
from chancery.hosts import codex
codex.STOP_RECORD_SECONDS = codex.INTERRUPT_RECORD_SECONDS = .45
"""))
    try:
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as block:
            block.execute("BEGIN IMMEDIATE")
            stop = queue.hook(event, "review-active", stop_hook_active=False)
            assert stop.returncode == 0 and not stop.stdout
            block.rollback()
    finally:
        lab.peers.release("kimi", "release")
    settled(mcp, reply["task_id"])
    phase = "idle" if event == "Stop" else "interrupted"
    eventually(lambda: db_read(lab, "select phase from codex_turn where turn_id='review-active'"),
               lambda rows: rows == [(phase,)], timeout=6)
    if event == "Stop":
        eventually(queue.pending, bool)
        assert len(queue.events("enqueue")) == 1
    else:
        assert not queue.pending()


@pytest.mark.parametrize("host,provider,scheduled", [
    ("kimi", "dsh", False), ("dsh", "kimi", False), ("dsh", "kimi", True),
])
def test_recovery_revises_unconfirmed_start(lab, monkeypatch, host, provider, scheduled):
    from chancery.tasks.records import finish_observation

    flag = ("--dsh-web-scheduled-check",) if scheduled else ()
    mcp = connect(lab, *flag, family=host)
    plan_acp(lab, provider, "recovery revision", gates=["release"])
    options = {"progress_interval_seconds": 300} if scheduled else {}
    reply = mcp.call("dispatch", **dispatch_args(lab, provider, "recovery", "recovery revision", **options))
    lab.peers.wait_gate(provider, "release")
    op = reply["operation_id"]
    ticket = reply["notification"]["ticket"]
    identity = _watch_env(host, "original-session")
    monkeypatch.setitem(watch.WATCH_SECONDS, host, .8)

    def receive():
        if scheduled:
            return mcp.call("wait", **reply["notification"]["read"]["arguments"])
        out = BytesIO()
        assert watch.run_ticket(lab.root, ticket, out, environ=identity) == 0
        frame = json.loads(out.getvalue())
        if frame.get("event"):
            mcp.call("wait", **frame["read"]["arguments"])
        return frame

    try:
        with closing(State(lab.root)) as state:
            with state.write() as db:
                finish_observation(db, op, "unknown", "controller_stopped", provider=provider)
            first = receive()
            assert first["event"] == "start_unconfirmed" and first["write_status"] == "written"
            with state.write() as db:
                finish_observation(db, op, "failed", "native_session_recovery_unavailable", provider=provider,
                                   supersede_unknown=True,
                                   diagnostic={"origin": "native_session_unavailable",
                                               "code": "native_session_recovery_unavailable", "operation_id": op,
                                               "turn_id": first["ref"]["turn_id"]})
            second = receive()
            assert second["event"] == "start_unconfirmed" and second["state"] == "failed"
            assert second["ref"] == first["ref"]
        rows = db_read(lab, """
            SELECT revision,json_extract(facts_json,'$.state') FROM v026_event
            WHERE operation_id=? AND kind='start_unconfirmed' ORDER BY event_id
        """, (op,))
        assert len(rows) == 2 and rows[0][0] != rows[1][0]
        assert [row[1] for row in rows] == ["unknown", "failed"]
        assert receive().get("event") is None
    finally:
        lab.peers.release(provider, "release")


@pytest.mark.parametrize("entry", ["tick", "stop"])
def test_host_releases_lock_between_audit_batches(lab, monkeypatch, entry):
    mcp = connect(lab)
    plan_acp(lab, "kimi", "audit fixture")
    reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "audit-batches", "audit fixture"))
    settled(mcp, reply["task_id"])
    thread, turn_id = str(uuid4()), "foreground"
    wire = {"home": "fixture", "sqlite_home": None}
    context = json.dumps(wire)
    with closing(State(lab.root)) as state:
        with state.write() as db:
            before = db.execute("SELECT coalesce(max(published_seq),0) FROM call_audit").fetchone()[0]
            out = json.dumps({"client_meta": {"threadId": thread},
                              "client_info": {"name": "codex-mcp-client"}, "host_observations": []})
            db.executemany("""
                INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,timing_json,output_json)
                VALUES(?,?,'fixture','wait','{}',?)
            """, ((str(i), before + i, out) for i in range(1, 130)))
            db.execute("INSERT INTO codex_turn(host_session,host_context,turn_id,phase) VALUES(?,?,?,'busy')",
                       (thread, context, turn_id))
            db.execute("INSERT INTO host_subscription VALUES('test','codex',?,'1',?,?,?)",
                       (thread, reply["task_id"], reply["operation_id"], json.dumps({"wire": wire})))
            turn = codex._current_turn(db, thread, context)

        checkpoint, release = Event(), Event()
        original = state.write
        errors = []
        frontiers = []
        held_ms = []

        @contextmanager
        def measured(*args, **kwargs):
            with original(*args, **kwargs) as db:
                began = time.monotonic()
                yield db
            held_ms.append((time.monotonic() - began) * 1000)
            with state.read() as db:
                row = db.execute("SELECT published_seq FROM codex_read_frontier").fetchone()
            if row is not None and (not frontiers or row[0] != frontiers[-1]):
                frontiers.append(row[0])
                if row[0] == before + 64:
                    checkpoint.set()
                    assert release.wait(2)

        monkeypatch.setattr(state, "write", measured)
        end = getattr(codex, "_end_hook", None)
        if entry == "stop":
            empty = ([], []) if end is not None else []
            monkeypatch.setattr(codex, "_eligible", lambda *args: empty)

        def run():
            try:
                if entry == "tick":
                    worker = SimpleNamespace(state=state, context=context, _stop=Event(), _tick=lambda _: None)
                    codex.Codex._poll(worker)
                elif end is not None:
                    end(state, thread, context, turn, None, turn_id, "Stop", {"stop_hook_active": False},
                        BytesIO(), time.monotonic() + 3, subscribed=True)
                else:
                    codex._hook_turn(state, thread, context, turn_id, "Stop", {"stop_hook_active": False})
            except BaseException as exc:
                errors.append(exc)

        worker = Thread(target=run)
        worker.start()
        try:
            assert checkpoint.wait(2), (frontiers, errors)
            with closing(sqlite3.connect(state.db_path, timeout=.25)) as other:
                assert other.execute("SELECT published_seq FROM codex_read_frontier").fetchone() == (before + 64,)
                other.execute("BEGIN IMMEDIATE")
                other.rollback()
        finally:
            release.set()
            worker.join(4)
        assert not worker.is_alive() and not errors, errors
        assert frontiers == [before + n for n in (64, 128, 129)]
        print(f"{entry}: commits 64/128/129; sibling writer acquired after 64; max hold {max(held_ms):.2f} ms")


def test_codex_stop_survives_exit_before_its_first_write(lab):
    queue = _Queue(lab, "direct")
    mcp = queue.serve()
    queue.start("working")
    plan_acp(lab, "kimi", "interrupted hook", gates=["release"])
    reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "stop-exit", "interrupted hook"),
                     meta={"threadId": CODEX_THREAD})
    assert reply["notification"]["can_end_turn"]
    lab.peers.wait_gate("kimi", "release")
    patch = _child_patch(lab, """
import os
import sys
if sys.argv[1:3] == ['hook','codex']:
    from chancery.hosts import codex
    codex._hook_turn = lambda *args, **kwargs: os._exit(73)
""")
    try:
        stopped = queue.hook("Stop", "working", env=patch, stop_hook_active=False)
        assert stopped.returncode == 73 and stopped.stdout == ""
    finally:
        lab.peers.release("kimi", "release")
    settled(mcp, reply["task_id"])
    eventually(queue.pending, bool, timeout=6)
    assert db_read(lab, "SELECT phase FROM codex_turn WHERE turn_id='working'") == [("idle",)]
    assert len(queue.events("enqueue")) == 1


def test_codex_queue_reservation_without_receipt_exposes_original_read(lab):
    queue = _Queue(lab, "direct")
    patch = _child_patch(lab, """
import sys
if sys.argv[1:2] == ['serve']:
    from chancery.hosts import codex
    codex.QUEUE_GRACE_NS = 250_000_000
    codex.Codex._send = lambda *args: None
""")
    mcp = queue.serve(env=patch)
    plan_acp(lab, "kimi", "uncertain queue", gates=["release"])
    reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "queue-exit", "uncertain queue"),
                     meta={"threadId": CODEX_THREAD})
    lab.peers.release("kimi", "release")
    settled(mcp, reply["task_id"])
    ticket = reply["notification"]["ticket"]
    eventually(lambda: db_read(lab, "SELECT state FROM v026_delivery WHERE ticket=?", (ticket,)),
               lambda rows: rows == [("delivery_unknown",)], timeout=5)
    original = mcp.call("status", task_id=reply["task_id"], meta={"threadId": CODEX_THREAD})
    reservation = original["completion_notification"]["notification_id"]
    view = mcp.call("wait", notification_id=reservation, seconds=0, meta={"threadId": CODEX_THREAD})
    assert view["delivery_state"] == "unknown"
    # The status reply may already have supplied proof that this original
    # operation was read, in which case the notification shows it as processed.
    [old] = view["pending"] + view["processed"]
    assert old["operation_id"] == reply["operation_id"]
    assert len(queue.events("enqueue")) == 0


@pytest.mark.parametrize("entry", ["tick", "stop"])
def test_codex_host_projects_the_thread_without_the_write_lock(lab, monkeypatch, entry):
    mcp = connect(lab)
    plan_acp(lab, "kimi", "projection fixture")
    reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "projection-audit", "projection fixture"))
    settled(mcp, reply["task_id"])
    thread, turn_id = str(uuid4()), "foreground"
    wire = {"home": "fixture", "sqlite_home": None}
    context = json.dumps(wire)
    with closing(State(lab.root)) as state:
        with state.write() as db:
            invocation = db.execute("SELECT invocation_id FROM call_audit WHERE operation_id=? AND tool='dispatch'",
                                    (reply["operation_id"],)).fetchone()[0]
            db.execute("INSERT INTO host_subscription VALUES('test','codex',?,?,?,?,?)", (
                thread, invocation, reply["task_id"], reply["operation_id"], json.dumps({"wire": wire}),
            ))
            db.execute("INSERT INTO codex_turn(host_session,host_context,turn_id,phase) VALUES(?,?,?,?)",
                       (thread, context, turn_id, "idle" if entry == "tick" else "busy"))
        entered, release = Event(), Event()
        project = codex._thread_events

        def pause(*args, **kwargs):
            entered.set()
            assert release.wait(3)
            return project(*args, **kwargs)

        monkeypatch.setattr(codex, "_thread_events", pause)
        errors = []

        def run():
            try:
                if entry == "tick":
                    class Worker:
                        def __init__(self):
                            self.state = state
                            self.context = context
                            self.wire = SimpleNamespace(identity=lambda: wire)

                        def _send(self, *_):
                            raise AssertionError("The older snapshot must not reserve a queue message")

                    codex.Codex._tick(Worker(), thread)
                else:
                    codex._hook_turn(state, thread, context, turn_id, "Stop", {"stop_hook_active": False})
            except BaseException as exc:
                errors.append(exc)

        worker = Thread(target=run)
        worker.start()
        try:
            assert entered.wait(3), errors
            with closing(sqlite3.connect(state.db_path, timeout=.35)) as other, other:
                other.execute("BEGIN IMMEDIATE")
                other.execute("INSERT INTO codex_turn(host_session,host_context,turn_id,phase) VALUES(?,?,?,'busy')",
                              (thread, context, "newer"))
        finally:
            release.set()
            worker.join(4)
        assert not worker.is_alive() and not errors, errors
        assert db_read(lab, "SELECT turn_id,phase FROM codex_turn ORDER BY seq") == [
            (turn_id, "idle" if entry == "tick" else "busy"), ("newer", "busy"),
        ]
        assert db_read(lab, "SELECT notification_id FROM host_delivery") == []


def test_schedule_uses_the_audited_reply_when_recording_the_delivery_was_busy(lab):
    patch = _child_patch(lab, """
import sqlite3
from chancery.hosts import scheduled
finish = scheduled.finish_read

def fail_once(*args, **kwargs):
    call = args[1]
    if call.rpc_id == 'receipt-busy':
        busy = sqlite3.OperationalError('database is locked')
        busy.sqlite_errorcode = sqlite3.SQLITE_BUSY
        raise busy
    return finish(*args, **kwargs)

scheduled.finish_read = fail_once
""")
    mcp = connect(lab, "--dsh-web-scheduled-check", family="dsh", env=patch)
    plan_acp(lab, "kimi", "audited output")
    reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "schedule-receipt", "audited output",
                                                progress_interval_seconds=300))
    settled(mcp, reply["task_id"])
    args = reply["notification"]["read"]["arguments"]
    call = mcp.begin_call("wait", rpc_id="receipt-busy", **args)
    assert mcp.receive_call(call)["event"] == "completed"
    eventually(lambda: db_read(lab, """
        SELECT 1 FROM call_audit WHERE rpc_id_json='"receipt-busy"' AND published_seq IS NOT NULL
          AND json_extract(output_json,'$.flushed')=1
    """), bool, timeout=5)
    final = mcp.call("wait", **args)
    assert final["state"] == "check_closed" and "event" not in final
    assert db_read(lab, "SELECT state FROM v026_delivery WHERE ticket=?", (reply["notification"]["ticket"],)) == [
        ("consumed",)
    ]


@pytest.mark.parametrize("host", ["claude", "codex"])
def test_hook_recovery_changes_the_shared_delivery_revision(lab, host):
    from chancery.tasks.records import finish_observation
    from tests.contract.test_hosts import _notification

    if host == "claude":
        mcp, hooks, reply, post, stop = source(lab)

        def receive(first):
            [event] = hooks.deliveries(hooks.start_watch(post if first else stop))
            return event
    else:
        queue = _Queue(lab, "direct")
        mcp = queue.serve()
        queue.start("recovery")
        plan_acp(lab, "kimi", "recover original operation", gates=["release"])
        reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "recover-original", "recover original operation"),
                         meta={"threadId": CODEX_THREAD})

        def receive(first):
            notice = queue.stop("recovery", continued=not first)
            [event] = _notification(mcp, notice)["pending"]
            return {**event, "ref": {key: event[key] for key in ("task_id", "operation_id", "turn_id")}}

    op = reply["operation_id"]
    lab.peers.wait_gate("kimi", "release")
    try:
        with closing(State(lab.root)) as state:
            with state.write() as db:
                finish_observation(db, op, "unknown", "controller_stopped", provider="kimi")
            original = receive(True)
            assert (original["event"], original["state"]) == ("start_unconfirmed", "unknown")
            with state.write() as db:
                finish_observation(db, op, "failed", "native_session_recovery_unavailable", provider="kimi",
                                   supersede_unknown=True)
            updated = receive(False)
            assert (updated["event"], updated["state"]) == ("start_unconfirmed", "failed")
            assert updated["ref"] == original["ref"]
        revisions = db_read(lab, """
            SELECT e.revision,json_extract(e.facts_json,'$.state')
            FROM v026_event e JOIN v026_delivery d USING(event_id)
            WHERE e.operation_id=? AND d.ticket=? AND e.kind='start_unconfirmed'
            ORDER BY e.event_id
        """, (op, reply["notification"]["ticket"]))
        assert len(revisions) == 2 and revisions[0][0] != revisions[1][0]
        assert [state for _, state in revisions] == ["unknown", "failed"]
    finally:
        lab.peers.release("kimi", "release")
