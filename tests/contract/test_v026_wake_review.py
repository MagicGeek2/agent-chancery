"""Regression coverage for verified wake boundaries and original-operation delivery."""

from contextlib import closing, contextmanager
from hashlib import sha256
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
from chancery.api.receipts import tool_frame
from chancery.hosts import CLAUDE_CEILING_BYTES, claude, modeb_watch
from chancery.state.modeb_store import AuditCall, ModeBError, ModeBState, Ref
from fixtures.hosts.interaction_wire import read_completed_result
from tests.contract.mcp_cases import db_read, eventually, ref, settled
from tests.contract.test_hosts import CODEX_THREAD, _Queue, _child_patch
from tests.contract.test_v025_hosts import ClaudeHooks
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from tests.contract.v024_cases import connect, dispatch_args, plan_acp
from tests.unit import test_b2_claude as w
from tests.unit.codex_service_cases import child_probe
from tests.unit.test_b2_claude import clock as clock, wake_state as wake_state



def counts(lab, op):
    [(tickets,)] = db_read(lab, """
        SELECT count(*) FROM subscription s JOIN operation o ON o.id=s.op WHERE o.operation_id=?
    """, (op,))
    return tickets


def _terminal_delivery(lab, ticket):
    return db_read(lab, """
        SELECT d.state,d.receipt FROM delivery d JOIN subscription s ON s.id=d.sub
        WHERE s.ticket=? AND d.event_key IN ('completed','answer_final') AND d.state<>'suppressed'
    """, (ticket,))


def _codex_host_phase(lab, turn):
    return db_read(lab, """
        SELECT substr(json_extract(value,'$.state'),1,instr(json_extract(value,'$.state'),':')-1) FROM state_meta
        WHERE ns='host' AND k LIKE 'turn/%' AND substr(json_extract(value,'$.state'),instr(json_extract(value,'$.state'),':')+1)=?
    """, (turn,))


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
    from chancery.hosts.modeb import Broker
    register = Broker._registration

    def hold(self, call, body):
        if call.tool != 'target-tool':
            return register(self, call, body)
        locked = Event()

        def keep_lock():
            with closing(sqlite3.connect(self.state.db_path)) as writer:
                writer.execute('BEGIN IMMEDIATE')
                locked.set()
                sleep(.25)
                writer.rollback()

        holder = Thread(target=keep_lock)
        holder.start()
        try:
            assert locked.wait(2)
            return register(self, call, body)
        finally:
            holder.join(2)

    Broker._registration = hold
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
    assert counts(lab, reply["operation_id"]) == 1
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
    from chancery.state.modeb_audit import ModeBAuditLog
    p = Path(__file__).parent
    orig = ModeBAuditLog._publish_ready
    def delay(self, call):
        if call.tool == 'dispatch':
            (p / 'received').touch()
            deadline = monotonic()+8
            while not (p / 'publish').exists() and monotonic()<deadline: sleep(.01)
        return orig(self,call)
    ModeBAuditLog._publish_ready = delay
elif sys.argv[1:3] == ['hook', 'watch']:
    from chancery.hosts import modeb_claude
    rows = modeb_claude._rows
    def witness(*args, **kwargs):
        result = rows(*args, **kwargs)
        Path(__file__).with_name('scanned').touch()
        return result
    modeb_claude._rows = witness
""",
    )
    mcp, hooks, r, _, stop = source(lab, patch)
    p = Path(patch["PYTHONPATH"])
    op = r["operation_id"]
    eventually(lambda: (p / "received").exists(), bool)
    assert counts(lab, op) == 1
    assert r["notification"]["can_end_turn"]
    assert db_read(
        lab, """SELECT a.published_seq FROM call_audit a JOIN operation o ON a.op=o.id
                 WHERE o.operation_id=? AND a.tool='dispatch'""", (op,)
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


def test_delayed_audit_keeps_the_original_watch_deadline(wake_state, clock, monkeypatch):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = w._sample(monkeypatch, clock)
    post, ref = w._original(wake_state, interval=None)
    with wake_state.read() as db:
        inv, published = db.execute("""
            SELECT a.invocation_id,a.published_seq FROM call_audit a JOIN subscription s ON a.invocation_id=s.origin
            WHERE s.ticket=?
        """, (ref["ticket"],)).fetchone()

    def setpub(seq):
        with wake_state.write() as tx:
            tx._db.execute("UPDATE call_audit SET published_seq=? WHERE invocation_id=?", (seq, inv))

    setpub(None)
    clock.at(4, lambda: setpub(published))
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
    assert db_read(lab, """
        SELECT json_extract(binding,'$.watch_last_exit.reason') FROM subscription WHERE ticket=?
    """, (ticket,)) == [("no_new_event",)]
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
    write = wake_state.write

    def question():
        with write() as tx:
            method = "session/requestInput"
            wire = dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": {}}).encode()
            tx.record_interaction(
                r["op"], part="request", seq=1, generation=1, conn=r["binding"].connection_id,
                method=method, rpc=1, body=wire, request_id="req", binding={"kind": "question"},
            )
            wake_state.notification_store.publish_event(
                tx, r["op"], "needs_interaction", "1",
                {"request_id": "req", "generation": 1, "kind": "question"}, recorded_us=w._us(8),
            )

    def hold_writer_window(**options):
        if 8 <= clock.seconds < 11:
            raise ModeBError("busy", "The offline writer held the original window")
        return write(**options)

    monkeypatch.setattr(wake_state, "write", hold_writer_window)
    clock.at(8, question)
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
    response = {**{name: refs[name] for name in ("task_id", "operation_id", "turn_id", "provider")},
                "write_status": "written"}
    response["claude_wakeup"] = {"ticket": refs["ticket"], "invocation_id": inv, "arm": True, **response}
    post = {"hook_event_name": "PostToolUse", "session_id": w.SESSION_A, "tool_use_id": "respond-id",
            "tool_name": f"mcp__{w.SERVICE}__respond", "tool_response": [{"type": "text", "text": dumps(response)}]}
    wire = tool_frame(1, dumps(response))
    with wake_state.write() as tx:
        tx.insert_call_audit(AuditCall(inv, "origin", "respond", ref=refs["op"], rpc=1, identity={
            "host": "claude", "host_session": w.SESSION_A, "host_context": w.SESSION_A,
            "client_meta": {"claudecode/toolUseId": "respond-id"},
        }))
        tx.publish_call_audit(inv, {
            "v": 1, "claude_wakeup": True, "receipt_sha256": fingerprint(response),
            "wire_sha256": sha256(wire).hexdigest(), "flushed": True, "frame_bytes": len(wire), "bytes_written": len(wire),
        })
    with ExitStack() as original:
        assert original.enter_context(wake_state.leases.try_acquire("host", f"watch:{refs['ticket']}"))

        def release():
            assert w._watch_until(wake_state, refs) == w._stamp(10)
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
    _, refs = w._original(wake_state, phase=phase, start_at=8 - threshold, accepted_at=0, interval=None)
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
    assert db_read(lab, "SELECT state FROM subscription WHERE ticket=?", (ticket,)) == [("active",)]
    assert [phase for phase, _ in _terminal_delivery(lab, ticket)] == ["claimed"]
    [warning] = hooks.deliveries(hooks.start_watch(stop))
    assert warning["event"] == "delivery_unknown"
    read = warning["read"]["arguments"]
    assert read["tasks"][0]["operation_id"] == r["operation_id"]
    assert [phase for phase, _ in _terminal_delivery(lab, ticket)] == ["delivery_unknown"]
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
    overlapping = lab.directory / "standby-observed-held-watch"
    standby_probe = child_probe(lab, f"""
from pathlib import Path
from chancery.state.modeb_locks import LeaseRegistry

acquire = LeaseRegistry.try_acquire
def witness(self, kind, key, **options):
    lease = acquire(self, kind, key, **options)
    if lease is None and kind == "host" and key == {"watch:" + ticket!r}:
        Path({str(overlapping)!r}).touch()
    return lease
LeaseRegistry.try_acquire = witness
""", name="standby-overlap")

    def held():
        with ModeBState.open(lab.root) as state:
            lease = state.leases.try_acquire("host", f"watch:{ticket}")
            if lease is None:
                return True
            lease.release()
            return False

    lab.env.update(crash)
    [primary] = hooks.start_watch(post)
    try:
        eventually(held, bool, timeout=5)
        lab.env.update(standby_probe)
        [standby] = hooks.start_watch(stop)
        eventually(overlapping.exists, bool, timeout=5)
    finally:
        lab.peers.release("kimi", "release")
    assert primary.wait(timeout=5) == 73
    assert primary.stdout.read() == primary.stderr.read() == b""
    [warning] = hooks.deliveries([standby])
    assert warning["event"] == "delivery_unknown"
    assert warning["ref"]["operation_id"] == reply["operation_id"]
    assert [phase for phase, _ in _terminal_delivery(lab, ticket)] == ["delivery_unknown"]
    settled(mcp, reply["task_id"])


def test_claude_foreground_catchup_keeps_the_completed_turn_and_other_read(lab):
    mcp, hooks, first, _, stop = source(lab)
    plan_acp(lab, "dsh", "other offline task", gates=["release"])
    other, _ = hooks.call(mcp, "dispatch", dispatch_args(lab, "dsh", "other", "other offline task"),
                         stop["session_id"], "toolu_other_review")
    lab.peers.release("kimi", "release")
    original = settled(mcp, first["task_id"])
    from chancery.hosts.modeb import scope, subscription

    ticket = first["claude_wakeup"]["ticket"]
    with ModeBState.open(lab.root) as state, state.leases.try_acquire("host", f"watch:{ticket}") as lease:
        # The prior listener exited with its start observation still present.
        with state.write() as tx:
            state.notification_store.record_watch(tx, scope(subscription(tx._db, ticket)), ticket, lease=lease)
    [hook] = hooks.matching("UserPromptSubmit", "")
    process = hooks.launch(hook, {**stop, "hook_event_name": "UserPromptSubmit"})
    assert process.wait(timeout=5) == 0 and process.stderr.read() == b""
    wire = process.stdout.read()
    assert wire.endswith(b"\n") and len(wire) <= CLAUDE_CEILING_BYTES
    context = json.loads(wire)["hookSpecificOutput"]
    assert context["hookEventName"] == "UserPromptSubmit"
    notice = json.loads(context["additionalContext"])
    assert notice["configuration_read"]["arguments"] == original["configuration_read"]["arguments"]
    other_head = eventually(lambda: mcp.call("status", task_id=other["task_id"]), lambda view: view.get("turn_id"))
    assert notice["other_read"] == {"tool": "wait", "arguments": {"seconds": 0, "tasks": [
        {key: other_head[key] for key in ("task_id", "operation_id", "turn_id")},
    ]}}
    assert read_completed_result(mcp, notice, original)["text"] == "kimi offline answer"
    [(state, evidence)] = _terminal_delivery(lab, ticket)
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
    from chancery.hosts.modeb import Broker
    read = Broker._scheduled_read
    p = Path(__file__).parent
    def delayed(self, call, ticket):
        result = read(self, call, ticket)
        if call.rpc_id == 'first' and result and result.get('event'):
            (p/'one').touch()
            deadline=monotonic()+4
            while not (p/'two').exists() and monotonic()<deadline: sleep(.01)
        if call.rpc_id == 'second': (p/'two').touch()
        return result
    Broker._scheduled_read=delayed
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
        lambda row: (row.get("diagnostic") or {}).get("code") == "native_callback_conflict",
    )
    lab.peers.release("kimi", "release")
    eventually(lambda: mcp.call("status", task_id=r["task_id"]), lambda row: row["prompt_terminal"])
    read = r["notification"]["read"]["arguments"]
    first = mcp.call("wait", **read)
    assert first["kind"] == "diagnostic" and not first["prompt_terminal"]
    assert not first["scheduled_check"]["allow_reschedule"] and first["scheduled_check"]["next_at"] is None
    proof = db_read(
        lab,
        """SELECT d.event_key,d.state FROM delivery d JOIN subscription s ON s.id=d.sub
           WHERE s.ticket=? AND d.event_key='completed'""",
        (r["notification"]["ticket"],),
    )
    assert proof == [("completed", "pending")]
    assert first["next_read"]["tool"] == "wait"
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
from chancery.hosts import modeb_watch
modeb_watch.WATCH_SECONDS.update(dsh=.4, kimi=.4)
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
    assert db_read(lab, "SELECT level,session FROM subscription WHERE ticket=?", (reply["notification"]["ticket"],)) == [
        ("pending", None)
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
    eventually(lambda: _codex_host_phase(lab, "review-active"), lambda rows: rows == [(phase,)], timeout=6)
    if event == "Stop":
        eventually(queue.pending, bool)
        assert len(queue.events("enqueue")) == 1
    else:
        assert not queue.pending()


@pytest.mark.parametrize("host,provider,scheduled", [
    ("kimi", "dsh", False), ("dsh", "kimi", False), ("dsh", "kimi", True),
])
def test_recovery_revises_unconfirmed_start(lab, monkeypatch, host, provider, scheduled):
    flag = ("--dsh-web-scheduled-check",) if scheduled else ()
    mcp = connect(lab, *flag, family=host)
    plan_acp(lab, provider, "recovery revision", gates=["release"])
    options = {"progress_interval_seconds": 300} if scheduled else {}
    reply = mcp.call("dispatch", **dispatch_args(lab, provider, "recovery", "recovery revision", **options))
    lab.peers.wait_gate(provider, "release")
    op = reply["operation_id"]
    original = eventually(lambda: mcp.call("status", task_id=reply["task_id"]),
                          lambda head: head["write_status"] == "written")
    ticket = reply["notification"]["ticket"]
    identity = _watch_env(host, "original-session")
    monkeypatch.setitem(modeb_watch.WATCH_SECONDS, host, .8)

    def receive():
        if scheduled:
            return mcp.call("wait", **reply["notification"]["read"]["arguments"])
        out = BytesIO()
        assert modeb_watch.run_ticket(lab.root, ticket, out, environ=identity) == 0
        frame = json.loads(out.getvalue())
        if frame.get("event"):
            mcp.call("wait", **frame["read"]["arguments"])
        return frame

    try:
        with ModeBState.open(lab.root) as state:
            _publish_unconfirmed_start(state, original, "unknown", "controller_stopped")
            first = receive()
            assert first["event"] == "start_unconfirmed" and first["write_status"] == "written"
            _publish_unconfirmed_start(state, original, "failed", "native_session_recovery_unavailable")
            second = receive()
            assert second["event"] == "start_unconfirmed" and second["state"] == "failed"
            assert second["ref"] == first["ref"]
        rows = db_read(lab, """
            SELECT d.revision,json_extract(d.facts,'$.state') FROM delivery d JOIN operation o ON o.id=d.op
            WHERE o.operation_id=? AND d.state='event' AND d.event_key='start_unconfirmed' ORDER BY d.id
        """, (op,))
        assert len(rows) == 2 and rows[0][0] != rows[1][0]
        assert [row[1] for row in rows] == ["unknown", "failed"]
        assert receive().get("event") is None
    finally:
        lab.peers.release(provider, "release")


def _publish_unconfirmed_start(state, original, outcome, reason):
    target = Ref(**ref(original), provider=original["provider"])
    with state.write(task=target) as tx:
        tx.record_outcome(target, outcome, {"source": "observation", "reason": reason})
        state.notification_store.publish_event(tx, target, "start_unconfirmed", reason,
                                               {"state": outcome, "reason": reason, "write_status": "written"})


@pytest.mark.parametrize("entry", ["tick", "stop"])
def test_host_releases_lock_between_audit_batches(tmp_path, monkeypatch, entry):
    from chancery.hosts import modeb_codex
    from chancery.hosts.codex_wire import host_context
    from tests.unit.test_modeb_hosts import _reserve, _subscribe

    thread, turn = str(uuid4()), "foreground"
    wire = host_context(os.environ)
    context = fingerprint(wire)
    with ModeBState.initialize(tmp_path / "state") as state:
        _subscribe(state, _reserve(state, "audit-batches"), thread, context)
        with state.write() as tx:
            db = tx._db
            before = db.execute("SELECT coalesce(max(published_seq),0) FROM call_audit").fetchone()[0]
            db.executemany("""
                INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,class,
                    identity_json,timing_json,output_json,read_candidate)
                VALUES(?,?,'fixture','wait','host_proof','{}','{}','{}',1)
            """, ((f"audit-{i}", before + i) for i in range(1, 130)))
            modeb_codex._store_turn(tx, modeb_codex._turn_prefix(thread, context) + "1", "busy", turn)
        checkpoint, release = Event(), Event()
        saved = state.write
        errors, frontiers = [], []

        @contextmanager
        def measured(*args, **kwargs):
            with saved(*args, **kwargs) as tx:
                yield tx
            with state.read() as db:
                row = db.execute("""
                    SELECT json_extract(value,'$.published_seq') FROM state_meta
                    WHERE ns='host' AND k='read-frontier'
                """).fetchone()
            if row and (not frontiers or frontiers[-1] != row[0]):
                frontiers.append(row[0])
                if row[0] == before + 64:
                    checkpoint.set()
                    assert release.wait(2)

        monkeypatch.setattr(state, "write", measured)
        monkeypatch.setattr(modeb_codex, "POLL_SECONDS", 3)
        monkeypatch.setattr(modeb_codex, "Wire", lambda _: SimpleNamespace(context=wire))

        def run():
            try:
                if entry == "tick":
                    monitor = modeb_codex.Observer(state, {})
                    monkeypatch.setattr(monitor._wake, "wait", lambda _: monitor._stop.set())
                    monitor._run()
                else:
                    modeb_codex.hook(state, {"session_id": thread, "turn_id": turn, "hook_event_name": "Stop",
                                              "stop_hook_active": False}, BytesIO())
            except BaseException as exc:
                errors.append(exc)

        worker = Thread(target=run)
        worker.start()
        try:
            assert checkpoint.wait(2), (frontiers, errors)
            with closing(sqlite3.connect(state.db_path, timeout=.25)) as other:
                other.execute("BEGIN IMMEDIATE")
                assert other.execute("""
                    SELECT json_extract(value,'$.published_seq') FROM state_meta
                    WHERE ns='host' AND k='read-frontier'
                """).fetchone() == (before + 64,)
                other.rollback()
        finally:
            release.set()
            worker.join(4)
        assert not worker.is_alive() and not errors, errors
        assert frontiers == [before + n for n in (64, 128, 129)]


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
    from chancery.hosts import modeb_codex
    modeb_codex._apply_end = lambda *args, **kwargs: os._exit(73)
""")
    try:
        stopped = queue.hook("Stop", "working", env=patch, stop_hook_active=False)
        assert stopped.returncode == 73 and stopped.stdout == ""
    finally:
        lab.peers.release("kimi", "release")
    settled(mcp, reply["task_id"])
    eventually(queue.pending, bool, timeout=6)
    assert _codex_host_phase(lab, "working") == [("idle",)]
    assert len(queue.events("enqueue")) == 1


def test_codex_queue_reservation_without_receipt_exposes_original_read(lab):
    queue = _Queue(lab, "direct")
    patch = _child_patch(lab, """
import sys
if sys.argv[1:2] == ['serve']:
    from chancery.hosts import modeb_codex
    modeb_codex._enqueue_group = lambda *args: {"state": "unknown", "reason": "queue_send_unconfirmed"}
""")
    mcp = queue.serve(env=patch)
    plan_acp(lab, "kimi", "uncertain queue", gates=["release"])
    reply = mcp.call("dispatch", **dispatch_args(lab, "kimi", "queue-exit", "uncertain queue"),
                     meta={"threadId": CODEX_THREAD})
    lab.peers.release("kimi", "release")
    settled(mcp, reply["task_id"])
    eventually(lambda: db_read(lab, """
        SELECT d.state FROM delivery d JOIN operation o ON o.id=d.op
        WHERE o.operation_id=? AND d.state='delivery_unknown'
    """, (reply["operation_id"],)), lambda rows: rows == [("delivery_unknown",)], timeout=5)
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
def test_codex_host_projects_the_thread_without_the_write_lock(tmp_path, monkeypatch, entry):
    from chancery.hosts import modeb_codex
    from chancery.hosts.codex_wire import host_context
    from tests.unit.test_modeb_hosts import _subscribe, _terminal

    thread, turn = str(uuid4()), "foreground"
    context = fingerprint(host_context(os.environ))
    with ModeBState.initialize(tmp_path / "state") as state:
        _subscribe(state, _terminal(state, "projection-audit"), thread, context)
        prefix = modeb_codex._turn_prefix(thread, context)
        with state.write() as tx:
            modeb_codex._store_turn(tx, f"{prefix}1", "idle" if entry == "tick" else "busy", turn)
        entered, release = Event(), Event()
        project = modeb_codex._eligible

        def pause(db, *args, **kwargs):
            rows = project(db, *args, **kwargs)
            if db.execute("PRAGMA query_only").fetchone()[0]:
                entered.set()
                assert release.wait(3)
            return rows

        monkeypatch.setattr(modeb_codex, "_eligible", pause)
        errors = []
        output = BytesIO()

        def run():
            try:
                if entry == "tick":
                    def never_send(*_):
                        raise AssertionError("The stale observation must not reserve a host reminder")
                    modeb_codex._deliver(state, thread, context, wire=SimpleNamespace(enqueue=never_send))
                else:
                    modeb_codex.hook(state, {"session_id": thread, "turn_id": turn, "hook_event_name": "Stop",
                                              "stop_hook_active": False}, output)
            except BaseException as exc:
                errors.append(exc)

        worker = Thread(target=run)
        worker.start()
        try:
            assert entered.wait(3), errors
            with state.write(timeout=.25) as tx:
                modeb_codex._store_turn(tx, f"{prefix}2", "busy", "newer")
        finally:
            release.set()
            worker.join(4)
        assert not worker.is_alive() and not errors, errors
        with state.read() as db:
            assert modeb_codex._turn(db, state, thread, context)[2:] == ("busy", "newer")
            assert db.execute("SELECT 1 FROM call_audit WHERE tool='codex_notification_claim'").fetchone() is None
        assert not output.getvalue()


def test_schedule_uses_the_audited_reply_when_recording_the_delivery_was_busy(lab):
    patch = _child_patch(lab, """
import sqlite3
from chancery.state.modeb_audit import ModeBAuditLog

write = ModeBAuditLog._write_publication
blocked = False

def fail_once(self, tx, call, publication):
    global blocked
    if call.rpc_id == 'receipt-busy' and not blocked:
        blocked = True
        busy = sqlite3.OperationalError('database is locked')
        busy.sqlite_errorcode = sqlite3.SQLITE_BUSY
        raise busy
    return write(self, tx, call, publication)

ModeBAuditLog._write_publication = fail_once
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
        SELECT 1 FROM call_audit WHERE json_extract(rpc,'$')='receipt-busy' AND published_seq IS NOT NULL
          AND json_extract(output_json,'$.flushed')=1
    """), bool, timeout=5)
    final = mcp.call("wait", **args)
    assert final["state"] == "check_closed" and "event" not in final
    assert db_read(lab, """
        SELECT d.state FROM delivery d JOIN subscription s ON s.id=d.sub
        WHERE s.ticket=? AND d.event_key='completed'
    """, (reply["notification"]["ticket"],)) == [
        ("consumed",)
    ]


@pytest.mark.parametrize("host", ["claude", "codex"])
def test_hook_recovery_changes_the_shared_delivery_revision(lab, host):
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
    head = eventually(lambda: mcp.call("status", task_id=reply["task_id"]), lambda row: row["write_status"] == "written")
    try:
        with ModeBState.open(lab.root) as state:
            _publish_unconfirmed_start(state, head, "unknown", "controller_stopped")
            original = receive(True)
            assert (original["event"], original["state"]) == ("start_unconfirmed", "unknown")
            _publish_unconfirmed_start(state, head, "failed", "native_session_recovery_unavailable")
            updated = receive(False)
            assert (updated["event"], updated["state"]) == ("start_unconfirmed", "failed")
            assert updated["ref"] == original["ref"]
        revisions = db_read(lab, """
            SELECT e.revision,json_extract(e.facts,'$.state')
            FROM delivery d JOIN delivery e ON e.id=d.event JOIN subscription s ON s.id=d.sub
            JOIN operation o ON o.id=e.op
            WHERE o.operation_id=? AND s.ticket=? AND e.event_key='start_unconfirmed' ORDER BY e.id
        """, (op, reply["notification"]["ticket"]))
        assert len(revisions) == 2 and revisions[0][0] != revisions[1][0]
        assert [state for _, state in revisions] == ["unknown", "failed"]
    finally:
        lab.peers.release("kimi", "release")
