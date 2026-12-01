"""Caller attribution and the Claude hook's original-operation wake schedule."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
import shlex
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.api import caller_sessions
from chancery.common import dumps, fingerprint
from chancery.hosts import claude, wake_plan
from chancery.state import State
from contract.mcp_cases import db_read
from fixtures.hosts.interaction_wire import prefix, terminal_steps, until, update


SERVICE = "agent_chancery"
SESSION_A = "07ed6d88-aad2-412c-a337-23ecd4a19d67"
SESSION_B = "d5757e2d-57eb-4279-94f9-a92501d5c90f"
AFTER_CLEAR = "1301739b-5d9a-482b-964a-dccda44fa76c"
EPOCH = datetime(2026, 11, 26, 1, tzinfo=UTC)


def _tables(state):
    # The B2 development branch can be run before A's schema lands.
    with state.write() as db:
        if caller_sessions.available(db):
            assert wake_plan.available(db)
            return
        db.execute("""
            CREATE TABLE v025_caller_session (
                kind TEXT NOT NULL, ref TEXT NOT NULL, connection_id TEXT,
                process_session_id TEXT, hook_session_id TEXT, session_id TEXT,
                source TEXT NOT NULL, observed_at TEXT NOT NULL, PRIMARY KEY(kind,ref)
            )
        """)
        db.execute("""
            CREATE TABLE v025_wake_plan (
                ticket TEXT PRIMARY KEY NOT NULL, task_id TEXT NOT NULL, operation_id TEXT NOT NULL UNIQUE,
                provider TEXT NOT NULL, host_session TEXT NOT NULL, progress_due_at TEXT NOT NULL, closed_at TEXT
            )
        """)


@pytest.fixture
def wake_state(tmp_path):
    with closing(State(tmp_path / "state")) as state:
        _tables(state)
        yield state


def _call(lab, mcp, tool, arguments, *, session=None, tool_id=None):
    tool_id = tool_id or f"toolu_{uuid4().hex}"
    if session:
        result = lab.cli("hook", "identity", "--service", SERVICE, "--state-dir", lab.root, input={
            "hook_event_name": "PreToolUse", "tool_name": f"mcp__{SERVICE}__{tool}",
            "tool_use_id": tool_id, "session_id": session,
        })
        assert (result.returncode, result.stdout, result.stderr) == (0, "", "")
    return mcp.call(tool, meta={"claudecode/toolUseId": tool_id}, **arguments)


def _client(lab, process_session, client_name="claude-code"):
    program = lab.directory / "offline-exits-at-handshake"
    if not program.exists():
        # These caller-scope tests need recorded operations and no native prompts.
        program.write_text('#!/bin/sh\nif [ "$1" = --version ]; then echo 1.2.3; else exit 1; fi\n')
        program.chmod(0o700)
    return lab.serve("--claude-hook-wake", "--kimi-binary", program,
                     "--codex-binary", program, client_name=client_name,
                     env={"CLAUDE_CODE_SESSION_ID": process_session})


def _dispatch(lab, client, session, key, provider="kimi"):
    return _call(lab, client, "dispatch", {
        "provider": provider, "workspace": str(lab.workspace), "instruction": key, "request_key": key,
    }, session=session)["task_id"]


def _ids(page):
    return [task["task_id"] for task in page["tasks"]]


def test_mine_filters_every_page_and_survives_claude_reconnect(lab):
    with closing(State(lab.root)) as state:
        _tables(state)
    caller_a = _client(lab, SESSION_A)
    caller_b = _client(lab, SESSION_B)
    first = _dispatch(lab, caller_a, SESSION_A, "a-first")
    unrelated = _dispatch(lab, caller_b, SESSION_B, "b", provider="codex")
    latest = _dispatch(lab, caller_a, SESSION_A, "a-latest", provider="codex")
    mine = {"scope": "mine", "limit": 1}
    page = _call(lab, caller_a, "tasks", mine, session=SESSION_A)
    assert _ids(page) == [latest] and page["scope_basis"] == "session"
    continuation = mine | {"cursor": page["next_cursor"]}
    assert page["next_cursor"]
    assert _call(lab, caller_b, "tasks", continuation, session=SESSION_B)["code"] == "invalid_cursor"
    assert _ids(_call(lab, caller_b, "tasks", mine, session=SESSION_B)) == [unrelated]
    assert caller_a.close() == 0
    resumed = _client(lab, SESSION_A)
    next_page = _call(lab, resumed, "tasks", continuation, session=SESSION_A)
    assert _ids(next_page) == [first] and next_page["next_cursor"] is None
    assert _ids(_call(lab, resumed, "tasks", mine | {"provider": "kimi"}, session=SESSION_A)) == [first]
    assert _ids(_call(lab, resumed, "tasks", mine | {"provider": "codex"}, session=SESSION_A)) == [latest]
    default = resumed.call("tasks", limit=1)
    explicit = resumed.call("tasks", limit=1, scope="all")
    assert set(default) == set(explicit) == {"tasks", "next_cursor"}
    assert _ids(default) == _ids(explicit) == [latest]
    assert default["next_cursor"] == explicit["next_cursor"]
    all_next = resumed.call("tasks", limit=1, cursor=default["next_cursor"])
    assert _ids(all_next) == [unrelated]
    assert resumed.call("tasks", scope="private")["code"] == "invalid_params"


def test_clear_preserves_old_attribution_and_first_new_page_uses_connection(lab):
    with closing(State(lab.root)) as state:
        _tables(state)
    caller = _client(lab, SESSION_A)
    old_task = _dispatch(lab, caller, SESSION_A, "old")
    page = _call(lab, caller, "tasks", {"scope": "mine"}, session=AFTER_CLEAR)
    assert page == {"tasks": [], "next_cursor": None, "scope": "mine",
                    "scope_basis": "connection", "scope_reason": "session_id_mismatch"}
    new_task = _dispatch(lab, caller, AFTER_CLEAR, "first-after-clear")
    second_new = _dispatch(lab, caller, AFTER_CLEAR, "second-after-clear", provider="codex")
    page = _call(lab, caller, "tasks", {"scope": "mine", "limit": 1}, session=AFTER_CLEAR)
    assert _ids(page) == [second_new] and page["scope_reason"] == "session_id_mismatch"
    following = _call(lab, caller, "tasks", {"scope": "mine", "cursor": page["next_cursor"]}, session=AFTER_CLEAR)
    assert _ids(following) == [new_task]
    assert db_read(lab, """
        SELECT process_session_id,hook_session_id,session_id,source FROM v025_caller_session
        WHERE kind='task' AND ref IN (?,?) ORDER BY observed_at
    """, (old_task, new_task)) == [
        (SESSION_A, SESSION_A, SESSION_A, "process_env"),
        (SESSION_A, AFTER_CLEAR, None, "uncertain"),
    ]
    assert db_read(lab, """
        SELECT process_session_id,hook_session_id,source FROM v025_caller_session WHERE kind='connection'
    """) == [(SESSION_A, AFTER_CLEAR, "uncertain")]
    resumed = _client(lab, SESSION_A)
    assert _ids(_call(lab, resumed, "tasks", {"scope": "mine"}, session=SESSION_A)) == [old_task]


@pytest.mark.parametrize(("client_name", "env", "reason"), [
    ("codex-mcp-client", SESSION_A, "session_id_unavailable"),
    ("claude-code", "not-a-session-id", "session_id_unavailable"),
    ("claude-code", SESSION_A, "hook_unverified"),
])
def test_mine_connection_fallback_does_not_transfer_to_another_connection(lab, client_name, env, reason):
    with closing(State(lab.root)) as state:
        _tables(state)
    caller = _client(lab, env, client_name)
    task = _dispatch(lab, caller, None, "connection-only")
    page = caller.call("tasks", scope="mine")
    assert _ids(page) == [task] and page["scope_basis"] == "connection" and page["scope_reason"] == reason
    assert caller.close() == 0
    fresh = _client(lab, env, client_name)
    assert _ids(fresh.call("tasks", scope="mine")) == []


def test_pre_hook_evidence_is_used_only_for_the_matching_mcp_invocation(lab):
    with closing(State(lab.root)) as state:
        _tables(state)
    caller = _client(lab, SESSION_A)
    task = _dispatch(lab, caller, SESSION_A, "verified")
    tool_id = "toolu_single_use"
    first = _call(lab, caller, "tasks", {"scope": "mine"}, session=SESSION_A, tool_id=tool_id)
    assert _ids(first) == [task]
    reused = _call(lab, caller, "tasks", {"scope": "mine"}, tool_id=tool_id)
    assert _ids(reused) == [] and reused["scope_reason"] == "hook_unverified"


def test_acp_advance_uses_native_tool_and_model_activity(lab):
    with closing(State(lab.root)) as state:
        _tables(state)
        startup, session = prefix(lab, "kimi")
        lab.peers.plan("kimi", [
            *startup, {"gate": "b2-accept"},
            update(session, "tool_call", toolCallId="tool", status="in_progress"),
            {"gate": "b2-finish-tool"},
            update(session, "tool_call_update", toolCallId="tool", status="completed"),
            {"gate": "b2-model"},
            update(session, "agent_thought_chunk", content={"type": "text", "text": "not public"}),
            {"gate": "b2-terminal"}, *terminal_steps(session, "offline answer"),
        ])
        com = lab.serve("--claude-hook-wake", client_name="claude-code")
        task = _dispatch(lab, com, None, "acp-progress")
        lab.peers.wait_gate("kimi", "b2-accept")
        with state.write() as db:
            # B1 saves the interval in the startup snapshot on the integrated branch.
            db.execute("UPDATE task SET startup_json=json_set(startup_json,'$.progress_interval_seconds',300) WHERE task_id=?",
                       (task,))
        lab.peers.release("kimi", "b2-accept")

        def evidence(phase):
            return until(lambda: db_read(lab, """
                SELECT json_extract(outcome_json,'$.wake_activity') FROM turn WHERE task_id=?
            """, (task,)), lambda rows: rows and rows[0][0] and phase(json.loads(rows[0][0])),
                description="native activity not projected")

        tool = json.loads(evidence(lambda activity: activity["running_tools"] == ["tool"])[0][0])
        lab.peers.release("kimi", "b2-finish-tool")
        done = json.loads(evidence(lambda activity: activity["seq"] > tool["seq"] and not activity["running_tools"])[0][0])
        lab.peers.release("kimi", "b2-model")
        model = json.loads(evidence(lambda activity: activity["phase"] == "model")[0][0])
        assert tool["seq"] < done["seq"] < model["seq"]
        assert model["phase"] == "model" and set(model) == {"phase", "running_tools", "seq", "stamp"}
        lab.peers.release("kimi", "b2-terminal")
        assert com.call("wait", task_id=task, seconds=2)["prompt_terminal"] is True


class Clock:
    def __init__(self):
        self.seconds = 0
        self.updates = []

    def now(self):
        return EPOCH + timedelta(seconds=self.seconds)

    def monotonic(self):
        return self.seconds

    def sleep(self, duration):
        target = self.seconds + duration
        while self.updates and self.updates[0][0] <= target:
            self.seconds, change = self.updates.pop(0)
            change()
        self.seconds = target

    def at(self, seconds, fn):
        self.updates.append((seconds, fn))
        self.updates.sort(key=lambda event: event[0])


def _stamp(seconds):
    return (EPOCH + timedelta(seconds=seconds)).isoformat(timespec="microseconds").replace("+00:00", "Z")


@pytest.fixture
def clock(monkeypatch):
    source = Clock()
    monkeypatch.setattr(claude, "time", source)
    monkeypatch.setattr(claude, "WATCH_POLL_SECONDS", 1)
    monkeypatch.setattr(claude, "PROGRESS_POLL_SECONDS", 1)
    monkeypatch.setattr(wake_plan, "now", source.now)
    return source


def _evidence(db, refs, seconds, method, *, item_type=None, native_turn="native-turn", connection="native-conn"):
    from chancery.state.codex_records import insert_record

    raw = dumps({"method": method, "frame": {"method": method, "params": {"item": {"type": item_type}}},
                 "direction": "in", "native_turn_id": native_turn, "stamp": seconds})
    data = raw.encode()
    sha = sha256(data).hexdigest()
    scope = (*refs, connection, 1, None, None)
    return insert_record(db, scope, "native_event", "native_record", _stamp(seconds), data, len(data), sha, sha)


def _original(state, *, interval=300, phase="model", start_at=0, name="original", sequence=1):
    refs = tuple(f"{kind}-{name}" for kind in ("task", "operation", "turn"))
    task, op, turn = refs
    ticket, invocation = str(uuid4()), str(uuid4())
    tool_use_id = "toolu_" + name
    thread = "native-thread-" + name
    connection = "native-conn" if name == "original" else "native-conn-" + name
    startup = {"label": "代表性原轮"}
    if interval is not None:
        startup["progress_interval_seconds"] = interval
    body = {"task_id": task, "operation_id": op, "turn_id": None, "provider": "codex"}
    body["claude_wakeup"] = {**body, "ticket": ticket, "invocation_id": invocation, "arm": True}
    audit = {
        "received_at": _stamp(start_at), "client_meta": {"claudecode/toolUseId": tool_use_id},
        "claude_process_session_id": SESSION_A, "host_body_sha256": fingerprint(body),
        "flushed": True, "frame_bytes": 200, "bytes_written": 200,
    }
    progress = {"last_activity_at": _stamp(start_at), "tool_calls": 1}
    outcome = {"native_start_evidence": {"kind": "turn/started"}, "progress": progress}
    if phase == "waiting_start":
        outcome = {"prompt_written_at": _stamp(start_at)}
    if phase == "tool":
        progress["recent_tools"] = [{"type": "commandExecution", "status": "inProgress", "command": "sleep"}]
    with state.write() as db:
        db.execute("""
            INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,legacy_seq,
                                   owner_epoch,head_json)
            VALUES(?,'codex','.','.',?,?,0,1,'{}')
        """, (task, dumps(startup), _stamp(0)))
        db.execute("""
            INSERT INTO codex_operation VALUES(?,?,'codex','dispatch',?,'fingerprint','','sha',?,?, '')
        """, (op, task, name, _stamp(0), dumps({"state": "running"})))
        db.execute("UPDATE codex_task SET current_operation_id=?,active_operation_id=? WHERE task_id=?", (op, op, task))
        db.execute("INSERT INTO codex_connection VALUES(?,?,1,?)", (connection, task, _stamp(0)))
        event = _evidence(db, (task, op, None), start_at, "thread/start", connection=connection)
        db.execute("INSERT INTO codex_callee_thread VALUES(?,?,?)", (thread, task, event))
        db.execute("""
            INSERT INTO codex_task_turn(turn_id,task_id,operation_id,thread_id,native_turn_id,
                                        client_user_message_id,connection_id,session_prompt_seq,prompt_rpc_json,
                                        native_binding_json,outcome_json,answer_characters,answer_sha256)
            VALUES(?,?,?,?,'native-turn',?,?,1,'1','{}',?,0,'')
        """, (turn, task, op, thread, "initial-message-" + name, connection, dumps(outcome)))
        if phase != "waiting_start":
            method = {"model": "turn/started", "tool": "item/started", "other": "item/completed"}[phase]
            _evidence(db, refs, start_at, method, item_type="commandExecution" if phase == "tool" else None,
                      connection=connection)
        db.execute("""
            INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,provider,task_id,operation_id,
                                   timing_json,output_json)
            VALUES(?,?,'mcp-connection','dispatch','codex',?,?,'{}',?)
        """, (invocation, sequence, task, op, dumps(audit)))
        db.execute("""
            INSERT INTO codex_host_subscription VALUES(?,'claude',NULL,?,?,?,?)
        """, (ticket, invocation, task, op, dumps({"tool_use_id": tool_use_id})))
    return {
        "hook_event_name": "PostToolUse", "session_id": SESSION_A, "tool_use_id": tool_use_id,
        "tool_name": f"mcp__{SERVICE}__dispatch", "tool_response": [{"type": "text", "text": dumps(body)}],
    }, {"ticket": ticket, "task_id": task, "operation_id": op, "turn_id": turn}


def _sample(monkeypatch, clock):
    collected = []

    def emit(_, frame, deadline):
        collected.append((clock.seconds, json.loads(frame)))
        return claude._WriteOutcome.COMPLETE

    monkeypatch.setattr(claude, "_write_frame", emit)
    return collected


def _hook(state, payload):
    return claude.hook(state, "watch", payload, None, service=SERVICE)


def _stop(session=SESSION_A):
    return {"hook_event_name": "Stop", "session_id": session}


def _finish(state, refs, seconds):
    with state.write() as db:
        db.execute("UPDATE codex_task_turn SET terminal_kind='native_stop',terminal_at=?,terminal_seq=11,"
                   "outcome_json=? WHERE turn_id=?", (_stamp(seconds), dumps({"stop_reason": "completed", "final": True}),
                                                     refs["turn_id"]))
        db.execute("UPDATE codex_operation SET outcome_json=? WHERE operation_id=?",
                   (dumps({"state": "completed"}), refs["operation_id"]))
        db.execute("UPDATE codex_task SET active_operation_id=NULL WHERE task_id=?", (refs["task_id"],))


def test_progress_at_300_then_rearms_after_any_tool_and_stop_across_3590(wake_state, clock, monkeypatch):
    emitted = _sample(monkeypatch, clock)
    payload, refs = _original(wake_state, phase="tool", start_at=-1499)
    terminal_at = 3950
    clock.at(terminal_at, lambda: _finish(wake_state, refs, terminal_at))
    assert _hook(wake_state, payload) == 2
    assert [(elapsed, event["event"]) for elapsed, event in emitted] == [(300, "progress")]
    assert emitted[0][1]["label"] == "代表性原轮"
    assert emitted[0][1]["progress"] == {
        "tool_calls": 1, "last_activity_at": _stamp(-1499),
        "recent_tools": [{"command": "sleep", "status": "inProgress", "type": "commandExecution"}],
    }
    post_tool = {"hook_event_name": "PostToolUse", "session_id": SESSION_A, "tool_name": "Read"}
    assert _hook(wake_state, post_tool) == 2
    assert emitted[-1][0] == 301 and emitted[-1][1]["quiet_phase"] == "tool"
    assert _hook(wake_state, _stop(SESSION_B)) == 0
    with claude._watch_lock(wake_state, refs["ticket"]) as locked:
        assert locked and _hook(wake_state, post_tool) == 0
    assert clock.seconds == 301
    for at in range(600, terminal_at, 300):
        assert _hook(wake_state, _stop()) == 2
        assert emitted[-1][0] == at and emitted[-1][1]["event"] == "progress"
    assert _hook(wake_state, _stop()) == 2
    assert clock.seconds - emitted[0][0] > 3590 and emitted[-1][1]["event"] == "completed"
    assert _hook(wake_state, _stop()) == 0
    assert _hook(wake_state, payload) == 0
    assert len(emitted) == 15
    assert sum(notice["event"] == "stuck" for _, notice in emitted) == 1
    for _, notice in emitted:
        assert notice["ref"] == {key: refs[key] for key in ("task_id", "operation_id", "turn_id")}
    with wake_state.read() as db:
        claims = db.execute("""
            SELECT event_key,json_extract(delivery_claim_json,'$.hook_event'),
                             json_extract(delivery_claim_json,'$.session_id')
            FROM codex_host_event WHERE ticket=? ORDER BY rowid
        """, (refs["ticket"],)).fetchall()
    assert list(map(tuple, claims)) == [
        ("progress", "PostToolUse", SESSION_A), ("stuck", "PostToolUse", SESSION_A),
        *[("progress", "Stop", SESSION_A)] * 12, ("completed", "Stop", SESSION_A),
    ]


def _watch_until(state, refs):
    with state.read() as db:
        return db.execute("SELECT json_extract(binding_json,'$.watch_until') FROM codex_host_subscription "
                          "WHERE ticket=?", (refs["ticket"],)).fetchone()[0]


def test_stop_renews_after_own_stuck_notice_and_delivers_terminal_once(wake_state, clock, monkeypatch):
    emitted = _sample(monkeypatch, clock)
    payload, refs = _original(wake_state, interval=10_000)
    clock.at(7200, lambda: _finish(wake_state, refs, 7200))
    assert _hook(wake_state, payload) == 2
    assert [(at, notice["event"]) for at, notice in emitted] == [(900, "stuck")]
    assert _watch_until(wake_state, refs) == _stamp(7190)

    code = _hook(wake_state, _stop())
    assert (code, clock.seconds) == (2, 7200)
    assert _watch_until(wake_state, refs) == _stamp(900 + 7190)
    assert _hook(wake_state, _stop()) == 0
    assert _hook(wake_state, payload) == 0
    assert [(at, notice["event"]) for at, notice in emitted] == [(900, "stuck"), (7200, "completed")]
    original = {key: refs[key] for key in ("task_id", "operation_id", "turn_id")}
    assert all(notice["ref"] == original for _, notice in emitted)


def test_failed_stuck_notice_does_not_renew_on_stop(wake_state, clock, monkeypatch):
    payload, refs = _original(wake_state, interval=10_000)
    with monkeypatch.context() as failing:
        failing.setattr(claude, "_write_frame", lambda *_: claude._WriteOutcome.FAILED)
        assert _hook(wake_state, payload) == 0
    assert clock.seconds == 900
    emitted = _sample(monkeypatch, clock)
    # The failed notice can be claimed again, without extending its window.
    assert _hook(wake_state, _stop()) == 2
    assert [(at, notice["event"]) for at, notice in emitted] == [(900, "stuck")]
    assert _watch_until(wake_state, refs) == _stamp(7190)


def test_intervals_report_a_written_turn_that_has_not_started(wake_state, clock, monkeypatch):
    emitted = _sample(monkeypatch, clock)
    payload, _ = _original(wake_state, phase="waiting_start")
    assert _hook(wake_state, payload) == 2
    assert emitted[-1][1]["event"] == "stuck" and clock.seconds == 300
    assert _hook(wake_state, _stop()) == 2
    assert emitted[-1][1]["progress"] == {"waiting_start_seconds": 300}
    assert _hook(wake_state, _stop()) == 2
    assert emitted[-1][1]["progress"] == {"waiting_start_seconds": 600}
    assert clock.seconds == 600


@pytest.mark.parametrize("phase", ["model", "tool", "other", "waiting_start"])
def test_silence_thresholds_and_revision_dedup(wake_state, clock, monkeypatch, phase):
    emitted = _sample(monkeypatch, clock)
    threshold = {"model": 900, "tool": 1800, "other": 300, "waiting_start": 300}[phase]
    payload, refs = _original(wake_state, interval=10_000, phase=phase)
    assert _hook(wake_state, payload) == 2
    elapsed, notice = emitted[0]
    assert elapsed == threshold and notice["event"] == "stuck" and notice["quiet_phase"] == phase
    sub = {"ticket": refs["ticket"], "host_session": SESSION_A,
           "task_id": refs["task_id"], "operation_id": refs["operation_id"], "provider": "codex"}
    with wake_state.read() as db:
        assert claude._scan(db, sub, clock.now() + timedelta(seconds=1)).pending == []
    now = clock.seconds
    with wake_state.write() as db:
        native_refs = tuple(refs[key] for key in ("task_id", "operation_id", "turn_id"))
        _evidence(db, native_refs, now, "item/completed", item_type="commandExecution", native_turn="stale-turn")
    with wake_state.read() as db:
        assert claude._scan(db, sub, clock.now() + timedelta(seconds=1)).pending == []
    new_seconds = now + 9
    clock.sleep(9)
    with wake_state.write() as db:
        _evidence(db, native_refs, new_seconds, "item/completed")
        db.execute("UPDATE codex_task_turn SET outcome_json=? WHERE turn_id=?",
                   (dumps({"native_start_evidence": {"kind": "turn/started"},
                           "progress": {"last_activity_at": _stamp(new_seconds)}}), refs["turn_id"]))
    assert _hook(wake_state, _stop()) == 2
    assert emitted[-1][0] == new_seconds + 300
    assert emitted[-1][1]["quiet_phase"] == "other"
    assert len(emitted) == 2


@pytest.mark.parametrize("settles", [False, True])
def test_without_interval_respects_the_original_watch_deadline(wake_state, clock, monkeypatch, settles):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = _sample(monkeypatch, clock)
    payload, refs = _original(wake_state, interval=None, phase="tool")
    if settles:
        clock.at(9, lambda: _finish(wake_state, refs, 9))
    assert _hook(wake_state, payload) == (2 if settles else 0)
    assert _hook(wake_state, _stop()) == 0
    if settles:
        assert [(elapsed, event["event"]) for elapsed, event in emitted] == [(9, "completed")]
    else:
        assert not emitted and clock.seconds == 10


def _arm_tasks(state, clock, specifications):
    refs = []
    for sequence, (at, interval) in enumerate(specifications, 1):
        clock.sleep(at - clock.seconds)
        payload, ref = _original(state, interval=interval, start_at=at, name=f"task-{sequence}", sequence=sequence)
        [parsed] = claude.hook_payload(payload, "watch", SERVICE)
        assert claude._verified(state, payload, "watch", parsed, shared=True)["ticket"] == ref["ticket"]
        refs.append(ref)
    return refs


def _terminal_deliveries(emitted):
    return [(at, notice["ref"]["task_id"]) for at, notice in emitted if notice["event"] == "completed"]


def test_two_default_watches_rehang_individually_after_either_task_completes(wake_state, clock, monkeypatch):
    emitted = _sample(monkeypatch, clock)
    first, second = _arm_tasks(wake_state, clock, [(0, None), (0, None)])
    clock.at(2, lambda: _finish(wake_state, second, 2))
    clock.at(3, lambda: _finish(wake_state, first, 3))
    assert _hook(wake_state, _stop(SESSION_B)) == 0
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 0
    assert _terminal_deliveries(emitted) == [(2, second["task_id"]), (3, first["task_id"])]


@pytest.mark.parametrize("interval", [None, 10_000])
@pytest.mark.parametrize("pickup_at", [5, 12])
def test_other_tasks_notice_preserves_the_original_watch_deadline(wake_state, clock, monkeypatch, interval, pickup_at):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = _sample(monkeypatch, clock)
    first, other = _arm_tasks(wake_state, clock, [(0, interval), (4, None)])
    clock.at(5, lambda: _finish(wake_state, other, 5))
    clock.at(11, lambda: _finish(wake_state, first, 11))

    assert _hook(wake_state, _stop()) == 2
    assert clock.seconds == 5
    clock.sleep(pickup_at - clock.seconds)
    assert _hook(wake_state, _stop()) == 0
    assert clock.seconds == max(pickup_at, 10)
    assert _watch_until(wake_state, first) == _stamp(10)
    assert _terminal_deliveries(emitted) == [(5, other["task_id"])]


def test_one_expiring_default_window_leaves_other_tasks_under_watch(wake_state, clock, monkeypatch):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = _sample(monkeypatch, clock)
    expired, second, third = _arm_tasks(wake_state, clock, [(0, None), (8, None), (9, None)])
    clock.at(11, lambda: _finish(wake_state, expired, 11))
    clock.at(12, lambda: _finish(wake_state, second, 12))
    clock.at(15, lambda: _finish(wake_state, third, 15))
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 0
    assert _terminal_deliveries(emitted) == [(12, second["task_id"]), (15, third["task_id"])]


@pytest.mark.parametrize("interval", [None, 10_000])
def test_terminal_observed_in_its_window_survives_rehang_after_it_expires(wake_state, clock, monkeypatch, interval):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 10)
    emitted = _sample(monkeypatch, clock)
    first, second, third = _arm_tasks(wake_state, clock, [(0, interval), (4, None), (5, None)])
    _finish(wake_state, third, 5)
    assert _hook(wake_state, _stop()) == 2
    # First task ends in the gap between watchers, inside its own time limit.
    _finish(wake_state, first, 9)
    _finish(wake_state, second, 10)
    clock.sleep(6)
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 0
    assert sorted(_terminal_deliveries(emitted)) == [
        (5, third["task_id"]), (11, first["task_id"]), (11, second["task_id"]),
    ]
    assert _watch_until(wake_state, first) == _stamp(10)


def test_progress_and_terminal_during_one_watch_keep_all_later_deliveries(wake_state, clock, monkeypatch):
    emitted = _sample(monkeypatch, clock)
    first, second, third = _arm_tasks(wake_state, clock, [(0, 300), (0, None), (0, None)])
    emit = claude._write_frame

    def finish_during_progress(stderr, frame, deadline):
        if json.loads(frame)["event"] == "progress":
            assert clock.seconds == 300
            _finish(wake_state, second, 300)
        return emit(stderr, frame, deadline)

    monkeypatch.setattr(claude, "_write_frame", finish_during_progress)
    clock.at(302, lambda: _finish(wake_state, third, 302))
    clock.at(303, lambda: _finish(wake_state, first, 303))
    assert _hook(wake_state, _stop()) == 2
    assert emitted[0][1]["event"] == "progress"
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 0
    assert _terminal_deliveries(emitted) == [
        (300, second["task_id"]), (302, third["task_id"]), (303, first["task_id"]),
    ]


def test_hook_settings_install_the_long_async_watch_and_match_the_configured_service():
    settings = claude.hook_settings("path with spaces/chancery", "test state", service="custom__server")
    hooks = settings["hooks"]
    assert set(hooks) == {"UserPromptSubmit", "PreToolUse", "PostToolUse", "Stop"}
    for event, mode in (("UserPromptSubmit", "catchup"), ("PreToolUse", "identity")):
        [group] = hooks[event]
        assert "matcher" not in group
        [handler] = group["hooks"]
        assert "asyncRewake" not in handler and handler["timeout"] == 5
        assert shlex.split(handler["command"]) == [
            "path with spaces/chancery", "hook", mode, "--state-dir", "test state", "--service", "custom__server",
        ]
    assert hooks["PostToolUse"][0]["matcher"] == "^mcp__custom__server__(status|wait|result)$"
    watches = hooks["PostToolUse"][1]["hooks"] + hooks["Stop"][0]["hooks"]
    for watch in watches:
        assert watch["asyncRewake"] is True and watch["timeout"] == 7200
        assert shlex.split(watch["command"]) == [
            "path with spaces/chancery", "hook", "watch", "--state-dir", "test state", "--service", "custom__server",
        ]
    assert claude.WATCH_SECONDS < watches[0]["timeout"]


def test_inactive_old_revision_does_not_send_another_periodic_progress(wake_state, clock, monkeypatch):
    emitted = _sample(monkeypatch, clock)
    payload, refs = _original(wake_state, interval=300, phase="other")
    assert _hook(wake_state, payload) == 2 and emitted[-1][1]["event"] == "stuck"
    clock.sleep(24 * 3600)
    row = {"ticket": refs["ticket"], "host_session": SESSION_A, "provider": "codex",
           "task_id": refs["task_id"], "operation_id": refs["operation_id"]}
    with wake_state.read() as db:
        task = wake_plan.task_for(db, row)
        plan = wake_plan.open_plan(db, row)
        assert [kind for kind, _, _ in wake_plan.live_events(db, plan, task, clock.now())] == ["stuck"]
    _finish(wake_state, refs, clock.seconds)
    with wake_state.read() as db:
        task = wake_plan.task_for(db, row)
        assert list(wake_plan.live_events(db, plan, task, clock.now())) == []


def test_claude_observation_end_can_be_followed_by_a_recovered_terminal(wake_state, clock, monkeypatch):
    from chancery.tasks.records import add_action, task_row, transition_action

    emitted = _sample(monkeypatch, clock)
    payload, refs = _original(wake_state, interval=None)
    with wake_state.write() as db:
        task = task_row(db, refs["task_id"])
        action = add_action(db, task, refs["operation_id"], refs["turn_id"], "prompt", f"prompt:{refs['operation_id']}", {})
        transition_action(db, action, "sent", provider="codex", write_status="written")
        db.execute("UPDATE codex_operation SET outcome_json=? WHERE operation_id=?", (
            dumps({"state": "interrupted", "observation_end_basis": {"local_end": {
                "reason": "controller_stopped", "recorded_at": _stamp(0),
            }}}), refs["operation_id"],
        ))
        db.execute("UPDATE codex_task SET active_operation_id=NULL WHERE task_id=?", (refs["task_id"],))
    assert _hook(wake_state, payload) == 2
    assert emitted[-1][1]["event"] == "observation_ended"
    clock.at(7, lambda: _finish(wake_state, refs, 7))
    assert _hook(wake_state, _stop()) == 2
    assert _hook(wake_state, _stop()) == 0
    assert [(at, item["event"], item["ref"]["operation_id"]) for at, item in emitted] == [
        (0, "observation_ended", refs["operation_id"]), (7, "completed", refs["operation_id"]),
    ]


def test_claude_quiet_without_periodic_progress_is_delivered_once(wake_state, clock, monkeypatch):
    emitted = _sample(monkeypatch, clock)
    payload, refs = _original(wake_state, interval=None, phase="tool")
    clock.at(1810, lambda: _finish(wake_state, refs, 1810))
    assert _hook(wake_state, payload) == 2
    assert [(at, item["event"]) for at, item in emitted] == [(1800, "stuck")]
    assert emitted[0][1]["read"]["arguments"]["tasks"][0]["operation_id"] == refs["operation_id"]
    assert _hook(wake_state, _stop()) == 2
    assert [(at, item["event"]) for at, item in emitted] == [(1800, "stuck"), (1810, "completed")]


def test_claude_post_tool_waits_for_a_delayed_audited_reply(wake_state, clock, monkeypatch):
    monkeypatch.setattr(claude, "WATCH_SECONDS", 3)
    emitted = _sample(monkeypatch, clock)
    payload, refs = _original(wake_state)
    invocation = claude.hook_payload(payload, "watch", SERVICE)[0][2]["invocation_id"]
    with wake_state.write() as db:
        db.execute("UPDATE call_audit SET published_seq=NULL WHERE invocation_id=?", (invocation,))
    _finish(wake_state, refs, 0)

    def publish_reply():
        with wake_state.write() as db:
            db.execute("UPDATE call_audit SET published_seq=1 WHERE invocation_id=?", (invocation,))

    clock.at(1, publish_reply)
    assert _hook(wake_state, payload) == 2
    [(at, item)] = emitted
    assert at == pytest.approx(1) and item["event"] == "completed"


def test_claude_stop_takes_over_a_ticket_when_post_tool_releases_it(wake_state, clock, monkeypatch):
    from contextlib import ExitStack

    emitted = _sample(monkeypatch, clock)
    [refs] = _arm_tasks(wake_state, clock, [(0, None)])
    with ExitStack() as post_tool:
        assert post_tool.enter_context(claude._watch_lock(wake_state, refs["ticket"]))
        clock.at(2, post_tool.close)
        clock.at(3, lambda: _finish(wake_state, refs, 3))
        assert _hook(wake_state, _stop()) == 2
    assert [(at, item["event"]) for at, item in emitted] == [(3, "completed")]
    assert _hook(wake_state, _stop()) == 0


def test_claude_watch_retries_a_busy_read_after_registration(wake_state, clock, monkeypatch):
    import sqlite3

    emitted = _sample(monkeypatch, clock)
    [refs] = _arm_tasks(wake_state, clock, [(0, None)])
    scan = claude._scan
    attempts = []

    def busy_once(*args, **kwargs):
        attempts.append(clock.seconds)
        if len(attempts) == 1:
            error = sqlite3.OperationalError("offline busy read")
            error.sqlite_errorcode = sqlite3.SQLITE_BUSY_RECOVERY
            raise error
        return scan(*args, **kwargs)

    monkeypatch.setattr(claude, "_scan", busy_once)
    clock.at(2, lambda: _finish(wake_state, refs, 2))
    assert _hook(wake_state, _stop()) == 2
    assert attempts[:2] == [0, 1]
    assert [(at, item["event"]) for at, item in emitted] == [(2, "completed")]
