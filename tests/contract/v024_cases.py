"""Shared test inputs and checks for the v0.2.4 MCP contract."""

import json
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from struct import unpack_from

import pytest

from tests.contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_result, native_session, plan_acp_resume,
    prompt, settled,
)
from peers.control import startup_steps


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "v024"
CLIENTS = json.loads((FIXTURES / "client-initialize.json").read_text(encoding="utf-8"))
KNOWN_PROVIDERS = ("kimi", "dsh", "codex")
V026_PROVIDERS = (*KNOWN_PROVIDERS, "agy")
BUSINESS_METHODS = {
    "session/prompt", "session/cancel", "session/close", "turn/start", "turn/interrupt",
}
TOOLS = {
    "info", "dispatch", "tasks", "status", "wait", "respond", "followup",
    "cancel", "close", "result", "artifact",
}


def finish_initialize(mcp, response):
    assert "result" in response and "error" not in response, response
    mcp.greeting = response["result"]
    mcp.notify("notifications/initialized")
    return response


def initialize(mcp, params):
    return finish_initialize(mcp, mcp.request("initialize", params))


def leave_original_process_unverified(lab, original):
    """Represent an older turn with no durable evidence of its writer identity."""
    table = "codex_task_turn" if original["provider"] == "codex" else "turn"
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute(f"UPDATE {table} SET native_binding_json=json_remove(native_binding_json,'$.writer_process_identity') "
                   "WHERE turn_id=?", (original["turn_id"],))


@contextmanager
def paused_startup_recovery(lab, *, after_scan=False):
    """Expose startup recovery's queue boundary without changing the handshake."""
    from tests.unit.codex_service_cases import child_probe

    reached = lab.directory / "startup-recovery-paused"
    release = lab.directory / "startup-recovery-release"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks import TaskService

        scan = TaskService._recover_on_start
        def pause(self):
            if {after_scan!r}:
                scan(self)
            Path({str(reached)!r}).touch()
            until = Path({str(release)!r})
            deadline = monotonic() + 12
            while not until.exists() and monotonic() < deadline:
                sleep(.01)
            assert until.exists()
            if not {after_scan!r}:
                scan(self)
        TaskService._recover_on_start = pause
    """, name="startup-recovery-order")
    try:
        yield env, lambda: eventually(reached.exists, bool)
    finally:
        release.touch()


DEFAULT_PEER_HOME = object()


def connect(lab, *argv, family="claude", tag=None, codex=False, codex_home=DEFAULT_PEER_HOME, env=None, ready=True,
            observe_input=False, approve_legacy=False):
    args = list(argv)
    if tag is not None:
        args.extend(("--caller-family", tag))
    if codex:
        binary = Path(__file__).resolve().parents[1] / "peers" / "codex"
        args.extend(("--codex-binary", binary))
        if codex_home is DEFAULT_PEER_HOME:
            codex_home = lab.env["CODEX_HOME"]
        if codex_home is not None:
            args.extend(("--codex-home", codex_home))
    serve = lab.serve_legacy if approve_legacy else lab.serve
    mcp = serve(*args, ready=False, env=env, observe_input=observe_input)
    if ready:
        initialize(mcp, CLIENTS[family])
    return mcp


def dispatch_args(lab, provider, key, instruction="phase one marker", **extra):
    return {
        "workspace": str(lab.workspace), "provider": provider, "request_key": key,
        "instruction": instruction, **extra,
    }


def plan_acp(lab, provider, instruction, *, answer=None, connection=1,
             session=None, resume=False, gates=(), followup=None):
    session = session or native_session(provider, f"v024-{connection}")
    steps = startup_steps(provider, lab.workspace, session_id=session, resume=resume)
    steps.append(prompt(session, "phase-one", instruction))
    steps.extend({"gate": gate} for gate in gates)
    steps += [chunk(provider, session, answer or f"{provider} offline answer"),
              native_result("phase-one", stopReason="end_turn")]
    lab.peers.plan(provider, steps, connection=connection)
    if followup is not None:
        followup_instruction, followup_answer = followup
        plan_acp_resume(lab, provider, session, [
            prompt(session, "phase-one-followup", followup_instruction),
            chunk(provider, session, followup_answer, message="message-2"),
            native_result("phase-one-followup", stopReason="end_turn"),
        ], connection=connection + 1)
    return session


def complete_acp(mcp, lab, provider, *, key, instruction, connection=1, meta=None):
    reply = accepted(mcp.call("dispatch", **dispatch_args(lab, provider, key, instruction), meta=meta), provider)
    head = settled(mcp, reply["task_id"])
    assert head["operation_id"] == reply["operation_id"]
    [business] = lab.peers.received(provider, connection=connection, method="session/prompt")
    assert business["params"]["prompt"][0]["text"] == instruction
    return reply, head


def business_frames(lab):
    frames = []
    for provider in KNOWN_PROVIDERS:
        folder = lab.peers.root / provider
        for ledger in sorted(folder.glob("*/ledger.jsonl")):
            for event in lab.peers.events(provider, connection=int(ledger.parent.name)):
                if event["event"] == "recv" and event["message"].get("method") in BUSINESS_METHODS:
                    frames.append((provider, int(ledger.parent.name), event["message"]))
    return frames


def call_record(mcp, rpc_id):
    connection = mcp.call("info")["connection_id"]

    def find():
        page = mcp.call("info", section="calls", limit=16)
        while True:
            for record in page["records"]:
                actual_id = record["jsonrpc_id"]
                if (record["connection_id"] == connection
                        and type(actual_id) is type(rpc_id) and actual_id == rpc_id):
                    return record
            cursor = page["next_cursor"]
            if cursor is None:
                return None
            page = mcp.call("info", section="calls", cursor=cursor, limit=16)

    return eventually(find, bool)


def action_ids(mcp, task):
    return {row["action_id"] for row in details(mcp, task, "actions")["actions"]}


def _admission_rows(db):
    existing = {name for name, in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    tables = {}
    for prefix in ("", "codex_"):
        for table in ("task", "operation", "action", "attachment", "connection", "interaction", "callee_thread"):
            name = prefix + table
            if name in existing:
                tables[name] = db.execute(f"SELECT * FROM {name} ORDER BY rowid").fetchall()
    return tables


def durable_admission(lab):
    """Take one independent SQLite snapshot of the on-disk keys and owners."""
    uri = (lab.root / "store/state.sqlite3").as_uri()
    with closing(sqlite3.connect(f"{uri}?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        tables = _admission_rows(db)
    locks = tuple(sorted((lock.name, lock.stat().st_ino) for lock in (lab.root / "locks").glob("task-*.lock")))
    return tables, locks


def _wal_commit_offsets(wal):
    if not wal:
        return
    magic, _, page_size = unpack_from(">III", wal)
    assert magic in {0x377F0682, 0x377F0683}
    frame_size = 24 + page_size
    for start in range(32, len(wal) - frame_size + 1, frame_size):
        if wal[start + 8:start + 16] != wal[16:24]:
            break  # Frames left behind by an older WAL generation.
        _, pages_after_commit = unpack_from(">II", wal, start)
        if pages_after_commit:
            yield start + frame_size


def is_sqlite_contention(error):
    return (error.sqlite_errorcode & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


@contextmanager
def admission_snapshots(lab):
    """Let SQLite read copies of the database at each committed boundary."""
    database = lab.root / "store/state.sqlite3"
    snapshot_dir = lab.directory / "admission-snapshots"
    # Keep this descriptor open until the reader closes. Closing any descriptor
    # for the database inode in this process could release SQLite's POSIX locks.
    with database.open("rb") as image, closing(sqlite3.connect(database, timeout=0.25)) as baseline, baseline:
        try:
            busy, frames, checkpointed = baseline.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        except sqlite3.OperationalError as error:
            if not is_sqlite_contention(error):
                raise
            pytest.skip(f"SQLite 提交快照前置条件未满足：{error}")
        if busy:
            pytest.skip(f"SQLite 提交快照前置条件未满足：WAL 无法截断（已检查点 {checkpointed}/{frames} 帧）")
        snapshot_dir.mkdir()
        baseline.execute("BEGIN")
        baseline.execute("SELECT name FROM sqlite_schema LIMIT 1").fetchone()
        initial = image.read()

        def snapshots():
            # A pinned reader retains the WAL and an independent writer lock
            # keeps the copy stable while other processes are idle or waiting.
            with closing(sqlite3.connect(database)) as gate, gate:
                gate.execute("BEGIN IMMEDIATE")
                wal = database.with_name(database.name + "-wal").read_bytes()
            for offset in _wal_commit_offsets(wal):
                path = snapshot_dir / f"commit-{offset}.sqlite3"
                path.write_bytes(initial)
                path.with_name(path.name + "-wal").write_bytes(wal[:offset])
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                    yield db

        yield snapshots


@contextmanager
def unchanged_admission(lab):
    with admission_snapshots(lab) as snapshots:
        initial = durable_admission(lab)
        yield
        with closing(snapshots()) as history:
            for db in history:
                assert _admission_rows(db) == initial[0], "a rejected call committed business state"
        assert durable_admission(lab) == initial


def assert_committed_admission(lab, receipt):
    prefix = "codex_" if receipt["provider"] == "codex" else ""
    [row] = db_read(lab, f"""
        SELECT t.provider, o.provider, o.kind, o.request_key, a.action_id, a.turn_id, a.phase,
               json_extract(c.output_json,'$.action_id'), json_extract(c.output_json,'$.admitted')
        FROM {prefix}task t JOIN {prefix}operation o USING(task_id)
        JOIN {prefix}action a USING(task_id,operation_id)
        JOIN call_audit c USING(task_id,operation_id)
        WHERE t.task_id=? AND o.operation_id=? AND a.kind='prompt' AND c.tool='dispatch'
        AND json_extract(c.output_json,'$.admitted')=1
    """, (receipt["task_id"], receipt["operation_id"]))
    provider, operation_provider, kind, key, action, turn, phase, audited_action, admitted = row
    assert provider == operation_provider == receipt["provider"]
    assert kind == "dispatch" and key == receipt["request_key"]
    assert action == audited_action and admitted == 1 and turn is None and phase == "intent"
    assert (lab.root / "locks" / f"task-{receipt['task_id']}.lock").is_file()


def wait_original(mcp, head, bucket="completed"):
    kwargs = {key: head[key] for key in ("task_id", "operation_id", "turn_id") if head.get(key) is not None}
    response = mcp.call("wait", tasks=[kwargs], seconds=0)
    [row] = response[bucket]
    assert all(row[key] == value for key, value in kwargs.items()), (row, kwargs)
    return row
