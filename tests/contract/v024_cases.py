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
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE turn SET binding=json_remove(binding,'$.writer_process_identity') "
                   "WHERE turn_id=?", (original["turn_id"],))


@contextmanager
def paused_startup_recovery(lab, *, after_scan=False, drain_task=None):
    """Control when the real Mode B startup scan runs relative to test requests."""
    from tests.unit.codex_service_cases import child_probe

    if drain_task is not None:
        assert after_scan
    reached = lab.directory / "startup-recovery-paused"
    release = lab.directory / "startup-recovery-release"
    finished = lab.directory / "startup-recovery-finished"
    env = child_probe(lab, f"""
        from pathlib import Path
        from threading import Thread
        from time import monotonic, sleep
        from chancery.tasks.modeb import ModeBTaskService

        scan = ModeBTaskService.start_recovery
        recover = ModeBTaskService._recover_orphan

        def gate():
            Path({str(reached)!r}).touch()
            until = Path({str(release)!r})
            deadline = monotonic() + 12
            while not until.exists() and monotonic() < deadline:
                sleep(.01)
            assert until.exists()

        if {after_scan and drain_task is None!r}:
            def paused_orphan(self, ref, lease):
                gate()
                return recover(self, ref, lease)
            ModeBTaskService._recover_orphan = paused_orphan

        def pause(self):
            if {drain_task is not None!r}:
                scan(self)
                Path({str(finished)!r}).touch()
                Path({str(reached)!r}).touch()
                return

            def deferred_scan():
                if not {after_scan!r}:
                    gate()
                scan(self)
                Path({str(finished)!r}).touch()
                Path({str(reached)!r}).touch()

            Thread(target=deferred_scan, name="fixture-startup-recovery", daemon=True).start()
        ModeBTaskService.start_recovery = pause
    """, name="startup-recovery-order")
    try:
        yield env, lambda: eventually(reached.exists, bool)
    finally:
        release.touch()
    if drain_task is not None:
        eventually(finished.exists, bool)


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
    return {row["action_id"] for row in details(mcp, task, "actions")}


def _admission_rows(db):
    columns = {
        "task": "id,task_id,provider,workspace,project_key,created_us,owner_id,owner_epoch,session_scope,startup",
        "operation": "id,operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,accepted_us,"
                     "prompt,context,is_current,active,selection,receipt,business",
        "action": "*",
        "turn": "op,turn_id,connection_id,owner_epoch,native_scope,native_turn,prompt_seq,terminal_kind,terminal_us",
        "capacity": "*",
    }
    return {name: db.execute(f"SELECT {columns[name]} FROM {name} ORDER BY {key}").fetchall()
            for name, key in (("task", "id"), ("operation", "id"), ("action", "id"),
                              ("turn", "op"), ("capacity", "op"))}


def durable_admission(lab):
    """Take one independent SQLite snapshot of the on-disk keys and owners."""
    uri = (lab.root / "store/state.sqlite3").as_uri()
    with closing(sqlite3.connect(f"{uri}?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        tables = _admission_rows(db)
    lock_dir = lab.root / "locks"
    leases = (*lock_dir.glob("*.task.*.lease"), *lock_dir.glob("*.claim.*.lease"))
    locks = tuple(sorted((lock.name, lock.stat().st_ino) for lock in leases if lock.exists()))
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
    [row] = db_read(lab, """
        SELECT t.provider,o.provider,o.kind,o.request_key,c.class,c.input_sha
        FROM task t JOIN operation o ON o.task=t.id
        JOIN call_audit c ON c.op=o.id AND c.tool='dispatch'
        WHERE t.task_id=? AND o.operation_id=? AND c.class='mutation'
        ORDER BY json_extract(c.timing_json,'$.received_ns') LIMIT 1
    """, (receipt["task_id"], receipt["operation_id"]))
    provider, operation_provider, kind, key, classification, input_digest = row
    assert provider == operation_provider == receipt["provider"]
    assert kind == "dispatch" and key == receipt["request_key"]
    assert classification == "mutation" and len(input_digest) == 32


def wait_original(mcp, head, bucket="completed"):
    kwargs = {key: head[key] for key in ("task_id", "operation_id", "turn_id") if head.get(key) is not None}
    response = mcp.call("wait", tasks=[kwargs], seconds=0)
    [row] = response[bucket]
    assert all(row[key] == value for key, value in kwargs.items()), (row, kwargs)
    return row
