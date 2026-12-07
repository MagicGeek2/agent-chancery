from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import fcntl
import sqlite3
from threading import Barrier, Condition
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from chancery.api.caller_sessions import scheduling_caller
from chancery.api.identity import CallerIdentity
from chancery.common import ToolError, dumps, utc_now
from chancery.feedback._snapshot import Evidence
from chancery.hosts import agy
from chancery.policy.config import parse_policy
from chancery.state import State, task_claims
from chancery.state.v026 import AdmissionKey, AdmissionRecord, OperationRef
from chancery.state.v026_schema import ensure_operation_scheduling, has_operation_scheduling
from chancery.state.v026_scheduling import ExecutionCapacity, SchedulingCaller, publish_pause
from chancery.state.v026_store import admissions
from chancery.tasks.records import new_id, new_operation, prompt_action, task_row
from chancery.tasks.scheduling import InteractionPause


LIMITS = b"""schema=1
[delegation.concurrency]
max_open=20
[delegation.concurrency.providers.codex]
max_active=6
first_session_burst=3
[delegation.concurrency.providers.kimi]
max_active=1
[delegation.concurrency.providers.dsh]
max_active=1
"""
REVISION = "a" * 64


@pytest.fixture
def root(tmp_path):
    with closing(State(tmp_path / "state")) as state:
        yield state


def _caller(key, granularity="session", *, family="agy"):
    connection = key if granularity == "connection" else f"connection-{key}"
    return SchedulingCaller(family, key, granularity, burst_eligible=family != "unknown", connection_key=connection)


def _reserve(root, policy, provider, caller, name=None):
    task_id = new_id()
    at = utc_now()
    key = AdmissionKey(provider, "dispatch", name or task_id, "fixture", 2)
    prefix = "codex_" if provider == "codex" else ""
    codex_column, codex_value = (",legacy_seq", ",0") if prefix else ("", "")
    audit = Mock(invocation_id=new_id())
    with root.write() as db:
        db.execute(f"""
            INSERT INTO {prefix}task(task_id,provider,workspace,project_key,startup_json,created_at,owner_epoch,head_json
                                    {codex_column}) VALUES (?,?,'.','.','{{}}',?,1,'{{}}'{codex_value})
        """, (task_id, provider, at))
        saved = new_operation(db, task_row(db, task_id), (provider, key.kind, key.request_key, key.fingerprint),
                              "fixture prompt", audit)
        ref = OperationRef(provider, task_id, saved["operation_id"])
        admissions.reserve(db, key, AdmissionRecord(
            ref, prompt_action(db, ref.operation_id, provider)["action_id"], REVISION, "default",
            caller.family if caller else None, at, "fixture", {},
        ), limit=policy.max_active, policy=policy, root=root.root, caller=caller)
    return ref


def _reject(root, policy, provider, caller, scope, reason=None):
    with pytest.raises(ToolError) as error:
        _reserve(root, policy, provider, caller)
    assert error.value.code == "capacity_reached"
    details = error.value.details
    assert details["limit_scope"] == scope
    assert details["available"] == 0 and details["policy_revision"] == REVISION
    assert details.get("reason") == reason
    return details


def test_provider_pools_first_session_burst_and_layered_caps(root):
    policy = parse_policy(LIMITS)
    regular = _caller("a")
    for _ in range(6):
        _reserve(root, policy, "codex", regular)
    repeated = _reject(root, policy, "codex", regular, "provider_execution", "caller_already_active")
    assert (repeated["limit"], repeated["active"], repeated["pool"]["burst_available"]) == (6, 6, 3)
    unknown = _caller("unknown", "connection", family="unknown")
    _reject(root, policy, "codex", unknown, "provider_execution", "caller_identity_unverified")
    _reserve(root, policy, "kimi", unknown)
    _reserve(root, policy, "dsh", regular)
    for key, granularity in zip("bcd", ("session", "host_process", "connection"), strict=True):
        caller = _caller(key, granularity)
        _reserve(root, policy, "codex", caller, name=key)
        _reject(root, policy, "codex", caller, "provider_execution",
                "caller_already_active" if key != "d" else None)
    full = _reject(root, policy, "codex", _caller("e"), "provider_execution")
    assert full["limit"] == full["active"] == 9
    assert all(row["provider"] == "codex" for row in full["occupants"])
    with root.read() as db:
        owners = list(db.execute("SELECT caller_key,caller_granularity FROM v026_operation_scheduling GROUP BY caller_key"))
        assert {tuple(row) for row in owners} >= {("b", "session"), ("c", "host_process"), ("d", "connection")}
        assert len(admissions.capacity(db, limit=None).owners) == 11
    global_full = parse_policy(LIMITS.replace(b"[delegation.concurrency]", b"[delegation]\nmax_active=11\n"
                                             b"[delegation.concurrency]"))
    assert _reject(root, global_full, "agy", regular, "global_execution")["active"] == 11
    open_full = parse_policy(LIMITS.replace(b"max_open=20", b"max_open=11"))
    blocked = _reject(root, open_full, "codex", regular, "open")
    assert blocked["blocked_by"] == ["open", "provider_execution"]
    assert blocked["limit"] == 11 and len(blocked["occupants"]) == 11


def test_sqlite_final_admission_serializes_same_caller(root):
    policy = parse_policy(LIMITS.replace(b"max_active=6", b"max_active=1"))
    _reserve(root, policy, "codex", _caller("regular"))
    barrier = Barrier(2)

    def competing():
        # Use another State/SQLite writer to model independent MCP services.
        with closing(State(root.root)) as writer:
            barrier.wait(timeout=5)
            try:
                return _reserve(writer, policy, "codex", _caller("contender", "connection"))
            except ToolError as exc:
                return exc

    with ThreadPoolExecutor(max_workers=2) as executor:
        contenders = [executor.submit(competing) for _ in range(2)]
        first, second = (item.result() for item in contenders)
    admitted, = [item for item in (first, second) if isinstance(item, OperationRef)]
    assert admitted.provider == "codex"
    rejected, = [item for item in (first, second) if isinstance(item, ToolError)]
    assert rejected.details["reason"] == "caller_already_active"
    with root.read() as db:
        for table in ("codex_task", "codex_operation", "codex_action", "v026_capacity", "v026_operation_scheduling"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 2


def test_verified_pause_counts_as_open_and_missing_claim_counts_as_execution(root, monkeypatch):
    policy = parse_policy(LIMITS)
    caller = _caller("a")
    ref = _reserve(root, policy, "kimi", caller)
    guard = root.create_task_lock(ref.task_id)
    guard.attach_claim(task_claims.reserve(root.root, ref.task_id, guard.identity, owner_id="writer"))
    claim_id = guard.claim_id
    key = (ref.provider, ref.task_id, ref.operation_id)
    with root.write() as db:
        db.execute("UPDATE task SET owner_id='writer' WHERE task_id=?", (ref.task_id,))
        db.execute("""
            UPDATE v026_operation_scheduling SET pause_turn_id='turn',pause_request_id='request',pause_generation=1,
              pause_owner_id='writer',pause_lock_identity=?,pause_claim_id=?,pause_kind='question',paused_at=?
            WHERE (provider,task_id,operation_id)=(?,?,?)
        """, (dumps(guard.identity), claim_id, utc_now(), *key))
    held = Mock(wraps=task_claims.held)
    monkeypatch.setattr(task_claims, "held", held)
    _reserve(root, policy, "dsh", caller)
    held.assert_not_called()
    with root.read() as db:
        view = ExecutionCapacity(db, root.root, policy, caller).view(("kimi", "dsh"))
        snapshot = Evidence(db)
        tasks = {(row["provider"], row["task_id"]): row for row in snapshot.tasks(None)}
        captured = snapshot.operations(tasks)[key]["capacity"]
    assert (view["active"], view["waiting"], view["open"]) == (1, 1, 2)
    assert view["providers"]["kimi"]["caller_active"] == 0
    held.assert_called_once_with(root.root, ref.task_id, guard.identity)
    assert captured["caller_granularity"] == "session" and captured["pause_kind"] == "question"
    assert not ({"caller_key", "caller_connection_key", "pause_claim_id", "pause_lock_identity",
                 "pause_owner_id", "pause_request_id"} & captured.keys())

    with root.write() as db:
        db.execute("UPDATE v026_operation_scheduling SET pause_owner_id='older-owner' WHERE operation_id=?", key[2:])
    _reject(root, policy, "kimi", caller, "provider_execution")
    with root.write() as db:
        db.execute("UPDATE v026_operation_scheduling SET pause_owner_id='writer' WHERE operation_id=?", key[2:])
    guard.close()
    _reject(root, policy, "kimi", caller, "provider_execution")
    with closing(root.try_task_lock(ref.task_id, guard.identity)) as new_guard:
        new_guard.attach_claim(task_claims.reserve(root.root, ref.task_id, guard.identity, owner_id="writer"))
        assert new_guard.claim_id != claim_id
        _reject(root, policy, "kimi", caller, "provider_execution")
    with (root.root / "locks" / f"task-{ref.task_id}.claim").open("rb") as reader:
        fcntl.flock(reader, fcntl.LOCK_SH | fcntl.LOCK_NB)
        assert task_claims.held(root.root, ref.task_id, guard.identity) is None
    with root.write() as db:
        db.execute("UPDATE v026_capacity SET state='held_unknown' WHERE operation_id=?", key[2:])
        row = db.execute("SELECT * FROM v026_operation_scheduling WHERE operation_id=?", key[2:]).fetchone()
    assert all(row[field] is None for field in row.keys() if field.startswith("pause"))
    assert row["resume_reason"] == "send_unknown"
    refusal = _reject(root, policy, "kimi", caller, "provider_execution")
    assert refusal["uncertain"] == 1 and refusal["pool"]["waiting"] == 0


def test_schema_four_legacy_rows_still_hold_and_configuration_is_optional(root):
    legacy = parse_policy(b"schema=1\n[delegation]\nmax_active=1")
    caller = _caller("legacy")
    with root.read() as db:
        schema = db.execute("SELECT sql FROM sqlite_schema WHERE name='v026_capacity'").fetchone()[0]
    _reserve(root, legacy, "codex", caller)
    with root.read() as db:
        assert not has_operation_scheduling(db)
        assert not publish_pause(db, {}, {}, {}, "question", {}, "missing-schema")
    with pytest.raises(ToolError) as error:
        _reserve(root, legacy, "dsh", caller)
    assert "limit_scope" not in error.value.details
    policy = parse_policy(LIMITS.replace(b"max_active=6", b"max_active=1"))
    _reject(root, policy, "codex", caller, "provider_execution", "caller_identity_unverified")
    _reserve(root, policy, "dsh", caller)
    with root.read() as db:
        assert has_operation_scheduling(db)
        assert db.execute("PRAGMA user_version").fetchone()[0] == 4
        assert db.execute("SELECT sql FROM sqlite_schema WHERE name='v026_capacity'").fetchone()[0] == schema


def test_scheduling_upgrades_an_existing_extension(root):
    legacy = parse_policy(b"schema=1")
    policy = parse_policy(LIMITS.replace(b"max_active=6", b"max_active=1"))
    old = _reserve(root, legacy, "codex", _caller("original"))
    with root.write() as db:
        db.execute("""
            CREATE TABLE v026_operation_scheduling (
                provider TEXT,task_id TEXT,operation_id TEXT,caller_key TEXT,caller_granularity TEXT,
                pause_turn_id TEXT,pause_request_id TEXT,pause_generation INTEGER,pause_owner_id TEXT,
                pause_lock_identity TEXT,pause_kind TEXT,paused_at TEXT,resume_reason TEXT,
                PRIMARY KEY(provider,task_id,operation_id)
            )
        """)
        db.execute("""
            INSERT INTO v026_operation_scheduling VALUES
            (?,?,?,'original','session','turn','request',1,'writer','{}','question','now',NULL)
        """, (old.provider, old.task_id, old.operation_id))
    _reject(root, policy, "codex", _caller("connection-original", "connection"), "provider_execution",
            "caller_identity_unverified")
    with root.write() as db:
        ensure_operation_scheduling(db)
        ensure_operation_scheduling(db)
        row = db.execute("SELECT * FROM v026_operation_scheduling").fetchone()
        assert row["caller_key"] == "original" and row["caller_connection_key"] is None
        assert row["pause_claim_id"] is None and row["pause_turn_id"] is None
        assert row["resume_reason"] == "claim_unverified"
    new = _reserve(root, policy, "codex", _caller("next"))
    with root.read() as db:
        [connection] = db.execute("SELECT caller_connection_key FROM v026_operation_scheduling WHERE operation_id=?",
                                  (new.operation_id,)).fetchone()
        assert connection == "connection-next"


def test_disconnect_forgets_a_pause_even_when_the_store_is_busy():
    busy = sqlite3.OperationalError("database is locked")
    store = SimpleNamespace(write=Mock(side_effect=busy))
    pause = InteractionPause(SimpleNamespace(state=store, condition=Condition(), stopping=True))
    pause.candidate, pause.published = 0, True
    pause.disconnect()
    store.write.assert_called_once()
    assert pause.candidate is None and pause.published is False


def test_scheduling_identity_is_per_invocation_and_owner_lookup_is_cached(tmp_path, monkeypatch):
    class Audit:
        def __init__(self, name, connection, *, thread=None, process=None, hook=None, owner=None):
            self.name, self.thread, self.agy_owner = name, thread, owner
            self.log = SimpleNamespace(state=SimpleNamespace(state_root_id="root"), connection_id=connection)
            self.caller = CallerIdentity.resolve(None, {"name": name})
            self.claude_process_session_id, self.claude_hook_session_id = process, hook

        def host_client(self):
            return self.name

        def host_meta(self, name):
            assert name == "threadId"
            return self.thread

    native = {"pid": 123, "birth": "1:2", "scope": "fixture"}
    owner = Mock(return_value=native)
    monkeypatch.setattr(agy, "native_owner", owner)
    agy_conn = agy.Connection(tmp_path, "one")
    agy_caller = Audit("antigravity-client", "one", owner=agy_conn.owner)
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", "valid.session")
    first = scheduling_caller(agy_caller)
    assert first.granularity == "session" and "valid.session" not in first.key
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", "invalid session")
    second = scheduling_caller(agy_caller)
    assert second.granularity == "host_process" and second.key in first.fallback_keys
    assert second == scheduling_caller(agy_caller)
    owner.assert_called_once_with()
    assert second.key == scheduling_caller(Audit("antigravity-client", "two", owner=lambda: native)).key
    respawned = {**native, "birth": "1:3"}
    assert second.key != scheduling_caller(Audit("antigravity-client", "two", owner=lambda: respawned)).key
    thread = str(uuid4())
    codex = scheduling_caller(Audit("codex-mcp-client", "one", thread=thread))
    assert codex.granularity == "session"
    assert codex.key == scheduling_caller(Audit("codex-mcp-client", "two", thread=thread)).key
    assert codex.key != scheduling_caller(Audit("codex-mcp-client", "one", thread=str(uuid4()))).key
    assert scheduling_caller(Audit("codex-mcp-client", "one", thread="invalid")).granularity == "connection"
    claude = scheduling_caller(Audit("claude-code", "one", process=thread, hook=thread))
    assert claude.granularity == "session" and claude.key != codex.key
    assert scheduling_caller(Audit("claude-code", "one", process=thread)).granularity == "connection"
    unknown = scheduling_caller(Audit("unrecognized", "one"))
    assert not unknown.burst_eligible and unknown.granularity == "connection"
