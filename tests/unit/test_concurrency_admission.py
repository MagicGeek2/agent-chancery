from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import sqlite3
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

from chancery.api.caller_sessions import scheduling_caller
from chancery.api.identity import CallerIdentity
from chancery.common import ToolError
from chancery.hosts import agy
from chancery.policy.config import parse_policy
from chancery.tasks.modeb_controller import ModeBController
from chancery.state.generation import open_state as State
from chancery.state.modeb_store import AdmissionKey, ModeBError, Ref, ReserveRequest, SchedulingCaller
from chancery.state.modeb_projection import capacity_limits, capacity_refusal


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
    name = name or str(uuid4())
    key = AdmissionKey(provider, "dispatch", name, sha256(name.encode()).hexdigest(), 2)
    request = ReserveRequest(key, "workspace", "project", "fixture", task_id=name, limits=capacity_limits(policy),
                             caller=caller)
    try:
        return root.admission_store.reserve(request).ref
    except ModeBError as exc:
        if exc.code != "capacity_reached":
            raise
        with root.read() as db:
            snapshot = SimpleNamespace(document=policy, revision=REVISION)
            raise capacity_refusal(root, db, snapshot, provider, caller, stored=exc.capacity) from exc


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
        owners = list(db.execute("SELECT caller_key,granularity FROM capacity GROUP BY caller_key"))
        assert {tuple(row) for row in owners} >= {("b", "session"), ("c", "host_process"), ("d", "connection")}
        assert db.execute("SELECT count(*) FROM capacity").fetchone()[0] == 11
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
    admitted, = [item for item in (first, second) if isinstance(item, Ref)]
    assert admitted.provider == "codex"
    rejected, = [item for item in (first, second) if isinstance(item, ToolError)]
    assert rejected.details["reason"] == "caller_already_active"
    with root.read() as db:
        for table in ("task", "operation", "capacity"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 2


def test_scheduling_identity_is_per_invocation_and_owner_lookup_is_cached(tmp_path, monkeypatch):
    for key in ("CHANCERY_PARENT_TASK_ID", "CHANCERY_DELEGATION_DEPTH", "CHANCERY_DELEGATION_GRANT"):
        monkeypatch.delenv(key, raising=False)

    class Audit:
        def __init__(self, name, connection, *, thread=None, process=None, hook=None, owner=None):
            self.name, self.thread, self.agy_owner = name, thread, owner
            self.log = SimpleNamespace(state=SimpleNamespace(generation=SimpleNamespace(state_root_id="root")), connection_id=connection)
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
    from functools import cache
    agy_caller = Audit("antigravity-client", "one", owner=cache(agy.native_owner))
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

    # One delegated worker may issue calls with and without threadId.
    monkeypatch.setenv("CHANCERY_CALLEE_SUBPROCESS", "1")
    monkeypatch.setenv("CHANCERY_DELEGATION_DEPTH", "1")
    monkeypatch.setenv("CHANCERY_PARENT_TASK_ID", "one-task")
    monkeypatch.setenv("CHANCERY_NESTED_DELEGATION", "allow")
    worker = scheduling_caller(Audit("codex-mcp-client", "one", thread=thread))
    assert codex.key in worker.fallback_keys and worker.key != codex.key
    assert worker.key == scheduling_caller(Audit("codex-mcp-client", "two")).key
    assert worker.key == scheduling_caller(Audit("codex-mcp-client", "three", thread=str(uuid4()))).key
    assert not scheduling_caller(Audit("unrecognized", "one")).burst_eligible
    monkeypatch.setenv("CHANCERY_PARENT_TASK_ID", "another-task")
    assert worker.key != scheduling_caller(Audit("codex-mcp-client", "one")).key

def test_disconnect_forgets_a_pause_even_when_the_store_is_busy():
    projection = Mock()
    projection.barrier.side_effect = sqlite3.OperationalError("database is locked")
    controller = SimpleNamespace(
        provider="codex", current=SimpleNamespace(operation_id="op"), _local_fault=None,
        _turns={"op": projection}, _terminal=set(), _paused_request="review",
        _stage_codex_observation=Mock(), service=Mock(),
    )
    ModeBController._fault(controller, "native_disconnected")
    projection.barrier.assert_called_once()
    assert projection.barrier.call_args.kwargs["command"] is not None
    assert controller._paused_request is None
    controller.service.changed.assert_called_once()
