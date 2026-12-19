from contextlib import closing
from datetime import UTC, datetime
from hashlib import sha256
import os
import sqlite3
import sys
from types import ModuleType, SimpleNamespace

import pytest

from chancery.agents import codex_catalog
from chancery.agents.catalog import ModelCombination, NativeObservation, public_catalog
from chancery.agents.routes import Route, program_file_identity
from chancery.api import modeb_info
from chancery.api.audit import AuditCall
from chancery.api.identity import CallerIdentity
from chancery.api.info import Info
from chancery.api.source import SourceIdentity
from chancery.common import ToolError, utc_now
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.selection import RouteBinding
from chancery.policy.store import publish_policy
from chancery.state import StateError
from chancery.state import modeb_schema
from chancery.state.generation import open_state
from chancery.state.modeb_store import ModeBState
from chancery.usage.recent import modeb_recent_usage


RC2_DDL_SHA256 = "30ede7c5de5f40fc118d3e3bfb242dea261c6b728c0b7e397e620096ec102100"
RC2_SCHEMA_DIGEST = "d99bc50016f91acef081233c26ecde1e0c5a85f49af00ba0f8479ab81e417d98"


def test_frozen_v1_schema_matches_rc2():
    assert sha256(modeb_schema.V1_DDL.encode()).hexdigest() == RC2_DDL_SHA256
    assert modeb_schema.v1_schema_digest() == RC2_SCHEMA_DIGEST


@pytest.fixture
def old_root(tmp_path, monkeypatch):
    original = modeb_schema.ensure_additive_indexes

    def core_only(db):
        if not db.execute("PRAGMA database_list").fetchone()[2]:
            original(db)  # Still build the validator's reference objects.

    with monkeypatch.context() as setup:
        setup.setattr(modeb_schema, "ensure_additive_indexes", core_only)
        with ModeBState.initialize(tmp_path / "old-state") as state:
            assert state.generation.schema_digest == modeb_schema.schema_digest()
            return state.root


def _index_names(db):
    return {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='index'")}


def test_current_schema_reads_without_writes_and_installs_indexes_on_first_write(old_root):
    optional = {"usage_recent_time", "delegate_call_origin"}
    with ModeBState.open(old_root) as reader, ModeBState.open(old_root) as writer:
        with reader.read() as db:
            assert modeb_schema.validate_modeb_schema(db).schema_digest == modeb_schema.schema_digest()
            assert not optional.intersection(_index_names(db))
            with pytest.raises(RuntimeError, match="abort"):
                with writer.write():
                    raise RuntimeError("abort")
            with writer.read() as check:
                assert not optional.intersection(_index_names(check))
            with writer.write():
                pass
            assert not optional.intersection(_index_names(db))  # Already pinned snapshot.
        with reader.read() as db:
            assert optional <= _index_names(db)
            assert modeb_schema.validate_modeb_schema(db).schema_digest == modeb_schema.schema_digest()
            statements = []
            db.set_trace_callback(statements.append)
            assert modeb_recent_usage(db, now=datetime(2026, 12, 9, tzinfo=UTC)) == {}
            db.set_trace_callback(None)
            [query] = [sql for sql in statements if "native_us BETWEEN" in sql]
            queries = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + query)]
            assert any("USING INDEX usage_recent_time" in step and "native_us>?" in step for step in queries)
            assert not any(step.startswith("SCAN l") for step in queries)
            statements.clear()
            db.set_trace_callback(statements.append)
            success = modeb_info.read_delegate_effectiveness(
                db, Route("codex", "home", "", "codex", "test"), ("codex", "cli", "id"),
                connection_id="current", route_id="default", state_root_id=str(reader.generation.state_root_id),
            )
            db.set_trace_callback(None)
            assert success.complete and success.latest is None
            plan = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + statements[0])]
            assert any("SEARCH call_audit USING INDEX delegate_call_origin" in step for step in plan)
        with reader.write():
            pass


@pytest.mark.parametrize("index_sql", [
    "CREATE INDEX unexpected ON usage_ledger(native_us)",
    "CREATE INDEX usage_recent_time ON usage_ledger(native_us)",
])
def test_registered_index_validation_rejects_unknown_and_altered_indexes(old_root, index_sql):
    with ModeBState.open(old_root) as state, closing(sqlite3.connect(state.db_path)) as db:
        modeb_schema.ensure_additive_indexes(db)
        db.execute("DROP INDEX usage_recent_time")
        assert "delegate_call_origin" in _index_names(db)
        assert modeb_schema.validate_modeb_schema(db) == state.generation
        db.execute(index_sql)
        with pytest.raises(StateError, match="Unrecognized Mode B SQLite schema"):
            modeb_schema.validate_modeb_schema(db)
        with pytest.raises(StateError, match="Unrecognized Mode B SQLite schema"):
            with ModeBState.open(old_root):
                pass


def test_no_effectiveness_read_yields_unknown_for_a_selectable_menu(tmp_path):
    observation = NativeObservation(utc_now(), combinations=(ModelCombination("fixture", "high"),),
                                    program=(str(tmp_path / "codex"), "cli", "identity"))
    catalog = public_catalog("codex", observation, policy=parse_policy(INITIAL_POLICY), binding=RouteBinding())
    [combination] = catalog["combinations"]
    assert combination["selectable"] and combination["reason"] == "success_scope_unknown"
    assert combination["business_outcome"] == {"state": "unknown"}


def test_legacy_catalog_audit_retains_cleanup_failure_reason():
    call = AuditCall(None, 1, "info", {}, {}, {}, 0, 0)
    call.record_catalog_probe("error", "native_catalog_cleanup_failed")
    _, _, _, output = call._snapshot()
    assert output["catalog_probed"] is True and output["catalog_status"] == "error"
    assert output["catalog_reason"] == "native_catalog_cleanup_failed"


def test_codex_refresh_keeps_successful_menu_after_second_page_times_out(tmp_path, monkeypatch):
    binary = tmp_path / "codex"
    binary.touch(mode=0o700)
    route = Route("codex", str(tmp_path), "", str(binary), "test")
    clock, peers = [0.0], []

    class Server:
        def __init__(self, *_args, **_kwargs):
            peers.append(self)
            self.transport = SimpleNamespace(start=lambda: None, write_timeout=0)

        def write(self, frame):
            self.frame = frame

        def receive(self, remaining):
            clock[0] += .01
            method = self.frame["method"]
            if method == "initialize":
                result = {"userAgent": "fixture"}
            elif method == "account/rateLimits/read":
                result = {"rateLimits": {"primary": None, "secondary": None}}
            elif "cursor" in self.frame["params"]:
                clock[0] += remaining - .01
                return None
            else:
                self.list_budget = remaining
                result = {"data": [{"model": "fixture", "supportedReasoningEfforts": [{"reasoningEffort": "high"}]}]}
                if len(peers) == 2:
                    result["nextCursor"] = "page-2"
            return SimpleNamespace(eof=False, overflow=False, receive_seq=1,
                                   message={"id": self.frame["id"], "result": result})

        def finish_receive(self, _seq):
            pass

        def shutdown(self, *, timeout, disposable_probe):
            assert timeout > 0 and disposable_probe
            clock[0] += .02
            return {"resources_released": True}

    monkeypatch.setattr(codex_catalog, "AppServer", Server)
    monkeypatch.setattr(codex_catalog, "monotonic", lambda: clock[0])
    with open_state(tmp_path / "state") as state:
        policy = (state.root / "policy.toml").read_bytes()
        publish_policy(state, policy + b'\n[delegation]\nallow = [{provider="codex", model="fixture", effort="high"}]\n',
                       expected_revision=sha256(policy).hexdigest(), source="policy_edit")
        settings = {"agent_routes": {"codex": route}, "codex_catalog_workspace": str(tmp_path)}
        info = Info(None, settings, SimpleNamespace(state=state), SimpleNamespace(connection_id="test"), queues=dict)
        caller = CallerIdentity("claude", "handshake")
        read = {"section": "agents", "provider": "codex", "refresh": True}
        first = info.call(read, caller=caller)
        second = info.call(read, caller=caller)
        saved, fallback = (view["catalogs"]["codex"] for view in (first, second))
        assert peers[0].list_budget > 8 and set(saved["timing"]) >= {"spawn_ms", "handshake_ms", "list_ms", "cleanup_ms"}
        assert fallback["status"] == "observed" and fallback["stale"] is True
        assert fallback["observed_at"] == saved["observed_at"] and fallback["combinations"] == saved["combinations"]
        assert fallback["combinations"][0]["selectable"]
        error = fallback["last_refresh_error"]
        assert (error["reason"], error["stage"]) == ("native_catalog_timeout", "list")
        assert error["timing"]["list_ms"] > 8000 and error["timing"]["cleanup_ms"] == 20
        assert (second["route_facts"]["codex"]["default_reason"]
                == first["route_facts"]["codex"]["default_reason"] == "model_configuration_unknown")
        cached = info.call(read | {"refresh": False}, caller=caller)["catalogs"]["codex"]
        assert cached == fallback and len(peers) == 2
        recovered = info.call(read, caller=caller)["catalogs"]["codex"]
        assert "last_refresh_error" not in recovered and not recovered["stale"] and len(peers) == 3


@pytest.mark.parametrize(("payload", "reason", "state"), [
    ({"rateLimits": {"primary": None, "secondary": None}}, "no_windows", "no_windows"),
    ({"rateLimits": {"primary": {"usedPercent": 100}, "secondary": None}}, None, "exhausted"),
    (codex_catalog.CodexError("native_catalog_timeout", "timeout"), "rpc_timeout", None),
    (codex_catalog.CodexError("method_unsupported", "unsupported"), "method_unsupported", None),
])
def test_codex_quota_preserves_distinct_outcomes(tmp_path, monkeypatch, payload, reason, state):
    from chancery.agents.quota_service import QuotaService

    def request(*_args):
        if isinstance(payload, Exception):
            raise payload
        return payload

    monkeypatch.setattr(codex_catalog, "_request", request)
    binary = tmp_path / "codex"
    binary.touch(mode=0o700)
    quota = QuotaService({"codex": Route("codex", str(tmp_path), "", str(binary), "test")}, RouteBinding())
    monkeypatch.setattr(quota, "_probe", lambda *_: codex_catalog._quota_rpc(None, 0, float("inf")))
    assert quota.refresh("codex").reason == reason
    result = quota.read_snapshot("codex")
    assert result["last_attempt"]["reason"] == reason
    assert [group["state"] for group in result["groups"]] == ([] if state is None else [state])


def test_policy_cache_checks_file_identity_and_publication(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with open_state(root) as state:
        reader = modeb_info.PolicyReader()
        parsed = []
        original = modeb_info._parsed_file

        def parse(*args, **kwargs):
            parsed.append(1)
            return original(*args, **kwargs)

        monkeypatch.setattr(modeb_info, "_parsed_file", parse)
        with reader.read(state) as (first, _):
            pass
        with reader.read(state) as (second, _):
            assert first is second and len(parsed) == 1
        path = root / "policy.toml"
        previous = path.stat()
        original_bytes = path.read_bytes()
        path.write_bytes(original_bytes.replace(b"schema = 1", b"schema = 2"))
        os.utime(path, ns=(previous.st_atime_ns, previous.st_mtime_ns))
        with pytest.raises(ToolError, match="published revision"):
            with reader.read(state):
                pass
        path.write_bytes(original_bytes)
        published = publish_policy(state, original_bytes + b"\n# approved\n",
                                   expected_revision=first.revision, source="policy_edit")
        with reader.read(state) as (approved, _):
            assert approved == published and len(parsed) == 3


def test_source_cache_invalidates_on_import_and_recapture(monkeypatch):
    source = SourceIdentity()
    info = Info(source, {"agent_routes": {}}, SimpleNamespace(state=None), None, queues=dict)
    name = "chancery.fixture_source_cache"
    calls = []
    evidence = source.evidence

    def counted():
        calls.append(1)
        return evidence()

    monkeypatch.setattr(source, "evidence", counted)
    assert info._source_summary() is info._source_summary() and len(calls) == 1
    monkeypatch.setitem(sys.modules, name, ModuleType(name))
    assert name in info._source_summary()["untracked_loaded_modules"] and len(calls) == 2
    source.capture(name, "fixture.py", b"first", "loaded_source_bytes")
    first = info._source_summary()
    source.capture(name, "fixture.py", b"updated", "loaded_source_bytes")
    assert info._source_summary()["source_set_sha256"] != first["source_set_sha256"] and len(calls) == 4


def test_policy_cache_tracks_catalog_presence_and_revalidates_contents(tmp_path):
    with open_state(tmp_path / "state") as state:
        reader = modeb_info.PolicyReader()
        with reader.read(state) as (initial, _):
            assert initial.catalog_path is None
        path = state.root / "model-catalog.toml"
        path.touch(mode=0o600)
        path.write_text('schema = "agent-chancery-model-catalog/v1"')
        with reader.read(state) as (first, _):
            assert first.catalog_path == path
        with reader.read(state) as (second, _):
            assert first is second
        path.write_text("broken = [")
        with pytest.raises(ToolError) as error, reader.read(state):
            pytest.fail("invalid catalog was cached")
        assert error.value.details["reason"] == "model_catalog_invalid"
        path.unlink()
        with reader.read(state) as (removed, _):
            assert removed.catalog_path is None


@pytest.mark.parametrize("kind", ["directory", "malformed", "symlink"])
def test_policy_readers_report_invalid_catalog(tmp_path, kind):
    from chancery.policy.store import load_policy_snapshot

    with open_state(tmp_path / "state") as state:
        path = state.root / "model-catalog.toml"
        if kind == "directory":
            path.mkdir(mode=0o700)
        elif kind == "symlink":
            target = tmp_path / "valid.toml"
            target.write_text('schema = "agent-chancery-model-catalog/v1"')
            path.symlink_to(target)
        else:
            path.touch(mode=0o600)
            path.write_text('schema = "agent-chancery-model-catalog/v1"\n[models.m]\nquota_group = "Bad"')
        with state.read() as db, pytest.raises(ToolError) as direct:
            load_policy_snapshot(state.root, db)
        with pytest.raises(ToolError) as cached, modeb_info.PolicyReader().read(state):
            pytest.fail("invalid catalog was admitted")
        for error in (direct, cached):
            assert error.value.code == "policy_unavailable"
            assert error.value.details["reason"] == "model_catalog_invalid"
            assert str(state.root) not in str(error.value)
