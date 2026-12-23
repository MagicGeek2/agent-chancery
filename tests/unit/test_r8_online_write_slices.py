"""Measure Mode B audit, directory, and policy writes with representative histories."""

from contextlib import contextmanager
from datetime import datetime
import sqlite3
from time import monotonic_ns
from types import SimpleNamespace

import pytest

from chancery import setup
from chancery.agents import _modeb_user_field, _set_modeb_user_field
from chancery.agents import cli as agents_cli
from chancery.agents import probe, provider_bindings
from chancery.agents.routes import FAMILIES, Route
from chancery.api.audit import AUDIT_LIMITS
from chancery.api.modeb_info import entry_key, program_key
from chancery.common import utc_microseconds
from chancery.policy.store import publish_policy, read_file
from chancery.state.classify import classify_root
from chancery.state.generation import open_state
from chancery.state.modeb_audit import AuditCall, ModeBAuditLog, needs_persistence
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import AUDIT_RPC_LIMIT, ModeBError, ModeBState, ModeBTransaction


OLD = "2026-01-01T00:00:00+00:00"
NEW = "2026-01-02T00:00:00+00:00"
NEWER = "2026-01-03T00:00:00+00:00"
ROW_LIMIT = 64


@pytest.fixture
def write_meter(monkeypatch):
    @contextmanager
    def measure(label, *, between=None):
        times = []
        real_write = ModeBState.write

        @contextmanager
        def write(state, **options):
            with real_write(state, **options) as tx:
                start = monotonic_ns()
                prior = tx._db.total_changes
                yield tx
                changes = tx._db.total_changes - prior
            times.append(((monotonic_ns() - start) / 1e6, changes))
            if between is not None:
                between(state, len(times))

        with monkeypatch.context() as patch:
            patch.setattr(ModeBState, "write", write)
            yield times
        assert times
        longest = max(held for held, _ in times)
        print(f"{label}: {len(times)} writes, longest {longest:.3f} ms, "
              f"most rows {max(rows for _, rows in times)}")
        assert longest <= 100

    return measure


def _make_call(log, rpc_id, lane, *, host_proof=False):
    call = AuditCall(log, rpc_id, "status", {}, {}, {}, monotonic_ns(), 0)
    call.add_time("poll", 1_100_000_000)
    assert log.reserve(call, lane)
    if host_proof:
        assert needs_persistence(call, effects=("host_proof",))
    call.written("flushed", 80, 80)
    return call


@pytest.mark.parametrize("published", (129, 2048))
def test_audit_ready_and_late_diagnostics_under_large_history(tmp_path, write_meter, published):
    root = tmp_path / "state"
    with open_state(root) as state, open_state(root) as other:
        for start in range(0, published, ROW_LIMIT):
            with state.write() as tx:
                tx._db.executemany("""
                    INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,class,
                                           identity_json,timing_json,output_json,read_candidate)
                    VALUES(?,?,'older-connection','status','host_proof','{}','{}','{}',1)
                """, ((f"older-{i}", i + 1) for i in range(start, min(start + ROW_LIMIT, published))))
        log = ModeBAuditLog(state)
        lanes = ("query", "page", "control", "wait", "rejected")
        calls = [_make_call(log, i, lanes[i // AUDIT_LIMITS["query"]]) for i in range(282)]
        separate = []

        def compete(writer, index):
            if writer is state and index % 13 == 1:
                with other.write(timeout=0) as tx:
                    tx.put_meta("collector", "config", {"v": 1, "enabled": True, "interval_us": index})
                separate.append(index)

        with other.read() as old:
            assert old.execute("SELECT count(*) FROM call_audit").fetchone()[0] == published
            with write_meter(f"publish 282 calls after {published}", between=compete):
                while not log._queue.empty():
                    log._publish_ready(log._queue.get_nowait())
            assert old.execute("SELECT count(*) FROM call_audit").fetchone()[0] == published

        assert len(separate) > len(calls) // ROW_LIMIT
        with other.read() as db:
            rows = db.execute("""
                SELECT published_seq,rpc FROM call_audit WHERE connection_id=? ORDER BY published_seq
            """, (log.connection_id,)).fetchall()
            assert [tuple(row) for row in rows] == [(published + i + 1, str(i)) for i in range(len(calls))]
        calls[0].record_error("late", "fixture_failure", None)
        while not log._queue.empty():
            log._publish_ready(log._queue.get_nowait())
        with other.read() as db:
            proof = db.execute("SELECT class FROM call_audit WHERE invocation_id=?", (calls[0].invocation_id,)).fetchone()
            assert proof["class"] == "host_proof"
            assert db.execute("SELECT count(*) FROM call_audit WHERE class='failure'").fetchone()[0] == 1
        assert all(item["count"] == 0 for item in log.snapshot()["capacity"].values())


def test_audit_retries_a_busy_publication_without_replaying_committed_calls(tmp_path, monkeypatch):
    with open_state(tmp_path / "state") as state:
        log = ModeBAuditLog(state)
        calls = [_make_call(log, i, "query") for i in range(4)]
        write = log._write_publication
        seen = []

        def fail_once(tx, call, publication):
            seen.append(call.rpc_id)
            result = write(tx, call, publication)
            if call.rpc_id == 1 and seen.count(1) == 1:
                raise ModeBError("busy", "fixture writer dispute")
            return result

        monkeypatch.setattr(log, "_write_publication", fail_once)
        while not log._queue.empty():
            log._publish_ready(log._queue.get_nowait())
        assert log.snapshot()["retrying"] == 1
        with state.read() as db:
            assert [row["rpc"] for row in db.execute("SELECT rpc FROM call_audit ORDER BY published_seq")] == ["0", "2", "3"]
        assert log._publish_or_defer(log._deferred.popleft())
        assert seen == [0, 1, 2, 3, 1]
        with state.read() as db:
            assert sorted(row["rpc"] for row in db.execute("SELECT rpc FROM call_audit")) == ["0", "1", "2", "3"]
        assert all(call._published for call in calls)


def _seed_inventory(state, entries):
    cards = {"value": [{"name": "Fixture card", "card_id": "fixture-000", "db_is_current": True,
                        "category": "z" * 3950}], "source": "cc_switch", "observed_at": OLD}
    routes = [Route("codex", f"/fixture/home-{i:04}", "", f"/fixture/bin/codex-{i:04}", "fixture")
              for i in range(entries)]
    at = utc_microseconds(datetime.fromisoformat(OLD))
    for start in range(0, len(routes), ROW_LIMIT):
        with state.write() as tx:
            for i, route in enumerate(routes[start:start + ROW_LIMIT], start=start):
                settings = {"family": "codex", "home": route.home, "profile": "", "role": "callee", "cc_switch": cards}
                _set_modeb_user_field(settings, "alias", f"Fixture alias {i:04}", OLD)
                tx.put_meta("inventory", entry_key(route), {"v": 1, "provider": "codex", "entry_id": route.entry_id,
                                                           "observed_us": at, "settings": settings})
                tx.put_meta("inventory", program_key(route), {
                    "v": 1, "provider": "codex", "entry_id": route.entry_id, "status": "ok", "source": "cli_probe",
                    "observed_us": at, "settings": {"version": "1.2", "path": route.path},
                })
    with state.write() as tx:
        tx.put_meta("inventory", "config/settings", {"v": 1, "observed_us": at,
                    "settings": {"cc_switch_consent": "yes", "consent_at": OLD}})
    return routes


def _consent_rows(db):
    return db.execute("""
        SELECT count(*) FROM state_meta WHERE ns='inventory' AND k GLOB 'entry/*'
          AND json_type(value,'$.settings.cc_switch')='object'
    """).fetchone()[0]


@pytest.mark.parametrize("entries", (129, 2048))
def test_directory_consent_cleanup_and_probe_under_large_history(tmp_path, monkeypatch, write_meter, entries):
    with open_state(tmp_path / "state") as state:
        _seed_inventory(state, entries)
        with write_meter(f"consent revoke {entries}"):
            assert probe.consent_snapshot(state, "no")[0] is False
        with state.read() as db:
            assert _consent_rows(db) == 0
        monkeypatch.setattr(probe, "utc_now", lambda: NEW)
        allowed, consent = probe.consent_snapshot(state, "yes")
        assert allowed
        route = Route("codex", "/fixture/selected", "", "/fixture/codex", "fixture")
        routes, programs = {"codex": route}, {"codex": probe.Probe("1.2.3", "ok", None)}
        startup_routes = {family: Route(family, f"/fixture/{family}-home", "", f"/fixture/bin/{family}", "fixture")
                          for family in (*FAMILIES, "agy")}
        startup_programs = {family: probe.Probe("1.2.3", "ok", None) for family in startup_routes}
        with write_meter(f"startup probe after {entries}"):
            probe.record_probes(state, startup_routes, startup_programs, NEW, source="service_start")
        original = {"status": "ok", "cards": [{"app_type": "codex", "card_id": "card-fresh", "name": "Fixture fresh",
                                                   "category": "y" * 3950, "db_is_current": True}]}
        with write_meter(f"directory refresh after {entries}"):
            assert probe.record_probes(state, routes, programs, NEWER, source="cli_probe",
                                       cards=original, consent_version=consent)["status"] == "ok"
        with state.read() as db:
            entry = read_meta(db, "inventory", entry_key(route))
            card, = entry["settings"]["cc_switch"]["value"]
            assert len(card["card_fp"]) == 64 and card["card_short_id"] == card["card_fp"][:10]
            assert "card_id" not in card and "name" not in card
            assert "card-fresh" not in str(entry) and "Fixture fresh" not in str(entry)
            assert _consent_rows(db) == 1

        monkeypatch.setattr(provider_bindings, "cc_switch_stamps", lambda path: {"db": {"mtime_ns": 1}})
        monkeypatch.setattr(provider_bindings, "read_cards", lambda **kwargs: original)
        for label in ("Fixture fresh", "card-fresh"):
            args = SimpleNamespace(agent_command="note", set=f"Private {label}", entry=route.entry_id)
            with pytest.raises(agents_cli.ProjectError, match="private CC Switch card"):
                agents_cli._set_modeb_field(state, args)


def test_failed_consent_cleanup_rolls_back_and_regrant_cannot_restore_old_cards(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with open_state(root) as state:
        _seed_inventory(state, 129)
        original = ModeBTransaction.put_meta

        def interrupt(tx, ns, key, value):
            if key == "config/settings":
                raise sqlite3.OperationalError("fixture shutdown after card cleanup")
            return original(tx, ns, key, value)

        with monkeypatch.context() as patch:
            patch.setattr(ModeBTransaction, "put_meta", interrupt)
            with pytest.raises(sqlite3.OperationalError, match="fixture shutdown"):
                probe.consent_snapshot(state, "no")
        with state.read() as db:
            assert _consent_rows(db) == 129
        probe.consent_snapshot(state, "no")
    with open_state(root) as state:
        assert probe.consent_snapshot(state, "yes")[0]
        with state.read() as db:
            assert _consent_rows(db) == 0


@pytest.mark.parametrize("entries", (129, 2048))
def test_note_validation_under_representative_directory(tmp_path, monkeypatch, write_meter, entries):
    monkeypatch.setattr(provider_bindings, "cc_switch_stamps", lambda path: {"db": None})
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch",
                        lambda *a, **kw: provider_bindings.CCSwitchSnapshot(status="ok"))
    with open_state(tmp_path / "state") as state:
        route = _seed_inventory(state, entries)[0]
        args = SimpleNamespace(agent_command="note", set="Coordinates review.", state_dir=state.root, entry=route.entry_id)
        with write_meter(f"note validation {entries}"):
            agents_cli._user_field(args)
        with state.read() as db:
            assert _modeb_user_field(read_meta(db, "inventory", entry_key(route))["settings"], "note")["value"] == args.set


def test_note_ignores_unrelated_database_revision_under_load(tmp_path, monkeypatch):
    monkeypatch.setattr(provider_bindings, "cc_switch_stamps", lambda path: {"db": None})
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch",
                        lambda *a, **kw: provider_bindings.CCSwitchSnapshot(status="ok"))
    root = tmp_path / "state"
    with open_state(root) as state, open_state(root) as other:
        route = _seed_inventory(state, 2048)[0]
        checks = []
        original = agents_cli._check_modeb_note

        def check_note(value, inputs):
            original(value, inputs)
            checks.append(value)
            with other.write(timeout=0) as tx:
                tx.put_meta("collector", "config", {"v": 1, "enabled": True, "interval_us": 123})

        monkeypatch.setattr(agents_cli, "_check_modeb_note", check_note)
        args = SimpleNamespace(agent_command="note", set="Coordinates review.", entry=route.entry_id)
        agents_cli._set_modeb_field(state, args)
        assert checks == [args.set]
        with other.read() as db:
            settings = read_meta(db, "inventory", entry_key(route))["settings"]
            assert _modeb_user_field(settings, "note")["value"] == args.set


def test_alias_cleanup_does_not_rewrite_concurrent_user_edit(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with open_state(root) as state, open_state(root) as other:
        target = _seed_inventory(state, 1)[0]
        route = Route("codex", "/fixture/selected", "", "/fixture/bin/codex", "fixture")
        write = ModeBState.write
        key = entry_key(target)
        alias = "Updated by user"
        witnessed = []

        @contextmanager
        def interleave(writer, **kwargs):
            if writer is state:
                with write(other, timeout=0) as tx:
                    entry = read_meta(tx._db, "inventory", key)
                    _set_modeb_user_field(entry["settings"], "alias", alias, NEWER)
                    tx.put_meta("inventory", key, entry)
                    witnessed.append(_modeb_user_field(entry["settings"], "alias"))
            with write(writer, **kwargs) as tx:
                yield tx

        monkeypatch.setattr(ModeBState, "write", interleave)
        probe.record_probes(state, {"codex": route}, {"codex": probe.Probe("1.2.3", "ok", None)}, NEW,
                            source="cli_probe")
        with other.read() as db:
            [expected] = witnessed
            assert _modeb_user_field(read_meta(db, "inventory", key)["settings"], "alias") == expected


@pytest.mark.parametrize(("glyph", "count"), [("界", 1025), ("x", AUDIT_RPC_LIMIT - 80)], ids=["utf8", "8-mib"])
def test_audit_large_id_stays_out_of_adjacent_read_batches(tmp_path, write_meter, glyph, count, monkeypatch):
    with open_state(tmp_path / "state") as state:
        log = ModeBAuditLog(state)
        with state.write() as tx:
            default_cache = tx._db.execute("PRAGMA cache_size").fetchone()[0]
            auto = tx._db.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
            assert auto > 0
        checkpoint = state.checkpoint_large_audit
        checkpoints = []

        def observe_checkpoint():
            assert not state._writer_lock.locked()
            checkpoints.append(True)
            checkpoint()

        monkeypatch.setattr(state, "checkpoint_large_audit", observe_checkpoint)
        above_batch = glyph * count
        ids = ["first", "second", above_batch, "fourth", "fifth"]
        calls = [_make_call(log, ident, "query", host_proof=True) for ident in ids]
        with write_meter("large audit ID and adjacent reads") as transactions:
            while not log._queue.empty():
                log._publish_ready(log._queue.get_nowait())
        assert len(transactions) == 3
        with state.read() as db:
            assert [row[0] for row in db.execute("SELECT json_extract(rpc,'$') FROM call_audit ORDER BY published_seq")] == ids
        assert not any(item["count"] for item in log.snapshot()["capacity"].values())
        assert len({call.invocation_id for call in calls}) == len(ids)
        admitted = AuditCall(log, above_batch, "cancel", {}, {}, {}, monotonic_ns(), 0)
        with write_meter("large audit ID at admission"):
            with state.write() as tx:
                admitted.admit(tx)
        with state.read() as db:
            saved = db.execute("SELECT rpc,class,published_seq FROM call_audit WHERE invocation_id=?",
                               (admitted.invocation_id,)).fetchone()
            assert saved["class"] == "mutation" and saved["published_seq"] is None
            assert len(saved["rpc"].encode()) == len(above_batch.encode()) + 2
        assert log.reserve(admitted, "control")
        admitted.add_time("poll", 1_100_000_000)
        admitted.written("flushed", 80, 80)
        with write_meter("large audit ID after admission") as published:
            log._publish_ready(log._queue.get_nowait())
        assert len(published) == 1
        with state.read() as db:
            saved = db.execute("""
                SELECT published_seq, json_extract(timing_json,'$.poll_ms'), json_extract(output_json,'$.flushed')
                FROM call_audit WHERE invocation_id=?
            """, (admitted.invocation_id,)).fetchone()
            assert tuple(saved) == (len(ids) + 1, 1100, 1)
        with state.write() as tx:
            assert tx._db.execute("PRAGMA cache_size").fetchone()[0] == default_cache
            assert tx._db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == auto
            assert tx._db.execute("PRAGMA synchronous").fetchone()[0] == 2
            page_size = tx._db.execute("PRAGMA page_size").fetchone()[0]
            assert len(checkpoints) == (2 if len(above_batch.encode()) + 2 >= auto * page_size else 0)


@pytest.mark.parametrize("source", ("alias", "consent"))
def test_note_rechecks_changed_privacy_identifiers(tmp_path, monkeypatch, source):
    monkeypatch.setattr(provider_bindings, "cc_switch_stamps", lambda path: {"db": None})
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch",
                        lambda *a, **kw: provider_bindings.CCSwitchSnapshot(status="ok"))
    root = tmp_path / "state"
    with open_state(root) as state, open_state(root) as other:
        route = _seed_inventory(state, 1)[0]
        name = "New confidential display name"
        original = agents_cli._check_modeb_note
        attempted = False

        def check_note(value, inputs):
            nonlocal attempted
            original(value, inputs)
            if attempted:
                return
            attempted = True
            with other.write() as tx:
                entry = read_meta(tx._db, "inventory", entry_key(route))
                if source == "alias":
                    _set_modeb_user_field(entry["settings"], "alias", name, NEW)
                else:
                    entry["settings"]["cc_switch"]["value"][0]["name"] = name
                    entry["settings"]["cc_switch"]["value"][0]["card_id"] = "fixture-private"
                tx.put_meta("inventory", entry_key(route), entry)

        monkeypatch.setattr(agents_cli, "_check_modeb_note", check_note)
        args = SimpleNamespace(agent_command="note", set=f"Works with {name}.", state_dir=root, entry=route.entry_id)
        with pytest.raises(agents_cli.ProjectError, match="contains a private"):
            agents_cli._user_field(args)
        with state.read() as db:
            assert read_meta(db, "inventory", entry_key(route))["settings"].get("note") is None


def test_policy_publication_8_mib(tmp_path, write_meter):
    with open_state(tmp_path / "state") as state:
        data = b"schema = 1\n#" + b"z" * (8 * 1024**2 - 13) + b"\n"
        prior = read_file(state.root)
        prior = publish_policy(state, data.replace(b"z", b"y"), expected_revision=prior.revision, source="policy_edit")
        with write_meter("policy publication 8 MiB"):
            published = publish_policy(state, data, expected_revision=prior.revision, source="policy_edit")
        assert published.revision == read_file(state.root).revision


@pytest.mark.parametrize("entries", (129, 2048))
def test_setup_managed_path_under_representative_directory(tmp_path, monkeypatch, write_meter, entries):
    with open_state(tmp_path / "state") as state:
        _seed_inventory(state, entries)
        project = tmp_path / "project"
        project.mkdir()
        path = "/fixture/setup/bin"
        route = Route("codex", str(tmp_path / "home"), "", path + "/codex", "setup")
        file = SimpleNamespace(path=project / ".codex" / "config.toml", entry=None)
        monkeypatch.setattr(setup, "_prepare_routes", lambda *_: ({"codex": route, "claude": route}, {}, None, path))
        monkeypatch.setattr(setup, "user_hook_files", lambda *_: [])
        monkeypatch.setattr(setup, "_launch_command", lambda: "/fixture/chancery")
        monkeypatch.setattr(setup, "hook_definition", lambda *_: None)
        monkeypatch.setattr(setup, "project_file", lambda *_: file)
        monkeypatch.setattr(setup, "_project_registration", lambda *_, **__: ({}, {}))
        monkeypatch.setattr(setup, "refresh_inventory", lambda *_, **__: ({}, None))
        monkeypatch.setattr(setup, "install_entry", lambda *_, **__: (None, True))
        monkeypatch.setattr(setup, "plan_hooks", lambda *_, **__: ([], [], {}))
        monkeypatch.setattr(setup, "install_skill", lambda *_: ("installed", []))
        monkeypatch.setattr(setup, "self_check", lambda *_, **__: (
            {"providers": {"codex": {"app_server": {"mode": "fixture"}}}, "candidates": []}, {"entries": []}, {},
        ))
        args = SimpleNamespace(client="codex", cc_switch="ask", dry_run=False, replace=False, skip_user_hook_scan=False)
        root = classify_root(state.root)
        report = {"permissions": {"kimi_permission_mode": None, "dsh_permission_policy": None},
                  "files_changed": [], "checks": setup._steps()}
        with write_meter(f"setup managed path {entries}"):
            setup._configure(args, root, project, report, stable=None)
        with state.read() as db:
            assert db.execute("SELECT count(*) FROM state_meta WHERE ns='inventory' AND k GLOB 'entry/*'").fetchone()[0] == entries
            assert list(setup._managed_paths(db).values()) == [path]


@pytest.mark.parametrize("status", ["busy_or_locked", "unreadable", "error", "absent"])
def test_unverifiable_private_card_labels_hide_notes_and_defer_writes(tmp_path, monkeypatch, status):
    from chancery.agents import local_inventory, public_inventory, read_inventory, select_candidates
    from chancery.api import modeb_info

    monkeypatch.setattr(provider_bindings, "cc_switch_stamps", lambda path: {"db": None})
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch",
                        lambda *a, **kw: provider_bindings.CCSwitchSnapshot(status=status))
    with open_state(tmp_path / "state") as state:
        route = _seed_inventory(state, 1)[0]
        routes = {"codex": route}
        label = "Secret renamed card"
        with state.write() as tx:
            saved = read_meta(tx._db, "inventory", entry_key(route))
            saved["source"] = "cli_probe"
            saved["settings"].pop("cc_switch")
            _set_modeb_user_field(saved["settings"], "note", label, NEW)
            tx.put_meta("inventory", entry_key(route), saved)
        with state.read() as db:
            cli_inventory = read_inventory(None, db=db)
            assert label not in str(local_inventory(cli_inventory))
            for inventory in (modeb_info.inventory(db, routes, include_success=False), cli_inventory):
                entry, = inventory["entries"]
                assert entry["note"] is None
                routed = [("codex", entry, entry["programs"][0], None)]
                assert label not in str(select_candidates(inventory, routes, "unknown", routed=routed))
                assert label not in str(public_inventory(inventory, routes, "unknown", "root", routed=routed))
        args = SimpleNamespace(agent_command="note", set="New " + label, entry=route.entry_id)
        with pytest.raises(agents_cli.ProjectError, match="cc_switch_labels_unverifiable"):
            agents_cli._set_modeb_field(state, args)
        with state.read() as db:
            assert read_meta(db, "inventory", entry_key(route))["settings"]["note"] == label
