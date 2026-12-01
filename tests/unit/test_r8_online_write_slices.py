"""Representative write-lock loads for the shared online audit and directory."""

from contextlib import closing, contextmanager
import json
import sqlite3
from time import monotonic_ns
from types import SimpleNamespace

import pytest

from chancery.agents import put_entry
from chancery.agents import cli as agents_cli
from chancery.agents import probe
from chancery.agents.routes import FAMILIES, Route
from chancery.api.audit import AUDIT_LIMITS, AuditCall, AuditLog
from chancery.common import dumps, fingerprint
from chancery.policy.store import publish_policy, read_file
from chancery import setup
from chancery.state import State


OLD = "2026-01-01T00:00:00+00:00"
NEW = "2026-01-02T00:00:00+00:00"
NEWER = "2026-01-03T00:00:00+00:00"
MAX_ROWS = 64
MAX_BYTES = 256 * 1024


@pytest.fixture
def write_meter(monkeypatch):
    @contextmanager
    def measure(label, *, between=None):
        times = []
        real_write = State.write

        @contextmanager
        def write(state, **options):
            with real_write(state, **options) as db:
                start = monotonic_ns()
                prior = db.total_changes
                yield db
                changes = db.total_changes - prior
            times.append(((monotonic_ns() - start) / 1e6, changes))
            if between is not None:
                between(state, len(times))

        with monkeypatch.context() as patch:
            patch.setattr(State, "write", write)
            yield times
        longest = max(held for held, _ in times)
        print(f"{label}: {len(times)} writes, longest {longest:.3f} ms, "
              f"most rows {max(rows for _, rows in times)}")
        assert longest <= 100

    return measure


def _make_call(log, rpc_id, lane, *, evidence=""):
    call = AuditCall(log, rpc_id, "status", {}, {}, {}, monotonic_ns(), 0)
    call.stack("fixture", [evidence])
    assert log.reserve(call, lane)
    call.written("flushed", 80, 80)
    return call


def _assert_audit_slice_bytes(row_counts):
    offset = 0
    for rows in row_counts:
        # The evidence string alone must already fit before counting JSON and metadata.
        assert sum(i % 3 * 33000 for i in range(offset, offset + rows)) <= MAX_BYTES
        offset += rows
    assert offset == 282


@pytest.mark.parametrize("published", (129, 2048))
def test_audit_ready_and_dirty_slice_282_calls(tmp_path, write_meter, monkeypatch, published):
    root = tmp_path / "state"
    with closing(State(root)) as state, closing(State(root)) as other:
        for start in range(0, published, MAX_ROWS):
            with state.write() as db:
                db.executemany("INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,"
                               "timing_json,output_json) VALUES (?,?,'older-connection','status','{}','{}')",
                               ((f"older-{i}", i + 1) for i in range(start, min(start + MAX_ROWS, published))))
        log = AuditLog(state)
        lanes = ("query", "page", "control", "wait", "rejected")
        calls = [_make_call(log, i, lanes[i // AUDIT_LIMITS["query"]], evidence="界" * (i % 3 * 11000))
                 for i in range(282)]

        clear = log._clear_dirty

        def late_timing(call, revision):
            if not call._published:
                call.add_time("late", 6_000_000)
            clear(call, revision)

        monkeypatch.setattr(log, "_clear_dirty", late_timing)
        with write_meter(f"audit ready 282 after {published}") as ready:
            while not log._queue.empty():
                log._publish_ready(log._queue.get_nowait())
        assert max(rows for _, rows in ready) <= 8
        _assert_audit_slice_bytes(rows for _, rows in ready)
        assert log.snapshot()["dirty"] == len(calls)

        separate_writes = []

        def compete(writer, count):
            if writer is state:
                with other.write(timeout=0) as db:
                    db.execute("UPDATE v025_settings SET last_probe_at=?", (str(count),))
                separate_writes.append(count)
                if len(separate_writes) == 1:
                    calls[0].add_time("revised", 7_000_000)

        with other.read() as old_snapshot:
            with write_meter(f"audit dirty 282 after {published}", between=compete) as dirty:
                log._save_dirty()
            assert old_snapshot.execute("SELECT count(*) FROM call_audit WHERE "
                                        "json_extract(timing_json,'$.late_ms')=6").fetchone()[0] == 0

        assert len(separate_writes) > (len(calls) + MAX_ROWS - 1) // MAX_ROWS
        _assert_audit_slice_bytes(dirty[index - 1][1] for index in separate_writes)
        assert log.snapshot()["dirty"] == 1
        log._save_dirty()
        assert log.snapshot()["dirty"] == 0
        assert all(lane["count"] == 0 for lane in log.snapshot()["capacity"].values())
        with other.read() as db:
            rows = db.execute("SELECT published_seq,rpc_id_json,timing_json FROM call_audit "
                              "WHERE connection_id=? ORDER BY published_seq", (log.connection_id,)).fetchall()
            assert len(rows) == len(calls)
            for i, (seq, rpc, timing_json) in enumerate(rows):
                assert (seq, json.loads(rpc), json.loads(timing_json)["late_ms"]) == (published + i + 1, i, 6)
                assert json.loads(timing_json).get("revised_ms") == (7 if i == 0 else None)


def test_audit_failed_ready_slice_retries_only_uncommitted_suffix(tmp_path, monkeypatch):
    with closing(State(tmp_path / "state")) as state:
        log = AuditLog(state)
        calls = [_make_call(log, i, "query", evidence="x" * (MAX_BYTES // 2)) for i in range(4)]
        write = log._write_publication
        seen = []

        def fail_once(db, prepared):
            rpc_id = prepared.call.rpc_id
            seen.append(rpc_id)
            result = write(db, prepared)
            if rpc_id == 1 and seen.count(rpc_id) == 1:
                raise sqlite3.OperationalError("fixture rollback after write")
            return result

        monkeypatch.setattr(log, "_write_publication", fail_once)
        log._publish_ready(log._queue.get_nowait())
        assert seen == [0, 1, 1, 2, 3]
        assert all(call._published for call in calls)
        assert log.snapshot()["retrying"] == log.snapshot()["dirty"] == 0
        with state.read() as db:
            assert [tuple(row) for row in db.execute("SELECT published_seq,rpc_id_json FROM call_audit "
                                                     "ORDER BY published_seq")] == [(i + 1, str(i)) for i in range(4)]


def test_audit_soft_cutover_and_oversized_atom(tmp_path, monkeypatch, write_meter):
    with closing(State(tmp_path / "state")) as state:
        log = AuditLog(state)
        clock = 0
        write = log._write_publication

        def take_time(db, prepared):
            nonlocal clock
            clock += 0.06
            return write(db, prepared)

        monkeypatch.setattr("chancery.state.write_batches.monotonic", lambda: clock)
        monkeypatch.setattr(log, "_write_publication", take_time)
        entries = [_make_call(log, "x" * (8 * 1024**2 - 80), "query")]
        entries.extend(_make_call(log, i, "query") for i in range(3))
        with write_meter("audit ready 8 MiB atom and soft cutoff") as stats:
            log._publish_ready(log._queue.get_nowait())
        assert [rows for _, rows in stats] == [1] * 4
        with state.read() as db:
            row = db.execute("SELECT rpc_id_json FROM call_audit WHERE published_seq=1").fetchone()
            assert json.loads(row[0]) == entries[0].rpc_id
        admitted = AuditCall(log, entries[0].rpc_id, "cancel", {}, {}, {}, monotonic_ns(), 0)
        with write_meter("audit admission 8 MiB atom"):
            with state.write() as db:
                admitted.admit(db)
        with state.read() as db:
            row = db.execute("SELECT published_seq,json_extract(output_json,'$.admitted') FROM call_audit "
                             "WHERE invocation_id=?", (admitted.invocation_id,)).fetchone()
            assert tuple(row) == (None, 1)


def _seed_inventory(state, entries):
    padding = "z" * 3950
    cards = dumps({"value": [{"name": "Fixture card", "card_id": "fixture-000", "db_is_current": True,
                             "category": padding}], "source": "cc_switch", "observed_at": OLD})
    routes = [Route("codex", f"/fixture/home-{i:04}", "", f"/fixture/bin/codex-{i:04}", "fixture")
              for i in range(entries)]
    paths = {fingerprint([route.home, "codex"]): route.path for route in routes}
    for start in range(0, len(routes), 64):
        with state.write() as db:
            for i, route in enumerate(routes[start:start + 64], start=start):
                put_entry(db, route, OLD, observed_program=True)
                db.execute("UPDATE v025_agent_entry SET cards_json=?,alias_json=? WHERE entry_id=?",
                           (cards, dumps({"value": f"Fixture alias {i:04}", "source": "user", "observed_at": OLD,
                                          "confirmed_at": OLD, "stale": False}), route.entry_id))
                db.execute("INSERT INTO v025_program_observation(entry_id,path,version,probe,source,observed_at,"
                           "version_attempt_at) VALUES (?,?,'1.2','ok','cli_probe',?,?)",
                           (route.entry_id, route.path, OLD, OLD))
    with state.write() as db:
        db.execute("UPDATE v025_settings SET cc_switch_consent='yes',consent_version=1,"
                   "inventory_created_at=?,last_probe_at=?,managed_paths_json=?", (OLD, OLD, dumps(paths)))
    return routes


@pytest.mark.parametrize("entries", (129, 2048))
def test_directory_consent_cleanup_and_probe_slices(tmp_path, write_meter, entries):
    with closing(State(tmp_path / "state")) as state:
        _seed_inventory(state, entries)
        with write_meter(f"consent revoke {entries}") as revoke:
            assert probe.consent_snapshot(state, "no") == (False, 2)
        assert max(rows for _, rows in revoke) <= MAX_ROWS < entries
        with state.read() as db:
            assert db.execute("SELECT count(cards_json) FROM v025_agent_entry").fetchone()[0] == 0
        assert probe.consent_snapshot(state, "yes") == (True, 3)

        observation = {"status": "ok", "cards": [
            {"app_type": "codex", "card_id": f"card-{i:04}", "name": f"Fixture card {i:04}",
             "category": "z" * 3950, "db_is_current": i == 0} for i in range(entries)
        ]}
        route = Route("codex", "/fixture/selected", "", "/fixture/codex", "fixture")
        routes, programs = {"codex": route}, {"codex": probe.Probe("1.2.3", "ok", None)}
        startup_routes = {family: Route(family, f"/fixture/{family}-home", "", f"/fixture/bin/{family}", "fixture")
                          for family in (*FAMILIES, "agy")}
        startup_programs = {family: probe.Probe("1.2.3", "ok", None) for family in startup_routes}
        with write_meter(f"startup probe {entries}"):
            with probe.service_probe_storage(state, startup_routes, startup_programs, NEW):
                pass
        with write_meter(f"directory probe and alias cleanup {entries}") as probes:
            assert probe.record_probes(state, routes, programs, NEW, source="cli_probe",
                                       cards=observation, consent_version=3) == {"status": "ok"}
        assert max(rows for _, rows in probes) <= MAX_ROWS
        for card in observation["cards"]:
            card["category"] = "y" * 3950
        with write_meter(f"card replacement {entries}"):
            assert probe.record_probes(state, routes, programs, NEWER, source="setup",
                                       cards=observation, consent_version=3) == {"status": "ok"}
        with state.read() as db:
            count, = db.execute("SELECT count(*) FROM v025_agent_entry WHERE json_extract(alias_json,'$.stale')=1").fetchone()
            cards, = db.execute("SELECT cards_json FROM v025_agent_entry WHERE entry_id=?", (route.entry_id,)).fetchone()
            assert count == len(json.loads(cards)["value"]) == entries
            assert json.loads(cards)["value"][-1]["category"] == "y" * 3950


def test_regrant_cannot_show_old_cards_after_interrupted_cleanup(tmp_path, monkeypatch):
    root = tmp_path / "state"
    clear = probe._clear_cards
    with closing(State(root)) as state:
        routes = _seed_inventory(state, 129)

        def interrupted(*_):
            raise sqlite3.OperationalError("fixture shutdown before card cleanup")

        with monkeypatch.context() as patch:
            patch.setattr(probe, "_clear_cards", interrupted)
            with pytest.raises(sqlite3.OperationalError, match="fixture shutdown"):
                probe.consent_snapshot(state, "no")
        with state.read() as db:
            assert probe._consent(db) == ("no", 2)
            assert db.execute("SELECT count(cards_json) FROM v025_agent_entry").fetchone()[0] == len(routes)

    with closing(State(root)) as state:
        def still_disabled(*args):
            with state.read() as db:
                assert probe._consent(db) == ("no", 2)
            return clear(*args)

        monkeypatch.setattr(probe, "_clear_cards", still_disabled)
        assert probe.consent_snapshot(state, "yes") == (True, 3)
        with state.read() as db:
            assert db.execute("SELECT count(cards_json) FROM v025_agent_entry").fetchone()[0] == 0


def test_alias_cleanup_does_not_rewrite_concurrent_user_edit(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with closing(State(root)) as state, closing(State(root)) as other:
        target = _seed_inventory(state, 1)[0]
        route = Route("codex", "/fixture/selected", "", "codex", "fixture")
        write = State.write
        writes = 0
        user_alias = dumps({"value": "Updated by user", "source": "user", "observed_at": NEW,
                            "confirmed_at": NEW, "stale": False})

        @contextmanager
        def wrapped(writer, **kwargs):
            nonlocal writes
            if writer is state:
                writes += 1
                if writes == 2:
                    with write(other) as db:
                        db.execute("UPDATE v025_agent_entry SET alias_json=? WHERE entry_id=?",
                                   (user_alias, target.entry_id))
            with write(writer, **kwargs) as db:
                yield db

        monkeypatch.setattr(State, "write", wrapped)
        probe.record_probes(state, {"codex": route}, {"codex": probe.Probe("1.2.3", "ok", None)}, NEW, source="cli_probe")
        assert writes == 2
        with other.read() as db:
            assert db.execute("SELECT alias_json FROM v025_agent_entry WHERE entry_id=?",
                              (target.entry_id,)).fetchone()[0] == user_alias


@pytest.mark.parametrize("entries", (129, 2048))
def test_note_validation_under_representative_directory(tmp_path, write_meter, entries):
    with closing(State(tmp_path / "state")) as state:
        routes = _seed_inventory(state, entries)
        with write_meter(f"note validation {entries}"):
            agents_cli._user_field(SimpleNamespace(agent_command="note", set="Coordinates review.",
                                                   state_dir=state.root, entry=routes[0].entry_id))
        with state.read() as db:
            note, = db.execute("SELECT note_json FROM v025_agent_entry WHERE entry_id=?", (routes[0].entry_id,)).fetchone()
            assert json.loads(note)["value"] == "Coordinates review."


def test_note_ignores_unrelated_database_revision_under_load(tmp_path, write_meter, monkeypatch):
    root = tmp_path / "state"
    with closing(State(root)) as state, closing(State(root)) as other:
        routes = _seed_inventory(state, 2048)
        original = agents_cli._check_note
        compare = agents_cli._same_note_sources
        attempts = []
        checks = []

        def check_note(*args):
            sources = original(*args)
            attempts.append(1)
            with other.write(timeout=0) as db:
                db.execute("UPDATE v025_settings SET last_probe_at=?", (NEW,))
            return sources

        def same_inputs(*args):
            checks.append(1)
            return compare(*args)

        monkeypatch.setattr(agents_cli, "_check_note", check_note)
        monkeypatch.setattr(agents_cli, "_same_note_sources", same_inputs)
        with write_meter("note revision recheck 2048"):
            agents_cli._set_note(state, routes[0].entry_id, "Coordinates reviews.")
        assert len(attempts) == len(checks) == 1


@pytest.mark.parametrize("source", ("alias", "consent"))
def test_note_rechecks_changed_privacy_identifiers(tmp_path, monkeypatch, source):
    root = tmp_path / "state"
    with closing(State(root)) as state, closing(State(root)) as other:
        route = _seed_inventory(state, 1)[0]
        if source == "consent":
            probe.consent_snapshot(state, "no")
        original = agents_cli._check_note
        attempts = []
        name = "New confidential display name"

        def check_note(*args):
            attempts.append(1)
            sources = original(*args)
            if len(attempts) == 1:
                with other.write() as db:
                    if source == "alias":
                        db.execute("UPDATE v025_agent_entry SET alias_json=? WHERE entry_id=?",
                                   (dumps({"value": name}), route.entry_id))
                    else:
                        db.execute("UPDATE v025_settings SET cc_switch_consent='yes',consent_version=3")
                        db.execute("UPDATE v025_agent_entry SET cards_json=? WHERE entry_id=?",
                                   (dumps({"value": [{"name": name}]}), route.entry_id))
            return sources

        monkeypatch.setattr(agents_cli, "_check_note", check_note)
        with pytest.raises(agents_cli.ProjectError, match="contains a private"):
            agents_cli._set_note(state, route.entry_id, f"Works with {name}.")
        assert len(attempts) == 2
        with state.read() as db:
            assert db.execute("SELECT note_json FROM v025_agent_entry").fetchone()[0] is None


def test_policy_publication_8_mib(tmp_path, write_meter):
    with closing(State(tmp_path / "state")) as state:
        data = b"schema = 1\n#" + b"z" * (8 * 1024**2 - 13) + b"\n"
        prior = read_file(state.root)
        prior = publish_policy(state, data.replace(b"z", b"y"), expected_revision=prior.revision, source="policy_edit")
        with write_meter("policy publication 8 MiB"):
            published = publish_policy(state, data, expected_revision=prior.revision, source="policy_edit")
        assert published.revision == read_file(state.root).revision


@pytest.mark.parametrize("entries", (129, 2048))
def test_setup_managed_path_under_representative_directory(tmp_path, monkeypatch, write_meter, entries):
    with closing(State(tmp_path / "state")) as state:
        routes = _seed_inventory(state, entries)
        if entries == 2048:
            large_paths = {fingerprint([route.home, "codex"]): f"{route.path}:/{'p' * 3980}" for route in routes}
            with state.write() as db:
                db.execute("UPDATE v025_settings SET managed_paths_json=?", (dumps(large_paths),))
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
        monkeypatch.setattr(setup, "_project_registration", lambda *_: ({}, {}))
        monkeypatch.setattr(setup, "refresh_inventory", lambda *_, **__: ({}, None))
        monkeypatch.setattr(setup, "install_entry", lambda *_, **__: (None, True))
        monkeypatch.setattr(setup, "plan_hooks", lambda *_, **__: ([], [], {}))
        monkeypatch.setattr(setup, "install_skill", lambda *_: ("installed", []))
        monkeypatch.setattr(setup, "self_check", lambda *_, **__: (
            {"providers": {"codex": {"app_server": {"mode": "fixture"}}}, "candidates": []}, {"entries": []}, {},
        ))
        args = SimpleNamespace(client="codex", cc_switch="ask", dry_run=False, replace=False, skip_user_hook_scan=False)
        root = SimpleNamespace(root=state.root, state_root_id=state.state_root_id)
        report = {"permissions": {"kimi_permission_mode": None, "dsh_permission_policy": None},
                  "files_changed": [], "checks": setup._steps()}
        with write_meter(f"setup managed path {entries}"):
            setup._configure(args, root, project, report, stable=None)
        with state.read() as db:
            paths, = db.execute("SELECT managed_paths_json FROM v025_settings").fetchone()
            saved = json.loads(paths)
            assert len(saved) == entries + 1
            assert path in saved.values()
