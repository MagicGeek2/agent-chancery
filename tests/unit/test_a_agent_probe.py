"""Native identity and CC Switch projections with synthetic private inputs."""

from contextlib import closing
import json
from pathlib import Path
import plistlib
import sqlite3
from subprocess import CompletedProcess, TimeoutExpired
import sys

import pytest

from chancery.agents import _modeb_us, read_inventory
from chancery.api.modeb_info import program_observation
from chancery.agents import probe as agent_probe
from chancery.agents.cc_switch import authorize, read_cards, stamps
from chancery.agents.probe import Probe, claude_auth, codex_auth, consent_snapshot, kimi_auth, record_probes
from chancery.agents.routes import Route
from chancery.common import utc_now
from chancery.native import Adapter
from chancery.state.generation import open_state
from tests.fixtures.platform import require_sandbox_exec


SENTINEL = "fixture-private-value"
CREATE_PROVIDER = """
CREATE TABLE providers(
    id TEXT NOT NULL, app_type TEXT NOT NULL, name TEXT NOT NULL, category TEXT,
    is_current BOOLEAN NOT NULL, settings_config TEXT, PRIMARY KEY(id, app_type)
);
PRAGMA user_version=28;
"""


def test_native_auth_forms_keep_only_the_frozen_values():
    masked = CompletedProcess([], 0, b"", ("Logged in using an API key: " + SENTINEL).encode())
    assert codex_auth(masked) == {"status": "configured", "method": "api_key"}
    assert codex_auth(CompletedProcess([], 1, b"", b"Not logged in")) == {"status": "logged_out"}
    failure = CompletedProcess([], 1, b"", b"Could not read authorization")
    assert codex_auth(failure) == {"status": "unknown"}
    private = {"loggedIn": True, "authMethod": SENTINEL, "email": SENTINEL}
    assert claude_auth(CompletedProcess([], 0, json.dumps(private).encode(), b"")) == {"status": "logged_in"}
    assert kimi_auth({"managed_provider": {"status": "expired", "token": SENTINEL}}) == {
        "status": "unknown", "native_status": "expired",
    }
    assert kimi_auth({"managed_provider": {"status": SENTINEL}}) == {"status": "unknown"}


@pytest.mark.parametrize(("mode", "probe_status", "budget"), [
    ("service_start", "timeout", 2), ("cli_probe", "ok", 20), ("setup", "ok", 20), ("dry_run", "ok", 20),
])
def test_slow_version_gets_the_mode_budget_without_waiting(tmp_path, monkeypatch, mode, probe_status, budget):
    path = tmp_path / "dsh"
    path.touch(mode=0o700)
    route = Route("dsh", str(tmp_path / "home"), "acp", str(path), "fixture")
    monkeypatch.setattr(agent_probe, "monotonic", lambda: 100)

    def slow_version(argv, *, timeout, **kwargs):
        assert argv == [str(path), "--version"]
        assert timeout == budget
        if timeout < 6:
            raise TimeoutExpired(argv, timeout)
        return CompletedProcess(argv, 0, b"DeepSeek Harness 1.2.3\n", b"")

    monkeypatch.setattr(agent_probe.subprocess, "run", slow_version)
    _, programs, _ = agent_probe.gather({"dsh": route}, mode=mode)
    assert programs["dsh"].probe == probe_status


@pytest.mark.parametrize("version_probe", ("version_failed", "timeout"))
def test_version_probe_failure_does_not_prevent_native_auth(tmp_path, monkeypatch, version_probe):
    path = tmp_path / "codex"
    path.touch(mode=0o700)
    route = Route("codex", str(tmp_path / "home"), "", str(path), "fixture")
    calls = []
    monkeypatch.setattr(agent_probe, "monotonic", lambda: 100)

    def run(argv, *, timeout, **kwargs):
        calls.append(argv[1:])
        if argv[1:] == ["login", "status"]:
            return CompletedProcess(argv, 0, b"Logged in using ChatGPT\n", b"")
        if version_probe == "timeout":
            raise TimeoutExpired(argv, timeout)
        return CompletedProcess(argv, 17, b"", b"")

    monkeypatch.setattr(agent_probe.subprocess, "run", run)
    _, programs, _ = agent_probe.gather({"codex": route}, mode="cli_probe")
    assert calls == [["login", "status"], ["--version"]]
    assert programs["codex"] == Probe(None, version_probe, {"status": "logged_in", "method": "chatgpt"},
                                      started_on_timeout=version_probe == "timeout")


def test_kimi_fresh_home_ignores_legacy_variable_but_recovery_uses_the_saved_binding(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("KIMI_CODE_HOME", raising=False)
    saved = str(tmp_path / "previous-home")
    monkeypatch.setenv("KIMI_HOME", saved)
    fresh = Adapter("kimi", {}, str(tmp_path))
    recovered = Adapter("kimi", {}, str(tmp_path), saved_kimi_home=saved)
    assert fresh.home_ref == str(tmp_path / ".kimi-code")
    assert fresh.env["KIMI_CODE_HOME"] == fresh.home_ref
    assert recovered.home_ref == recovered.env["KIMI_CODE_HOME"] == saved


def test_cc_switch_authorizer_rejects_credential_columns(tmp_path):
    with closing(sqlite3.connect(tmp_path / "cc-switch.db")) as db:
        db.executescript(CREATE_PROVIDER)
        db.execute("INSERT INTO providers VALUES ('id','codex','Card',NULL,1,?)", (SENTINEL,))
        db.set_authorizer(authorize)
        assert db.execute("SELECT name FROM providers").fetchone() == ("Card",)
        for statement in ("SELECT * FROM providers", "SELECT name FROM providers WHERE settings_config='x'",
                          "PRAGMA user_version=1", "SELECT sql FROM sqlite_schema"):
            with pytest.raises(sqlite3.DatabaseError):
                db.execute(statement)


@pytest.mark.skipif(sys.platform != "darwin" or not Path("/usr/bin/sandbox-exec").exists(),
                    reason="uses the frozen macOS CC Switch write guard")
def test_cc_switch_guard_reads_live_wal_and_never_creates_sidecars(tmp_path):
    require_sandbox_exec()
    bundle = tmp_path / "Fixture.app"
    (bundle / "Contents").mkdir(parents=True)
    (bundle / "Contents" / "Info.plist").write_bytes(plistlib.dumps({
        "CFBundleShortVersionString": "4.0.42", "CFBundleVersion": "4.0.42",
    }))
    db = tmp_path / "fixture" / "cc-switch.db"
    db.parent.mkdir()
    with closing(sqlite3.connect(db)) as writer:
        writer.executescript("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;" + CREATE_PROVIDER)
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        writer.execute("INSERT INTO providers VALUES ('id','codex','Card',NULL,1,?)", (SENTINEL,))
        writer.commit()
        before = stamps(db)
        report = read_cards(timeout=5, db=db, bundle=bundle)
        assert report["status"] == "ok", report
        assert [card["card_id"] for card in report["cards"]] == ["id"]
        assert stamps(db) == before == report["before"] == report["after"]
        assert SENTINEL not in json.dumps(report)
        assert read_cards(timeout=5, db=db, bundle=bundle, switching=True)["reason"] == "switch_in_progress"
    before = stamps(db)
    assert before["-wal"] is None and before["-shm"] is None
    report = read_cards(timeout=5, db=db, bundle=bundle)
    assert report["status"] == "unknown"
    assert stamps(db) == before


@pytest.mark.parametrize("started", (False, True), ids=("before-spawn", "after-spawn"))
def test_consent_revision_discards_cards_and_timeout_keeps_observation(tmp_path, started):
    root = tmp_path / "state"
    route = Route("codex", str(tmp_path / "home"), "", str(tmp_path / "program"), "fixture")
    routes = {"codex": route}
    with closing(open_state(root)) as state:
        assert read_inventory(state) is None
        explicit, version = consent_snapshot(state, "yes")
        assert explicit
        observed = utc_now()
        record_probes(state, routes, {"codex": Probe("1.2.3", "ok", {"status": "logged_out"})},
                      observed, source="cli_probe")
        assert not consent_snapshot(state, "no")[0]
        cards = {"status": "ok", "cards": [{"app_type": "codex", "name": SENTINEL}]}
        record_probes(state, routes, {"codex": Probe(None, "timeout", None, started_on_timeout=started)}, utc_now(),
                      source="cli_probe", cards=cards, consent_version=version)
        entry = read_inventory(state)["entries"][0]
        program = entry["programs"][0]
        assert entry["cc_switch"] is None
        assert program["version"] == "1.2.3" and program["probe"] == "ok"
        assert program["stale"] and program["version_probe_timed_out"] and not program["expired"]
        assert not program["auth"]["stale"] and not program["auth"].get("probe_timed_out")
        assert program["auth"]["observed_at"] == program["observed_at"] == observed


@pytest.mark.parametrize("source", ["cli_probe", "setup", "service_start"])
def test_repeated_version_timeouts_without_a_conclusion_keep_the_route(tmp_path, source):
    route = Route("codex", str(tmp_path / "home"), "", str(tmp_path / "codex"), "fixture")
    with closing(open_state(tmp_path / "state")) as state:
        if source == "service_start":
            record_probes(state, {}, {}, utc_now(), source="cli_probe")
        for _ in range(2):
            record_probes(state, {"codex": route}, {"codex": Probe(None, "timeout", None)}, utc_now(), source=source)
        [program] = read_inventory(state)["entries"][0]["programs"]
        assert program["probe"] == "timeout" and program["observed_at"] is None
        assert program["source"] == source and program["version_probe_timed_out"] and not program["expired"]


def test_version_budget_expiry_retains_a_launch_failure_until_recovery_is_observed(tmp_path):
    route = Route("codex", str(tmp_path / "home"), "", str(tmp_path / "codex"), "fixture")
    with closing(open_state(tmp_path / "state")) as state:
        def record(probe):
            record_probes(state, {"codex": route}, {"codex": probe}, utc_now(), source="cli_probe")
            [program] = read_inventory(state)["entries"][0]["programs"]
            return program

        record(Probe(None, "not_executable", None))
        still_failed = record(Probe(None, "timeout", None))
        assert still_failed["probe"] == "not_executable"
        assert still_failed["stale"] and still_failed["version_probe_timed_out"]
        assert "started_at" not in still_failed
        recovered = record(Probe(None, "timeout", None, started_on_timeout=True))
        assert recovered["probe"] == "timeout" and recovered["observed_at"] is None
        assert recovered["started_at"] and recovered["version_probe_timed_out"]


def test_newer_terminal_launch_recovers_service_with_an_older_cached_version(tmp_path):
    from chancery.agents import route_rows

    path = tmp_path / "codex"
    path.touch(mode=0o700)
    route = Route("codex", str(tmp_path / "home"), "", str(path), "fixture")
    early, failure, recovered = ("2026-11-01T00:00:0" + str(n) + ".000000Z" for n in range(3))
    routes = {"codex": route}
    startup = {"path": route.path, "probe": "not_executable", "observed_at": failure}
    with closing(open_state(tmp_path / "state")) as state:
        record_probes(state, routes, {"codex": Probe("1.2.3", "ok", None)}, early, source="cli_probe")
        record_probes(state, routes, {"codex": Probe(None, "timeout", None, started_on_timeout=True)},
                      recovered, source="cli_probe")
        [(_, _, program, reason)] = route_rows(read_inventory(state), routes, "unknown", {"codex": startup})
        assert reason is None and program["version"] == "1.2.3" and program["observed_at"] == early
        assert program["started_at"] == recovered and program["version_probe_timed_out"]


def test_startup_budget_expiry_marks_the_retained_failure_as_stale(tmp_path):
    from chancery.agents import route_rows

    path = tmp_path / "codex"
    path.touch(mode=0o700)
    route = Route("codex", str(tmp_path / "home"), "", str(path), "fixture")
    routes = {"codex": route}
    with closing(open_state(tmp_path / "state")) as state:
        failure = utc_now()
        record_probes(state, routes, {"codex": Probe(None, "not_executable", None)}, failure, source="cli_probe")
        startup = {"path": route.path, "probe": "timeout", "observed_at": utc_now(), "started_on_timeout": False}
        [(_, _, program, reason)] = route_rows(read_inventory(state), routes, "unknown", {"codex": startup})
        assert reason == "not_executable" and program["observed_at"] == failure
        assert program["stale"] and program["startup_probe_timed_out"]


def test_out_of_order_probes_keep_latest_completed_observations_and_later_timeouts(tmp_path):
    route = Route("codex", str(tmp_path / "home"), "", str(tmp_path / "codex"), "fixture")
    observed = "2026-01-01T00:00:00.000000Z"
    later = "2026-01-01T00:00:01.000000Z"
    latest = "2026-01-01T00:00:02.000000Z"
    with closing(open_state(tmp_path / "state")) as state:
        def record(probe, stamp):
            record_probes(state, {"codex": route}, {"codex": probe}, stamp, source="cli_probe")

        record(Probe(None, "timeout", None), latest)
        record(Probe("1.2.4", "ok", None, auth_timed_out=True), later)
        record(Probe("1.2.3", "ok", {"status": "logged_out"}), observed)
        [program] = read_inventory(state)["entries"][0]["programs"]
        assert program["version"] == "1.2.4" and program["observed_at"] == later
        assert program["probe"] == "ok" and program["version_probe_timed_out"]
        auth = program["auth"]
        assert auth["status"] == "logged_out" and auth["observed_at"] == observed and auth["probe_timed_out"]


def test_expired_version_deadline_keeps_the_real_cached_observation(tmp_path, monkeypatch):
    program = tmp_path / "dsh"
    program.write_text("#!/bin/sh\nprintf 'dsh 1.2.3\\n'\n")
    program.chmod(0o700)
    route = Route("dsh", str(tmp_path / "home"), "acp", str(program), "fixture")
    env = {"PATH": "/usr/bin:/bin"}
    deadline = agent_probe.monotonic()
    version = agent_probe.probe_route(route, env, deadline + 2, mode="cli_probe")
    assert version.probe == "ok" and version.version == "dsh 1.2.3"
    monkeypatch.setattr(agent_probe.subprocess, "run", lambda *args, **kwargs: pytest.fail("started after deadline"))
    timed_out = agent_probe.probe_route(route, env, deadline, mode="cli_probe")
    assert timed_out.timed_out and not timed_out.started_on_timeout

    with closing(open_state(tmp_path / "state")) as state:
        observed = utc_now()
        record_probes(state, {"dsh": route}, {"dsh": version}, observed, source="cli_probe")
        record_probes(state, {"dsh": route}, {"dsh": timed_out}, utc_now(), source="cli_probe")
        [saved] = read_inventory(state)["entries"][0]["programs"]
        assert saved["version"] == "dsh 1.2.3" and saved["observed_at"] == observed
        assert saved["stale"] and saved["version_probe_timed_out"]
        assert "started_at" not in saved


def test_preserves_distinct_version_spawn_and_attempt_times_on_existing_roots(tmp_path):
    route = Route("dsh", str(tmp_path / "home"), "acp", str(tmp_path / "dsh"), "fixture")
    root = tmp_path / "state"
    observed, started, expired = ("2026-11-01T00:00:0" + str(n) + ".000000Z" for n in range(3))
    routes = {"dsh": route}
    with closing(open_state(root)) as state:
        record_probes(state, routes, {"dsh": Probe("1.2.3", "ok", None)}, observed, source="cli_probe")

    with closing(open_state(root)) as state:
        record_probes(state, routes, {"dsh": Probe(None, "timeout", None, started_on_timeout=True)},
                      started, source="cli_probe")
        record_probes(state, routes, {"dsh": Probe(None, "timeout", None)}, expired, source="cli_probe")

    with closing(open_state(root)) as state:
        [program] = read_inventory(state)["entries"][0]["programs"]
        assert program["version"] == "1.2.3" and program["observed_at"] == observed
        assert program["version_probe_timed_out"] and program["started_at"] == started
        with state.read() as db:
            assert program_observation(db, route)["settings"]["version_attempt_us"] == _modeb_us(expired)


def test_prelaunch_timeout_keeps_original_spawn_without_a_known_version(tmp_path):
    route = Route("dsh", str(tmp_path / "home"), "acp", str(tmp_path / "dsh"), "fixture")
    routes = {"dsh": route}
    started, expired = ("2026-11-01T00:00:0" + str(n) + ".000000Z" for n in range(2))
    root = tmp_path / "state"
    with open_state(root) as state:
        record_probes(state, routes, {"dsh": Probe(None, "timeout", None, started_on_timeout=True)},
                      started, source="cli_probe")
    with open_state(root) as state:
        record_probes(state, routes, {"dsh": Probe(None, "timeout", None)}, expired, source="cli_probe")
        [program] = read_inventory(state)["entries"][0]["programs"]
        assert program["probe"] == "timeout" and program["observed_at"] is None
        assert program["version_probe_timed_out"] and program["started_at"] == started
        with state.read() as db:
            assert program_observation(db, route)["settings"]["version_attempt_us"] == _modeb_us(expired)


def test_cc_switch_maps_executor_cards_without_reading_settings(tmp_path):
    from chancery.agents.cc_switch import _cards
    from chancery.agents.routes import resolve_routes

    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(CREATE_PROVIDER)
        db.executemany("INSERT INTO providers VALUES ('id',?,'Card',NULL,1,?)",
                       [(name, SENTINEL) for name in ("grokbuild", "agy")])
        db.set_authorizer(authorize)
        result = _cards(db)
    routes = resolve_routes({}, env={"HOME": str(tmp_path), "PATH": ""}, include_agy=True)
    _, _, cards = agent_probe._prepare_cards(routes, result, utc_now())
    for name, app in (("grok", "grokbuild"), ("agy", "agy")):
        raw, current = cards[routes[name].entry_id]
        assert SENTINEL not in raw and current
        assert json.loads(raw)["value"][0]["app_type"] == app
