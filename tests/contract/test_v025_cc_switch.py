"""§2.2: exercise the actual guarded reader on synthetic SQLite files."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import fcntl
import hashlib
import json
import os
import plistlib
import sqlite3
import subprocess
import sys
from threading import Event
from time import monotonic
from types import SimpleNamespace

import pytest

from tests.fixtures.platform import require_sandbox_exec
from tests.fixtures.v025_program import SENTINEL


def reader():
    try:
        from chancery.agents import cc_switch
    except ModuleNotFoundError as error:
        if error.name == "chancery.agents":
            pytest.fail("missing the v0.2.5 CC Switch guarded reader")
        raise
    return cc_switch


def database(directory, *, version="4.0.42", build=None, schema=28, category="TEXT", variant_key=False):
    app = directory / "CC Switch.app"
    plist = app / "Contents/Info.plist"
    plist.parent.mkdir(parents=True)
    plist.write_bytes(plistlib.dumps({"CFBundleShortVersionString": version, "CFBundleVersion": build or version}))
    data = directory / "data"
    data.mkdir()
    db = data / "cc-switch.db"
    writer = sqlite3.connect(db)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("PRAGMA wal_autocheckpoint=0")
    writer.execute(f"PRAGMA user_version={schema}")
    extra_column = "variant TEXT NOT NULL," if variant_key else ""
    extra_key = ",variant" if variant_key else ""
    writer.execute(f"""CREATE TABLE providers (
        id TEXT NOT NULL, app_type TEXT NOT NULL, name TEXT NOT NULL, category {category},
        is_current BOOLEAN NOT NULL, settings_config TEXT, {extra_column} PRIMARY KEY(id,app_type{extra_key})
    )""")
    writer.execute("CREATE TABLE credentials (secret TEXT)")
    writer.execute("INSERT INTO credentials VALUES (?)", (SENTINEL,))
    writer.commit()
    writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    return app, db, writer


def save(provider, card, name, current, writer):
    writer.execute("INSERT INTO providers VALUES (?, ?, ?, NULL, ?, ?)",
                   (card, provider, name, current, SENTINEL))
    writer.commit()


def seen(reader, app, db, **kwargs):
    outcome = reader.read_cards(bundle=app, db=db, timeout=5, **kwargs)
    assert SENTINEL not in json.dumps(outcome)
    return outcome


def contents(db):
    return {p.name: (p.stat().st_ino, p.stat().st_mtime_ns, hashlib.sha256(p.read_bytes()).hexdigest())
            for p in db.parent.glob(db.name + "*")}


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
def test_cc_switch_guard_reads_wal_without_touching_files_and_authorizes_columns(tmp_path):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path)
    with closing(writer):
        save("kimi", "wal-new", "Synthetic WAL-only card", 1, writer)
        save("unsupported", "ignore", "Unmapped App", 1, writer)
        before = contents(db)
        assert len(before) == 3
        assert (db.parent / (db.name + "-wal")).stat().st_size > 0
        values = seen(guard, app, db)
        assert values["status"] == "ok", values
        assert values["cards"] == [{"app_type": "kimi", "card_id": "wal-new", "name": "Synthetic WAL-only card",
                                    "category": None, "db_is_current": True}]
        assert contents(db) == before
        writer.set_authorizer(guard.authorize)
        assert writer.execute(guard.SELECT_CARDS).fetchall()
        for query in ("SELECT settings_config FROM providers", "SELECT * FROM providers",
                      "SELECT secret FROM credentials", "PRAGMA user_version=29",
                      "UPDATE providers SET name='write'"):
            with pytest.raises(sqlite3.DatabaseError, match="not authorized|prohibited"):
                writer.execute(query)


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
def test_monitor_guard_rechecks_scope_and_discards_raced_or_broken_replies(tmp_path, monkeypatch):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path)
    with closing(writer), closing(guard.GuardedMonitorReader(db)) as monitor:
        save("codex", "a", "Card A", 1, writer)
        writer.execute("ALTER TABLE providers ADD COLUMN provider_type TEXT DEFAULT 'oauth'")
        writer.commit()
        before = contents(db)
        for extended in (False, True, False):
            report = seen(guard, app, db, monitor_reader=monitor, include_extended=extended)
            assert report["status"] == "ok"
            assert ("provider_type" in report["cards"][0]) == extended
        assert contents(db) == before
        request = monitor.request

        def race(*args):
            result = request(*args)
            writer.execute("UPDATE providers SET id='b'")
            writer.commit()
            return result

        with monkeypatch.context() as patch:
            patch.setattr(monitor, "request", race)
            report = seen(guard, app, db, monitor_reader=monitor)
            assert report["reason"] == "files_changed_during_read" and report["cards"] == []
        monitor._child.kill()
        monitor._child.wait(timeout=3)
        assert seen(guard, app, db, monitor_reader=monitor)["cards"][0]["card_id"] == "b"
        with monkeypatch.context() as patch:
            patch.setattr(monitor, "_line", lambda deadline, timeout: b'{"status":')
            report = seen(guard, app, db, monitor_reader=monitor)
            assert report["reason"] == "guard_or_reader_unavailable" and report["cards"] == []
            assert monitor._child is None
        assert seen(guard, app, db, monitor_reader=monitor)["cards"][0]["card_id"] == "b"


def test_monitor_poll_accepts_high_stdout_descriptor(tmp_path):
    reader_obj = reader().GuardedMonitorReader(tmp_path / "fixture")
    read, write = os.pipe()
    try:
        high = fcntl.fcntl(read, fcntl.F_DUPFD, 1024)
        with os.fdopen(high, "rb") as stream:
            reader_obj._child = SimpleNamespace(stdout=stream)
            os.write(write, b"ready\n")
            assert reader_obj._line(monotonic() + 1, 1) == b"ready\n"
    finally:
        os.close(read)
        os.close(write)


@pytest.mark.parametrize("output,error", [("b'{'", subprocess.TimeoutExpired), ("b'x' * (4 * 1024**2 + 1)", ValueError)])
def test_monitor_real_broken_pipe_reply_is_reaped_and_recovers(tmp_path, monkeypatch, output, error):
    guard = reader()
    database_path = tmp_path / "synthetic"
    payload = f"""
import sys, time
print('ready', flush=True)
sys.stdin.buffer.read(1)
sys.stdout.buffer.write({output})
sys.stdout.buffer.flush()
time.sleep(10)
"""
    commands = iter([payload, """
import sys, time
time.sleep(0.3)
print('ready', flush=True)
sys.stdin.buffer.read(1)
print('{"status":"ok"}', flush=True)
"""])
    monkeypatch.setattr(guard, "_guard_command", lambda *args: [sys.executable, "-I", "-B", "-c", next(commands)])
    with closing(guard.GuardedMonitorReader(database_path)) as monitor:
        monitor.start(2.5)
        child = monitor._child
        timeout = 0.1 if error is subprocess.TimeoutExpired else 3
        with pytest.raises(error) as exc:
            monitor.request(database_path, timeout, False)
        if error is subprocess.TimeoutExpired:
            assert exc.value.timeout == timeout
        assert monitor._child is None and child.returncode is not None
        assert monitor.request(database_path, 0.2, True) == {"status": "ok"}


@pytest.mark.skipif(sys.platform != "darwin", reason="Darwin SQLite WAL lock layout")
def test_guard_detects_pending_wal_without_disclosing_header(tmp_path):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path)
    with closing(writer):
        save("codex", "a", "A", 1, writer)
        assert seen(guard, app, db)["wal_write_active"] is False
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("UPDATE providers SET id='b'")
        report = seen(guard, app, db)
        assert report["status"] == "ok" and report["cards"][0]["card_id"] == "a"
        assert report["before"] == report["after"] and report["wal_write_active"] is True
        assert set(report) <= {"status", "cards", "before", "after", "wal_write_active", *guard.VERSION_FIELDS}
        writer.commit()
        report = seen(guard, app, db)
        assert not report["wal_write_active"] and report["cards"][0]["card_id"] == "b"


def test_changed_wal_header_discards_stable_stamp_read(tmp_path, monkeypatch):
    guard = reader()
    _, db, writer = database(tmp_path)
    with closing(writer):
        save("codex", "a", "A", 1, writer)
        headers = iter([(b"first", False), (b"second", False)])
        monkeypatch.setattr(guard, "_wal_index", lambda path: next(headers))
        report = guard.guarded_child(db)
        assert report["reason"] == "files_changed_during_read" and report["cards"] == []
        assert "first" not in json.dumps(report) and "second" not in json.dumps(report)


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
def test_cc_switch_missing_sidecars_are_not_created_by_the_guard(tmp_path):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path)
    save("dsh", "card", "Card", 0, writer)
    writer.close()
    before = contents(db)
    assert set(before) == {db.name}
    result = seen(guard, app, db)
    assert result["status"] == "unknown" and result["cards"] == []
    assert contents(db) == before


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
def test_cc_switch_valid_empty_and_busy_are_distinguishable(tmp_path):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path)
    with closing(writer):
        writer.execute("INSERT INTO credentials VALUES ('committed-wal-fixture')")
        writer.commit()
        empty = seen(guard, app, db)
        assert empty["status"] == "ok" and empty["cards"] == []
        writer.execute("PRAGMA journal_mode=DELETE")
        writer.execute("BEGIN EXCLUSIVE")
        try:
            busy = seen(guard, app, db)
            assert busy["status"] == "unknown" and busy["reason"] == "busy_or_locked"
        finally:
            writer.rollback()


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
def test_cc_switch_discards_observations_when_the_database_changes_in_window(tmp_path, monkeypatch):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path)
    with closing(writer):
        save("dsh", "first", "Card before change", 0, writer)
        underlying = guard.subprocess.run

        def concurrent_write(*args, **kwargs):
            response = underlying(*args, **kwargs)
            save("dsh", "later", "Card after change", 0, writer)
            return response

        monkeypatch.setattr(guard.subprocess, "run", concurrent_write)
        current = seen(guard, app, db)
        assert current["status"] == "unknown" and current["reason"] == "files_changed_during_read"
        assert not current["cards"]


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
@pytest.mark.parametrize(("version", "build", "schema"), (
    ("4.0.43", "1043", 28), ("4.0.42", "4.0.42", 29),
))
def test_cc_switch_versions_are_reported_without_gating_compatible_cards(tmp_path, version, build, schema):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path, version=version, build=build, schema=schema)
    with closing(writer):
        save("dsh", "a", "Card A", 1, writer)
        before = contents(db)
        result = seen(guard, app, db)
        assert result["status"] == "ok" and result["cards"][0]["db_is_current"], result
        assert (result["app_version"], result["build_version"], result["user_version"]) == (version, build, schema)
        assert contents(db) == before


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
def test_cc_switch_requires_a_key_that_uniquely_identifies_a_card_within_its_family(tmp_path):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path, schema=29, variant_key=True)
    with closing(writer):
        for variant in ("office", "home"):
            writer.execute("INSERT INTO providers VALUES ('same-id','dsh',?,NULL,0,?,?)",
                           (variant, SENTINEL, variant))
        for selected in ("office", "home"):
            writer.execute("UPDATE providers SET is_current=(variant=?)", (selected,))
            writer.commit()
            before = contents(db)
            result = seen(guard, app, db)
            assert result["status"] == "unknown" and result["cards"] == []
            assert result["reason"] == "incompatible_providers_columns" and result["user_version"] == 29
            assert contents(db) == before


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
@pytest.mark.parametrize("bundle_metadata", ["missing", "malformed", "empty-date"])
def test_cc_switch_missing_bundle_metadata_does_not_stop_reads(tmp_path, bundle_metadata):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path)
    plist = app / "Contents/Info.plist"
    if bundle_metadata == "missing":
        plist.unlink()
    elif bundle_metadata == "empty-date":
        plist.write_bytes(b'<?xml version="1.0"?><plist><dict>'
                          b'<key>CFBundleShortVersionString</key><string>4.0.43</string>'
                          b'<key>BuildDate</key><date/></dict></plist>')
    else:
        plist.write_bytes(b'<?xml version="1.0"?><plist><dict></plist>')
    with closing(writer):
        save("kimi", "a", "Card A", 1, writer)
        result = seen(guard, app, db)
        assert result["status"] == "ok" and result["cards"][0]["db_is_current"], result
        assert "app_version" not in result and "build_version" not in result


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
@pytest.mark.parametrize("unusable_version", ("Development build\nLocal checkout", "4.0.43 description", "4." + "1" * 64))
def test_cc_switch_exposes_only_bounded_version_tokens_without_rejecting_cards(tmp_path, unusable_version):
    require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path, version=unusable_version, build="1043b1", schema=31)
    with closing(writer):
        save("dsh", "a", "Card A", 1, writer)
        result = seen(guard, app, db)
        assert result["status"] == "ok" and result["cards"][0]["db_is_current"]
        assert "app_version" not in result and result["build_version"] == "1043b1" and result["user_version"] == 31


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
@pytest.mark.parametrize(("kind", "reason"), (
    ("column", "incompatible_providers_columns"), ("value", "incompatible_card_values"),
    ("current", "conflicting_current_cards"), ("switching", "switch_in_progress"),
    ("denied", "guard_or_reader_unavailable"),
))
def test_cc_switch_unknown_reasons_keep_current_selection_unproven(tmp_path, monkeypatch, kind, reason):
    if kind not in {"switching", "denied"}:
        require_sandbox_exec()
    guard = reader()
    app, db, writer = database(tmp_path, version="4.0.43", schema=29,
                               category="BLOB" if kind == "column" else "TEXT")
    with closing(writer):
        save("dsh", "a", "Card A", 2 if kind == "value" else 1, writer)
        if kind == "current":
            save("dsh", "b", "Card B", 1, writer)
        if kind == "denied":
            def failure(*args, **kwargs):
                raise PermissionError("fixture denies guard startup")

            monkeypatch.setattr(guard.subprocess, "run", failure)
        before = contents(db)
        result = seen(guard, app, db, switching=(kind == "switching"))
        assert result["status"] == "unknown" and result["reason"] == reason and result["cards"] == [], result
        if kind in {"column", "value", "current"}:
            assert result["app_version"] == "4.0.43" and result["user_version"] == 29
        assert contents(db) == before


def test_cc_switch_consent_revocation_wins_against_in_flight_refresh(lab, monkeypatch):
    reader()
    from chancery.agents import local_inventory, read_inventory
    from chancery.agents import probe
    from chancery.agents.routes import resolve_routes
    from chancery.state.generation import open_state

    waiting, finish = Event(), Event()
    call_count = 0

    def cards(**_):
        nonlocal call_count
        call_count += 1
        card = {"app_type": "dsh", "card_id": "revoked-race", "name": "Private synthetic card",
                "category": "fixture", "db_is_current": True}
        waiting.set()
        assert finish.wait(timeout=6)
        return {"status": "ok", "cards": [card], "app_version": "4.0.43", "user_version": 29}

    monkeypatch.setattr(probe, "read_cards", cards)
    routes = resolve_routes({}, env=lab.env)
    with closing(open_state(lab.root)) as state:
        probe.refresh_inventory(state, routes, choice=None, source="cli_probe", env=lab.env)
        assert call_count == 0
        with ThreadPoolExecutor(max_workers=1) as workers:
            pending = workers.submit(probe.refresh_inventory, state, routes, choice="yes",
                                     source="cli_probe", env=lab.env)
            try:
                assert waiting.wait(timeout=5)
                probe.refresh_inventory(state, routes, choice="no", source="cli_probe", env=lab.env)
            finally:
                finish.set()
            _, discarded_report = pending.result(timeout=8)
            assert discarded_report is None
        assert call_count == 1
        recorded = local_inventory(read_inventory(state))
        assert recorded["settings"]["cc_switch_consent"] == "no"
        assert "revoked-race" not in json.dumps(recorded)
        assert "cc_switch_app_version" not in recorded["settings"]
        assert "cc_switch_user_version" not in recorded["settings"]


def _update_cc_switch_config(state, update):
    from chancery.agents import MODEB_INVENTORY_CONFIG
    from chancery.state.modeb_schema import read_meta

    with state.write() as tx:
        config = read_meta(tx._db, "inventory", MODEB_INVENTORY_CONFIG)
        update(config["settings"])
        tx.put_meta("inventory", MODEB_INVENTORY_CONFIG, config)


def test_cc_switch_inventory_rereads_versions_and_distinguishes_consent_from_observation(lab, monkeypatch):
    from chancery.agents import probe
    from chancery.agents.routes import resolve_routes
    from chancery.state.generation import open_state

    versions = {"app_version": "4.0.43", "build_version": "1043", "user_version": 0}
    card = {"app_type": "dsh", "card_id": "fixture", "name": SENTINEL, "category": None, "db_is_current": True}
    monkeypatch.setattr(probe, "read_cards", lambda **_: {"status": "ok", "cards": [card], **versions})
    routes = resolve_routes({}, env=lab.env)
    consent_at = "2026-11-01T00:00:00.000000Z"
    with closing(open_state(lab.root)) as state:
        probe.refresh_inventory(state, routes, choice="yes", source="cli_probe", env=lab.env)
        _update_cc_switch_config(state, lambda settings: settings.update(consent_at=consent_at))

    listed = lab.cli("agents", "list", "--state-dir", lab.root, "--json")
    assert listed.returncode == 0, listed.stderr
    settings = json.loads(listed.stdout)["settings"]
    assert all(settings[f"cc_switch_{key}"] == value for key, value in versions.items())
    text = lab.cli("agents", "list", "--state-dir", lab.root)
    assert text.returncode == 0 and all(f"{key}={value}" in text.stdout for key, value in versions.items())
    mcp = lab.serve()
    info = mcp.call("info", section="agents")
    assert SENTINEL not in json.dumps(info)
    assert info["cc_switch"]["status"] == "ok"
    assert all(info["cc_switch"][key] == value for key, value in versions.items())
    assert (info["cc_switch"]["source"], info["cc_switch"]["observed_at"]) == ("user", consent_at)
    assert (info["cc_switch"]["read_source"], info["cc_switch"]["read_observed_at"]) == (
        "cc_switch", settings["cc_switch_observed_at"],
    )
    assert settings["cc_switch_observed_at"] != consent_at

    revoked = lab.cli("agents", "probe", "--state-dir", lab.root, "--cc-switch", "no")
    assert revoked.returncode == 0, revoked.stderr
    assert SENTINEL not in revoked.stdout
    cc_switch = mcp.call("info", section="agents")["cc_switch"]
    assert cc_switch["consent"] == "no" and not versions.keys() & cc_switch.keys()
    assert "read_source" not in cc_switch and "read_observed_at" not in cc_switch


def test_cc_switch_public_views_revalidate_versions_from_existing_state(lab, monkeypatch):
    from chancery.agents import probe
    from chancery.agents.routes import resolve_routes
    from chancery.state.generation import open_state

    rogue = "4.0.43\n" + SENTINEL
    monkeypatch.setattr(probe, "read_cards", lambda **_: {"status": "ok", "cards": [], "user_version": 31})
    routes = resolve_routes({}, env=lab.env)
    with closing(open_state(lab.root)) as state:
        probe.refresh_inventory(state, routes, choice="yes", source="cli_probe", env=lab.env)
        def update(settings):
            settings["cc_switch_versions"][0].update(app_version=rogue, build_version="4.1.0-rc.1+build.2")
        _update_cc_switch_config(state, update)
    for flags in ([], ["--json"]):
        listed = lab.cli("agents", "list", "--state-dir", lab.root, *flags)
        assert listed.returncode == 0 and SENTINEL not in listed.stdout and "4.1.0-rc.1+build.2" in listed.stdout
    info = lab.serve().call("info", section="agents")["cc_switch"]
    assert "app_version" not in info and info["user_version"] == 31


def test_cc_switch_existing_ambiguous_snapshot_keeps_current_card_and_alias_unproven(lab, monkeypatch):
    from chancery.agents import observation, probe
    from chancery.agents.routes import resolve_routes
    from chancery.state.generation import open_state

    card = {"app_type": "dsh", "card_id": "shared", "name": "Office fixture", "db_is_current": True}
    alternate = {**card, "name": "Home fixture", "db_is_current": False}
    monkeypatch.setattr(probe, "read_cards", lambda **_: {"status": "ok", "cards": [], "user_version": 31})
    with closing(open_state(lab.root)) as state:
        from chancery.agents import _modeb_stamp
        from chancery.state.modeb_schema import read_meta
        from tests.fixtures.agents import set_entry_fields

        routes = resolve_routes({}, env=lab.env)
        probe.refresh_inventory(state, routes, choice="yes", source="cli_probe", env=lab.env)
        with state.read() as db:
            read_at = _modeb_stamp(read_meta(db, "inventory", "config/settings")["observed_us"])
        set_entry_fields(state, routes["dsh"], alias=observation("Office fixture", "user", read_at),
                         cc_switch=observation([card, alternate], "cc_switch", read_at))
    listed = lab.cli("agents", "list", "--state-dir", lab.root, "--json")
    assert listed.returncode == 0, listed.stderr
    [entry] = [entry for entry in json.loads(listed.stdout)["entries"] if entry["family"] == "dsh"]
    assert entry["cc_switch"]["value"] == "unknown" and entry["alias"]["stale"] is True
    info = lab.serve().call("info", section="agents")["cc_switch"]
    assert info["status"] == "unknown" and info["reason"] == "ambiguous_card_identity"


@pytest.mark.skipif(sys.platform != "darwin", reason="the supported OS write guard is macOS")
def test_cc_switch_extended_reader_allows_scalar_hints_and_denies_meta_and_secrets(tmp_path):
    """Phase 1 P3 boundary: extended reader exposes cost_multiplier & provider_type only, never meta/notes/settings."""
    require_sandbox_exec()
    guard = reader()
    app = tmp_path / "CC Switch.app"
    plist = app / "Contents/Info.plist"
    plist.parent.mkdir(parents=True)
    plist.write_bytes(plistlib.dumps({"CFBundleShortVersionString": "4.0.60", "CFBundleVersion": "4060"}))
    data = tmp_path / "data"
    data.mkdir()
    db = data / "cc-switch.db"
    writer = sqlite3.connect(db)
    with closing(writer):
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("PRAGMA user_version=35")
        writer.execute(
            """CREATE TABLE providers (
                id TEXT NOT NULL, app_type TEXT NOT NULL, name TEXT NOT NULL,
                category TEXT, is_current BOOLEAN NOT NULL,
                cost_multiplier TEXT, provider_type TEXT,
                settings_config TEXT, meta TEXT, notes TEXT, website_url TEXT,
                PRIMARY KEY(id, app_type)
            )"""
        )
        writer.execute(
            "INSERT INTO providers VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "card-bonde",
                "codex",
                "Bonde James",
                "official",
                1,
                "1.0",
                "codex_oauth",
                SENTINEL,
                json.dumps({"usage_script": SENTINEL, "accountId": "acct-secret"}),
                f"private note {SENTINEL}",
                f"https://example.invalid/{SENTINEL}",
            ),
        )
        writer.execute(
            "INSERT INTO providers VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "card-cist",
                "grokbuild",
                "CIST",
                "custom",
                1,
                "0.03",
                None,
                SENTINEL,
                SENTINEL,
                SENTINEL,
                SENTINEL,
            ),
        )
        writer.commit()
        before = contents(db)

        res = seen(guard, app, db, include_extended=True)
        assert res["status"] == "ok", res
        by_id = {(c["app_type"], c["card_id"]): c for c in res["cards"]}
        assert by_id[("codex", "card-bonde")]["name"] == "Bonde James"
        assert by_id[("codex", "card-bonde")]["category"] == "official"
        assert by_id[("codex", "card-bonde")]["provider_type"] == "codex_oauth"
        assert by_id[("codex", "card-bonde")]["cost_multiplier"] == "1"
        assert by_id[("grokbuild", "card-cist")]["cost_multiplier"] == "0.03"
        assert by_id[("grokbuild", "card-cist")]["provider_type"] is None
        assert contents(db) == before

        # Authorizer strictly denies meta, notes, website_url, settings_config even in extended mode.
        writer.set_authorizer(guard.authorize_extended)
        assert writer.execute(
            "SELECT id, app_type, name, category, is_current, cost_multiplier, provider_type FROM providers"
        ).fetchall()
        for forbidden in (
            "SELECT meta FROM providers",
            "SELECT json_extract(meta, '$.accountId') FROM providers",
            "SELECT notes FROM providers",
            "SELECT website_url FROM providers",
            "SELECT settings_config FROM providers",
            "SELECT * FROM providers",
        ):
            with pytest.raises(sqlite3.DatabaseError, match="not authorized|prohibited"):
                writer.execute(forbidden)
