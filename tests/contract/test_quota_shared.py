"""Read back the production quota cache across independent CLI and MCP processes."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
import sqlite3
from time import monotonic

import pytest

from chancery.agents import quota_cache
from chancery.agents.quota import QuotaResult, parse_codex_quota
from chancery.agents.quota_service import QuotaService
from chancery.agents.routes import resolve_routes
from chancery.common import ToolError
from chancery.policy.config import parse_policy
from chancery.policy.selection import RouteBinding
from chancery.policy.store import inspect_policy_state
from chancery.state.generation import open_state
from tests.contract.mcp_cases import eventually
from tests.contract.test_control import _control, _refresh
from tests.contract.test_policy_impact import _manifest
from tests.contract.test_quota_interfaces import PRIVATE, _agy, _assert_codex_wire, _codex, _quota, _row, _wire
from tests.contract.test_v026_catalogs import _catalog_program


def _routes(lab, codex):
    return resolve_routes({"codex_binary": str(codex)}, env=lab.env, cwd=lab.cwd, include_agy=True)


def _cache(db):
    return db.execute("SELECT k,value FROM state_meta WHERE ns='inventory' AND k GLOB 'probe/quota-*'").fetchall()


def _snapshot(now, reset, left):
    return parse_codex_quota({"rateLimits": {
        "primary": {"remainingPercent": left, "resetsAt": reset, "windowDurationMins": 300},
        "secondary": None, "accountId": PRIVATE, "credits": {"balance": PRIVATE}, "spendControlReached": False,
    }, "ordinaryUsageAllowed": True}, now.isoformat(timespec="microseconds").replace("+00:00", "Z"))


@pytest.mark.parametrize("shift,reason", [(0, "conflict"), (-60, "clock_reversed")])
def test_writers_and_new_readers_drop_disputed_rates_even_at_the_same_watermark(
        default_lab, monkeypatch, shift, reason):
    lab = default_lab
    routes = _routes(lab, _codex(lab))
    now = datetime.now(UTC)
    reset = int(now.timestamp()) + 9000
    with open_state(lab.root) as state:
        def service(at):
            return QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd, utc_clock=lambda: at)

        def refresh(at, left):
            caller = service(at)
            snapshot = _snapshot(at, reset, left)
            monkeypatch.setattr(caller, "_probe", lambda *_: QuotaResult(snapshot))
            assert caller.refresh("codex").snapshot == snapshot
            return caller

        def window(caller):
            return caller.read_snapshot("codex")["groups"][0]["windows"][0]

        refresh(now - timedelta(seconds=600), 50)
        refresh(now - timedelta(seconds=300), 47)
        original = refresh(now, 44)
        assert window(original)["burn_pp_per_hour"] == 36
        disputed = refresh(now + timedelta(seconds=shift), 41)
        for reader in (original, disputed, service(now)):
            result = window(reader)
            assert result["rate_status"] == reason
            assert result["burn_pp_per_hour"] is result["estimated_exhaustion_at"] is None
            assert result["pace_state"] == "unknown"
        again = refresh(now, 44)
        assert window(again)["rate_status"] in ("conflict", "clock_reversed")
        newer = refresh(now + timedelta(seconds=300), 42)
        assert window(newer)["sample_count"] == 1
        assert window(newer)["burn_pp_per_hour"] is None


def test_fresh_cross_process_rate_cold_reads_and_late_writer(default_lab, monkeypatch):
    lab = default_lab
    reset = int(datetime.now(UTC).timestamp()) + 9000
    codex = _codex(lab)
    source = codex.read_text().replace('"remainingPercent": 15,', f'"remainingPercent": 15, "resetsAt": {reset},')
    codex.write_text(source)
    flags = ("--codex-binary", codex)
    reader = lab.serve(*flags, client_name="claude-code")
    assert _quota(reader, "codex", refresh=False)["freshness"] == "unobserved"
    with open_state(lab.root) as state:
        routes = _routes(lab, codex)
        now = datetime.now(UTC)
        for seconds, left in ((610, 23), (305, 19)):
            service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)
            stamp = now - timedelta(seconds=seconds)

            def probe(*_):
                # A completely separate writer can acquire the writer slot during the probe.
                with sqlite3.connect(state.db_path, timeout=0) as db:
                    db.execute("BEGIN IMMEDIATE")
                    db.rollback()
                db.close()
                return QuotaResult(_snapshot(stamp, reset, left))

            monkeypatch.setattr(service, "_probe", probe)
            assert service.refresh("codex").snapshot is not None
            service.stop()
        assert _quota(reader, "codex", refresh=False)["freshness"] == "stale"
    # Independent CLI writes a third observation, then two different servers read the same rate.
    done = lab.cli("control", "--state-dir", lab.root, *flags, "--json", "--refresh-quota", "codex")
    assert done.returncode == 0, done.stderr
    fresh = json.loads(done.stdout)["native_quota"]["codex"]
    newer = lab.serve(*flags, client_name="claude-code")
    for quota in (fresh, _quota(reader, "codex"), _quota(newer, "codex")):
        assert quota["quota_scope"] == "shared_modeb_cache" and quota["freshness"] == "fresh"
        assert 0 <= quota["age_seconds"] < 300 and quota["advice"] == "critical"
        window, = quota["groups"][0]["windows"]
        assert window["sample_count"] == 3 and window["sample_span_seconds"] >= 610
        assert window["rate_status"] == "estimated" and window["remaining_percent"] == 15
        assert window["burn_pp_per_hour"] == round(8 * 3600 / window["sample_span_seconds"], 6)
        assert window["will_exhaust_before_reset"] is True
    assert reader.close() == newer.close() == 0
    with open_state(lab.root) as state:
        key = service.route_key("codex")
        saved = quota_cache.merge(state, key, _snapshot(now - timedelta(seconds=304), reset, 55))
        assert saved.snapshot.observed_at == fresh["observed_at"]
    before = _manifest(lab.root)
    assert not any(p.suffix in (".sqlite3-wal", ".sqlite3-shm") for p in before)
    assert _control(lab, *flags)["native_quota"]["codex"]["groups"][0]["windows"][0]["sample_count"] == 3
    assert lab.cli("policy", "show", "--state-dir", lab.root).returncode == 0
    assert _manifest(lab.root) == before
    (name, raw), = inspect_policy_state(lab.root, lambda _, db: _cache(db))
    assert name.startswith("probe/quota-codex-") and len(name.partition("codex-")[2]) == 64
    assert all(text not in raw for text in (PRIVATE, str(lab.directory), "accountId", "balance", "credits", "email"))
    assert len(json.loads(raw)["settings"]["groups"][0]["windows"][0]["samples"]) == 3
    _assert_codex_wire(codex)
    another = _control(lab, *flags, "--route-id", "another")["native_quota"]["codex"]
    assert another["observed_at"] == fresh["observed_at"] and another["quota_scope"] == "shared_modeb_cache"
    codex.write_text(source + "\n")
    assert _control(lab, *flags)["native_quota"]["codex"]["freshness"] == "unobserved"


def test_native_meter_shared_across_hosts_still_checks_route_and_subscription(default_lab):
    lab = default_lab
    routes = _routes(lab, _codex(lab))
    policy = parse_policy(b"""schema=1
[routes.codex-user.permissions.codex]
allowed=["native/native"]
default="native/native"
[routes.agy-user.permissions.codex]
allowed=["native/native"]
default="native/native"
""")
    with open_state(lab.root) as state:
        def host(name):
            return QuotaService(routes, RouteBinding(route_id=name), state=state, env=lab.env, cwd=lab.cwd)

        writer, reader, denied = host("codex-user"), host("agy-user"), host("unknown")
        now = datetime.now(UTC)
        sample = _snapshot(now, int(now.timestamp()) + 9000, 40)
        key = writer.route_key("codex")
        assert quota_cache.cache_key(key) == quota_cache.cache_key(reader.route_key("codex"))
        quota_cache.merge(state, key, sample, policy=policy)
        report = reader.read(policy, {}, ("codex",), strict=True)["codex"]
        assert report["quota_scope"] == "shared_modeb_cache" and report["observed_at"] == sample.observed_at
        assert report["groups"][0]["windows"][0]["remaining_percent"] == 40
        assert denied.read(policy, {}, ("codex",)) == {}
        with pytest.raises(ToolError) as error:
            denied.read(policy, {}, ("codex",), strict=True)
        assert error.value.details["reason"] == "unknown_policy_route"
        other_account = parse_policy(b"""schema=1
[delegation.subscriptions.other]
provider="codex"
plan="pro"
billing_model="subscription"
account_scope="other"
""")
        assert reader.read(other_account, {}, ("codex",))["codex"]["freshness"] == "unobserved"


def test_list_delegates_returns_stale_meter_while_one_background_probe_runs(default_lab):
    lab = default_lab
    binary = _codex(lab, mode="gate")
    now = datetime.now(UTC)
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)
        stale = _snapshot(now - timedelta(minutes=6), int(now.timestamp()) + 9000, 40)
        quota_cache.merge(state, service.route_key("codex"), stale)
    client = lab.serve("--codex-binary", binary, client_name="claude-code")
    try:
        # A synchronous probe would finish before the second list and expose a fresh meter.
        assert _row(client.call("list_delegates"), "codex")["quota"]["freshness"] == "stale"
        eventually(lambda: _wire(binary), lambda frames: len(frames) == 3, timeout=5)
        assert _row(client.call("list_delegates"), "codex")["quota"]["freshness"] == "stale"
    finally:
        (lab.directory / "release-quota").touch()
    fresh = eventually(lambda: _quota(client, "codex", refresh=False),
                       lambda item: item["freshness"] == "fresh", timeout=3)
    assert fresh["groups"][0]["windows"][0]["remaining_percent"] == 15
    assert _row(client.call("list_delegates"), "codex")["quota"]["freshness"] == "fresh"
    assert client.close() == 0
    _assert_codex_wire(binary)


def test_cached_non_gemini_group_is_selected_without_probing(default_lab):
    lab = default_lab
    agy = _agy(lab)
    flags = ("--agy-binary", agy)
    with open_state(lab.root) as state:
        from chancery.policy.store import publish_policy, read_file

        publish_policy(state, b'schema=1\n[defaults.agy]\nmodel="claude-opus-5-5"\n',
                       expected_revision=read_file(lab.root).revision, source="policy_edit")
    _refresh(lab, *flags, "--refresh-quota", "agy")
    client = lab.serve(*flags, client_name="claude-code")
    quota = _row(client.call("list_delegates"), "agy")["quota"]
    assert quota["target_group"] == "claude_gpt" and quota["target_state"] == "ok"
    assert quota["advice"] == "unknown" and quota["quota_scope"] == "shared_modeb_cache"
    assert quota["groups"][0]["advice"] == "critical" and quota["groups"][1]["advice"] == "unknown"
    assert quota["groups"][1]["windows"][0]["pace_state"] == "unknown"
    assert agy.with_suffix(".calls").read_text().splitlines() == ["usage --json"]
    assert client.close() == 0


def test_no_ttl_bypass_via_cached_named_cli_or_restored_rc4_inventory(default_lab):
    lab = default_lab
    codex = _codex(lab)
    flags = ("--codex-binary", codex)
    with open_state(lab.root):
        pass
    _refresh(lab, *flags, "--refresh-quota", "codex")
    rows = inspect_policy_state(lab.root, lambda _, db: [tuple(row) for row in _cache(db)])
    (key, raw), = rows
    # The published rc4 reader accepts one segment below probe/ and a
    # closed inventory envelope. Keep the inner format private to this reader.
    assert key.split("/") == ["probe", key.removeprefix("probe/")]
    assert key.startswith("probe/quota-codex-") and len(key.split("-")[-1]) == 64
    assert set(json.loads(raw)) == {"v", "observed_us", "settings"}
    dumped = lab.cli("state", "backup", "--state-dir", lab.root, "--backup-dir", lab.directory / "backup")
    assert dumped.returncode == 0, dumped.stderr
    archive = json.loads(dumped.stdout)["backup"]
    verified = lab.cli("state", "verify", "--backup", archive)
    assert verified.returncode == 0 and json.loads(verified.stdout)["orchestration"]["status"] == "verified"
    restored = lab.directory / "restored"
    assert lab.cli("state", "restore", "--backup", archive, "--state-dir", restored).returncode == 0
    assert rows == inspect_policy_state(restored, lambda _, db: [tuple(row) for row in _cache(db)])
    assert lab.cli("policy", "override", "add", "deny", "codex", "--duration", "1h", "--apply",
                   "--state-dir", restored, "--json").returncode == 0
    hidden = lab.cli("quota", "--state-dir", restored, *flags, "--provider", "codex", "--json")
    assert hidden.returncode == 1 and json.loads(hidden.stdout)["quotas"] == {}
    assert json.loads(hidden.stdout)["errors"]["codex"]["code"] == "delegation_denied"
    _assert_codex_wire(codex)


def test_registry_bounds_scope_rotation_ignores_bad_settings_and_never_writes_catalog(default_lab):
    lab = default_lab
    binary = _codex(lab)
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)
        key = service.route_key("codex")
        now = datetime.now(UTC)
        sample = _snapshot(now, int(now.timestamp()) + 9000, 40)

        assert service.catalog_quota(key, lambda: QuotaResult(sample), monotonic() + 3).snapshot == sample
        with state.read() as db:
            assert not _cache(db)
        for index in range(12):
            current = replace(key, entry_id=f"entry-{index}")
            quota_cache.merge(state, current, replace(sample, observed_at=(now + timedelta(seconds=index)).isoformat()))
        with state.read() as db:
            assert len(_cache(db)) == quota_cache.ROUTES_PER_PROVIDER
            assert quota_cache.load(db, current) is not None
            assert quota_cache.load(db, replace(key, entry_id="entry-0")) is None
        with state.write() as tx:
            tx.put_meta("inventory", quota_cache.cache_key(key), {"v": 1, "settings": {"bogus": PRIVATE}})
        with state.read() as db:
            assert quota_cache.load(db, key) is None
        assert not _wire(binary)
        service.stop()


@pytest.mark.parametrize("seed", [False, True])
def test_cold_cli_and_mcp_reads_leave_no_new_sidecars_or_changed_bytes(default_lab, seed):
    lab = default_lab
    agy = _agy(lab)
    flags = ("--agy-binary", agy)
    with open_state(lab.root):
        pass
    if seed:
        _refresh(lab, *flags, "--refresh-quota", "agy")
    cold = _manifest(lab.root)
    assert not any(p.suffix in (".sqlite3-wal", ".sqlite3-shm") for p in cold)
    saved = inspect_policy_state(lab.root, lambda _, db: [tuple(r) for r in _cache(db)])
    assert len(saved) == int(seed)
    assert lab.cli("policy", "show", "--state-dir", lab.root).returncode == 0
    assert _manifest(lab.root) == cold
    reference = _control(lab, *flags)["native_quota"]["agy"]
    assert _manifest(lab.root) == cold

    # serve records program probes at startup. Pin every file, including its
    # live WAL and SHM, before issuing any successful MCP reads.
    client = lab.serve(*flags, client_name="claude-code")
    live = _manifest(lab.root)
    quota = client.call("info", section="quota", refresh=False)["quotas"]["agy"]
    assert _manifest(lab.root) == live
    candidate = _row(client.call("list_delegates"), "agy")["quota"]
    assert _manifest(lab.root) == live
    for view in (reference, quota, candidate):
        assert view["freshness"] == ("fresh" if seed else "unobserved")
        assert view["observed_at"] == reference["observed_at"]
        assert view["quota_scope"] == ("shared_modeb_cache" if seed else "process_local")
    assert client.close() == 0

    def verify(_policy, db):
        assert [tuple(r) for r in _cache(db)] == saved
        assert not db.execute("""
            SELECT 1 FROM call_audit WHERE connection_id!='service_start' OR tool!='agent_program_probe'
        """).fetchone()

    inspect_policy_state(lab.root, verify)
    assert not any(p.suffix in (".sqlite3-wal", ".sqlite3-shm") for p in _manifest(lab.root))
    assert agy.with_suffix(".calls").exists() is seed
    if seed:
        assert agy.with_suffix(".calls").read_text().splitlines() == ["usage --json"]


def test_catalog_read_extends_shared_history_locally_without_replacing_it(default_lab):
    lab = default_lab
    now = datetime.now(UTC)
    reset = int(now.timestamp()) + 9000
    codex = lab.directory / "catalog-codex"
    response = {"rateLimits": {"primary": {"remainingPercent": 15, "resetsAt": reset, "windowDurationMins": 300},
                               "secondary": None}}
    _catalog_program(codex, quota=response)
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, codex), RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)
        key = service.route_key("codex")
        for seconds, left in ((610, 23), (305, 19)):
            quota_cache.merge(state, key, _snapshot(now - timedelta(seconds=seconds), reset, left))
        service.stop()

    def cache():
        return inspect_policy_state(lab.root, lambda _, db: [tuple(r) for r in _cache(db)])

    saved = cache()
    client = lab.serve("--codex-binary", codex, client_name="claude-code")
    result = client.call("info", section="agents", provider="codex", refresh=True)
    assert result["catalogs"]["codex"]["status"] == "observed", result
    wire = [json.loads(line) for line in (lab.home / ".codex" / "catalog-wire.jsonl").read_text().splitlines()]
    assert [m["method"] for m in wire] == ["initialize", "initialized", "model/list", "model/list",
                                           "account/rateLimits/read"]
    assert wire[-1] == {"id": 0, "method": "account/rateLimits/read"}
    latest = _quota(client, "codex")
    assert latest["quota_scope"] == "process_local" and latest["freshness"] == "fresh"
    row, = latest["groups"][0]["windows"]
    assert row["sample_count"] == 3 and row["rate_status"] == "estimated"
    assert row["burn_pp_per_hour"] == round(8 * 3600 / row["sample_span_seconds"], 6)
    assert result["quota"]["groups"][0]["windows"][0]["burn_pp_per_hour"] == row["burn_pp_per_hour"]
    assert client.close() == 0 and cache() == saved
    persisted = _control(lab, "--codex-binary", codex)["native_quota"]["codex"]
    assert persisted["quota_scope"] == "shared_modeb_cache" and persisted["freshness"] == "stale"
    assert persisted["groups"][0]["windows"][0]["sample_count"] == 2


def test_replacing_a_bucket_can_open_a_gap_in_the_retained_history(default_lab):
    lab = default_lab
    start = datetime.fromtimestamp(1_800_000_000, UTC)
    reset = int(start.timestamp()) + 9000
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        def observe(seconds, balance):
            instant = start + timedelta(seconds=seconds)
            writer = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                                  utc_clock=lambda: instant)
            writer._probe = lambda *_: QuotaResult(_snapshot(instant, reset, balance))
            assert writer.refresh("codex").outcome == "observed"
            writer.stop()
            reader = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                                  utc_clock=lambda: instant)
            view = reader.read_snapshot("codex")
            reader.stop()
            assert view["quota_scope"] == "shared_modeb_cache" and view["freshness"] == "fresh"
            window, = view["groups"][0]["windows"]
            assert window["remaining_percent"] == balance
            return window

        assert observe(-300, 80)["sample_count"] == 1
        assert observe(0, 79)["sample_count"] == 2
        assert observe(1800, 75)["rate_status"] == "estimated"
        # One second later the point at 1800 is replaced, leaving a gap > 30 minutes.
        window = observe(1801, 74)
        assert window["rate_status"] == "gap" and window["sample_count"] == 1
        assert window["burn_pp_per_hour"] is window["estimated_exhaustion_at"] is None
        assert observe(2101, 73)["sample_count"] == 2
        assert observe(2401, 72)["burn_pp_per_hour"] == 12
