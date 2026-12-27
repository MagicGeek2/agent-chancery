"""Cross tool, history, foreground refresh and recipient-bound notification proofs."""

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from io import BytesIO
import json
import os
from select import select
import signal
import sys
from time import monotonic
from uuid import uuid4

import pytest

from chancery.agents import quota_cache, quota_cli
from chancery.agents.quota import Group, NATIVE_SOURCES, QuotaSnapshot, Window
from chancery.agents.quota_alerts import lead
from chancery.agents.quota_service import QuotaService
from chancery.agents.routes import resolve_routes
from chancery.api.identity import CallerIdentity
from chancery.common import fingerprint
from chancery.hosts import codex, modeb_codex, modeb_watch
from chancery.hosts.codex_wire import host_context
from chancery.hosts.cli import HOOK_SETTINGS
from chancery.policy.config import parse_policy
from chancery.policy.selection import RouteBinding
from chancery.state.generation import open_state
from chancery.state.modeb_store import AdmissionKey, ReserveRequest
from tests.contract.mcp_cases import eventually
from tests.contract.test_control import _control
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.contract.test_quota_interfaces import _agy, _codex, _wire
from tests.contract.test_quota_shared import _routes, _snapshot
from tests.unit.test_modeb_hosts import _finish, _subscribe, _terminal, _wal_frames, _wal_window, state as state
from tests.unit.test_modeb_watch import ENV, _pending_ticket


def low_binary(lab):
    binary = _codex(lab)
    binary.write_text(binary.read_text().replace('"remainingPercent": 15', '"remainingPercent": 4'))
    return binary


def test_own_alert_survives_candidate_and_provider_filters_and_compact(default_lab):
    lab = default_lab
    binary = low_binary(lab)
    args = ("--codex-binary", binary)
    mcp = lab.serve(*args, client_name="codex-mcp-client")
    settings = mcp.call("info", section="policy")["notifications"]["quota_alert"]
    assert settings == {"enabled": True, "windows": ["5h", "7d"], "warn_remaining_percent": 10,
                        "pause_remaining_percent": 5}
    result = mcp.call("info", section="quota", provider="codex", refresh=True)
    alert = result["lead_quota_alert"]
    assert alert["level"] == "pause" and alert["left"] == 4 and alert["coverage"] == "cached"
    assert "quotas" in result and "task_usage" in result
    assert mcp.call("info", section="quota", provider="dsh")["lead_quota_alert"] == alert
    table = mcp.call("list_delegates")
    assert any(r["provider"] == "codex" and r["reason"] == "same_family" for r in table["excluded"])
    assert table["lead_quota_alert"] == alert
    control = _control(lab, *args)
    assert control["contract_version"] == "control-plane/1" and "lead_quota_alert" not in control
    assert alert in control["quota_alerts"]
    shared = _control(lab, *args, "--route-id", "separate", "--compact")
    other = next(a for a in shared["quota_alerts"] if a["provider"] == "codex")
    assert other["level"] == "pause" and other["event_id"] == alert["event_id"]
    run = lab.cli("quota", "--provider", "codex", "--json", "--compact", "--state-dir", lab.root, *args,
                  env={"CODEX_THREAD_ID": str(uuid4())})
    assert run.returncode == 0, run.stderr
    payload = json.loads(run.stdout)
    assert payload["lead_quota_alert"] == payload["quota_alerts"][0]
    assert payload["lead_quota_alert"]["event_id"] == alert["event_id"]


def test_agy_requires_exact_current_model(default_lab):
    lab = default_lab
    mcp = lab.serve("--agy-binary", _agy(lab), client_name="antigravity-client")
    def alert(**opts):
        return mcp.call("info", section="quota", provider="agy", **opts)["lead_quota_alert"]

    assert alert(refresh=True)["reason"] == "unknown_scope"
    assert alert(caller_model="gemini-4-neon-high")["level"] == "pause"
    assert alert(caller_model="claude-opus-5-5")["level"] == "ok"
    assert alert(caller_model="gemini-unspecified")["reason"] == "unknown_scope"
    cli = lab.cli("control", "--json", "--compact", "--state-dir", lab.root,
                  "--agy-binary", lab.directory / "quota-agy", "--caller-model", "claude-opus-5-5",
                  env={"ANTIGRAVITY_CONVERSATION_ID": "lead"})
    assert cli.returncode == 0 and json.loads(cli.stdout)["lead_quota_alert"]["level"] == "ok"
    assert mcp.call("list_delegates", caller_model="claude-opus-5-5")["lead_quota_alert"]["quota_group"] == "claude_gpt"


def test_transition_ids_binding_recovery_and_no_read_writes(default_lab):
    lab = default_lab
    now = datetime.now(UTC)
    reset = int(now.timestamp()) + 800
    rules = b"""schema=1
[delegation.subscriptions.me]
provider="codex"
plan="pro"
billing_model="subscription"
account_scope="first"
"""
    policy = parse_policy(rules)
    other = parse_policy(rules.replace(b"first", b"other"))
    caller = CallerIdentity("codex", "handshake")
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, _codex(lab)), RouteBinding(), env=lab.env, state=state, utc_clock=lambda: now)
        key = service.route_key("codex")
        def read(active=policy):
            with state.read() as db:
                return lead(service, active, db, caller)

        def write(left, cycle=reset, active=policy):
            nonlocal now
            now += timedelta(seconds=1)
            quota_cache.merge(state, key, _snapshot(now, cycle, left), policy=active)
            return read(active)

        assert write(50)["level"] == "unknown"
        warn = write(10)
        assert warn["level"] == "warn" and write(7)["event_id"] == warn["event_id"]
        pause = write(5)
        assert pause["level"] == "pause" and warn["event_id"] != pause["event_id"]
        assert write(2)["event_id"] == pause["event_id"]
        assert write(2, reset + 80)["event_id"] != pause["event_id"]
        write(80)
        with state.read() as db:
            raw, = db.execute("SELECT value FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()
            assert len(raw.encode()) < 65536
            row = json.loads(raw)["settings"]["alerts"]["default/5h"]
            assert row["level"] == "ok" and row["event_id"] != pause["event_id"]
        latest = write(4)
        assert latest["event_id"] != pause["event_id"]
        began = _wal_window(state)
        assert read() == read() == latest
        assert read(other)["reason"] == "binding_changed"
        assert not began and _wal_frames(state) == 0
        rebound = write(4, active=other)
        assert rebound["binding_generation"] > latest["binding_generation"]
        assert rebound["event_id"] != latest["event_id"]
        quota_cache.merge(state, key, _snapshot(now, reset, 0), policy=other)
        assert read(other)["level"] == "unknown"


def test_watch_ndjson_cooldown_and_sigint(default_lab):
    lab = default_lab
    binary = low_binary(lab)
    with open_state(lab.root):
        pass
    args = ("quota", "--watch", "--provider", "codex", "--codex-binary", binary, "--state-dir", lab.root)
    result = lab.cli(*args, "--max-rounds", "3", "--interval", ".01")
    assert result.returncode == 0, result.stderr
    line, = result.stdout.splitlines()
    event = json.loads(line)
    assert len(line.encode()) < 1024 and event["coverage"] == "monitoring"
    assert event["level"] == "pause" and event["action"] == "save_checkpoint_and_pause"
    bounded = quota_cli._watch_line(event | {"route_id": "路" * 1024})
    assert len(bounded.encode()) < 1024 and json.loads(bounded)["event_id"] == event["event_id"]
    peer = lab.start(lab.command, *args, text=True)
    assert select([peer.stdout], [], [], 6)[0]
    assert json.loads(peer.stdout.readline())["event_id"] == event["event_id"]
    peer.send_signal(signal.SIGINT)
    assert peer.wait(timeout=5) == 0 and not peer.stderr.read()
    assert len(_wire(binary)) == 3


@pytest.mark.parametrize("stop", ["denied", "generation", "cancelled"])
def test_watch_rechecks_fences_before_emitting(default_lab, monkeypatch, capsys, stop):
    lab = default_lab
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, low_binary(lab)), RouteBinding(), state=state, env=lab.env)
        generation = state.generation
        calls = []
        def change(provider, *, expected):
            calls.append(provider)
            if stop == "cancelled":
                raise KeyboardInterrupt
            if stop == "generation":
                state.generation = object()
            else:
                monkeypatch.setattr(service, "allowed", lambda *_: False)

        monkeypatch.setattr(service, "watch_refresh", change)
        try:
            assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=2) == 0
        finally:
            state.generation = generation
        assert service._closing and calls == ["codex"] and not capsys.readouterr().out


@pytest.mark.parametrize("expires", [False, True])
def test_watch_frame_reads_recipient_outside_claim(state, monkeypatch, expires):
    op = state.admission_store.reserve(ReserveRequest(
        AdmissionKey("dsh", "dispatch", "alert", fingerprint("alert"), 1), "workspace", "project", "alert",
    )).ref
    op = _finish(state, op, "alert", answer=None)
    ticket = _pending_ticket(state, op, "kimi")
    routes = resolve_routes({"kimi_binary": sys.executable})
    service = QuotaService(routes, RouteBinding(), state=state)
    meter = QuotaSnapshot(NATIVE_SOURCES["kimi"], datetime.now(UTC).isoformat(),
                          (Group("default", (Window("7d", 10080, 7),), False),))
    quota_cache.merge(state, service.route_key("kimi"), meter)
    write, snapshot = state.write, service.read_snapshot
    calls = []
    active = False

    @contextmanager
    def guarded(**kw):
        nonlocal active
        with write(**kw) as tx:
            active = True
            try:
                yield tx
            finally:
                active = False

    def read(provider, *args, **kw):
        assert not active and provider == "kimi" and not args
        if calls and expires:
            service.utc_clock = lambda: datetime.now(UTC) + timedelta(minutes=6)
        calls.append(provider)
        return snapshot(provider, *args, **kw)

    monkeypatch.setattr(state, "write", guarded)
    monkeypatch.setattr(service, "read_snapshot", read)
    token = HOOK_SETTINGS.set({"quota_service": service})
    out = BytesIO()
    try:
        assert modeb_watch.run(state, ticket, "proof", out, started=monotonic(), environ=ENV) == 0
    finally:
        HOOK_SETTINGS.reset(token)
    body = json.loads(out.getvalue())
    assert calls == ["kimi", "kimi"] and len(out.getvalue()) <= 1024
    assert body["ref"]["task_id"] == op.task_id and body["event"] == "completed"
    if expires:
        assert "quota_alert" not in body
    else:
        assert body["quota_alert"] == {"level": "warn", "action": "prepare_checkpoint", "window": "7d", "left": 7}


def test_two_watchers_share_inflight_lease_and_stop_on_revoke(default_lab):
    lab = default_lab
    binary = _codex(lab, mode="gate")
    with open_state(lab.root):
        pass
    args = ("quota", "--watch", "--state-dir", lab.root, "--provider", "codex", "--codex-binary", binary,
            "--interval", ".05", "--route-id", "lead")
    first = lab.start(lab.command, *args, text=True)
    try:
        eventually(lambda: _wire(binary), lambda frames: len(frames) == 3, timeout=4)
        second = lab.cli(*args, "--max-rounds", "2", timeout=4)
        assert second.returncode == 0 and second.stdout == ""
        assert len(_wire(binary)) == 3
        publish_fixture_policy(lab.root, b'schema=1\n[delegation]\ndeny=["codex"]\n')
    finally:
        (lab.directory / "release-quota").touch()
    assert first.communicate(timeout=6) == ("", "") and first.returncode == 0
    with open_state(lab.root) as state, state.read() as db:
        assert not db.execute("SELECT 1 FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()


def test_codex_recipient_and_stop_marker_stay_bound(state):
    thread = str(uuid4())
    context = fingerprint(host_context(os.environ))
    _subscribe(state, _terminal(state, "codex-alert", answer=None), thread, context)
    settings = {"codex_binary": sys.executable}
    service = QuotaService(resolve_routes(settings), RouteBinding(), state=state)
    now = datetime.now(UTC)
    quota_cache.merge(state, service.route_key("codex"), _snapshot(now, int(now.timestamp()) + 500, 2))
    out = BytesIO()
    token = HOOK_SETTINGS.set(settings)
    try:
        for event in ("UserPromptSubmit", "Stop"):
            codex.hook(state.root, {"hook_event_name": event, "session_id": thread, "turn_id": "host-turn",
                                    "stop_hook_active": False}, out)
    finally:
        HOOK_SETTINGS.reset(token)
    body = json.loads(out.getvalue())
    assert body["quota_alert"] == {"level": "pause", "action": "save_checkpoint_and_pause", "left": 2, "window": "5h"}
    identifier = json.loads(body["reason"].split("wait ", 1)[1])["notification_id"]
    assert body["reason"] == modeb_codex._queue_marker(identifier)


def test_stateless_watch_and_state_root_replacement(default_lab):
    lab = default_lab
    binary = low_binary(lab)
    args = ("quota", "--provider", "codex", "--codex-binary", binary, "--watch", "--interval", ".1")
    once = lab.cli(*args, "--max-rounds", "2")
    assert once.returncode == 0 and json.loads(once.stdout)["level"] == "pause"
    assert not lab.root.exists()
    replacement = lab.directory / "replacement"
    with open_state(lab.root), open_state(replacement):
        pass
    peer = lab.start(lab.command, *args, "--state-dir", lab.root, text=True)
    assert select([peer.stdout], [], [], 6)[0]
    assert json.loads(peer.stdout.readline())["coverage"] == "monitoring"
    lab.root.rename(lab.directory / "previous")
    replacement.rename(lab.root)
    assert peer.communicate(timeout=5) == ("", "") and peer.returncode == 0
    assert len(_wire(binary)) == 6
    with open_state(lab.root) as state, state.read() as db:
        assert not db.execute("SELECT 1 FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()


def _meter(lab, left, *, other=88, plan="pro", mode="ok"):
    binary = _codex(lab, mode=mode)
    source = binary.read_text().replace('"remainingPercent": 15', f'"remainingPercent": {left}')
    source = source.replace('"planType": PRIVATE', f'"planType": "{plan}"')
    if other is not None:
        source = source.replace('"secondary": None', '"secondary": {"windowDurationMins": 10080, '
                                f'"remainingPercent": {other}' + '}')
    binary.write_text(source)
    with open_state(lab.root):
        pass
    return binary


def _watch_once(lab, binary, *options, env=None):
    result = lab.cli("quota", "--watch", "--max-rounds", "1", "--state-dir", lab.root,
                     "--provider", "codex", "--codex-binary", binary, *options, env=env, timeout=18)
    assert result.returncode == 0, result.stderr
    return [json.loads(line) for line in result.stdout.splitlines()]


def test_r1_wrong_codex_home_never_becomes_lead(default_lab):
    lab = default_lab
    binary = _meter(lab, 88)
    other = lab.directory / "other-codex"
    other.mkdir()
    flags = ("--codex-binary", binary, "--codex-home", other)
    mcp = lab.serve(*flags, client_name="codex-mcp-client")
    info = mcp.call("info", section="quota", provider="codex", refresh=True)
    assert info["quotas"]["codex"]["freshness"] == "fresh"
    cli = lab.cli("quota", "--provider", "codex", "--state-dir", lab.root, "--json", *flags,
                  env={"CODEX_THREAD_ID": str(uuid4())})
    assert cli.returncode == 0, cli.stderr
    assert json.loads(cli.stdout)["quota_alerts"][0]["level"] == "ok"
    for result in (info, mcp.call("list_delegates"), json.loads(cli.stdout)):
        alert = result["lead_quota_alert"]
        assert (alert["level"], alert["action"], alert["reason"]) == ("unknown", "refresh_quota", "unknown_scope")
    assert not _watch_once(lab, binary, "--codex-home", other)


@pytest.mark.parametrize("conflict", ["plan_conflict", "ambiguous_binding", "multiple_pool_owners"])
def test_r1_conflicts_suppress_durable_transitions(default_lab, conflict):
    lab = default_lab
    binary = _meter(lab, 2)
    sub = 'provider="codex"\nplan="pro"\naccount_scope="shared"\nbilling_model="subscription"\n'
    policy = "schema=1\n[delegation.subscriptions.a]\n" + sub
    if conflict == "plan_conflict":
        policy = policy.replace('"pro"', '"plus"')
    else:
        policy += "[delegation.subscriptions.b]\n" + sub
        if conflict == "multiple_pool_owners":
            policy += 'route_id="other"\n'
    publish_fixture_policy(lab.root, policy.encode())
    assert not _watch_once(lab, binary)
    with open_state(lab.root) as state, state.read() as db:
        raw, = db.execute("SELECT value FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()
        assert json.loads(raw)["settings"]["alerts"] == {}
    mcp = lab.serve("--codex-binary", binary, client_name="codex-mcp-client")
    for result in (mcp.call("info", section="quota"), mcp.call("list_delegates")):
        alert = result["lead_quota_alert"]
        assert alert["level"] == "unknown" and alert["reason"] == conflict


def test_r1_cold_quota_real_cli_no_writes_and_independent_lead(default_lab):
    from tests.contract.test_policy_impact import _manifest

    lab = default_lab
    binary = _meter(lab, 2)
    args = ("quota", "--json", "--state-dir", lab.root, "--codex-binary", binary)
    env = {"CODEX_THREAD_ID": str(uuid4())}
    before = _manifest(lab.root)
    result = lab.cli(*args, "--provider", "codex", env=env)
    assert result.returncode == 0 and json.loads(result.stdout)["lead_quota_alert"]["level"] == "unknown"
    assert _manifest(lab.root) == before and not _wire(binary)
    refreshed = lab.cli(*args, "--provider", "codex", "--refresh", env=env)
    expected = json.loads(refreshed.stdout)["lead_quota_alert"]
    assert expected["level"] == "pause" and len(_wire(binary)) == 3
    with open_state(lab.root) as state:
        began = _wal_window(state)
        before = _manifest(lab.root)
        for provider, extra in (("codex", ()), ("dsh", ("--cached",))):
            result = lab.cli(*args, "--provider", provider, *extra, env=env)
            assert result.returncode == 0, result.stderr
            body = json.loads(result.stdout)
            assert list(body["quotas"]) == [provider] and body["lead_quota_alert"] == expected
            assert not began and _wal_frames(state) == 0 and _manifest(lab.root) == before
    assert len(_wire(binary)) == 3


def test_r1_agy_watch_filters_before_emission(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    binary = _agy(lab)
    for model in ("claude-opus-5-5", "unmapped", None, "gemini-4-neon-high"):
        args = ("--caller-model", model) if model else ()
        run = lab.cli("quota", "--watch", "--state-dir", lab.root, "--max-rounds", "1",
                      "--provider", "agy", "--agy-binary", binary, *args)
        assert run.returncode == 0, run.stderr
        if model == "gemini-4-neon-high":
            assert json.loads(run.stdout)["quota_group"] == "gemini"
        else:
            assert run.stdout == ""


def test_r1_each_event_rechecks_authority(default_lab, monkeypatch):
    lab = default_lab
    binary = _meter(lab, 2, other=3)
    lines = []
    def emit(line, **kwargs):
        lines.append(json.loads(line))
        if len(lines) == 1:
            publish_fixture_policy(lab.root, b'schema=1\n[delegation]\ndeny=["codex"]\n')

    monkeypatch.setattr(quota_cli, "print", emit, raising=False)
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)
        assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=1) == 0
        with state.read() as db:
            raw, = db.execute("SELECT value FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()
            assert len(json.loads(raw)["settings"]["alerts"]) == 2
    assert len(lines) == 1 and lines[0]["level"] == "pause"


def test_r1_threshold_and_window_changes_rebuild_transitions(default_lab):
    lab = default_lab
    binary = _meter(lab, 7)
    original, = _watch_once(lab, binary)
    assert original["level"] == "warn"
    policy = b"schema=1\n[notifications.quota_alert]\nwarn_remaining_percent=12\npause_remaining_percent=8\n"
    publish_fixture_policy(lab.root, policy)
    changed, = _watch_once(lab, binary)
    assert changed["level"] == "pause" and changed["event_id"] != original["event_id"]
    publish_fixture_policy(lab.root, policy + b'windows=["5h"]\n')
    again, = _watch_once(lab, binary)
    assert again["level"] == "pause" and again["event_id"] != changed["event_id"]
    assert len(_wire(binary)) == 9


@pytest.mark.parametrize("field", ["ordinary_usage_allowed", "spend_control_reached"])
def test_r1_account_veto_blocks_recovery(default_lab, field):
    from dataclasses import replace
    from chancery.agents.quota_alerts import pools

    lab = default_lab
    binary = _meter(lab, 2)
    policy = parse_policy(b"schema=1")
    now = datetime.now(UTC)
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
        key = service.route_key("codex")
        for index, value in enumerate((2, 90, 95)):
            now += timedelta(seconds=1)
            groups = (Group("default", (Window("primary", 300, value), Window("secondary", 10080, 95)), True),)
            snap = QuotaSnapshot(NATIVE_SOURCES["codex"], now.isoformat(), groups)
            if index == 1:
                snap = replace(snap, **{field: field == "spend_control_reached"})
            quota_cache.merge(state, key, snap, policy=policy)
            with state.read() as db:
                events = []
                alert, = pools(service, policy, db, ("codex",), events=events)
                assert alert["level"] == "pause" and events and all(e["level"] == "pause" for e in events)
                if index:
                    assert alert["window"] == "account" and alert["left"] is None


@pytest.mark.parametrize("case", ["missing", "auth", "timeout"])
def test_r1_shared_attempt_cooldown_across_processes(default_lab, case):
    lab = default_lab
    binary = _meter(lab, 8, other=None, mode="ok" if case == "missing" else case)
    publish_fixture_policy(lab.root, b'schema=1\n[notifications.quota_alert]\nwindows=["7d"]\n')
    for _ in range(2):
        assert not _watch_once(lab, binary)
    assert len(_wire(binary)) == 3
    with open_state(lab.root) as state, state.read() as db:
        audit, = db.execute("SELECT output_json FROM call_audit WHERE tool='quota_probe'").fetchall()
        outcome = json.loads(audit[0])
        if case == "missing":
            assert outcome["code"] == "observed"
        else:
            assert outcome["reason"] == ("rpc_timeout" if case == "timeout" else "auth_required")


def test_r1_missing_root_between_generations(default_lab):
    lab = default_lab
    binary = _meter(lab, 2)
    child = lab.start(lab.command, "quota", "--watch", "--state-dir", lab.root, "--provider", "codex",
                      "--codex-binary", binary, "--interval", ".1", text=True)
    assert select([child.stdout], [], [], 6)[0]
    assert json.loads(child.stdout.readline())["level"] == "pause"
    lab.root.rename(lab.directory / "moved")
    assert child.communicate(timeout=4) == ("", "") and child.returncode == 0
    assert not lab.root.exists()


def test_r1_each_provider_rechecks_authority(default_lab, monkeypatch):
    lab = default_lab
    binary = _meter(lab, 2)
    calls = []
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env)
        def revoke(provider, *, expected):
            calls.append(provider)
            publish_fixture_policy(lab.root, b'schema=1\n[delegation]\ndeny=["kimi"]\n')

        monkeypatch.setattr(service, "watch_refresh", revoke)
        assert quota_cli._watch(service, ("codex", "kimi"), state, interval=.01, max_rounds=1) == 0
    assert calls == ["codex"]


def test_r1_expiry_during_first_flush_drops_second_event(default_lab, monkeypatch):
    lab = default_lab
    binary = _meter(lab, 2, other=3)
    lines = []
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)
        def expire(line, **kwargs):
            lines.append(json.loads(line))
            service.utc_clock = lambda: datetime.now(UTC) + timedelta(seconds=301)

        monkeypatch.setattr(quota_cli, "print", expire, raising=False)
        assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=1) == 0
    assert len(lines) == 1 and lines[0]["level"] == "pause"


_ACCOUNT_A = b"""schema=1
[delegation.subscriptions.me]
provider="codex"
plan="pro"
billing_model="subscription"
account_scope="account-a"
"""
_ACCOUNT_B = _ACCOUNT_A.replace(b"account-a", b"account-b")


def _dual(now, *, left=95, reset=None, **controls):
    short = Window("primary", 300, left, reset, "scheduled" if reset else "unknown")
    long = Window("secondary", 10080, 95)
    return QuotaSnapshot(NATIVE_SOURCES["codex"], now.isoformat(), (Group("default", (short, long), True),),
                         **controls)


@pytest.mark.parametrize("switch", ["account", "restore", "roundtrip"])
def test_r2_veto_never_crosses_generation(default_lab, monkeypatch, capsys, switch):
    from chancery.agents.quota import QuotaResult
    from tests.contract.test_modeb_cutover import cli

    lab = default_lab
    now = datetime.now(UTC)
    routes = _routes(lab, _meter(lab, 95))
    publish_fixture_policy(lab.root, _ACCOUNT_A)
    caller = CallerIdentity("codex", "session")
    policy = parse_policy(_ACCOUNT_A)
    with open_state(lab.root) as state:
        warm = QuotaService(routes, RouteBinding(), env=lab.env, state=state, utc_clock=lambda: now)
        key = warm.route_key("codex")
        monkeypatch.setattr(warm, "_probe", lambda *_: QuotaResult(_dual(now, ordinary_usage_allowed=False)))
        assert warm.refresh("codex")
        with state.read() as db:
            assert lead(warm, policy, db, caller)["window"] == "account"
        if switch != "restore":
            now += timedelta(seconds=1)
            quota_cache.merge(state, key, _dual(now), policy=parse_policy(_ACCOUNT_B))
            if switch == "roundtrip":
                now += timedelta(seconds=1)
                quota_cache.merge(state, key, _dual(now), policy=policy)
            else:
                policy = parse_policy(_ACCOUNT_B)
            with state.read() as db:
                alert = lead(warm, policy, db, caller)
                assert alert["level"] == "ok" and "event_id" not in alert
                assert alert["binding_generation"] == (3 if switch == "roundtrip" else 2)
    root = lab.root
    if switch == "restore":
        archive = cli(capsys, "state", "backup", "--state-dir", root)["backup"]
        root = lab.directory / "restored"
        cli(capsys, "state", "restore", "--state-dir", root, "--backup", archive)
    with open_state(root) as state:
        if switch == "restore":
            now += timedelta(seconds=1)
            quota_cache.merge(state, key, _dual(now), policy=policy)
        cold = QuotaService(routes, RouteBinding(), env=lab.env, state=state, utc_clock=lambda: now)
        with state.read() as db:
            alert = lead(cold, policy, db, caller)
            assert alert["level"] == "ok" and alert["binding_generation"] >= 2
            assert alert["install_epoch"] == (2 if switch == "restore" else 1)
            raw, = db.execute("SELECT value FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()
            rows = json.loads(raw)["settings"]["alerts"]
            assert set(rows) == {"default/5h", "default/7d"}
            assert all(r["level"] == "ok" and "event_id" not in r for r in rows.values())


@pytest.mark.parametrize("switch", ["lease", "before_probe", "in_flight"])
def test_r2_watch_fences_original_binding(default_lab, monkeypatch, capsys, switch):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    binary = _meter(lab, 2)
    publish_fixture_policy(lab.root, _ACCOUNT_A)
    probes = []
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), env=lab.env, state=state)
        acquire, take = state.leases.try_acquire, service._take

        def acquiring(kind, key, **kwargs):
            lease = acquire(kind, key, **kwargs)
            if switch == "lease" and kind == "host" and key.startswith("quota-refresh:"):
                publish_fixture_policy(lab.root, _ACCOUNT_B)
            return lease

        def taking(*args, **kwargs):
            ready = take(*args, **kwargs)
            if switch == "before_probe":
                publish_fixture_policy(lab.root, _ACCOUNT_B)
            return ready

        def probe(*_):
            probes.append("codex")
            if switch == "in_flight":
                publish_fixture_policy(lab.root, _ACCOUNT_B)
            return QuotaResult(_dual(datetime.now(UTC), left=2))

        monkeypatch.setattr(state.leases, "try_acquire", acquiring)
        monkeypatch.setattr(service, "_take", taking)
        monkeypatch.setattr(service, "_probe", probe)
        assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=2) == 0
        assert probes == (["codex"] if switch == "in_flight" else [])
        assert not capsys.readouterr().out and not service._entries
        with state.read() as db:
            assert not db.execute("SELECT k FROM state_meta WHERE k GLOB 'probe/q*'").fetchall()


@pytest.mark.parametrize("change,window", [(b"warn_remaining_percent=6\npause_remaining_percent=4", "5h"),
                                           (b'windows=["7d"]', "7d")])
def test_r2_watch_recovers_on_policy_relaxation(default_lab, change, window):
    lab = default_lab
    binary = _meter(lab, 7)
    warning, = _watch_once(lab, binary)
    assert warning["level"] == "warn"
    publish_fixture_policy(lab.root, b"schema=1\n[notifications.quota_alert]\n" + change + b"\n")
    recovered, = _watch_once(lab, binary)
    assert recovered["level"] == "ok" and recovered["action"] == "none" and recovered["window"] == window
    assert recovered["event_id"] != warning["event_id"]
    assert _watch_once(lab, binary) == [recovered] and len(_wire(binary)) == 6


def test_r2_watch_refreshes_at_single_window_reset(default_lab, monkeypatch):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    now = datetime.now(UTC).replace(microsecond=0)
    reset = int(now.timestamp()) + 5
    probes = []
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, _codex(lab)), RouteBinding(), env=lab.env, state=state, utc_clock=lambda: now)
        def probe(*_):
            probes.append(now)
            return QuotaResult(_dual(now, left=2, reset=reset if len(probes) == 1 else reset + 300))

        monkeypatch.setattr(service, "_probe", probe)
        assert service.watch_refresh("codex")
        now += timedelta(seconds=4)
        assert service.watch_refresh("codex") is None
        now += timedelta(seconds=1)
        assert service.watch_refresh("codex")
        assert len(probes) == 2


def test_r2_expired_only_cools_across_processes(default_lab):
    lab = default_lab
    binary = _meter(lab, 2, other=None)
    binary.write_text(binary.read_text().replace('"windowDurationMins": 300', '"windowDurationMins": 300, "resetsAt": 1'))
    for host in ("codex-user", "agy-user", "kimi-user"):
        assert not _watch_once(lab, binary, "--route-id", host)
    assert len(_wire(binary)) == 3
    with open_state(lab.root) as state, state.read() as db:
        assert db.execute("SELECT k FROM state_meta WHERE k GLOB 'probe/qwatch-*'").fetchone()


def test_r2_stateless_veto_transition_survives_omission(default_lab, monkeypatch, capsys):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    now, elapsed = datetime.now(UTC), 0
    reset = int(now.timestamp()) + 1200
    controls = iter([False, None, False])
    service = QuotaService(_routes(lab, _codex(lab)), RouteBinding(), env=lab.env, utc_clock=lambda: now,
                           monotonic_clock=lambda: elapsed)
    policy = parse_policy(b"schema=1")
    def probe(*_):
        return QuotaResult(_dual(now, reset=reset, ordinary_usage_allowed=next(controls)))

    monkeypatch.setattr(service, "_probe", probe)
    ids = []
    def step(_):
        nonlocal now, elapsed
        alert = lead(service, policy, None, CallerIdentity("codex", "session"))
        assert alert["level"] == "pause" and alert["window"] == "account"
        ids.append(alert["event_id"])
        elapsed += 301
        now += timedelta(seconds=301)

    monkeypatch.setattr(quota_cli, "monotonic", lambda: elapsed)
    monkeypatch.setattr(quota_cli, "sleep", step)
    assert quota_cli._watch(service, ("codex",), None, interval=.01, max_rounds=3) == 0
    step(0)
    event, = capsys.readouterr().out.splitlines()
    assert ids == [json.loads(event)["event_id"]] * 3


def test_r3_catalog_veto_follows_new_binding_only(default_lab):
    from tests.contract.test_v026_catalogs import _catalog_program
    from tests.contract.test_w3b_history import _admission

    lab = default_lab
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary, quota={})
    binary.write_text(binary.read_text().replace('reply["result"] = {}',
                                                 'reply["result"] = json.loads((home / "meter").read_text())'))
    meter = lab.home / ".codex" / "meter"
    meter.parent.mkdir(exist_ok=True)
    flags = ("--codex-binary", binary)
    client = lab.serve(*flags, client_name="codex-mcp-client")

    def refresh(left, **controls):
        meter.write_text(json.dumps({"rateLimits": {
            "primary": {"remainingPercent": left, "windowDurationMins": 300},
            "secondary": {"remainingPercent": 90, "windowDurationMins": 10080}}, **controls}))
        result = lab.cli("quota", "--provider", "codex", "--state-dir", lab.root, *flags, "--refresh", "--json")
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)["quota_alerts"][0]

    def read():
        view = client.call("info", section="quota", provider="codex", refresh=False)
        return view["quotas"]["codex"], view["lead_quota_alert"]

    publish_fixture_policy(lab.root, _ACCOUNT_A)
    assert refresh(85, ordinaryUsageAllowed=True)["binding_generation"] == 1
    assert read()[0]["ordinary_usage_allowed"] is True
    publish_fixture_policy(lab.root, _ACCOUNT_B + b'[delegation.same_family]\nallow=["codex"]\n')
    assert read()[0]["freshness"] == "unobserved"
    meter.write_text(json.dumps({"ordinaryUsageAllowed": False, "rateLimits": {
        "primary": {"remainingPercent": 80, "windowDurationMins": 300}, "secondary": None}}))
    catalog = client.call("info", section="agents", provider="codex", refresh=True)
    assert catalog["catalogs"]["codex"]["status"] == "observed", catalog["catalogs"]["codex"]
    local, alert = read()
    assert local["quota_scope"] == "process_local" and local["ordinary_usage_allowed"] is False
    assert alert["level"] == "pause" and alert["window"] == "account"
    assert refresh(90)["binding_generation"] == 2
    shared, alert = read()
    assert shared["quota_scope"] == "shared_modeb_cache" and shared["ordinary_usage_allowed"] is False
    assert shared["groups"][0]["windows"][0]["remaining_percent"] == 90
    assert _admission(shared, datetime.now(UTC).timestamp()) == ("blocked", "native_block")
    assert alert["level"] == "pause" and alert["binding_generation"] == 2
    publish_fixture_policy(lab.root, _ACCOUNT_A)
    assert refresh(95)["binding_generation"] == 3
    assert read()[1]["level"] == "ok"


@pytest.mark.parametrize("initial", [True, False])
@pytest.mark.parametrize("stage", ["lease", "before_probe", "probe", "write", "output"])
def test_r3_watch_rejects_account_roundtrip(default_lab, monkeypatch, capsys, initial, stage):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    now = datetime.now(UTC)
    binary = _meter(lab, 2)
    publish_fixture_policy(lab.root, _ACCOUNT_A)
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
        key = service.route_key("codex")
        if initial:
            quota_cache.merge(state, key, _dual(now - timedelta(seconds=310)), policy=parse_policy(_ACCOUNT_A))
        probes = []
        committed = []
        merge, take = quota_cache.merge, service._take

        def head():
            with state.read() as db:
                return db.execute("SELECT value FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()[0]

        def switch():
            with open_state(lab.root) as peer:
                for rules in (_ACCOUNT_B, _ACCOUNT_A):
                    if stage != "write":  # During publication the policy lease is held.
                        publish_fixture_policy(lab.root, rules)
                    merge(peer, key, _dual(datetime.now(UTC), left=4 if stage == "output" else 90),
                          policy=parse_policy(rules))
            committed.append(head())

        def taking(*args, **kwargs):
            ready = take(*args, **kwargs)
            if stage == "before_probe":
                switch()
            return ready

        def writing(*args, **kwargs):
            if stage == "write":
                switch()
            return merge(*args, **kwargs)

        acquire = state.leases.try_acquire
        def acquiring(kind, name, **kw):
            lease = acquire(kind, name, **kw)
            if stage == "lease" and kind == "host" and name.startswith("quota-refresh:"):
                switch()
            return lease

        def probe(*_):
            nonlocal now
            probes.append(True)
            if stage == "probe":
                switch()
            now = datetime.now(UTC)
            return QuotaResult(_dual(now, left=2))

        refresh = service.watch_refresh
        def monitor(*args, **kwargs):
            nonlocal now
            response = refresh(*args, **kwargs)
            if stage == "output":
                switch()
                now = datetime.now(UTC)
            return response

        monkeypatch.setattr(state.leases, "try_acquire", acquiring)
        monkeypatch.setattr(service, "_probe", probe)
        monkeypatch.setattr(service, "_take", taking)
        monkeypatch.setattr(quota_cache, "merge", writing)
        monkeypatch.setattr(service, "watch_refresh", monitor)
        assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=2) == 0
        assert not capsys.readouterr().out and probes == ([] if stage in ("lease", "before_probe") else [True])
        assert committed == [head()]
        data = json.loads(head())["settings"]
        assert data["binding_generation"] == (3 if initial or stage == "output" else 2)
        assert data["alerts"]["default/5h"]["level"] == ("pause" if stage == "output" else "ok")


def test_r3_pending_recovery_survives_window_removal(default_lab, monkeypatch, capsys):
    from dataclasses import replace
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    start = datetime.now(UTC)
    binary = _meter(lab, 7)
    probes = []
    with open_state(lab.root) as state:
        for offset in (0, 301, 332):
            now = start + timedelta(seconds=offset)
            if offset == 332:
                publish_fixture_policy(lab.root, b'schema=1\n[notifications.quota_alert]\nwindows=["7d"]\n')
            service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
            def probe(*_):
                probes.append(offset)
                sample = _dual(now, left=7 if not offset else 85)
                short, long = sample.groups[0].windows
                windows = (short,) if offset == 301 else (short, replace(long, remaining_percent=90))
                return QuotaResult(replace(sample, groups=(Group("default", windows, len(windows) == 2),)))

            monkeypatch.setattr(service, "_probe", probe)
            assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=2) == 0
            events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
            levels = {0: [("warn", "5h")], 301: [], 332: [("ok", "7d")]}
            assert [(e["level"], e["window"]) for e in events] == levels[offset]
        assert probes == [0, 301, 332]


def test_r3_clock_reversal_shares_attempt_cooldown(default_lab, monkeypatch, capsys):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    routes = _routes(lab, _meter(lab, 2))
    start = datetime.now(UTC)
    probes = []
    with open_state(lab.root) as state:
        key = QuotaService(routes, RouteBinding(), state=state, env=lab.env).route_key("codex")
        quota_cache.merge(state, key, _dual(start + timedelta(seconds=60)))
    for offset in (0, 1, 2, 29, 30):
        now = start + timedelta(seconds=offset)
        with open_state(lab.root) as state:
            service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
            def probe(*_):
                probes.append(offset)
                return QuotaResult(_dual(now, left=2))

            monkeypatch.setattr(service, "_probe", probe)
            assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=1) == 0
            assert not capsys.readouterr().out
            with state.read() as db:
                record, = db.execute("SELECT value FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()
                assert json.loads(record)["settings"]["diagnostic"] == "clock_reversed"
    assert probes == [0, 30]


def test_r3_catalog_precedes_first_refresh_after_restore(default_lab, capsys):
    from chancery.agents.quota import QuotaResult
    from tests.contract.test_modeb_cutover import cli

    lab = default_lab
    now = datetime.now(UTC)
    routes = _routes(lab, _meter(lab, 90))
    publish_fixture_policy(lab.root, _ACCOUNT_A)
    with open_state(lab.root) as original:
        key = QuotaService(routes, RouteBinding(), state=original, env=lab.env).route_key("codex")
        quota_cache.merge(original, key, _dual(now, ordinary_usage_allowed=True), policy=parse_policy(_ACCOUNT_A))
    archive = cli(capsys, "state", "backup", "--state-dir", lab.root)["backup"]
    root = lab.directory / "restored"
    cli(capsys, "state", "restore", "--state-dir", root, "--backup", archive)
    publish_fixture_policy(root, _ACCOUNT_B)
    with open_state(root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
        now += timedelta(seconds=1)
        deny = QuotaResult(_dual(now, spend_control_reached=True))
        assert service.catalog_quota(key, lambda: deny, float("inf"))
        assert service.read_snapshot("codex")["spend_control_reached"] is True
        now += timedelta(seconds=1)
        quota_cache.merge(state, key, _dual(now), policy=parse_policy(_ACCOUNT_B))
        assert service.read_snapshot("codex")["spend_control_reached"] is True


@pytest.mark.parametrize("options", [(), ("--cached",), ("--compact",), ("--cached", "--compact")])
def test_r4_budget_fallback_never_reads_old_native_account(default_lab, options):
    lab = default_lab
    binary = _meter(lab, 2)
    publish_fixture_policy(lab.root, _ACCOUNT_A)
    with open_state(lab.root) as state:
        key = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env).route_key("codex")
        quota_cache.merge(state, key, _dual(datetime.now(UTC), left=2, ordinary_usage_allowed=False),
                          policy=parse_policy(_ACCOUNT_A))
    publish_fixture_policy(lab.root, _ACCOUNT_B + b'[delegation.budget.codex]\nmax_runs_5h=100\n')
    response = lab.cli("quota", "--provider", "codex", "--state-dir", lab.root, "--codex-binary", binary,
                       "--json", *options)
    assert response.returncode == 0, response.stderr
    body = json.loads(response.stdout)
    assert body["quotas"]["codex"]["basis"] == "configured_budget"
    assert body["quota_alerts"][0]["level"] == "unknown"
    assert not body["allocation_recommendations"] and not _wire(binary)


@pytest.mark.parametrize("control", [{"ordinary_usage_allowed": False}, {"spend_control_reached": True}])
def test_r4_catalog_plan_change_uses_new_generation(default_lab, control):
    from dataclasses import replace
    from chancery.agents.quota import QuotaResult
    from tests.contract.test_w3b_history import _admission

    lab = default_lab
    now = datetime.now(UTC)
    routes = _routes(lab, _meter(lab, 90))
    publish_fixture_policy(lab.root, _ACCOUNT_A.replace(b'"pro"', b'"plus"'))
    def meter(plan, **controls):
        return replace(_dual(now, left=90, **controls), observed_plan=plan, plan_bucket="rateLimits")

    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
        key = service.route_key("codex")
        quota_cache.merge(state, key, meter("plus", ordinary_usage_allowed=True),
                          policy=parse_policy(_ACCOUNT_A.replace(b'"pro"', b'"plus"')))
        publish_fixture_policy(lab.root, _ACCOUNT_A)
        policy = parse_policy(_ACCOUNT_A)
        now += timedelta(seconds=1)
        assert service.catalog_quota(key, lambda: QuotaResult(meter("pro", **control)), float("inf"))
        assert service._entries[key].scope.generation == 2
        assert _admission(service.read_snapshot("codex"), now.timestamp()) == ("blocked", "native_block")
        now += timedelta(seconds=1)
        with open_state(lab.root) as other:
            quota_cache.merge(other, key, meter("pro"), policy=policy)
        with state.read() as db:
            alert = lead(service, policy, db, CallerIdentity("codex", "session"))
            assert (alert["binding_generation"], alert["level"], alert["window"]) == (2, "pause", "account")
            assert _admission(service.read_snapshot("codex", db=db), now.timestamp()) == ("blocked", "native_block")
        now += timedelta(seconds=1)
        quota_cache.merge(state, key, meter("pro", ordinary_usage_allowed=True, spend_control_reached=False),
                          policy=policy)
        assert _admission(service.read_snapshot("codex"), now.timestamp())[0] == "selected"


@pytest.mark.parametrize("stage", ["lease", "probe"])
@pytest.mark.parametrize("peer", ["predecessor", "roundtrip", "first"])
def test_r4_watch_pins_predecessor_until_own_commit(default_lab, monkeypatch, capsys, stage, peer):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    now = datetime.now(UTC)
    binary = _meter(lab, 90)
    probes, cuts = [], []
    with open_state(lab.root) as state:
        service = QuotaService(_routes(lab, binary), RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
        key = service.route_key("codex")
        if peer != "first":
            publish_fixture_policy(lab.root, _ACCOUNT_B)
            quota_cache.merge(state, key, _dual(now), policy=parse_policy(_ACCOUNT_B))
        publish_fixture_policy(lab.root, _ACCOUNT_A)

        def records():
            with state.read() as db:
                return dict(db.execute("SELECT k,value FROM state_meta WHERE k GLOB 'probe/q*'"))

        def race():
            nonlocal now
            with open_state(lab.root) as other:
                if peer != "first":
                    publish_fixture_policy(lab.root, _ACCOUNT_B)
                    now += timedelta(seconds=1)
                    quota_cache.merge(other, key, _dual(now, left=88), policy=parse_policy(_ACCOUNT_B))
                    publish_fixture_policy(lab.root, _ACCOUNT_A)
                if peer != "predecessor":
                    now += timedelta(seconds=1)
                    quota_cache.merge(other, key, _dual(now), policy=parse_policy(_ACCOUNT_A))
            cuts.append(records())

        acquire = state.leases.try_acquire
        def acquiring(kind, name, **kwargs):
            lease = acquire(kind, name, **kwargs)
            if stage == "lease" and kind == "host" and name.startswith("quota-refresh:"):
                race()
            return lease

        def probe(*_):
            nonlocal now
            probes.append(True)
            if stage == "probe":
                race()
            now += timedelta(seconds=1)
            return QuotaResult(_dual(now, left=2))

        monkeypatch.setattr(state.leases, "try_acquire", acquiring)
        monkeypatch.setattr(service, "_probe", probe)
        assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=2) == 0
        assert not capsys.readouterr().out
        assert probes == ([] if stage == "lease" else [True])
        assert cuts == [records()] and not service._entries


def test_r4_continuous_watch_retries_then_accepts_own_diagnostic_recovery(default_lab, monkeypatch, capsys):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    routes = _routes(lab, _meter(lab, 2))
    start = datetime.now(UTC)
    elapsed = 0
    probes = []
    def clock():
        return start + timedelta(seconds=elapsed)

    def step(seconds):
        nonlocal elapsed
        elapsed += seconds

    def probe(*_):
        probes.append(elapsed)
        return QuotaResult(_dual(clock(), left=2))

    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, utc_clock=clock,
                               monotonic_clock=lambda: elapsed)
        key = service.route_key("codex")
        quota_cache.merge(state, key, _dual(start + timedelta(seconds=60)))
        monkeypatch.setattr(service, "_probe", probe)
        monkeypatch.setattr(quota_cli, "monotonic", lambda: elapsed)
        monkeypatch.setattr(quota_cli, "sleep", step)
        assert quota_cli._watch(service, ("codex",), state, interval=10, max_rounds=12) == 0
        assert probes == [0, 30, 60, 90] and elapsed == 110
        line, = capsys.readouterr().out.splitlines()
        event = json.loads(line)
        assert (event["level"], event["window"], event["binding_generation"]) == ("pause", "5h", 2)
        with state.read() as db:
            raw, = db.execute("SELECT value FROM state_meta WHERE k GLOB 'probe/qhead-*'").fetchone()
            head = json.loads(raw)["settings"]
            assert "diagnostic" not in head
            assert head["alerts"]["default/5h"]["event_id"] == event["event_id"]


def test_r4_watch_rejects_external_diagnostic_recovery(default_lab, monkeypatch, capsys):
    from chancery.agents.quota import QuotaResult

    lab = default_lab
    routes = _routes(lab, _meter(lab, 2))
    now = datetime.now(UTC)
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now)
        key = service.route_key("codex")
        quota_cache.merge(state, key, _dual(now + timedelta(seconds=60)))
        refresh = service.watch_refresh
        calls = []

        def monitor(*args, **kwargs):
            nonlocal now
            calls.append(refresh(*args, **kwargs))
            now += timedelta(seconds=90)
            with open_state(lab.root) as peer:
                accepted = quota_cache.merge(peer, key, _dual(now, left=2))
                assert accepted.scope.generation == 2

        monkeypatch.setattr(service, "_probe", lambda *_: QuotaResult(_dual(now, left=2)))
        monkeypatch.setattr(service, "watch_refresh", monitor)
        assert quota_cli._watch(service, ("codex",), state, interval=.01, max_rounds=2) == 0
        assert len(calls) == 1 and not capsys.readouterr().out


def test_r4_watch_can_create_its_own_next_account_generation(default_lab):
    lab = default_lab
    binary = _meter(lab, 2)
    publish_fixture_policy(lab.root, _ACCOUNT_B)
    first, = _watch_once(lab, binary)
    publish_fixture_policy(lab.root, _ACCOUNT_A)
    second, = _watch_once(lab, binary)
    assert (first["account_scope"], first["binding_generation"]) == ("account-b", 1)
    assert (second["account_scope"], second["binding_generation"]) == ("account-a", 2)
    assert first["event_id"] != second["event_id"] and len(_wire(binary)) == 6


@pytest.fixture
def r5_catalog(default_lab):
    from dataclasses import replace

    lab = default_lab
    start = now = datetime.now(UTC)
    routes = _routes(lab, _meter(lab, 90))
    plus = _ACCOUNT_A.replace(b'"pro"', b'"plus"')
    publish_fixture_policy(lab.root, plus)

    def meter(offset, plan="pro", **controls):
        nonlocal now
        now = start + timedelta(seconds=offset)
        return replace(_dual(now, left=90, **controls), observed_plan=plan, plan_bucket="rateLimits")

    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, utc_clock=lambda: now,
                               monotonic_clock=lambda: (now - start).total_seconds())
        key = service.route_key("codex")
        quota_cache.merge(state, key, meter(0, "plus", ordinary_usage_allowed=True), policy=parse_policy(plus))
        publish_fixture_policy(lab.root, _ACCOUNT_A)
        yield state, service, key, meter


@pytest.mark.parametrize("control", [{"ordinary_usage_allowed": False}, {"spend_control_reached": True}])
def test_r5_catalog_timeout_preserves_pro_veto(r5_catalog, control):
    from chancery.agents.quota import QuotaResult
    from chancery.policy import gate

    state, service, key, meter = r5_catalog
    policy = parse_policy(_ACCOUNT_A)
    caller = CallerIdentity("codex", "session")

    def blocked():
        with state.read() as db:
            alert = lead(service, policy, db, caller)
            assert (alert["level"], alert["window"]) == ("pause", "account")
            report = service.read_snapshot("codex", db=db)
            candidate = gate.candidate("codex", None, None, report, {}, None, now=service.utc_clock().timestamp())
            assert not candidate.eligible and candidate.effective_blocker() == "native_block"
            return report

    pro = meter(2, **control)
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    before = blocked()
    meter(33)
    timeout = QuotaResult(reason="rpc_timeout")
    assert service.catalog_quota(key, lambda: timeout, float("inf")) == timeout
    after = blocked()
    assert after["last_attempt"]["reason"] == "rpc_timeout"
    assert after["observed_at"] == before["observed_at"] == pro.observed_at
    assert after["account_veto_until_us"] == before["account_veto_until_us"]
    assert service._entries[key].scope.generation == 2
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(34), policy=policy)
    shared = blocked()
    assert shared["quota_scope"] == "shared_modeb_cache"
    assert shared["groups"][0]["windows"][0]["remaining_percent"] == 90
    assert shared["account_veto_until_us"] == before["account_veto_until_us"]
    meter(302)
    with state.read() as db:
        assert lead(service, policy, db, caller)["level"] == "ok"


def test_r5_catalog_cooldown_tracks_pro_success_and_failure(r5_catalog):
    from chancery.agents.quota import QuotaResult

    _, service, key, meter = r5_catalog
    pro = meter(2, ordinary_usage_allowed=False)
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    for offset in (3, 31, 33, 34, 62, 63):
        meter(offset)
        if offset in (33, 63):
            timeout = QuotaResult(reason="rpc_timeout")
            assert service.catalog_quota(key, lambda: timeout, float("inf")) == timeout
        else:
            assert service.catalog_quota(key, lambda: pytest.fail("catalog cooldown bypassed"), float("inf")) is None


@pytest.mark.parametrize("rules", [_ACCOUNT_B, _ACCOUNT_A.replace(b"subscriptions.me", b"subscriptions.other")])
@pytest.mark.parametrize("failed", [True, False])
def test_r5_catalog_switch_discards_previous_veto_and_cooldown(r5_catalog, rules, failed):
    from chancery.agents.quota import QuotaResult
    from chancery.policy import gate

    state, service, key, meter = r5_catalog
    pro = meter(2, ordinary_usage_allowed=False)
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    publish_fixture_policy(state.root, rules)
    assert service.read_snapshot("codex")["freshness"] == "unobserved"
    clean = meter(3)
    result = QuotaResult(reason="rpc_timeout") if failed else QuotaResult(clean)
    assert service.catalog_quota(key, lambda: result, float("inf")) == result
    if failed:
        assert service.read_snapshot("codex")["freshness"] == "unobserved"
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(4), policy=parse_policy(rules))
    report = service.read_snapshot("codex")
    assert report["ordinary_usage_allowed"] is None
    assert gate.candidate("codex", None, None, report, {}, None, now=service.utc_clock().timestamp()).eligible


@pytest.mark.parametrize("control", [{"ordinary_usage_allowed": False}, {"spend_control_reached": True}])
def test_r6_catalog_planless_success_preserves_pro_veto(r5_catalog, control):
    from chancery.agents.quota import QuotaResult
    from chancery.policy import gate

    state, service, key, meter = r5_catalog
    policy = parse_policy(_ACCOUNT_A)
    caller = CallerIdentity("codex", "session")

    def blocked():
        with state.read() as db:
            alert = lead(service, policy, db, caller)
            assert (alert["level"], alert["window"]) == ("pause", "account")
            report = service.read_snapshot("codex", db=db)
            candidate = gate.candidate("codex", None, None, report, {}, None, now=service.utc_clock().timestamp())
            assert not candidate.eligible and candidate.effective_blocker() == "native_block"
            return report

    pro = meter(2, **control)
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    before = blocked()
    meter(33)
    timeout = QuotaResult(reason="rpc_timeout")
    assert service.catalog_quota(key, lambda: timeout, float("inf")) == timeout
    blocked()
    planless = meter(64, plan=None)
    assert service.catalog_quota(key, lambda: QuotaResult(planless), float("inf"))
    mid = blocked()
    assert mid["observed_at"] == planless.observed_at
    assert mid["account_veto_until_us"] == before["account_veto_until_us"]
    assert service._entries[key].scope.generation == 2
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(65), policy=policy)
    shared = blocked()
    assert shared["quota_scope"] == "shared_modeb_cache"
    assert shared["account_veto_until_us"] == before["account_veto_until_us"]
    meter(302)
    with state.read() as db:
        assert lead(service, policy, db, caller)["level"] == "ok"


@pytest.mark.parametrize("control", [{"ordinary_usage_allowed": False}, {"spend_control_reached": True}])
def test_r7_interleaved_planless_durable_preserves_pro_veto(r5_catalog, control):
    from dataclasses import replace
    from chancery.agents.quota import QuotaResult
    from chancery.policy import gate

    state, service, key, meter = r5_catalog
    policy = parse_policy(_ACCOUNT_A)
    caller = CallerIdentity("codex", "session")

    def blocked():
        with state.read() as db:
            alert = lead(service, policy, db, caller)
            assert (alert["level"], alert["window"]) == ("pause", "account")
            report = service.read_snapshot("codex", db=db)
            candidate = gate.candidate("codex", None, None, report, {}, None, now=service.utc_clock().timestamp())
            assert not candidate.eligible and candidate.effective_blocker() == "native_block"
            return report

    pro = meter(2, **control)
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    before = blocked()
    meter(33)
    timeout = QuotaResult(reason="rpc_timeout")
    assert service.catalog_quota(key, lambda: timeout, float("inf")) == timeout
    blocked()
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, replace(meter(63, plan=None), plan_bucket=None), policy=policy)
    blocked()
    planless = meter(64, plan=None)
    assert service.catalog_quota(key, lambda: QuotaResult(planless), float("inf"))
    blocked()
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(65), policy=policy)
    shared = blocked()
    assert shared["quota_scope"] == "shared_modeb_cache"
    assert shared["account_veto_until_us"] == before["account_veto_until_us"]
    meter(302)
    with state.read() as db:
        assert lead(service, policy, db, caller)["level"] == "ok"


@pytest.mark.parametrize("control,clear", [
    ({"ordinary_usage_allowed": False}, {"ordinary_usage_allowed": True}),
    ({"spend_control_reached": True}, {"spend_control_reached": False}),
])
def test_r8_veto_invariants(r5_catalog, monkeypatch, control, clear):
    from dataclasses import replace
    from chancery.agents.quota import QuotaResult
    from chancery.policy import gate

    state, service, key, meter = r5_catalog
    policy = parse_policy(_ACCOUNT_A)
    plus_policy = parse_policy(_ACCOUNT_A.replace(b'"pro"', b'"plus"'))
    caller = CallerIdentity("codex", "session")

    def state_of(active_policy=policy):
        with state.read() as db:
            alert = lead(service, active_policy, db, caller)
            report = service.read_snapshot("codex", db=db, policy=active_policy)
            candidate = gate.candidate("codex", None, None, report, {}, None, now=service.utc_clock().timestamp())
            return alert, candidate.eligible

    # P1-01: same-instance directed planless refresh keeps local Pro veto.
    pro = meter(2, **control)
    reset_at = int(datetime.fromisoformat(pro.observed_at).timestamp()) + 58
    g = pro.groups[0]
    pro = replace(pro, groups=(replace(g, windows=(replace(g.windows[0], resets_at=reset_at, reset_state="scheduled"),
                                                   g.windows[1])),))
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    assert state_of()[0]["level"] == "pause"
    planless = replace(meter(63, plan=None), plan_bucket=None)
    monkeypatch.setattr(service, "_probe", lambda *_: QuotaResult(planless))
    assert service.refresh("codex")
    alert, eligible = state_of()
    assert (alert["level"], alert["window"], eligible) == ("pause", "account", False)

    # P1-04: after expiry on unconfirmed planless head, plan_conflict is restored (not masked as ok).
    meter(302)
    alert, _ = state_of()
    assert (alert["level"], alert["reason"]) == ("unknown", "plan_conflict")

    # P1-02 + R9/R10 P1-01: explicit switch back to Plus clears Pro veto even after planless
    # catalog and an intervening planless durable observation before re-entering Pro.
    pro2 = meter(370, **control)
    assert service.catalog_quota(key, lambda: QuotaResult(pro2), float("inf"))
    assert state_of()[0]["level"] == "pause"
    p2_planless = meter(405, plan=None)
    assert service.catalog_quota(key, lambda: QuotaResult(p2_planless), float("inf"))
    assert state_of()[0]["level"] == "pause"
    publish_fixture_policy(state.root, _ACCOUNT_A.replace(b'"pro"', b'"plus"'))
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(406, plan="plus"), policy=plus_policy)
    alert, eligible = state_of(plus_policy)
    assert (alert["level"], eligible) == ("ok", True)
    publish_fixture_policy(state.root, _ACCOUNT_A)
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, replace(meter(450, plan=None), plan_bucket=None), policy=policy)
    alert, eligible = state_of()
    assert (alert["level"], alert["reason"], eligible) == ("unknown", "plan_conflict", True)
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(490, plan="pro"), policy=policy)
    alert, eligible = state_of()
    assert (alert["level"], eligible) == ("ok", True)


@pytest.mark.parametrize("control,clear", [
    ({"ordinary_usage_allowed": False}, {"ordinary_usage_allowed": True}),
    ({"spend_control_reached": True}, {"spend_control_reached": False}),
])
def test_r10_cross_generation_planless_release_without_intermediate_read(r5_catalog, control, clear):
    from dataclasses import replace
    from chancery.agents.quota import QuotaResult
    from chancery.policy import gate

    state, service, key, meter = r5_catalog
    policy = parse_policy(_ACCOUNT_A)
    caller = CallerIdentity("codex", "session")

    pro = meter(2, **control)
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    with state.read() as db:
        assert lead(service, policy, db, caller)["level"] == "pause"
        assert quota_cache.load(db, key).scope.generation == 1
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, replace(meter(35, plan=None, **clear), plan_bucket=None), policy=policy)
    with state.read() as db:
        assert quota_cache.load(db, key).scope.generation == 1
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(36, plan="pro"), policy=policy)
    with state.read() as db:
        assert quota_cache.load(db, key).scope.generation == 2
        alert = lead(service, policy, db, caller)
        report = service.read_snapshot("codex", db=db, policy=policy)
        candidate = gate.candidate("codex", None, None, report, {}, None, now=service.utc_clock().timestamp())
    assert (alert["level"], candidate.eligible) == ("ok", True)


@pytest.mark.parametrize("control", [{"ordinary_usage_allowed": False}, {"spend_control_reached": True}])
@pytest.mark.parametrize("read_mid", [False, True])
def test_r12_planless_catalog_after_plus_keeps_plan_us_floor(r5_catalog, control, read_mid):
    from dataclasses import replace
    from chancery.agents.quota import QuotaResult
    from chancery.policy import gate

    state, service, key, meter = r5_catalog
    policy = parse_policy(_ACCOUNT_A)
    plus_policy = parse_policy(_ACCOUNT_A.replace(b'"pro"', b'"plus"'))
    caller = CallerIdentity("codex", "session")

    pro = meter(2, **control)
    assert service.catalog_quota(key, lambda: QuotaResult(pro), float("inf"))
    with state.read() as db:
        assert lead(service, policy, db, caller)["level"] == "pause"
    publish_fixture_policy(state.root, _ACCOUNT_A.replace(b'"pro"', b'"plus"'))
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, meter(40, plan="plus"), policy=plus_policy)
    publish_fixture_policy(state.root, _ACCOUNT_A)
    with open_state(state.root) as peer:
        quota_cache.merge(peer, key, replace(meter(80, plan=None), plan_bucket=None), policy=policy)
    if read_mid:
        with state.read() as db:
            assert lead(service, policy, db, caller)["reason"] == "plan_conflict"
    planless = replace(meter(81, plan=None), plan_bucket=None)
    assert service.catalog_quota(key, lambda: QuotaResult(planless), float("inf"))
    with state.read() as db:
        alert = lead(service, policy, db, caller)
        report = service.read_snapshot("codex", db=db, policy=policy)
        candidate = gate.candidate("codex", None, None, report, {}, None, now=service.utc_clock().timestamp())
    assert (alert["level"], alert["reason"], candidate.eligible) == ("unknown", "snapshot_mismatch", True)
