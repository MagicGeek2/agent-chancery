"""Quota wire allowlists, local budgets and connection-scoped cache rules."""

from argparse import Namespace
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import UTC, datetime
import errno
import fcntl
import json
import os
import resource
import signal
import subprocess
from threading import Barrier, Event, Lock
from time import monotonic
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from chancery.agents import codex_catalog, probe, quota_cli
from chancery.agents.quota import (
    NATIVE_SOURCES, Group, QuotaResult, QuotaSnapshot, Window, agy_quota_group, codex_quota_hint, configured_quota,
    parse_agy_quota, parse_codex_quota, parse_kimi_quota, public_groups,
)
from chancery.agents.quota_service import QuotaService
from chancery.agents.routes import Route
from chancery.api.schema import validate
from chancery.common import ToolError
from chancery.native.process import stop_probe_group
from chancery.policy import cli as policy_cli
from chancery.policy.config import IGNORED_AGY, Budget, InvalidPolicy, parse_policy
from chancery.policy.presentation import policy_report
from chancery.policy.selection import RouteBinding
from chancery.policy.store import policy_snapshot, read_file
from chancery.state.generation import open_state
from chancery.tasks.codex import CodexDriver
from tests.fixtures.modeb_policy import publish_fixture_policy


NOW = 1800000000
STAMP = datetime.fromtimestamp(NOW, UTC).isoformat()
PRIVATE = "fixture-private-quota-value"


def codex_windows(primary, secondary=None, **limits):
    return {"rateLimitsByLimitId": {"codex": {"primary": primary, "secondary": secondary, **limits}}}


def kimi_windows(*, ratio=0.4, reset="2027-01-01T02:00:00+02:00"):
    return {"code": 0, "data": {"kind": "ok", "quota": {"usages": {
        "limit5h": {"usedRatio": ratio, "resetAt": reset, "token": PRIVATE},
        "limit7d": {"usedRatio": 0.2},
        PRIVATE: {"usedRatio": 1},
    }, "extraUsage": {PRIVATE: 1}}}, "email": PRIVATE}


def agy_bucket(identifier, window, fraction, reset="2027-01-01T00:00:00Z"):
    return {"id": identifier, "window": window, "remaining_fraction": fraction, "reset_at": reset, "account": PRIVATE}


def agy_payload(*groups):
    return {"status": "SUCCESS", "command": {"name": "usage", "data": {"groups": list(groups)}}}


def agy_group(name, *buckets):
    return {"name": name, "buckets": list(buckets)}


@pytest.mark.parametrize("remaining,state", [(0, "exhausted"), (15, "low_remaining"), (15.01, "ok"), (100, "ok")])
def test_group_thresholds_on_all_sources(remaining, state):
    codex = parse_codex_quota(codex_windows({"remainingPercent": remaining, "windowDurationMins": 300}), STAMP)
    kimi = parse_kimi_quota(200, kimi_windows(ratio=1 - remaining / 100, reset=None), STAMP)
    agy = parse_agy_quota(0, agy_payload(agy_group("Gemini Models",
        agy_bucket("gemini-5h", "5h", remaining / 100, None), agy_bucket("gemini-weekly", "weekly", 1, None))), STAMP)
    for snapshot in (codex, kimi, agy):
        [first, *other] = public_groups(snapshot, NOW)
        assert first["complete"] and first["state"] == state
        assert first["windows"][0]["remaining_percent"] == pytest.approx(remaining)
        assert PRIVATE not in repr(snapshot) + json.dumps(first)


def test_codex_priority_controls_and_six_field_projection():
    payload = codex_windows({"remainingPercent": 19, "usedPercent": 90, "windowDurationMins": 10080,
                             "resetsAt": NOW + 20, "organization": PRIVATE},
                            spendControlReached=True, resetsAt=NOW + 10, planType=PRIVATE)
    payload.update(rateLimits={"secondary": {"remainingPercent": 0}}, ordinaryUsageAllowed=False, token=PRIVATE)
    snapshot = parse_codex_quota(payload, STAMP)
    group, = public_groups(snapshot, NOW)
    assert group["state"] == "ordinary_blocked" and group["complete"]
    assert snapshot.spend_control_reached is True
    assert group["windows"] == [{"slot": "primary", "duration_minutes": 10080, "remaining_percent": 19,
                                 "resets_at": NOW + 20, "reset_state": "scheduled",
                                 "elapsed_percent": 99.996693, "seconds_until_reset": 20,
                                 "pace_ratio": 0.810027, "pace_state": "behind",
                                 "rate_status": "insufficient_samples", "sample_count": 1,
                                 "sample_span_seconds": 0, "burn_pp_per_hour": None,
                                 "estimated_exhaustion_at": None, "will_exhaust_before_reset": None}]
    assert group["advice"] == "native_block"
    assert codex_quota_hint(snapshot) == {
        "source": "codex_rate_limits_read", "observed_at": STAMP,
        "primary_remaining_percent": 19, "secondary_remaining_percent": None, "resets_at": NOW + 20,
        "low_remaining": False,
    }
    assert PRIVATE not in repr(snapshot)
    assert snapshot.groups[0].windows[0].remaining_percent == 19


def test_codex_uses_legacy_bucket_as_one_unit_and_accepts_controls_alone():
    payload = codex_windows({"resetsAt": NOW + 20}, spendControlReached=False)
    payload.update(rateLimits={"secondary": {"usedPercent": 12, "resetsAt": True, "windowDurationMins": "300"},
                               "resetsAt": 253402300799, "spendControlReached": 1}, ordinaryUsageAllowed=0)
    snapshot = parse_codex_quota(payload, STAMP)
    assert snapshot.ordinary_usage_allowed is None and snapshot.spend_control_reached is None
    hint = codex_quota_hint(snapshot)
    assert hint["resets_at"] == 253402300799 and hint["primary_remaining_percent"] is None
    assert hint["secondary_remaining_percent"] == 88
    [group] = public_groups(snapshot, NOW)
    assert group["state"] == "unknown" and group["windows"][0]["duration_minutes"] is None
    control = parse_codex_quota({"ordinaryUsageAllowed": False}, STAMP)
    assert codex_quota_hint(control) is None
    assert public_groups(control, NOW)[0]["state"] == "ordinary_blocked"


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -float("inf"), True, "0", -0.01, 101, [], {}])
def test_invalid_numeric_values_are_discarded(bad):
    assert parse_codex_quota(codex_windows({"remainingPercent": bad, "usedPercent": bad}), STAMP) is None
    kimi = parse_kimi_quota(200, kimi_windows(ratio=bad), STAMP)
    assert [window.slot for window in kimi.groups[0].windows] == ["7d"]
    result = agy_payload(agy_group("Gemini Models", agy_bucket("gemini-5h", "5h", bad)))
    assert parse_agy_quota(0, result, STAMP) is None
    assert parse_kimi_quota(200, kimi_windows(ratio=1.01), STAMP).groups[0].complete is False


@pytest.mark.parametrize("stamp,epoch", [
    ("2027-01-01T02:00:00.150+02:00", 1798761600),
    ("2027-01-01T00:00:00Z", 1798761600),
    ("2027-02-29T00:00:00Z", None),
    ("2027-01-01T00:00:00+00:60", None),
    ("2027-01-01T00:00:00", None),
    ("2027-01-01 00:00:00Z", None),
    ("0001-01-01T00:00:00+01:00", None),
    ("1970-01-01T00:00:00Z", None),
    (True, None),
])
def test_kimi_time_is_strict_rfc3339_with_timezone(stamp, epoch):
    window = parse_kimi_quota(200, kimi_windows(reset=stamp), STAMP).groups[0].windows[0]
    assert (window.slot, window.duration_minutes, window.remaining_percent) == ("5h", 300, 60)
    assert window.resets_at == epoch
    assert window.reset_state == "rolling"
    data = kimi_windows(reset=stamp)
    data["data"]["quota"]["usages"]["limit7d"]["resetAt"] = stamp
    weekly = parse_kimi_quota(200, data, STAMP).groups[0].windows[1]
    assert weekly.resets_at == epoch
    assert weekly.reset_state == ("scheduled" if epoch is not None else "unknown")


@pytest.mark.parametrize("status,code,kind", [(401, 0, "ok"), (200, False, "ok"), (200, "0", "ok"), (200, 0, "no")])
def test_kimi_requires_confirmed_success(status, code, kind):
    response = kimi_windows()
    response["code"] = code
    response["data"]["kind"] = kind
    assert parse_kimi_quota(status, response, STAMP) is None


def test_agy_uses_exact_groups_discards_conflicts_and_normalizes_the_epoch():
    epoch = "1970-01-01T00:00:00Z"
    duplicated = agy_bucket("3p-weekly", "weekly", 0.8)
    response = agy_payload(
        agy_group("Gemini Models", agy_bucket("gemini-5h", "5h", 0, epoch),
                  agy_bucket("gemini-weekly", "weekly", 0.9), agy_bucket("3p-5h", "5h", 0)),
        agy_group("Claude and GPT models", agy_bucket("3p-5h", "5h", 1, epoch),
                  duplicated, duplicated, agy_bucket("gemini-5h", "5h", 0)),
        agy_group(PRIVATE, agy_bucket("gemini-weekly", "weekly", 0)),
    )
    # Observe inside the weekly window. The epoch belongs to the 5h reset only.
    observed = datetime(2026, 12, 31, tzinfo=UTC)
    snapshot = parse_agy_quota(0, response, observed.isoformat())
    gemini, claude_gpt = public_groups(snapshot, observed.timestamp())
    assert (gemini["group"], gemini["state"], claude_gpt["group"], claude_gpt["state"]) == (
        "gemini", "exhausted", "claude_gpt", "ok",
    )
    for group, state in ((gemini, "unknown"), (claude_gpt, "not_started")):
        assert group["windows"][0]["resets_at"] is None
        assert group["windows"][0]["reset_state"] == state
    assert PRIVATE not in repr(snapshot) + json.dumps([gemini, claude_gpt])

    response["command"]["data"]["groups"].append(agy_group("Claude and GPT models",
        agy_bucket("3p-5h", "5h", 0.25), agy_bucket("3p-weekly", "5h", 0)))
    _, claude_gpt = public_groups(parse_agy_quota(0, response, observed.isoformat()), observed.timestamp())
    assert not claude_gpt["complete"] and claude_gpt["state"] == "unknown"
    assert [window["slot"] for window in claude_gpt["windows"]] == ["7d"]
    assert agy_quota_group("gemini-4-neon") == "gemini"
    assert agy_quota_group("gemini-4-neonish") is None


@pytest.mark.parametrize("exit_code,status,name", [(1, "SUCCESS", "usage"), (0, "success", "usage"), (0, "SUCCESS", "models")])
def test_agy_requires_confirmed_usage_command(exit_code, status, name):
    response = agy_payload(agy_group("Gemini Models", agy_bucket("gemini-5h", "5h", 1)))
    response["status"] = status
    response["command"]["name"] = name
    assert parse_agy_quota(exit_code, response, STAMP) is None


@pytest.mark.parametrize("provider,body", [
    ("dsh", "max_tokens_5h=true"), ("dsh", "max_tokens_24h=0"), ("dsh", 'max_runs_5h="10"'),
    ("dsh", "max_runs_24h=-2"), ("dsh", "max_runs_5h=1.0"), ("dsh", 'note="budget"'),
    ("dsh", 'max_runs_5h=1\nnote="  "'), ("dsh", "max_runs_5h=1\nunknown=10"), ("claude", "max_runs_5h=1"),
])
def test_invalid_budgets_are_rejected(provider, body):
    with pytest.raises(InvalidPolicy, match="delegation.budget"):
        parse_policy(f"schema=1\n[delegation.budget.{provider}]\n{body}".encode())


def test_budgets_are_filtered_and_note_is_quoted_in_both_policy_views(tmp_path):
    raw = b"""schema=1
[delegation.budget.dsh]
max_runs_5h=1
note="Bearer fixture-secret"
[delegation.budget.kimi]
max_tokens_24h=200
note="one <two>\\nthree"
[delegation.budget.agy]
max_runs_24h=0
"""
    policy = parse_policy(raw, include_agy=False)
    assert policy.budget["dsh"] == Budget(max_runs_5h=1, note="Bearer fixture-secret")
    assert "agy" not in policy.budget and policy.diagnostics == (IGNORED_AGY,)
    with closing(open_state(tmp_path / "state")) as state:
        publish_fixture_policy(state.root, raw.replace(b"max_runs_24h=0", b"max_runs_24h=8"))
        snapshot = policy_snapshot(state)
        for view in ("summary", "full"):
            budget = policy_report(snapshot, view=view)["delegation"]["budget"]
            assert budget["dsh"] == {"max_runs_5h": 1, "note": "[redacted]"}
            assert budget["kimi"]["note"] == "one \\u003ctwo\\u003e\\u000athree"
            assert policy_report(snapshot, view=view, provider="dsh")["delegation"]["budget"] == {"dsh": budget["dsh"]}


def test_budget_preview_cannot_publish_over_a_new_revision(tmp_path, monkeypatch):
    with closing(open_state(tmp_path / "state")) as state:
        other = b"schema=1\n[delegation]\nmax_active=2\n"
        publish = policy_cli.publish_policy

        def concurrent_edit(state, data, **kwargs):
            publish_fixture_policy(state.root, other)
            return publish(state, data, **kwargs)

        monkeypatch.setattr(policy_cli, "publish_policy", concurrent_edit)
        args = Namespace(policy_command="budget", provider="dsh", max_tokens_5h=100, max_tokens_24h=None,
                         max_runs_5h=None, max_runs_24h=None, note=None, clear=False, apply=True)
        with pytest.raises(InvalidPolicy, match="changed since preview"):
            policy_cli._change(state.root, args)
        assert read_file(state.root).data == other


def test_budget_counts_each_configured_dimension_and_clamps_spend():
    budget = Budget(max_tokens_5h=100, max_tokens_24h=200, max_runs_5h=2, max_runs_24h=8)
    snapshot = configured_quota(budget, {"tokens_5h": 85, "tokens_24h": 300, "runs_24h": 2}, STAMP)
    [group] = public_groups(snapshot, NOW)
    assert (snapshot.source, snapshot.basis, group["state"]) == ("policy_budget", "configured_budget", "exhausted")
    assert [(row["slot"], row["duration_minutes"], row["remaining_percent"]) for row in group["windows"]] == [
        ("tokens_5h", 300, 15.0), ("tokens_24h", 1440, 0.0), ("runs_5h", 300, 100.0), ("runs_24h", 1440, 75.0),
    ]
    assert all(row["reset_state"] == "rolling" and row["resets_at"] is None for row in group["windows"])
    [one] = public_groups(configured_quota(Budget(max_runs_5h=1), {}), NOW)
    assert one["complete"] and one["state"] == "ok"


def test_info_quota_validation_allows_batch_only_in_quota_section():
    for args in ({"section": "quota"}, {"section": "quota", "refresh": False},
                 {"section": "quota", "refresh": True}, {"section": "quota", "provider": "agy", "refresh": True}):
        validate("info", args)
    for args, reason in (
        ({"section": "quota", "refresh": True, "limit": 1}, "requires_calls_section"),
        ({"section": "agents", "refresh": True}, "requires_directed_agents_section"),
        ({"section": "agents", "refresh": False}, "requires_directed_agents_section"),
        ({"section": "policy", "provider": "agy", "refresh": True}, "requires_directed_agents_section"),
    ):
        with pytest.raises(ToolError) as error:
            validate("info", args)
        assert error.value.body()["code"] == "invalid_params" and error.value.details["reason"] == reason


@pytest.fixture
def quota_service(tmp_path):
    clock = {"monotonic": 0, "utc": NOW}
    routes = {}
    for name in (*NATIVE_SOURCES, "dsh"):
        binary = tmp_path / name
        binary.touch(mode=0o700)
        routes[name] = Route(name, str(tmp_path), "", str(binary), "test")
    service = QuotaService(routes, RouteBinding(), env={"HOME": str(tmp_path)}, cwd=tmp_path,
                           monotonic_clock=lambda: clock["monotonic"],
                           utc_clock=lambda: datetime.fromtimestamp(clock["utc"], UTC))
    return service, clock


def seen(provider="codex", *, expires=None):
    window = Window("primary", 300, 80, expires, "scheduled" if expires is not None else "unknown")
    return QuotaResult(QuotaSnapshot(NATIVE_SOURCES[provider], STAMP, (Group("default", (window,), True),)))


def test_ttl_cooldowns_preserve_old_evidence_and_use_a_budget_when_stale(quota_service, monkeypatch):
    service, clock = quota_service
    attempts = []
    results = iter([seen(), QuotaResult(reason="timeout"), QuotaResult(reason="method_unsupported"), seen()])

    def probe(*_):
        attempts.append(clock["monotonic"])
        return next(results)

    monkeypatch.setattr(service, "_probe", probe)
    assert service.read_snapshot("codex")["freshness"] == "unobserved"
    assert service.read_snapshot("codex", Budget(max_runs_5h=3))["basis"] == "configured_budget"
    unconfigured = service.read_snapshot("dsh")
    assert unconfigured["basis"] == unconfigured["freshness"] == "unconfigured"
    assert "chancery policy budget dsh" in unconfigured["hint"]
    service.refresh("dsh")
    service.refresh("codex")
    assert service.read_snapshot("codex", Budget(max_runs_5h=3))["basis"] == "native_live"
    for at in (299, 300, 329, 330, 629, 630):
        clock["monotonic"] = at
        service.refresh("codex")
        if at == 300:
            stale = service.read_snapshot("codex")
            assert stale["freshness"] == "stale" and stale["observed_at"] == STAMP
            assert stale["last_attempt"]["reason"] == "timeout"
            assert stale["groups"][0]["state"] == "unknown"
            budget = service.read_snapshot("codex", Budget(max_runs_5h=3), {"runs_5h": 3})
            assert budget["basis"] == "configured_budget" and budget["groups"][0]["state"] == "exhausted"
    assert attempts == [0, 300, 330, 630]
    assert service.read_snapshot("codex")["freshness"] == "fresh"


def test_directory_failure_keeps_its_cooldown_separate(quota_service, monkeypatch):
    service, _ = quota_service
    key = service.route_key("codex")
    deadlines = monotonic() + 2
    timeout = QuotaResult(reason="timeout")
    audit = []
    assert service.catalog_quota(key, lambda: timeout, deadlines, on_probe=lambda *event: audit.append(event)) == timeout
    assert service.catalog_quota(key, lambda: pytest.fail("catalog cooldown"), deadlines) is None
    monkeypatch.setattr(service, "_probe", lambda *_: seen())
    assert service.refresh("codex") == seen()
    assert service.read_snapshot("codex")["freshness"] == "fresh"
    assert len(audit) == 1 and audit[0][:3] == ("codex", "failed", "timeout")


def test_each_reset_can_trigger_one_early_refresh_and_invalidates_the_window(quota_service, monkeypatch):
    service, clock = quota_service
    snapshot = QuotaSnapshot(NATIVE_SOURCES["codex"], STAMP, (Group("default", (
        Window("primary", 300, 0, NOW + 1, "scheduled"), Window("secondary", 10080, 90, NOW + 2, "scheduled"),
    ), True),))
    attempts = []

    def probe(*_):
        attempts.append(clock["utc"])
        return QuotaResult(snapshot) if len(attempts) == 1 else QuotaResult(reason="timeout")

    monkeypatch.setattr(service, "_probe", probe)
    service.refresh("codex")
    assert service.read_snapshot("codex")["groups"][0]["state"] == "exhausted"
    clock.update(monotonic=1, utc=NOW + 1)
    group = service.read_snapshot("codex")["groups"][0]
    assert group["windows"][0]["remaining_percent"] is None and group["windows"][1]["remaining_percent"] == 90
    assert group["state"] == "unknown" and not group["complete"]
    service.refresh("codex")
    service.refresh("codex")
    clock.update(monotonic=2, utc=NOW + 2)
    assert service.read_snapshot("codex")["freshness"] == "stale"
    service.refresh("codex")
    service.refresh("codex")
    assert attempts == [NOW, NOW + 1, NOW + 2]


@pytest.mark.parametrize("ordinary,spend,blocked", [
    (True, False, False), (False, False, True), (True, True, True),
])
def test_codex_controls_and_budget_after_window_reset(quota_service, monkeypatch, ordinary, spend, blocked):
    service, clock = quota_service
    policy = parse_policy(b"schema=1\n[delegation.budget.codex]\nmax_runs_5h=3\n")
    payload = codex_windows({"remainingPercent": 15, "resetsAt": NOW + 2}, spendControlReached=spend)
    snapshot = parse_codex_quota({**payload, "ordinaryUsageAllowed": ordinary}, STAMP)
    monkeypatch.setattr(service, "_probe", lambda *_: QuotaResult(snapshot))
    service.refresh("codex")
    assert service.read_snapshot("codex")["freshness"] == "fresh"
    assert service.legacy_hint(policy)["stale"] is False

    clock.update(monotonic=2, utc=NOW + 2)
    native = service.read_snapshot("codex")
    assert native["freshness"] == ("fresh" if blocked else "stale")
    assert native["groups"][0]["windows"][0]["remaining_percent"] is None
    assert service.legacy_hint(policy)["stale"] is True
    [quota] = service.read(policy, {"codex": {"runs_5h": 3}}, ("codex",)).values()
    assert quota["basis"] == ("native_live" if blocked else "configured_budget")
    if not blocked:
        assert quota["freshness"] == "fresh" and quota["groups"][0]["state"] == "exhausted"


@pytest.mark.parametrize("group_absent", [True, False])
def test_probe_cleanup_handles_eperm_fail_closed(monkeypatch, group_absent):
    from chancery.agents import probe as probe_mod
    from chancery.native import process as process_mod
    from chancery.native.transport import Transport

    child = Mock(pid=123, returncode=None)
    child.stdout = Mock()
    child.wait.return_value = 0
    killpg = Mock(side_effect=PermissionError(errno.EPERM, "group exited"))
    monkeypatch.setattr(os, "killpg", killpg)
    monkeypatch.setattr(probe_mod, "process_group_absent", lambda pid: group_absent)
    monkeypatch.setattr(process_mod, "process_group_absent", lambda pid: group_absent)

    # stop_probe_group must not swallow PermissionError or reap the leader prematurely.
    with pytest.raises(PermissionError):
        stop_probe_group(child)
    child.poll.assert_not_called()

    # _reap_quota_child fails closed when descendants survive.
    if group_absent:
        assert probe_mod._reap_quota_child(child, monotonic() + 2.0) == child.returncode
    else:
        with pytest.raises(probe_mod._QuotaProbeError, match="cleanup_failed"):
            probe_mod._reap_quota_child(child, monotonic() + 2.0)

    # Transport.shutdown(disposable_probe=True) handles macOS EPERM fail-closed too.
    transport = Transport(["codex"], ".", {}, lambda *_: None)
    proc = Mock(pid=123, returncode=None)
    proc.stdin = Mock(closed=True)
    proc.stdout = Mock(closed=True)
    proc.stderr = Mock(closed=True)

    def fake_wait(p, _deadline):
        p.returncode = 0
        return True

    transport._process = proc
    monkeypatch.setattr(transport, "_wait_process", fake_wait)
    report = transport.shutdown(timeout=1.0, disposable_probe=True)
    assert report["resources_released"] is group_absent


@pytest.mark.parametrize("rpc_timeout,deadline_offset,expected", [
    (30, None, 6.0),
    (2, None, 2),
    (30, 1.5, 1.5),
    (30, 0.0, None),
])
def test_live_codex_quota_rpc_timeout(monkeypatch, rpc_timeout, deadline_offset, expected):
    from chancery.tasks import codex as codex_mod

    monkeypatch.setattr(codex_mod, "monotonic", lambda: 100.0)
    driver = SimpleNamespace(_initialized=True, _damaged=False, _eof=False, _rpc_timeout=rpc_timeout,
                             _verify_binding=Mock(), _program_identity=None, _call=Mock(return_value=({}, None)))
    binding = object()
    deadline = None if deadline_offset is None else 100.0 + deadline_offset
    result = CodexDriver.read_rate_limits(driver, binding, deadline=deadline)
    if expected is None:
        assert result.reason == "rpc_timeout" and result.probed is False
        driver._call.assert_not_called()
    else:
        driver._call.assert_called_once_with("account/rateLimits/read", None, binding, timeout=expected)


def test_registration_digest_covers_route_binding_while_cache_key_shares(tmp_path):
    from chancery.agents.quota_cache import cache_key, registration_digest
    from chancery.agents.quota_service import _RouteKey

    a = _RouteKey("agy", RouteBinding(route_id="agy-user", kimi_mode="auto"), "entry-1", str(tmp_path), (), ("/bin/agy", "fp"))
    b = _RouteKey("agy", RouteBinding(route_id="codex-user"), "entry-1", str(tmp_path), (), ("/bin/agy", "fp"))
    c = _RouteKey("agy", RouteBinding(route_id="agy-user"), "entry-1", str(tmp_path), (), ("/bin/agy", "fp"))
    assert cache_key(a) == cache_key(b) == cache_key(c)
    assert len({registration_digest(a), registration_digest(b), registration_digest(c)}) == 3


@pytest.mark.parametrize("options,expected", [({}, 18), ({"timeout": 60}, 18), ({"timeout": 7}, 7),
                                              ({"deadline": 13}, 3)])
def test_codex_quota_probe_gets_full_deadline(tmp_path, monkeypatch, options, expected):
    cli = tmp_path / "codex"
    cli.touch(mode=0o700)
    route = Route("codex", str(tmp_path), "", str(cli), "test")
    calls = []
    observation = seen()

    def read(argv, _workspace, _env, deadline):
        calls.append((argv, deadline))
        return observation

    monkeypatch.setattr(codex_catalog, "monotonic", lambda: 10.0)
    monkeypatch.setattr(codex_catalog, "_probe_quota", read)
    assert codex_catalog.read_codex_quota(route, cwd=tmp_path, **options) is observation
    assert calls == [([str(cli), "app-server", "--listen", "stdio://"], 10 + expected)]


def test_codex_quota_handshake_and_rpc_budgets(monkeypatch):
    server = Mock()
    server.shutdown.return_value = {"resources_released": True}
    initialize, rpc = Mock(), Mock(return_value=seen())
    monkeypatch.setattr(codex_catalog, "AppServer", Mock(return_value=server))
    monkeypatch.setattr(codex_catalog, "_initialize", initialize)
    monkeypatch.setattr(codex_catalog, "_quota_rpc", rpc)
    monkeypatch.setattr(codex_catalog, "monotonic", lambda: 10)
    codex_catalog._probe_quota(["codex"], ".", {}, 28)
    initialize.assert_called_once_with(server, {}, 15, client="agent-chancery-quota")
    rpc.assert_called_once_with(server, 2, 20)


@pytest.mark.parametrize("phase,number,reason", [
    ("bind", errno.EACCES, "transport_error"),
    ("launch", errno.ENOENT, "program_unavailable"),
    ("launch", errno.EMFILE, "transport_error"),
])
def test_kimi_distinguishes_loopback_and_executable_errors(tmp_path, monkeypatch, phase, number, reason):
    route = Route("kimi", str(tmp_path), "", "kimi", "test")

    def bind(address):
        assert address == ("127.0.0.1", 0)
        if phase == "bind":
            raise OSError(number, "fixture failure")

    @contextmanager
    def reserve():
        yield SimpleNamespace(bind=bind, getsockname=lambda: ("127.0.0.1", 12345))

    def launch(*_args, **_kwargs):
        assert phase == "launch"
        raise OSError(number, "fixture failure")

    monkeypatch.setattr(probe.socket, "socket", reserve)
    monkeypatch.setattr(probe.subprocess, "Popen", launch)
    assert probe.probe_kimi_quota(route) == QuotaResult(reason=reason, probed=False)


def test_quota_probes_read_high_file_descriptors(tmp_path):
    soft_limit, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft_limit != resource.RLIM_INFINITY and soft_limit <= 1024:
        pytest.skip("the process cannot open descriptor 1024")
    path = tmp_path / "probe-stdout"
    ready = b'{"origin":"http://127.0.0.1:12345","token":"fixture"}\n'
    path.write_bytes(ready)
    with path.open("rb") as source:
        fd = fcntl.fcntl(source, fcntl.F_DUPFD, 1024)
        with os.fdopen(fd, "rb") as stream:
            assert probe._kimi_ready(stream, 12345, monotonic() + 1, strict=True) == "fixture"
            stream.seek(0)
            assert probe._quota_stdout(stream, monotonic() + 1) == ready


def test_kimi_strict_readiness_rejects_an_unterminated_line_at_the_limit(tmp_path):
    path = tmp_path / "probe-stdout"
    path.write_bytes(b"x" * probe.QUOTA_RESPONSE_BYTES)
    with path.open("rb") as stream, pytest.raises(probe._QuotaProbeError, match="^response_too_large$"):
        probe._kimi_ready(stream, 12345, monotonic() + 1, strict=True)


@pytest.mark.parametrize("with_state", [False, True])
def test_quota_cli_discards_refresh_error_after_successful_readback(tmp_path, with_state):
    def refresh(_provider):
        raise ToolError("fixture_error", "Refresh failed")

    quota = {"basis": "native_live", "freshness": "unobserved", "observed_at": None,
             "groups": [], "last_attempt": None}
    service = SimpleNamespace(refresh=refresh, read=lambda *_args, **_kwargs: {"codex": quota},
                              utc_clock=lambda: datetime.fromtimestamp(NOW, UTC))
    if with_state:
        with closing(open_state(tmp_path / "state")) as state:
            quotas, errors = quota_cli._read(service, ("codex",), state, refresh=True)
    else:
        quotas, errors = quota_cli._read(service, ("codex",), None, refresh=True)
    assert quotas == {"codex": quota} and not errors


def test_quota_cli_reports_an_error_without_reason(capfd):
    quota_cli._report({}, {"codex": ToolError("fixture_error", "Read failed").body()})
    assert capfd.readouterr().out == "codex  fixture_error  Read failed\n"


def test_singleflight_global_limit_and_nonblocking_reads(quota_service, monkeypatch):
    service, _ = quota_service
    callers = Barrier(5)
    started = Event()
    release = Event()
    lock = Lock()
    active, peak, probes, audited = 0, 0, [], []

    def refuse_spawn(*_a, **_kw):
        pytest.fail("a cache or budget read tried to launch a process")

    def probe(route, _key, _deadline):
        nonlocal active, peak
        with lock:
            probes.append(route.family)
            active += 1
            peak = max(peak, active)
            if active == 3:
                started.set()
        try:
            assert release.wait(3)
            return seen(route.family)
        finally:
            with lock:
                active -= 1

    def refresh(provider):
        callers.wait(timeout=3)
        service.refresh(provider, on_probe=lambda *meta: audited.append(meta))

    monkeypatch.setattr(subprocess, "Popen", refuse_spawn)
    monkeypatch.setattr(service, "_probe", probe)
    policy = parse_policy(b"schema=1\n[delegation.budget.dsh]\nmax_runs_5h=2\n")
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(refresh, name) for name in ("codex", "codex", "kimi", "agy")]
        try:
            callers.wait(timeout=3)
            assert started.wait(3)
            views = service.read(policy, {"dsh": {"runs_5h": 1}}, ("codex", "kimi", "agy", "dsh"))
            assert all(views[name]["freshness"] == "unobserved" for name in NATIVE_SOURCES)
            assert views["dsh"]["groups"][0]["windows"][0]["remaining_percent"] == 50
            assert len(probes) == 3
        finally:
            release.set()
        for future in futures:
            future.result(timeout=3)
    assert sorted(probes) == sorted(NATIVE_SOURCES) and peak == 3
    assert sorted(row[0] for row in audited) == sorted(NATIVE_SOURCES)
    assert all(service.read_snapshot(name)["freshness"] == "fresh" for name in NATIVE_SOURCES)


@pytest.mark.parametrize("error,reason", [
    (TimeoutError, "timeout"), (OSError, "transport_error"), (ValueError, "invalid_response"),
])
def test_batch_prepares_once_and_isolates_native_failures(quota_service, monkeypatch, error, reason):
    service, _ = quota_service
    probes, prepares, events = [], [], []

    def probe(route, *_):
        probes.append(route.family)
        if route.family == "kimi":
            raise error("private fixture")
        return seen(route.family)

    monkeypatch.setattr(service, "_probe", probe)
    policy = parse_policy(b'schema=1\n[delegation]\ndeny=["agy"]\n')
    for _ in range(2):
        results = service.refresh_many(policy, on_probe=lambda *args: events.append(args),
                                       before_probe=lambda: prepares.append(True))
        assert set(results) == {"codex", "kimi"}
        assert service.read_snapshot("codex")["freshness"] == "fresh"
        assert service.read_snapshot("kimi")["last_attempt"]["reason"] == reason
    assert sorted(probes) == ["codex", "kimi"] and prepares == [True]
    assert len(events) == 1 and events[0][:3] == (None, "partial", reason)


def test_replaced_executable_discards_late_evidence_and_detaches_previous_cache(quota_service, monkeypatch):
    service, clock = quota_service
    key = service.route_key("codex")
    monkeypatch.setattr(service, "_probe", lambda *_: seen())
    service.refresh("codex")
    assert service.read_snapshot("codex")["freshness"] == "fresh"
    clock["monotonic"] = 300
    audit = []

    def replaced(route, *_):
        from pathlib import Path

        Path(route.path).write_text("changed program", encoding="utf-8")
        return seen()

    monkeypatch.setattr(service, "_probe", replaced)
    assert service.refresh("codex", on_probe=lambda *event: audit.append(event)) is None
    assert service.route_key("codex") != key
    assert service.read_snapshot("codex")["freshness"] == "unobserved"
    assert audit[0][:3] == ("codex", "failed", "route_mismatch")


def test_codex_quota_does_not_probe_a_nonexecutable_cli(tmp_path, monkeypatch):
    cli = tmp_path / "codex"
    cli.touch(mode=0o600)
    env = {"HOME": str(tmp_path), "PATH": str(tmp_path)}
    route = Route("codex", str(tmp_path), "", str(cli), "test")
    service = QuotaService({"codex": route}, RouteBinding(), env=env, cwd=tmp_path)
    monkeypatch.setattr(codex_catalog, "_probe_quota", lambda *_: pytest.fail("probe started for a broken CLI"))
    result = service.refresh("codex")
    assert result.reason == "program_unavailable" and not result.probed


def test_kimi_quota_budget_allows_slow_web_startup(quota_service, monkeypatch):
    service, _ = quota_service
    captured = {}

    def fake_kimi_quota(route, *, env=None, timeout=None):
        captured["timeout"] = timeout
        return seen("kimi")

    monkeypatch.setattr("chancery.agents.quota_service.probe_kimi_quota", fake_kimi_quota)
    result = service.refresh("kimi")
    assert result is not None and result.outcome == "observed"
    assert probe.KIMI_QUOTA_SECONDS == 20.0 and probe.KIMI_READY_SECONDS == 15.0
    assert 15.0 < captured["timeout"] <= probe.KIMI_QUOTA_SECONDS

    ready_budget = {}

    @contextmanager
    def fake_web(*_args, **_kwargs):
        yield object(), 12345

    @contextmanager
    def fake_http(_proc, _port, ready_deadline, *, quota_deadline=None):
        ready_budget["ready"] = ready_deadline - monotonic()
        ready_budget["quota"] = quota_deadline - monotonic()
        yield None

    monkeypatch.setattr(probe, "_kimi_web_process", fake_web)
    monkeypatch.setattr(probe, "_kimi_http", fake_http)
    route = Route("kimi", "/tmp", "", "/bin/true", "test")
    assert probe.probe_kimi_quota(route) == QuotaResult(reason="invalid_response", probed=True)
    assert ready_budget["ready"] > 10.0 and ready_budget["quota"] > 15.0


def test_agy_catalog_precedence_and_effort_variants(tmp_path):
    path = tmp_path / "model-catalog.toml"
    path.write_text("""schema = "agent-chancery-model-catalog/v1"
[models.gemini-helium]
quota_group = "claude_gpt"
[models.gemini-helium-high]
quota_group = "gemini"
[models.gemini-5-future]
origin = "google"
quota_group = "gemini"
aliases = ["future"]
[models.claude-opus-6-0]
origin = "anthropic"
quota_group = "claude_gpt"
""")
    for suffix in ("", "-low", "-medium", "-high", "-xhigh"):
        assert agy_quota_group("gemini-helium" + suffix) == "gemini"
        expected = "gemini" if suffix == "-high" else "claude_gpt"
        assert agy_quota_group("gemini-helium" + suffix, override_path=path) == expected
        for name in ("gemini-5-future", "future"):
            assert agy_quota_group(name + suffix, override_path=path) == "gemini"
        assert agy_quota_group("claude-opus-6-0" + suffix, override_path=path) == "claude_gpt"
    assert agy_quota_group("future-higher", override_path=path) is None
    assert agy_quota_group("gemini-5-future") is None


@pytest.mark.parametrize("control", ["ordinary", "spend", "nested_spend"])
@pytest.mark.parametrize("named", [False, True])
def test_contradictory_codex_bucket_keeps_account_veto(control, named):
    from chancery.policy import gate

    bucket = {"limitId": "codex_other", "planType": "pro", "primary": {"remainingPercent": 99}}
    payload = {"rateLimitsByLimitId": {"codex": bucket}} if named else {"rateLimits": bucket}
    if control == "ordinary":
        payload["ordinaryUsageAllowed"] = False
    elif control == "spend":
        payload["spendControlReached"] = True
    else:
        bucket["spendControlReached"] = True
    snapshot = parse_codex_quota(payload, STAMP)
    if control == "nested_spend":
        assert snapshot is None
        return
    assert snapshot and not snapshot.groups[0].windows and snapshot.observed_plan is None
    report = {"basis": "native_live", "freshness": "fresh", "groups": public_groups(snapshot, NOW),
              "ordinary_usage_allowed": snapshot.ordinary_usage_allowed,
              "spend_control_reached": snapshot.spend_control_reached}
    candidate = gate.candidate("codex", None, None, report, {}, None, now=NOW)
    assert candidate.effective_blocker() in ("native_block", "quota_exhausted")
    assert gate.evaluate_capability_gate(parse_policy(b"schema=1").capabilities, [candidate],
                                         gate.SelectionRequest()).status == "blocked"


def test_stale_providers_checks_shared_cache_ttl_resets_and_backoff(tmp_path, monkeypatch):
    from chancery.agents import quota_cache

    binaries = {}
    for name in ("codex", "kimi", "agy"):
        exe = tmp_path / f"fake-{name}"
        exe.write_text("#!/bin/sh\nexit 0\n")
        exe.chmod(0o700)
        binaries[name] = str(exe)
    routes = {
        "codex": Route("codex", str(tmp_path / "codex-home"), "", binaries["codex"], "test"),
        "kimi": Route("kimi", str(tmp_path / "kimi-home"), "", binaries["kimi"], "test"),
        "agy": Route("agy", str(tmp_path / "agy-home"), "", binaries["agy"], "test"),
        "dsh": Route("dsh", str(tmp_path / "dsh-home"), "", "/bin/true", "test"),
        "grok": Route("grok", str(tmp_path / "grok-home"), "", "/bin/true", "test"),
    }
    clock = {"mono": 1000.0, "utc": NOW}

    def make_service(state, custom_routes=None):
        return QuotaService(
            custom_routes or routes, RouteBinding(), state=state, cwd=str(tmp_path),
            monotonic_clock=lambda: clock["mono"],
            utc_clock=lambda: datetime.fromtimestamp(clock["utc"], UTC),
        )

    def make_snapshot(provider, ts, *, reset=None, complete=True):
        stamp = datetime.fromtimestamp(ts, UTC).isoformat()
        if provider == "codex":
            sec = {"remainingPercent": 70, "windowDurationMins": 10080, "resetsAt": reset or ts + 3600} if complete else None
            payload = codex_windows({"remainingPercent": 80, "windowDurationMins": 300, "resetsAt": reset or ts + 3600}, sec)
            snap = parse_codex_quota(payload, stamp)
            return snap if complete else QuotaSnapshot(
                snap.source, snap.observed_at,
                (Group(snap.groups[0].group, snap.groups[0].windows, complete=False),),
            )
        if provider == "kimi":
            return parse_kimi_quota(200, kimi_windows(ratio=0.2, reset=datetime.fromtimestamp(reset or ts + 3600, UTC).isoformat()), stamp)
        return parse_agy_quota(0, agy_payload(
            agy_group(
                "Gemini Models",
                agy_bucket("gemini-5h", "5h", 0.8, datetime.fromtimestamp(reset or ts + 3600, UTC).isoformat()),
                agy_bucket("gemini-weekly", "weekly", 0.9, datetime.fromtimestamp(ts + 86400, UTC).isoformat()),
            ),
            agy_group(
                "Claude and GPT models",
                agy_bucket("3p-5h", "5h", 0.9, datetime.fromtimestamp(reset or ts + 3600, UTC).isoformat()),
                agy_bucket("3p-weekly", "weekly", 0.95, datetime.fromtimestamp(ts + 86400, UTC).isoformat()),
            ),
        ), stamp)

    policy = parse_policy(b"schema=1\n")
    with open_state(tmp_path / "state") as state:
        writer = make_service(state)
        reader = make_service(state)
        scheduled = []
        monkeypatch.setattr(reader, "schedule_post_turn", scheduled.append)
        with state.read() as db:
            # All 3 subscription providers start unobserved; PAYG providers are never returned.
            assert set(reader.stale_providers(policy, db=db)) == {"codex", "kimi", "agy"}
            assert reader.stale_providers(policy, ("dsh", "grok"), db=db) == ()

        # Cross-process fresh write via writer makes reader's shared cache fresh (0 stale).
        for name in ("codex", "kimi", "agy"):
            quota_cache.merge(state, writer.route_key(name), make_snapshot(name, clock["utc"]))
        with state.read() as db:
            assert reader.stale_providers(policy, db=db) == ()

        # Advance 4 minutes -> still fresh (< 5m TTL).
        clock["mono"] += 240
        clock["utc"] += 240
        with state.read() as db:
            assert reader.stale_providers(policy, db=db) == ()

        # Advance past 5 minutes -> all 3 become stale together.
        clock["mono"] += 61
        clock["utc"] += 61
        with state.read() as db:
            assert set(reader.stale_providers(policy, db=db)) == {"codex", "kimi", "agy"}

        # Expired window reset triggers refresh even within 5-minute TTL.
        for name in ("codex", "kimi", "agy"):
            quota_cache.merge(state, writer.route_key(name), make_snapshot(name, clock["utc"], reset=clock["utc"] + 10))
        clock["mono"] += 15
        clock["utc"] += 15
        with state.read() as db:
            assert set(reader.stale_providers(policy, db=db)) == {"codex", "kimi", "agy"}
            reader.schedule_stale_refresh(policy, db=db)
            assert sorted(scheduled) == ["agy", "codex", "kimi"]
            scheduled.clear()

        # A failed attempt in a new reader must cool down both itself and a third process.
        monkeypatch.setattr(reader, "_probe", lambda *_: QuotaResult(reason="timeout"))
        assert reader.observe_after_turn("agy").reason == "timeout"
        third = make_service(state)
        third_scheduled = []
        monkeypatch.setattr(third, "schedule_post_turn", third_scheduled.append)
        with state.read() as db:
            reader.schedule_stale_refresh(policy, ("agy",), db=db)
            third.schedule_stale_refresh(policy, ("agy",), db=db)
            assert scheduled == []
            assert third_scheduled == []
        # An active host lease deduplicates opportunistic probes across processes.
        with state.leases.try_acquire("host", "quota-refresh:" + quota_cache.cache_key(third.route_key("codex"))):
            assert third.observe_after_turn("codex") is None
        third.stop()

        # Missing binary is skipped by stale_providers; denied policy provider is skipped.
        missing_routes = {**routes, "agy": Route("agy", str(tmp_path / "agy-home"), "", str(tmp_path / "missing-agy"), "test")}
        reader_missing = make_service(state, missing_routes)
        denied_policy = parse_policy(b'schema=1\n[delegation]\ndeny=["kimi"]\n')
        with state.read() as db:
            assert reader_missing.stale_providers(denied_policy, db=db) == ("codex",)

        # Incomplete snapshot becomes due after 30s retry interval, not 5m.
        quota_cache.merge(state, writer.route_key("codex"), make_snapshot("codex", clock["utc"], complete=False))
        clock["mono"] += 20
        clock["utc"] += 20
        with state.read() as db:
            assert reader.stale_providers(policy, ("codex",), db=db) == ()
        clock["mono"] += 15
        clock["utc"] += 15
        with state.read() as db:
            assert reader.stale_providers(policy, ("codex",), db=db) == ("codex",)
            reader.schedule_stale_refresh(policy, ("codex",), db=db)
            assert scheduled == []

        writer.stop()
        reader.stop()
        reader_missing.stop()


@pytest.mark.parametrize("provider,budget", [("codex", 18), ("kimi", 20), ("agy", 25)])
@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("timeout", [None, 2, 60])
def test_post_turn_provider_budgets(quota_service, monkeypatch, provider, budget, background, timeout):
    service, _ = quota_service
    deadlines = []
    started = Event()

    def observe(_route, _key, deadline):
        deadlines.append(deadline)
        started.set()
        return seen(provider)

    monkeypatch.setattr("chancery.agents.quota_service.monotonic", lambda: 100)
    monkeypatch.setattr(service, "_probe", observe)
    try:
        if background:
            assert service.schedule_post_turn(provider, timeout=timeout)
            assert started.wait(2)
        else:
            assert service.observe_after_turn(provider, timeout=timeout).snapshot
        assert deadlines == [100 + (budget if timeout is None else min(timeout, budget))]
    finally:
        service.stop()


@pytest.mark.parametrize("timeout,expected", [(None, 6), (2, 2), (60, 6)])
def test_live_post_turn_budget(quota_service, monkeypatch, timeout, expected):
    service, _ = quota_service
    monkeypatch.setattr("chancery.agents.quota_service.monotonic", lambda: 100)
    live = Mock(return_value=seen())
    assert service.observe_after_turn("codex", live_probe=live, timeout=timeout).snapshot
    assert live.call_args.args[-1] == 100 + expected


def test_passive_refresh_requires_expiry_and_respects_failure_backoff(quota_service, monkeypatch):
    service, clock = quota_service
    policy = parse_policy(b"schema=1")
    scheduled = []
    monkeypatch.setattr(service, "schedule_post_turn", scheduled.append)
    service.schedule_stale_refresh(policy)
    assert scheduled == []
    results = iter([seen(), QuotaResult(reason="timeout")])
    monkeypatch.setattr(service, "_probe", lambda *_: next(results))
    assert service.refresh("codex").snapshot
    clock.update(monotonic=299, utc=NOW + 299)
    service.schedule_stale_refresh(policy)
    assert scheduled == []
    clock.update(monotonic=300, utc=NOW + 300)
    service.schedule_stale_refresh(policy, ("codex", "codex", "kimi"))
    assert scheduled == ["codex"]
    assert service.refresh("codex").reason == "timeout"
    clock.update(monotonic=329, utc=NOW + 329)
    service.schedule_stale_refresh(policy)
    assert scheduled == ["codex"]
    clock.update(monotonic=330, utc=NOW + 330)
    service.schedule_stale_refresh(policy)
    assert scheduled == ["codex", "codex"]


def test_observe_after_turn_cooldown_nonfatal_and_schedule(tmp_path, monkeypatch):
    binaries = {}
    for name in ("codex", "kimi", "agy"):
        exe = tmp_path / f"fake-{name}"
        exe.write_text("#!/bin/sh\nexit 0\n")
        exe.chmod(0o700)
        binaries[name] = str(exe)
    routes = {
        name: Route(name, str(tmp_path / f"{name}-home"), "", binaries[name], "test")
        for name in ("codex", "kimi", "agy")
    }
    clock = {"mono": 5000.0, "utc": NOW}
    calls = {"codex": 0, "kimi": 0, "agy": 0}

    def make_service(state):
        svc = QuotaService(
            routes, RouteBinding(), state=state, cwd=str(tmp_path),
            monotonic_clock=lambda: clock["mono"],
            utc_clock=lambda: datetime.fromtimestamp(clock["utc"], UTC),
        )

        def fake_probe(route, key, _deadline):
            calls[route.family] += 1
            stamp = datetime.fromtimestamp(clock["utc"], UTC).isoformat()
            future = datetime.fromtimestamp(clock["utc"] + 3600, UTC).isoformat()
            later = datetime.fromtimestamp(clock["utc"] + 86400, UTC).isoformat()
            if route.family == "kimi":
                return QuotaResult(parse_kimi_quota(200, kimi_windows(ratio=0.3, reset=future), stamp))
            if route.family == "agy":
                return QuotaResult(parse_agy_quota(0, agy_payload(
                    agy_group("Gemini Models", agy_bucket("gemini-5h", "5h", 0.7, future),
                              agy_bucket("gemini-weekly", "weekly", 0.85, later)),
                    agy_group("Claude and GPT models", agy_bucket("3p-5h", "5h", 0.9, future),
                              agy_bucket("3p-weekly", "weekly", 0.95, later)),
                ), stamp))
            return QuotaResult(reason="unsupported", probed=False)

        monkeypatch.setattr(svc, "_probe", fake_probe)
        return svc

    with open_state(tmp_path / "state") as state:
        svc = make_service(state)
        # Codex live_probe uses 60s cooldown.
        def codex_live(_route, key, _deadline):
            calls["codex"] += 1
            stamp = datetime.fromtimestamp(clock["utc"], UTC).isoformat()
            return QuotaResult(parse_codex_quota(
                codex_windows({"remainingPercent": 72, "windowDurationMins": 300},
                              {"remainingPercent": 65, "windowDurationMins": 10080}),
                stamp,
            ), program=key.program)

        assert svc.observe_after_turn("codex", live_probe=codex_live).snapshot is not None
        assert calls["codex"] == 1
        clock["mono"] += 30
        clock["utc"] += 30
        assert svc.observe_after_turn("codex", live_probe=codex_live) is None
        assert calls["codex"] == 1
        clock["mono"] += 35
        clock["utc"] += 35
        assert svc.observe_after_turn("codex", live_probe=codex_live).snapshot is not None
        assert calls["codex"] == 2

        # Kimi & AGY share 5-minute durable SQLite TTL cooldown across instances.
        assert svc.observe_after_turn("kimi").snapshot is not None
        assert svc.observe_after_turn("agy").snapshot is not None
        assert (calls["kimi"], calls["agy"]) == (1, 1)
        svc2 = make_service(state)
        clock["mono"] += 120
        clock["utc"] += 120
        assert svc2.observe_after_turn("kimi") is None
        assert svc2.observe_after_turn("agy") is None
        assert (calls["kimi"], calls["agy"]) == (1, 1)

        # Past 5 minutes, background schedule_post_turn updates shared SQLite and joins cleanly on stop().
        clock["mono"] += 200
        clock["utc"] += 200
        assert svc2.schedule_post_turn("kimi") is True
        assert svc2.schedule_post_turn("agy") is True
        deadline = monotonic() + 3.0
        while (calls["kimi"], calls["agy"]) != (2, 2) and monotonic() < deadline:
            import time
            time.sleep(0.01)
        svc2.stop()
        assert (calls["kimi"], calls["agy"]) == (2, 2)

        # Non-fatal when live_probe raises unexpected error.
        clock["mono"] += 100
        clock["utc"] += 100
        assert svc.observe_after_turn("codex", live_probe=lambda *_: (_ for _ in ()).throw(RuntimeError("boom"))) is None
        svc.stop()


def test_stale_providers_binding_change_newer_sqlite_incomplete_and_shutdown_race(tmp_path, monkeypatch):
    from chancery.agents import quota_cache

    exe = tmp_path / "fake-codex"
    exe.write_text("#!/bin/sh\nexit 0\n")
    exe.chmod(0o700)
    routes = {"codex": Route("codex", str(tmp_path / "codex-home"), "", str(exe), "test")}
    clock = {"mono": 2000.0, "utc": NOW}

    def make_service(state):
        return QuotaService(
            routes, RouteBinding(), state=state, cwd=str(tmp_path),
            monotonic_clock=lambda: clock["mono"],
            utc_clock=lambda: datetime.fromtimestamp(clock["utc"], UTC),
        )

    raw_a = b'schema=1\n[delegation.subscriptions.a]\nprovider="codex"\nplan="pro"\nbilling_model="subscription"\naccount_scope="acct-a"\n'
    raw_b = b'schema=1\n[delegation.subscriptions.b]\nprovider="codex"\nplan="pro"\nbilling_model="subscription"\naccount_scope="acct-b"\n'
    policy_a = parse_policy(raw_a)
    policy_b = parse_policy(raw_b)
    with open_state(tmp_path / "state") as state:
        # 1. Policy binding change must NOT inherit old binding's failure/method_unsupported cooldown.
        publish_fixture_policy(state.root, raw_a)
        svc = make_service(state)
        monkeypatch.setattr(svc, "_probe", lambda *_: QuotaResult(reason="method_unsupported"))
        assert svc.refresh("codex").reason == "method_unsupported"
        with state.read() as db:
            assert svc.stale_providers(policy_a, ("codex",), db=db) == ()
        publish_fixture_policy(state.root, raw_b)
        with state.read() as db:
            assert svc.stale_providers(policy_b, ("codex",), db=db) == ("codex",)

        # 2. Newer incomplete SQLite snapshot overrides older in-memory complete snapshot during nonblocking refresh.
        calls = {"count": 0}
        t0 = clock["utc"]
        snap_complete = parse_codex_quota(
            codex_windows({"remainingPercent": 80, "windowDurationMins": 300, "resetsAt": t0 + 3600},
                          {"remainingPercent": 90, "windowDurationMins": 10080, "resetsAt": t0 + 86400}),
            datetime.fromtimestamp(t0, UTC).isoformat(),
        )
        monkeypatch.setattr(svc, "_probe", lambda *_: (calls.__setitem__("count", calls["count"] + 1)
                                                        or QuotaResult(snap_complete)))
        assert svc.refresh("codex").snapshot is not None
        assert calls["count"] == 1
        # Another process writes a newer T+35s incomplete snapshot to SQLite.
        clock["mono"] += 35
        clock["utc"] += 35
        raw_inc = parse_codex_quota(
            codex_windows({"remainingPercent": 75, "windowDurationMins": 300, "resetsAt": t0 + 3600}),
            datetime.fromtimestamp(clock["utc"], UTC).isoformat(),
        )
        snap_incomplete = QuotaSnapshot(raw_inc.source, raw_inc.observed_at,
                                        (Group(raw_inc.groups[0].group, raw_inc.groups[0].windows, complete=False),))
        quota_cache.merge(state, svc.route_key("codex"), snap_incomplete, policy=policy_b,
                          clock=lambda: datetime.fromtimestamp(clock["utc"], UTC))
        # At T+70s (35s after incomplete snapshot, still < 300s after T0), nonblocking refresh MUST re-probe.
        clock["mono"] += 35
        clock["utc"] += 35
        snap_recovered = parse_codex_quota(
            codex_windows({"remainingPercent": 74, "windowDurationMins": 300, "resetsAt": t0 + 3600},
                          {"remainingPercent": 89, "windowDurationMins": 10080, "resetsAt": t0 + 86400}),
            datetime.fromtimestamp(clock["utc"], UTC).isoformat(),
        )
        monkeypatch.setattr(svc, "_probe", lambda *_: (calls.__setitem__("count", calls["count"] + 1)
                                                        or QuotaResult(snap_recovered)))
        with state.read() as db:
            assert svc.stale_providers(policy_b, ("codex",), db=db) == ("codex",)
        assert svc.refresh("codex", nonblocking=True).snapshot is not None
        assert calls["count"] == 2
        svc.stop()

        # 3. schedule_post_turn racing with stop() never raises RuntimeError or logs bogus shutdown audit failures.
        for _ in range(10):
            racer = make_service(state)
            gate_event = Event()
            def slow_probe(*_):
                gate_event.wait(0.05)
                return QuotaResult(snap_recovered)
            monkeypatch.setattr(racer, "_probe", slow_probe)
            racer.schedule_post_turn("codex")
            racer.stop()
            gate_event.set()
        with state.read() as db:
            bad = db.execute(
                "SELECT count(*) FROM call_audit WHERE tool='quota_probe' AND json_extract(output_json,'$.reason')='route_mismatch'"
            ).fetchone()[0]
            assert bad == 0

        # 4. _take(visible=...) preserves a fresher concurrent failure cooldown and respects binding_changed + same_binding.
        svc_take = make_service(state)
        key = svc_take.route_key("codex")
        from chancery.agents import quota_history
        from chancery.agents.quota_service import _Entry
        binding_b = quota_history.binding_id(policy_b, key)
        with state.read() as db:
            stale_visible = svc_take._visible_entry(key, db, policy=policy_b, apply_vetoes=False)
        monkeypatch.setattr(svc_take, "_probe", lambda *_: QuotaResult(reason="timeout"))
        # Move clock past TTL so first call fails and records directed attempt at current clock.
        clock["mono"] += 400
        clock["utc"] += 400
        assert svc_take.refresh("codex", nonblocking=True).reason == "timeout"
        # A concurrent caller passing an older visible snapshot must NOT bypass the fresh 30s failure cooldown.
        assert svc_take._take(key, catalog=False, deadline=monotonic() + 5, nonblocking=True,
                              visible=stale_visible, binding_id=binding_b) is False
        # Even when visible.binding_changed=True, a fresh same-binding entry must NOT be wiped.
        assert svc_take._take(key, catalog=False, deadline=monotonic() + 5, nonblocking=True,
                              visible=_Entry(binding_changed=True), binding_id=binding_b) is False
        svc_take.stop()
