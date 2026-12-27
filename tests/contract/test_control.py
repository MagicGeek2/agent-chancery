"""One private snapshot, scoped quota sharing, and controlled executable paths."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3

import pytest

from chancery.policy.store import inspect_policy_state, publish_policy, read_file
from chancery.state.generation import open_state
from tests.contract.mcp_cases import db_read, eventually, refused
from tests.contract.test_policy_impact import _manifest
from tests.contract.test_program_refresh import _binary, _calls
from tests.contract.test_quota_interfaces import (
    PRIVATE, _agy, _assert_codex_wire, _assert_reaped, _codex, _kimi, _permit_loopback, _wire,
)


def _control(lab, *args, expected=0):
    before = _manifest(lab.root)
    result = lab.cli("control", "--state-dir", lab.root, *args, "--json")
    assert result.returncode == expected, (result.stdout, result.stderr)
    assert "Traceback" not in result.stderr and PRIVATE not in result.stdout + result.stderr
    assert _manifest(lab.root) == before
    return json.loads(result.stdout)


def _refresh(lab, *args, expected=0):
    """A successful directed refresh may change only the inventory quota records."""
    def logical(_snapshot, db):
        return tuple(line for line in db.iterdump() if not line.startswith(
            tuple(f"INSERT INTO \"state_meta\" VALUES('inventory','probe/{prefix}-"
                  for prefix in ("quota", "qhead", "qhist", "subreg", "tqhead", "tqhist", "qejournal",
                                 "qbind", "ccbind", "acclink"))))

    before = _manifest(lab.root)
    baseline = inspect_policy_state(lab.root, logical)
    result = lab.cli("control", "--state-dir", lab.root, *args, "--json")
    assert result.returncode == expected, (result.stdout, result.stderr)
    assert "Traceback" not in result.stderr and PRIVATE not in result.stdout + result.stderr
    assert inspect_policy_state(lab.root, logical) == baseline
    after = _manifest(lab.root)
    db = Path("store/state.sqlite3")
    assert before[db][1] != after[db][1]
    assert after == {**before, db: after[db]}
    report = json.loads(result.stdout)
    assert report["quota_scope"] == "shared_modeb_cache"
    return report


def test_quota_refresh_is_directed_deduplicated_and_shared_across_registrations(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    agy, codex = _agy(lab), _codex(lab)
    flags = ("--agy-binary", agy, "--codex-binary", codex)
    calls = agy.with_suffix(".calls")
    first = _control(lab, *flags)
    assert not calls.exists() and not _wire(codex)
    assert first["quota_scope"] == "this_cli_process"
    assert first["native_quota"]["agy"]["freshness"] == "unobserved"
    assert first["native_quota"]["agy"]["read"]["arguments"] == {"section": "quota", "provider": "agy"}
    refreshed = _refresh(lab, *flags, "--refresh-quota", "agy", "--refresh-quota", "agy")
    assert refreshed["native_quota"]["agy"]["freshness"] == "fresh"
    assert refreshed["native_quota"]["agy"]["groups"][0]["state"] == "exhausted"
    assert refreshed["native_quota"]["codex"]["freshness"] == "unobserved"
    shared = _control(lab, *flags)["native_quota"]["agy"]
    assert shared["freshness"] == "fresh" and shared["quota_scope"] == "shared_modeb_cache"
    assert shared["observed_at"] == refreshed["native_quota"]["agy"]["observed_at"]
    other = _control(lab, *flags, "--route-id", "different")["native_quota"]["agy"]
    assert other["freshness"] == "fresh" and other["observed_at"] == shared["observed_at"]
    assert calls.read_text().splitlines() == ["usage --json"] and not _wire(codex)
    with open_state(lab.root) as state:
        publish_policy(state, b'schema=1\n[delegation]\ndeny=["agy"]',
                       expected_revision=read_file(lab.root).revision, source="policy_edit")
    blocked = _control(lab, *flags, "--refresh-quota", "agy", expected=1)
    assert blocked["refresh_errors"]["agy"]["code"] == "delegation_denied"
    assert calls.read_text().splitlines() == ["usage --json"]


def test_control_requires_explicit_refresh_to_reprobe_changed_program(default_lab):
    from chancery.agents.probe import gather, record_probes
    from chancery.agents.routes import resolve_routes

    lab = default_lab
    path = _binary(lab, "1.2.3")
    # Seed just this route, independently of other providers' shared startup deadline.
    routes = {"kimi": resolve_routes({"kimi_binary": str(path)}, cwd=lab.cwd, env=lab.env)["kimi"]}
    stamp, probes, _ = gather(routes, env=lab.env, mode="service_start")
    with open_state(lab.root) as state:
        record_probes(state, routes, probes, stamp, source="service_start")
    flags = ("--kimi-binary", path)
    assert _control(lab, *flags)["programs"]["kimi"]["version"] == "kimi 1.2.3"
    _binary(lab, "1.2.4")
    assert _control(lab)["programs"]["kimi"]["version"] is None
    assert _calls(lab) == ["--version"]
    assert _control(lab, *flags)["programs"]["kimi"]["status"] == "identity_changed"
    assert _calls(lab) == ["--version"]
    refreshed = _control(lab, *flags, "--agy-binary", _agy(lab, mode="bad-exit"),
                         "--refresh-quota", "agy", expected=1)["programs"]["kimi"]
    assert refreshed["version"] == "kimi 1.2.4" and refreshed["source"] == "version_refresh"
    assert _calls(lab) == ["--version", "--version"]


def test_directed_refresh_fails_visibly_and_leaves_other_providers_available(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    agy = _agy(lab, mode="bad-exit")
    args = ("--agy-binary", agy, "--refresh-quota", "agy")
    report = _control(lab, *args, expected=1)
    quota = report["native_quota"]["agy"]
    assert quota["freshness"] == "unobserved" and quota["last_attempt"]["outcome"] == "failed"
    assert report["refresh_errors"]["agy"]["reason"] == quota["last_attempt"]["reason"]
    assert report["native_quota"]["codex"]["freshness"] == "unobserved"
    assert report["slots"]["active"] == 0
    assert report["programs"]["agy"]["status"] == "unobserved"
    done = lab.cli("control", "--state-dir", lab.root, *args)
    assert done.returncode == 1 and PRIVATE not in done.stdout + done.stderr
    assert quota["last_attempt"]["reason"] in done.stdout


def test_temporary_deny_suppresses_new_display_probes_in_both_processes(default_lab):
    lab = default_lab
    agy = _agy(lab)
    service = lab.serve("--agy-binary", agy)
    request = ("policy", "override", "add", "deny", "agy", "--duration", "1h", "--apply",
               "--state-dir", lab.root, "--json")
    key = json.loads(lab.cli(*request).stdout)["override"]["id"]
    flags = ("--agy-binary", agy, "--refresh-quota", "agy")
    blocked = _control(lab, *flags, expected=1)
    assert blocked["refresh_errors"]["agy"]["code"] == "delegation_denied"
    refused(service.call("info", section="quota", provider="agy", refresh=True), "delegation_denied")
    calls = agy.with_suffix(".calls")
    assert not calls.exists()
    assert lab.cli("policy", "override", "revoke", key, "--apply", "--state-dir", lab.root).returncode == 0
    assert service.call("info", section="quota", provider="agy", refresh=True)["quotas"]["agy"]["freshness"] == "fresh"
    assert calls.read_text().splitlines() == ["usage --json"]
    # Both MCP replies publish their audit records asynchronously after stdout.
    # Take the CLI's before-image only once the other writer is finished.
    published = "SELECT count(*) FROM call_audit WHERE tool='info' AND published_seq IS NOT NULL"
    eventually(lambda: db_read(lab, published), lambda rows: rows == [(2,)])
    reused = _control(lab, "--agy-binary", agy)
    assert reused["native_quota"]["agy"]["freshness"] == "fresh"
    other = _control(lab, "--agy-binary", agy, "--route-id", "different")
    assert other["native_quota"]["agy"]["observed_at"] == reused["native_quota"]["agy"]["observed_at"]
    assert calls.read_text().splitlines() == ["usage --json"]
    assert service.close() == 0


def test_control_distinguishes_permanent_defaults_and_registration_restrictions(default_lab):
    lab = default_lab
    with open_state(lab.root) as state:
        publish_policy(state, b'''schema=1
[permissions.codex]
allowed=["native/native", "read-only/never"]
default="native/native"
[routes.review.permissions.codex]
allowed=["read-only/never"]
default="read-only/never"
[defaults.kimi]
model="kimi-code/k3"
effort="high"
[delegation]
deny=["dsh"]
''', expected_revision=read_file(lab.root).revision, source="policy_edit")
    flags = ("--route-id", "review", "--codex-allow-permission", "read-only/never")
    report = _control(lab, *flags)
    codex = report["policy"]["permissions"]["codex"]
    assert report["route_id"] == "review" and codex["effective"]["allowed"] == ["read-only/never"]
    assert codex["default"] == "native/native" and codex["effective"]["default"] == "read-only/never"
    narrower = _control(lab, "--route-id", "review", "--codex-allow-permission", "workspace-write/never")
    assert not narrower["policy"]["permissions"]["codex"]["effective"]["allowed"]
    assert report["slots"]["max_open"] is None
    assert set(report["slots"]["providers"]) == set(report["policy"]["permissions"])
    text = lab.cli("control", "--state-dir", lab.root, *flags)
    assert text.returncode == 0
    for value in ("permission=read-only/never", "Effective deny", 'model="kimi-code/k3"', 'effort="high"'):
        assert value in text.stdout


def test_control_local_pools_default_permissions_usage_and_text(default_lab):
    lab = default_lab
    with open_state(lab.root) as state:
        publish_policy(state, b'''schema=1
[delegation.concurrency]
max_open=7
[delegation.concurrency.providers.dsh]
max_active=2
first_session_burst=1
[delegation.budget.dsh]
max_cost_usd_month="1.75"
max_runs_5h=4
''', expected_revision=read_file(lab.root).revision, source="policy_edit")
    report = _control(lab)
    assert report["policy"]["permissions"]["dsh"]["effective"]["default"] == "auto-approve"
    assert report["slots"]["max_open"] == 7
    assert report["slots"]["providers"]["dsh"]["regular_available"] == 2
    assert report["tasks"] == [] and report["waiting_for_approval"] == 0
    month = report["recent_usage"]["dsh"]["cost_budget"]["windows"]["month"]
    assert (month["accounted_usd"], month["unpriced_or_unsettled"], month["remaining_upper_bound_usd"]) == (
        "0", 0, "1.75",
    )
    text = lab.cli("control", "--state-dir", lab.root)
    assert text.returncode == 0
    assert "posture=" not in text.stdout
    for value in ("max_runs_5h=4", "remaining <= USD 1.75", "process-local", "0/2"):
        assert value in text.stdout


def test_missing_and_invalid_control_do_not_initialize_or_upgrade(default_lab):
    lab = default_lab
    done = lab.cli("control", "--state-dir", lab.root)
    assert done.returncode and not lab.root.exists()
    with open_state(lab.root) as state:
        database = state.db_path
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("PRAGMA application_id=0")
    before = _manifest(lab.root)
    done = lab.cli("control", "--state-dir", lab.root)
    assert done.returncode and "Unrecognized state database" in done.stderr and before == _manifest(lab.root)


def test_control_drops_a_quota_reply_after_revocation_but_retains_the_local_cut(default_lab):
    lab = default_lab
    with open_state(lab.root):
        pass
    codex = _codex(lab, mode="gate")
    control = lab.start(lab.command, "control", "--state-dir", lab.root, "--codex-binary", codex,
                        "--refresh-quota", "codex", "--json", text=True)
    try:
        eventually(lambda: _wire(codex), lambda rows: any(r["method"] == "account/rateLimits/read" for r in rows))
        change = lab.cli("policy", "override", "add", "deny", "codex", "--duration", "5m", "--apply",
                         "--json", "--state-dir", lab.root)
        assert change.returncode == 0, change.stderr
        before = _manifest(lab.root)
    finally:
        (lab.directory / "release-quota").touch()
    out, err = control.communicate(timeout=10)
    assert control.returncode == 1 and PRIVATE not in out + err
    report = json.loads(out)
    assert not report["policy"].get("active_overrides")
    assert report["native_quota"]["codex"]["freshness"] == "unobserved"
    assert not report["native_quota"]["codex"]["groups"]
    assert report["refresh_errors"]["codex"]["code"] == "quota_unobserved"
    assert _manifest(lab.root) == before


@pytest.mark.parametrize("failed", [None, "codex", "kimi", "agy"])
def test_control_repeated_refreshes_share_only_successful_observations_across_routes(default_lab, failed):
    _permit_loopback()
    lab = default_lab
    with open_state(lab.root):
        pass
    codex = _codex(lab, mode="unsupported" if failed == "codex" else "ok")
    kimi = _kimi(lab, "redirect" if failed == "kimi" else "ok")
    agy = _agy(lab, mode="bad-exit" if failed == "agy" else "ok")
    lab.env["KIMI_CODE_HOME"] = kimi.home
    options = ("--codex-binary", codex, "--kimi-binary", kimi.path, "--agy-binary", agy)
    providers = ("codex", "kimi", "agy")
    refresh = [flag for name in providers * 2 for flag in ("--refresh-quota", name)]
    data = _refresh(lab, *options, *refresh, expected=int(failed is not None))
    assert set(data.get("refresh_errors", {})) == ({failed} if failed else set())
    assert set(data["native_quota"]) == set(providers)
    for name, item in data["native_quota"].items():
        if name == failed:
            assert item["freshness"] == "unobserved" and item["last_attempt"]["outcome"] == "failed"
        else:
            assert item["freshness"] == "fresh"
    same = _control(lab, *options)
    assert same["quota_scope"] == "shared_modeb_cache"
    for name, item in same["native_quota"].items():
        assert item["freshness"] == ("unobserved" if name == failed else "fresh")
        assert item["observed_at"] == data["native_quota"][name]["observed_at"]
        assert item["last_attempt"] is None
    again = _control(lab, *options, "--route-id", "different")
    for name, item in again["native_quota"].items():
        assert item["freshness"] == ("unobserved" if name == failed else "fresh")
        assert item["observed_at"] == same["native_quota"][name]["observed_at"]
        assert item["last_attempt"] is None
    _assert_codex_wire(codex)
    _assert_reaped(int(codex.with_suffix(".pid").read_text()))
    _assert_reaped(int(Path(kimi.path).with_suffix(".endpoint").read_text().split()[0]))
    assert Path(kimi.path).with_suffix(".requests").read_text().splitlines() == ["/api/v1/oauth/usage"]
    assert agy.with_suffix(".calls").read_text().splitlines() == ["usage --json"]
