"""Contract tests for unified stale quota refresh and post-turn observation across all subscription providers."""

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import sys
from textwrap import dedent

from chancery.agents import quota_cache
from chancery.agents.quota import parse_agy_quota, parse_codex_quota, parse_kimi_quota
from chancery.agents.quota_service import QuotaService
from chancery.agents.routes import resolve_routes
from chancery.policy.selection import RouteBinding
from chancery.state.generation import open_state
from tests.contract.mcp_cases import accepted, eventually, settled
from tests.contract.test_quota_interfaces import PRIVATE, _agy, _assert_codex_wire, _codex, _kimi, _wire
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import begin_codex, final_turn, opening
from tests.fixtures.platform import require_loopback
from tests.peers.codex_frames import turn_steps
from tests.peers.control import BINARIES


def _hybrid_wrapper(path, acp_binary, quota_binary, quota_first_arg):
    path.write_text(f"#!{sys.executable}\n" + dedent(f"""
        import os
        import sys

        args = sys.argv[1:]
        target = {str(quota_binary)!r} if (args and args[0] == {quota_first_arg!r}) else {str(acp_binary)!r}
        os.execv(target, [target, *args])
    """), encoding="utf-8")
    path.chmod(0o700)
    return path


def test_default_info_quota_auto_refreshes_and_reuses_shared_cache_across_all_subscription_providers(default_lab):
    require_loopback()
    lab = default_lab
    codex = _codex(lab)
    kimi = _kimi(lab, "ok")
    agy = _agy(lab)
    lab.env["KIMI_CODE_HOME"] = kimi.home
    options = ("--codex-binary", codex, "--kimi-binary", kimi.path, "--agy-binary", agy)
    calls, requests = agy.with_suffix(".calls"), Path(kimi.path).with_suffix(".requests")

    first = lab.serve(*options, client_name="claude-code")
    # Explicit refresh=False never spawns probes.
    cold = first.call("info", section="quota", refresh=False)["quotas"]
    assert all(cold[name]["freshness"] == "unobserved" for name in ("codex", "kimi", "agy"))
    assert not _wire(codex) and not calls.exists() and not requests.exists()

    # Default info(section="quota") omits refresh and auto-refreshes all 3 unobserved subscription providers.
    warm = first.call("info", section="quota")["quotas"]
    for name in ("codex", "kimi", "agy"):
        assert warm[name]["freshness"] == "fresh"
        assert warm[name]["quota_scope"] == "shared_modeb_cache"
    assert PRIVATE not in json.dumps(warm)
    _assert_codex_wire(codex)
    assert requests.read_text().splitlines() == ["/api/v1/oauth/usage"]
    assert calls.read_text().splitlines() == ["usage --json"]

    # Second call in the same server AND a brand-new server process reuse the 5-minute shared SQLite cache with 0 probes
    # and zero WAL/file mutations on a fresh cache hit.
    again = first.call("info", section="quota")["quotas"]
    second = lab.serve(*options, client_name="claude-code")
    before = {str(p.relative_to(lab.root)): p.read_bytes() for p in lab.root.rglob("*") if p.is_file()}
    shared = second.call("info", section="quota")["quotas"]
    after = {str(p.relative_to(lab.root)): p.read_bytes() for p in lab.root.rglob("*") if p.is_file()}
    assert after == before
    for view in (again, shared):
        for name in ("codex", "kimi", "agy"):
            assert view[name]["freshness"] == "fresh"
            assert view[name]["quota_scope"] == "shared_modeb_cache"
            assert view[name]["observed_at"] == warm[name]["observed_at"]
    _assert_codex_wire(codex)
    assert requests.read_text().splitlines() == ["/api/v1/oauth/usage"]
    assert calls.read_text().splitlines() == ["usage --json"]
    assert first.close() == second.close() == 0


def test_default_info_quota_auto_refreshes_4h_stale_cache_for_all_subscription_providers(default_lab):
    require_loopback()
    lab = default_lab
    codex = _codex(lab)
    kimi = _kimi(lab, "ok")
    agy = _agy(lab)
    lab.env["KIMI_CODE_HOME"] = kimi.home
    options = ("--codex-binary", codex, "--kimi-binary", kimi.path, "--agy-binary", agy)

    # Seed 4-hour-old stale snapshots for all 3 subscription providers in shared SQLite.
    stale_at = (datetime.now(UTC) - timedelta(hours=4)).isoformat()
    reset_at = int((datetime.now(UTC) + timedelta(hours=2)).timestamp())
    reset_iso = datetime.fromtimestamp(reset_at, UTC).isoformat()
    routes = resolve_routes(
        {"codex_binary": str(codex), "kimi_binary": str(kimi.path), "agy_binary": str(agy)},
        env=lab.env, include_agy=True,
    )
    with open_state(lab.root) as state:
        svc = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)
        quota_cache.merge(state, svc.route_key("codex"), parse_codex_quota(
            {"rateLimitsByLimitId": {"codex": {"primary": {"remainingPercent": 89, "windowDurationMins": 300,
                                                           "resetsAt": reset_at}}}}, stale_at,
        ))
        quota_cache.merge(state, svc.route_key("kimi"), parse_kimi_quota(200, {
            "code": 0, "data": {"kind": "ok", "quota": {"usages": {
                "limit5h": {"usedRatio": 0.1, "resetAt": reset_iso},
            }}},
        }, stale_at))
        quota_cache.merge(state, svc.route_key("agy"), parse_agy_quota(0, {
            "status": "SUCCESS", "command": {"name": "usage", "data": {"groups": [
                {"name": "Gemini Models", "buckets": [{"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.99,
                                                       "reset_at": reset_iso}]},
            ]}},
        }, stale_at))
        svc.stop()

    mcp = lab.serve(*options, client_name="claude-code")
    cold = mcp.call("info", section="quota", refresh=False)["quotas"]
    assert all(cold[name]["freshness"] == "stale" for name in ("codex", "kimi", "agy"))
    assert cold["codex"]["groups"][0]["windows"][0]["remaining_percent"] == 89

    # Default call automatically detects all 3 stale caches and replaces them with live readings.
    refreshed = mcp.call("info", section="quota")["quotas"]
    for name in ("codex", "kimi", "agy"):
        assert refreshed[name]["freshness"] == "fresh"
        assert refreshed[name]["observed_at"] != stale_at
    assert refreshed["codex"]["groups"][0]["windows"][0]["remaining_percent"] == 15
    assert refreshed["agy"]["groups"][0]["windows"][0]["remaining_percent"] == 0
    assert mcp.close() == 0


def test_codex_post_turn_reads_live_pipe_rate_limits_without_spawning_or_leaking_private_data(lab):
    reset = int((datetime.now(UTC) + timedelta(hours=3)).timestamp())
    steps = opening(lab)
    steps[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    lab.peers.plan("codex", [
        *steps, *turn_steps(), *final_turn(lab),
        {"respond_to": {
            "recv": {"method": "account/rateLimits/read"},
            "send": {"result": {
                "rateLimitsByLimitId": {"codex": {
                    "primary": {"remainingPercent": 64, "windowDurationMins": 300, "resetsAt": reset},
                    "secondary": {"remainingPercent": 65, "windowDurationMins": 10080, "resetsAt": reset + 86400},
                    "spendControlReached": False,
                }},
                "ordinaryUsageAllowed": True,
                "email": PRIVATE,
                "accountId": PRIVATE,
            }},
        }},
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    settled(mcp, receipt["task_id"], stop="completed")

    # Wait for post-turn live pipe read to publish into shared SQLite cache (cold read proves no extra probe).
    quota = eventually(
        lambda: mcp.call("info", section="quota", provider="codex", refresh=False)["quotas"]["codex"],
        lambda row: row.get("freshness") == "fresh",
        timeout=5,
    )
    assert quota["quota_scope"] == "shared_modeb_cache"
    assert [w["remaining_percent"] for w in quota["groups"][0]["windows"]] == [64, 65]
    # Verified zero second Codex process spawned; account/rateLimits/read happened on connection 1 with no params.
    assert not lab.peers.events("codex", connection=2)
    reads = [msg for msg in lab.peers.received("codex", connection=1)
             if msg.get("method") == "account/rateLimits/read"]
    assert len(reads) == 1 and "params" not in reads[0]
    assert mcp.close() == 0
    assert PRIVATE not in json.dumps(quota)
    assert all(PRIVATE.encode() not in path.read_bytes() for path in lab.root.rglob("*") if path.is_file())


def test_codex_post_turn_rejects_mismatched_codex_home(lab):
    steps = opening(lab)
    steps[1]["send"]["result"]["codexHome"] = str(lab.directory / "other-codex-home")
    lab.peers.plan("codex", [*steps, *turn_steps(), *final_turn(lab)])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    settled(mcp, receipt["task_id"], stop="completed")
    # Wait for post-turn attempt to record route_mismatch without publishing stale/foreign data.
    quota = eventually(
        lambda: mcp.call("info", section="quota", provider="codex", refresh=False)["quotas"]["codex"],
        lambda row: (row.get("last_attempt") or {}).get("reason") == "route_mismatch",
        timeout=5,
    )
    assert quota["freshness"] == "unobserved"
    assert mcp.close() == 0


def test_agy_and_kimi_post_turn_trigger_nonblocking_shared_quota_refresh(default_lab, enable_agy):
    require_loopback()
    lab = default_lab
    agy_quota = _agy(lab)
    kimi_quota = _kimi(lab, "ok")
    lab.env["KIMI_CODE_HOME"] = kimi_quota.home
    agy_hybrid = _hybrid_wrapper(lab.directory / "hybrid-agy", BINARIES["agy"], agy_quota, "usage")
    kimi_hybrid = _hybrid_wrapper(lab.directory / "hybrid-kimi", BINARIES["kimi"], kimi_quota.path, "web")

    plan_acp(lab, "kimi", "Say hello", answer="hello")
    from tests.contract.test_v026_turn_evidence import _agy_plan
    _agy_plan(lab, answer="hello")

    mcp = lab.serve("--agy-binary", agy_hybrid, "--kimi-binary", kimi_hybrid, client_name="claude-code")
    assert mcp.call("info", section="quota", refresh=False)["quotas"]["agy"]["freshness"] == "unobserved"
    assert mcp.call("info", section="quota", refresh=False)["quotas"]["kimi"]["freshness"] == "unobserved"

    kimi_task = accepted(mcp.dispatch("kimi", instruction="Say hello"), "kimi")["task_id"]
    agy_task = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")["task_id"]
    settled(mcp, kimi_task)
    settled(mcp, agy_task)

    # Both subscription providers refresh shared cache asynchronously after turn completion.
    quotas = eventually(
        lambda: mcp.call("info", section="quota", refresh=False)["quotas"],
        lambda view: view["agy"]["freshness"] == "fresh" and view["kimi"]["freshness"] == "fresh",
        timeout=8,
    )
    assert quotas["agy"]["quota_scope"] == "shared_modeb_cache"
    assert quotas["kimi"]["quota_scope"] == "shared_modeb_cache"
    assert agy_quota.with_suffix(".calls").read_text().splitlines() == ["usage --json"]
    assert Path(kimi_quota.path).with_suffix(".requests").read_text().splitlines() == ["/api/v1/oauth/usage"]
    assert mcp.close() == 0
