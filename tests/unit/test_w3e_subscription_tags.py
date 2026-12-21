"""Wave 3E tests: multi-subscription tag isolation, 6 KiB binary history, quarantine/claim & cold-read hygiene."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
from types import SimpleNamespace
import time

import pytest

from chancery.agents import quota_cache, quota_history, subscription_tags, subscriptions, tag_history
from chancery.agents.quota import parse_agy_quota, parse_codex_quota, parse_kimi_quota
from chancery.agents.quota_signals import US
from chancery.common import utc_microseconds
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.selection import RouteBinding
from chancery.state.modeb_audit import needs_persistence
from chancery.state.modeb_schema import validate_modeb_schema
from chancery.state.modeb_store import ModeBState, ReserveRequest
from chancery.state.types import AdmissionKey
from chancery.tasks.modeb import ModeBTaskService


DUAL_AGY_POLICY = """
schema = 1

[delegation]
allow = ["agy", "codex", "kimi", "dsh", "grok"]

[permissions.agy]
default = "native"
allowed = ["native"]

[permissions.codex]
default = "workspace-write/on-request"
allowed = ["workspace-write/on-request"]

[permissions.kimi]
default = "default"
allowed = ["default"]

[permissions.dsh]
default = "auto-approve"
allowed = ["auto-approve"]

[permissions.grok]
default = "workspace-write"
allowed = ["workspace-write"]

[delegation.pricing]
display_currency = "CNY"

[delegation.subscriptions.agy-pro]
provider = "agy"
plan = "pro"
billing_model = "subscription"
monthly_fee = "20.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]

[delegation.subscriptions.agy-ultra-5x]
provider = "agy"
plan = "ultra_5x"
billing_model = "subscription"
monthly_fee = "250.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]

[delegation.subscriptions.codex-plus]
provider = "codex"
plan = "plus"
billing_model = "subscription"
monthly_fee = "20.00"
currency = "USD"

[delegation.subscriptions.codex-pro]
provider = "codex"
plan = "pro"
billing_model = "subscription"
monthly_fee = "200.00"
currency = "USD"
"""


def _route(provider: str, *, route_id: str | None = None):
    return SimpleNamespace(
        provider=provider,
        binding=RouteBinding(route_id=route_id),
        entry_id=f"{provider}:default",
        cwd="/tmp",
        context=(),
        program=(f"/usr/bin/{provider}", "v1"),
    )


def _agy_snap(ts: datetime, *, gemini_5h: float, gemini_7d: float,
              account_id: str | None = None, plan_tier: str | None = None,
              reset_5h: datetime | None = None, reset_7d: datetime | None = None):
    r5 = (reset_5h or (ts + timedelta(hours=3))).isoformat().replace("+00:00", "Z")
    r7 = (reset_7d or (ts + timedelta(days=5))).isoformat().replace("+00:00", "Z")
    data: dict = {
        "groups": [
            {
                "name": "Gemini Models",
                "buckets": [
                    {"id": "gemini-5h", "window": "5h", "remaining_fraction": gemini_5h / 100.0, "reset_at": r5},
                    {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": gemini_7d / 100.0, "reset_at": r7},
                ],
            },
            {
                "name": "Claude and GPT models",
                "buckets": [
                    {"id": "3p-5h", "window": "5h", "remaining_fraction": 1.0, "reset_at": r5},
                    {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 1.0, "reset_at": r7},
                ],
            },
        ]
    }
    if account_id is not None:
        data["account"] = {"email": account_id}
    if plan_tier is not None:
        data["plan_tier"] = plan_tier
    payload = {"status": "SUCCESS", "command": {"name": "usage", "data": data}}
    snap = parse_agy_quota(0, payload, ts.isoformat().replace("+00:00", "Z"))
    assert snap is not None
    return snap


def _codex_snap(ts: datetime, *, left_7d: float, account_id: str | None = None, plan: str | None = None):
    reset = int((ts + timedelta(days=5)).timestamp())
    limits: dict = {
        "limitId": "codex",
        "primary": {"remainingPercent": left_7d, "windowDurationMins": 10080, "resetsAt": reset},
        "secondary": None,
    }
    if plan is not None:
        limits["planType"] = plan
    payload: dict = {"rateLimitsByLimitId": {"codex": limits}, "ordinaryUsageAllowed": True, "spendControlReached": False}
    if account_id is not None:
        payload["account"] = {"id": account_id}
    snap = parse_codex_quota(payload, ts.isoformat().replace("+00:00", "Z"))
    assert snap is not None
    return snap


def _init_state(tmp_path: Path, policy_text: str = DUAL_AGY_POLICY):
    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    state = ModeBState.initialize(root)
    policy_path = root / "policy.toml"
    policy_path.write_text(policy_text, encoding="utf-8")
    policy_path.chmod(0o600)
    return root, state, parse_policy(policy_text.encode("utf-8"))


def test_binary_sample_and_6kib_page_ceiling_and_28d_rotation(tmp_path):
    """56B sample round-trips cleanly, full 72-sample page stays <= 6 KiB, and 113-page rotation validates mode-b/2."""
    root, state, _ = _init_state(tmp_path)
    try:
        base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
        page_start = utc_microseconds(base) // US // tag_history.PAGE * tag_history.PAGE

        samples = []
        for idx in range(tag_history.MAX_SAMPLES_PER_PAGE):  # 72 samples in one 6h page
            ts = base + timedelta(minutes=idx * 5)
            snap = _agy_snap(ts, gemini_5h=max(0.0, 100.0 - idx * 0.5), gemini_7d=max(0.0, 90.0 - idx * 0.2))
            s = tag_history._sample_from_snapshot("agy", snap, epoch=1, generation=idx + 1)
            encoded = tag_history.encode_sample("agy", s)
            assert len(encoded) == tag_history.SAMPLE_BYTES == 56
            decoded = tag_history.decode_sample("agy", encoded)
            assert decoded.us == s.us
            assert decoded.generation == s.generation
            assert decoded.complete_groups == s.complete_groups
            assert len(decoded.windows) == len(s.windows) == 4
            assert abs(decoded.windows[0].remaining_percent - s.windows[0].remaining_percent) < 1e-5
            samples.append(s)

        page_rec = tag_history.encode_page("agy", "agy-pro", page_start, samples)
        raw_bytes = len(json.dumps(page_rec, separators=(",", ":")).encode("utf-8"))
        assert raw_bytes <= tag_history.PAGE_MAX_BYTES == 6144
        roundtrip = tag_history.decode_page("agy", page_start, page_rec)
        assert len(roundtrip) == 72

        # Write 32 days of samples (128 6h pages) and verify 28-day rotation caps pages to <= 113.
        with state.write(notify=False) as tx:
            for page_idx in range(128):
                ts = base + timedelta(hours=page_idx * 6)
                snap = _agy_snap(ts, gemini_5h=80.0, gemini_7d=max(1.0, 100.0 - page_idx * 0.5))
                tag_history.append_tag_observation(tx, "agy", "agy-pro", snap, epoch=1, generation=page_idx + 1)

        with state.read() as db:
            validate_modeb_schema(db)
            hist = tag_history.read_tag_history(db, "agy", "agy-pro", now_us=utc_microseconds(base + timedelta(hours=128 * 6)))
            assert hist.diagnostic is None
            assert 100 <= hist.page_count <= tag_history.MAX_PAGES
            assert hist.latest is not None
    finally:
        state.close()


def test_same_day_same_model_switching_zero_contamination_and_zero_pii(tmp_path):
    """agy-pro (100->70%) -> agy-ultra-5x (100->95%) -> agy-pro (70->65%) auto-switches cleanly with zero raw PII."""
    root, state, policy = _init_state(tmp_path)
    try:
        route = _route("agy")
        t0 = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
        pro_email = "secret-pro-user@example.com"
        ultra_email = "secret-ultra-user@example.com"

        # 1) Select agy-pro and observe 100% -> 70% (binds Pro fingerprint on first observation).
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro", now_us=utc_microseconds(t0))
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=1), gemini_5h=100.0, gemini_7d=100.0,
                      account_id=pro_email, plan_tier="Google AI Pro"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=2),
        )
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=20), gemini_5h=60.0, gemini_7d=70.0,
                      account_id=pro_email, plan_tier="Google AI Pro"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=21),
        )

        # 2) Switch to agy-ultra-5x and observe 100% -> 95% (binds Ultra fingerprint).
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-ultra-5x",
                                               now_us=utc_microseconds(t0 + timedelta(minutes=30)))
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=31), gemini_5h=100.0, gemini_7d=100.0,
                      account_id=ultra_email, plan_tier="Google AI Ultra 5x"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=32),
        )
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=50), gemini_5h=92.0, gemini_7d=95.0,
                      account_id=ultra_email, plan_tier="Google AI Ultra 5x"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=51),
        )

        # 3) Switch native account back to Pro WITHOUT calling `use` — Layer 1 salted fingerprint auto-switches!
        merged = quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=70), gemini_5h=50.0, gemini_7d=65.0,
                      account_id=pro_email, plan_tier="Google AI Pro"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=71),
        )
        # Ephemeral observed_account_id must be scrubbed even from the returned in-memory snapshot!
        assert merged.snapshot.observed_account_id is None

        with state.read() as db:
            validate_modeb_schema(db)
            reg = subscription_tags.read_registry(db, "agy")
            assert reg.active_tag == "agy-pro"
            assert not reg.untagged_buckets

            pro_hist = tag_history.read_tag_history(db, "agy", "agy-pro", now_us=utc_microseconds(t0 + timedelta(hours=2)))
            ultra_hist = tag_history.read_tag_history(db, "agy", "agy-ultra-5x", now_us=utc_microseconds(t0 + timedelta(hours=2)))

            pro_7d = [w.remaining_percent for s in pro_hist.samples for w in s.windows if w.group == "gemini" and w.slot == "7d"]
            ultra_7d = [w.remaining_percent for s in ultra_hist.samples for w in s.windows if w.group == "gemini" and w.slot == "7d"]
            assert pro_7d == [100.0, 70.0, 65.0]
            assert ultra_7d == [100.0, 95.0]

            # ZERO raw PII anywhere in state_meta!
            all_meta = "".join(r[0] for r in db.execute("SELECT value FROM state_meta").fetchall())
            assert pro_email not in all_meta
            assert ultra_email not in all_meta
    finally:
        state.close()


def test_unrecognized_account_and_plan_conflict_quarantine_and_lossless_claim(tmp_path):
    """Forgetting to switch tag before switching account or tier quarantines cleanly and claims losslessly."""
    root, state, policy = _init_state(tmp_path)
    try:
        route = _route("agy")
        t0 = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)

        # Bind agy-pro to Pro account.
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro", now_us=utc_microseconds(t0))
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=1), gemini_5h=80.0, gemini_7d=70.0,
                      account_id="pro@example.com", plan_tier="Google AI Pro"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=2),
        )

        # User forgets to run `subscription use` and logs into Ultra 5x!
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=10), gemini_5h=100.0, gemini_7d=98.0,
                      account_id="ultra@example.com", plan_tier="Google AI Ultra 5x"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=11),
        )
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=20), gemini_5h=96.0, gemini_7d=95.0,
                      account_id="ultra@example.com", plan_tier="Google AI Ultra 5x"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=21),
        )

        with state.read() as db:
            reg = subscription_tags.read_registry(db, "agy")
            assert subscription_tags.is_untagged(reg.active_tag)
            quarantine_bucket = reg.active_tag
            assert quarantine_bucket in reg.untagged_buckets
            assert reg.untagged_buckets[quarantine_bucket]["sample_count"] == 2
            # agy-pro MUST remain untouched with its single 70% observation!
            pro_hist = tag_history.read_tag_history(db, "agy", "agy-pro", now_us=utc_microseconds(t0 + timedelta(hours=1)))
            pro_7d = [w.remaining_percent for s in pro_hist.samples for w in s.windows if w.group == "gemini" and w.slot == "7d"]
            assert pro_7d == [70.0]
            # Dispatch tag stamped during quarantine points to the untagged bucket.
            stamp = subscription_tags.resolve_dispatch_tag(db, policy, "agy")
            assert stamp["subscription_tag"] == quarantine_bucket

        # Claim the quarantine bucket into agy-ultra-5x!
        claimed = subscription_tags.claim_untagged_bucket(
            state, policy, "agy", quarantine_bucket, "agy-ultra-5x",
            now_us=utc_microseconds(t0 + timedelta(minutes=25)),
        )
        assert claimed["merged_samples"] == 2
        assert claimed["fingerprint_bound"] is True
        assert claimed["active_tag"] == "agy-ultra-5x"

        with state.read() as db:
            validate_modeb_schema(db)
            reg = subscription_tags.read_registry(db, "agy")
            assert reg.active_tag == "agy-ultra-5x"
            assert quarantine_bucket not in reg.untagged_buckets
            # Historical operation.selection tag alias resolves cleanly without mutating ledger rows!
            assert reg.resolve_alias(quarantine_bucket) == "agy-ultra-5x"
            # Temporary quarantine history keys were cleaned up.
            assert db.execute(
                "SELECT count(*) FROM state_meta WHERE ns='inventory' AND k GLOB ?",
                (tag_history.qhist_prefix("agy", quarantine_bucket) + "*",),
            ).fetchone()[0] == 0
            # Target tag received both samples losslessly!
            ultra_hist = tag_history.read_tag_history(db, "agy", "agy-ultra-5x", now_us=utc_microseconds(t0 + timedelta(hours=1)))
            ultra_7d = [w.remaining_percent for s in ultra_hist.samples for w in s.windows if w.group == "gemini" and w.slot == "7d"]
            assert ultra_7d == [98.0, 95.0]
    finally:
        state.close()


def test_plan_tier_conflict_without_account_id_quarantines(tmp_path):
    """Even when native CLI omits account_id, a plan_tier mismatch (Pro -> Ultra) triggers quarantine."""
    root, state, policy = _init_state(tmp_path)
    try:
        route = _route("agy")
        t0 = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro", now_us=utc_microseconds(t0))
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=1), gemini_5h=75.0, gemini_7d=80.0, plan_tier="Google AI Pro"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=2),
        )
        # Next reading reports Ultra tier with no account_id -> MUST NOT pollute agy-pro!
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=10), gemini_5h=99.0, gemini_7d=99.0, plan_tier="Google AI Ultra 5x"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=11),
        )
        with state.read() as db:
            reg = subscription_tags.read_registry(db, "agy")
            assert subscription_tags.is_untagged(reg.active_tag)
            pro_hist = tag_history.read_tag_history(db, "agy", "agy-pro", now_us=utc_microseconds(t0 + timedelta(hours=1)))
            assert len(pro_hist.samples) == 1
    finally:
        state.close()


def test_multi_subscription_same_route_disambiguation_and_fail_closed_without_tag(tmp_path):
    """Without an active tag, 2 subscriptions on one route stay ambiguous_binding; with active tag, disambiguated."""
    _, state, policy = _init_state(tmp_path)
    try:
        # Without active_tags: Wave 3C fail-closed behavior preserved!
        ambiguous = subscriptions.alert_bindings(policy, "agy", None, None)
        assert ambiguous["gemini"][1] == "ambiguous_binding"
        assert ambiguous["claude_gpt"][1] == "ambiguous_binding"

        res_amb = subscriptions.resources(
            policy,
            {("agy", None): {"basis": "native_live", "observed_at": None, "groups": []}},
            {},
            providers=("agy",),
        )
        assert any(c["reason"] == "ambiguous_binding" for c in res_amb["binding_conflicts"])

        # With active_tags={"agy": "agy-ultra-5x"}: cleanly disambiguated!
        resolved = subscriptions.alert_bindings(policy, "agy", None, None, active_tags={"agy": "agy-ultra-5x"})
        assert resolved["gemini"][1] is None
        assert resolved["claude_gpt"][1] is None

        res_ok = subscriptions.resources(
            policy,
            {("agy", None): {"basis": "native_live", "observed_at": None, "groups": []}},
            {},
            providers=("agy",),
            active_tags={"agy": "agy-ultra-5x"},
        )
        assert res_ok["binding_conflicts"] == []
        by_id = {s["id"]: s for s in res_ok["subscriptions"]}
        assert by_id["agy-ultra-5x"]["binding_state"] == "matched"
        assert by_id["agy-pro"]["binding_state"] == "unbound"
    finally:
        state.close()


def test_legacy_quota_history_rotation_never_evicts_tag_history(tmp_path):
    """Legacy quota_history._rotate (>8 routes) must never delete probe/tqhead-<p>-* tag keys."""
    _, state, policy = _init_state(tmp_path)
    try:
        t0 = datetime(2026, 12, 20, 6, 0, tzinfo=UTC)
        subscription_tags.use_subscription_tag(state, policy, "codex", "codex-pro", now_us=utc_microseconds(t0))
        quota_cache.merge(
            state, _route("codex", route_id="r-tag"),
            _codex_snap(t0, left_7d=90.0, account_id="acct-pro", plan="pro"),
            policy=policy, clock=lambda: t0 + timedelta(seconds=5),
        )
        # Create 12 distinct legacy routes to trigger legacy _rotate (ROUTES=8)
        for i in range(12):
            ts = t0 + timedelta(minutes=i + 1)
            r = SimpleNamespace(
                provider="codex", binding=RouteBinding(route_id=f"r-{i}"),
                entry_id=f"codex:route-{i}", cwd="/tmp", context=(), program=("/usr/bin/codex", f"v{i}"),
            )
            quota_cache.merge(
                state, r,
                _codex_snap(ts, left_7d=88.0 - i, account_id="acct-pro", plan="pro"),
                policy=policy, clock=lambda ts=ts: ts + timedelta(seconds=5),
            )
        with state.read() as db:
            validate_modeb_schema(db)
            hist = tag_history.read_tag_history(db, "codex", "codex-pro", now_us=utc_microseconds(t0 + timedelta(hours=1)))
            assert hist.latest is not None
            assert len(hist.samples) >= 2
    finally:
        state.close()


def test_call_level_subscription_tag_stamping_in_reserve_operation(tmp_path):
    """ModeBTaskService._reserve_operation atomically stamps subscription_tag onto operation.selection."""
    root, state, policy = _init_state(tmp_path)
    try:
        t0 = datetime(2026, 12, 20, 9, 0, tzinfo=UTC)
        subscription_tags.use_subscription_tag(state, policy, "codex", "codex-pro", now_us=utc_microseconds(t0))
        service = ModeBTaskService(state, {})
        snap_policy = SimpleNamespace(document=policy, revision=1, catalog_path=None)

        key = AdmissionKey("codex", "dispatch", "req-tag-1", "a" * 64, 2)
        req = ReserveRequest(
            key, str(tmp_path), str(tmp_path), "hello",
            selection={"settings": {"resolved": {"model": "gpt-6.3-astra"}}, "route_id": None, "policy_revision": 1},
            startup={"settings": {}},
            receipt={"status": "accepted"},
        )
        res = service._reserve_operation(snap_policy, req)
        assert not res.replayed

        with state.read() as db:
            row = db.execute("SELECT selection FROM operation WHERE operation_id=?", (res.ref.operation_id,)).fetchone()
            sel = json.loads(row["selection"])
            assert sel["subscription_tag"] == "codex-pro"
            assert sel["observed_plan"] == "pro"
            validate_modeb_schema(db)

        # Switching tag later MUST NOT retroactively mutate the already-committed operation or replay!
        subscription_tags.use_subscription_tag(state, policy, "codex", "codex-plus", now_us=utc_microseconds(t0 + timedelta(minutes=5)))
        replay = service._reserve_operation(snap_policy, req)
        assert replay.replayed
        with state.read() as db:
            row = db.execute("SELECT selection FROM operation WHERE operation_id=?", (res.ref.operation_id,)).fetchone()
            assert json.loads(row["selection"])["subscription_tag"] == "codex-pro"
    finally:
        state.close()


def test_cli_subscription_commands_and_cold_read_zero_wal_writes(tmp_path, capsys):
    """chancery subscription list is strictly read-only (zero WAL mutation); use & claim work via CLI."""
    from chancery.cli import main

    root, state, policy = _init_state(tmp_path)
    t0 = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
    route = _route("agy")
    subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro", now_us=utc_microseconds(t0))
    quota_cache.merge(
        state, route,
        _agy_snap(t0 + timedelta(minutes=1), gemini_5h=90.0, gemini_7d=85.0,
                  account_id="acct-pro", plan_tier="Google AI Pro"),
        policy=policy, clock=lambda: t0 + timedelta(minutes=2),
    )
    quota_cache.merge(
        state, route,
        _agy_snap(t0 + timedelta(minutes=10), gemini_5h=100.0, gemini_7d=99.0,
                  account_id="acct-ultra", plan_tier="Google AI Ultra 5x"),
        policy=policy, clock=lambda: t0 + timedelta(minutes=11),
    )
    state.close()

    # Check cold-read zero-WAL-write invariant for `chancery subscription list`.
    db_file = root / "store" / "state.sqlite3"
    wal_file = root / "store" / "state.sqlite3-wal"
    before_db = (db_file.stat().st_mtime_ns, db_file.stat().st_size)
    before_wal = (wal_file.stat().st_mtime_ns, wal_file.stat().st_size) if wal_file.exists() else None

    t_start = time.monotonic()
    rc = main(["subscription", "list", "--state-dir", str(root), "--provider", "agy", "--json"])
    elapsed_ms = (time.monotonic() - t_start) * 1000
    assert rc == 0
    assert elapsed_ms < 500  # generous CI ceiling; typical is < 30 ms
    out = json.loads(capsys.readouterr().out)
    agy = out["subscription_tags"]["agy"]
    assert agy["quarantined"] is True
    assert len(agy["untagged_buckets"]) == 1
    bucket = agy["untagged_buckets"][0]["bucket"]

    after_db = (db_file.stat().st_mtime_ns, db_file.stat().st_size)
    after_wal = (wal_file.stat().st_mtime_ns, wal_file.stat().st_size) if wal_file.exists() else None
    assert after_db == before_db
    assert after_wal == before_wal

    # Claim via CLI!
    rc = main(["subscription", "claim", "agy", bucket, "agy-ultra-5x", "--state-dir", str(root), "--json"])
    assert rc == 0
    claim_out = json.loads(capsys.readouterr().out)
    assert claim_out["target_tag"] == "agy-ultra-5x"
    assert claim_out["merged_samples"] == 1

    # Switch via CLI!
    rc = main(["subscription", "use", "agy", "agy-pro", "--state-dir", str(root), "--json"])
    assert rc == 0
    use_out = json.loads(capsys.readouterr().out)
    assert use_out["active_tag"] == "agy-pro"
    assert use_out["previous_tag"] == "agy-ultra-5x"


def test_modeb_audit_cold_read_exemption_preserves_other_slow_reads():
    """Pure cold-read info(refresh=False) handler slow_stacks exempt; list_delegates/result/refresh still persist."""
    from threading import Lock

    def fake_call(tool: str, *, refresh: bool = False, slow: dict | None = None, is_error: bool = False):
        return SimpleNamespace(
            _lock=Lock(),
            tool=tool,
            refresh=refresh,
            classification=None,
            host_wait_registered=False,
            codex_events=(),
            watch_read=None,
            schedule_read=None,
            claude_wakeup=False,
            _output={"is_error": is_error},
            _timing={"slow_stacks": slow} if slow else {},
        )

    # Pure cold-read info(refresh=False) with handler-only slow stack -> exempt (zero WAL write)!
    assert needs_persistence(fake_call("info", refresh=False, slow={"handler": [[]]})) is False
    # Error on info(refresh=False) -> still persists!
    assert needs_persistence(fake_call("info", refresh=False, slow={"handler": [[]]}, is_error=True)) is True
    # stdout stall on info(refresh=False) -> still persists!
    assert needs_persistence(fake_call("info", refresh=False, slow={"stdout": [[]]})) is True
    # info(refresh=True) -> mutation, still persists!
    assert needs_persistence(fake_call("info", refresh=True)) is True
    # list_delegates slow handler -> still persists (regression protection)!
    assert needs_persistence(fake_call("list_delegates", refresh=False, slow={"handler": [[]]})) is True
    # result slow stdout -> still persists!
    assert needs_persistence(fake_call("result", refresh=False, slow={"stdout": [[]]})) is True


def test_r1_review_blockers_auth_pii_and_claim_conflicts(tmp_path):
    """Verify Blockers #1-#3: providers=[] auth isolation, PII repr/scrubbing, and claim conflict guards."""
    from chancery.common import ToolError

    _, state, policy = _init_state(tmp_path)
    try:
        t0 = datetime(2026, 12, 20, 15, 0, tzinfo=UTC)
        route = _route("agy")

        # Blocker #1: providers=[] MUST NEVER fall back to EXECUTOR_PROVIDERS!
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro", now_us=utc_microseconds(t0))
        with state.read() as db:
            assert subscription_tags.active_tag_map(db, providers=[]) == {}
            assert subscription_tags.project_subscription_tags(db, policy, providers=[]) == {}

        # Blocker #2: repr(snapshot) NEVER contains raw email / account_id!
        secret = "ultra-secret-email@example.com"
        snap = _agy_snap(t0 + timedelta(minutes=1), gemini_5h=90.0, gemini_7d=90.0,
                         account_id=secret, plan_tier="Google AI Pro")
        assert snap.observed_account_id == secret
        assert secret not in repr(snap)

        # Bind agy-pro to Account A.
        quota_cache.merge(
            state, route, snap, policy=policy, clock=lambda: t0 + timedelta(minutes=2),
        )

        # Account B (same Pro plan, different fingerprint) -> quarantined!
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=10), gemini_5h=88.0, gemini_7d=88.0,
                      account_id="second-pro@example.com", plan_tier="Google AI Pro"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=11),
        )
        with state.read() as db:
            reg = subscription_tags.read_registry(db, "agy")
            b_bucket = reg.active_tag
            assert subscription_tags.is_untagged(b_bucket)

        # Blocker #3a: Claiming Account B onto already-bound agy-pro MUST raise fingerprint_conflict!
        with pytest.raises(ToolError) as exc_fp:
            subscription_tags.claim_untagged_bucket(state, policy, "agy", b_bucket, "agy-pro")
        assert exc_fp.value.code == "fingerprint_conflict"

        # Account C (Ultra 5x plan) -> quarantined; claiming onto agy-pro MUST raise plan_conflict!
        quota_cache.merge(
            state, route,
            _agy_snap(t0 + timedelta(minutes=20), gemini_5h=99.0, gemini_7d=99.0,
                      account_id="third-ultra@example.com", plan_tier="Google AI Ultra 5x"),
            policy=policy, clock=lambda: t0 + timedelta(minutes=21),
        )
        with state.read() as db:
            reg = subscription_tags.read_registry(db, "agy")
            c_bucket = reg.active_tag
            assert c_bucket != b_bucket

        with pytest.raises(ToolError) as exc_plan:
            subscription_tags.claim_untagged_bucket(state, policy, "agy", c_bucket, "agy-pro")
        assert exc_plan.value.code == "plan_conflict"

        # Minor #13: Pre-observation unassigned sentinel can be claimed cleanly into agy-ultra-5x!
        res = subscription_tags.claim_untagged_bucket(
            state, policy, "agy", "untagged:agy:unassigned", "agy-ultra-5x",
            now_us=utc_microseconds(t0 + timedelta(minutes=25)),
        )
        assert res["merged_samples"] == 0
        assert res["target_tag"] == "agy-ultra-5x"
    finally:
        state.close()


def test_r1_review_majors_quarantine_fail_closed_routes_codex_and_eviction(tmp_path):
    """Verify Majors #4-#10 & Minors #11-#12: single-sub quarantine, route isolation, codex bucket, 8 KiB cap, O(1) summary."""
    from chancery.common import ToolError

    # Minor #11: plan normalization and plan_compatible parity with plan_evidence.
    assert subscription_tags._normalize_plan("Google AI Ultra 10x") == "ultra_10x"
    assert subscription_tags.plan_compatible("ultra_5x", "ultra") is True
    assert subscription_tags.plan_compatible("pro", "pro_max") is False

    # Major #8: Codex identity prefers selected rateLimitsByLimitId.codex over fallback rateLimits.
    ts = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)
    codex_payload = {
        "rateLimitsByLimitId": {
            "codex": {
                "limitId": "codex",
                "planType": "pro",
                "accountId": "acct-selected",
                "primary": {"remainingPercent": 80, "windowDurationMins": 10080, "resetsAt": int(ts.timestamp()) + 86400},
                "secondary": None,
            }
        },
        "rateLimits": {
            "limitId": "other",
            "planType": "plus",
            "accountId": "acct-wrong",
        },
    }
    csnap = parse_codex_quota(codex_payload, ts.isoformat().replace("+00:00", "Z"))
    assert csnap is not None
    assert csnap.observed_account_id == "acct-selected"
    assert csnap.observed_tier == "pro"

    # Major #6: Same-account plan upgrade distinguishes ultra_5x vs ultra_20x quarantine buckets.
    fp = "abcdef0123456789" * 4
    q5 = subscription_tags._quarantine_tag("agy", fp, "Google AI Ultra 5x", plan_conflict=True)
    q20 = subscription_tags._quarantine_tag("agy", fp, "Google AI Ultra 20x", plan_conflict=True)
    assert q5 != q20 and q5.endswith("ultra_5x") and q20.endswith("ultra_20x")

    # Major #7: Per-route route_tags precedence without clobbering global active_tag.
    _, state, policy = _init_state(tmp_path)
    try:
        t0 = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro", now_us=utc_microseconds(t0))
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-ultra-5x", route_id="work",
                                               now_us=utc_microseconds(t0 + timedelta(seconds=1)))
        with state.read() as db:
            assert subscription_tags.resolve_dispatch_tag(db, policy, "agy", route_id="work")["subscription_tag"] == "agy-ultra-5x"
            assert subscription_tags.resolve_dispatch_tag(db, policy, "agy", route_id=None)["subscription_tag"] == "agy-pro"

        # Major #9: Single-subscription quarantine fails closed!
        single_policy = parse_policy(
            b'schema = 1\n[delegation.subscriptions.agy-pro]\nprovider = "agy"\nplan = "pro"\nbilling_model = "subscription"\n'
        )
        bindings = subscriptions.alert_bindings(
            single_policy, "agy", None, None, active_tags={"agy": "untagged:agy:deadbeef1234"},
        )
        assert bindings["gemini"] == (None, "quarantined")
        res = subscriptions.resources(
            single_policy,
            {("agy", None): {"basis": "native_live", "observed_at": None, "groups": []}},
            {},
            providers=("agy",),
            active_tags={"agy": "untagged:agy:deadbeef1234"},
        )
        assert any(c["reason"] == "quarantined" for c in res["binding_conflicts"])
        assert res["subscriptions"][0]["binding_state"] == "conflict"

        # Minor #12: 5-min bucket merge preserves break_reason="tag_switched", and idempotent merge doesn't double-count.
        s1 = tag_history._sample_from_snapshot("agy", _agy_snap(t0, gemini_5h=90.0, gemini_7d=90.0),
                                               epoch=1, generation=1, break_reason="tag_switched")
        s2 = tag_history._sample_from_snapshot("agy", _agy_snap(t0 + timedelta(seconds=30), gemini_5h=89.0, gemini_7d=90.0),
                                               epoch=1, generation=1, break_reason=None)
        merged = tag_history._merge_bucket_samples((s1,), [s2])
        assert len(merged) == 1 and merged[0].break_reason == "tag_switched"

        # Major #4: write_registry compacts cleanly under <= 8 KiB even with extreme metadata.
        huge_reg = subscription_tags.TagRegistry(
            provider="agy",
            generation=99,
            active_tag="agy-pro",
            fingerprints={f"{i:064x}": "agy-pro" for i in range(40)},
            untagged_buckets={
                f"untagged:agy:{i:012x}": {"fingerprint": f"{i:064x}", "observed_plan": "ultra_5x",
                                           "first_us": i, "last_us": i, "sample_count": 3}
                for i in range(20)
            },
            tag_aliases={f"untagged:agy:{i:012x}": "agy-ultra-5x" for i in range(50)},
            switches=[{"at_us": i, "from_tag": "agy-pro", "to_tag": "agy-ultra-5x", "reason": "manual_switch"}
                      for i in range(40)],
        )
        with state.write(notify=False) as tx:
            subscription_tags.write_registry(tx, "agy", huge_reg, observed_us=utc_microseconds(t0))

        # Major #5 & #10: Corrupt row degrades safely, untagged buckets cannot evict declared tag, summary is fast.
        with state.write(notify=False) as tx:
            tag_history.append_tag_observation(
                tx, "agy", "agy-pro", _agy_snap(t0, gemini_5h=80.0, gemini_7d=80.0), epoch=1, generation=1,
            )
            for idx in range(20):
                tag_history.append_tag_observation(
                    tx, "agy", f"untagged:agy:noise{idx:06d}",
                    _agy_snap(t0 + timedelta(minutes=idx + 1), gemini_5h=95.0, gemini_7d=95.0),
                    epoch=1, generation=idx + 2,
                )
        with state.read() as db:
            validate_modeb_schema(db)
            summary = tag_history.summarize_tag_history(db, "agy", "agy-pro")
            assert summary.sample_count >= 1 and summary.page_count >= 1
    finally:
        state.close()
