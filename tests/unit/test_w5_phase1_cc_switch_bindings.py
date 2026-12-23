"""Wave 5 Phase 1 tests: subscription display_name, rename migration, P3-safe CC Switch sync & quota invalidation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from chancery.agents import cc_switch, provider_bindings, quota_cache, subscription_tags, tag_history
from chancery.agents.quota import parse_agy_quota, parse_codex_quota
from chancery.agents.quota_service import QuotaService
from chancery.common import ToolError, utc_microseconds
from chancery.policy.config import parse_policy
from chancery.policy.errors import InvalidPolicy
from chancery.policy.selection import RouteBinding
from chancery.state.generation import open_state
from chancery.state.modeb_schema import read_meta, validate_modeb_schema
from chancery.state.modeb_store import ModeBState
from chancery.usage.pricing import Pricing
from chancery.usage.quota_economics import evaluate_subscription_economics


PHASE1_POLICY = """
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

[delegation.subscriptions.bonde-james]
provider = "codex"
display_name = "Bonde James"
plan = "pro_200"
billing_model = "subscription"
monthly_fee = "200.00"
currency = "USD"

[delegation.subscriptions.spinningsnail]
provider = "codex"
display_name = "spinningsnail"
plan = "pro_200"
billing_model = "subscription"
monthly_fee = "200.00"
currency = "USD"

[delegation.subscriptions.team-alpha]
provider = "codex"
display_name = "team-alpha"
plan = "pro_100"
billing_model = "subscription"
monthly_fee = "100.00"
currency = "USD"

[delegation.subscriptions.agy-pro]
provider = "agy"
display_name = "SpinningSnail"
plan = "pro"
billing_model = "subscription"
monthly_fee = "20.00"
currency = "USD"
quota_groups = ["gemini", "claude_gpt"]
"""


def _route(provider: str, *, route_id: str | None = None):
    return SimpleNamespace(
        provider=provider,
        family=provider,
        binding=RouteBinding(route_id=route_id),
        entry_id=f"{provider}:default",
        cwd="/tmp",
        context=(),
        program=(f"/usr/bin/{provider}", "v1"),
        path=f"/usr/bin/{provider}",
        home="/tmp",
    )


def _codex_snap(
    ts: datetime,
    *,
    rem_5h: float = 80.0,
    rem_7d: float = 70.0,
    account_id: str | None = "acct-bonde",
    plan: str | None = "pro",
    allowed: bool = True,
):
    reset_5h = int((ts + timedelta(hours=4)).timestamp())
    reset_7d = int((ts + timedelta(days=5)).timestamp())
    limits: dict = {
        "limitId": "codex",
        "primary": {"remainingPercent": rem_5h, "windowDurationMins": 300, "resetsAt": reset_5h},
        "secondary": {"remainingPercent": rem_7d, "windowDurationMins": 10080, "resetsAt": reset_7d},
    }
    if plan is not None:
        limits["planType"] = plan
    payload: dict = {
        "rateLimitsByLimitId": {"codex": limits},
        "ordinaryUsageAllowed": allowed,
        "spendControlReached": not allowed,
    }
    if account_id is not None:
        payload["account"] = {"id": account_id}
    snap = parse_codex_quota(payload, ts.isoformat().replace("+00:00", "Z"))
    assert snap is not None
    return snap


def _agy_snap(ts: datetime, *, gemini_5h: float = 90.0, gemini_7d: float = 65.0):
    r5 = (ts + timedelta(hours=3)).isoformat().replace("+00:00", "Z")
    r7 = (ts + timedelta(days=5)).isoformat().replace("+00:00", "Z")
    data = {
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
    payload = {"status": "SUCCESS", "command": {"name": "usage", "data": data}}
    snap = parse_agy_quota(0, payload, ts.isoformat().replace("+00:00", "Z"))
    assert snap is not None
    return snap


def _enable_cc_switch_consent(state: ModeBState) -> None:
    with state.write(notify=False) as tx:
        tx.put_meta(
            "inventory",
            "config/settings",
            {
                "v": 1,
                "observed_us": utc_microseconds(datetime.now(UTC)),
                "settings": {
                    "cc_switch_consent": "yes",
                    "cc_switch_consent_scope": cc_switch.CONSENT_SCOPE_V2,
                    "consent_at": "2026-12-22T00:00:00.000000Z",
                },
            },
        )


def test_display_name_preserves_spaces_and_literal_hyphens_and_rejects_secrets():
    policy = parse_policy(PHASE1_POLICY.encode("utf-8"))
    assert policy.subscriptions["bonde-james"].display_name == "Bonde James"
    assert policy.subscriptions["team-alpha"].display_name == "team-alpha"
    assert policy.subscriptions["bonde-james"].plan == "pro_200"
    assert str(policy.subscriptions["bonde-james"].monthly_fee) == "200.00"
    assert policy.subscriptions["team-alpha"].plan == "pro_100"

    assert subscription_tags.slugify_subscription_tag("Bonde James") == "Bonde-James"
    assert subscription_tags.slugify_subscription_tag("team-alpha") == "team-alpha"
    assert subscription_tags.slugify_subscription_tag("My - Special  Name") == "My-Special-Name"

    for bad_name in ("alice@example.com", "sk-1234567890abcdef1234567890", "line1\nline2", "x" * 65, "   "):
        bad_toml = PHASE1_POLICY.replace('display_name = "Bonde James"', f'display_name = {json.dumps(bad_name)}')
        with pytest.raises(InvalidPolicy):
            parse_policy(bad_toml.encode("utf-8"))


def test_sanitize_display_name_and_standalone_cc_switch_module():
    assert cc_switch.sanitize_display_name("Bonde James") == "Bonde James"
    assert cc_switch.sanitize_display_name("team-alpha") == "team-alpha"
    assert cc_switch.sanitize_display_name("  Spinning  Snail  ") == "Spinning  Snail"
    assert cc_switch.sanitize_display_name("alice@example.com") is None
    assert cc_switch.sanitize_display_name("sk-ant-api03-secretvalue1234567890") is None
    assert cc_switch.sanitize_display_name("bad\x00name") is None
    assert cc_switch.sanitize_display_name("   ") is None
    assert cc_switch.sanitize_display_name("a" * 80) is None

    # cc_switch.py must run as `python -I -B cc_switch.py` with stdlib-only top-level imports.
    proc = subprocess.run(
        [sys.executable, "-I", "-B", "-c", f"import runpy; runpy.run_path({str(Path(cc_switch.__file__))!r})"],
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert proc.returncode == 0, proc.stderr


def test_cc_switch_guarded_child_extended_authorizer_blocks_meta_and_secrets(tmp_path):
    """Exercise guarded_child(include_extended=True) and authorize_extended directly (sandbox-safe)."""
    sentinel = "SUPER_SECRET_SENTINEL_VALUE_999"
    db = tmp_path / "cc-switch.db"
    conn = sqlite3.connect(db)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA wal_autocheckpoint=0")
        conn.execute("PRAGMA user_version=35")
        conn.execute(
            """CREATE TABLE providers (
                id TEXT NOT NULL, app_type TEXT NOT NULL, name TEXT NOT NULL,
                category TEXT, is_current BOOLEAN NOT NULL,
                cost_multiplier TEXT, provider_type TEXT,
                settings_config TEXT, meta TEXT, notes TEXT, website_url TEXT,
                PRIMARY KEY(id, app_type)
            )"""
        )
        conn.execute(
            "INSERT INTO providers VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "card-1", "codex", "Bonde James", "official", 1, "1.0", "codex_oauth",
                sentinel, json.dumps({"usage_script": sentinel}), sentinel, f"https://x/{sentinel}",
            ),
        )
        conn.commit()
        res = cc_switch.guarded_child(db, include_extended=True)
        assert res["status"] == "ok", res
        assert sentinel not in json.dumps(res)
        assert res["cards"] == [{
            "app_type": "codex",
            "card_id": "card-1",
            "name": "Bonde James",
            "category": "official",
            "db_is_current": True,
            "cost_multiplier": "1",
            "provider_type": "codex_oauth",
        }]
        conn.set_authorizer(cc_switch.authorize_extended)
        for forbidden in (
            "SELECT meta FROM providers",
            "SELECT json_extract(meta, '$.usage_script') FROM providers",
            "SELECT settings_config FROM providers",
            "SELECT notes FROM providers",
            "SELECT website_url FROM providers",
            "SELECT * FROM providers",
        ):
            with pytest.raises(sqlite3.DatabaseError, match="not authorized|prohibited"):
                conn.execute(forbidden)
    finally:
        conn.close()


def test_subscription_rename_lossless_migration_and_guards(tmp_path):
    policy = parse_policy(PHASE1_POLICY.encode("utf-8"))
    now = datetime(2026, 12, 22, 8, 0, tzinfo=UTC)
    route = _route("codex")

    with open_state(tmp_path) as state:
        # 1. Seed legacy implicit `codex-default` history + fingerprint for spinningsnail.
        base_policy = parse_policy(
            b"""
schema = 1
[delegation]
allow = ["codex"]
[permissions.codex]
default = "workspace-write/on-request"
allowed = ["workspace-write/on-request"]
"""
        )
        for idx in range(3):
            snap = _codex_snap(now + timedelta(minutes=idx * 5), rem_7d=40.0 - idx * 5.0, account_id="acct-snail")
            quota_cache.merge(state, route, snap, policy=base_policy, clock=lambda: now + timedelta(hours=1))

        # 2. Observe new active account `acct-bonde` under PHASE1_POLICY -> quarantined, then claim to bonde-james.
        snap_bonde = _codex_snap(now + timedelta(minutes=30), rem_7d=88.0, account_id="acct-bonde")
        quota_cache.merge(state, route, snap_bonde, policy=policy, clock=lambda: now + timedelta(hours=1))
        with state.read() as db:
            reg = subscription_tags.read_registry(db, "codex")
            assert len(reg.untagged_buckets) == 1
            bucket = next(iter(reg.untagged_buckets))
        claimed = subscription_tags.claim_untagged_bucket(state, policy, "codex", bucket, "bonde-james")
        assert claimed["active_tag"] == "bonde-james"

        # 3. Rename inactive `codex-default` -> `spinningsnail`: lossless merge, preserves active_tag=bonde-james.
        renamed = subscription_tags.rename_subscription_tag(state, policy, "codex", "codex-default", "spinningsnail")
        assert renamed["source_tag"] == "codex-default"
        assert renamed["target_tag"] == "spinningsnail"
        assert renamed["merged_samples"] == 3
        assert renamed["fingerprints_rebound"] == 1
        assert renamed["active_tag"] == "bonde-james"

        with state.read() as db:
            reg_after = subscription_tags.read_registry(db, "codex")
            assert reg_after.active_tag == "bonde-james"
            assert reg_after.resolve_alias("codex-default") == "spinningsnail"
            assert tag_history.summarize_tag_history(db, "codex", "codex-default").sample_count == 0
            assert tag_history.summarize_tag_history(db, "codex", "spinningsnail").sample_count == 3
            assert tag_history.summarize_tag_history(db, "codex", "bonde-james").sample_count == 1
            proj = subscription_tags.project_subscription_tags(db, policy, ("codex",))
            codex_proj = proj["codex"]
            assert codex_proj["active_tag"] == "bonde-james"
            assert codex_proj["active_display_name"] == "Bonde James"
            by_tag = {item["tag"]: item for item in codex_proj["tags"]}
            assert by_tag["bonde-james"]["display_name"] == "Bonde James"
            assert by_tag["bonde-james"]["monthly_fee"] == "200.00"
            assert by_tag["team-alpha"]["display_name"] == "team-alpha"
            assert by_tag["team-alpha"]["monthly_fee"] == "100.00"
            pricing = Pricing.for_state_root(tmp_path, preferences=policy.pricing)
            econ = evaluate_subscription_economics(db, policy, pricing, providers=("codex",))
            econ_by_tag = {item["subscription_tag"]: item for item in econ["subscriptions"]}
            assert econ_by_tag["bonde-james"]["display_name"] == "Bonde James"
            assert econ_by_tag["bonde-james"]["monthly_fee"] == "200.00"

        # 4. Fail-closed guards on rename: fingerprint conflict, untagged source, already aliased, unknown target.
        with pytest.raises(ToolError) as exc_fp:
            subscription_tags.rename_subscription_tag(state, policy, "codex", "spinningsnail", "bonde-james")
        assert exc_fp.value.code == "fingerprint_conflict"

        with pytest.raises(ToolError) as exc_alias:
            subscription_tags.rename_subscription_tag(state, policy, "codex", "codex-default", "team-alpha")
        assert exc_alias.value.code == "source_tag_already_aliased"

        with pytest.raises(ToolError) as exc_untagged:
            subscription_tags.rename_subscription_tag(state, policy, "codex", "untagged:codex:deadbeef1234", "team-alpha")
        assert exc_untagged.value.code == "invalid_subscription_tag"

        with pytest.raises(ToolError) as exc_unknown:
            subscription_tags.rename_subscription_tag(state, policy, "codex", "spinningsnail", "nonexistent")
        assert exc_unknown.value.code == "unknown_subscription_tag"

        # 5. Renaming active tag updates active_tag cleanly (when target has no conflicting fingerprint).
        renamed_active = subscription_tags.rename_subscription_tag(
            state, policy, "codex", "bonde-james", "team-alpha",
        )
        assert renamed_active["active_tag"] == "team-alpha"
        with state.read() as db:
            assert validate_modeb_schema(db).format == "mode-b/2"


def test_live_cc_switch_probe_consent_wal_stamp_and_privacy_boundary(tmp_path, monkeypatch):
    policy = parse_policy(PHASE1_POLICY.encode("utf-8"))
    provider_bindings.clear_live_cache()

    fake_cc_db = tmp_path / "cc-switch.db"
    fake_cc_db.write_bytes(b"db-v1")
    fake_wal = tmp_path / "cc-switch.db-wal"
    fake_wal.write_bytes(b"wal-v1")

    calls = {"count": 0}
    card_payload = {
        "status": "ok",
        "cards": [
            {
                "app_type": "codex",
                "card_id": "card-bonde",
                "name": "Bonde James",
                "category": "official",
                "provider_type": "codex_oauth",
                "cost_multiplier": "1.0",
                "db_is_current": True,
            },
            {
                "app_type": "grokbuild",
                "card_id": "card-cist",
                "name": "CIST-Prod",
                "category": "custom",
                "provider_type": None,
                "cost_multiplier": "1.0",
                "db_is_current": True,
            },
        ],
    }

    def fake_read_cards(*, timeout=3.0, db=None, include_extended=False, **_kwargs):
        assert include_extended is True
        calls["count"] += 1
        return {**card_payload, "after": cc_switch.stamps(db)}

    monkeypatch.setattr(provider_bindings, "read_cards", fake_read_cards)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
    cc_dir = tmp_path / ".cc-switch"
    cc_dir.mkdir()
    default_db = cc_dir / "cc-switch.db"
    default_db.write_bytes(b"db-v1")
    default_wal = cc_dir / "cc-switch.db-wal"
    default_wal.write_bytes(b"wal-v1")

    with open_state(tmp_path / "state") as state:
        # Without consent, read_cards is NEVER called.
        with state.read() as db:
            unconsented = provider_bindings.probe_live_cc_switch(db)
            assert unconsented.status == "unconsented"
            assert calls["count"] == 0

        _enable_cc_switch_consent(state)
        with state.read() as db:
            snap1 = provider_bindings.probe_live_cc_switch(db)
            assert snap1.status == "ok"
            assert calls["count"] == 1
            assert snap1.active_cards["codex"].display_name == "Bonde James"
            assert snap1.active_cards["codex"].mode_hint == "subscription"
            assert snap1.active_cards["grok"].display_name == "CIST-Prod"
            assert snap1.active_cards["grok"].mode_hint == "payg"

            # Same stamps -> cache hit.
            snap2 = provider_bindings.probe_live_cc_switch(db)
            assert snap2.status == "ok"
            assert calls["count"] == 1

            # Mutating ONLY -wal immediately bypasses cache (zero TTL lag!).
            default_wal.write_bytes(b"wal-v2-changed-size")
            snap3 = provider_bindings.probe_live_cc_switch(db)
            assert snap3.status == "ok"
            assert calls["count"] == 2

            # Privacy boundary: include_local_labels=False MUST NOT expose raw CC Switch card names.
            pub = provider_bindings.project_provider_bindings(
                db, policy, providers=("codex", "grok"), cc_snapshot=snap3, include_local_labels=False,
            )
            assert "CIST-Prod" not in json.dumps(pub)
            assert pub["grok"]["display_name"] is None
            assert pub["grok"]["cc_card_short_id"] is not None

            # Authorized local surface (`include_local_labels=True`) gets verbatim card name.
            loc = provider_bindings.project_provider_bindings(
                db, policy, providers=("codex", "grok"), cc_snapshot=snap3, include_local_labels=True,
            )
            assert loc["codex"]["display_name"] == "Bonde James"
            assert loc["grok"]["display_name"] == "CIST-Prod"
            assert loc["grok"]["display_source"] == "cc_switch"


def test_quota_cache_invalidation_on_card_switch_payg_flip_and_agy_isolation(tmp_path, monkeypatch):
    policy = parse_policy(PHASE1_POLICY.encode("utf-8"))
    now = datetime(2026, 12, 22, 9, 0, tzinfo=UTC)
    current_clock = [now]

    active_cc_cards: dict[str, list[dict]] = {
        "cards": [
            {
                "app_type": "codex",
                "card_id": "card-bonde",
                "name": "Bonde James",
                "category": "official",
                "provider_type": "codex_oauth",
                "cost_multiplier": "1.0",
                "db_is_current": True,
            },
            {
                "app_type": "agy",
                "card_id": "card-snail",
                "name": "SpinningSnail",
                "category": "official",
                "provider_type": "agy_oauth",
                "cost_multiplier": "1.0",
                "db_is_current": True,
            },
        ]
    }

    def fake_probe_live_cc_switch(db, *, state_root_id=None, **_kwargs):
        salt = state_root_id or "test-salt"
        if db is not None:
            from chancery.agents.api_channels import state_root_salt
            salt = state_root_id or state_root_salt(db)
        active = {}
        for row in active_cc_cards["cards"]:
            if not row.get("db_is_current"):
                continue
            prov = "agy" if row["app_type"] == "agy" else "codex"
            fp = provider_bindings.channel_fingerprint(salt, prov, "cc_switch", f"{row['app_type']}:{row['card_id']}")
            active[prov] = provider_bindings.LiveCCSwitchCard(
                provider=prov,
                app_type=row["app_type"],
                card_fp=fp,
                card_short_id=fp[:10],
                display_name=row["name"],
                category=row["category"],
                provider_type=row["provider_type"],
                cost_multiplier_hint=row["cost_multiplier"],
                is_current=True,
                mode_hint=provider_bindings._classify_cc_mode_hint(prov, row["category"], row["provider_type"]),
            )
        return provider_bindings.CCSwitchSnapshot(status="ok", active_cards=active)

    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", fake_probe_live_cc_switch)

    routes = {"codex": _route("codex"), "agy": _route("agy")}
    with open_state(tmp_path / "state") as state:
        _enable_cc_switch_consent(state)
        # Ensure executables pass path_failure by pointing to real python binary.
        real_exe = sys.executable
        routes = {
            p: SimpleNamespace(**{**vars(r), "path": real_exe, "program": (real_exe, "v1")})
            for p, r in routes.items()
        }
        service = QuotaService(
            routes,
            RouteBinding(),
            state=state,
            utc_clock=lambda: current_clock[0],
            monotonic_clock=lambda: current_clock[0].timestamp(),
            codex_binary=real_exe,
        )
        codex_key = service.route_key("codex")
        agy_key = service.route_key("agy")

        # 1. Seed initial Codex (vetoed/blocked!) & AGY quota observations.
        quota_cache.merge(
            state, codex_key,
            _codex_snap(now, rem_5h=10.0, rem_7d=19.0, account_id="acct-bonde", allowed=False),
            policy=policy, clock=lambda: current_clock[0],
        )
        quota_cache.merge(
            state, agy_key,
            _agy_snap(now, gemini_5h=80.0, gemini_7d=40.0),
            policy=policy, clock=lambda: current_clock[0],
        )

        # Verify qbind stored salted fingerprint only — NEVER raw CC Switch card names!
        with state.read() as db:
            qbind_raw = read_meta(db, "inventory", provider_bindings.qbind_key(quota_cache.cache_key(codex_key)))
            assert qbind_raw is not None
            assert "Bonde James" not in json.dumps(qbind_raw)
            assert qbind_raw["settings"]["cc_mode_hint"] == "subscription"

            snap_codex = service.read_snapshot("codex", db=db, policy=policy)
            assert snap_codex["freshness"] == "fresh"
            assert snap_codex["ordinary_usage_allowed"] is False

            snap_agy = service.read_snapshot("agy", db=db, policy=policy)
            assert snap_agy["freshness"] == "fresh"

        # 2. Switch AGY card in CC Switch from SpinningSnail -> ozero (no observed_account_id!).
        active_cc_cards["cards"][1] = {
            "app_type": "agy",
            "card_id": "card-ozero",
            "name": "ozero",
            "category": "official",
            "provider_type": "agy_oauth",
            "cost_multiplier": "1.0",
            "db_is_current": True,
        }
        current_clock[0] = now + timedelta(seconds=5)
        with state.read() as db:
            agy_after = service.read_snapshot("agy", db=db, policy=policy)
            assert agy_after["freshness"] == "unobserved"
            assert agy_after["reason"] == "cc_switch_card_changed"
            # Even 5s later, stale_providers immediately flags agy due!
            assert "agy" in service.stale_providers(policy, ("agy",), db=db)

        # Refresh AGY on new card: merge MUST reset saved=None so old 40% history doesn't blend with 95%!
        merged_agy = quota_cache.merge(
            state, agy_key,
            _agy_snap(current_clock[0], gemini_5h=100.0, gemini_7d=95.0),
            policy=policy, clock=lambda: current_clock[0],
        )
        assert len(merged_agy.history[("gemini", "7d")].points) == 1
        assert merged_agy.history[("gemini", "7d")].points[0].remaining == pytest.approx(95.0)
        with state.read() as db:
            agy_refreshed = service.read_snapshot("agy", db=db, policy=policy)
            assert agy_refreshed["freshness"] == "fresh"

        # 3. Flip Codex in CC Switch to third-party PAYG card `CIST`:
        #    Old subscription quota MUST immediately hide AND stale_providers MUST NOT probe OAuth!
        active_cc_cards["cards"][0] = {
            "app_type": "codex",
            "card_id": "card-cist",
            "name": "CIST",
            "category": None,
            "provider_type": None,
            "cost_multiplier": "1.0",
            "db_is_current": True,
        }
        current_clock[0] = now + timedelta(seconds=10)
        with state.read() as db:
            codex_payg = service.read_snapshot("codex", db=db, policy=policy)
            assert codex_payg["freshness"] == "unobserved"
            assert codex_payg["reason"] == "cc_switch_payg_mode"
            assert "read" not in codex_payg
            assert "codex" not in service.stale_providers(policy, ("codex",), db=db)
            bindings = provider_bindings.project_provider_bindings(
                db, policy, providers=("codex",), quota_reports={"codex": codex_payg}, include_local_labels=True,
            )
            assert bindings["codex"]["billing_model"] == "payg"
            assert bindings["codex"]["display_name"] == "CIST"
            assert bindings["codex"]["invalidation_reason"] == "cc_switch_payg_mode"

        # 4. Flip Codex back to a NEW subscription card `spinningsnail` (different account_id):
        #    Prior account's `ordinary_usage_allowed=False` veto MUST NOT carry over!
        active_cc_cards["cards"][0] = {
            "app_type": "codex",
            "card_id": "card-snail",
            "name": "spinningsnail",
            "category": "official",
            "provider_type": "codex_oauth",
            "cost_multiplier": "1.0",
            "db_is_current": True,
        }
        current_clock[0] = now + timedelta(seconds=20)
        merged_codex = quota_cache.merge(
            state, codex_key,
            _codex_snap(current_clock[0], rem_5h=95.0, rem_7d=90.0, account_id="acct-snail-2", allowed=True),
            policy=policy, clock=lambda: current_clock[0],
        )
        assert merged_codex.snapshot.ordinary_usage_allowed is True
        with state.read() as db:
            assert validate_modeb_schema(db).format == "mode-b/2"


def test_review_fixes_generation_bump_mid_probe_fencing_legacy_schema_and_rename_holds(tmp_path, monkeypatch):
    """Regression suite for all P1/P2 independent review findings on Wave 5 Phase 1."""
    from chancery.agents import quota_history
    from chancery.usage import reservations

    policy = parse_policy(PHASE1_POLICY.encode("utf-8"))
    now = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    clock_val = [now]

    # 1. Older CC Switch DB lacking provider_type column with category=None -> mode_hint='unknown' (never false PAYG!).
    assert provider_bindings._classify_cc_mode_hint("codex", None, None, has_provider_type_col=False) == "unknown"
    assert provider_bindings._classify_cc_mode_hint("codex", None, None, has_provider_type_col=True) == "payg"
    assert provider_bindings._classify_cc_mode_hint("codex", "official", None, has_provider_type_col=False) == "subscription"

    active_card_state = {
        "card_id": "card-a",
        "name": "Bonde James",
        "category": "official",
        "provider_type": "codex_oauth",
    }

    def fake_probe(db, *, state_root_id=None, **_kwargs):
        from chancery.agents.api_channels import state_root_salt

        salt = state_root_id or (state_root_salt(db) if db is not None else "salt")
        fp = provider_bindings.channel_fingerprint(salt, "codex", "cc_switch", f"codex:{active_card_state['card_id']}")
        card = provider_bindings.LiveCCSwitchCard(
            provider="codex",
            app_type="codex",
            card_fp=fp,
            card_short_id=fp[:10],
            display_name=active_card_state["name"],
            category=active_card_state["category"],
            provider_type=active_card_state["provider_type"],
            cost_multiplier_hint="1.0",
            is_current=True,
            mode_hint=provider_bindings._classify_cc_mode_hint(
                "codex", active_card_state["category"], active_card_state["provider_type"], has_provider_type_col=True,
            ),
        )
        return provider_bindings.CCSwitchSnapshot(status="ok", active_cards={"codex": card})

    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", fake_probe)

    real_exe = sys.executable
    routes = {"codex": SimpleNamespace(**{**vars(_route("codex")), "path": real_exe, "program": (real_exe, "v1")})}

    with open_state(tmp_path / "state") as state:
        _enable_cc_switch_consent(state)
        service = QuotaService(
            routes,
            RouteBinding(),
            state=state,
            utc_clock=lambda: clock_val[0],
            monotonic_clock=lambda: clock_val[0].timestamp(),
            codex_binary=real_exe,
        )
        key = service.route_key("codex")

        # 2. P1-1: Account A (90%, ordinary_usage_allowed=False) -> Account B (20%, allowed=True) 60s later:
        #    quota_history MUST bump generation, produce zero abrupt_drop, and NOT leak Account A's veto!
        obs_a = quota_cache.merge(
            state, key,
            _codex_snap(now, rem_5h=90.0, rem_7d=90.0, account_id="acct-A", plan="pro", allowed=False),
            policy=policy, clock=lambda: clock_val[0],
        )
        assert obs_a.scope.generation == 1
        # Simulate Account A veto recorded in QuotaService memory.
        service._record_vetoes(key, obs_a.scope, obs_a.snapshot, local=False)

        active_card_state.update(card_id="card-b", name="team-alpha")
        clock_val[0] = now + timedelta(seconds=60)

        # P2-12: While card just switched and hasn't been probed yet, project_provider_bindings suppresses old tier/fee!
        with state.read() as db:
            inv_snap = service.read_snapshot("codex", db=db, policy=policy)
            assert inv_snap["reason"] == "cc_switch_card_changed"
            pb = provider_bindings.project_provider_bindings(
                db, policy, providers=("codex",), quota_reports={"codex": inv_snap}, include_local_labels=True,
            )
            assert pb["codex"]["display_name"] == "team-alpha"
            assert pb["codex"]["plan"] is None
            assert pb["codex"]["monthly_fee"] is None
            assert pb["codex"]["subscription_tag"] is None

        # P1-2: Mid-probe CC Switch change (expected_cc_card_fp != live card-b) MUST fail closed!
        with pytest.raises(ToolError) as exc_race:
            quota_cache.merge(
                state, key,
                _codex_snap(clock_val[0], rem_5h=10.0, rem_7d=10.0, account_id="acct-A", plan="pro"),
                policy=policy, clock=lambda: clock_val[0],
                expected_cc_card_fp="old-card-fp-different",
            )
        assert exc_race.value.details.get("reason") == "route_mismatch"

        # Now merge Account B cleanly: generation bumps 1 -> 2, zero abrupt_drop, zero veto carry-over!
        obs_b = quota_cache.merge(
            state, key,
            _codex_snap(clock_val[0], rem_5h=20.0, rem_7d=20.0, account_id="acct-B", plan="pro", allowed=True),
            policy=policy, clock=lambda: clock_val[0],
        )
        assert obs_b.scope.generation == 2
        assert obs_b.history[("default", "secondary")].reason == "insufficient_samples"
        with state.read() as db:
            snap_b = service.read_snapshot("codex", db=db, policy=policy)
            assert snap_b["freshness"] == "fresh"
            assert snap_b["ordinary_usage_allowed"] is True
            # History read must stay valid with zero malformed_history!
            hist = quota_history.read(db, "codex", quota_cache.cache_key(key),
                                      quota_history.binding_id(policy, key), clock_val[0])
            assert hist.diagnostic is None
            assert hist.latest.generation == 2

        # 3. P1-3 & P1-4: observe_after_turn refreshes immediately after card switch even 10s after
        #    a prior successful ("observed") probe, and PAYG mode short-circuits refresh & merge!
        active_card_state.update(card_id="card-c", name="spinningsnail")
        clock_val[0] = now + timedelta(seconds=70)
        probed = {"calls": 0}

        def live_probe(_route, _key, _deadline):
            probed["calls"] += 1
            from chancery.agents.quota import QuotaResult

            return QuotaResult(
                snapshot=_codex_snap(clock_val[0], rem_5h=85.0, rem_7d=85.0, account_id="acct-C", plan="pro"),
                probed=True,
            )

        post_turn_res = service.observe_after_turn("codex", live_probe=live_probe)
        assert post_turn_res is not None and post_turn_res.snapshot is not None
        assert probed["calls"] == 1

        # Immediately switch to card-d 5s later (while local directed attempt is 'observed' < 30s ago):
        # MUST still refresh immediately (not blocked by old card's 'observed' attempt)!
        active_card_state.update(card_id="card-d", name="bonde-2")
        clock_val[0] = now + timedelta(seconds=75)
        post_turn_res2 = service.observe_after_turn("codex", live_probe=live_probe)
        assert post_turn_res2 is not None and post_turn_res2.snapshot is not None
        assert probed["calls"] == 2

        # Flip to PAYG -> refresh() returns cc_switch_payg_mode without probing, merge() refuses publication!
        active_card_state.update(card_id="card-cist", name="CIST", category=None, provider_type=None)
        clock_val[0] = now + timedelta(seconds=120)
        payg_res = service.refresh("codex")
        assert payg_res is not None and payg_res.probed is False and payg_res.reason == "cc_switch_payg_mode"
        assert service.watch_refresh("codex") is None
        with pytest.raises(ToolError) as exc_payg:
            quota_cache.merge(
                state, key,
                _codex_snap(clock_val[0], rem_5h=50.0, rem_7d=50.0, account_id="acct-C", plan="pro"),
                policy=policy, clock=lambda: clock_val[0],
            )
        assert exc_payg.value.details.get("reason") == "cc_switch_payg_mode"

        # 4. P2-10: rename_subscription_tag fails closed when source has live holds in qejournal.
        with state.write(notify=False) as tx:
            reg = subscription_tags.read_registry(tx._db, "codex")
            subscription_tags.write_registry(
                tx, "codex",
                subscription_tags.TagRegistry(
                    provider="codex", generation=reg.generation + 1, active_tag="legacy-codex",
                    fingerprints={}, untagged_buckets={}, tag_aliases={}, switches=[],
                ),
                observed_us=utc_microseconds(clock_val[0]),
            )
            from decimal import Decimal

            reservations.reserve_soft_hold(
                tx, "codex", "legacy-codex", "op-live-1",
                op_pk=1, request_key="rk-1", group="default",
                usd=Decimal(0), pp_5h=Decimal(1), pp_7d=Decimal(1), now_us=utc_microseconds(clock_val[0]),
            )
        with pytest.raises(ToolError) as exc_hold:
            subscription_tags.rename_subscription_tag(state, policy, "codex", "legacy-codex", "spinningsnail")
        assert exc_hold.value.code == "active_holds_conflict"
        with state.read() as db:
            assert validate_modeb_schema(db).format == "mode-b/2"


def test_consent_scope_controls_scalar_columns(tmp_path, monkeypatch):
    from chancery.agents.probe import consent_snapshot

    path = tmp_path / "cc-switch.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE providers (id TEXT NOT NULL, app_type TEXT NOT NULL, name TEXT NOT NULL, "
                     "category TEXT, is_current BOOLEAN NOT NULL, provider_type TEXT, cost_multiplier TEXT, "
                     "PRIMARY KEY(id, app_type))")
        conn.execute("INSERT INTO providers VALUES ('id', 'codex', 'label', 'official', 1, 'codex_oauth', '1.00')")
    conn.close()
    columns = []

    def read(*, db, include_extended, **kwargs):
        result = cc_switch.guarded_child(db, include_extended=include_extended)
        columns.append(set(result["cards"][0]))
        return result

    monkeypatch.setattr(provider_bindings, "read_cards", read)
    with open_state(tmp_path / "state") as state:
        for extended, scope in [(False, cc_switch.CONSENT_SCOPE_V1), (True, cc_switch.CONSENT_SCOPE_V2)]:
            consent_snapshot(state, "yes", extended=extended)
            with state.read() as db:
                snap = provider_bindings.probe_live_cc_switch(db, cc_db=path)
                assert snap.consent_scope == scope
                card = snap.active_cards["codex"]
                assert card.provider_type == ("codex_oauth" if extended else None)
                assert card.cost_multiplier_hint == ("1" if extended else None)
    assert columns[0] == {"app_type", "card_id", "name", "category", "db_is_current"}
    assert columns[1] == columns[0] | {"provider_type", "cost_multiplier"}


def test_symmetric_quota_invalidation_and_consent(tmp_path):
    card = provider_bindings.LiveCCSwitchCard(
        "codex", "codex", "a" * 64, "a" * 10, None, "official", None, None, True, "subscription",
    )
    key = quota_cache.cache_key(_route("codex"))
    active = provider_bindings.CCSwitchSnapshot(status="ok", active_cards={"codex": card}, consent_at="v1")
    empty = provider_bindings.CCSwitchSnapshot(status="ok", consent_at="v1")

    def reason(db, snap):
        return provider_bindings.check_quota_binding_invalidation(db, "codex", key, cc_snapshot=snap)

    with open_state(tmp_path / "state") as state:
        with state.read() as db:
            assert reason(db, active) == "cc_switch_binding_missing"
            assert reason(db, empty) == "cc_switch_binding_missing"
            assert reason(db, provider_bindings.CCSwitchSnapshot(status="no_active_card")) == "cc_switch_binding_missing"
        for fp, same, switched in [(None, empty, active), (card.card_fp, active, empty)]:
            with state.write() as tx:
                provider_bindings.write_quota_binding(
                    tx, "codex", key, observed_us=1, subscription_tag=None, cc_card_fp=fp,
                    cc_mode_hint="subscription" if fp else None, consent_at="v1", cc_status="ok",
                )
            with state.read() as db:
                assert reason(db, same) is None
                assert reason(db, switched) == "cc_switch_card_changed"
                assert reason(db, provider_bindings.CCSwitchSnapshot(
                    status="ok", active_cards=same.active_cards, consent_at="v2",
                )) == "cc_switch_card_changed"
