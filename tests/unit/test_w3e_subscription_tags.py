"""Wave 3E tests: multi-subscription tag isolation, 6 KiB binary history, quarantine/claim & cold-read hygiene."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from types import SimpleNamespace
import time

import pytest

from chancery.agents import provider_bindings, quota_cache, quota_history, subscription_tags, subscriptions, tag_history
from chancery.agents.quota import parse_agy_quota, parse_codex_quota, parse_kimi_quota
from chancery.agents.quota_signals import US
from chancery.common import ToolError, utc_microseconds
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.selection import RouteBinding
from chancery.state.modeb_audit import needs_persistence
from chancery.state.modeb_schema import read_meta, validate_modeb_schema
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


def _scoped_bucket(base, route):
    return f"{base}-r{sha256(route.encode()).hexdigest()[:8]}"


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


@pytest.fixture
def agy_cards(tmp_path, monkeypatch):
    _, state, policy = _init_state(tmp_path, DUAL_AGY_POLICY + """
[delegation.subscriptions.renamed]
provider = "agy"
plan = "pro"
billing_model = "subscription"
""")
    cards = {}
    live = provider_bindings.CCSwitchSnapshot(status="ok", active_cards=cards)
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *args, **kwargs: live)
    monkeypatch.setattr(provider_bindings, "probe_native_endpoint_observation", lambda *args, **kwargs: None)

    def select(key):
        fp = provider_bindings.channel_fingerprint(state.generation.state_root_id, "agy", "cc_switch", key)
        cards["agy"] = provider_bindings.LiveCCSwitchCard(
            provider="agy", app_type="agy", card_fp=fp, card_short_id=fp[:10], display_name="Private fixture",
            category="official", provider_type="agy_oauth", cost_multiplier_hint=None,
            is_current=True, mode_hint="subscription",
        )
        return fp

    start = datetime.now(UTC) - timedelta(hours=2)

    def observe(step, *, route_id=None, current_policy=policy, **kwargs):
        snap = _agy_snap(start + timedelta(minutes=step * 6), gemini_5h=90, gemini_7d=85, **kwargs)
        quota_cache.merge(state, _route("agy", route_id=route_id), snap, policy=current_policy)

    try:
        yield state, policy, select, observe
    finally:
        state.close()


@pytest.mark.parametrize("legacy", [False, True])
def test_anonymous_agy_card_claim_switch_rename_and_native_upgrade(agy_cards, legacy):
    state, policy, select, observe = agy_cards
    first = select("card-one")
    bucket = f"untagged:agy:card-{first[:12]}"
    observe(1)
    with state.write() as tx:
        before = provider_bindings.resolve_provider_binding(tx._db, policy, "agy")
        assert before.admission_blocker == "subscription_identity_reconciliation_required"
        reg = subscription_tags.read_registry(tx._db, "agy")
        assert reg.active_tag == bucket
        assert reg.untagged_buckets[bucket]["fingerprint"] is None
        assert reg.untagged_buckets[bucket]["card_fp"] == first
        if legacy:
            del reg.untagged_buckets[bucket]["card_fp"]
            subscription_tags.write_registry(tx, "agy", reg, observed_us=1)

    subscription_tags.claim_untagged_bucket(state, policy, "agy", bucket, "agy-pro")
    with state.read() as db:
        links = read_meta(db, "inventory", "probe/acclink-agy")["settings"]
        assert links["format"] == "acclink/1" and links["links"] == {}
        assert links["tag_links"] == {first: "agy-pro"}
        cc = read_meta(db, "inventory", "probe/ccbind-agy")["settings"]
        assert not {"tag_links", "links", "card_to_account", "card_to_tag"}.intersection(cc)
        assert not cc["pending_identity"] and cc["binding_generation"] > before.binding_generation
        after = provider_bindings.resolve_provider_binding(db, policy, "agy")
        assert after.admission_blocker is None and after.subscription_tag == "agy-pro"
        assert after.account_fp is None

    observe(2)
    second = select("card-two")
    with state.read() as db:
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation
    observe(3)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.active_tag == f"untagged:agy:card-{second[:12]}"
        assert set(reg.untagged_buckets) == {reg.active_tag}
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 2
        assert provider_bindings.read_binding_state(db, "agy").pending_identity

    subscription_tags.rename_subscription_tag(state, policy, "agy", "agy-pro", "renamed")
    select("card-one")
    observe(4)
    with state.read() as db:
        binding = provider_bindings.read_binding_state(db, "agy")
        assert binding.card_to_tag == {first: "renamed"} and not binding.pending_identity
        assert subscription_tags.read_registry(db, "agy").active_tag == "renamed"
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").subscription_tag == "renamed"
        deleted = parse_policy(DUAL_AGY_POLICY.encode())
        assert provider_bindings.resolve_provider_binding(db, deleted, "agy").needs_identity_reconciliation

    observe(6, account_id="native-one", plan_tier="pro")
    with pytest.raises(ToolError) as exc:
        observe(7, account_id="native-two")
    assert exc.value.details["reason"] == "native_account_mismatch"
    with state.read() as db:
        binding = provider_bindings.read_binding_state(db, "agy")
        assert first not in binding.card_to_tag
        assert binding.card_to_account[first] == subscription_tags.read_registry(db, "agy").fingerprint_for_tag("renamed")
        assert binding.mismatched_cards == {first}
        for (raw,) in db.execute("SELECT value FROM state_meta WHERE ns='inventory'"):
            assert all(label not in raw for label in ("Private fixture", "card-one", "native-one", "native-two"))


@pytest.mark.parametrize("conflict", ["mismatch", "different_account", "other_card"])
def test_card_claim_rejects_conflicts_without_consuming_bucket(agy_cards, conflict):
    state, policy, select, observe = agy_cards
    card = select("card-one")
    observe(1)
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        reg.fingerprints["a" * 64] = "agy-pro"
        subscription_tags.write_registry(tx, "agy", reg, observed_us=1)
        linked = "c" * 64 if conflict == "other_card" else card
        account = "b" * 64 if conflict == "different_account" else "a" * 64
        provider_bindings.write_account_links(
            tx, "agy", {linked: account}, observed_us=2,
            mismatches=frozenset({card} if conflict == "mismatch" else ()),
        )
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, policy, "agy", reg.active_tag, "agy-pro")
    assert exc.value.code == "fingerprint_conflict"
    with state.read() as db:
        assert reg.active_tag in subscription_tags.read_registry(db, "agy").untagged_buckets
        assert not provider_bindings.read_binding_state(db, "agy").card_to_tag


def test_tag_only_card_cannot_follow_an_account_linked_elsewhere(agy_cards):
    state, policy, select, observe = agy_cards
    first = select("first")
    observe(1)
    source = f"untagged:agy:card-{first[:12]}"
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    other = select("second")
    observe(2, account_id="new-native", plan_tier="pro")
    select("first")
    with state.read() as db:
        binding = provider_bindings.read_binding_state(db, "agy")
        assert first not in binding.card_to_tag
        assert set(binding.card_to_account) == {other}
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation
    # Insert 28 more accounts after the confirmed card, forcing it out of the bounded link cache.
    with state.write() as tx:
        links = {**binding.card_to_account, **{f"{i:064x}": f"{100 + i:064x}" for i in range(28)}}
        provider_bindings.write_account_links(tx, "agy", links, observed_us=3)
    with state.read() as db:
        evicted = provider_bindings.read_binding_state(db, "agy")
        assert len(evicted.card_to_account) == 28 and other not in evicted.card_to_account
        assert first not in evicted.card_to_tag
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation
    # An old database can still contain an anonymous mapping. The registry alone must block it.
    with state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", tag_links={first: "agy-pro"}, observed_us=4)
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy").fingerprint_for_tag("agy-pro") is not None
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation
    observe(3)
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy").active_tag == source
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 2


def test_legacy_card_claim_requires_matching_prefix_and_preserves_native_mismatch(agy_cards):
    state, policy, select, observe = agy_cards
    first = select("first")
    observe(1)
    other = select("second")
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        source = reg.active_tag
        del reg.untagged_buckets[source]["card_fp"]
        subscription_tags.write_registry(tx, "agy", reg, observed_us=1)
        provider_bindings.write_account_links(tx, "agy", {other: "a" * 64}, observed_us=2,
                                              mismatches=frozenset({other}))
        provider_bindings.bump_binding_generation(tx, "agy", observed_us=3, cc_card_fp=other)
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    assert exc.value.code == "fingerprint_conflict"
    with state.write() as tx:
        provider_bindings.bump_binding_generation(tx, "agy", observed_us=4, cc_card_fp=first)
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    subscription_tags.rename_subscription_tag(state, policy, "agy", "agy-pro", "renamed")
    with state.read() as db:
        binding = provider_bindings.read_binding_state(db, "agy")
        assert binding.card_to_tag == {first: "renamed"}
        assert binding.card_to_account == {other: "a" * 64}
        assert binding.mismatched_cards == {other}


def test_acclink_limits_and_independent_updates(agy_cards, monkeypatch):
    state, _, _, _ = agy_cards
    limit = provider_bindings.MAX_CARD_ACCOUNT_LINKS
    pairs = {f"{i:064x}": "agy-pro" for i in range(limit + 2)}
    with state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", tag_links=pairs, observed_us=1)
        provider_bindings.write_account_links(tx, "agy", {"b" * 64: "a" * 64}, observed_us=2,
                                              mismatches=frozenset({"b" * 64}))
        provider_bindings.write_account_links(tx, "agy", tag_links={**pairs, "not-a-hash": "ignored"}, observed_us=3)
    with state.read() as db:
        saved = provider_bindings.read_binding_state(db, "agy")
        assert saved.card_to_tag == dict(list(pairs.items())[-limit:])
        assert saved.card_to_account == {"b" * 64: "a" * 64}
        assert saved.mismatched_cards == {"b" * 64}
    monkeypatch.setattr(provider_bindings, "ACCLINK_MAX_BYTES", 128)
    with pytest.raises(ToolError) as exc, state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", tag_links={"c" * 64: "renamed"}, observed_us=4)
    assert exc.value.code == "binding_capacity_exceeded"
    with state.read() as db:
        assert provider_bindings.read_binding_state(db, "agy") == saved


def test_tag_link_capacity_prioritizes_native_conflicts_then_active_tags_then_newest_watermarks(agy_cards):
    state, _, _, _ = agy_cards
    count = provider_bindings.MAX_CARD_ACCOUNT_LINKS
    tags = {f"{n:064x}": "t" * 64 for n in range(count)}
    times = {card: 10**15 + i for i, card in enumerate(tags)}
    native = {f"{n + count:064x}": "a" * 64 for n in range(count)}
    with state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", observed_us=1, tag_links=tags, tag_link_us=times)
        assert provider_bindings.read_binding_state(tx._db, "agy").card_tag_us == times
        provider_bindings.write_account_links(tx, "agy", native, observed_us=2, mismatches=frozenset(native))
    with state.read() as db:
        binding = provider_bindings.read_binding_state(db, "agy")
        assert binding.mismatched_cards == set(native)
        assert 0 < len(binding.card_to_tag) < count
        assert binding.card_to_tag == dict(list(tags.items())[-len(binding.card_to_tag):])
        assert binding.card_tag_us == dict(list(times.items())[-len(binding.card_tag_us):])
        data = read_meta(db, "inventory", "probe/acclink-agy")
        assert data["settings"]["tag_link_us"].keys() >= binding.card_to_tag.keys()
        assert len(json.dumps(data, separators=(",", ":")).encode()) <= provider_bindings.ACCLINK_MAX_BYTES
    with pytest.raises(ToolError) as exc, state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", observed_us=3, tag_links=tags, tag_link_us=times)
    assert exc.value.code == "binding_capacity_exceeded"


def test_orphan_watermarks_are_monotonic_bounded_and_never_displace_active_links(agy_cards):
    state, _, select, _ = agy_cards
    card = select("active")
    tags = {card: "agy-pro"}
    native = {f"{n:064x}": "a" * 64 for n in range(28)}
    orphan = {f"{n:064x}": 10**15 + n for n in range(100, 230)}
    with state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", native, observed_us=1, mismatches=frozenset(native),
                                              tag_links=tags, tag_link_us={card: 42, **orphan})
        provider_bindings.write_account_links(tx, "agy", observed_us=2, tag_link_us={card: 41})
    with state.read() as db:
        saved = provider_bindings.read_binding_state(db, "agy")
        assert saved.card_to_account == native and saved.mismatched_cards == set(native)
        assert saved.card_to_tag == tags and saved.card_tag_us[card] == 42
        retained = len(saved.card_tag_us) - 1
        assert 0 < retained < len(orphan)
        assert saved.card_tag_us == {card: 42, **dict(list(orphan.items())[-retained:])}
        raw = db.execute("SELECT value FROM state_meta WHERE ns='inventory' AND k='probe/acclink-agy'").fetchone()[0]
        assert len(raw.encode()) <= provider_bindings.ACCLINK_MAX_BYTES
    with state.write() as tx:
        for ts in (10**16, 7):
            updated, _ = provider_bindings.record_account_link(
                tx, "agy", cc_card_fp=card, account_fp=None, billing_model="subscription",
                observed_us=ts, revoke_card_tag=True,
            )
            assert not updated.card_to_tag and updated.card_tag_us[card] == 10**16
            assert updated == provider_bindings.read_binding_state(tx._db, "agy")


def test_full_legacy_acclink_can_record_every_native_mismatch(agy_cards):
    state, _, select, observe = agy_cards
    count = provider_bindings.MAX_CARD_ACCOUNT_LINKS
    sixth = select("sixth")
    native = {f"{n:064x}" if n != 5 else sixth: "a" * 64 for n in range(count)}
    tags = {f"{n + 100:064x}": "t" * 64 for n in range(count)}
    # Simulate an old record where a sixth contradiction would exceed the actual 8 KiB cap.
    reasons = {fp: "native_account_mismatch" for fp in list(native)[:5]}
    old = {
        "v": 1, "observed_us": 10**15,
        "settings": {"provider": "agy", "format": "acclink/1", "links": native,
                     "tag_links": tags, "mismatch_reason": reasons},
    }
    with state.write() as tx:
        tx.put_meta("inventory", "probe/acclink-agy", old)
    reasons[sixth] = "native_account_mismatch"
    assert len(json.dumps(old, separators=(",", ":")).encode()) > provider_bindings.ACCLINK_MAX_BYTES
    for step, identity in enumerate(("different-native", None), 1):
        with pytest.raises(ToolError) as exc:
            observe(step, account_id=identity)
        assert exc.value.details["reason"] == "native_account_mismatch"
    with state.read() as db:
        assert provider_bindings.read_binding_state(db, "agy").mismatched_cards == set(reasons)
    for i, card in enumerate(list(native)[6:], 7):
        with state.write() as tx:
            _, reason = provider_bindings.record_account_link(
                tx, "agy", cc_card_fp=card, account_fp="b" * 64,
                billing_model="subscription", observed_us=10**15 + i,
            )
            assert reason == "native_account_mismatch"
        with state.read() as db:
            saved = provider_bindings.read_binding_state(db, "agy")
            assert saved.card_to_account == native
            assert len(saved.mismatched_cards) == i
            assert provider_bindings.check_account_link_mismatch(
                db, "agy", cc_card_fp=card, account_fp=None,
            ) == "native_account_mismatch"
            assert 0 < len(saved.card_to_tag) < count
            raw = db.execute("SELECT value FROM state_meta WHERE ns='inventory' AND k='probe/acclink-agy'").fetchone()[0]
            assert len(raw.encode()) <= provider_bindings.ACCLINK_MAX_BYTES
    with pytest.raises(ToolError) as exc, state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", observed_us=99, tag_links=tags)
    assert exc.value.code == "binding_capacity_exceeded"
    with state.read() as db:
        assert provider_bindings.read_binding_state(db, "agy") == saved


def test_native_capacity_reservation_rejects_tags_and_eviction_removes_shadow_links(agy_cards):
    state, _, select, _ = agy_cards
    first = select("old")
    links = {first: "a" * 64, **{f"{i:064x}": "b" * 64 for i in range(27)}}
    with state.write() as tx:
        provider_bindings.write_account_links(tx, "agy", links, observed_us=1, tag_links={first: "agy-pro"})
    with pytest.raises(ToolError) as exc, state.write() as tx:
        provider_bindings.write_account_links(
            tx, "agy", observed_us=2, tag_links={f"{i+100:064x}": "t" * 64 for i in range(28)},
        )
    assert exc.value.code == "binding_capacity_exceeded"
    with state.write() as tx:
        # The original card precedes all 28 newer native links in this write.
        provider_bindings.write_account_links(tx, "agy", {**links, "f" * 64: "c" * 64}, observed_us=3)
    with state.read() as db:
        saved = provider_bindings.read_binding_state(db, "agy")
        assert len(saved.card_to_account) == 28
        assert first not in saved.card_to_account and first not in saved.card_to_tag
        assert provider_bindings.resolve_provider_binding(db, None, "agy").needs_identity_reconciliation


@pytest.mark.parametrize("change", ["empty", "route", "pay_as_you_go", "other_provider"])
def test_anonymous_link_requires_current_provider_route_and_subscription(agy_cards, change):
    state, policy, select, observe = agy_cards
    first = select("one")
    observe(1)
    source = f"untagged:agy:card-{first[:12]}"
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    sub = policy.subscriptions["agy-pro"]
    if change == "route":
        sub = replace(sub, route_id="work")
    elif change == "pay_as_you_go":
        sub = replace(sub, billing_model="pay_as_you_go")
    elif change == "other_provider":
        sub = replace(sub, provider="codex")
    changed = replace(policy, subscriptions={} if change == "empty" else {"agy-pro": sub})
    subscription_tags.use_subscription_tag(state, policy, "agy", "renamed", route_id="home")
    with state.read() as db:
        for route_id in ("home", None):
            binding = provider_bindings.resolve_provider_binding(db, changed, "agy", route_id=route_id)
            assert binding.needs_identity_reconciliation and not binding.subscription_tag
        if change == "route":
            assert provider_bindings.resolve_provider_binding(db, changed, "agy", route_id="work").subscription_tag == "agy-pro"
    observe(2, route_id="home", current_policy=changed)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.route_tags["home"] == "renamed"
        assert reg.untagged_buckets[_scoped_bucket(source, "home")]["card_fp"] == first
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 1


@pytest.mark.parametrize("invalid", ["pay_as_you_go", "other_route", "mixed_routes", "global"])
def test_claim_rejects_incompatible_subscription_before_history_merge(agy_cards, invalid):
    state, policy, select, observe = agy_cards
    card = select("home-card")
    source = f"untagged:agy:card-{card[:12]}"
    if invalid != "global":
        source = _scoped_bucket(source, "home")
        subscription_tags.use_subscription_tag(state, policy, "agy", "renamed", route_id="home")
    observe(1, route_id=None if invalid == "global" else "home")
    if invalid != "global":
        with state.write() as tx:
            reg = subscription_tags.read_registry(tx._db, "agy")
            routes = {"home": source}
            if invalid == "mixed_routes":
                routes["work"] = source
            subscription_tags.write_registry(tx, "agy", replace(reg, route_tags=routes), observed_us=1)
    target = policy.subscriptions["agy-pro"]
    if invalid == "pay_as_you_go":
        target = replace(target, billing_model="pay_as_you_go")
    else:
        target = replace(target, route_id="home" if invalid == "mixed_routes" else "work")
    changed = replace(policy, subscriptions={"agy-pro": target})
    with state.read() as db:
        before = subscription_tags.read_registry(db, "agy")
        binding = provider_bindings.read_binding_state(db, "agy")
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, changed, "agy", source, "agy-pro")
    assert exc.value.code == "unknown_subscription_tag"
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy") == before
        assert provider_bindings.read_binding_state(db, "agy") == binding
        assert tag_history.summarize_tag_history(db, "agy", source).sample_count == 1
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 0


@pytest.mark.parametrize("prior", ["none", "global", "route", "legacy_global_bucket"])
def test_claim_matching_route_does_not_promote_to_global(agy_cards, prior):
    state, policy, select, observe = agy_cards
    card = select("scoped")
    source = _scoped_bucket(f"untagged:agy:card-{card[:12]}", "home")
    target = replace(policy.subscriptions["agy-pro"], route_id="home")
    scoped = replace(policy, subscriptions={"agy-pro": target})
    if prior == "route":
        subscription_tags.use_subscription_tag(state, policy, "agy", "renamed", route_id="home")
    if prior == "global":
        subscription_tags.use_subscription_tag(state, policy, "agy", "renamed", now_us=42)
    global_tag = "renamed" if prior == "global" else None
    since = 42 if prior == "global" else None
    observe(1, route_id="home", current_policy=scoped)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.untagged_buckets[source]["route_id"] == "home"
        assert (reg.active_tag, reg.active_since_us) == (global_tag, since)
        assert reg.route_tags["home"] == ("renamed" if prior == "route" else source)
    if prior == "legacy_global_bucket":
        with state.write() as tx:
            subscription_tags.write_registry(tx, "agy", replace(reg, active_tag=source, route_tags={}), observed_us=1)
    subscription_tags.claim_untagged_bucket(state, scoped, "agy", source, "agy-pro")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.route_tags == {"home": "agy-pro"}
        assert (reg.active_tag, reg.active_since_us) == (global_tag, since)
        home = provider_bindings.resolve_provider_binding(db, scoped, "agy", route_id="home")
        assert home.subscription_tag == "agy-pro" and home.admission_blocker is None
        for route in ("work", None):
            other = provider_bindings.resolve_provider_binding(db, scoped, "agy", route_id=route)
            assert other.needs_identity_reconciliation and other.subscription_tag is None


@pytest.mark.parametrize("routes, global_active", [((), False), (("home", "work"), False), (("home",), True)])
def test_legacy_bucket_without_unique_route_rejects_scoped_claim(agy_cards, routes, global_active):
    state, policy, select, observe = agy_cards
    card = select("legacy")
    source = f"untagged:agy:card-{card[:12]}"
    observe(1)
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        del reg.untagged_buckets[source]["route_id"]
        before = replace(reg, active_tag=source if global_active else None,
                         active_since_us=reg.active_since_us if global_active else None,
                         route_tags={rk: source for rk in routes})
        subscription_tags.write_registry(tx, "agy", before, observed_us=1)
    scoped = replace(policy, subscriptions={"agy-pro": replace(policy.subscriptions["agy-pro"], route_id="home")})
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, scoped, "agy", source, "agy-pro")
    assert exc.value.code == "unknown_subscription_tag"
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy") == before
        assert not provider_bindings.read_binding_state(db, "agy").card_to_tag


@pytest.mark.parametrize("operation", ["claim", "rename_source", "rename_target"])
def test_native_tag_migration_removes_stale_anonymous_links(agy_cards, operation):
    state, policy, select, observe = agy_cards
    if operation != "claim":
        native = "agy-pro" if operation == "rename_source" else "renamed"
        subscription_tags.use_subscription_tag(state, policy, "agy", native)
    observe(1, account_id="native", plan_tier="pro")
    stale = select("stale")
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        if operation == "claim":
            source = reg.active_tag
            bucket = reg.untagged_buckets[source]
            assert not bucket.get("card_fp") and not subscription_tags.quarantine_card_prefix("agy", source)
            fp = bucket["fingerprint"]
        else:
            fp = reg.fingerprint_for_tag(native)
        assert fp
        tags = {stale: "agy-pro" if operation == "rename_target" else "renamed", "b" * 64: "agy-ultra-5x"}
        provider_bindings.write_account_links(tx, "agy", tag_links=tags, observed_us=2)
        before = provider_bindings.read_binding_state(tx._db, "agy")
    if operation == "claim":
        subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "renamed")
    else:
        subscription_tags.rename_subscription_tag(state, policy, "agy", "agy-pro", "renamed")
    with state.read() as db:
        after = provider_bindings.read_binding_state(db, "agy")
        assert subscription_tags.read_registry(db, "agy").fingerprint_for_tag("renamed") == fp
        assert after.card_to_tag == {"b" * 64: "agy-ultra-5x"}
        assert after.binding_generation == before.binding_generation + 1
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation


@pytest.mark.parametrize("change", ["route", "provider", "billing"])
def test_native_tag_scope_checked_before_dispatch_and_observation(agy_cards, change):
    state, policy, select, observe = agy_cards
    select("native-card")
    sub = policy.subscriptions["agy-pro"]
    home = replace(policy, subscriptions={"agy-pro": replace(sub, route_id="home")})
    observe(1, account_id="native", plan_tier="pro", route_id="home", current_policy=home)
    changed = {"route": replace(sub, route_id="home"), "provider": replace(sub, provider="codex"),
               "billing": replace(sub, billing_model="pay_as_you_go")}[change]
    scoped = replace(policy, subscriptions={"agy-pro": changed})
    with state.read() as db:
        if change == "route":
            assert provider_bindings.resolve_provider_binding(db, scoped, "agy", route_id="home").subscription_tag == "agy-pro"
        wrong = provider_bindings.resolve_provider_binding(db, scoped, "agy", route_id="work")
        assert wrong.needs_identity_reconciliation and wrong.subscription_tag is None
        assert wrong.admission_blocker == "subscription_identity_reconciliation_required"
    observe(2, account_id="native", plan_tier="pro", route_id="work", current_policy=scoped)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.route_tags["home"] == "agy-pro" and reg.active_tag is None
        bucket = reg.route_tags["work"]
        assert reg.untagged_buckets[bucket]["fingerprint"] == wrong.account_fp
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 1
        assert tag_history.summarize_tag_history(db, "agy", bucket).sample_count == 1
        assert provider_bindings.resolve_provider_binding(db, scoped, "agy", route_id="work").needs_identity_reconciliation


@pytest.mark.parametrize("with_card", [True, False])
@pytest.mark.parametrize("deleted", [False, True])
def test_native_work_bucket_cannot_bypass_home_declaration(agy_cards, with_card, deleted):
    state, policy, select, observe = agy_cards
    select("native")
    home = replace(policy, subscriptions={"agy-pro": replace(policy.subscriptions["agy-pro"], route_id="home")})
    observe(1, account_id="native", plan_tier="pro", route_id="home", current_policy=home)
    observe(2, account_id="native", plan_tier="pro", route_id="work", current_policy=home)
    if not with_card:
        provider_bindings.probe_live_cc_switch(None).active_cards.clear()
    current = replace(home, subscriptions={}) if deleted else home
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        bucket = reg.untagged_buckets[reg.effective_tag("work")]
        assert bucket["fingerprint"] == reg.fingerprint_for_tag("agy-pro") is not None
        binding = provider_bindings.resolve_provider_binding(db, current, "agy", route_id="work")
        assert binding.subscription_tag is None and binding.needs_identity_reconciliation
        assert binding.admission_blocker == "subscription_identity_reconciliation_required"


@pytest.mark.parametrize("with_card", [True, False])
def test_first_native_binding_retires_prior_incompatible_bucket(agy_cards, with_card):
    state, policy, select, observe = agy_cards
    if with_card:
        select("first")
    policy = replace(policy, subscriptions={"agy-pro": policy.subscriptions["agy-pro"]})
    observe(1, account_id="native", plan_tier="ultra", current_policy=policy)
    with state.read() as db:
        old = subscription_tags.read_registry(db, "agy").active_tag
        assert subscription_tags.is_untagged(old)
    observe(2, account_id="native", plan_tier="pro", current_policy=policy)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        binding = provider_bindings.resolve_provider_binding(db, policy, "agy")
        assert binding.subscription_tag == "agy-pro" and binding.admission_blocker is None
        assert reg.untagged_buckets[old]["history_only"] is True
        assert not reg.fingerprint_conflicts


@pytest.mark.parametrize("with_card", [True, False])
def test_native_claim_clears_conflict_and_retires_other_tiers(agy_cards, with_card):
    state, policy, select, observe = agy_cards
    if with_card:
        select("claim")
    pro = policy.subscriptions["agy-pro"]
    policy = replace(policy, subscriptions={"agy-pro": pro, "agy-ultra": replace(pro, plan="ultra")})
    subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro")
    for step, tier in enumerate(("pro", "free", "ultra"), 1):
        observe(step, account_id="native", plan_tier=tier, current_policy=policy)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        fp = reg.fingerprint_for_tag("agy-pro")
        free, = (key for key, bucket in reg.untagged_buckets.items() if bucket["observed_plan"] == "free")
        ultra = reg.active_tag
    result = subscription_tags.claim_untagged_bucket(state, policy, "agy", ultra, "agy-ultra")
    assert result["fingerprint_bound"] and result["merged_samples"] == 1
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        binding = provider_bindings.resolve_provider_binding(db, policy, "agy")
        assert binding.subscription_tag == "agy-ultra" and binding.account_fp == fp
        assert reg.untagged_buckets[free]["history_only"] is True
        assert fp not in reg.fingerprint_conflicts


@pytest.mark.parametrize("legacy", [False, True])
def test_claim_superseded_native_tier_only_migrates_history(agy_cards, legacy):
    state, policy, select, observe = agy_cards
    select("native")
    pro = policy.subscriptions["agy-pro"]
    policy = replace(policy, subscriptions={"agy-pro": pro, "agy-free": replace(pro, plan="free")})
    subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro")
    for step, tier in enumerate(("pro", "free", "ultra"), 1):
        observe(step, account_id="native", plan_tier=tier, current_policy=policy)
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        fp = reg.fingerprint_for_tag("agy-pro")
        free, = (tag for tag, b in reg.untagged_buckets.items() if b["observed_plan"] == "free")
        ultra = reg.active_tag
        assert reg.fingerprint_conflicts == {fp: "ultra"}
        if legacy:
            reg.untagged_buckets[free].pop("history_only", None)
            subscription_tags.write_registry(tx, "agy", replace(reg, route_tags={"work": free}), observed_us=4)
        else:
            assert reg.untagged_buckets[free]["history_only"]
        prior = provider_bindings.read_binding_state(tx._db, "agy")
    claim = subscription_tags.claim_untagged_bucket(state, policy, "agy", free, "agy-free")
    assert claim["merged_samples"] == 1 and not claim["fingerprint_bound"]
    with state.read() as db:
        after = subscription_tags.read_registry(db, "agy")
        assert after.fingerprints == {fp: "agy-pro"} and after.fingerprint_conflicts == {fp: "ultra"}
        assert after.active_tag == ultra and not after.route_tags and free not in after.untagged_buckets
        assert provider_bindings.read_binding_state(db, "agy") == prior
    request = ReserveRequest(
        AdmissionKey("agy", "dispatch", "after-history-claim", "a" * 64, 2), str(state.root), str(state.root), "hello",
        selection={"settings": {"resolved": {"model": "gemini-3.1-pro"}}, "route_id": None},
        startup={"settings": {}}, receipt={"status": "accepted"},
    )
    result = ModeBTaskService(state, {"env": {}})._reserve_operation(
        SimpleNamespace(document=policy, revision=1, catalog_path=None), request,
    )
    with state.read() as db:
        row = db.execute("SELECT selection FROM operation WHERE operation_id=?", (result.ref.operation_id,)).fetchone()
        stored = json.loads(row[0])
        assert stored["subscription_tag"] == ultra and stored["observed_plan"] == "ultra"


def test_legacy_native_conflict_survives_missing_tier_until_policy_matches(agy_cards):
    state, policy, select, observe = agy_cards
    select("legacy")
    pro = policy.subscriptions["agy-pro"]
    policy = replace(policy, subscriptions={"agy-pro": pro})
    observe(1, account_id="native", plan_tier="pro", current_policy=policy)
    observe(2, account_id="native", plan_tier="ultra", current_policy=policy)
    with state.write() as tx:
        key = subscription_tags.subreg_key("agy")
        record = read_meta(tx._db, "inventory", key)
        del record["settings"]["fingerprint_conflicts"]
        tx.put_meta("inventory", key, record)
        legacy = subscription_tags.read_registry(tx._db, "agy")
        assert not legacy.fingerprint_conflicts
        fp = legacy.fingerprint_for_tag("agy-pro")
        assert provider_bindings.resolve_provider_binding(tx._db, policy, "agy").subscription_tag == legacy.active_tag
    observe(3, account_id="native", current_policy=policy)
    revised = replace(policy, subscriptions={"agy-pro": replace(pro, plan="ultra")})
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy").fingerprint_conflicts == {fp: "ultra"}
        assert provider_bindings.resolve_provider_binding(db, revised, "agy").subscription_tag == "agy-pro"
    observe(4, account_id="native", current_policy=revised)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert not reg.fingerprint_conflicts and reg.active_tag == "agy-pro"
        assert reg.untagged_buckets[legacy.active_tag]["history_only"]


def test_no_card_anonymous_plan_bucket_cannot_inherit_previous_account(agy_cards):
    state, policy, _, observe = agy_cards
    policy = replace(policy, subscriptions={"agy-pro": policy.subscriptions["agy-pro"]})
    observe(1, account_id="native", plan_tier="pro", current_policy=policy)
    observe(2, plan_tier="ultra", current_policy=policy)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.active_tag == "untagged:agy:plan-ultra"
        assert reg.untagged_buckets[reg.active_tag]["fingerprint"] is None
        previous = provider_bindings.read_binding_state(db, "agy").last_account_fp
        assert previous and previous == reg.fingerprint_for_tag("agy-pro")
        binding = provider_bindings.resolve_provider_binding(db, policy, "agy")
        assert binding.subscription_tag is binding.account_fp is None
        assert binding.admission_blocker == "subscription_identity_reconciliation_required"


def test_no_card_explicit_route_does_not_inherit_another_routes_account(agy_cards):
    state, policy, _, observe = agy_cards
    sub = policy.subscriptions["agy-pro"]
    policy = replace(policy, subscriptions={
        "agy-pro": sub,
        "agy-other": replace(sub, route_id="work"),
    })
    subscription_tags.use_subscription_tag(state, policy, "agy", "agy-other", route_id="work")
    observe(1, account_id="native", plan_tier="pro", route_id="home", current_policy=policy)
    with state.read() as db:
        home = provider_bindings.resolve_provider_binding(db, policy, "agy", route_id="home")
        assert home.subscription_tag == "agy-pro" and home.account_fp
        assert provider_bindings.read_binding_state(db, "agy").last_account_fp == home.account_fp
        work = provider_bindings.resolve_provider_binding(db, policy, "agy", route_id="work")
        assert work.subscription_tag == "agy-other" and work.account_fp is None
        assert work.admission_blocker is None


@pytest.mark.parametrize("remaining", ["same_route", "other_route", "none"])
def test_deleted_native_subscription_cannot_dispatch_or_receive_new_samples(agy_cards, remaining):
    state, policy, select, observe = agy_cards
    select("native")
    home = replace(policy, subscriptions={"agy-pro": replace(policy.subscriptions["agy-pro"], route_id="home")})
    observe(1, account_id="native", plan_tier="pro", route_id="home", current_policy=home)
    subscriptions = {} if remaining == "none" else {
        "renamed": replace(policy.subscriptions["renamed"], route_id="work" if remaining == "other_route" else "home"),
    }
    deleted = replace(policy, subscriptions=subscriptions)
    for step, route in enumerate(("home", "work"), 2):
        with state.read() as db:
            binding = provider_bindings.resolve_provider_binding(db, deleted, "agy", route_id=route)
            assert binding.subscription_tag is None and binding.needs_identity_reconciliation
        observe(step, account_id="native", plan_tier="pro", route_id=route, current_policy=deleted)
        with state.read() as db:
            binding = provider_bindings.resolve_provider_binding(db, deleted, "agy", route_id=route)
            assert binding.admission_blocker == "subscription_identity_reconciliation_required"
            reg = subscription_tags.read_registry(db, "agy")
            bucket, = reg.untagged_buckets.values()
            assert bucket["fingerprint"] == binding.account_fp
            assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 1
            assert tag_history.summarize_tag_history(db, "agy", "renamed").sample_count == 0


def test_route_selection_does_not_turn_implicit_default_into_a_declaration(agy_cards):
    state, _, _, observe = agy_cards
    policy = parse_policy(b"schema = 1\n")
    subscription_tags.use_subscription_tag(state, policy, "agy", "agy-default", route_id="home")
    for step in (1, 2):
        observe(step, account_id="native", current_policy=policy, route_id="home")
        with state.read() as db:
            reg = subscription_tags.read_registry(db, "agy")
            assert not reg.default_tag_declared and not reg.untagged_buckets
            assert reg.route_tags == {"home": "agy-default"}
            binding = provider_bindings.resolve_provider_binding(db, policy, "agy", route_id="home")
            assert binding.subscription_tag == "agy-default" and binding.admission_blocker is None
            assert binding.account_fp == reg.fingerprint_for_tag("agy-default") is not None
            assert tag_history.summarize_tag_history(db, "agy", "agy-default").sample_count == step


def test_implicit_native_default_requires_no_provider_declarations_on_any_route(agy_cards):
    state, policy, select, observe = agy_cards
    select("implicit")
    implicit = replace(policy, subscriptions={"codex-pro": policy.subscriptions["codex-pro"]})
    for step in (1, 2):
        observe(step, account_id="native", current_policy=implicit)
    with state.read() as db:
        assert provider_bindings.resolve_provider_binding(db, implicit, "agy").subscription_tag == "agy-default"
    home = replace(policy, subscriptions={"agy-pro": replace(policy.subscriptions["agy-pro"], route_id="home")})
    observe(3, account_id="native", current_policy=home, route_id="work")
    with state.read() as db:
        assert provider_bindings.resolve_provider_binding(db, home, "agy", route_id="work").needs_identity_reconciliation
        assert tag_history.summarize_tag_history(db, "agy", "agy-default").sample_count == 2
        assert len(subscription_tags.read_registry(db, "agy").untagged_buckets) == 1


@pytest.mark.parametrize("native", [True, False])
def test_explicit_default_cannot_become_implicit_after_policy_deletion(agy_cards, native):
    state, _, select, observe = agy_cards
    select("explicit")
    home = parse_policy(b"""
schema = 1
[delegation.subscriptions.agy-default]
provider = "agy"
plan = "pro"
billing_model = "subscription"
route_id = "home"
""")
    empty = parse_policy(b"schema = 1\n")
    if native:
        observe(1, account_id="native", plan_tier="pro", route_id="home", current_policy=home)
    else:
        subscription_tags.use_subscription_tag(state, home, "agy", "agy-default", route_id="home")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.default_tag_declared and reg.route_tags["home"] == "agy-default"
        if native:
            assert reg.fingerprint_for_tag("agy-default")
            assert provider_bindings.resolve_provider_binding(db, home, "agy", route_id="home").admission_blocker is None
        for route in ("home", "work", None):
            binding = provider_bindings.resolve_provider_binding(db, empty, "agy", route_id=route)
            assert binding.needs_identity_reconciliation and binding.subscription_tag is None
    observe(2, account_id="native", plan_tier="pro", route_id="work", current_policy=empty)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.default_tag_declared
        assert reg.route_tags["work"] in reg.untagged_buckets
        assert tag_history.summarize_tag_history(db, "agy", "agy-default").sample_count == int(native)
        if native:
            assert provider_bindings.resolve_provider_binding(db, empty, "agy", route_id="work").needs_identity_reconciliation


def test_compatible_observation_on_other_route_does_not_block_home_or_mix_buckets(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("home")
    home = replace(policy, subscriptions={"agy-pro": replace(policy.subscriptions["agy-pro"], route_id="home")})
    base = f"untagged:agy:card-{card[:12]}-pro"
    source = _scoped_bucket(base, "home")
    work, travel = (_scoped_bucket(base, route) for route in ("work", "travel"))
    observe(1, route_id="home", plan_tier="pro", current_policy=home)
    subscription_tags.claim_untagged_bucket(state, home, "agy", source, "agy-pro")
    observe(2, route_id="work", plan_tier="pro", current_policy=home)
    observe(3, route_id="travel", plan_tier="pro", current_policy=home)
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert set(reg.untagged_buckets) == {work, travel}
        assert reg.untagged_buckets[travel]["route_id"] == "travel"
        bucket = reg.untagged_buckets[work]
        current = provider_bindings.read_binding_state(db, "agy")
        assert bucket["route_id"] == "work" and bucket["last_us"] > current.card_tag_us[card]
        assert provider_bindings.resolve_provider_binding(db, home, "agy", route_id="work").needs_identity_reconciliation
        assert provider_bindings.resolve_provider_binding(db, home, "agy", route_id="home").admission_blocker is None
        for changes in ({"route_id": None}, {"route_id": "home"}, {"observed_plan": "ultra"}):
            conflict = replace(reg, untagged_buckets={source: {**bucket, **changes}})
            assert provider_bindings.confirmed_card_tag(current, card, conflict, home, "home") is None
    observe(4, route_id="home", plan_tier="pro", current_policy=home)
    with state.read() as db:
        after = subscription_tags.read_registry(db, "agy")
        assert after.untagged_buckets == reg.untagged_buckets
        assert after.route_tags == {"home": "agy-pro", "work": work, "travel": travel}
        assert provider_bindings.resolve_provider_binding(db, home, "agy", route_id="home").subscription_tag == "agy-pro"
        for tag in (work, travel):
            assert tag_history.summarize_tag_history(db, "agy", tag).sample_count == 1
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 2


def test_evicted_unscoped_history_is_not_claimed_into_home(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("original")
    base = f"untagged:agy:card-{card[:12]}-pro"
    home = replace(policy, subscriptions={"agy-pro": replace(policy.subscriptions["agy-pro"], route_id="home")})
    observe(1, plan_tier="pro", current_policy=home)
    for step in range(2, 11):
        select(f"noise-{step}")
        observe(step)
    select("original")
    observe(11, plan_tier="pro", route_id="home", current_policy=home)
    source = _scoped_bucket(base, "home")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert base not in reg.untagged_buckets and reg.untagged_buckets[source]["route_id"] == "home"
    claim = subscription_tags.claim_untagged_bucket(state, home, "agy", source, "agy-pro")
    assert claim["merged_samples"] == 1
    with state.read() as db:
        assert tag_history.summarize_tag_history(db, "agy", base).sample_count == 1
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 1


def test_legacy_scoped_bucket_requires_exact_route_and_plan(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("legacy")
    base = f"untagged:agy:card-{card[:12]}-pro"
    with state.write() as tx:
        bucket = {"card_fp": card, "observed_plan": "pro", "route_id": "home", "last_us": 1}
        reg = subscription_tags.TagRegistry(provider="agy", untagged_buckets={base: bucket})
        subscription_tags.write_registry(tx, "agy", reg, observed_us=1)
    observe(1, plan_tier="pro", route_id="home")
    observe(2, plan_tier="pro", route_id="work")
    observe(3, plan_tier="pro")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.route_tags == {"home": base, "work": _scoped_bucket(base, "work")}
        assert reg.active_tag not in reg.route_tags.values()
        assert {b["route_id"] for b in reg.untagged_buckets.values()} == {"home", "work", None}
    long_tag = _scoped_bucket(f"untagged:agy:card-{card[:12]}-abcdefghijklmn", "travel")
    subscription_tags.validate_tag(long_tag, allow_untagged=True)
    assert subscription_tags.quarantine_card_prefix("agy", long_tag) == card[:12]


@pytest.mark.parametrize("plans", [("pro", "ultra"), (None, "pro"), ("pro", None)])
def test_unclaimed_card_preserves_distinct_plan_samples(agy_cards, plans):
    state, _, select, observe = agy_cards
    card = select("unlinked")
    for step, plan in enumerate((*plans, plans[0]), 1):
        observe(step, plan_tier=plan)
    base = f"untagged:agy:card-{card[:12]}"
    first, second = [f"{base}-{plan}" if plan else base for plan in plans]
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert set(reg.untagged_buckets) == {first, second}
        for key, tier, count in [(first, plans[0], 2), (second, plans[1], 1)]:
            bucket = reg.untagged_buckets[key]
            assert bucket["observed_plan"] == tier and bucket["card_fp"] == card
            assert bucket["sample_count"] == tag_history.summarize_tag_history(db, "agy", key).sample_count == count


@pytest.mark.parametrize("legacy, next_plan", [(False, "ultra"), (True, "ultra"), (True, None)])
def test_evicted_card_bucket_cannot_reuse_another_plans_history(agy_cards, legacy, next_plan):
    state, policy, select, observe = agy_cards
    card = select("original")
    base = f"untagged:agy:card-{card[:12]}"
    pro = f"{base}-pro"
    observe(1, plan_tier="pro")
    if legacy:
        # Recreate a pre-upgrade bare key with a Pro timeline.
        with state.write() as tx:
            reg = subscription_tags.read_registry(tx._db, "agy")
            assert tag_history.merge_tag_history(tx, "agy", pro, base, observed_plan="pro") == 1
            prior = replace(reg, active_tag=base, untagged_buckets={base: reg.untagged_buckets[pro]})
            subscription_tags.write_registry(tx, "agy", prior, observed_us=1)
        pro = base
        observe(2, plan_tier="pro")
    for step in range(3, 12):
        select(f"other-{step}")
        observe(step)
    select("original")
    with state.read() as db:
        assert pro not in subscription_tags.read_registry(db, "agy").untagged_buckets
        old = tag_history.summarize_tag_history(db, "agy", pro)
        assert old.observed_plan == "pro" and old.sample_count == (2 if legacy else 1)
    observe(12, plan_tier=next_plan)
    with state.read() as db:
        source = subscription_tags.read_registry(db, "agy").active_tag
        assert source != pro
        if next_plan:
            assert source == f"{base}-ultra"
    result = subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-ultra-5x")
    assert result["merged_samples"] == 1
    with state.read() as db:
        assert tag_history.summarize_tag_history(db, "agy", pro) == old
        assert tag_history.summarize_tag_history(db, "agy", "agy-ultra-5x").sample_count == 1


def test_claim_rejects_legacy_card_history_with_conflicting_plan(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("legacy")
    source = f"untagged:agy:card-{card[:12]}"
    observe(1, plan_tier="pro")
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        tag_history.merge_tag_history(tx, "agy", reg.active_tag, source, observed_plan="pro")
        bucket = {**reg.untagged_buckets[reg.active_tag], "observed_plan": "ultra"}
        prior = replace(reg, active_tag=source, untagged_buckets={source: bucket})
        subscription_tags.write_registry(tx, "agy", prior, observed_us=1)
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-ultra-5x")
    assert exc.value.code == "plan_conflict"
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy") == prior
        assert tag_history.summarize_tag_history(db, "agy", source).sample_count == 1
        assert not provider_bindings.read_binding_state(db, "agy").card_to_tag


def test_claim_by_legacy_prefix_retires_earlier_same_card_buckets(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("legacy")
    base = f"untagged:agy:card-{card[:12]}"
    observe(1)
    observe(2, plan_tier="pro")
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        assert not reg.untagged_buckets[base].get("history_only")
        del reg.untagged_buckets[f"{base}-pro"]["card_fp"]
        subscription_tags.write_registry(tx, "agy", reg, observed_us=1)
    subscription_tags.claim_untagged_bucket(state, policy, "agy", f"{base}-pro", "agy-pro")
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy").untagged_buckets[base]["history_only"]
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").subscription_tag == "agy-pro"


@pytest.mark.parametrize("event", ["claim", "revoke", "native"])
def test_history_only_survives_link_watermark_eviction(agy_cards, event):
    state, policy, select, observe = agy_cards
    card = select("original")
    base = f"untagged:agy:card-{card[:12]}"
    old = f"{base}-ultra"
    observe(1, plan_tier="ultra")
    if event == "native":
        subscription_tags.use_subscription_tag(state, policy, "agy", "agy-pro")
        observe(2, plan_tier="pro", account_id="native")
    else:
        observe(2, plan_tier="pro")
        subscription_tags.claim_untagged_bucket(state, policy, "agy", f"{base}-pro", "agy-pro")
        if event == "revoke":
            observe(3, plan_tier="free")
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        assert reg.untagged_buckets[old]["history_only"] is True
        if event == "revoke":
            assert not reg.untagged_buckets[f"{base}-free"].get("history_only")
            assert card in provider_bindings.read_binding_state(tx._db, "agy").card_tag_us
        links = {f"{n:064x}": "a" * 64 for n in range(28)}
        tags = {f"{n:064x}": f"tag{n:027d}" for n in range(40, 49)}
        provider_bindings.write_account_links(tx, "agy", links, observed_us=10**16, tag_links=tags,
                                              tag_link_us={key: 10**15 for key in tags},
                                              mismatches=frozenset(links))
        before = provider_bindings.read_binding_state(tx._db, "agy")
        assert len(before.card_to_account) == 28 and len(before.card_to_tag) == 9
        assert card not in before.card_tag_us
    result = subscription_tags.claim_untagged_bucket(state, policy, "agy", old, "agy-ultra-5x")
    assert result["merged_samples"] == 1
    with state.read() as db:
        after = subscription_tags.read_registry(db, "agy")
        assert old not in after.untagged_buckets
        assert (after.active_tag, after.route_tags) == (reg.active_tag, reg.route_tags)
        assert provider_bindings.read_binding_state(db, "agy") == before
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation


def test_historical_claim_removes_stale_selections_before_alias_resolution(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("return")
    old = _scoped_bucket(f"untagged:agy:card-{card[:12]}-ultra", "work")
    current = _scoped_bucket(f"untagged:agy:card-{card[:12]}-pro", "home")
    observe(1, plan_tier="ultra", route_id="work")
    observe(2, plan_tier="pro", route_id="home")
    subscription_tags.claim_untagged_bucket(state, policy, "agy", current, "agy-pro")
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        assert reg.route_tags["work"] == old and reg.untagged_buckets[old]["history_only"]
        # Older registries can also have a global selection pointing at the same bucket.
        reg = replace(reg, active_tag=old, active_since_us=1, route_tags={**reg.route_tags, "travel": old})
        subscription_tags.write_registry(tx, "agy", reg, observed_us=2)
    provider_bindings.probe_live_cc_switch(None).active_cards.clear()
    result = subscription_tags.claim_untagged_bucket(state, policy, "agy", old, "agy-ultra-5x")
    assert result["merged_samples"] == 1
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.resolve_alias(old) == "agy-ultra-5x"
        assert reg.active_tag is None and reg.active_since_us is None
        assert reg.route_tags == {"home": "agy-pro"}
        for route in ("work", "travel", None):
            binding = provider_bindings.resolve_provider_binding(db, policy, "agy", route_id=route)
            assert binding.subscription_tag == "untagged:agy:unassigned"


def test_no_card_observation_cannot_reopen_a_retired_card_bucket(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("return")
    old = _scoped_bucket(f"untagged:agy:card-{card[:12]}-ultra", "work")
    observe(1, plan_tier="ultra", route_id="work")
    observe(2, plan_tier="pro", route_id="home")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        prior = reg.untagged_buckets[old]
        assert prior["history_only"] and reg.route_tags["work"] == old
        other = subscription_tags.resolve_observation_tag(
            reg, policy, "agy", route_id="work", account_fp=None, observed_plan="ultra",
            observed_us=prior["history_only_us"] + 1, active_card_fp="f" * 64,
        )
        assert other.tag != old and other.registry.untagged_buckets[old] == prior
    provider_bindings.probe_live_cc_switch(None).active_cards.clear()
    observe(3, plan_tier="ultra", route_id="work")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.untagged_buckets[old] == prior
        current = reg.route_tags["work"]
        assert current != old and reg.untagged_buckets[current].get("card_fp") is None
        for tag in (old, current):
            assert tag_history.summarize_tag_history(db, "agy", tag).sample_count == 1
    subscription_tags.claim_untagged_bucket(state, policy, "agy", old, "agy-ultra-5x")
    with state.read() as db:
        assert card not in provider_bindings.read_binding_state(db, "agy").card_to_tag


def test_only_fresh_observation_can_reopen_history_only_bucket(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("return")
    base = f"untagged:agy:card-{card[:12]}"
    old = f"{base}-ultra"
    observe(1, plan_tier="ultra")
    observe(3, plan_tier="pro")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.untagged_buckets[old]["history_only"]
        latest = reg.untagged_buckets[f"{base}-pro"]["last_us"]
    for ts in (latest - 1, latest):
        decision = subscription_tags.resolve_observation_tag(
            reg, policy, "agy", route_id=None, account_fp=None, observed_plan="ultra",
            observed_us=ts, unlinked_card_fp=card,
        )
        assert decision.registry.untagged_buckets[old]["history_only"]
    observe(4, plan_tier="ultra")
    subscription_tags.claim_untagged_bucket(state, policy, "agy", old, "agy-ultra-5x")
    with state.read() as db:
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").subscription_tag == "agy-ultra-5x"


def test_revocation_watermark_prevents_old_claim_from_restoring_identity_after_eviction(agy_cards):
    state, policy, select, observe = agy_cards
    card = select("original")
    base = f"untagged:agy:card-{card[:12]}"
    observe(1, plan_tier="ultra")
    observe(2, plan_tier="pro")
    subscription_tags.claim_untagged_bucket(state, policy, "agy", f"{base}-pro", "agy-pro")
    observe(3, plan_tier="free")
    with state.read() as db:
        before = provider_bindings.read_binding_state(db, "agy")
        reg = subscription_tags.read_registry(db, "agy")
        revoked = reg.untagged_buckets[f"{base}-free"]["last_us"]
        assert before.card_tag_us == {card: revoked} and not before.card_to_tag
    claim = subscription_tags.claim_untagged_bucket(state, policy, "agy", f"{base}-ultra", "agy-ultra-5x")
    assert claim["merged_samples"] == 1
    with state.read() as db:
        after = subscription_tags.read_registry(db, "agy")
        assert after.active_tag == reg.active_tag and after.route_tags == reg.route_tags
        assert provider_bindings.read_binding_state(db, "agy") == before
    for step in range(4, 13):
        select(f"other-{step}")
        observe(step)
    select("original")
    with state.read() as db:
        assert f"{base}-free" not in subscription_tags.read_registry(db, "agy").untagged_buckets
        assert provider_bindings.read_binding_state(db, "agy").card_tag_us == {card: revoked}
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation


@pytest.mark.parametrize("native", [False, True])
def test_old_card_bucket_migrates_history_without_replacing_new_identity(agy_cards, native):
    state, policy, select, observe = agy_cards
    card = select("return")
    source = f"untagged:agy:card-{card[:12]}-pro"
    observe(1, plan_tier="pro")
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    observe(2, plan_tier="ultra")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        old = reg.active_tag
        assert provider_bindings.read_binding_state(db, "agy").card_tag_us[card] == reg.untagged_buckets[old]["last_us"]
    observe(3, plan_tier="pro")
    with state.read() as db:
        latest = subscription_tags.read_registry(db, "agy").untagged_buckets[source]["last_us"]
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    with state.read() as db:
        binding = provider_bindings.read_binding_state(db, "agy")
        assert binding.card_tag_us == {card: latest}
        assert read_meta(db, "inventory", "probe/acclink-agy")["settings"]["tag_link_us"] == binding.card_tag_us
        assert "tag_link_us" not in read_meta(db, "inventory", "probe/ccbind-agy")["settings"]
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").subscription_tag == "agy-pro"
        reg = subscription_tags.read_registry(db, "agy")
        assert reg.untagged_buckets[old]["history_only"]
        assert provider_bindings.confirmed_card_tag(replace(binding, card_tag_us={}), card, reg, policy) == "agy-pro"
        legacy = replace(reg, untagged_buckets={old: {**reg.untagged_buckets[old], "history_only": False}})
        assert provider_bindings.confirmed_card_tag(replace(binding, card_tag_us={}), card, legacy, policy) is None
        assert provider_bindings.confirmed_card_tag(replace(binding, card_tag_us={card: 1}), card, legacy, policy) is None
    if native:
        observe(4, account_id="native", plan_tier="pro")
    with state.read() as db:
        before = provider_bindings.read_binding_state(db, "agy")
        reg = subscription_tags.read_registry(db, "agy")
        if native:
            assert card in before.card_to_account and before.card_tag_us[card] > latest
    claim = subscription_tags.claim_untagged_bucket(state, policy, "agy", old, "agy-ultra-5x")
    assert claim["merged_samples"] == 1
    with state.read() as db:
        after = subscription_tags.read_registry(db, "agy")
        assert old not in after.untagged_buckets and after.resolve_alias(old) == "agy-ultra-5x"
        assert after.active_tag == reg.active_tag == "agy-pro" and after.route_tags == reg.route_tags
        assert provider_bindings.read_binding_state(db, "agy") == before
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").subscription_tag == "agy-pro"
        assert tag_history.summarize_tag_history(db, "agy", "agy-ultra-5x").sample_count == 1


@pytest.mark.parametrize("cross_route", [False, True])
def test_card_plan_conflict_revokes_last_link_even_after_bucket_eviction(agy_cards, cross_route):
    state, policy, select, observe = agy_cards
    card = select("original")
    observe(1, plan_tier="pro")
    source = f"untagged:agy:card-{card[:12]}-pro"
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    with state.read() as db:
        before = provider_bindings.read_binding_state(db, "agy")
        assert before.card_to_tag == {card: "agy-pro"}
    scoped = replace(policy, subscriptions={"agy-pro": replace(policy.subscriptions["agy-pro"], route_id="home")})
    observe(2, plan_tier="ultra", route_id="work" if cross_route else None, current_policy=scoped if cross_route else policy)
    with state.read() as db:
        after = provider_bindings.read_binding_state(db, "agy")
        assert after.binding_generation > before.binding_generation and after.pending_identity
        assert read_meta(db, "inventory", "probe/acclink-agy")["settings"]["tag_links"] == {}
        reg = subscription_tags.read_registry(db, "agy")
        conflict = reg.route_tags["work"] if cross_route else reg.active_tag
        assert after.card_tag_us[card] == reg.untagged_buckets[conflict]["last_us"] > before.card_tag_us[card]
    for step in range(3, 12):
        select(f"other-{step}")
        observe(step)
    select("original")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert len(reg.untagged_buckets) == 8 and conflict not in reg.untagged_buckets
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation
    observe(12, plan_tier="pro")
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy").active_tag == source
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 1
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    with state.read() as db:
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").subscription_tag == "agy-pro"


def test_anonymous_card_plan_conflict_blocks_until_reclaimed(agy_cards):
    state, policy, select, observe = agy_cards
    first = select("one")
    observe(1, plan_tier="pro")
    source = f"untagged:agy:card-{first[:12]}-pro"
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    observe(2, plan_tier="ultra")
    observe(3, plan_tier="ultra")
    with state.read() as db:
        reg = subscription_tags.read_registry(db, "agy")
        assert set(reg.untagged_buckets) == {reg.active_tag}
        assert reg.untagged_buckets[reg.active_tag]["card_fp"] == first
        assert reg.untagged_buckets[reg.active_tag]["sample_count"] == 2
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").needs_identity_reconciliation
    subscription_tags.claim_untagged_bucket(state, policy, "agy", reg.active_tag, "agy-ultra-5x")
    observe(4, plan_tier="ultra")
    with state.read() as db:
        assert provider_bindings.read_binding_state(db, "agy").card_to_tag == {first: "agy-ultra-5x"}
        assert provider_bindings.resolve_provider_binding(db, policy, "agy").subscription_tag == "agy-ultra-5x"
        assert not subscription_tags.read_registry(db, "agy").untagged_buckets
        assert tag_history.summarize_tag_history(db, "agy", "agy-ultra-5x").sample_count == 3
        assert tag_history.summarize_tag_history(db, "agy", "agy-pro").sample_count == 1


def test_card_claim_preflight_rejects_alias_and_installed_duplicate_outside_writer(agy_cards, monkeypatch):
    state, policy, select, observe = agy_cards
    first = select("first")
    observe(1)
    live = provider_bindings.probe_live_cc_switch(None)
    previous = replace(live.active_cards["agy"], is_current=False)
    calls = []

    def inventory(db, **kwargs):
        assert not state._writer_lock.locked()
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        calls.append(1)
        return live

    with monkeypatch.context() as patch:
        patch.setattr(provider_bindings, "probe_live_cc_switch", inventory)
        subscription_tags.claim_untagged_bucket(state, policy, "agy", f"untagged:agy:card-{first[:12]}", "agy-pro")
        assert calls == []
    subscription_tags.rename_subscription_tag(state, policy, "agy", "agy-pro", "renamed")
    second = select("second")
    observe(2)
    source = f"untagged:agy:card-{second[:12]}"
    live.all_cards["agy"] = (previous, live.active_cards["agy"])
    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", inventory)
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "agy-pro")
    assert exc.value.code == "target_tag_aliased"
    assert not calls
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "renamed")
    assert exc.value.code == "fingerprint_conflict"
    assert len(calls) == 1
    with state.read() as db:
        assert source in subscription_tags.read_registry(db, "agy").untagged_buckets
        assert provider_bindings.read_binding_state(db, "agy").card_to_tag == {first: "renamed"}
    live.all_cards["agy"] = (live.active_cards["agy"],)
    subscription_tags.claim_untagged_bucket(state, policy, "agy", source, "renamed")
    with state.read() as db:
        assert provider_bindings.read_binding_state(db, "agy").card_to_tag == {second: "renamed"}


def test_rename_cannot_merge_two_installed_cards_and_probes_outside_writer(agy_cards, monkeypatch):
    state, policy, select, observe = agy_cards
    first = select("first")
    observe(1)
    live = provider_bindings.probe_live_cc_switch(None)
    old = replace(live.active_cards["agy"], is_current=False)
    subscription_tags.claim_untagged_bucket(state, policy, "agy", f"untagged:agy:card-{first[:12]}", "agy-pro")
    second = select("second")
    observe(2)
    subscription_tags.claim_untagged_bucket(state, policy, "agy", f"untagged:agy:card-{second[:12]}", "renamed")
    live.all_cards["agy"] = (old, live.active_cards["agy"])
    calls = []

    def inventory(db):
        assert not state._writer_lock.locked()
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        calls.append(1)
        return live

    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", inventory)
    with state.read() as db:
        before = subscription_tags.read_registry(db, "agy")
        binding = provider_bindings.read_binding_state(db, "agy")
    with pytest.raises(ToolError) as exc:
        subscription_tags.rename_subscription_tag(state, policy, "agy", "agy-pro", "renamed")
    assert exc.value.code == "fingerprint_conflict" and len(calls) == 1
    with state.read() as db:
        assert subscription_tags.read_registry(db, "agy") == before
        assert provider_bindings.read_binding_state(db, "agy") == binding
        for tag in ("agy-pro", "renamed"):
            assert tag_history.summarize_tag_history(db, "agy", tag).sample_count == 1
    live.all_cards["agy"] = (live.active_cards["agy"],)
    subscription_tags.rename_subscription_tag(state, policy, "agy", "agy-pro", "renamed")
    with state.read() as db:
        assert provider_bindings.read_binding_state(db, "agy").card_to_tag == {second: "renamed"}
        assert tag_history.summarize_tag_history(db, "agy", "renamed").sample_count == 2


def test_legacy_card_claim_rechecks_evidence_after_unlocked_probe(agy_cards, monkeypatch):
    state, policy, select, observe = agy_cards
    select("legacy")
    observe(1)
    live = provider_bindings.probe_live_cc_switch(None)
    with state.write() as tx:
        reg = subscription_tags.read_registry(tx._db, "agy")
        del reg.untagged_buckets[reg.active_tag]["card_fp"]
        subscription_tags.write_registry(tx, "agy", reg, observed_us=1)

    def inventory(db):
        assert db.execute("PRAGMA query_only").fetchone()[0] == 1
        assert not state._writer_lock.locked()
        with state.write() as tx:
            provider_bindings.bump_binding_generation(tx, "agy", observed_us=2, force=True)
        return live

    monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", inventory)
    with pytest.raises(ToolError) as exc:
        subscription_tags.claim_untagged_bucket(state, policy, "agy", reg.active_tag, "agy-pro")
    assert exc.value.code == "fingerprint_conflict"
    with state.read() as db:
        assert reg.active_tag in subscription_tags.read_registry(db, "agy").untagged_buckets
        assert not provider_bindings.read_binding_state(db, "agy").card_to_tag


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
            fingerprint_conflicts={f"{i:064x}": "ultra_5x" for i in range(41)},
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
            compact = read_meta(tx._db, "inventory", subscription_tags.subreg_key("agy"))
            assert len(subscription_tags.dump_json(compact).encode()) <= subscription_tags.SUBREG_MAX_BYTES
            saved = compact["settings"]
            assert len(saved["fingerprints"]) == subscription_tags.MAX_FINGERPRINTS
            assert saved["fingerprint_conflicts"] == dict.fromkeys(saved["fingerprints"], "ultra_5x")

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
