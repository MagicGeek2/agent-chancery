"""Unified dynamic provider binding, live CC Switch synchronization, and cross-mode isolation.

Responsibilities:
  - Fast stamp-checked live CC Switch inventory read (zero TTL lag on DB/WAL/SHM change;
    strict P3 no-`meta` / no-`settings_config` guarded reader; versioned consent scope).
  - Non-secret native execution auth/endpoint evidence observation & out-of-band mismatch detection
    (`detect_native_contradiction`: `native_mode_mismatch`, `native_account_mismatch`).
  - Unified `ProviderBinding` resolver returning dynamic `"subscription" | "payg" | "unknown"`
    before quota lookup, capability gating, admission, follow-ups, and UI projection.
  - Shared `resolve_operation_billing()` immutable classifier guaranteeing strict cross-mode
    accounting isolation across `evidence.py`, `quota_economics.py`, `estimator.py`, `profiles.py`,
    `budget.py`, `modeb.py`, and `cash.py`.
  - Companion `probe/qbind-*`, `probe/ccbind-*`, and `probe/acclink-*` metadata (strictly
    `ns="inventory"`, `v=1`, zero DDL changes, zero raw CC Switch card names/PII persisted).
  - Shared `verify_binding_identity()` and `CCProbeFence` enforcing symmetric drift detection.
  - Pure-stdlib macOS `kqueue` `BindingMonitor` for long-running MCP servers.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
import errno
import logging
import os
from pathlib import Path
import select
import sqlite3
import stat
import subprocess
import sys
from threading import Event, Lock, Thread, current_thread
import time
from typing import Callable, Literal, Mapping

from chancery.agents.api_channels import (
    CC_SWITCH_APP_TYPES,
    ChannelDecision,
    ChannelObservation,
    _cc_switch_consent_details,
    channel_fingerprint,
    clear_cc_switch_cache,
    is_third_party_observation,
    probe_native_endpoint_observation,
    resolve_dispatch_channel,
    state_root_salt,
)
from chancery.agents.cc_switch import (
    CONSENT_SCOPE_V2,
    GuardedMonitorReader,
    current_card_ids,
    read_cards,
    sanitize_display_name,
    stamps as cc_switch_stamps,
)
from chancery.agents.quota import NATIVE_SOURCES
from chancery.agents.quota_history import ROUTES as QUOTA_ROUTES_PER_PROVIDER
from chancery.agents.subscription_tags import (
    TAG_RE, card_tag_allowed, is_untagged, mark_card_history, plan_compatible, quarantine_card_prefix,
    read_registry, remember_declared_default, resolve_dispatch_tag, subscription_tag_allowed, valid_fingerprint,
    write_registry,
)
from chancery.common import ToolError, utc_microseconds
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state import StateError, is_maintenance_pending_error, is_terminal_state_error
from chancery.state.modeb_locks import binding_pending
from chancery.state.modeb_schema import dump_json, read_meta
from chancery.usage.source import instant


_LOG = logging.getLogger(__name__)
_LIVE_CACHE_LOCK = Lock()
_LIVE_CACHE: dict[str, object] = {"ts": 0.0, "stamps": None, "extended": None, "report": None}
_LIVE_CACHE_TTL_SECONDS = 5.0
QBIND_MAX_BYTES = 2048
CCBIND_MAX_BYTES = 8192
ACCLINK_MAX_BYTES = 8192  # Shared by native links, explicit tag links and contradictions.
MAX_CARD_ACCOUNT_LINKS = 28

_OAUTH_PROVIDER_TYPES = frozenset({"codex_oauth", "agy_oauth", "kimi_oauth", "oauth"})
_UNSET = object()


def clear_live_cache() -> None:
    """Reset all process-local CC Switch stamp caches (consent revocation, monitor events, tests)."""
    _clear_live_report()
    clear_cc_switch_cache()


def _clear_live_report() -> None:
    with _LIVE_CACHE_LOCK:
        _LIVE_CACHE.update(ts=0.0, stamps=None, extended=None, report=None)


def _classification_conflict(category: str | None, provider_type: str | None) -> bool:
    category = (category or "").strip().lower()
    kind = (provider_type or "").strip().lower()
    if category in ("custom", "third_party"):
        return kind in _OAUTH_PROVIDER_TYPES or kind == "subscription" or kind.endswith("_oauth")
    return category == "official" and kind in (
        "custom", "third_party", "third_party_api", "custom_api", "api_key", "codex_api_key", "openai_api",
    )


def _classify_cc_mode_hint(
    provider: str,
    category: str | None,
    provider_type: str | None,
    *,
    has_provider_type_col: bool = True,
) -> Literal["subscription", "payg", "unknown"]:
    """Classify structural billing mode from P3-safe CC Switch scalar columns only."""
    cat = (category or "").strip().lower()
    ptype = (provider_type or "").strip().lower()
    if _classification_conflict(cat, ptype):
        return "unknown"
    if provider in ("codex", "agy"):
        if cat == "official" or ptype in _OAUTH_PROVIDER_TYPES:
            return "subscription"
        if cat in ("custom", "third_party") or (has_provider_type_col and cat == "" and not ptype):
            return "payg"
        return "unknown"
    if provider == "kimi":
        if cat == "official" or ptype in _OAUTH_PROVIDER_TYPES:
            return "subscription"
        if cat in ("custom", "third_party"):
            return "payg"
        return "unknown"
    if provider in ("grok", "dsh"):
        return "payg"
    return "unknown"


@dataclass(frozen=True)
class LiveCCSwitchCard:
    provider: str
    app_type: str
    card_fp: str
    card_short_id: str
    display_name: str | None
    category: str | None
    provider_type: str | None
    cost_multiplier_hint: str | None
    is_current: bool
    mode_hint: Literal["subscription", "payg", "unknown"]


@dataclass(frozen=True)
class CCSwitchSnapshot:
    status: Literal["ok", "no_active_card", "unconsented", "absent", "not_installed",
                    "unreadable", "busy_or_locked", "conflict", "error", "unknown"]
    reason: str | None = None
    consent_at: str | None = None
    consent_scope: str | None = None
    active_cards: dict[str, LiveCCSwitchCard] = field(default_factory=dict)
    all_cards: dict[str, tuple[LiveCCSwitchCard, ...]] = field(default_factory=dict)
    ambiguous_providers: frozenset[str] = frozenset()
    db_mtime_us: int | None = None
    wal_write_active: bool = False


def _max_stamp_mtime_us(stamp_map: Mapping | None) -> int | None:
    if not isinstance(stamp_map, Mapping):
        return None
    best: int | None = None
    for key in ("db", "-wal"):
        item = stamp_map.get(key)
        if isinstance(item, Mapping) and isinstance(item.get("mtime_ns"), int):
            us = item["mtime_ns"] // 1000
            if best is None or us > best:
                best = us
    return best


def probe_live_cc_switch(
    db: sqlite3.Connection | None,
    *,
    state_root_id: str | None = None,
    cc_db: Path | None = None,
    force_refresh: bool = False,
    private_note_labels: list | None = None,
    monitor_reader: GuardedMonitorReader | None = None,
) -> CCSwitchSnapshot:
    """Read live CC Switch cards across all executor families with instant stamp invalidation.

    - Strictly gated by `cc_switch_consent == "yes"`.
    - Honors versioned consent scope (`cards_v2_extended` unlocks scalar `cost_multiplier` &
      `provider_type`; legacy `cards_v1` grants stay strictly on the original 5 columns).
    - Stats db/wal/shm on every call (<0.05ms); any file change bypasses cache immediately.
    - Never reads `settings_config`, `meta`, `notes`, or `website_url`.
    """
    # A failed refresh (including a failed stat) must not resurrect the old card.
    if force_refresh and cc_db is None:
        _clear_live_report()
    consented, consent_at, consent_scope = _cc_switch_consent_details(db)
    if not consented:
        if monitor_reader is not None:
            monitor_reader.close()
        return CCSwitchSnapshot(
            status="unconsented", reason="cc_switch_unconsented",
            consent_at=consent_at, consent_scope=consent_scope,
        )

    use_extended = consent_scope == CONSENT_SCOPE_V2
    target_db = cc_db if cc_db is not None else Path.home() / ".cc-switch" / "cc-switch.db"
    try:
        cur_stamps = cc_switch_stamps(target_db)
    except OSError:
        return CCSwitchSnapshot(
            status="unreadable", reason="cc_switch_unreadable",
            consent_at=consent_at, consent_scope=consent_scope,
        )

    if cur_stamps.get("db") is None:
        return CCSwitchSnapshot(
            status="absent", reason="cc_switch_missing_database",
            consent_at=consent_at, consent_scope=consent_scope,
        )

    now = time.monotonic()
    report = None
    if not force_refresh and cc_db is None:
        with _LIVE_CACHE_LOCK:
            cached_report = _LIVE_CACHE.get("report")
            if (
                cached_report is not None
                and _LIVE_CACHE.get("stamps") == cur_stamps
                and _LIVE_CACHE.get("extended") is use_extended
                and now - float(_LIVE_CACHE.get("ts") or 0.0) < _LIVE_CACHE_TTL_SECONDS
            ):
                report = cached_report
    if report is None:
        try:
            options = {"monitor_reader": monitor_reader} if monitor_reader is not None else {}
            report = read_cards(timeout=1.0 if monitor_reader else 3.0, db=target_db,
                                include_extended=use_extended, **options)
        except OSError:
            return CCSwitchSnapshot(
                status="unreadable", reason="cc_switch_unreadable",
                consent_at=consent_at, consent_scope=consent_scope,
            )
        if (cc_db is None and isinstance(report, dict) and report.get("status") == "ok"
                and not report.get("wal_write_active")):
            with _LIVE_CACHE_LOCK:
                _LIVE_CACHE.update(
                    ts=now, stamps=report.get("after") or cur_stamps,
                    extended=use_extended, report=report,
                )
        elif cc_db is None and isinstance(report, dict) and report.get("wal_write_active"):
            _clear_live_report()

    if not isinstance(report, dict):
        return CCSwitchSnapshot(
            status="unreadable", reason="cc_switch_unreadable",
            consent_at=consent_at, consent_scope=consent_scope,
        )
    wal_write_active = report.get("wal_write_active") is True
    if report.get("status") != "ok":
        reason = str(report.get("reason") or report.get("status") or "error")
        if reason in ("missing_database", "missing", "not_found", "absent"):
            status = "absent"
        elif reason in ("busy_or_locked", "files_changed_during_read"):
            status = "busy_or_locked"
        elif reason == "conflicting_current_cards":
            status = "conflict"
        else:
            status = "unreadable"
        return CCSwitchSnapshot(
            status=status, reason=f"cc_switch_{reason}", wal_write_active=wal_write_active,
            consent_at=consent_at, consent_scope=consent_scope,
        )

    salt = state_root_id or state_root_salt(db)
    raw_cards = report.get("cards") or ()
    if private_note_labels is not None:
        private_note_labels.extend((c.get("name"), c.get("card_id")) for c in raw_cards if isinstance(c, dict))
    active_by_provider: dict[str, LiveCCSwitchCard] = {}
    all_by_provider: dict[str, tuple[LiveCCSwitchCard, ...]] = {}
    ambiguous: set[str] = set()

    for provider, app_type in CC_SWITCH_APP_TYPES.items():
        fam_raw = [c for c in raw_cards if isinstance(c, dict) and c.get("app_type") == app_type]
        if not fam_raw:
            continue
        cur_ids = current_card_ids(fam_raw)
        if cur_ids is None or len(cur_ids) > 1:
            ambiguous.add(provider)
            continue
        built: list[LiveCCSwitchCard] = []
        active_id = next(iter(cur_ids)) if cur_ids else None
        for row in fam_raw:
            card_id = row.get("card_id")
            if not isinstance(card_id, str) or not card_id:
                continue
            fp = channel_fingerprint(salt, provider, "cc_switch", f"{app_type}:{card_id}")
            cat = row.get("category") if isinstance(row.get("category"), str) else None
            ptype = row.get("provider_type") if isinstance(row.get("provider_type"), str) else None
            mult = row.get("cost_multiplier") if isinstance(row.get("cost_multiplier"), str) else None
            has_ptype_col = "provider_type" in row
            card = LiveCCSwitchCard(
                provider=provider,
                app_type=app_type,
                card_fp=fp,
                card_short_id=fp[:10],
                display_name=sanitize_display_name(row.get("name")),
                category=cat,
                provider_type=ptype,
                cost_multiplier_hint=mult,
                is_current=(card_id == active_id),
                mode_hint=_classify_cc_mode_hint(provider, cat, ptype, has_provider_type_col=has_ptype_col),
            )
            built.append(card)
            if card.is_current:
                active_by_provider[provider] = card
        if built:
            all_by_provider[provider] = tuple(built)

    return CCSwitchSnapshot(
        status="ok",
        reason=None,
        consent_at=consent_at,
        consent_scope=consent_scope,
        active_cards=active_by_provider,
        all_cards=all_by_provider,
        ambiguous_providers=frozenset(ambiguous),
        db_mtime_us=_max_stamp_mtime_us(report.get("after") or cur_stamps),
        wal_write_active=wal_write_active,
    )


# ---------------------------------------------------------------------------
# Companion binding storage (`probe/qbind-*`, `probe/ccbind-*`, `probe/acclink-*`)
# ---------------------------------------------------------------------------

def qbind_key(route_cache_key: str) -> str:
    """Companion binding metadata key for a `probe/quota-<provider>-<scope>` record."""
    if not route_cache_key.startswith("probe/quota-"):
        raise ValueError(f"Expected probe/quota-* key, got {route_cache_key!r}")
    return route_cache_key.replace("probe/quota-", "probe/qbind-", 1)


def read_quota_binding(db: sqlite3.Connection | None, route_cache_key: str) -> dict | None:
    if db is None:
        return None
    try:
        rec = read_meta(db, "inventory", qbind_key(route_cache_key))
    except (ValueError, KeyError, TypeError):
        return None
    if not isinstance(rec, dict) or rec.get("v") != 1:
        return None
    data = rec.get("settings")
    if not isinstance(data, dict) or data.get("format") != "qbind/1":
        return None
    return data


def write_quota_binding(
    tx,
    provider: str,
    route_cache_key: str,
    *,
    observed_us: int,
    subscription_tag: str | None,
    cc_card_fp: str | None,
    cc_mode_hint: str | None,
    consent_at: str | None = None,
    binding_generation: int | None = None,
    cc_status: str | None = None,
) -> None:
    """Persist salted binding stamp alongside a quota observation (zero raw card names/PII)."""
    rec = {
        "v": 1,
        "observed_us": observed_us,
        "settings": {
            "format": "qbind/1",
            "provider": provider,
            "subscription_tag": subscription_tag,
            "cc_card_fp": cc_card_fp,
            "cc_mode_hint": cc_mode_hint,
            "consent_at": consent_at,
            "binding_generation": binding_generation,
            "cc_status": cc_status,
        },
    }
    dump_json(rec, limit=QBIND_MAX_BYTES)
    tx.put_meta("inventory", qbind_key(route_cache_key), rec)
    stale = tx._db.execute(
        """
        SELECT k FROM state_meta WHERE ns='inventory' AND k GLOB ?
        ORDER BY json_extract(value, '$.observed_us') DESC, k LIMIT 1 OFFSET ?
        """,
        (f"probe/qbind-{provider}-*", QUOTA_ROUTES_PER_PROVIDER),
    ).fetchone()
    if stale:
        tx.delete_meta("inventory", stale[0])


def ccbind_key(provider: str) -> str:
    return f"probe/ccbind-{provider}"


def acclink_key(provider: str) -> str:
    return f"probe/acclink-{provider}"


def _binding_settings(db, key: str, fmt: str) -> dict:
    if db is None:
        return {}
    try:
        rec = read_meta(db, "inventory", key)
    except (ValueError, KeyError, TypeError):
        return {}
    data = rec.get("settings") if isinstance(rec, dict) and rec.get("v") == 1 else None
    return data if isinstance(data, dict) and data.get("format") == fmt else {}


def _native_links(data: dict, legacy: dict) -> dict[str, str]:
    # Migrate legacy ccbind links on the next write. Dedicated links take precedence.
    links = {}
    for pairs in (legacy.get("card_to_account"), data.get("links")):
        if isinstance(pairs, dict):
            links.update({k: v for k, v in pairs.items() if valid_fingerprint(k) and valid_fingerprint(v)})
    return links


def read_account_links(db: sqlite3.Connection | None, provider: str) -> dict[str, str]:
    return _native_links(_binding_settings(db, acclink_key(provider), "acclink/1"),
                         _binding_settings(db, ccbind_key(provider), "ccbind/1"))


def _card_tag_links(tags) -> dict[str, str]:
    if not isinstance(tags, Mapping):
        return {}
    return {k: v for k, v in tags.items() if valid_fingerprint(k) and isinstance(v, str) and TAG_RE.fullmatch(v)}


def _account_mismatches(data: dict) -> frozenset[str]:
    reasons = data.get("mismatch_reason") or {}
    return frozenset(k for k, reason in reasons.items() if reason == "native_account_mismatch")


def _tag_link_times(raw) -> dict[str, int]:
    if not isinstance(raw, Mapping):
        return {}
    return {card: ts for card, ts in raw.items() if valid_fingerprint(card) and type(ts) is int and 0 < ts < 1 << 63}


def write_account_links(tx, provider: str, links: Mapping[str, str] | None = None, *, observed_us: int,
                        mismatches: frozenset[str] | None = None,
                        tag_links: Mapping[str, str] | None = None,
                        tag_link_us: Mapping[str, int] | None = None) -> None:
    """Keep space for a contradiction on every native link, including in legacy full records."""
    data = _binding_settings(tx._db, acclink_key(provider), "acclink/1")
    if links is None:
        links = read_account_links(tx._db, provider)
    if mismatches is None:
        mismatches = _account_mismatches(data)
    previous_tags = _card_tag_links(data.get("tag_links"))
    tags = previous_tags.copy() if tag_links is None else _card_tag_links(tag_links)
    ordered = sorted(((k, v) for k, v in links.items() if valid_fingerprint(k) and valid_fingerprint(v)),
                     key=lambda pair: pair[0] in mismatches)
    clean = dict(ordered[-MAX_CARD_ACCOUNT_LINKS:])
    if not mismatches.issubset(clean):
        raise ToolError("binding_capacity_exceeded", "Cannot evict an unresolved account mismatch.")
    for evicted in (set(links) | set(data.get("links") or {})) - clean.keys():
        tags.pop(evicted, None)

    tags = dict(list(tags.items())[-MAX_CARD_ACCOUNT_LINKS:])
    previous_us = _tag_link_times(data.get("tag_link_us"))
    watermarks = previous_us.copy()
    for card, ts in _tag_link_times(tag_link_us).items():
        watermarks[card] = max(watermarks.get(card, 0), ts)
    # Revocation (including native upgrades and cross-card cleanup) is itself
    # evidence. Deleting a link must not make an earlier observation current.
    for card in previous_tags.keys() - tags.keys():
        watermarks[card] = max(watermarks.get(card, 0), observed_us)
    times = {card: watermarks[card] for card in tags if card in watermarks}
    changed = any(previous_tags.get(k) != tag or times.get(k) != previous_us.get(k) for k, tag in tags.items())
    settings = {
        "format": "acclink/1",
        "provider": provider,
        "links": clean,
        "tag_links": tags,
        "tag_link_us": times,
        "mismatch_reason": {fp: "native_account_mismatch" for fp in clean},
    }
    # Reserve a full-width timestamp too, even when importing a record with a short timestamp.
    rec = {"v": 1, "observed_us": (1 << 63) - 1, "settings": settings}
    if len(dump_json(rec).encode("utf-8")) > ACCLINK_MAX_BYTES:
        if changed:
            raise ToolError("binding_capacity_exceeded", "Card links exceed the provider storage limit.")
        # JSON sorts map keys. Recover recent claim order from the bounded registry history.
        claims = {}
        for item in read_registry(tx._db, provider).switches:
            if item.get("reason") == "claim_bucket":
                prefix = quarantine_card_prefix(provider, str(item.get("from_tag")))
                if prefix:
                    claims[prefix] = item.get("at_us", 0)
        for card in sorted(tags, key=lambda key: times.get(key, claims.get(key[:12], 0))):
            tags.pop(card)
            times.pop(card, None)
            if len(dump_json(rec).encode("utf-8")) <= ACCLINK_MAX_BYTES:
                break
    # Orphaned watermarks get only the space left after reserving every native
    # mismatch and retaining the active tag/time pairs. Prefer the newest ones.
    remaining = ACCLINK_MAX_BYTES - len(dump_json(rec).encode("utf-8"))
    orphans = watermarks.keys() - tags.keys()
    for card in sorted(orphans, key=lambda key: (watermarks[key], key), reverse=True):
        size = len(dump_json({card: watermarks[card]}).encode("utf-8")) - 2 + bool(times)
        if size > remaining:
            break
        times[card] = watermarks[card]
        remaining -= size
    settings["mismatch_reason"] = {fp: "native_account_mismatch" for fp in mismatches}
    rec["observed_us"] = observed_us
    dump_json(rec, limit=ACCLINK_MAX_BYTES)
    tx.put_meta("inventory", acclink_key(provider), rec)


@dataclass(frozen=True)
class BindingState:
    provider: str
    binding_generation: int = 0
    inventory_revision: int = 0
    last_cc_card_fp: str | None = None
    last_billing_model: str | None = None
    last_endpoint_fp: str | None = None
    last_account_fp: str | None = None
    last_subscription_tag: str | None = None
    last_api_channel_tag: str | None = None
    card_changed_us: int | None = None
    card_time_estimated: bool = False
    card_to_account: dict[str, str] = field(default_factory=dict)
    mismatch_reason: str | None = None
    pending_identity: bool = False
    mismatched_cards: frozenset[str] = frozenset()
    card_to_tag: dict[str, str] = field(default_factory=dict)
    card_tag_us: dict[str, int] = field(default_factory=dict)


def read_binding_state(db: sqlite3.Connection | None, provider: str) -> BindingState:
    data = _binding_settings(db, ccbind_key(provider), "ccbind/1")
    accounts = _binding_settings(db, acclink_key(provider), "acclink/1")
    links = _native_links(accounts, data)
    mismatches = _account_mismatches(accounts)
    tags = _card_tag_links(accounts.get("tag_links"))
    gen = data.get("binding_generation")
    inv_rev = data.get("inventory_revision")
    changed_us = data.get("card_changed_us")
    if data.get("mismatch_reason") == "native_account_mismatch" and data.get("last_cc_card_fp") in links:
        mismatches = mismatches.union((data["last_cc_card_fp"],))
    return BindingState(
        provider=provider,
        binding_generation=gen if type(gen) is int and gen >= 0 else 0,
        inventory_revision=inv_rev if type(inv_rev) is int and inv_rev >= 0 else 0,
        last_cc_card_fp=data.get("last_cc_card_fp") if isinstance(data.get("last_cc_card_fp"), str) else None,
        last_billing_model=data.get("last_billing_model") if isinstance(data.get("last_billing_model"), str) else None,
        last_endpoint_fp=data.get("last_endpoint_fp") if isinstance(data.get("last_endpoint_fp"), str) else None,
        last_account_fp=data.get("last_account_fp") if isinstance(data.get("last_account_fp"), str) else None,
        last_subscription_tag=(
            data.get("last_subscription_tag") if isinstance(data.get("last_subscription_tag"), str) else None
        ),
        last_api_channel_tag=(
            data.get("last_api_channel_tag") if isinstance(data.get("last_api_channel_tag"), str) else None
        ),
        card_changed_us=changed_us if type(changed_us) is int and changed_us > 0 else None,
        card_time_estimated=data.get("card_time_estimated") is True,
        card_to_account=links,
        card_to_tag=tags,
        card_tag_us=_tag_link_times(accounts.get("tag_link_us")),
        mismatched_cards=mismatches,
        pending_identity=data.get("pending_identity") is True,
        mismatch_reason=data.get("mismatch_reason") if isinstance(data.get("mismatch_reason"), str) else None,
    )


def write_binding_state(tx, state: BindingState, *, observed_us: int) -> None:
    # Migrate legacy links and any unresolved ccbind contradiction before replacing it.
    # Compare even when both maps are empty: the final anonymous link may have been revoked.
    data = _binding_settings(tx._db, acclink_key(state.provider), "acclink/1")
    if (state.mismatched_cards != _account_mismatches(data)
            or state.card_to_account != data.get("links", {}) or state.card_to_tag != data.get("tag_links", {})
            or state.card_tag_us != data.get("tag_link_us", {})):
        write_account_links(tx, state.provider, state.card_to_account, observed_us=observed_us,
                            mismatches=state.mismatched_cards, tag_links=state.card_to_tag,
                            tag_link_us=state.card_tag_us)
    rec = {
        "v": 1,
        "observed_us": observed_us,
        "settings": {
            "format": "ccbind/1",
            "provider": state.provider,
            "binding_generation": state.binding_generation,
            "inventory_revision": state.inventory_revision,
            "last_cc_card_fp": state.last_cc_card_fp,
            "last_billing_model": state.last_billing_model,
            "last_endpoint_fp": state.last_endpoint_fp,
            "last_account_fp": state.last_account_fp,
            "last_subscription_tag": state.last_subscription_tag,
            "last_api_channel_tag": state.last_api_channel_tag,
            "card_changed_us": state.card_changed_us,
            "card_time_estimated": state.card_time_estimated,
            "mismatch_reason": state.mismatch_reason,
            "pending_identity": state.pending_identity,
        },
    }
    dump_json(rec, limit=CCBIND_MAX_BYTES)
    tx.put_meta("inventory", ccbind_key(state.provider), rec)


def check_account_link_mismatch(
    db: sqlite3.Connection | None,
    provider: str,
    *,
    cc_card_fp: str | None,
    account_fp: str | None,
) -> str | None:
    """Pure read-only check whether a native account diverges from a card's confirmed `acclink`."""
    if db is None or not cc_card_fp:
        return None
    if not account_fp:
        state = read_binding_state(db, provider)
        return "native_account_mismatch" if cc_card_fp in state.mismatched_cards else None
    links = read_account_links(db, provider)
    existing = links.get(cc_card_fp)
    if existing is not None and existing != account_fp:
        return "native_account_mismatch"
    return None


def _can_backfill_card_time(prev, mtime_us):
    # The first sighting is an upper bound. A later DB write cannot date this card.
    return (mtime_us is not None and mtime_us > 0
            and (not prev.card_changed_us or (prev.card_time_estimated and mtime_us < prev.card_changed_us)))


def _card_time(prev, card_changed, observed_us, mtime_us):
    """Use a verified DB/WAL timestamp once per card. Only provisional times can be replaced."""
    if not card_changed and not _can_backfill_card_time(prev, mtime_us):
        return prev.card_changed_us, prev.card_time_estimated
    if mtime_us and mtime_us > 0:
        return min(observed_us, mtime_us), False
    return observed_us, True


def bump_binding_generation(
    tx,
    provider: str,
    *,
    observed_us: int,
    cc_card_fp: object = _UNSET,
    billing_model: object = _UNSET,
    endpoint_fp: object = _UNSET,
    account_fp: object = _UNSET,
    subscription_tag: object = _UNSET,
    api_channel_tag: object = _UNSET,
    cc_db_mtime_us: int | None = None,
    force: bool = False,
) -> BindingState:
    """Durably advance `binding_generation` in `probe/ccbind-*` on any card/mode/endpoint/account/channel drift."""
    prev = read_binding_state(tx._db, provider)
    next_card = prev.last_cc_card_fp if cc_card_fp is _UNSET else cc_card_fp
    next_mode = prev.last_billing_model if billing_model is _UNSET else billing_model
    next_ep = prev.last_endpoint_fp if endpoint_fp is _UNSET else endpoint_fp
    next_acct = prev.last_account_fp if account_fp is _UNSET else account_fp
    next_sub = prev.last_subscription_tag if subscription_tag is _UNSET else subscription_tag
    next_ch = prev.last_api_channel_tag if api_channel_tag is _UNSET else api_channel_tag

    card_changed = next_card != prev.last_cc_card_fp
    pending = bool(next_card and next_mode == "subscription"
                   and next_card not in prev.card_to_account and next_card not in prev.card_to_tag)
    if card_changed:
        if account_fp is _UNSET:
            next_acct = prev.card_to_account.get(next_card)
        if subscription_tag is _UNSET:
            next_sub = None
    changed = (
        force
        or card_changed
        or next_mode != prev.last_billing_model
        or next_ep != prev.last_endpoint_fp
        or next_acct != prev.last_account_fp
        or next_sub != prev.last_subscription_tag
        or next_ch != prev.last_api_channel_tag
    )
    next_gen = prev.binding_generation + (1 if (changed or prev.binding_generation == 0) else 0)
    next_mismatch = "native_account_mismatch" if next_card in prev.mismatched_cards else None
    next_changed_us, estimated = _card_time(prev, card_changed, observed_us, cc_db_mtime_us)
    updated = BindingState(
        provider=provider,
        binding_generation=next_gen,
        inventory_revision=prev.inventory_revision,
        last_cc_card_fp=next_card,
        last_billing_model=next_mode,
        last_endpoint_fp=next_ep,
        last_account_fp=next_acct,
        last_subscription_tag=next_sub,
        last_api_channel_tag=next_ch,
        card_changed_us=next_changed_us,
        card_time_estimated=estimated,
        card_to_account=prev.card_to_account,
        card_to_tag=prev.card_to_tag,
        card_tag_us=prev.card_tag_us,
        mismatched_cards=prev.mismatched_cards,
        mismatch_reason=next_mismatch,
        pending_identity=pending,
    )
    if updated != prev:
        write_binding_state(tx, updated, observed_us=observed_us)
    return updated


def record_account_link(
    tx,
    provider: str,
    *,
    cc_card_fp: str | None,
    account_fp: str | None,
    billing_model: str,
    observed_us: int,
    cc_db_mtime_us: int | None = None,
    subscription_tag: object = _UNSET,
    revoke_card_tag: bool = False,
) -> tuple[BindingState, str | None]:
    """Record salted `(cc_card_fp -> account_fp)` link in `probe/acclink-*` and detect out-of-band mismatch.

    If CC Switch is still on Card B (previously confirmed for account_B), yet a native quota probe
    suddenly reports account_A (e.g. out-of-band `codex login`), `native_account_mismatch` is recorded
    without overwriting Card B's link, and preserved until positive matching evidence resolves it.
    """
    prev = read_binding_state(tx._db, provider)
    links = dict(prev.card_to_account)
    tags = dict(prev.card_to_tag)
    times = dict(prev.card_tag_us)
    if revoke_card_tag and cc_card_fp:
        tags.pop(cc_card_fp, None)
        times[cc_card_fp] = max(times.get(cc_card_fp, 0), observed_us)
    card_changed = cc_card_fp != prev.last_cc_card_fp
    mode_changed = billing_model != prev.last_billing_model
    mismatches = set(prev.mismatched_cards)
    if cc_card_fp and account_fp:
        if cc_card_fp not in links:
            if len(mismatches) >= MAX_CARD_ACCOUNT_LINKS:
                raise ToolError("binding_capacity_exceeded", "Cannot evict an unresolved account mismatch.")
            links[cc_card_fp] = account_fp
        if links[cc_card_fp] != account_fp:
            mismatches.add(cc_card_fp)
        else:
            mismatches.discard(cc_card_fp)
            tags.pop(cc_card_fp, None)
            if tags:
                reg = read_registry(tx._db, provider)
                native_tag = reg.fingerprints.get(account_fp)
                if not native_tag and isinstance(subscription_tag, str) and not is_untagged(subscription_tag):
                    native_tag = subscription_tag
                if native_tag:
                    resolved = reg.resolve_alias(native_tag)
                    tags = {card: tag for card, tag in tags.items() if reg.resolve_alias(tag) != resolved}
    mismatch = "native_account_mismatch" if cc_card_fp in mismatches else None
    if cc_card_fp and not mismatch and (revoke_card_tag or account_fp):
        registry = read_registry(tx._db, provider)
        current = subscription_tag if revoke_card_tag and not account_fp else None
        marked = mark_card_history(registry, cc_card_fp, observed_us, current_tag=current)
        if marked is not registry:
            write_registry(tx, provider, marked, observed_us=observed_us)
    confirmed = links.get(cc_card_fp) if cc_card_fp else account_fp
    if not confirmed and not card_changed and not cc_card_fp:
        confirmed = prev.last_account_fp
    acct_changed = confirmed != prev.last_account_fp

    next_sub = prev.last_subscription_tag if subscription_tag is _UNSET else subscription_tag
    if card_changed and subscription_tag is _UNSET:
        next_sub = None
    sub_changed = next_sub != prev.last_subscription_tag
    mismatch_changed = mismatch != prev.mismatch_reason
    next_gen = prev.binding_generation + (
        1 if (card_changed or mode_changed or acct_changed or sub_changed or mismatch_changed
              or tags != prev.card_to_tag or times != prev.card_tag_us or prev.binding_generation == 0)
        else 0
    )
    next_changed_us, estimated = _card_time(prev, card_changed, observed_us, cc_db_mtime_us)
    updated = BindingState(
        provider=provider,
        binding_generation=next_gen,
        inventory_revision=prev.inventory_revision,
        last_cc_card_fp=cc_card_fp,
        last_billing_model=billing_model,
        last_endpoint_fp=prev.last_endpoint_fp,
        last_account_fp=confirmed,
        last_subscription_tag=next_sub,
        last_api_channel_tag=prev.last_api_channel_tag,
        card_changed_us=next_changed_us,
        card_time_estimated=estimated,
        card_to_account=links,
        mismatch_reason=mismatch,
        mismatched_cards=frozenset(mismatches),
        card_to_tag=tags,
        card_tag_us=times,
        pending_identity=bool(cc_card_fp and not confirmed and cc_card_fp not in tags),
    )
    if updated != prev:
        write_binding_state(tx, updated, observed_us=observed_us)
        # The bounded writer can evict old cards or trim tag-only links.
        if (links != prev.card_to_account or mismatches != prev.mismatched_cards
                or tags != prev.card_to_tag or times != prev.card_tag_us):
            updated = read_binding_state(tx._db, provider)
    return updated, mismatch


# ---------------------------------------------------------------------------
# Quota probe fencing snapshot (`CCProbeFence`)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class CCProbeFence:
    """Explicit pre-probe CC Switch & binding snapshot compared symmetrically before publication."""
    status: str
    consent_at: str | None
    card_fp: str | None
    mode_hint: str | None
    binding_generation: int
    consent_scope: str | None = None
    db_mtime_us: int | None = field(default=None, compare=False)


def capture_cc_probe_fence(
    db: sqlite3.Connection | None,
    provider: str,
    *,
    state_root_id: str | None = None,
    cc_snapshot: CCSwitchSnapshot | None = None,
) -> CCProbeFence:
    snap = (
        cc_snapshot
        if cc_snapshot is not None
        else probe_live_cc_switch(db, state_root_id=state_root_id)
    )
    bstate = read_binding_state(db, provider)
    if provider in snap.ambiguous_providers or binding_pending(db, provider):
        status = "conflict"
        card = None
    else:
        status = snap.status
        card = snap.active_cards.get(provider) if snap.status == "ok" else None
    card_fp = card.card_fp if card is not None else None
    if card and _classification_conflict(card.category, card.provider_type):
        status = "conflict"
    return CCProbeFence(
        db_mtime_us=snap.db_mtime_us,
        status=status,
        consent_at=snap.consent_at,
        card_fp=card_fp,
        mode_hint=card.mode_hint if card is not None else None,
        binding_generation=bstate.binding_generation,
        consent_scope=snap.consent_scope,
    )


# ---------------------------------------------------------------------------
# Native execution auth & endpoint evidence observation (zero secrets)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class NativeBindingEvidence:
    provider: str
    mode: Literal["subscription", "payg", "unknown"]
    auth_method: str | None = None
    auth_observed_us: int | None = None
    auth_is_fresh_vs_cc: bool = False
    endpoint_obs: ChannelObservation | None = None
    endpoint_implies_payg: bool = False


def _parse_iso_us(raw: object) -> int | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return utc_microseconds(instant(raw))
    except (ValueError, OSError, OverflowError):
        return None


def observe_native_binding(
    db: sqlite3.Connection | None,
    provider: str,
    *,
    state_root_id: str | None = None,
    env: Mapping[str, str] | None = None,
    cc_change_us: int | None = None,
    entry_id: str | None = None,
) -> NativeBindingEvidence:
    """Inspect non-secret native execution auth metadata & endpoint host without spawning subprocesses."""
    salt = state_root_id or state_root_salt(db)
    ep_obs = probe_native_endpoint_observation(
        provider, state_root_id=salt, env=dict(env) if env is not None else None,
    )

    if provider in ("dsh", "grok"):
        return NativeBindingEvidence(
            provider=provider,
            mode="payg",
            endpoint_obs=ep_obs,
            endpoint_implies_payg=True,
        )

    # Read most recent cached `program/*` auth metadata using `settings.auth.observed_at`
    # (never top-level `observed_us`, which tracks version probes and could make stale auth look fresh!).
    auth_method: str | None = None
    auth_observed_us: int | None = None
    if db is not None:
        if entry_id:
            rows = db.execute(
                """
                SELECT json_extract(value, '$.settings.auth.method'),
                       json_extract(value, '$.settings.auth.status'),
                       json_extract(value, '$.settings.auth.observed_at')
                FROM state_meta
                WHERE ns='inventory' AND k GLOB 'program/*'
                  AND json_extract(value, '$.provider')=?
                  AND json_extract(value, '$.entry_id')=?
                """,
                (provider, entry_id),
            ).fetchall()
        else:
            rows = []
        if not rows:
            rows = db.execute(
                """
                SELECT json_extract(value, '$.settings.auth.method'),
                       json_extract(value, '$.settings.auth.status'),
                       json_extract(value, '$.settings.auth.observed_at')
                FROM state_meta
                WHERE ns='inventory' AND k GLOB 'program/*'
                  AND json_extract(value, '$.provider')=?
                """,
                (provider,),
            ).fetchall()
        best_us = -1
        for method_raw, status_raw, auth_at_raw in rows:
            if not (isinstance(method_raw, str) and status_raw in ("logged_in", "configured")):
                continue
            parsed_us = _parse_iso_us(auth_at_raw)
            if parsed_us is not None and parsed_us > best_us:
                best_us = parsed_us
                auth_method = method_raw
                auth_observed_us = parsed_us

    auth_fresh = (
        auth_method is not None
        and auth_observed_us is not None
        and (cc_change_us is None or auth_observed_us >= cc_change_us)
    )
    endpoint_implies_payg = ep_obs is not None

    mode: Literal["subscription", "payg", "unknown"] = "unknown"
    if endpoint_implies_payg:
        mode = "payg"
    elif provider == "codex" and auth_method is not None:
        if auth_method == "api_key":
            mode = "payg"
        elif auth_method == "chatgpt":
            mode = "subscription"
    elif provider == "kimi" and auth_method == "managed_oauth":
        mode = "subscription"

    return NativeBindingEvidence(
        provider=provider,
        mode=mode,
        auth_method=auth_method,
        auth_observed_us=auth_observed_us,
        auth_is_fresh_vs_cc=auth_fresh,
        endpoint_obs=ep_obs,
        endpoint_implies_payg=endpoint_implies_payg,
    )


def detect_native_contradiction(
    provider: str,
    active_card: LiveCCSwitchCard | None,
    native: NativeBindingEvidence,
    bstate: BindingState,
    *,
    card_time_estimated: bool = False,
) -> str | None:
    """Detect out-of-band contradictions between CC Switch active card and native execution/account identity."""
    if provider not in NATIVE_SOURCES or active_card is None:
        return None
    # A provisional bind time cannot prove contradictory authentication is stale.
    check_auth = native.auth_is_fresh_vs_cc or card_time_estimated
    if active_card.mode_hint == "subscription":
        if native.endpoint_implies_payg or (check_auth and native.mode == "payg"):
            return "native_mode_mismatch"
        if active_card.card_fp in bstate.mismatched_cards:
            return "native_account_mismatch"
    elif active_card.mode_hint == "payg":
        if check_auth and native.mode == "subscription" and not native.endpoint_implies_payg:
            return "native_mode_mismatch"
    return None


# ---------------------------------------------------------------------------
# Unified ProviderBinding resolver
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ProviderBinding:
    provider: str
    route_id: str | None
    billing_model: Literal["subscription", "payg", "unknown"]
    billing_source: Literal["cc_switch", "native_probe", "policy", "conflict", "default"]
    cc_status: str
    cc_card: LiveCCSwitchCard | None
    native: NativeBindingEvidence
    subscription_tag: str | None
    api_channel_tag: str | None
    channel_decision: ChannelDecision | None
    binding_generation: int
    conflict_reason: str | None
    invalidation_reason: str | None
    multiplier_confirmed: bool
    cash_budget_configured: bool
    budget_reminder: bool
    account_fp: str | None = None
    needs_identity_reconciliation: bool = False
    cc_db_mtime_us: int | None = None
    default_tag_declared: bool = False

    @property
    def admission_conflict(self) -> str | None:
        if self.conflict_reason:
            return self.conflict_reason
        if self.needs_identity_reconciliation:
            return "subscription_identity_reconciliation_required"
        return "binding_conflict" if self.billing_model == "unknown" else None

    @property
    def admission_blocker(self) -> str | None:
        if self.admission_conflict:
            return self.admission_conflict
        if self.billing_model == "payg" and not self.multiplier_confirmed:
            return "channel_multiplier_required"
        return None

    def to_cc_observation(self, consent_at: str | None = None) -> ChannelObservation | None:
        if self.cc_status == "conflict":
            return ChannelObservation(
                source="cc_switch",
                fingerprint="0" * 64,
                short_id="conflict",
                consent_at=consent_at,
                status="conflict",
                reason="cc_switch_ambiguous_current_cards",
            )
        if self.cc_card is None:
            return None
        return ChannelObservation(
            source="cc_switch",
            fingerprint=self.cc_card.card_fp,
            short_id=self.cc_card.card_short_id,
            category=self.cc_card.category,
            cc_db_mtime_us=self.cc_db_mtime_us,
            consent_at=consent_at,
        )


def _reverse_tag_account_fp(reg, tag: str | None) -> str | None:
    if reg is None or not tag:
        return None
    resolved_tag = reg.resolve_alias(tag) or tag
    matches = [
        fp for fp, mapped in reg.fingerprints.items()
        if (reg.resolve_alias(mapped) or mapped) == resolved_tag
    ]
    return matches[0] if len(matches) == 1 else None


def resolve_native_account_dispatch_tag(reg, policy, provider: str, account_fp: str,
                                        route_id: str | None) -> str | None:
    """Apply the named subscription's scope before considering any native quarantine."""
    if reg.provider != provider or not valid_fingerprint(account_fp):
        return None
    bound_tag = reg.resolve_alias(reg.fingerprints.get(account_fp))

    if bound_tag and not is_untagged(bound_tag):
        if not subscription_tag_allowed(policy, reg, bound_tag, route_id):
            return None
        sub = policy.subscriptions.get(bound_tag) if policy is not None else None
        conflict_plan, conflict_tag = reg.account_conflict(account_fp, sub, route_id)
        # A known conflict with no remaining ledger must block dispatch.
        return conflict_tag if conflict_plan else bound_tag

    buckets = reg.active_account_buckets(account_fp, route_id)
    effective = reg.resolve_alias(reg.effective_tag(route_id))
    return effective if effective in buckets else next(iter(buckets), None)


def confirmed_card_tag(state: BindingState, card_fp: str, reg, policy, route_id: str | None = None) -> str | None:
    """Share the same tag-only identity checks between quota publication and dispatch."""
    linked_tag = state.card_to_tag.get(card_fp)
    if not linked_tag or card_fp in state.mismatched_cards or reg is None:
        return None
    tag = reg.resolve_alias(linked_tag) or linked_tag
    if is_untagged(tag) or not TAG_RE.fullmatch(tag):
        return None
    if not card_tag_allowed(policy, state.provider, tag, route_id):
        return None
    sub = policy.subscriptions.get(tag) if policy is not None else None
    confirmed_us = state.card_tag_us.get(card_fp)
    if any(bucket.get("card_fp") == card_fp and not bucket.get("history_only")
           and (confirmed_us is None or int(bucket.get("last_us") or 0) > confirmed_us)
           and (bucket.get("route_id") in (None, route_id)
                or (sub is not None and not plan_compatible(sub.plan, bucket.get("observed_plan"))))
           for bucket in reg.untagged_buckets.values()):
        return None
    # Native evidence outlives the bounded card cache. Never fall back to anonymous ownership.
    if reg.fingerprint_for_tag(tag) is not None or any(
        reg.resolve_alias(mapped) == tag for mapped in reg.fingerprints.values()
    ):
        return None
    return tag


def resolve_provider_binding(
    db: sqlite3.Connection | None,
    policy,
    provider: str,
    *,
    route_id: str | None = None,
    cc_snapshot: CCSwitchSnapshot | None = None,
    env: Mapping[str, str] | None = None,
    pricing=None,
    quota_report: Mapping | None = None,
    entry_id: str | None = None,
) -> ProviderBinding:
    """Resolve the authoritative live billing mode, channel/subscription identity, and gate readiness."""
    snap = cc_snapshot if cc_snapshot is not None else probe_live_cc_switch(db)
    active_card = snap.active_cards.get(provider) if snap.status == "ok" else None
    if provider in snap.ambiguous_providers:
        cc_status = "conflict"
    elif snap.status != "ok":
        cc_status = snap.status
    elif active_card is not None:
        cc_status = "active_card"
    else:
        cc_status = "no_active_card"

    bstate = read_binding_state(db, provider)
    # Scope auth staleness against this provider's own card change when the card hasn't changed,
    # so unrelated CC Switch DB writes for another provider cannot suppress genuine contradictions.
    cc_change_us = None
    estimated = False
    if snap.status == "ok" and active_card is not None:
        cc_change_us, estimated = _card_time(
            bstate, active_card.card_fp != bstate.last_cc_card_fp,
            utc_microseconds(datetime.now(UTC)), snap.db_mtime_us,
        )

    native = observe_native_binding(
        db,
        provider,
        state_root_id=state_root_salt(db) if db is not None else None,
        env=env,
        cc_change_us=cc_change_us,
        entry_id=entry_id,
    )
    reg = read_registry(db, provider).with_policy(policy)
    active_tag = reg.resolve_alias(reg.effective_tag(route_id))

    invalidation_reason: str | None = None
    if isinstance(quota_report, Mapping) and quota_report.get("reason") in (
        "cc_switch_card_changed",
        "cc_switch_payg_mode",
        "cc_switch_binding_missing",
        "cc_switch_conflict",
        "subscription_tag_changed",
        "binding_generation_changed",
        "binding_transition_pending",
    ):
        invalidation_reason = str(quota_report.get("reason"))

    is_mixed_provider = (
        provider in NATIVE_SOURCES
        and (
            (policy is not None and (provider in policy.api_channels or any(
                sub.provider == provider and sub.billing_model in ("payg", "pay_as_you_go")
                for sub in policy.subscriptions.values()
            )))
            or bstate.last_billing_model == "payg"
            or bstate.last_cc_card_fp is not None
        )
    )

    conflict_reason: str | None = None
    billing_model: Literal["subscription", "payg", "unknown"]
    billing_source: Literal["cc_switch", "native_probe", "policy", "conflict", "default"]

    # 1) Determine authoritative billing_model & fail closed on contradictions/unreadable mixed-mode state.
    if binding_pending(db, provider):
        billing_model = "unknown"
        billing_source = "conflict"
        conflict_reason = "binding_transition_pending"
    elif cc_status == "conflict":
        billing_model = "unknown"
        billing_source = "conflict"
        conflict_reason = "cc_switch_conflict"
    elif active_card and _classification_conflict(active_card.category, active_card.provider_type):
        billing_model = "unknown"
        billing_source = "conflict"
        conflict_reason = "cc_switch_card_classification_conflict"
    elif provider not in NATIVE_SOURCES:
        billing_model = "payg"
        billing_source = "cc_switch" if active_card is not None else "policy"
    elif active_card is not None and active_card.mode_hint == "unknown":
        # Unclassified active CC Switch card MUST fail closed rather than silently guessing subscription.
        billing_model = "unknown"
        billing_source = "conflict"
        conflict_reason = "cc_switch_unclassified_card"
    elif active_card is not None and active_card.mode_hint in ("subscription", "payg"):
        contradiction = detect_native_contradiction(provider, active_card, native, bstate,
                                                   card_time_estimated=estimated)
        if contradiction is not None:
            billing_model = "unknown"
            billing_source = "conflict"
            conflict_reason = contradiction
        else:
            billing_model = active_card.mode_hint
            billing_source = "cc_switch"
    elif cc_status in ("busy_or_locked", "unreadable", "error", "unknown") and is_mixed_provider:
        # Unreadable / locked CC Switch inventory on a mixed-mode provider MUST fail closed
        # rather than silently falling back to subscription and bypassing the PAYG multiplier gate.
        billing_model = "unknown"
        billing_source = "conflict"
        conflict_reason = snap.reason or f"cc_switch_{cc_status}"
    elif native.endpoint_implies_payg or (native.mode in ("subscription", "payg") and native.auth_is_fresh_vs_cc):
        billing_model = native.mode
        billing_source = "native_probe"
    elif policy is not None:
        pol_bm = policy.billing_model_for(provider, route_id=route_id, tag=active_tag)
        billing_model = pol_bm if pol_bm in ("subscription", "payg") else "unknown"
        billing_source = "policy"
    else:
        billing_model = "subscription"
        billing_source = "default"

    # 2) Resolve subscription identity (account_fp + tag) without inheriting an old card's identity.
    resolved_sub_tag: str | None = None
    resolved_account_fp: str | None = None
    needs_identity_reconciliation = False
    if billing_model == "subscription":
        if active_card is not None:
            account = bstate.card_to_account.get(active_card.card_fp)
        else:
            if not active_tag and db is not None:
                active_tag = resolve_dispatch_tag(db, policy, provider, route_id=route_id).get("subscription_tag")
            account = (reg.untagged_buckets.get(active_tag, {}).get("fingerprint") if is_untagged(active_tag)
                       else _reverse_tag_account_fp(reg, active_tag))

        if account:
            resolved_account_fp = account
            resolved_sub_tag = resolve_native_account_dispatch_tag(reg, policy, provider, account, route_id)
            needs_identity_reconciliation = resolved_sub_tag is None
        elif active_card is not None:
            resolved_sub_tag = confirmed_card_tag(bstate, active_card.card_fp, reg, policy, route_id=route_id)
            resolved_account_fp = _reverse_tag_account_fp(reg, resolved_sub_tag)
            needs_identity_reconciliation = resolved_sub_tag is None
        elif is_untagged(active_tag) and active_tag != f"untagged:{provider}:unassigned":
            needs_identity_reconciliation = True
        elif active_tag and not subscription_tag_allowed(policy, reg, active_tag, route_id):
            needs_identity_reconciliation = True
        else:
            resolved_sub_tag = active_tag

    # 3) For PAYG mode, resolve channel terms & strictly enforce third-party multiplier confirmation.
    ch_decision: ChannelDecision | None = None
    multiplier_confirmed = True
    if billing_model == "payg":
        obs_list: list[ChannelObservation] = []
        active_cc_obs: ChannelObservation | None = None
        if active_card is not None:
            active_cc_obs = ChannelObservation(
                source="cc_switch",
                fingerprint=active_card.card_fp,
                short_id=active_card.card_short_id,
                category=active_card.category,
                cc_db_mtime_us=snap.db_mtime_us,
                consent_at=snap.consent_at,
            )
            obs_list.append(active_cc_obs)
        if native.endpoint_obs is not None:
            obs_list.append(native.endpoint_obs)
        ch_decision = resolve_dispatch_channel(
            db, policy, provider, route_id=route_id, observations=obs_list, pricing=pricing,
        )
        third_party_obs = (
            is_third_party_observation(provider, active_cc_obs)
            or is_third_party_observation(provider, native.endpoint_obs)
        )
        if ch_decision.status == "conflict":
            conflict_reason = conflict_reason or ch_decision.conflict_reason or "channel_conflict"
            multiplier_confirmed = False
        elif ch_decision.status in ("matched", "manual", "default"):
            if third_party_obs:
                # Third-party cards/endpoints MUST have an explicit confirmed multiplier — official
                # pricing exemptions (`official_usd` / `official_cny_table`) cannot bypass the gate!
                if (
                    ch_decision.kind != "official"
                    and ch_decision.pricing_mode == "cny_per_official_usd"
                    and ch_decision.multiplier is not None
                ):
                    multiplier_confirmed = True
                else:
                    multiplier_confirmed = False
                    conflict_reason = conflict_reason or "incompatible_channel_pricing_mode"
            elif ch_decision.pricing_mode == "cny_per_official_usd":
                multiplier_confirmed = ch_decision.multiplier is not None
            else:
                multiplier_confirmed = ch_decision.pricing_mode in ("official_cny_table", "official_usd")
        else:
            if (
                active_card is not None
                or native.endpoint_obs is not None
                or (policy is not None and provider in policy.api_channels)
            ):
                multiplier_confirmed = False
            else:
                multiplier_confirmed = True

    budget = policy.budget.get(provider) if policy is not None else None
    cash_budget_configured = bool(budget and budget.has_cash_limit())
    budget_reminder = (billing_model == "payg" and multiplier_confirmed and not cash_budget_configured)

    return ProviderBinding(
        provider=provider,
        route_id=route_id,
        billing_model=billing_model,
        billing_source=billing_source,
        cc_status=cc_status,
        cc_card=active_card,
        cc_db_mtime_us=snap.db_mtime_us,
        native=native,
        subscription_tag=resolved_sub_tag,
        api_channel_tag=(ch_decision.tag if ch_decision is not None else None) if billing_model == "payg" else None,
        channel_decision=ch_decision,
        binding_generation=bstate.binding_generation,
        conflict_reason=conflict_reason,
        invalidation_reason=invalidation_reason,
        multiplier_confirmed=multiplier_confirmed,
        cash_budget_configured=cash_budget_configured,
        budget_reminder=budget_reminder,
        account_fp=resolved_account_fp,
        needs_identity_reconciliation=needs_identity_reconciliation,
        default_tag_declared=reg.default_tag_declared,
    )


def sync_binding_state(
    tx,
    provider: str,
    binding: ProviderBinding,
    *,
    observed_us: int,
    subscription_tag: str | None = None,
    account_fp: str | None = None,
    api_channel_tag: str | None = None,
) -> BindingState:
    """Persist live binding transition into `probe/ccbind-*`, durably advancing `binding_generation`."""
    if binding.default_tag_declared:
        remember_declared_default(tx, provider, observed_us)
    card_fp = binding.cc_card.card_fp if binding.cc_card is not None else None
    ep_fp = binding.native.endpoint_obs.fingerprint if binding.native.endpoint_obs is not None else None
    eff_sub = subscription_tag if subscription_tag is not None else binding.subscription_tag
    eff_acct = account_fp if account_fp is not None else binding.account_fp
    eff_ch = api_channel_tag if api_channel_tag is not None else binding.api_channel_tag
    return bump_binding_generation(
        tx,
        provider,
        observed_us=observed_us,
        cc_card_fp=card_fp,
        cc_db_mtime_us=binding.cc_db_mtime_us,
        billing_model=binding.billing_model,
        endpoint_fp=ep_fp,
        account_fp=eff_acct,
        subscription_tag=eff_sub if binding.billing_model == "subscription" else None,
        api_channel_tag=eff_ch if binding.billing_model == "payg" else None,
    )


def verify_binding_identity(
    stamped_billing: Mapping | None,
    live_binding: ProviderBinding,
    *,
    stamped_ch: Mapping | None = None,
    check_generation: bool = True,
) -> tuple[str, str] | None:
    """Shared symmetric identity drift verifier for admission, warm follow-ups, and prompt send."""
    if live_binding.admission_conflict:
        return ("binding_conflict", live_binding.admission_conflict)
    if live_binding.billing_model == "payg" and not live_binding.multiplier_confirmed:
        return ("channel_multiplier_required", "channel_multiplier_required")
    if isinstance(stamped_billing, Mapping):
        stamped_mode = stamped_billing.get("mode")
        if stamped_mode and live_binding.billing_model != stamped_mode:
            return ("channel_binding_mismatch", "billing_mode_changed")
        if check_generation:
            stamped_gen = stamped_billing.get("binding_generation")
            if type(stamped_gen) is int and live_binding.binding_generation != stamped_gen:
                return ("channel_binding_mismatch", "binding_generation_changed")
        # Symmetric card_fp comparison catches both card switches AND card appearance/disappearance!
        stamped_card_fp = stamped_billing.get("cc_card_fp")
        live_card_fp = live_binding.cc_card.card_fp if live_binding.cc_card is not None else None
        if stamped_card_fp != live_card_fp:
            return ("channel_binding_mismatch", "cc_card_changed")
        # Symmetric endpoint_fp comparison catches custom endpoint injection/removal!
        stamped_ep_fp = stamped_billing.get("endpoint_fp")
        live_ep_fp = live_binding.native.endpoint_obs.fingerprint if live_binding.native.endpoint_obs is not None else None
        if stamped_ep_fp != live_ep_fp:
            return ("channel_binding_mismatch", "endpoint_changed")
        if stamped_mode == "subscription":
            stamped_sub = stamped_billing.get("subscription_tag")
            if live_binding.subscription_tag != stamped_sub:
                return ("channel_binding_mismatch", "subscription_tag_changed")
            stamped_acct = stamped_billing.get("account_fp")
            if live_binding.account_fp != stamped_acct:
                return ("channel_binding_mismatch", "account_fingerprint_changed")
        if stamped_mode == "payg" and stamped_billing.get("api_channel_tag") != live_binding.api_channel_tag:
            return ("channel_binding_mismatch", "channel_changed")
    if isinstance(stamped_ch, Mapping) and stamped_ch.get("tag"):
        if live_binding.billing_model != "payg":
            return ("channel_binding_mismatch", "billing_mode_changed")
        live_ch = live_binding.channel_decision
        stamped_tag = stamped_ch.get("tag")
        stamped_fp = stamped_ch.get("binding_fingerprint")
        stamped_status = stamped_ch.get("status") or stamped_ch.get("binding_state")
        stamped_consent = stamped_ch.get("consent_at")
        if live_ch is None or live_ch.status == "conflict":
            return ("channel_binding_mismatch", "channel_conflict")
        if stamped_status in ("matched", "manual", "default", "quarantined") and (
            live_ch.tag != stamped_tag
            or (stamped_fp != live_ch.binding_fingerprint)
            or (stamped_consent is not None and live_ch.consent_at != stamped_consent)
        ):
            return ("channel_binding_mismatch", "channel_changed")
    return None


# ---------------------------------------------------------------------------
# Shared operation-level billing classifier (immutable accounting isolation)
# ---------------------------------------------------------------------------

def resolve_operation_billing(
    provider: str,
    selection: Mapping | None = None,
    evidence_info: Mapping | None = None,
    policy=None,
    *,
    has_frozen_channel: bool = False,
) -> Literal["subscription", "payg", "unknown"]:
    """Single authoritative, policy-immutable billing classifier for historical & in-flight operations.

    Relies STRICTLY on immutable admission-time stamps and frozen settlement evidence so future
    edits to `policy.toml` (adding/removing subscriptions or API channels) NEVER retroactively
    reclassify prior operations across subscription and PAYG cash ledgers!
    """
    del policy  # Intentionally unused: mutable policy MUST NEVER reclassify historical operations.
    explicit_mode: str | None = None
    has_api_channel = False
    sel_is_map = type(selection) is dict or isinstance(selection, Mapping)
    if sel_is_map:
        billing = selection.get("billing")
        if type(billing) is dict or isinstance(billing, Mapping):
            raw_mode = billing.get("mode")
            has_api_channel = bool(billing.get("api_channel_tag"))
            if raw_mode in ("subscription", "payg"):
                explicit_mode = raw_mode
            elif raw_mode is not None:
                return "unknown"
        api_ch = selection.get("api_channel")
        if (type(api_ch) is dict or isinstance(api_ch, Mapping)) and api_ch.get("tag"):
            has_api_channel = True
    if type(evidence_info) is dict or isinstance(evidence_info, Mapping):
        frozen = evidence_info.get("pricing")
        if (type(frozen) is dict or isinstance(frozen, Mapping)) and frozen.get("api_channel_tag"):
            has_frozen_channel = True

    # Quarantine genuinely contradictory stamps instead of silently crediting either side.
    if explicit_mode == "subscription" and (has_api_channel or has_frozen_channel):
        return "unknown"
    if explicit_mode in ("subscription", "payg"):
        return explicit_mode  # type: ignore[return-value]
    if has_api_channel or has_frozen_channel:
        return "payg"
    if sel_is_map and isinstance(selection.get("subscription_tag"), str) and selection.get("subscription_tag"):
        if provider in NATIVE_SOURCES:
            return "subscription"
    # Pre-Wave-5 unstamped legacy boundary: native subscription providers operated exclusively
    # as subscriptions, while pure PAYG providers (`dsh`, `grok`) operated exclusively as PAYG.
    return "subscription" if provider in NATIVE_SOURCES else "payg"


def build_operation_billing_stamp(
    binding: ProviderBinding,
    *,
    subscription_tag: str | None = None,
    account_fp: str | None = None,
    api_channel_tag: str | None = None,
    binding_generation: int | None = None,
) -> dict:
    """Create the compact non-secret admission receipt stored at `operation.selection['billing']`.

    NEVER includes raw CC Switch card names or credentials.
    """
    stamp: dict = {
        "v": 1,
        "mode": binding.billing_model,
        "source": binding.billing_source,
        "binding_generation": binding_generation if binding_generation is not None else binding.binding_generation,
    }
    if binding.cc_card is not None:
        stamp["cc_card_fp"] = binding.cc_card.card_fp
    if binding.native.endpoint_obs is not None:
        stamp["endpoint_fp"] = binding.native.endpoint_obs.fingerprint
    if binding.billing_model == "subscription":
        eff_sub = subscription_tag or binding.subscription_tag
        eff_acct = account_fp or binding.account_fp
        if eff_sub:
            stamp["subscription_tag"] = eff_sub
        if eff_acct:
            stamp["account_fp"] = eff_acct
    if binding.billing_model == "payg" and (api_channel_tag or binding.api_channel_tag):
        stamp["api_channel_tag"] = api_channel_tag or binding.api_channel_tag
    return stamp


# ---------------------------------------------------------------------------
# Quota cache binding invalidation & local/public projection
# ---------------------------------------------------------------------------

def resolve_active_card_subscription_tag(
    state: BindingState,
    card_fp: str,
    reg,
    policy,
    *,
    route_id: str | None = None,
) -> tuple[bool, str | None]:
    """Return `(linked, canonical_tag)` for a CC Switch subscription card.

    - `(True, tag)` when the card is confirmed to a native account or tag allowed on `route_id`.
    - `(True, None)` when the card is linked to an account/tag that is blocked on `route_id`.
    - `(False, None)` when the card has no confirmed account or tag link yet.
    """
    account = state.card_to_account.get(card_fp)
    if account:
        live_tag = resolve_native_account_dispatch_tag(reg, policy, state.provider, account, route_id)
        return True, (reg.resolve_alias(live_tag) or live_tag if live_tag else None)
    if card_fp in state.card_to_tag:
        confirmed = confirmed_card_tag(state, card_fp, reg, policy, route_id=route_id)
        return True, (reg.resolve_alias(confirmed) or confirmed if confirmed else None)
    return False, None


def live_card_subscription_tag(
    db: sqlite3.Connection | None,
    provider: str,
    reg,
    policy,
    *,
    cc_snapshot: CCSwitchSnapshot | None = None,
    route_id: str | None = None,
) -> tuple[bool, str | None]:
    """Resolve the active CC Switch card's live subscription tag without inheriting stale registry defaults.

    Returns `(handled, canonical_tag)`:
    - `(False, None)` when CC Switch is unavailable/no active card (caller falls back to registry).
    - `(True, tag)` when an active card resolves to a confirmed subscription tag or a verified live
      quarantine bucket for that exact card and route.
    - `(True, None)` when an active card is PAYG, unclassified, conflicting, mismatched, route-blocked,
      or unlinked without a matching live quarantine bucket.
    """
    if db is None or provider not in NATIVE_SOURCES or cc_snapshot is None:
        return False, None
    if cc_snapshot.status == "conflict" or provider in cc_snapshot.ambiguous_providers:
        return True, None
    if cc_snapshot.status != "ok":
        return False, None
    active_card = cc_snapshot.active_cards.get(provider)
    if active_card is None:
        return False, None
    if (
        active_card.mode_hint != "subscription"
        or _classification_conflict(active_card.category, active_card.provider_type)
    ):
        return True, None
    state = read_binding_state(db, provider)
    if active_card.card_fp in state.mismatched_cards:
        return True, None
    resolved_reg = reg.with_policy(policy)
    linked, resolved_live = resolve_active_card_subscription_tag(
        state, active_card.card_fp, resolved_reg, policy, route_id=route_id,
    )
    if linked and resolved_live:
        return True, resolved_live
    fallback = resolved_reg.resolve_alias(resolved_reg.effective_tag(route_id))
    if is_untagged(fallback):
        bucket = resolved_reg.untagged_buckets.get(fallback)
        if (
            bucket is not None
            and bucket.get("card_fp") == active_card.card_fp
            and not bucket.get("history_only")
            and bucket.get("route_id") in (None, route_id)
        ):
            return True, fallback
    return True, None


def check_quota_binding_invalidation(
    db: sqlite3.Connection | None,
    provider: str,
    route_cache_key: str,
    *,
    cc_snapshot: CCSwitchSnapshot | None = None,
    route_id: str | None = None,
    policy=None,
) -> str | None:
    """Return an invalidation reason if a cached native quota no longer matches live card/tag state.

    Degrades conservatively when CC Switch is absent/unreadable/unconsented (never falsely hides
    valid subscription quota inside sandboxed readers), while comparing active card presence/absence,
    missing `qbind`, conflicts, and consent symmetrically whenever CC Switch is live.
    """
    if db is None or provider not in NATIVE_SOURCES:
        return None

    snap = cc_snapshot if cc_snapshot is not None else probe_live_cc_switch(db)
    if binding_pending(db, provider):
        return "binding_transition_pending"
    if provider in snap.ambiguous_providers or snap.status == "conflict":
        return "cc_switch_conflict"

    active_card = snap.active_cards.get(provider) if snap.status == "ok" else None
    if active_card and _classification_conflict(active_card.category, active_card.provider_type):
        return "cc_switch_card_classification_conflict"
    if active_card is not None and active_card.mode_hint == "payg":
        return "cc_switch_payg_mode"
    if active_card is not None and active_card.mode_hint == "unknown":
        return "cc_switch_unclassified_card"

    qbind = read_quota_binding(db, route_cache_key)

    state = read_binding_state(db, provider)
    if active_card and active_card.card_fp in state.mismatched_cards:
        return "native_account_mismatch"
    live_verified = snap.status in ("ok", "no_active_card")
    if qbind is None:
        if (live_verified or state.binding_generation or state.card_to_account or state.card_to_tag
                or state.last_cc_card_fp or read_registry(db, provider).generation):
            return "cc_switch_binding_missing"
        return None
    if (live_verified or qbind.get("consent_at") is not None) and qbind.get("consent_at") != snap.consent_at:
        return "cc_switch_card_changed"
    if live_verified and qbind.get("cc_card_fp") != (active_card.card_fp if active_card else None):
        return "cc_switch_card_changed"
    if (qbind.get("binding_generation") or 0) != state.binding_generation:
        return "binding_generation_changed"

    # Verify that the cached observation's subscription tag still matches the live identity on this route.
    # When a CC Switch subscription card is active (or confirmed on the cached binding while sandboxed),
    # follow the card's resolved account/tag link instead of stale fallback registry defaults.
    recorded_tag = qbind.get("subscription_tag")
    if isinstance(recorded_tag, str) and recorded_tag:
        reg = read_registry(db, provider).with_policy(policy)
        resolved_recorded = reg.resolve_alias(recorded_tag) or recorded_tag
        qbind_card_fp = qbind.get("cc_card_fp")
        effective_card_fp = (
            active_card.card_fp
            if active_card is not None
            else (
                qbind_card_fp
                if (
                    not live_verified
                    and isinstance(qbind_card_fp, str)
                    and qbind_card_fp
                    and qbind_card_fp == state.last_cc_card_fp
                )
                else None
            )
        )
        if effective_card_fp:
            if effective_card_fp in state.mismatched_cards:
                return "native_account_mismatch"
            linked, resolved_live = resolve_active_card_subscription_tag(
                state, effective_card_fp, reg, policy, route_id=route_id,
            )
            if linked:
                if not resolved_live or resolved_live != resolved_recorded:
                    return "subscription_tag_changed"
            else:
                bucket = reg.untagged_buckets.get(resolved_recorded) if is_untagged(resolved_recorded) else None
                if (
                    bucket is None
                    or bucket.get("card_fp") != effective_card_fp
                    or bucket.get("history_only")
                    or bucket.get("route_id") not in (None, route_id)
                ):
                    return "subscription_tag_changed"
        else:
            if is_untagged(resolved_recorded):
                if resolved_recorded == f"untagged:{provider}:unassigned":
                    if policy is not None and not subscription_tag_allowed(policy, reg, resolved_recorded, route_id):
                        return "subscription_tag_changed"
                else:
                    bucket = reg.untagged_buckets.get(resolved_recorded)
                    if (
                        bucket is None
                        or bucket.get("history_only")
                        or bucket.get("route_id") not in (None, route_id)
                    ):
                        return "subscription_tag_changed"
            elif policy is not None and not subscription_tag_allowed(policy, reg, resolved_recorded, route_id):
                return "subscription_tag_changed"
            eff = reg.effective_tag(route_id)
            resolved_eff = reg.resolve_alias(eff) or eff if eff else None
            if resolved_eff and resolved_eff != resolved_recorded:
                return "subscription_tag_changed"

    return None


def project_provider_bindings(
    db: sqlite3.Connection | None,
    policy,
    *,
    providers: tuple[str, ...] | list[str] | None = None,
    cc_snapshot: CCSwitchSnapshot | None = None,
    include_local_labels: bool = False,
    route_id: str | None = None,
    quota_reports: dict[str, dict] | None = None,
    api_channels_view: dict[str, dict] | None = None,
    env: Mapping[str, str] | None = None,
    pricing=None,
) -> dict[str, dict]:
    """Read-only per-provider dynamic binding projection for control-plane/1 and CLI.

    Private CC Switch card names are included ONLY when `include_local_labels=True`.
    """
    scope = tuple(providers) if providers is not None else EXECUTOR_PROVIDERS
    snap = cc_snapshot if cc_snapshot is not None else probe_live_cc_switch(db)
    result: dict[str, dict] = {}

    for provider in scope:
        ch_view = (api_channels_view or {}).get(provider) if isinstance(api_channels_view, dict) else None
        q_report = (quota_reports or {}).get(provider) if isinstance(quota_reports, dict) else None
        resolved = resolve_provider_binding(
            db,
            policy,
            provider,
            route_id=route_id,
            cc_snapshot=snap,
            env=env,
            pricing=pricing,
            quota_report=q_report,
        )
        active_card = resolved.cc_card
        active_tag = resolved.subscription_tag
        sub = (
            policy.subscriptions.get(active_tag)
            if (policy is not None and active_tag and not is_untagged(active_tag))
            else None
        )
        invalidation_reason = resolved.invalidation_reason
        billing_model = resolved.billing_model
        binding_changed = (
            invalidation_reason is not None
            or resolved.conflict_reason is not None
            or resolved.needs_identity_reconciliation
        )

        # Choose display_name strictly for authorized local surfaces (`include_local_labels=True`).
        display_name = None
        display_source = None
        if include_local_labels:
            if (
                (invalidation_reason in ("cc_switch_card_changed", "cc_switch_binding_missing")
                 or resolved.needs_identity_reconciliation)
                and active_card is not None
                and active_card.display_name
            ):
                display_name = active_card.display_name
                display_source = "cc_switch"
            elif billing_model == "subscription":
                if sub is not None and sub.display_name:
                    display_name = sub.display_name
                    display_source = "policy"
                elif active_card is not None and active_card.display_name:
                    display_name = active_card.display_name
                    display_source = "cc_switch"
                elif active_tag:
                    display_name = active_tag
                    display_source = "tag"
            elif billing_model == "payg":
                ch_name = ch_view.get("active_display_name") if isinstance(ch_view, dict) else None
                if ch_name:
                    display_name = ch_name
                    display_source = "policy"
                elif resolved.channel_decision and resolved.channel_decision.display_name:
                    display_name = resolved.channel_decision.display_name
                    display_source = "policy"
                elif active_card is not None and active_card.display_name:
                    display_name = active_card.display_name
                    display_source = "cc_switch"
                elif isinstance(ch_view, dict) and ch_view.get("active_tag"):
                    display_name = ch_view.get("active_tag")
                    display_source = "tag"
            elif active_card is not None and active_card.display_name:
                display_name = active_card.display_name
                display_source = "cc_switch"

        policy_display_name = None
        if billing_model == "subscription" and sub is not None and sub.display_name:
            policy_display_name = sub.display_name
        elif billing_model == "payg":
            if isinstance(ch_view, dict) and ch_view.get("active_display_name"):
                policy_display_name = ch_view.get("active_display_name")
            elif resolved.channel_decision and resolved.channel_decision.display_name:
                policy_display_name = resolved.channel_decision.display_name

        suppress_old_sub_meta = (
            invalidation_reason in ("cc_switch_card_changed", "cc_switch_binding_missing")
            or resolved.needs_identity_reconciliation
        )
        entry: dict = {
            "provider": provider,
            "cc_status": resolved.cc_status,
            "cc_card_short_id": active_card.card_short_id if active_card is not None else None,
            "cc_category": active_card.category if active_card is not None else None,
            "cc_mode_hint": active_card.mode_hint if active_card is not None else None,
            "cc_cost_multiplier_hint": active_card.cost_multiplier_hint if active_card is not None else None,
            "billing_model": billing_model,
            "billing_source": resolved.billing_source,
            "binding_generation": resolved.binding_generation,
            "subscription_tag": (active_tag if (billing_model == "subscription" and not suppress_old_sub_meta) else None),
            "api_channel_tag": (
                (resolved.api_channel_tag or (ch_view.get("active_tag") if isinstance(ch_view, dict) else None))
                if billing_model == "payg" else None
            ),
            "plan": (sub.plan if (sub is not None and not suppress_old_sub_meta) else None) if billing_model == "subscription" else None,
            "monthly_fee": (
                format(sub.monthly_fee, "f")
                if (billing_model == "subscription" and not suppress_old_sub_meta and sub is not None and sub.monthly_fee is not None)
                else None
            ),
            "currency": (
                sub.currency
                if (billing_model == "subscription" and not suppress_old_sub_meta and sub is not None and sub.monthly_fee is not None)
                else None
            ),
            "binding_changed": binding_changed,
            "invalidation_reason": invalidation_reason,
            "conflict_reason": resolved.admission_conflict,
            "needs_identity_reconciliation": resolved.needs_identity_reconciliation,
            "multiplier_confirmed": resolved.multiplier_confirmed,
            "cash_budget_configured": resolved.cash_budget_configured,
            "budget_reminder": resolved.budget_reminder,
            "display_name": display_name if include_local_labels else policy_display_name,
            "display_source": display_source if include_local_labels else ("policy" if policy_display_name else None),
        }
        result[provider] = entry

    return result


# ---------------------------------------------------------------------------
# Pure-stdlib macOS kqueue BindingMonitor for long-running MCP servers
# ---------------------------------------------------------------------------

class _FencedWriteFailure(StateError):
    """This scan narrowed affected providers and failed during verification, fencing, commit, or cleanup."""

    def __init__(
        self,
        message: str,
        *,
        busy_generations: Mapping[str, int] = (),
        settled_providers: frozenset[str] = frozenset(),
    ):
        super().__init__(message)
        self.busy_generations = dict(busy_generations)
        self.settled_providers = frozenset(settled_providers)


@contextmanager
def _transition_writer(state, changes, *, already_settled: frozenset[str] = frozenset()):
    pending_gens = {p: gen for p, (_fp, _mode, gen, _force, needs_bump) in changes.items() if needs_bump}
    busy_gens: dict[str, int] = dict(pending_gens)
    committed_owned: frozenset[str] = frozenset()
    settled_before = frozenset(already_settled)
    try:
        with state._use():
            state._verify_root()
        with state.leases.fence_bindings(changes) as fence:
            busy_gens = {p: pending_gens[p] for p in fence.busy if p in pending_gens}
            if not fence.owned:
                yield None, fence
                return
            try:
                with state.write(notify=False, timeout=0.5) as tx:
                    yield tx, fence
                committed_owned = frozenset(fence.owned)
            except (OSError, sqlite3.Error, StateError, ValueError) as exc:
                raise _FencedWriteFailure(
                    "Pending binding update",
                    busy_generations=busy_gens,
                    settled_providers=settled_before,
                ) from exc
    except _FencedWriteFailure:
        raise
    except (OSError, sqlite3.Error, StateError, ValueError) as exc:
        raise _FencedWriteFailure(
            "Pending binding update",
            busy_generations=busy_gens,
            settled_providers=settled_before | committed_owned,
        ) from exc


def sync_cc_switch_transitions(state, *, overflow: bool = False) -> bool:
    """Advance durable generations for observed transitions or lost events."""
    return _scan_cc_switch_transitions(state, overflow=overflow).changed


def recover_abandoned_binding_transitions(state) -> bool:
    """One-shot CLI recovery: claim unlocked abandoned markers and bump their generations.

    Never overwrites or removes markers held by a live writer, and never skips bumping a
    claimed abandoned marker even if another writer advanced the generation earlier. If
    another writer raced ahead on a claimed provider, this helper preserves that writer's
    newer card/mode fields while performing one forced generation invalidation; callers
    (such as `chancery control --refresh-quota`) immediately re-read live bindings next.
    """
    if state is None:
        return False
    with state._use():
        state._verify_root()
    with state.leases.claim_abandoned_bindings(EXECUTOR_PROVIDERS) as claimed:
        if not claimed:
            return False
        with state.read() as ro_db:
            consent = _cc_switch_consent_details(ro_db)
            observed_generations = {p: read_binding_state(ro_db, p).binding_generation for p in claimed}
            try:
                snap = probe_live_cc_switch(ro_db, force_refresh=True)
            except (OSError, sqlite3.Error):
                snap = CCSwitchSnapshot(status="unreadable", reason="cc_switch_unreadable")
        with state.write(notify=False, timeout=1.0) as tx:
            same_consent = consent == _cc_switch_consent_details(tx._db)
            now_us = utc_microseconds(datetime.now(UTC))
            for provider in claimed:
                if read_binding_state(tx._db, provider).binding_generation != observed_generations[provider]:
                    bump_binding_generation(tx, provider, observed_us=now_us, force=True)
                    continue
                fp = _UNSET
                mode = _UNSET
                if same_consent and snap.status in ("ok", "no_active_card") and provider not in snap.ambiguous_providers:
                    card = snap.active_cards.get(provider)
                    fp = card.card_fp if card else None
                    mode = card.mode_hint if card and card.mode_hint in ("subscription", "payg") else _UNSET
                bump_binding_generation(
                    tx, provider, observed_us=now_us,
                    cc_card_fp=fp,
                    cc_db_mtime_us=snap.db_mtime_us if same_consent else None,
                    force=True,
                    billing_model=mode,
                )
        return True


@dataclass(frozen=True)
class _ScanResult:
    changed: bool = False
    retry: Literal["wal", "observer", "state"] | None = None
    busy_generations: dict[str, int] = field(default_factory=dict)
    settled_providers: frozenset[str] = frozenset()


def _scan_cc_switch_transitions(
    state,
    *,
    overflow: bool,
    reader=None,
    forced_generations: Mapping[str, int] | None = None,
) -> _ScanResult:
    """An observed transition and a pending WAL commit can coexist."""
    if state is None:
        return _ScanResult()
    pending = state.leases.pending_bindings(EXECUTOR_PROVIDERS)
    forced_map = dict(forced_generations) if forced_generations else {}
    changes = {}
    settled: set[str] = set()
    with state.read() as ro_db:
        consent = _cc_switch_consent_details(ro_db)
        if not consent[0] and not pending and not forced_map:
            if reader is not None:
                reader.close()
            return _ScanResult()
        try:
            snap = probe_live_cc_switch(ro_db, force_refresh=True, monitor_reader=reader,
                                        cc_db=reader.db if reader is not None else None)
        except (OSError, sqlite3.Error):
            snap = CCSwitchSnapshot(status="unreadable", reason="cc_switch_unreadable")
        abandoned = state.leases.recoverable_bindings(pending) if pending else set()
        for provider in EXECUTOR_PROVIDERS:
            prior = read_binding_state(ro_db, provider)
            generation = prior.binding_generation
            pending_obs_gen = forced_map.get(provider)
            forced_from_busy = False
            if pending_obs_gen is not None:
                if generation != pending_obs_gen:
                    settled.add(provider)
                else:
                    forced_from_busy = True
            force = provider in abandoned or forced_from_busy or (overflow and bool(generation))
            if snap.status not in ("ok", "no_active_card") or provider in snap.ambiguous_providers:
                # A failed observer has no evidence of a switch. Only a positive
                # conflict, lost events or a pre-existing durable fence can force
                # invalidation without a verified card. Admission checks the live
                # snapshot independently and still rejects unreadable mixed modes.
                conflict = snap.status == "conflict" or provider in snap.ambiguous_providers
                if force or (conflict and (generation or prior.last_cc_card_fp)):
                    changes[provider] = (_UNSET, _UNSET, generation, True, True)
                continue
            card = snap.active_cards.get(provider)
            fp = card.card_fp if card else None
            mode = card.mode_hint if card and card.mode_hint in ("subscription", "payg") else _UNSET
            backfill = fp and _can_backfill_card_time(prior, snap.db_mtime_us)
            needs_bump = bool(
                force or fp != prior.last_cc_card_fp
                or (mode is not _UNSET and mode != prior.last_billing_model)
            )
            if needs_bump or backfill:
                changes[provider] = (fp, mode, generation, force, needs_bump)
    retry = "state" if pending - abandoned else None
    if snap.wal_write_active or snap.status == "busy_or_locked":
        retry = "wal"
    elif retry is None and snap.status == "unreadable" and snap.reason in (
        "cc_switch_timeout", "cc_switch_guard_or_reader_unavailable", "cc_switch_cannot_open_or_denied",
        "cc_switch_read_or_wal_unavailable", "cc_switch_file_metadata_unavailable", "cc_switch_unreadable",
    ):
        retry = "observer"
    if not changes:
        return _ScanResult(retry=retry, settled_providers=frozenset(settled))

    # The marker is visible before waiting for BEGIN IMMEDIATE. Only a successful
    # commit may remove it, and a retry forces a bump even after a return to A.
    changed = False
    busy_gens: dict[str, int] = {}
    with _transition_writer(state, changes, already_settled=frozenset(settled)) as (tx, fence):
        if tx is not None:
            same_consent = consent == _cc_switch_consent_details(tx._db)
            now_us = utc_microseconds(datetime.now(UTC))
            for provider in fence.owned:
                fp, mode, generation, force, _needs_bump = changes[provider]
                adopted = provider in fence.adopted
                current_state = read_binding_state(tx._db, provider)
                if current_state.binding_generation != generation:
                    if not adopted:
                        continue  # Another writer has already invalidated the old generation.
                    # Preserve newer card/mode fields while still advancing generation for the abandoned marker.
                    bump_binding_generation(tx, provider, observed_us=now_us, force=True)
                    retry = "state"
                    continue
                bump_binding_generation(
                    tx, provider, observed_us=now_us,
                    cc_card_fp=fp if same_consent else _UNSET,
                    cc_db_mtime_us=snap.db_mtime_us if same_consent else None,
                    force=force or adopted or not same_consent,
                    billing_model=mode if same_consent else _UNSET,
                )
            changed = True
            settled.update(fence.owned)
        if fence.busy:
            retry = "state"
            for provider in fence.busy:
                if changes[provider][4]:
                    busy_gens[provider] = changes[provider][2]
    return _ScanResult(
        changed=changed,
        retry=retry,
        busy_generations=busy_gens,
        settled_providers=frozenset(settled),
    )


class _ScanSchedule:
    """Coalesce sustained writes while keeping the first events of a burst immediate."""

    def __init__(self):
        self.last_event = float("-inf")
        self.unchanged = 0
        self.next_scan_at = 0.0
        self.dirty = False
        self.retry_at = None
        self.retry_kind = None
        self.attempts = 0

    def signal(self, now, *, content_changed: bool):
        if now - self.last_event >= 0.25:
            self.unchanged = 0
            self.next_scan_at = 0.0
        self.last_event = now
        # An equal-stamp direct write still needs a scan, but an outstanding
        # retry already covers it. Only new content can advance that deadline.
        if content_changed or self.retry_at is None:
            self.dirty = True
            self.attempts = 0

    def deadline(self):
        if self.retry_at is not None:
            return min(self.retry_at, self.next_scan_at) if self.dirty else self.retry_at
        return self.next_scan_at if self.dirty else None

    def scanned(self, now, result):
        self.dirty = False
        self.retry_at = None
        self.unchanged = 0 if result.changed else self.unchanged + 1
        self.next_scan_at = now + 0.25 if self.unchanged >= 3 else 0.0
        if result.retry != self.retry_kind:
            self.retry_kind = result.retry
            self.attempts = 0
        if not result.retry:
            return
        if result.retry == "observer":
            delays = (0.25, 0.5, 1.0, 2.0, 4.0)
            if self.attempts >= len(delays):
                return
        elif result.retry == "wal":
            # WAL publication via mmap and durable fence recovery may both
            # complete without another vnode event. Never stop checking them.
            delays = (0.05, 0.1, 0.25, 0.5, 1.0) if self.attempts < 12 else (2.0,)
        else:
            delays = (0.25, 0.5, 1.0, 2.0)
        # Frequent WAL changes reset attempts. Keep their renewed fast retries
        # within the same scan budget as the events themselves.
        delay = delays[min(self.attempts, len(delays) - 1)]
        self.retry_at = max(self.next_scan_at, now + delay)
        self.attempts += 1


class BindingMonitor:
    """Watches `~/.cc-switch/` metadata via O_EVTONLY + kqueue.

    Clears process-local CC Switch caches immediately on DB/WAL/dir changes, optionally
    bumps durable `binding_generation` on card/mode transitions (so A -> B -> A switches invalidate
    warm sessions), and invokes an optional callback after a short debounce window.
    """

    def __init__(
        self,
        *,
        cc_dir: Path | None = None,
        debounce_seconds: float = 0.25,
        on_change: Callable[[], None] | None = None,
        state=None,
    ) -> None:
        self._cc_dir = cc_dir if cc_dir is not None else (Path.home() / ".cc-switch")
        self._debounce = max(0.05, float(debounce_seconds))
        self._on_change = on_change
        self._state = state
        self._lock = Lock()
        self._stop_r: int | None = None
        self._stop_w: int | None = None
        self._thread: Thread | None = None
        self._stopping = False
        self._retired = False
        self._ready = Event()
        self._retry = False
        self._uncertain = False
        self._pending_busy: dict[str, int] = {}
        self._reader: GuardedMonitorReader | None = None

    def _synchronize(self, *, overflow=False, reader=None):
        if self._state is None or self._stopping or self._retired:
            return _ScanResult()
        try:
            result = _scan_cc_switch_transitions(
                self._state,
                overflow=overflow or self._uncertain,
                reader=reader,
                forced_generations=self._pending_busy,
            )
        except _FencedWriteFailure as exc:
            if is_terminal_state_error(exc.__cause__):
                self._retired = True
                self._uncertain = False
                self._retry = False
                self._pending_busy.clear()
                _LOG.warning(
                    "Retiring CC Switch binding monitor after terminal state change (%s); restart host to reconnect.",
                    exc.__cause__,
                )
                return _ScanResult()
            for provider in exc.settled_providers:
                self._pending_busy.pop(provider, None)
            for provider, obs_gen in exc.busy_generations.items():
                self._pending_busy[provider] = obs_gen
            result = _ScanResult(retry="state")
        except (OSError, sqlite3.Error, StateError, ValueError) as exc:
            if self._stopping:
                return _ScanResult()
            if is_terminal_state_error(exc):
                self._retired = True
                self._uncertain = False
                self._retry = False
                self._pending_busy.clear()
                _LOG.warning(
                    "Retiring CC Switch binding monitor after terminal state change (%s); restart host to reconnect.",
                    exc,
                )
                return _ScanResult()
            if is_maintenance_pending_error(exc):
                # Offline maintenance already fences the state root; never plant binding markers.
                self._uncertain = True
                self._retry = True
                return _ScanResult(retry="state")
            self._uncertain = True
            # If the state snapshot itself failed transiently we cannot narrow the event to a provider.
            try:
                with self._state.leases.fence_bindings(EXECUTOR_PROVIDERS, clear_on_success=False) as fallback_fence:
                    pass
                self._uncertain = bool(fallback_fence.busy)
            except (OSError, StateError) as fence_exc:
                if is_terminal_state_error(fence_exc):
                    self._retired = True
                    self._uncertain = False
                    self._retry = False
                    self._pending_busy.clear()
                    _LOG.warning(
                        "Retiring CC Switch binding monitor after terminal lock identity change (%s).",
                        fence_exc,
                    )
                    return _ScanResult()
            result = _ScanResult(retry="state")
        else:
            self._uncertain = False
            for provider in result.settled_providers:
                self._pending_busy.pop(provider, None)
            for provider, obs_gen in result.busy_generations.items():
                self._pending_busy[provider] = obs_gen
        self._retry = result.retry is not None
        return result

    def start(self) -> bool:
        if sys.platform != "darwin" or not hasattr(select, "kqueue"):
            return False
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return not self._stopping
            self._stopping = False
            self._retired = False
            self._ready.clear()
            self._stop_r, self._stop_w = os.pipe()
            try:
                os.set_blocking(self._stop_r, False)
                os.set_blocking(self._stop_w, False)
                if self._state is not None:
                    self._reader = GuardedMonitorReader(self._cc_dir / "cc-switch.db")
                self._thread = Thread(target=self._loop, name="chancery-cc-switch-monitor", daemon=True)
                self._thread.start()
            except Exception:
                self._release_locked()
                raise
        self._ready.wait(timeout=1.0)
        with self._lock:
            return self._thread is not None and self._thread.is_alive() and not self._stopping

    def _release_locked(self):
        for fd in (self._stop_r, self._stop_w):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
        self._stop_r = self._stop_w = None
        self._reader = self._thread = None

    def stop(self) -> None:
        with self._lock:
            self._stopping = True
            t = self._thread
            if self._stop_w is not None:
                try:
                    os.write(self._stop_w, b"x")
                except OSError:
                    pass
        # Only the owning loop releases the pipes, including after a timed-out join.
        if t is not None and t is not current_thread() and t.is_alive():
            t.join(timeout=2.0)

    def _open_watch_fds(self) -> list[int]:
        evtonly = getattr(os, "O_EVTONLY", os.O_RDONLY)
        targets = (
            self._cc_dir,
            self._cc_dir / "cc-switch.db",
            self._cc_dir / "cc-switch.db-wal",
        )
        fds: list[int] = []
        for path in targets:
            try:
                fds.append(os.open(str(path), evtonly))
            except OSError:
                pass
        if not fds:
            try:
                fds.append(os.open(str(self._cc_dir.parent), evtonly))
            except OSError:
                pass
        return fds

    def _content_stamp(self):
        try:
            stamps = cc_switch_stamps(self._cc_dir / "cc-switch.db")
        except OSError:
            return None
        return stamps.get("db"), stamps.get("-wal")

    def _loop(self) -> None:
        reader, r_fd = self._reader, self._stop_r
        kq = None
        watch_fds: list[int] = []
        try:
            if r_fd is None:
                return
            kq = select.kqueue()
            # A guarded SQLite read itself emits NOTE_ATTRIB on -shm. Only
            # DB/WAL content and namespace changes can publish card data.
            replacement = select.KQ_NOTE_DELETE | select.KQ_NOTE_RENAME | select.KQ_NOTE_REVOKE
            vnode_flags = select.KQ_NOTE_WRITE | select.KQ_NOTE_EXTEND | replacement
            directories = set()

            def arm() -> None:
                nonlocal watch_fds, directories
                old_fds = watch_fds
                try:
                    watch_fds = []
                    watch_fds = self._open_watch_fds()
                    directories = {fd for fd in watch_fds if stat.S_ISDIR(os.fstat(fd).st_mode)}
                    events = [select.kevent(r_fd, filter=select.KQ_FILTER_READ,
                                            flags=select.KQ_EV_ADD | select.KQ_EV_ENABLE)]
                    events.extend(select.kevent(
                        fd, filter=select.KQ_FILTER_VNODE,
                        flags=select.KQ_EV_ADD | select.KQ_EV_ENABLE | select.KQ_EV_CLEAR,
                        fflags=vnode_flags,
                    ) for fd in watch_fds)
                    kq.control(events, 0, 0)
                finally:
                    for fd in old_fds:
                        try:
                            os.close(fd)
                        except OSError:
                            pass

            schedule = _ScanSchedule()

            def scan(overflow=False):
                clear_live_cache()
                result = self._synchronize(overflow=overflow, reader=reader)
                schedule.scanned(time.monotonic(), result)

            last_stamp = self._content_stamp()
            arm()
            if reader is not None:
                try:
                    with self._state.read() as db:
                        consented = _cc_switch_consent_details(db)[0]
                    if consented and not self._stopping:
                        reader.start(timeout=2.5)
                except (OSError, sqlite3.Error, StateError, ValueError, subprocess.SubprocessError) as exc:
                    if is_terminal_state_error(exc):
                        self._retired = True
                        _LOG.warning(
                            "Retiring CC Switch binding monitor on startup after terminal state change (%s); "
                            "restart host to reconnect.",
                            exc,
                        )
            if not self._retired and self._state is not None and self._state.leases.pending_bindings(EXECUTOR_PROVIDERS):
                scan()
            self._ready.set()
            pending_deadline = None
            while not self._stopping and not self._retired:
                deadlines = [t for t in (pending_deadline, schedule.deadline()) if t is not None]
                timeout = max(0.0, min(deadlines) - time.monotonic()) if deadlines else None
                try:
                    triggered = kq.control(None, 16, timeout)
                except OSError as exc:
                    if exc.errno == errno.EINTR:
                        continue
                    scan(overflow=True)
                    if self._retired:
                        break
                    if exc.errno in (errno.ENOSPC, errno.EOVERFLOW):
                        arm()
                        continue
                    break
                if self._stopping or any(ev.ident == r_fd for ev in triggered):
                    break
                now = time.monotonic()
                overflow = any(ev.flags & select.KQ_EV_ERROR for ev in triggered)
                if triggered:
                    # Identify old descriptors before rearming. A direct write can
                    # overwrite an existing WAL frame within a coarse timestamp.
                    direct = any(ev.ident not in directories and getattr(ev, "fflags", 0) & vnode_flags
                                 for ev in triggered)
                    if overflow or any(ev.ident in directories or getattr(ev, "fflags", 0) & replacement
                                       for ev in triggered):
                        arm()
                    stamp = self._content_stamp()
                    content_changed = stamp is None or stamp != last_stamp
                    if overflow or direct or content_changed:
                        last_stamp = stamp
                        clear_live_cache()
                        schedule.signal(now, content_changed=content_changed)
                        if pending_deadline is None and self._on_change is not None:
                            pending_deadline = now + self._debounce
                due = schedule.deadline()
                if overflow or (due is not None and now >= due):
                    scan(overflow)
                    if self._retired:
                        break
                if pending_deadline is not None and time.monotonic() >= pending_deadline:
                    pending_deadline = None
                    try:
                        self._on_change()
                    except Exception:
                        pass
        finally:
            if reader is not None:
                try:
                    reader.close()
                except OSError:
                    pass
            for fd in watch_fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
            if kq is not None:
                try:
                    kq.close()
                except OSError:
                    pass
            with self._lock:
                if self._thread is current_thread():
                    self._release_locked()
                    self._ready.set()
