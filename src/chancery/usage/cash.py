"""Single authoritative PAYG cash contribution resolver & immutable unit settlement freezer.

All accounting consumers (`usage/budget.py`, `usage/modeb.py`, `usage/evidence.py`,
`usage/report.py`, and `state/modeb_store.py`) route through this module so UI,
budget gates, reports, and reservations never disagree.

Pricing modes:
  - `cny_per_official_usd`: `cash_cny = official_usd * multiplier` (ZERO FX!)
  - `official_cny_table`  : `cash_cny = official CNY price table` (ZERO FX!)
  - `official_usd`        : `cash_usd = official_usd`; if converted to CNY, uses frozen admission FX
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import sqlite3
from typing import Mapping

from chancery.agents.api_channels import (
    is_unchanneled,
    read_all_claims,
    read_price_snapshot,
    read_tariff,
)
from chancery.agents.models import canonical_model_id
from chancery.policy.config import Policy, PricingPreferences
from chancery.usage.normalization import PricingEvidence, utc_datetime
from chancery.usage.pricing import Pricing, product


@dataclass(frozen=True, slots=True)
class CashQuote:
    official_usd: Decimal | None
    cash_currency: str | None        # "CNY" | "USD" | None
    cash_cny: Decimal | None
    cash_usd: Decimal | None         # Populated for USD-billed or legacy USD paths
    channel_tag: str | None
    channel_display_name: str | None
    channel_kind: str | None         # "official" | "third_party" | None
    pricing_mode: str | None         # "cny_per_official_usd" | "official_cny_table" | "official_usd" | "legacy"
    multiplier: Decimal | None       # For cny_per_official_usd or legacy multiplier
    accounting_fx: Decimal | None    # Only non-None when FX actually applied
    time_tier: str | None
    status: str                      # "settled" | "claimed" | "legacy" | "unpriced"
    provenance: str                  # "frozen_unit" | "claim" | "tariff" | "admission" | "legacy_official_cny" | "legacy_usd" | "unpriced"
    reasons: tuple[str, ...]


def _same_usd_pricing(left: Pricing, right: Pricing) -> bool:
    return (left is right) or (
        left.versions == right.versions
        and left.frozen_table == right.frozen_table
        and left.frozen_calendar == right.frozen_calendar
    )


def _dec(val: object) -> Decimal | None:
    if val is None or val == "":
        return None
    try:
        d = Decimal(str(val))
        return d if d.is_finite() else None
    except Exception:
        return None


def _pricing_from_digest(
    db: sqlite3.Connection | None,
    digest: str | None,
    fallback: Pricing,
    price_cache: dict[str, Pricing | None],
    *,
    strict: bool = False,
) -> tuple[Pricing | None, str | None]:
    """Load and cryptographically verify `probe/chprice-<digest>`.

    When `strict=True` and a `digest` was explicitly stamped on the operation/tariff,
    missing or digest-mismatched snapshots fail closed instead of silently using live pricing!
    """
    if not digest:
        return fallback, None
    if db is None:
        return (None, "missing_price_snapshot") if strict else (fallback, None)
    if digest in price_cache:
        cached = price_cache[digest]
        if cached is None:
            return (None, "missing_price_snapshot") if strict else (fallback, None)
        return cached, None
    payload = read_price_snapshot(db, digest)
    if payload is None:
        price_cache[digest] = None
        return (None, "missing_price_snapshot") if strict else (fallback, None)
    try:
        loaded = Pricing.from_snapshot_payload(payload, preferences=PricingPreferences())
        if loaded.snapshot_digest() != digest:
            price_cache[digest] = None
            return (None, "corrupt_price_snapshot") if strict else (fallback, None)
        price_cache[digest] = loaded
        return loaded, None
    except ValueError:
        price_cache[digest] = None
        return (None, "corrupt_price_snapshot") if strict else (fallback, None)


def _price_under_terms(
    evidence: PricingEvidence,
    hist_pricing: Pricing,
    *,
    pricing_mode: str,
    multiplier: Decimal | None,
    accounting_fx: Decimal | None,
    tag: str | None,
    display_name: str | None,
    kind: str | None,
    provenance: str,
    status: str = "settled",
    base_quote: Mapping | None = None,
    compact: bool = False,
) -> CashQuote:
    usd_quote = base_quote if base_quote is not None else evidence.quote(hist_pricing, compact=compact)
    official_usd = usd_quote.get("_cost_usd_dec") if "_cost_usd_dec" in usd_quote else _dec(usd_quote.get("cost_usd"))
    time_tier = usd_quote.get("time_tier")
    reasons = list(usd_quote.get("unknown_limits") or ())

    if pricing_mode == "official_cny_table":
        if (compact and official_usd is None and reasons and evidence.provider == "dsh"
                and hist_pricing.frozen_table
                and time_tier in ("peak", "off_peak")
                and evidence.dimensions.get("billing_method") == "api_equivalent"
                and evidence.dimensions.get("route") == "standard"
                and hist_pricing._family("dsh", evidence.raw_model) in hist_pricing.cny_models.get("dsh", ())):
            return CashQuote(
                official_usd=None, cash_currency=None, cash_cny=None, cash_usd=None,
                channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
                pricing_mode=pricing_mode, multiplier=None, accounting_fx=None,
                time_tier=time_tier, status="unpriced", provenance="unpriced",
                reasons=tuple(dict.fromkeys(reasons)),
            )
        at_val = utc_datetime(evidence.occurred_us)
        reused_tier = time_tier if (evidence.provider == "dsh" and time_tier in ("peak", "off_peak")) else None
        cny_quote = hist_pricing.price_official_cny(
            evidence.provider, evidence.raw_model, at_val, evidence.parts, evidence.dimensions,
            time_basis=evidence.time_basis, issues=evidence.issues,
            force_time_tier=reused_tier, compact=compact, parts_validated=True,
        )
        cny_val = cny_quote.get("_cost_cny_dec") if "_cost_cny_dec" in cny_quote else _dec(cny_quote.get("cost_cny"))
        cny_reasons = tuple(dict.fromkeys(cny_quote.get("unknown_limits") or ()))
        if cny_val is None:
            return CashQuote(
                official_usd=official_usd, cash_currency=None, cash_cny=None, cash_usd=None,
                channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
                pricing_mode=pricing_mode, multiplier=None, accounting_fx=None,
                time_tier=cny_quote.get("time_tier") or time_tier,
                status="unpriced", provenance="unpriced", reasons=cny_reasons or tuple(reasons),
            )
        return CashQuote(
            official_usd=official_usd, cash_currency="CNY", cash_cny=cny_val, cash_usd=None,
            channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
            pricing_mode=pricing_mode, multiplier=None, accounting_fx=None,
            time_tier=cny_quote.get("time_tier") or time_tier,
            status=status, provenance=provenance, reasons=(),
        )

    if pricing_mode == "cny_per_official_usd":
        if official_usd is None or multiplier is None:
            extra = () if multiplier is not None else ("missing_channel_multiplier",)
            return CashQuote(
                official_usd=official_usd, cash_currency=None, cash_cny=None, cash_usd=None,
                channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
                pricing_mode=pricing_mode, multiplier=multiplier, accounting_fx=None,
                time_tier=time_tier, status="unpriced", provenance="unpriced",
                reasons=tuple(dict.fromkeys((*reasons, *extra))),
            )
        # Core domain formula: CNY = official_USD * multiplier (ZERO FX involved!).
        cny_val = product(official_usd, multiplier)
        return CashQuote(
            official_usd=official_usd, cash_currency="CNY", cash_cny=cny_val, cash_usd=None,
            channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
            pricing_mode=pricing_mode, multiplier=multiplier, accounting_fx=None,
            time_tier=time_tier, status=status, provenance=provenance, reasons=(),
        )

    if pricing_mode == "official_usd":
        if official_usd is None:
            return CashQuote(
                official_usd=None, cash_currency=None, cash_cny=None, cash_usd=None,
                channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
                pricing_mode=pricing_mode, multiplier=None, accounting_fx=accounting_fx,
                time_tier=time_tier, status="unpriced", provenance="unpriced", reasons=tuple(reasons),
            )
        cny_val = product(official_usd, accounting_fx) if accounting_fx is not None else None
        return CashQuote(
            official_usd=official_usd, cash_currency="USD", cash_cny=cny_val, cash_usd=official_usd,
            channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
            pricing_mode=pricing_mode, multiplier=None, accounting_fx=accounting_fx,
            time_tier=time_tier, status=status, provenance=provenance, reasons=(),
        )

    return CashQuote(
        official_usd=official_usd, cash_currency=None, cash_cny=None, cash_usd=None,
        channel_tag=tag, channel_display_name=display_name, channel_kind=kind,
        pricing_mode=pricing_mode, multiplier=multiplier, accounting_fx=accounting_fx,
        time_tier=time_tier, status="unpriced", provenance="unpriced",
        reasons=tuple(dict.fromkeys((*reasons, f"unsupported_pricing_mode:{pricing_mode}"))),
    )


def _tariff_multiplier(tariff: Mapping, provider: str, raw_model: str | None) -> Decimal | None:
    models = tariff.get("models")
    if isinstance(models, dict) and raw_model:
        canon = canonical_model_id(raw_model, provider)
        for key in (canon, raw_model):
            if key and key in models:
                val = _dec(models[key])
                if val is not None:
                    return val
    return _dec(tariff.get("multiplier"))


def build_frozen_unit_pricing(
    db: sqlite3.Connection,
    *,
    provider: str,
    model: str | None,
    occurred_us: int | None,
    time_basis: str | None,
    parts: Mapping[str, int],
    dimensions: Mapping[str, object],
    source_kind: str,
    state: str,
    selection: Mapping | None,
    turn_config: Mapping | None = None,
    binding: dict | None = None,
    fallback_pricing: Pricing | None = None,
) -> dict | None:
    """Compute storage-owned frozen `evidence.pricing` on first settled write.

    Strictly uses the operation's immutable `operation.selection["api_channel"]` +
    `probe/chtariff-<digest>` + `probe/chprice-<digest>` — NEVER live policy!
    Returns None when the operation has no channel stamp, is quarantined/conflict,
    or cannot yet be priced cleanly.
    """
    if state != "settled" or not isinstance(selection, Mapping):
        return None
    stamp = selection.get("api_channel")
    if not isinstance(stamp, Mapping):
        return None
    status = stamp.get("status")
    if status in ("quarantined", "conflict", "unconfigured"):
        return None
    pricing_mode = stamp.get("pricing_mode")
    if not isinstance(pricing_mode, str):
        return None

    from chancery.usage.normalization import normalize

    evidence = normalize(
        provider, model, occurred_us, time_basis, parts, dimensions,
        source_kind=source_kind, state=state, config=turn_config, binding=binding,
    )
    price_cache: dict[str, Pricing | None] = {}
    base_pricing = fallback_pricing or Pricing(preferences=PricingPreferences())
    t_digest = stamp.get("tariff_digest")
    tariff = read_tariff(db, t_digest) if t_digest else None
    if t_digest and tariff is None:
        return None
    p_digest = (tariff or {}).get("price_digest") or stamp.get("price_digest")
    hist_pricing, snap_err = _pricing_from_digest(db, p_digest, base_pricing, price_cache, strict=bool(p_digest))
    if snap_err is not None or hist_pricing is None:
        return None

    multiplier = (
        _tariff_multiplier(tariff, provider, evidence.raw_model)
        if tariff is not None else _dec(stamp.get("multiplier"))
    )
    accounting_fx = _dec((tariff or {}).get("accounting_fx") or stamp.get("accounting_fx"))
    quote = _price_under_terms(
        evidence, hist_pricing,
        pricing_mode=pricing_mode,
        multiplier=multiplier,
        accounting_fx=accounting_fx,
        tag=stamp.get("tag"),
        display_name=stamp.get("display_name"),
        kind=stamp.get("kind"),
        provenance="frozen_unit",
    )
    if quote.status == "unpriced":
        return None
    return {
        "v": 1,
        "status": "settled",
        "api_channel_tag": quote.channel_tag,
        "channel_display_name": quote.channel_display_name,
        "channel_kind": quote.channel_kind,
        "pricing_mode": quote.pricing_mode,
        "identity_source": stamp.get("binding_source"),
        "tariff_digest": stamp.get("tariff_digest"),
        "price_digest": p_digest,
        "official_cost_usd": format(quote.official_usd, "f") if quote.official_usd is not None else None,
        "multiplier": format(quote.multiplier, "f") if quote.multiplier is not None else None,
        "cash_currency": quote.cash_currency,
        "cash_cost_cny": format(quote.cash_cny, "f") if quote.cash_cny is not None else None,
        "cash_cost_usd": format(quote.cash_usd, "f") if quote.cash_usd is not None else None,
        "accounting_fx": format(quote.accounting_fx, "f") if quote.accounting_fx is not None else None,
        "price_version": hist_pricing.versions["price_table"]["version"],
        "calendar_version": hist_pricing.versions["calendar"]["version"],
        "time_tier": quote.time_tier,
    }


def resolve_cash_contribution(
    db: sqlite3.Connection | None,
    pricing: Pricing,
    *,
    evidence: PricingEvidence,
    evidence_info: Mapping,
    selection: Mapping | None,
    policy: Policy | None = None,
    claims: list[dict] | None = None,
    tariff_cache: dict[str, dict | None] | None = None,
    price_cache: dict[str, Pricing | None] | None = None,
    ledger_state: str | None = None,
    operation_id: str | None = None,
    base_quote: Mapping | None = None,
    compact: bool = False,
) -> CashQuote:
    """Single deterministic 6-level cash resolver. NEVER consults live active channel for history!"""
    t_cache = tariff_cache if tariff_cache is not None else {}
    p_cache = price_cache if price_cache is not None else {}

    # Fail closed immediately on conflicted ledger rows — NEVER trust frozen pricing on conflict!
    if ledger_state == "conflict":
        return CashQuote(
            official_usd=None, cash_currency=None, cash_cny=None, cash_usd=None,
            channel_tag=None, channel_display_name=None, channel_kind=None,
            pricing_mode=None, multiplier=None, accounting_fx=None, time_tier=None,
            status="unpriced", provenance="unpriced", reasons=("ledger_conflict",),
        )

    # Priority 1: Valid frozen unit pricing snapshot written on settlement.
    frozen = evidence_info.get("pricing") if (type(evidence_info) is dict or isinstance(evidence_info, Mapping)) else None
    if (type(frozen) is dict or isinstance(frozen, Mapping)) and frozen.get("v") == 1 and frozen.get("status") == "settled":
        cny = _dec(frozen.get("cash_cost_cny"))
        usd = _dec(frozen.get("cash_cost_usd"))
        off = _dec(frozen.get("official_cost_usd"))
        if cny is not None or usd is not None:
            return CashQuote(
                official_usd=off,
                cash_currency=str(frozen.get("cash_currency") or ("CNY" if cny is not None else "USD")),
                cash_cny=cny,
                cash_usd=usd,
                channel_tag=frozen.get("api_channel_tag"),
                channel_display_name=frozen.get("channel_display_name"),
                channel_kind=frozen.get("channel_kind"),
                pricing_mode=frozen.get("pricing_mode"),
                multiplier=_dec(frozen.get("multiplier")),
                accounting_fx=_dec(frozen.get("accounting_fx")),
                time_tier=frozen.get("time_tier"),
                status="settled",
                provenance="frozen_unit",
                reasons=(),
            )

    stamp = selection.get("api_channel") if (type(selection) is dict or isinstance(selection, Mapping)) else None
    stamp_is_map = type(stamp) is dict or isinstance(stamp, Mapping)
    stamp_tag = stamp.get("tag") if stamp_is_map else None

    # Priority 2: Durable historical claim covering a verified operation_id in a quarantined bucket.
    if isinstance(stamp_tag, str) and is_unchanneled(stamp_tag):
        all_claims = claims if claims is not None else read_all_claims(db, evidence.provider)
        matching = []
        for c in all_claims:
            if c.get("bucket") != stamp_tag:
                continue
            op_ids = c.get("operation_ids")
            if isinstance(op_ids, list):
                if operation_id is not None and operation_id in op_ids:
                    matching.append(c)
            else:
                # Back-compat for legacy claim records without explicit operation_ids.
                matching.append(c)
        if matching:
            # First immutable claim covering this operation wins (never silently overridden).
            claim = matching[0]
            p_digest = claim.get("price_digest") or (stamp.get("price_digest") if stamp_is_map else None)
            hist_pricing, snap_err = _pricing_from_digest(db, p_digest, pricing, p_cache, strict=bool(p_digest))
            if snap_err is not None or hist_pricing is None:
                return CashQuote(
                    official_usd=None, cash_currency=None, cash_cny=None, cash_usd=None,
                    channel_tag=claim.get("target_tag"), channel_display_name=claim.get("display_name"),
                    channel_kind=claim.get("kind"), pricing_mode=claim.get("pricing_mode"),
                    multiplier=None, accounting_fx=None, time_tier=None,
                    status="unpriced", provenance="unpriced", reasons=(snap_err or "missing_price_snapshot",),
                )
            claim_mult = _tariff_multiplier(claim, evidence.provider, evidence.raw_model)
            return _price_under_terms(
                evidence, hist_pricing,
                pricing_mode=str(claim.get("pricing_mode") or "cny_per_official_usd"),
                multiplier=claim_mult,
                accounting_fx=_dec(claim.get("accounting_fx")),
                tag=claim.get("target_tag"),
                display_name=claim.get("display_name"),
                kind=claim.get("kind"),
                provenance="claim",
                status="claimed",
                base_quote=base_quote if _same_usd_pricing(hist_pricing, pricing) else None,
                compact=compact,
            )
        fallback_quote = base_quote if base_quote is not None else evidence.quote(pricing, compact=compact)
        return CashQuote(
            official_usd=_dec(fallback_quote.get("cost_usd")),
            cash_currency=None, cash_cny=None, cash_usd=None,
            channel_tag=stamp_tag, channel_display_name=None, channel_kind=None,
            pricing_mode=None, multiplier=None, accounting_fx=None, time_tier=None,
            status="unpriced", provenance="unpriced",
            reasons=("unassigned_billing_channel",),
        )

    # Priority 3 & 4: Immutable operation admission stamp + content-addressed tariff & price snapshot.
    if stamp_is_map and stamp.get("status") not in ("quarantined", "conflict", "unconfigured"):
        t_digest = stamp.get("tariff_digest")
        if t_digest:
            if t_digest not in t_cache:
                t_cache[t_digest] = read_tariff(db, t_digest)
            tariff = t_cache[t_digest]
            if tariff is None:
                return CashQuote(
                    official_usd=None, cash_currency=None, cash_cny=None, cash_usd=None,
                    channel_tag=stamp.get("tag"), channel_display_name=stamp.get("display_name"),
                    channel_kind=stamp.get("kind"), pricing_mode=stamp.get("pricing_mode"),
                    multiplier=None, accounting_fx=None, time_tier=None,
                    status="unpriced", provenance="unpriced", reasons=("missing_tariff_snapshot",),
                )
        else:
            tariff = None
        p_digest = (tariff or {}).get("price_digest") or stamp.get("price_digest")
        hist_pricing, snap_err = _pricing_from_digest(db, p_digest, pricing, p_cache, strict=bool(p_digest))
        if snap_err is not None or hist_pricing is None:
            return CashQuote(
                official_usd=None, cash_currency=None, cash_cny=None, cash_usd=None,
                channel_tag=stamp.get("tag"), channel_display_name=(tariff or {}).get("display_name") or stamp.get("display_name"),
                channel_kind=(tariff or {}).get("kind") or stamp.get("kind"),
                pricing_mode=(tariff or {}).get("pricing_mode") or stamp.get("pricing_mode"),
                multiplier=None, accounting_fx=None, time_tier=None,
                status="unpriced", provenance="unpriced", reasons=(snap_err or "missing_price_snapshot",),
            )
        pricing_mode = (tariff or {}).get("pricing_mode") or stamp.get("pricing_mode")
        if isinstance(pricing_mode, str):
            mult = (
                _tariff_multiplier(tariff, evidence.provider, evidence.raw_model)
                if tariff is not None else _dec(stamp.get("multiplier"))
            )
            acc_fx = _dec((tariff or {}).get("accounting_fx") or stamp.get("accounting_fx"))
            return _price_under_terms(
                evidence, hist_pricing,
                pricing_mode=pricing_mode,
                multiplier=mult,
                accounting_fx=acc_fx,
                tag=stamp.get("tag"),
                display_name=(tariff or {}).get("display_name") or stamp.get("display_name"),
                kind=(tariff or {}).get("kind") or stamp.get("kind"),
                provenance="tariff" if tariff is not None else "admission",
                base_quote=base_quote if _same_usd_pricing(hist_pricing, pricing) else None,
                compact=compact,
            )

    # Priority 5: Pre-feature legacy record (no api_channel stamp on operation.selection).
    # If the provider has an official CNY price table (e.g. DSH official API) and the provider
    # uses CNY budgets or official_cny_table, price pre-feature records directly in official CNY!
    prov = evidence.provider
    has_official_cny_profile = bool(
        policy is not None
        and prov in policy.api_channels
        and any(p.pricing_mode == "official_cny_table" for p in policy.api_channels[prov].profiles.values())
    )
    budget = policy.budget.get(prov) if policy is not None else None
    has_cny_budget = bool(budget and any(lim.currency == "CNY" for lim in budget.cash_limits().values()))
    if (has_official_cny_profile or has_cny_budget) and pricing.has_official_cny_rate(prov, evidence.raw_model):
        return _price_under_terms(
            evidence, pricing,
            pricing_mode="official_cny_table",
            multiplier=None, accounting_fx=None,
            tag="official" if has_official_cny_profile else f"{prov}-legacy",
            display_name="DeepSeek 官方 API" if prov == "dsh" else None,
            kind="official" if has_official_cny_profile else None,
            provenance="legacy_official_cny",
            status="legacy",
            base_quote=base_quote,
            compact=compact,
        )

    # Standard legacy USD path (for non-channel / legacy USD-only providers).
    quote = base_quote if base_quote is not None else evidence.quote(pricing, compact=compact)
    base_usd = _dec(quote.get("cost_usd"))
    adj_usd = _dec(quote.get("adjusted_cost_usd"))
    if base_usd is None:
        return CashQuote(
            official_usd=None, cash_currency=None, cash_cny=None, cash_usd=None,
            channel_tag=f"{prov}-legacy", channel_display_name=None, channel_kind=None,
            pricing_mode="legacy", multiplier=_dec(quote.get("cost_multiplier")),
            accounting_fx=None, time_tier=quote.get("time_tier"),
            status="unpriced", provenance="unpriced",
            reasons=tuple(quote.get("unknown_limits") or ()),
        )
    # Only convert legacy USD to CNY if no api_channels are configured and CNY budget requires it.
    eff_usd = adj_usd if adj_usd is not None else base_usd
    cny_val = product(eff_usd, pricing.preferences.fx.usd_to_cny) if has_cny_budget else None
    return CashQuote(
        official_usd=base_usd,
        cash_currency="USD",
        cash_cny=cny_val,
        cash_usd=eff_usd,
        channel_tag=f"{prov}-legacy",
        channel_display_name=None,
        channel_kind=None,
        pricing_mode="legacy",
        multiplier=_dec(quote.get("cost_multiplier")),
        accounting_fx=pricing.preferences.fx.usd_to_cny if has_cny_budget else None,
        time_tier=quote.get("time_tier"),
        status="legacy",
        provenance="legacy_usd",
        reasons=(),
    )
