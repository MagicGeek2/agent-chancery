"""CLI entry point for PAYG API channel tracking, CC Switch binding, claims, and cash reconciliation."""

from __future__ import annotations

from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import sqlite3

from chancery.agents.quota_signals import US
from chancery.common import ToolError, dumps, utc_microseconds
from chancery.policy.overrides import admission_view
from chancery.policy.store import inspect_policy_state, load_policy_snapshot, policy_read
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state import StateError, state_database_exists
from chancery.state.generation import open_state
from chancery.usage.budget import (
    collect_completed_grounded_op_stats,
    estimate_ungrounded_operation_cash,
    policy_usage,
)
from chancery.usage.cash_reservations import (
    is_operation_monetarily_complete,
    read_cash_journal,
    resolve_cash_exposure_manually,
    summarize_cash_exposure,
)
from chancery.usage.modeb import provider_cost_rows
from chancery.usage.pricing import Pricing, product

from .api_channels import (
    ChannelObservation,
    bind_channel_fingerprint,
    channel_projection,
    is_valid_quarantine_bucket,
    probe_cc_switch_observation,
    probe_native_endpoint_observation,
    read_all_claims,
    read_channel_registry,
    record_durable_claim,
    resolve_dispatch_channel,
    state_root_salt,
    switch_channel,
)


def _require_state(state_dir: str) -> Path:
    if not state_database_exists(state_dir):
        raise RuntimeError("State root does not exist. Initialize it with chancery serve first.")
    return Path(state_dir).expanduser().absolute()


def _fail(code: str, message: str, *, as_json: bool = False, **extra) -> int:
    if as_json:
        print(dumps({"error": {"code": code, "message": message, **extra}}))
        return 1
    raise RuntimeError(f"[{code}] {message}")


def _cmd_list(args) -> int:
    root = _require_state(args.state_dir)
    providers = (args.provider,) if args.provider else None

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        pricing = Pricing.for_state_root(root, preferences=policy.pricing)
        scope = providers or tuple(policy.api_channels.keys())
        proj = channel_projection(db, policy, providers=scope, pricing=pricing, probe_cc_switch=True)
        for prov, entry in proj.items():
            exp = summarize_cash_exposure(db, prov, currency="CNY", pricing=pricing, policy=policy)
            entry["cash_exposure"] = {
                "currency": "CNY",
                "reserved_amount": format(exp.reserved_amount, "f"),
                "unresolved_amount": format(exp.unresolved_amount, "f"),
                "live_hold_count": exp.live_hold_count,
                "unresolved_count": exp.unresolved_count,
                "capacity_saturated": exp.capacity_saturated,
            }
        return proj

    try:
        view = inspect_policy_state(root, read)
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)

    if args.json:
        print(dumps({"api_channels": view}))
        return 0

    if not view:
        print("No API channels declared in policy.toml.")
        return 0
    for prov, info in view.items():
        mult_s = f" {info['active_multiplier']}x" if info.get("active_multiplier") else ""
        src_s = f" via {info['binding_source']}" if info.get("binding_source") else ""
        print(
            f"{prov}  active={info['active_tag']} ({info['active_kind'] or 'unknown'}, "
            f"{info['active_pricing_mode'] or '-'}{mult_s})  state={info['binding_state']}{src_s}  gen={info['generation']}"
        )
        for prof in info["profiles"]:
            mark = "*" if prof["tag"] == info["active_tag"] else " "
            pm = prof["pricing_mode"]
            ms = f" mult={prof['multiplier']}" if prof.get("multiplier") else ""
            bd = "bound" if prof["bound"] else "unbound"
            print(f"  {mark} {prof['tag']}  kind={prof['kind']}  mode={pm}{ms}  [{bd}]  {prof.get('display_name') or ''}".rstrip())
        for q in info.get("quarantined", ()):
            print(f"  ! {q['bucket']}  status={q['status']}  hits={q['count']}  source={q.get('source') or '-'}")
        exp = info.get("cash_exposure") or {}
        if exp.get("live_hold_count") or exp.get("unresolved_count"):
            print(
                f"  exposure: reserved=CNY {exp['reserved_amount']} ({exp['live_hold_count']} live), "
                f"unresolved=CNY {exp['unresolved_amount']} ({exp['unresolved_count']} unresolved)"
            )
    return 0


def _cmd_detect(args) -> int:
    root = _require_state(args.state_dir)
    provider = args.provider

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        pricing = Pricing.for_state_root(root, preferences=policy.pricing)
        salt = state_root_salt(db)
        obs: list[ChannelObservation] = []
        if cc_obs := probe_cc_switch_observation(db, provider, state_root_id=salt, force_refresh=True):
            obs.append(cc_obs)
        if ep_obs := probe_native_endpoint_observation(provider, state_root_id=salt):
            obs.append(ep_obs)
        decision = resolve_dispatch_channel(db, policy, provider, observations=obs, pricing=pricing)
        return {
            "provider": provider,
            "generation": decision.generation,
            "resolved": {
                "tag": decision.tag,
                "kind": decision.kind,
                "display_name": decision.display_name,
                "pricing_mode": decision.pricing_mode,
                "multiplier": format(decision.multiplier, "f") if decision.multiplier is not None else None,
                "status": decision.status,
                "binding_source": decision.binding_source,
                "binding_fingerprint_short": decision.binding_fingerprint[:10] if decision.binding_fingerprint else None,
                "conflict_reason": decision.conflict_reason,
            },
            "observations": [
                {
                    "source": o.source,
                    "short_id": o.short_id,
                    "fingerprint": o.fingerprint,
                }
                for o in obs
            ],
        }

    try:
        out = inspect_policy_state(root, read)
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)

    if args.json:
        print(dumps(out))
        return 0
    res = out["resolved"]
    print(f"{provider}  detected={res['tag']}  status={res['status']}  source={res['binding_source'] or '-'}  gen={out['generation']}")
    for o in out["observations"]:
        print(f"  observation  source={o['source']}  short_id={o['short_id']}  fingerprint={o['fingerprint']}")
    if not out["observations"]:
        print("  (no active CC Switch or endpoint observation detected)")
    return 0


def _cmd_bind(args) -> int:
    root = _require_state(args.state_dir)
    provider = args.provider
    target_tag = args.tag
    try:
        with closing(open_state(root)) as state:
            with state.write(notify=False) as tx:
                from .provider_bindings import probe_live_cc_switch, read_binding_state

                db = tx._db
                policy = admission_view(load_policy_snapshot(state.root, db), db).document
                salt = state_root_salt(db)
                expected_card = args.expected_card_short_id
                if expected_card is not None:
                    if not expected_card.strip():
                        return _fail("cc_switch_card_changed", "Expected card ID cannot be blank.", as_json=args.json)
                    live = probe_live_cc_switch(db, state_root_id=salt, force_refresh=True)
                    card = live.active_cards.get(provider)
                    if (live.status != "ok" or provider in live.ambiguous_providers or card is None
                            or card.card_short_id != expected_card
                            or (args.fingerprint and (args.source or "cc_switch") == "cc_switch"
                                and args.fingerprint.strip().lower() != card.card_fp)):
                        return _fail("cc_switch_card_changed", "Active CC Switch card changed.", as_json=args.json)
                if args.expected_binding_generation is not None:
                    generation = read_binding_state(db, provider).binding_generation
                    if args.expected_binding_generation != generation:
                        return _fail("stale_binding_generation", "Provider binding changed.",
                                     as_json=args.json, current_binding_generation=generation)
                if expected_card is not None and args.source in (None, "cc_switch"):
                    obs = ChannelObservation(source="cc_switch", fingerprint=card.card_fp,
                                             short_id=card.card_short_id, category=card.category,
                                             consent_at=live.consent_at, cc_db_mtime_us=live.db_mtime_us)
                elif args.fingerprint:
                    fp = args.fingerprint.strip().lower()
                    if len(fp) != 64 or any(c not in "0123456789abcdef" for c in fp):
                        return _fail("invalid_fingerprint", "Fingerprint must be a 64-char lowercase hex SHA-256.", as_json=args.json)
                    obs = ChannelObservation(source=args.source or "cc_switch", fingerprint=fp, short_id=fp[:10])
                else:
                    src = args.source
                    obs = None
                    if src in (None, "cc_switch"):
                        obs = probe_cc_switch_observation(db, provider, state_root_id=salt, force_refresh=True)
                    if obs is None and src in (None, "endpoint"):
                        obs = probe_native_endpoint_observation(provider, state_root_id=salt)
                    if obs is None:
                        return _fail(
                            "no_active_observation",
                            "No active CC Switch card or endpoint detected to bind. Check CC Switch consent or pass --fingerprint.",
                            as_json=args.json,
                        )
                    if obs.status != "ok":
                        return _fail(
                            "observation_conflict",
                            f"Cannot bind conflicting observation ({obs.reason or obs.status}).",
                            as_json=args.json,
                        )
                reg, err = bind_channel_fingerprint(
                    tx, policy, provider, target_tag, obs,
                    expected_generation=args.expected_generation,
                    route_id=args.route_id,
                )
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)

    if err:
        return _fail(err, f"Failed to bind channel: {err}", as_json=args.json, current_generation=reg.generation)
    payload = {
        "provider": provider,
        "tag": target_tag,
        "source": obs.source,
        "short_id": obs.short_id,
        "generation": reg.generation,
        "status": "bound",
    }
    if args.json:
        print(dumps(payload))
    else:
        print(f"{provider}  bound {obs.source}:{obs.short_id} -> {target_tag}  generation={reg.generation}")
    return 0


def _cmd_use(args) -> int:
    root = _require_state(args.state_dir)
    try:
        with closing(open_state(root)) as state:
            with policy_read(state) as (snapshot, db):
                policy = admission_view(snapshot, db).document
            with state.write(notify=False) as tx:
                reg, err = switch_channel(
                    tx, policy, args.provider, args.tag,
                    expected_generation=args.expected_generation,
                    route_id=args.route_id,
                )
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)

    if err:
        return _fail(err, f"Failed to switch channel: {err}", as_json=args.json, current_generation=reg.generation)
    payload = {
        "provider": args.provider,
        "active_tag": args.tag,
        "generation": reg.generation,
        "status": "updated",
    }
    if args.json:
        print(dumps(payload))
    else:
        print(f"{args.provider}  active_tag={args.tag}  generation={reg.generation}")
    return 0


def _cmd_claim(args) -> int:
    root = _require_state(args.state_dir)
    provider = args.provider
    bucket = args.bucket
    target_tag = args.target_tag
    if not is_valid_quarantine_bucket(bucket, provider):
        return _fail(
            "invalid_quarantine_bucket",
            f"Bucket must match unchanneled:{provider}:<10-hex>.",
            as_json=args.json,
        )
    if args.apply and args.expected_generation is None:
        return _fail(
            "missing_expected_generation",
            "Pass --expected-generation <n> with --apply to confirm immutable historical claim.",
            as_json=args.json,
        )
    mult_override: Decimal | None = None
    if args.multiplier is not None:
        try:
            mult_override = Decimal(args.multiplier)
            if not mult_override.is_finite() or mult_override <= 0:
                raise InvalidOperation()
        except InvalidOperation:
            return _fail("invalid_multiplier", "Multiplier must be a positive finite decimal.", as_json=args.json)

    def preview_read(snapshot, db):
        from chancery.agents.models import canonical_model_id
        from chancery.state.modeb_schema import load_json
        from chancery.state.modeb_store import read_turn_config, read_usage_basis
        from chancery.usage.modeb import _ELIGIBLE, _evidence
        from chancery.usage.normalization import timestamp

        policy = admission_view(snapshot, db).document
        channels = policy.api_channels.get(provider)
        if channels is None or target_tag not in channels.profiles:
            return None, "unknown_channel_tag"
        prof = channels.profiles[target_tag]
        reg = read_channel_registry(db, provider)
        pricing = Pricing.for_state_root(root, preferences=policy.pricing)

        existing_claims = read_all_claims(db, provider)
        already_claimed: set[str] = set()
        for c in existing_claims:
            if c.get("bucket") != bucket:
                continue
            if isinstance(c.get("operation_ids"), list):
                already_claimed.update(str(x) for x in c["operation_ids"])
            else:
                return None, "already_claimed"

        rows = db.execute(
            f"""
            SELECT l.*, o.operation_id, o.provider, o.selection, b.turn_id, b.connection_id, b.config
            FROM usage_ledger l
            JOIN operation o ON o.id = l.op
            LEFT JOIN turn b ON b.op = o.id
            WHERE o.provider = ? AND l.kind = 'unit' AND l.state = 'settled' AND {_ELIGIBLE}
              AND json_extract(o.selection, '$.api_channel.tag') = ?
            """,
            (provider, bucket),
        ).fetchall()
        matched_rows = [r for r in rows if str(r["operation_id"]) not in already_claimed]
        eff_mult = mult_override if mult_override is not None else prof.multiplier
        current_cny = Decimal(0)
        projected_cny = Decimal(0)
        for r in matched_rows:
            parts = load_json(r["parts"])
            basis = read_usage_basis(r["basis"], parts, r["turn_id"], provider)
            ev_info = basis.get("evidence", {})
            config = read_turn_config(r["config"], r["selection"], r["operation_id"], r["connection_id"])
            ev = _evidence(r, provider, parts, ev_info, basis.get("legacy", {}), config)
            q_usd = ev.quote(pricing)
            base_usd = Decimal(str(q_usd.get("cost_usd") or q_usd.get("reported_cost_usd") or "0"))
            if prof.pricing_mode == "cny_per_official_usd":
                canon = canonical_model_id(ev.raw_model, provider) if ev.raw_model else None
                row_mult = (
                    mult_override if mult_override is not None
                    else prof.models.get(canon, prof.multiplier) if canon else prof.multiplier
                )
                if row_mult is not None:
                    projected_cny += product(base_usd, row_mult)
            elif prof.pricing_mode == "official_cny_table":
                cny_q = pricing.price_official_cny(
                    provider, ev.raw_model, timestamp(ev.occurred_us), ev.parts, ev.dimensions,
                    time_basis=ev.time_basis, issues=ev.issues,
                )
                if cny_q.get("cost_cny") is not None:
                    projected_cny += Decimal(cny_q["cost_cny"])
            else:
                projected_cny += product(base_usd, pricing.preferences.fx.usd_to_cny)
        return {
            "provider": provider,
            "bucket": bucket,
            "target_tag": target_tag,
            "target_kind": prof.kind,
            "target_pricing_mode": prof.pricing_mode,
            "effective_multiplier": format(eff_mult, "f") if eff_mult is not None else None,
            "generation": reg.generation,
            "matched_units": len(matched_rows),
            "current_booked_cny": format(current_cny, "f"),
            "projected_cny": format(projected_cny, "f"),
            "delta_cny": format(projected_cny - current_cny, "f"),
            "changes_active_channel": False,
            "applied": False,
        }, None

    try:
        preview, err = inspect_policy_state(root, preview_read)
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)
    if err:
        return _fail(err, f"Cannot preview claim: {err}", as_json=args.json)

    if not args.apply:
        if args.json:
            print(dumps(preview))
        else:
            print(
                f"PREVIEW claim {provider} {bucket} -> {target_tag} "
                f"(units={preview['matched_units']}, projected=CNY {preview['projected_cny']}, "
                f"delta=CNY {preview['delta_cny']}, gen={preview['generation']}; active channel unchanged)"
            )
            print("Pass --apply --expected-generation <n> to persist immutable claim.")
        return 0

    try:
        with closing(open_state(root)) as state:
            with policy_read(state) as (snapshot, db):
                policy = admission_view(snapshot, db).document
            pricing = Pricing.for_state_root(root, preferences=policy.pricing)
            with state.write(notify=False) as tx:
                claim, err = record_durable_claim(
                    tx, policy, provider, bucket, target_tag,
                    multiplier_override=mult_override,
                    expected_generation=args.expected_generation,
                    pricing=pricing,
                )
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)
    if err:
        return _fail(err, f"Failed to persist claim: {err}", as_json=args.json)
    out = {**preview, "applied": True, "claim_digest": claim["digest"], "generation": claim["generation"]}
    if args.json:
        print(dumps(out))
    else:
        print(
            f"CLAIMED {provider} {bucket} -> {target_tag}  digest={claim['digest'][:12]}  "
            f"gen={claim['generation']}  (active channel unchanged)"
        )
    return 0


def _cmd_reconcile(args) -> int:
    """Read-only diagnostic of open cash holds & missing-log ungrounded operations."""
    root = _require_state(args.state_dir)
    provider = args.provider
    days = max(1, min(int(args.days), 365))

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        pricing = Pricing.for_state_root(root, preferences=policy.pricing)
        now = datetime.now(UTC)
        since_us = utc_microseconds(now - timedelta(days=days))
        until_us = utc_microseconds(now)
        reg = read_channel_registry(db, provider)
        journal = read_cash_journal(db, provider)
        exp = summarize_cash_exposure(db, provider, currency="CNY", pricing=pricing, policy=policy)
        usage = policy_usage(db, policy, now, providers=(provider,), state_root=root)

        op_grounded: dict[str, Decimal] = defaultdict(Decimal)
        op_gaps: dict[str, list[dict]] = defaultdict(list)
        for _stamp, quote, _windows in provider_cost_rows(
            db, provider, pricing, since_us, until_us, detailed=True, policy=policy,
        ):
            if not isinstance(quote, dict):
                continue
            op_id = quote.get("op_id")
            if not op_id:
                continue
            is_gap = quote.get("gap_kind") is not None or (
                quote.get("cash_cost_cny") is None and quote.get("cost_usd") is None
            )
            if is_gap:
                op_gaps[op_id].append(quote)
            else:
                if quote.get("cash_cost_cny") is not None:
                    amt = Decimal(str(quote["cash_cost_cny"]))
                elif quote.get("cost_usd") is not None:
                    amt = product(Decimal(str(quote["cost_usd"])), pricing.preferences.fx.usd_to_cny)
                else:
                    amt = Decimal(0)
                op_grounded[op_id] += amt

        by_model_cny, all_cny, _, _ = collect_completed_grounded_op_stats(
            db, provider, pricing, now, policy=policy, lookback_days=max(days, 90),
        )
        hist_mean = (sum(all_cny, Decimal(0)) / Decimal(len(all_cny))) if all_cny else None

        ungrounded_ops = []
        for op_id, glist in sorted(op_gaps.items()):
            active = any(bool(g.get("op_active")) for g in glist)
            grounded = op_grounded.get(op_id, Decimal(0))
            if grounded > 0 or active:
                continue
            reasons = sorted({str(reason) for g in glist for reason in (g.get("unknown_limits") or ())})
            est_cny, est_basis = estimate_ungrounded_operation_cash(
                db, provider, op_id, "CNY", pricing, policy, by_model=by_model_cny, all_ops=all_cny,
            )
            ungrounded_ops.append({
                "operation_id": op_id,
                "gap_rows": len(glist),
                "reasons": reasons,
                "estimated_cny": format(est_cny, "f"),
                "estimation_basis": est_basis,
            })

        holds = []
        for op_id, h in sorted(journal.holds.items()):
            exists, complete = (
                is_operation_monetarily_complete(db, h.op_pk) if h.op_pk is not None else (False, False)
            )
            holds.append({
                "operation_id": op_id,
                "channel_tag": h.channel_tag,
                "state": h.state,
                "cash_p90_cny": format(h.cash_p90_cny, "f") if h.cash_p90_cny is not None else None,
                "cash_p90_usd": format(h.cash_p90_usd, "f") if h.cash_p90_usd is not None else None,
                "exists": exists,
                "monetarily_complete": complete,
            })

        return {
            "provider": provider,
            "days": days,
            "generation": reg.generation,
            "grounded_op_count": len(op_grounded),
            "historical_op_mean_cny": format(hist_mean, "f") if hist_mean is not None else None,
            "ungrounded_op_count": len(ungrounded_ops),
            "ungrounded_operations": ungrounded_ops,
            "cash_holds": holds,
            "exposure_summary": {
                "currency": "CNY",
                "reserved_amount": format(exp.reserved_amount, "f"),
                "unresolved_amount": format(exp.unresolved_amount, "f"),
                "live_hold_count": exp.live_hold_count,
                "unresolved_count": exp.unresolved_count,
                "capacity_saturated": exp.capacity_saturated,
            },
            "cost_budget": (usage.get(provider) or {}).get("cost_budget"),
        }

    try:
        out = inspect_policy_state(root, read)
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)

    if args.json:
        print(dumps(out))
        return 0
    print(
        f"{provider} reconcile ({days}d): grounded_ops={out['grounded_op_count']}, "
        f"ungrounded_ops={out['ungrounded_op_count']}, "
        f"open_holds={len(out['cash_holds'])} (gen={out['generation']})"
    )
    if out["historical_op_mean_cny"]:
        print(f"  historical_op_mean_cny = CNY {out['historical_op_mean_cny']}")
    for u in out["ungrounded_operations"]:
        print(f"  ungrounded op={u['operation_id']}  gaps={u['gap_rows']}  reasons={','.join(u['reasons'])}  est=CNY {u['estimated_cny'] or '-'}")
    for h in out["cash_holds"]:
        print(f"  hold op={h['operation_id']}  state={h['state']}  ch={h['channel_tag']}  p90_cny={h['cash_p90_cny']}  complete={h['monetarily_complete']}")
    return 0


def _cmd_resolve_exposure(args) -> int:
    root = _require_state(args.state_dir)
    provider = args.provider
    op_id = args.operation_id
    reason = args.reason.strip()
    if not reason:
        return _fail("invalid_reason", "Provide a non-empty audit reason.", as_json=args.json)
    if args.apply and args.expected_generation is None:
        return _fail(
            "missing_expected_generation",
            "Pass --expected-generation <n> with --apply to confirm exposure write-off.",
            as_json=args.json,
        )

    def preview_read(snapshot, db):
        reg = read_channel_registry(db, provider)
        journal = read_cash_journal(db, provider)
        hold = journal.holds.get(op_id)
        if hold is None:
            return None, "exposure_not_found"
        return {
            "provider": provider,
            "operation_id": op_id,
            "state": hold.state,
            "channel_tag": hold.channel_tag,
            "cash_p90_cny": format(hold.cash_p90_cny, "f") if hold.cash_p90_cny is not None else None,
            "cash_p90_usd": format(hold.cash_p90_usd, "f") if hold.cash_p90_usd is not None else None,
            "generation": reg.generation,
            "reason": reason,
            "applied": False,
        }, None

    try:
        preview, err = inspect_policy_state(root, preview_read)
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)
    if err:
        return _fail(err, f"No active cash hold found for operation {op_id}.", as_json=args.json)

    if not args.apply:
        if args.json:
            print(dumps(preview))
        else:
            print(f"PREVIEW resolve-exposure {provider} {op_id} (state={preview['state']}, p90_cny={preview['cash_p90_cny']}, gen={preview['generation']})")
            print("Pass --apply --expected-generation <n> to confirm write-off.")
        return 0

    try:
        with closing(open_state(root)) as state:
            with state.write(notify=False) as tx:
                reg = read_channel_registry(tx._db, provider)
                if args.expected_generation is not None and reg.generation != args.expected_generation:
                    return _fail(
                        "stale_generation",
                        "Channel generation changed; re-preview before resolving exposure.",
                        as_json=args.json, current_generation=reg.generation,
                    )
                ok, err = resolve_cash_exposure_manually(tx, provider, op_id, reason=reason)
                if not ok:
                    return _fail(err or "exposure_not_found", f"Could not resolve exposure: {err}", as_json=args.json)
    except (ToolError, StateError, sqlite3.Error) as exc:
        return _fail("state_unavailable", str(exc), as_json=args.json)

    out = {**preview, "applied": True}
    if args.json:
        print(dumps(out))
    else:
        print(f"RESOLVED {provider} {op_id}  reason={reason}")
    return 0


def register(subparsers):
    parser = subparsers.add_parser("channel", help="inspect and bind PAYG API channels, claims and cash exposure")
    sub = parser.add_subparsers(dest="channel_command", required=True)

    list_cmd = sub.add_parser("list", help="list declared API channels, active CC Switch tracking, and cash exposure")
    list_cmd.add_argument("--state-dir", required=True)
    list_cmd.add_argument("--provider", choices=EXECUTOR_PROVIDERS)
    list_cmd.add_argument("--json", action="store_true")
    list_cmd.set_defaults(handler=_cmd_list)

    detect_cmd = sub.add_parser("detect", help="probe current CC Switch and non-secret endpoint observations")
    detect_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    detect_cmd.add_argument("--state-dir", required=True)
    detect_cmd.add_argument("--json", action="store_true")
    detect_cmd.set_defaults(handler=_cmd_detect)

    bind_cmd = sub.add_parser("bind", help="map the current CC Switch card or endpoint fingerprint to a channel profile")
    bind_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    bind_cmd.add_argument("tag")
    bind_cmd.add_argument("--state-dir", required=True)
    bind_cmd.add_argument("--source", choices=("cc_switch", "endpoint", "native_provider"))
    bind_cmd.add_argument("--fingerprint")
    bind_cmd.add_argument("--route-id")
    bind_cmd.add_argument("--expected-generation", type=int)
    bind_cmd.add_argument("--expected-card-short-id")
    bind_cmd.add_argument("--expected-binding-generation", type=int)
    bind_cmd.add_argument("--json", action="store_true")
    bind_cmd.set_defaults(handler=_cmd_bind)

    use_cmd = sub.add_parser("use", help="manually select active channel profile (fallback when not using CC Switch)")
    use_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    use_cmd.add_argument("tag")
    use_cmd.add_argument("--state-dir", required=True)
    use_cmd.add_argument("--route-id")
    use_cmd.add_argument("--expected-generation", type=int)
    use_cmd.add_argument("--json", action="store_true")
    use_cmd.set_defaults(handler=_cmd_use)

    claim_cmd = sub.add_parser("claim", help="preview or apply an immutable claim for quarantined historical usage")
    claim_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    claim_cmd.add_argument("bucket")
    claim_cmd.add_argument("target_tag")
    claim_cmd.add_argument("--state-dir", required=True)
    claim_cmd.add_argument("--multiplier")
    claim_cmd.add_argument("--expected-generation", type=int)
    claim_cmd.add_argument("--apply", action="store_true")
    claim_cmd.add_argument("--json", action="store_true")
    claim_cmd.set_defaults(handler=_cmd_claim)

    rec_cmd = sub.add_parser("reconcile", help="inspect ungrounded missing-log ops and live cash holds (read-only)")
    rec_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    rec_cmd.add_argument("--state-dir", required=True)
    rec_cmd.add_argument("--days", type=int, default=31)
    rec_cmd.add_argument("--json", action="store_true")
    rec_cmd.set_defaults(handler=_cmd_reconcile)

    res_cmd = sub.add_parser("resolve-exposure", help="audited manual write-off for an orphaned cash hold")
    res_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    res_cmd.add_argument("operation_id")
    res_cmd.add_argument("--state-dir", required=True)
    res_cmd.add_argument("--reason", required=True)
    res_cmd.add_argument("--expected-generation", type=int)
    res_cmd.add_argument("--apply", action="store_true")
    res_cmd.add_argument("--json", action="store_true")
    res_cmd.set_defaults(handler=_cmd_resolve_exposure)
