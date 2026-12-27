"""Query-only views of Mode B policy, route inventory and capacity."""

from contextlib import ExitStack, contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
import os
from urllib.parse import quote

from chancery.agents import (
    MODEB_INVENTORY_CONFIG, _cutoff, _effective_fields, _modeb_read_entry, _modeb_read_program, _modeb_read_settings,
    observation,
)
from chancery.agents.catalog import RouteEffectiveness
from chancery.agents.models import model_catalog_path
from chancery.agents.routes import program_file_identity
from chancery.common import ToolError, fingerprint
from chancery.policy.overrides import admission_view
from chancery.policy.store import PolicyFile, _modeb_publication_lock, _parsed_file
from chancery.state import _open_private
from chancery.state.modeb_projection import effective_fact, policy_capacity, turn_program
from chancery.state.modeb_schema import dump_json, load_json, read_meta
from chancery.state.modeb_store import read_turn_binding, read_turn_config

DELEGATE_SUCCESS_LIMIT = 128


class PolicyReader:
    """Reuse a parsed policy while keeping the file and publication snapshot paired."""

    def __init__(self):
        self._cached = None

    @contextmanager
    def read(self, state):
        with ExitStack() as scope:
            with _modeb_publication_lock(state.root):
                db = scope.enter_context(state.read())
                snapshot = self._snapshot(state.root / "policy.toml", db)
            # Only the permanent file is cached. Re-evaluate expiry on every read.
            yield admission_view(snapshot, db), db

    def _snapshot(self, path, db):
        catalog_path = model_catalog_path(path.parent)
        published = read_meta(db, "policy", "current")
        try:
            fd = _open_private(path, os.O_RDONLY)
        except FileNotFoundError:
            return _parsed_file(None, db)
        except (OSError, RuntimeError) as exc:
            raise ToolError("policy_unavailable", "policy.toml could not be read safely.", reason="policy_unreadable") from exc
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            key = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, published, catalog_path)
            cached = self._cached
            if cached is not None and key == cached[0]:
                return cached[1]
            try:
                data = stream.read()
            except OSError as exc:
                raise ToolError("policy_unavailable", "policy.toml could not be read safely.", reason="policy_unreadable") from exc
        modified = datetime.fromtimestamp(info.st_mtime, UTC).isoformat()
        snapshot = _parsed_file(PolicyFile(data, sha256(data).hexdigest(), modified), db)
        if catalog_path is not None:
            snapshot = replace(snapshot, catalog_path=catalog_path)
        self._cached = key, snapshot
        return snapshot


def _stamp(microseconds):
    return datetime.fromtimestamp(microseconds / 1_000_000, UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def capacity_view(state, db, policy, providers, caller):
    capacity = policy_capacity(state, db, policy, caller)
    if policy.concurrency is not None:
        return capacity.view(providers)
    return {key: capacity.totals[key] for key in ("limit", "active", "uncertain", "available")}


def entry_key(route):
    return "entry/" + quote(route.entry_id, safe="-._~")


def program_key(route):
    return "program/" + fingerprint([route.entry_id, route.path, program_file_identity(route.path) if route.path else None])


def program_observation(db, route):
    return read_meta(db, "inventory", program_key(route))


def read_agy_working_mode(state, *, session_id, home, workspace):
    with state.read() as db:
        row = db.execute("""
            SELECT o.operation_id,o.selection,b.*,b.owner_epoch AS turn_epoch,p.phase
            FROM task t JOIN operation o ON o.task=t.id JOIN turn b ON b.op=o.id
            JOIN action p ON p.op=o.id AND p.scope_key='prompt:'||o.id
            WHERE t.provider='agy' AND t.session_scope=? AND t.workspace=? AND b.native_scope=t.session_scope
              AND p.phase<>'not_sent'
            ORDER BY b.prompt_seq DESC LIMIT 1
        """, (dump_json(["agy", home, session_id]), workspace)).fetchone()
    if row is None or row["phase"] not in ("sent", "confirmed"):
        return None
    config = _turn_configuration(row)
    fact = effective_fact(row, config, "mode")
    if fact.get("source") == "acp_config_readback":
        mode = fact.get("value")
        return mode if isinstance(mode, str) and mode else None
    legacy = load_json(row["binding"]).get("legacy") or {}
    saved = (legacy.get("configuration_head") or {}).get("configuration") or {}
    if saved.get("session_id") != session_id or not isinstance(mode := saved.get("mode"), str) or not mode:
        return None
    options = saved.get("config_options")
    return mode if isinstance(options, list) and [item.get("currentValue") for item in options
                    if isinstance(item, dict) and item.get("id") == "mode"] == [mode] else None


def _successful_turns(db, family, route_id, connection_id):
    return db.execute("""
        SELECT o.operation_id,o.provider,o.selection,t.task_id,b.turn_id,b.connection_id,b.native_scope,
               b.native_turn,b.prompt_seq,b.binding,b.config,b.terminal_us,b.owner_epoch AS turn_epoch,
               a.connection_id AS caller_connection
        FROM operation o JOIN task t ON t.id=o.task JOIN turn b ON b.op=o.id
        LEFT JOIN action p ON p.op=o.id AND p.scope_key='prompt:'||o.id
        LEFT JOIN call_audit a ON a.op=o.id AND a.tool=o.kind AND a.invocation_id=coalesce(
            json_extract(p.intent,'$.invocation_id'),json_extract(p.intent,'$.legacy.invocation_id')
        )
        WHERE o.provider=? AND coalesce(json_extract(o.selection,'$.route_id'),json_extract(o.receipt,'$.route_id'),'default')=?
          AND o.business='succeeded' AND b.terminal_kind IN ('completed','native_stop')
          AND b.native_scope IS NOT NULL AND (o.provider<>'codex' OR b.native_turn IS NOT NULL)
          AND json_extract(b.attribution,'$.final')=1
          AND (?3 IS NULL OR a.connection_id=?3 OR a.connection_id IS NULL)
        ORDER BY b.terminal_us DESC,o.id DESC
    """, (family, route_id or "default", connection_id))


def _turn_configuration(row):
    return read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])


def _last_success(db, route, file_id, route_id, connection_id):
    for row in _successful_turns(db, route.family, route_id, connection_id):
        if connection_id is not None and row["caller_connection"] != connection_id:
            continue
        program = turn_program(row, _turn_configuration(row))
        if ((program.get("entry_id"), program.get("path")) == (route.entry_id, route.path)
                and program.get("identity") in (None, file_id)):
            return _stamp(row["terminal_us"])
    return None


def _observe_success(effectiveness, row, config, route, state_root_id):
    binding = read_turn_binding(row)
    ref = {key: row[key] for key in ("task_id", "operation_id", "turn_id")}
    evidence = {"state": "succeeded", "source": "mode_b_turn", "observed_at": _stamp(row["terminal_us"]), "ref": ref}
    actual = {}
    for name in ("model", "reasoning_effort", "service_tier"):
        fact = effective_fact(row, config, name)
        if (isinstance(fact.get("value"), str) and fact["value"]
                and isinstance(fact.get("source"), str) and fact["source"]
                and type(fact.get("observed_us")) is int
                and (name != "service_tier" or fact["source"] == "turn_context")):
            actual[name] = {**fact, "observed_at": _stamp(fact["observed_us"])}
    scope = {**ref, "state_root_id": state_root_id, "provider": route.family,
             "native_session_id": binding["session_id"], "prompt_rpc_id": binding.get("prompt_rpc_id"),
             "connection_id": row["connection_id"], "owner_epoch": row["turn_epoch"]}
    if route.family == "codex":
        scope["native_turn_id"] = load_json(row["native_turn"])

    def matches(fact):
        saved = fact.get("binding") or {}
        return all(saved.get(key) == value for key, value in scope.items())

    legacy, partial_tiers = _effective_fields(config.get("effective") or {}, matches)
    effectiveness.observe(evidence, legacy | actual, partial_tiers)


def _catalog_effectiveness(rows, route, expected_program, connection_id, state_root_id, *, complete=True):
    effectiveness = RouteEffectiveness(complete=complete, program=expected_program)
    for row in rows:
        if row["turn_id"] is None:
            continue
        config = _turn_configuration(row)
        program = turn_program(row, config)
        observed_program = tuple(program.get(key) for key in ("path", "mode", "identity"))
        if (program.get("entry_id") not in (None, route.entry_id)
                or any(saved is not None and saved != expected
                       for saved, expected in zip(observed_program, expected_program, strict=True))):
            continue
        if (row["caller_connection"] != connection_id or observed_program != expected_program
                or program.get("entry_id") is None):
            effectiveness.complete = False
            continue
        _observe_success(effectiveness, row, config, route, state_root_id)
    return effectiveness


def read_catalog_effectiveness(db, route, observation, *, connection_id, route_id, state_root_id):
    if connection_id is None or not observation.program_identity:
        return RouteEffectiveness(complete=False)
    rows = _successful_turns(db, route.family, route_id, connection_id)
    return _catalog_effectiveness(rows, route, observation.program, connection_id, state_root_id)


def delegate_success_index(db):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE type='index' AND name='delegate_call_origin'").fetchone() is not None


def read_delegate_effectiveness(db, route, program, *, connection_id, route_id, state_root_id):
    if connection_id is None or not program or not program[2]:
        return None
    # Bound the index walk before decoding any turn records. Keep the origin
    # invocation proof even when the native controller has its own connection ID.
    rows = db.execute("""
        WITH origin AS MATERIALIZED (
            SELECT invocation_id,connection_id,op,tool FROM call_audit INDEXED BY delegate_call_origin
            WHERE connection_id=?1 AND provider=?2 AND op IS NOT NULL AND tool IN ('dispatch','followup')
            ORDER BY op DESC,invocation_id LIMIT ?4
        )
        SELECT o.operation_id,o.provider,o.selection,t.task_id,b.turn_id,b.connection_id,b.native_scope,
               b.native_turn,b.prompt_seq,b.binding,b.config,b.terminal_us,b.owner_epoch AS turn_epoch,
               a.connection_id AS caller_connection
        FROM origin a
        LEFT JOIN operation o ON o.id=a.op AND o.kind=a.tool AND o.provider=?2 AND o.business='succeeded'
          AND coalesce(json_extract(o.selection,'$.route_id'),json_extract(o.receipt,'$.route_id'),'default')=?3
        LEFT JOIN task t ON t.id=o.task
        LEFT JOIN action p ON p.op=o.id AND p.scope_key='prompt:'||o.id
          AND a.invocation_id=coalesce(json_extract(p.intent,'$.invocation_id'),json_extract(p.intent,'$.legacy.invocation_id'))
        LEFT JOIN turn b ON b.op=p.op AND b.terminal_kind IN ('completed','native_stop')
          AND b.native_scope IS NOT NULL AND (o.provider<>'codex' OR b.native_turn IS NOT NULL)
          AND json_extract(b.attribution,'$.final')=1
        ORDER BY a.op DESC,a.invocation_id
    """, (connection_id, route.family, route_id or "default", DELEGATE_SUCCESS_LIMIT + 1)).fetchall()
    return _catalog_effectiveness(rows[:DELEGATE_SUCCESS_LIMIT], route, program, connection_id, state_root_id,
                                  complete=len(rows) <= DELEGATE_SUCCESS_LIMIT)


def inventory(db, routes, *, include_success=True, success_connection=None, route_id=None):
    cutoff = _cutoff()
    stored = read_meta(db, "inventory", MODEB_INVENTORY_CONFIG)
    settings = _modeb_read_settings(stored)
    success_source = "bound_native" if success_connection is not None else "task_records"
    entries = []
    for route in routes.values():
        saved = read_meta(db, "inventory", entry_key(route))
        if saved is None:
            continue
        identity = {"entry_id": route.entry_id, "family": route.family, "home": route.home, "profile": route.profile,
                    "role": "caller_only" if route.family == "claude" else "callee"}
        entry = _modeb_read_entry(saved, identity, settings)
        entry["programs"] = []
        if (program := program_observation(db, route)) is not None:
            latest = (_last_success(db, route, program_file_identity(route.path), route_id, success_connection)
                      if include_success and route.path is not None else None)
            success = observation(latest or "unknown", success_source, latest)
            entry["programs"].append(_modeb_read_program(program, route.path, cutoff, success))
        entries.append(entry)
    from chancery.agents.notes import filter_inventory_notes

    filter_inventory_notes(db, settings, entries)
    return {"entries": entries, "settings": settings} if entries or stored is not None else None


def cli_alerts(db, service, policy, providers, *, model=None, catalog_path=None):
    """Only a single live native session signal can identify this CLI's lead."""
    from chancery.agents.quota_alerts import lead, pools
    from chancery.hosts.codex_wait import uuid
    from chancery.hosts.watch_identity import collect_identity
    from chancery.native.env import is_callee_subprocess
    from .identity import CallerIdentity

    result = {}
    hosts = [h for h in ("kimi", "dsh", "agy") if collect_identity(h, os.environ).session_id]
    if uuid(os.environ.get("CODEX_THREAD_ID")):
        hosts.append("codex")
    if len(hosts) == 1 and not is_callee_subprocess():
        result["lead_quota_alert"] = lead(service, policy, db, CallerIdentity(hosts[0], "session"),
                                          model=model, catalog_path=catalog_path)
    result["quota_alerts"] = pools(service, policy, db, providers)
    return result


def quota_projections(db, service, policy, reports, usage, *, catalog_path=None, providers=None, blocked=None,
                      slots=None, pricing=None, cc_snap=None):
    """Use the already authorized read cut. Never discover routes from stored history."""
    from chancery.agents import api_channels, provider_bindings, subscription_tags, subscriptions
    from chancery.agents.quota import NATIVE_SOURCES
    from chancery.common import utc_microseconds
    from chancery.policy import gate
    from chancery.usage import capacity
    from chancery.usage.economics_cli import evaluate_pacing_and_ranking, read_backtest_passed_tags
    from chancery.usage.evidence import iter_usage_evidence
    from chancery.usage.pricing import Pricing
    from chancery.usage.quota_economics import _read_operation_intervals

    now = service.utc_clock()
    route = service.binding.route_id
    blocked = dict(blocked or {})
    if slots is None and db is not None and service.state is not None:
        slots = capacity_view(service.state, db, policy, reports, None)
    histories, routes, native = {}, {}, {}
    for provider, report in reports.items():
        if not service.allowed(policy, provider):
            continue
        if slots and (slots.get("available") == 0 or
                      not slots.get("providers", {}).get(provider, {}).get("eligible_now", True)):
            blocked.setdefault(provider, "capacity_reached")
        native[provider] = gate.native_quota(service, provider, report, policy=policy, db=db)
        routes[provider, route] = native[provider]
        if provider not in NATIVE_SOURCES:
            continue
        histories[provider, route] = service.projection_history(provider, native[provider], policy, db, now)
    candidate_providers = tuple(reports) if providers is None else providers
    allowed_providers = [p for p in candidate_providers if service.allowed(policy, p)]
    if cc_snap is None:
        cc_snap = provider_bindings.probe_live_cc_switch(db)
    active_tags = subscription_tags.active_tag_map(
        db, providers=allowed_providers, include_quarantined=True, route_id=route,
        policy=policy, cc_snapshot=cc_snap,
    )
    inventory = subscriptions.resources(policy, routes, histories, providers=providers, active_tags=active_tags)
    rows, excluded = capacity.calibration(db, inventory, histories, native, route, now, catalog_path=catalog_path)
    tag_view = subscription_tags.project_subscription_tags(
        db, policy, providers=allowed_providers, now_us=utc_microseconds(now), route_id=route,
        cc_snapshot=cc_snap,
    )
    if pricing is None:
        state_root = getattr(service.state, "root", None) if service.state is not None else None
        if state_root is None and getattr(service, "_cache_target", None):
            state_root = service._cache_target[0]
        pricing = (
            Pricing.for_state_root(state_root, preferences=policy.pricing)
            if state_root is not None else Pricing(preferences=policy.pricing)
        )
    passed_tags = read_backtest_passed_tags(db, allowed_providers)
    shared_evidence = None
    sub_evidence = None
    shared_intervals = None
    if db is not None and allowed_providers:
        now_us = utc_microseconds(now)
        since_us = now_us - 28 * 86400 * 1_000_000
        all_units, all_gaps = iter_usage_evidence(
            db, pricing, policy=policy, providers=allowed_providers, since_us=since_us, until_us=now_us,
        )
        shared_evidence = (all_units, all_gaps)
        native_scope = tuple(p for p in allowed_providers if p in NATIVE_SOURCES)
        native_set = set(native_scope)
        sub_evidence = (
            [u for u in all_units if u.provider in native_set and u.billing_model == "subscription"],
            [g for g in all_gaps if g.provider in native_set and g.billing_model == "subscription"],
        )
        shared_intervals = (
            _read_operation_intervals(db, policy, native_scope, since_us, now_us, catalog_path=catalog_path)
            if native_scope else []
        )
    econ_view = (
        capacity.subscription_economics(
            db, policy, pricing,
            providers=allowed_providers, now=now,
            catalog_path=catalog_path, backtest_passed_tags=passed_tags,
            precomputed_evidence=sub_evidence,
            precomputed_op_intervals=shared_intervals,
        )
        if db is not None else {
            "schema": "agent-chancery-quota-economics/v1",
            "as_of": now.isoformat().replace("+00:00", "Z"),
            "display_currency": pricing.preferences.display_currency,
            "subscriptions": [],
        }
    )
    pacing_res = evaluate_pacing_and_ranking(
        db, policy, pricing, native, usage,
        providers=allowed_providers, now=now, binding=service.binding,
        catalog_path=catalog_path, blocked=blocked,
        precomputed_evidence=shared_evidence,
        precomputed_op_intervals=shared_intervals,
        cc_snapshot=cc_snap,
    )
    payg_extra = [
        p for p in allowed_providers
        if provider_bindings.resolve_provider_binding(
            db, policy, p, route_id=route, cc_snapshot=cc_snap, pricing=pricing, quota_report=native.get(p),
        ).billing_model == "payg"
    ]
    api_ch_view = api_channels.channel_projection(
        db, policy, providers=allowed_providers, extra_providers=payg_extra, pricing=pricing, probe_cc_switch=True,
    )
    bindings_view = provider_bindings.project_provider_bindings(
        db, policy, providers=allowed_providers, cc_snapshot=cc_snap,
        include_local_labels=False, route_id=route, quota_reports=native,
        api_channels_view=api_ch_view, pricing=pricing,
    )
    for provider, binding in bindings_view.items():
        if binding["needs_identity_reconciliation"] and provider in tag_view:
            tags = tag_view[provider]
            tags.update(active_tag=None, active_display_name=None, quarantined=False)
            for item in (*tags["tags"], *tags["untagged_buckets"]):
                item["active"] = False
        if binding["conflict_reason"]:
            blocked.setdefault(provider, binding["conflict_reason"])
        elif binding["billing_model"] == "payg" and not binding["multiplier_confirmed"]:
            blocked.setdefault(provider, "channel_multiplier_required")
    return {"resources": inventory, "capacity_calibration": rows,
            **({"capacity_excluded": excluded} if excluded else {}),
            "allocation_recommendations": capacity.recommendations(
                policy, service.binding, native, inventory, usage, now, catalog_path=catalog_path, blocked=blocked),
            "subscription_tags": tag_view,
            "subscription_economics": econ_view,
            "pacing": pacing_res["pacing"],
            "spillover_active": pacing_res["spillover_active"],
            "provider_bindings": bindings_view,
            **({"api_channels": api_ch_view} if api_ch_view else {})}
