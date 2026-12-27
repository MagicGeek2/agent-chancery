"""One-shot Mode B dashboard. Only explicitly requested quota probes use native services."""

from datetime import UTC, datetime
import argparse
import json
import logging
from pathlib import Path
import sqlite3
from types import SimpleNamespace

from chancery.agents import _modeb_stamp
from chancery.agents.api_channels import channel_projection
from chancery.agents.provider_bindings import (
    probe_live_cc_switch,
    project_provider_bindings,
    recover_abandoned_binding_transitions,
    resolve_provider_binding,
)
from chancery.agents.quota import NATIVE_SOURCES
from chancery.agents.quota_service import QuotaService
from chancery.agents.routes import path_failure, resolve_routes
from chancery.api.compact import compact_control_payload, dumps_compact
from chancery.api.halt_gate import evaluate_health
from chancery.api.modeb_info import program_key, quota_projections
from chancery.cli import add_route_options
from chancery.codex_permissions import PERMISSION_PAIRS
from chancery.common import ToolError, dumps, utc_microseconds
from chancery.feedback.observations import pending
from chancery.native.env import clean_child_env
from chancery.policy.overrides import admission_view, rule_text
from chancery.policy.presentation import policy_report
from chancery.policy.selection import RouteBinding
from chancery.policy.store import inspect_policy_state
from chancery.state.modeb_schema import read_identity, read_meta
from chancery.tasks.delegation_state import project_sessions_and_delegations
from chancery.tasks.ps import modeb_activity
from chancery.usage.budget import cost_lines, policy_usage
from chancery.usage.pricing import Pricing
from chancery.usage.task_summary import task_summary


CONTROL_CAPABILITIES = {
    "cny_native_budget": True,
    "api_channels": True,
    "cc_switch_channel_tracking": True,
    "channel_claims": True,
    "ungrounded_gap_estimation": True,
    "dynamic_provider_bindings": True,
    "private_local_labels": True,
}


def close_task(root, task_id, *, local_only=False, options=None):
    """Close only the current, finished delegation under the task writer lock."""
    from chancery.state.classify import MODEB_FORMAT, classify_root
    from chancery.state.modeb_locks import LeaseIdentity
    from chancery.state.modeb_projection import ref_for, select_operation
    from chancery.state.modeb_schema import load_json
    from chancery.state.modeb_store import ModeBState
    from chancery.tasks.delegation_state import record_close, session_link

    classification = classify_root(root)
    if classification.kind != MODEB_FORMAT:
        raise ToolError("state_unavailable", classification.reason or "Choose an existing Chancery state root.")
    from chancery.tasks import codex_hygiene

    with ModeBState.open(root) as state:
        with state.write(task=task_id) as tx:
            row = select_operation(tx._db, task_id)
            head = load_json(row["head"])
            if row["active"]:
                raise ToolError("task_in_flight", "Wait for the active operation to finish.", task_id=task_id)
            if not head.get("closed") and head.get("lease") is not None and state.active_lease_matches(
                    "task", task_id, LeaseIdentity(**head["lease"]), owner_id=row["owner_id"], claim_id=head.get("claim_id")):
                raise ToolError("owner_conflict", "Close through the original owner.", task_id=task_id)
            from chancery.state.modeb_store import has_unconfirmed_native_session

            link = session_link(row)
            detach = local_only or link.origin != "chancery_created" or link.state == "taken_over"
            if row["provider"] in ("dsh", "grok") and has_unconfirmed_native_session(row) and not detach and not head.get("closed"):
                raise ToolError("native_close_required", "Use MCP close or --local-only to detach.")
            codex = row["provider"] == "codex"
            if codex:
                detach = codex_hygiene.detach_on_close(tx, row, local_only=local_only)
            effect = record_close(tx, row, local_only=detach)
            changed = tx.close_local(ref_for(row), provider_unavailable=detach or bool(head.get("closed")))
        visibility = {}
        if codex:
            if changed and not detach:
                codex_hygiene.archive(state, task_id, "close", options=options)
            with state.read() as db:
                visibility = codex_hygiene.close_fields(select_operation(db, task_id))
        return {"task_id": task_id, "task_closed": True, "replayed": not changed,
                "native_session_closed": False, **visibility, "close_effect": effect}


def _programs(db, routes):
    saved = {tuple(row) for row in db.execute("""
        SELECT json_extract(value,'$.entry_id'),json_extract(value,'$.settings.path')
        FROM state_meta WHERE ns='inventory' AND k GLOB 'program/*'
    """)}
    result = {}
    for name, route in routes.items():
        failure = path_failure(route.path)
        record = None
        if not failure and (route.entry_id, route.path) in saved:
            record = read_meta(db, "inventory", program_key(route))
            if record is None:
                failure = "identity_changed"
        result[name] = {
            "status": record["status"] if record else failure or "unobserved",
            "version": record["settings"].get("version") if record else None,
            "observed_at": _modeb_stamp(record["observed_us"]) if record else None,
            "source": record["source"] if record else None,
        }
    return result


def _project(db, root, snapshot, now, routes, binding, *, pricing=None, cc_snap=None, delegation_limit=None):
    policy = snapshot.document
    pricing = pricing if pricing is not None else Pricing.for_state_root(root, preferences=policy.pricing)
    active = modeb_activity(db, root, SimpleNamespace(all=False, provider=None, limit=None), None, policy, now,
                            include_pools=True)
    tasks = [{key: task[key] for key in ("task_id", "operation_id", "provider", "state", "attention",
                                        "elapsed_seconds", "slot_state", "delegation") if key in task}
             for task in active["tasks"]]
    usage = policy_usage(db, policy, now, state_root=root, pricing=pricing)
    summary = policy_report(snapshot, binding=binding, view="summary")
    summary.pop("detail_read", None)
    for name, permission in summary["permissions"].items():
        permission["default"] = policy.permissions[name].default
    summary["capabilities"] = policy.capabilities.report()
    summary["budgets"] = summary["delegation"]["budget"]
    summary.setdefault("active_overrides", [])
    health, halt_snapshot = evaluate_health(db)
    lineage = project_sessions_and_delegations(
        db, limit=delegation_limit, include_summary=delegation_limit is not None,
    )
    cc_snap = cc_snap if cc_snap is not None else probe_live_cc_switch(db)
    payg_extra = [
        p for p in policy.permissions
        if resolve_provider_binding(db, policy, p, route_id=binding.route_id, cc_snapshot=cc_snap, pricing=pricing).billing_model == "payg"
    ]
    api_channels_view = channel_projection(db, policy, extra_providers=payg_extra, pricing=pricing, probe_cc_switch=True)
    extra_lineage = {}
    if delegation_limit is not None:
        extra_lineage = {
            "sessions_count": lineage["sessions_count"],
            "delegations_total": lineage["delegations_total"],
            "delegations_truncated": lineage["delegations_truncated"],
            "delegation_counts": lineage["delegation_counts"],
        }
    return {
        "contract_version": "control-plane/1", "control_capabilities": dict(CONTROL_CAPABILITIES),
        "health": health,
        "sessions": lineage["sessions"], "delegations": lineage["delegations"], **extra_lineage,
        "halt_snapshot": halt_snapshot,
        "state_root_id": read_identity(db).state_root_id, "as_of": now.isoformat(),
        "route_id": binding.route_id, "policy": summary, "slots": active["slots"], "tasks": tasks,
        "waiting_for_approval": sum(task["attention"] == "waiting_for_approval" for task in tasks),
        "recent_usage": usage, "api_channels": api_channels_view,
        "pricing": policy.pricing.public(), "programs": _programs(db, routes),
    }


def _recover_abandoned_binding_fences(root: Path, generation) -> None:
    """Safely recover unlocked, abandoned binding transition markers on explicit refresh.

    Passive ``chancery control`` stays strictly read-only. Explicit ``--refresh-quota``
    invocations call this helper so orphaned crash markers can heal even when no MCP
    server is running, without touching markers held by a live writer or skipping ABA
    generation bumps.
    """
    from chancery.providers import EXECUTOR_PROVIDERS
    from chancery.state import StateError, is_terminal_state_error
    from chancery.state.modeb_locks import _binding_marker, _generation_tag
    from chancery.state.modeb_store import ModeBState

    locks_dir = root / "locks"
    tag = _generation_tag(generation)
    if not any(_binding_marker(locks_dir, tag, provider).exists() for provider in EXECUTOR_PROVIDERS):
        return
    try:
        with ModeBState.open(root, timeout=1.0, expected_generation=generation) as state:
            recover_abandoned_binding_transitions(state)
    except StateError as exc:
        if not is_terminal_state_error(exc):
            logging.getLogger(__name__).warning("Skipping abandoned binding fence recovery: %s", exc)
    except (OSError, sqlite3.Error, ValueError) as exc:
        logging.getLogger(__name__).warning("Skipping abandoned binding fence recovery: %s", exc)


def _observe(report, service, policy, refresh):
    from chancery.agents.probe import probe_replacement

    # Routes come from this invocation, never from paths stored in the database.
    # No subprocess runs inside the read transaction or the publication lock.
    for name, item in report["programs"].items():
        if item["status"] != "identity_changed":
            continue
        if name != "claude" and not service.allowed(policy, name):
            item["reason"] = "policy_restricted"
            continue
        if observed := probe_replacement(service.routes[name]):
            item.update(status=observed["probe"], version=observed["version"],
                        observed_at=observed["observed_at"], source=observed["source"])

    errors = {}
    names = [name for name in refresh if name != "all"]
    if "all" in refresh:
        names.extend(name for name in NATIVE_SOURCES if service.allowed(policy, name))
    for name, observation in service.refresh_many(policy, names).items():
        if isinstance(observation, ToolError):
            if observation.details.get("reason") == "cc_switch_payg_mode":
                continue
            errors[name] = observation.body()
        elif observation is not None and observation.snapshot is None and observation.reason == "cc_switch_payg_mode":
            continue
        elif observation is None or observation.snapshot is None:
            errors[name] = {"code": "quota_unobserved", "message": "No native quota snapshot was obtained.",
                            "reason": observation.reason if observation else "no_result"}
    if errors:
        report["refresh_errors"] = errors


def _native(report, service, policy, db, current, catalog_path, model=None, *,
            include_local_labels=False, pricing=None, cc_snap=None):
    native = {}
    for name in NATIVE_SOURCES:
        if service.allowed(policy, name) and service.allowed(current, name):
            item = service.read_snapshot(name, db=db, policy=current)
            if item["freshness"] == "unobserved" and item.get("reason") != "cc_switch_payg_mode":
                item["read"] = {"tool": "info", "arguments": {"section": "quota", "provider": name}}
            native[name] = item
        else:
            native[name] = {"freshness": "unobserved", "reason": "policy_restricted", "groups": []}
    shared = any(item.get("quota_scope") == "shared_modeb_cache" for item in native.values())
    report.update(native_quota=native, quota_scope="shared_modeb_cache" if shared else "this_cli_process")

    allowed = [p for p in current.permissions if service.allowed(policy, p) and service.allowed(current, p)]
    usage = report["recent_usage"]
    reports = {p: native[p] if p in native else service.read_snapshot(p, current.budget.get(p), usage.get(p), db=db)
               for p in allowed}
    from chancery.api.modeb_info import cli_alerts

    report.update(cli_alerts(db, service, current, allowed, model=model, catalog_path=catalog_path))
    blocked = {name: "policy_changed" for name in allowed if current != policy}
    cc_snap = cc_snap if cc_snap is not None else probe_live_cc_switch(db)
    if pricing is None:
        cache_root = service._cache_target[0] if getattr(service, "_cache_target", None) else None
        pricing = Pricing.for_state_root(cache_root, preferences=current.pricing) if cache_root else Pricing(preferences=current.pricing)
    report.update(quota_projections(db, service, current, reports, usage, catalog_path=catalog_path,
                                    blocked=blocked, slots=report["slots"], pricing=pricing, cc_snap=cc_snap))
    bindings_view = project_provider_bindings(
        db,
        current,
        providers=allowed,
        cc_snapshot=cc_snap,
        include_local_labels=include_local_labels,
        route_id=report.get("route_id"),
        quota_reports=reports,
        api_channels_view=report.get("api_channels"),
        env=service.env,
        pricing=pricing,
    )
    report["provider_bindings"] = bindings_view
    if include_local_labels and isinstance(report.get("subscription_tags"), dict):
        for prov, binfo in bindings_view.items():
            tinfo = report["subscription_tags"].get(prov)
            if isinstance(tinfo, dict) and binfo.get("display_name") and not tinfo.get("active_display_name"):
                tinfo["active_display_name"] = binfo["display_name"]


def render(report):
    policy, slots = report["policy"], report["slots"]
    yield f"{report['as_of']}  Policy {policy['revision']} ({policy['source']})"
    if report["route_id"] is not None:
        yield "Route " + json.dumps(report["route_id"], ensure_ascii=False)
    yield from map(rule_text, policy.get("active_overrides", ()))
    for key in ("allow", "deny"):
        rules = policy["delegation"][key]
        if rules or key == "allow" and rules == []:
            yield f"Effective {key} " + json.dumps(rules, ensure_ascii=False)
    limit = slots["limit"] if slots["limit"] is not None else "unlimited"
    yield (f"Active {slots['active']}/{limit}, uncertain {slots['uncertain']}, "
           f"waiting for approval {report['waiting_for_approval']}")
    if "max_open" in slots:
        yield f"Open {slots['open']}/{slots['max_open'] or 'unlimited'}, waiting {slots['waiting']}"
    for name, permission in policy["permissions"].items():
        pool = slots["providers"][name]
        program = report["programs"].get(name, {"status": "route_not_configured", "version": None})
        effective = permission["effective"]
        default = effective.get("default") or effective.get("reason") or "unavailable"
        cap = pool["limit"] if pool["limit"] is not None else "shared"
        yield (f"{name}  permission={default}  active={pool['active']}/{cap}  "
               f"version={program['version'] or '-'} ({program['status']})")
        if defaults := policy["defaults"].get(name):
            yield "  " + "  ".join(f"{k}={json.dumps(v, ensure_ascii=False)}" for k, v in defaults.items() if v)
        if pool["burst"] or pool["waiting"] or pool["blocked_by"]:
            yield (f"  waiting={pool['waiting']}  burst available={pool['burst_available']}/{pool['burst']}  "
                   f"capacity blockers={','.join(pool['blocked_by']) or '-'}")
        if budget := policy["delegation"]["budget"].get(name):
            limits = [f"{key}={value}" for key, value in budget.items() if key.startswith(("max_runs", "max_tokens"))]
            if limits:
                yield "  " + "  ".join(limits)
        usage = report["recent_usage"].get(name, {})
        for period in ("5h", "24h"):
            if (runs := usage.get("runs_" + period)) is not None:
                yield f"  {period}  {runs} runs, {usage['tokens_' + period]} tokens"
        if ch := (report.get("api_channels") or {}).get(name):
            mult_s = f" {ch['active_multiplier']}x" if ch.get("active_multiplier") else ""
            yield (f"  channel={ch['active_tag']} ({ch.get('active_pricing_mode') or '-'}{mult_s}, "
                   f"{ch.get('binding_state') or '-'})")
        if costs := usage.get("cost_budget"):
            yield from cost_lines(costs, name)
    for task in report["tasks"]:
        yield f"{task['provider']} {task['task_id']}  {task['attention'] or task['state']}  {task['elapsed_seconds']}s"
    yield ("Native quota scope: shared_modeb_cache" if report["quota_scope"] == "shared_modeb_cache"
           else "No shared native reading. Attempts are process-local.")
    for name, quota in report["native_quota"].items():
        yield f"  {name}  {quota['freshness']}  {quota.get('reason', '')}".rstrip()
        if attempt := quota.get("last_attempt"):
            yield f"    {attempt['outcome']}  {attempt.get('reason') or ''}".rstrip()
        for group in quota.get("groups", []):
            yield f"    {group['group']}  {group['state']}"
            for window in group["windows"]:
                value = window["remaining_percent"]
                yield f"      {window['slot']}  " + ("unknown" if value is None else f"{value:.2f}% remaining")
    for name, error in report.get("refresh_errors", {}).items():
        yield f"  {name}  {error.get('reason') or error['code']}  {error['message']}"


def run(args):
    root = Path(args.state_dir).expanduser().absolute()
    env = clean_child_env()
    routes = resolve_routes(vars(args), env=env, include_agy=True)
    binding = RouteBinding.from_settings(vars(args))

    def read(snapshot, db):
        now = datetime.now(UTC)
        snapshot = admission_view(snapshot, db, now=utc_microseconds(now))
        pricing = Pricing.for_state_root(root, preferences=snapshot.document.pricing)
        cc_snap = probe_live_cc_switch(db)
        report = _project(
            db, root, snapshot, now, routes, binding, pricing=pricing, cc_snap=cc_snap,
            delegation_limit=getattr(args, "delegation_limit", None),
        )
        generation = read_identity(db)
        service = QuotaService(routes, binding, read_policy=authorize, env=env, codex_binary=args.codex_binary,
                               cache_target=(root, generation))
        permitted = (name for name in routes if service.allowed(snapshot.document, name))
        report.update(task_summary(db, permitted, binding.route_id, now=now))
        if not args.refresh_quota:
            _native(report, service, snapshot.document, db, snapshot.document, snapshot.catalog_path,
                    args.caller_model, include_local_labels=bool(getattr(args, "local_labels", False)),
                    pricing=pricing, cc_snap=cc_snap)
        return snapshot.document, report, service, generation

    def authorize():
        # Recheck before starting and accepting a requested external observation.
        # This never changes the local figures from the original cut.
        return inspect_policy_state(root, lambda s, db: admission_view(s, db).document)

    try:
        policy, report, service, generation = inspect_policy_state(root, read)
        try:
            if args.refresh_quota:
                _recover_abandoned_binding_fences(root, generation)
                _observe(report, service, policy, args.refresh_quota)
                def readback(snapshot, db):
                    if read_identity(db) != generation:
                        raise ToolError("quota_unobserved", "State generation changed during quota refresh.")
                    _native(report, service, policy, db, admission_view(snapshot, db).document,
                            snapshot.catalog_path, args.caller_model,
                            include_local_labels=bool(getattr(args, "local_labels", False)))

                inspect_policy_state(root, readback)
        finally:
            service.stop()
    except (ToolError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc
    try:
        report["observations_pending"] = pending(args.config_dir)
    except PermissionError:
        if args.config_dir is not None:
            raise
        report["observations_pending"] = {"count": 0, "items": []}
    if args.json:
        if getattr(args, "compact", False):
            print(dumps_compact(compact_control_payload(report)))
        else:
            print(dumps(report))
    else:
        print("\n".join(render(report)))
    return int("refresh_errors" in report)


def _positive_int(value):
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected a positive integer") from exc
    if parsed <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return parsed


def register(subparsers):
    parser = subparsers.add_parser("control", help="inspect Mode B policy and activity without starting a service")
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--config-dir")
    parser.add_argument("--route-id", help="apply the named registration's restrictions")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--compact", action="store_true",
                        help="omit empty/null optional fields when used with --json")
    parser.add_argument("--delegation-limit", type=_positive_int, metavar="N",
                        help="return active/attention delegations plus the newest N records with exact total counts")
    parser.add_argument("--local-labels", action="store_true",
                        help="include sanitized ephemeral CC Switch card names in authorized local output")
    parser.add_argument("--refresh-quota", action="append", default=[], choices=(*NATIVE_SOURCES, "all"),
                        help="refresh named or all permitted native quotas in parallel (repeatable)")
    parser.add_argument("--caller-model", help="exact model ID of the current Antigravity lead")
    add_route_options(parser)
    parser.add_argument("--codex-allow-permission", action="append", choices=PERMISSION_PAIRS,
                        metavar="SANDBOX/APPROVAL", help="apply a legacy Codex route restriction (repeatable)")
    parser.set_defaults(handler=run)
