"""Inspect and change the current policy from the local command line."""

import argparse
from contextlib import closing
from datetime import UTC, datetime
from difflib import unified_diff
from hashlib import sha256
import os
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory

import tomlkit

from chancery.common import ToolError, dumps
from chancery.state import state_database_exists
from chancery.state.classify import MODEB_FORMAT, classify_root
from chancery.state.generation import open_state
from .errors import StaleRevision
from .config import (
    ALL_COST_FIELDS, API_CHANNEL_BINDING_SOURCES, API_CHANNEL_KINDS, API_CHANNEL_PRICING_MODES,
    BUDGET_FIELDS, COST_FIELDS, COST_FIELDS_CNY, COST_FIELDS_USD, COST_PERIODS, INITIAL_POLICY, InvalidPolicy,
    PERMISSION_MODES, POSTURE_TIERS, Posture, parse_policy, preview_pricing, pricing_options,
)
from .presentation import budget_fields, policy_report, posture_fields
from .selection import RouteBinding
from .store import PolicySnapshot, inspect_policy_state, publish_policy, read_file


def _print_report(root, snapshot, *, route_id=None, costs=None, **extra):
    binding = RouteBinding(route_id=route_id) if route_id is not None else None
    print(dumps({"state_root": str(root), **policy_report(snapshot, binding=binding),
                   **extra, **({"cost_budget": costs} if costs else {})}))


def _costs(policy, db, provider, root, preferences):
    budget = policy.budget.get(provider)
    if budget and budget.has_cash_limit():
        from chancery.usage.budget import cost_budget

        return cost_budget(db, budget, datetime.now(UTC), provider=provider, state_root=root, preferences=preferences, policy=policy)
    return None


def _preview(before, after):
    diff = unified_diff(before.decode("utf-8", errors="replace").splitlines(keepends=True),
                        after.decode("utf-8").splitlines(keepends=True),
                        fromfile="policy.toml (current)", tofile="policy.toml (proposed)")
    sys.stdout.writelines(diff)
    sys.stdout.flush()


def _edit(current):
    editor = shlex.split(os.environ.get("VISUAL") or os.environ.get("EDITOR") or "vi")
    if not editor:
        raise InvalidPolicy("Set VISUAL or EDITOR to a command that edits a file")
    before = current.data if current else b""
    with TemporaryDirectory(prefix="chancery-policy-") as temp:
        edited = Path(temp) / "policy.toml"
        edited.write_bytes(current.data if current else INITIAL_POLICY)
        if subprocess.run([*editor, str(edited)], check=False).returncode:
            raise InvalidPolicy("The policy editor did not exit successfully")
        data = edited.read_bytes()
    parse_policy(data)
    if data == before:
        print("Policy already matches the current file.")
        return None
    _preview(before, data)
    try:
        approved = input("Publish this policy? [y/N] ").strip().casefold() in {"y", "yes"}
    except EOFError:
        approved = False
    if not approved:
        return None
    return data


def _default(current, provider, value):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    rule = parse_policy(current.data).permissions[provider]
    if value not in rule.allowed:
        raise InvalidPolicy(f"Permission is not approved for {provider}. Approved: {', '.join(rule.allowed)}")
    if value == rule.default:
        return current.data
    edit = tomlkit.parse(current.data.decode("utf-8"))
    edit.setdefault("permissions", tomlkit.table()).setdefault(provider, tomlkit.table())["default"] = value
    return tomlkit.dumps(edit).encode()


def _posture_excerpt(provider, entry):
    if entry is None:
        return b""
    return tomlkit.dumps({"delegation": {"posture": {provider: posture_fields(entry)}}}).encode()


def _posture(current, provider, tier, note):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    previous = parse_policy(current.data).posture.get(provider)
    if tier == "clear":
        if note is not None:
            raise InvalidPolicy("--note requires a posture tier.")
        proposed = None
    else:
        if note is None and previous is not None:
            note = previous.note
        proposed = Posture(tier, note)
    if proposed == previous:
        return current.data

    edit = tomlkit.parse(current.data.decode("utf-8"))
    if proposed is None:
        del edit["delegation"]["posture"][provider]
    else:
        table = edit.setdefault("delegation", {}).setdefault("posture", {})
        entry = table.setdefault(provider, {})
        if previous is None or previous.tier != tier:
            entry["tier"] = tier
        if note is not None and (previous is None or previous.note != note):
            entry["note"] = note
    return tomlkit.dumps(edit).encode()


def _budget_excerpt(provider, entry):
    if entry is None:
        return b""
    return tomlkit.dumps({"delegation": {"budget": {provider: budget_fields(entry)}}}).encode()


def _budget(current, args):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    provider = args.provider
    doc = parse_policy(current.data)
    previous = doc.budget.get(provider)
    changes = {key: value for key in (*BUDGET_FIELDS, *ALL_COST_FIELDS, "timezone", "note", "cost_basis")
               if (value := getattr(args, key, None)) is not None}
    clear_periods = [p for p in COST_PERIODS if getattr(args, f"clear_cost_{p}", False)]
    if args.clear and (changes or clear_periods):
        raise InvalidPolicy("--clear cannot be combined with budget limits, per-period clears, or --note.")
    if not args.clear and not changes and not clear_periods:
        raise InvalidPolicy("Specify a budget limit, --note, or --clear.")
    for period in COST_PERIODS:
        if f"max_cost_usd_{period}" in changes and f"max_cost_cny_{period}" in changes:
            raise InvalidPolicy(f"Cannot set both --max-cost-usd-{period} and --max-cost-cny-{period} together.")
        if period in clear_periods and (f"max_cost_usd_{period}" in changes or f"max_cost_cny_{period}" in changes):
            raise InvalidPolicy(f"Cannot combine --clear-cost-{period} with a new {period} cost limit.")

    edit = tomlkit.parse(current.data.decode("utf-8"))
    if args.clear:
        if previous is not None:
            del edit["delegation"]["budget"][provider]
        proposed = None
    else:
        entry = edit.setdefault("delegation", {}).setdefault("budget", {}).setdefault(provider, {})
        for period in clear_periods:
            entry.pop(f"max_cost_usd_{period}", None)
            entry.pop(f"max_cost_cny_{period}", None)
        for key, value in changes.items():
            # Atomic same-period currency replacement: setting CNY removes USD and vice versa.
            if key.startswith("max_cost_cny_"):
                entry.pop("max_cost_usd_" + key.removeprefix("max_cost_cny_"), None)
            elif key.startswith("max_cost_usd_"):
                entry.pop("max_cost_cny_" + key.removeprefix("max_cost_usd_"), None)
            if previous is None or getattr(previous, key) != value:
                entry[key] = value
        # If CNY limits or api_channels now require adjusted basis and user did not explicitly ask for base,
        # upgrade stale explicit cost_basis="base" atomically instead of failing unnecessarily.
        has_cny_now = any(k in entry for k in COST_FIELDS_CNY)
        has_any_cost_now = any(k in entry for k in ALL_COST_FIELDS)
        if ("cost_basis" not in changes and (has_cny_now or (has_any_cost_now and provider in doc.api_channels))
                and entry.get("cost_basis") == "base"):
            entry["cost_basis"] = "adjusted"
        if not has_any_cost_now:
            entry.pop("timezone", None)
        has_any_limit_now = has_any_cost_now or any(k in entry for k in BUDGET_FIELDS)
        if not has_any_limit_now:
            # Removing the last remaining limit via --clear-cost-<period> cleanly removes the empty budget table.
            if "budget" in edit.get("delegation", {}) and provider in edit["delegation"]["budget"]:
                del edit["delegation"]["budget"][provider]
            proposed = parse_policy(tomlkit.dumps(edit).encode()).budget.get(provider)
        else:
            proposed = parse_policy(tomlkit.dumps(edit).encode()).budget[provider]
    return current.data if proposed == previous else tomlkit.dumps(edit).encode()


def _ensure_table(parent, key):
    if key not in parent:
        parent[key] = tomlkit.table()
    return parent[key]


def _channel_policy(current, args):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    provider = args.provider
    tag = args.tag
    edit = tomlkit.parse(current.data.decode("utf-8"))
    action = args.channel_action
    if action == "remove":
        channels = edit.get("delegation", {}).get("api_channels", {})
        prov_tbl = channels.get(provider)
        if not isinstance(prov_tbl, dict) or tag not in (prov_tbl.get("profiles") or {}):
            raise InvalidPolicy(f"Channel profile '{tag}' does not exist for {provider}.")
        del prov_tbl["profiles"][tag]
        if prov_tbl.get("default_tag") == tag:
            remaining = list(prov_tbl["profiles"].keys())
            if remaining:
                prov_tbl["default_tag"] = remaining[0]
            else:
                prov_tbl.pop("default_tag", None)
        if not prov_tbl["profiles"]:
            del channels[provider]
            if not channels:
                edit["delegation"].pop("api_channels", None)
    else:
        channels = _ensure_table(_ensure_table(edit, "delegation"), "api_channels")
        prov_tbl = _ensure_table(channels, provider)
        profiles = _ensure_table(prov_tbl, "profiles")
        existing = profiles.get(tag)
        entry = existing if isinstance(existing, dict) else tomlkit.table()
        if args.kind is not None:
            entry["kind"] = args.kind
        elif "kind" not in entry:
            entry["kind"] = "official" if args.pricing_mode in ("official_cny_table", "official_usd") else "third_party"
        if args.pricing_mode is not None:
            entry["pricing_mode"] = args.pricing_mode
        elif "pricing_mode" not in entry:
            entry["pricing_mode"] = "official_cny_table" if entry["kind"] == "official" else "cny_per_official_usd"
        if args.display_name is not None:
            entry["display_name"] = args.display_name
        if entry["pricing_mode"] == "cny_per_official_usd":
            if args.multiplier is not None:
                entry["multiplier"] = args.multiplier
        else:
            entry.pop("multiplier", None)
            entry.pop("models", None)
        if args.bind_source is not None or args.bind_fingerprint is not None:
            if not (args.bind_source and args.bind_fingerprint):
                raise InvalidPolicy("--bind-source and --bind-fingerprint must be passed together.")
            bindings = list(entry.get("bindings", []))
            candidate = {"source": args.bind_source, "fingerprint": args.bind_fingerprint}
            if args.bind_route_id:
                candidate["route_id"] = args.bind_route_id
            if candidate not in bindings:
                bindings.append(candidate)
            entry["bindings"] = bindings
        profiles[tag] = entry
        if args.set_default or "default_tag" not in prov_tbl:
            prov_tbl["default_tag"] = tag
        # If this provider already has a budget with explicit base basis, upgrade it atomically.
        budget_tbl = edit.get("delegation", {}).get("budget", {}).get(provider)
        if isinstance(budget_tbl, dict) and budget_tbl.get("cost_basis") == "base":
            budget_tbl["cost_basis"] = "adjusted"
    proposed = tomlkit.dumps(edit).encode()
    parsed = parse_policy(proposed)
    channel = parsed.api_channels.get(provider)
    if action != "remove" and (channel is None or tag not in channel.profiles):
        raise InvalidPolicy(f"Channel profile '{tag}' was not saved for {provider}.")
    return proposed


def _subscription_policy(current, args):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    tag = args.tag
    edit = tomlkit.parse(current.data.decode("utf-8"))
    action = args.subscription_action
    if action == "remove":
        subs = edit.get("delegation", {}).get("subscriptions", {})
        if not isinstance(subs, dict) or tag not in subs:
            raise InvalidPolicy(f"Subscription profile '{tag}' does not exist.")
        if getattr(args, "provider", None) is not None and subs[tag].get("provider") != args.provider:
            raise InvalidPolicy(f"Subscription profile '{tag}' does not belong to {args.provider}.")
        del subs[tag]
        if not subs:
            edit["delegation"].pop("subscriptions", None)
    else:
        subs = _ensure_table(_ensure_table(edit, "delegation"), "subscriptions")
        existing = subs.get(tag)
        if isinstance(existing, dict) and existing.get("provider") not in (None, args.provider):
            raise InvalidPolicy(
                f"Subscription profile '{tag}' already belongs to {existing.get('provider')}."
            )
        entry = existing if isinstance(existing, dict) else tomlkit.table()
        entry["provider"] = args.provider
        if args.billing_model is not None:
            entry["billing_model"] = args.billing_model
        elif "billing_model" not in entry:
            entry["billing_model"] = "subscription"
        if args.plan is not None:
            entry["plan"] = args.plan
        elif "plan" not in entry:
            raise InvalidPolicy("--plan is required when creating a new subscription profile.")
        if args.clear_display_name:
            entry.pop("display_name", None)
        elif args.display_name is not None:
            entry["display_name"] = args.display_name
        if args.clear_monthly_fee:
            entry.pop("monthly_fee", None)
            entry.pop("currency", None)
        else:
            if args.monthly_fee is not None:
                entry["monthly_fee"] = args.monthly_fee
                if args.currency is not None:
                    entry["currency"] = args.currency
                elif "currency" not in entry:
                    entry["currency"] = "USD"
            elif args.currency is not None:
                entry["currency"] = args.currency
        if args.quota_groups is not None:
            groups = [g.strip() for g in args.quota_groups.split(",") if g.strip()]
            if not groups:
                raise InvalidPolicy("--quota-groups must contain at least one group name.")
            entry["quota_groups"] = groups
        if args.note is not None:
            entry["note"] = args.note
        subs[tag] = entry
    proposed = tomlkit.dumps(edit).encode()
    parsed = parse_policy(proposed)
    if action != "remove" and tag not in parsed.subscriptions:
        raise InvalidPolicy(f"Subscription profile '{tag}' was not saved.")
    return proposed


def _concurrency_limits(policy, provider):
    config = policy.concurrency
    if config is None:
        limit = "unlimited" if policy.max_active is None else policy.max_active
        print(f"Legacy global limit: {limit}. Interactive waits count towards this limit.")
        return
    global_limit = policy.max_active
    limits = {"max_open": config.max_open}
    if global_limit is not None:
        limits["global_max_active"] = global_limit
    print(f"Execution counting. max_open={config.max_open}, "
          f"global_max_active={global_limit if global_limit is not None else 'unlimited'}")
    for name in (provider,) if provider else policy.permissions:
        if (pool := config.providers.get(name)) is None:
            print(f"{name}: effective new execution upper bound {min(limits.values())} (no configured pool)")
            continue
        ceiling = pool.max_active + pool.first_session_burst
        bound = min(ceiling, *limits.values())
        capped = ", ".join(f"{field}={value}" for field, value in limits.items() if value < ceiling)
        suffix = f" (limited by {capped})" if capped else ""
        print(f"{name}: {pool.max_active} + {pool.first_session_burst} first-session burst, "
              f"effective new execution upper bound {bound}{suffix}")


def _concurrency(current, args):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    previous = parse_policy(current.data)
    pool_changes = {key: value for key in ("max_active", "first_session_burst")
                    if (value := getattr(args, key)) is not None}
    root_changes = args.max_open is not None or args.global_max_active is not None or args.clear_global
    if args.disable and (args.provider or args.clear or pool_changes or root_changes):
        raise InvalidPolicy("--disable must be used on its own.")
    if (pool_changes or args.clear) and args.provider is None:
        raise InvalidPolicy("--max-active, --first-session-burst and --clear require --provider.")
    if args.clear and pool_changes:
        raise InvalidPolicy("--clear cannot be combined with pool limits.")
    edit = tomlkit.parse(current.data.decode("utf-8"))
    if args.disable and previous.concurrency is not None:
        del edit["delegation"]["concurrency"]
    if args.clear and previous.concurrency is not None and args.provider in previous.concurrency.providers:
        del edit["delegation"]["concurrency"]["providers"][args.provider]
    if args.clear_global and previous.max_active is not None:
        del edit["delegation"]["max_active"]
    if args.global_max_active is not None and args.global_max_active != previous.max_active:
        edit.setdefault("delegation", {})["max_active"] = args.global_max_active
    if args.max_open is not None or pool_changes:
        table = edit.setdefault("delegation", {}).setdefault("concurrency", {})
        if args.max_open is not None and (previous.concurrency is None or args.max_open != previous.concurrency.max_open):
            table["max_open"] = args.max_open
        if pool_changes:
            entry = table.setdefault("providers", {}).setdefault(args.provider, {})
            for key, value in pool_changes.items():
                if entry.get(key) != value:
                    entry[key] = value
    return tomlkit.dumps(edit).encode()


def _check_revision(current, snapshot):
    if current is None or current.revision != snapshot.revision:
        raise StaleRevision()


def _preview_change(root, current, data, args):
    command = args.policy_command
    proposed = parse_policy(data)
    preferences = preview_pricing(proposed.pricing, args) if command in ("show", "budget") else proposed.pricing
    structured = args.json or command in ("edit", "capability", "channel", "subscription")

    def project(snapshot, db):
        _check_revision(current, snapshot)
        costs = (_costs(proposed, db, args.provider if command in ("budget", "channel") else "dsh", root, preferences)
                 if structured or command == "budget" else None)
        impact = {}
        if command == "capability":
            from .impact import project_impact

            impact["impact"] = project_impact(snapshot, db, proposed, {"operation": args.operation}, 100)
        return snapshot, costs, impact

    snapshot, costs, impact = inspect_policy_state(root, project)
    if structured:
        candidate = PolicySnapshot(proposed, sha256(data).hexdigest(), None, "preview")
        print(dumps({
            "schema": "policy-preview/1", "operation": command, "applied": False,
            "base_revision": snapshot.revision, "changed": data != current.data,
            "proposed": policy_report(candidate), "cost_budget": costs, "pricing": preferences.public(), **impact,
        }))
    elif command == "concurrency":
        if data != current.data:
            _preview(current.data, data)
        _concurrency_limits(proposed, args.provider)
    elif data == current.data:
        print("Policy already matches the current file.")
    else:
        excerpt = _posture_excerpt if command == "posture" else _budget_excerpt
        before, after = (excerpt(args.provider, getattr(doc, command).get(args.provider))
                         for doc in (snapshot.document, proposed))
        if before == after:
            print(f"Policy {command} note changed. The displayed excerpt is unchanged.")
        else:
            _preview(before, after)
        if costs:
            from chancery.usage.budget import cost_lines

            print("Proposed local budget (preview only)")
            print("\n".join(cost_lines(costs, args.provider)))


def _change(root, args):
    classification = classify_root(root)
    if classification.kind != MODEB_FORMAT:
        raise InvalidPolicy(classification.reason or "Initialize an empty Mode B state root first.")
    command = args.policy_command
    current = read_file(root)
    apply = args.apply
    expected = getattr(args, "expected_revision", None)
    if command == "budget" and current:
        preview_pricing(parse_policy(current.data).pricing, args)
        fields = (*BUDGET_FIELDS, *ALL_COST_FIELDS, "cost_basis", "timezone", "note")
        clear_flags = [f"clear_cost_{p}" for p in COST_PERIODS]
        if (not apply and not args.clear and expected is None
                and any(getattr(args, k, None) for k in ("currency", "multiplier", "fx_rate"))
                and all(getattr(args, key, None) is None for key in fields)
                and not any(getattr(args, flag, False) for flag in clear_flags)):
            return _show(root, expected=current, provider=args.provider, args=args)
    if expected is not None and (current is None or expected != current.revision):
        raise StaleRevision()
    cost_provider = args.provider if command in ("budget", "channel") else "dsh"
    if command == "capability":
        from .capability_cli import change

        if args.operation == "show":
            return _show(root, expected=current)
        data = change(current, args)
    elif command == "channel":
        data = _channel_policy(current, args)
    elif command == "subscription":
        data = _subscription_policy(current, args)
    elif command == "edit":
        if args.policy_file is None:
            if args.json or apply:
                raise InvalidPolicy("Noninteractive edit requires --policy-file.")
            # The editor and confirmation run outside all state handles.
            data = _edit(current)
            if data is None:
                return
            apply = True
        else:
            data = args.policy_file.read_bytes()
    elif command == "default":
        data = _default(current, args.provider, args.value)
        # Preserve the original direct setter. JSON callers opt in to publication.
        apply = apply or not args.json
    elif command == "posture":
        data = _posture(current, args.provider, args.tier, args.note)
    elif command == "concurrency":
        data = _concurrency(current, args)
    else:
        data = _budget(current, args)

    if not apply:
        return _preview_change(root, current, data, args)
    if current and data == current.data:
        return _show(root, expected=current, provider=cost_provider, args=args)
    parse_policy(data)
    with closing(open_state(root)) as state:
        source = "policy_default" if command == "default" else "policy_edit"
        snapshot = publish_policy(state, data, expected_revision=current.revision if current else None, source=source)
        with state.read() as db:
            fields = _readback(state.root, snapshot, db, cost_provider, args)
        _print_report(state.root, snapshot, **fields)


def _readback(root, snapshot, db, provider, args):
    from chancery.usage.budget import policy_usage

    command = getattr(args, "policy_command", None) if args is not None else None
    preferences = preview_pricing(snapshot.document.pricing, args) if command in ("show", "budget") else snapshot.document.pricing
    usage = policy_usage(db, snapshot.document, datetime.now(UTC), state_root=root, preferences=preferences)
    return {"costs": usage.get(provider, {}).get("cost_budget"), "recent_usage": usage, "pricing": preferences.public()}


def _show(root, route_id=None, *, expected=None, provider="dsh", args=None):
    snapshot, fields = inspect_policy_state(root, lambda s, db: (s, _readback(root, s, db, provider, args)))
    if expected is not None:
        _check_revision(expected, snapshot)
    _print_report(root, snapshot, route_id=route_id, **fields)


def _run(args):
    if args.state_dir is None:
        raise RuntimeError("Pass --state-dir for the policy root.")
    if not state_database_exists(args.state_dir):
        raise RuntimeError("State root does not exist. Initialize it with chancery serve first.")
    try:
        command = args.policy_command
        if command == "override":
            from .override_cli import run
            return run(args)
        if command == "impact":
            from .impact import run
            return run(args)
        root = Path(args.state_dir).expanduser().absolute()
        if command == "show":
            _show(root, args.route_id, args=args)
        else:
            _change(root, args)
    except (InvalidPolicy, ToolError, sqlite3.Error) as exc:
        if getattr(args, "expected_revision", None) is not None and isinstance(exc, StaleRevision):
            print(dumps({"error": {"code": "stale_revision", "message": str(exc),
                                   "expected_revision": args.expected_revision}, "applied": False}))
            return 1
        raise RuntimeError(str(exc)) from exc
    return 0


def register(subparsers):
    from .override_cli import register_overrides
    from .capability_cli import register_capabilities

    parser = subparsers.add_parser("policy", help="show or change delegation policy")
    parser.add_argument("--state-dir", help="state root holding policy.toml")
    commands = parser.add_subparsers(dest="policy_command", required=True)
    register_overrides(commands, _run)
    register_capabilities(commands, _run)
    impact = commands.add_parser("impact", help="preview admission changes on a read-only Mode B snapshot")
    candidate = impact.add_mutually_exclusive_group(required=True)
    candidate.add_argument("--policy-file", type=Path, help="complete proposed policy.toml")
    candidate.add_argument("--deny-provider", choices=tuple(PERMISSION_MODES))
    impact.add_argument("--model")
    impact.add_argument("--effort")
    impact.add_argument("--service-tier")
    impact.add_argument("--limit", type=int, default=100, help="latest accepted operations (1–1000)")
    impact.add_argument("--json", action="store_true")
    show = commands.add_parser("show", help="show active policy and permission evidence")
    show.add_argument("--json", action="store_true")
    show.add_argument("--route-id", help="also show the effective permissions of this route")
    edit = commands.add_parser("edit", help="edit, validate, and preview before publishing")
    edit.add_argument("--policy-file", type=Path, help="preview a complete proposed policy without an editor")
    edit.add_argument("--apply", action="store_true", help="publish the supplied file")
    default = commands.add_parser("default", help="select an approved default permission")
    default.add_argument("provider", choices=tuple(PERMISSION_MODES))
    default.add_argument("value")
    default.add_argument("--apply", action="store_true", help="publish the default in JSON mode")
    posture = commands.add_parser("posture", help="preview or publish a provider's capacity posture")
    posture.add_argument("provider", choices=tuple(PERMISSION_MODES))
    posture.add_argument("tier", choices=(*POSTURE_TIERS, "clear"))
    posture.add_argument("--note", help="set the note, keeping the current note when omitted")
    posture.add_argument("--apply", action="store_true", help="publish the change and show the active policy")
    budget = commands.add_parser("budget", help="preview or publish a provider's rolling local budget")
    budget.add_argument("provider", choices=tuple(PERMISSION_MODES))
    for field in BUDGET_FIELDS:
        budget.add_argument("--" + field.replace("_", "-"), type=int, metavar="N")
    for field in COST_FIELDS_USD:
        budget.add_argument("--" + field.replace("_", "-"), metavar="USD", help="Local limit in USD")
    for field in COST_FIELDS_CNY:
        budget.add_argument("--" + field.replace("_", "-"), metavar="CNY", help="Local limit in CNY")
    for period in COST_PERIODS:
        budget.add_argument(f"--clear-cost-{period}", action="store_true", help=f"remove the {period} cost limit")
    pricing_options(show)
    pricing_options(budget)
    budget.add_argument("--cost-basis", choices=("base", "adjusted"))
    budget.add_argument("--timezone", help="Local calendar month timezone (default Asia/Shanghai)")
    budget.add_argument("--note", help="set the note, keeping the current note when omitted")
    budget.add_argument("--clear", action="store_true", help="remove the provider's budget")
    budget.add_argument("--apply", action="store_true", help="publish the change and show the active policy")
    channel = commands.add_parser("channel", help="preview or publish API billing channel profiles")
    channel_cmds = channel.add_subparsers(dest="channel_action", required=True)
    ch_set = channel_cmds.add_parser("set", help="create or update an API channel profile")
    ch_set.add_argument("provider", choices=tuple(PERMISSION_MODES))
    ch_set.add_argument("tag", help="channel profile tag (e.g. official, primary, backup)")
    ch_set.add_argument("--kind", choices=API_CHANNEL_KINDS)
    ch_set.add_argument("--pricing-mode", choices=API_CHANNEL_PRICING_MODES)
    ch_set.add_argument("--multiplier", metavar="DEC", help="CNY per $1 official USD (for cny_per_official_usd)")
    ch_set.add_argument("--display-name", help="human-friendly label (no credentials)")
    ch_set.add_argument("--default", dest="set_default", action="store_true", help="set as provider default_tag")
    ch_set.add_argument("--bind-source", choices=API_CHANNEL_BINDING_SOURCES)
    ch_set.add_argument("--bind-fingerprint", metavar="HEX64")
    ch_set.add_argument("--bind-route-id")
    ch_set.add_argument("--expected-revision")
    ch_set.add_argument("--json", action="store_true")
    ch_set.add_argument("--apply", action="store_true")
    ch_set.add_argument("--state-dir", default=argparse.SUPPRESS)
    ch_set.set_defaults(handler=_run)
    ch_rm = channel_cmds.add_parser("remove", help="remove an API channel profile")
    ch_rm.add_argument("provider", choices=tuple(PERMISSION_MODES))
    ch_rm.add_argument("tag")
    ch_rm.add_argument("--expected-revision")
    ch_rm.add_argument("--json", action="store_true")
    ch_rm.add_argument("--apply", action="store_true")
    ch_rm.add_argument("--state-dir", default=argparse.SUPPRESS)
    ch_rm.set_defaults(handler=_run)
    sub = commands.add_parser("subscription", help="preview or publish subscription commercial metadata overlays")
    sub_cmds = sub.add_subparsers(dest="subscription_action", required=True)
    sub_set = sub_cmds.add_parser("set", help="create or update a subscription profile")
    sub_set.add_argument("provider", choices=tuple(PERMISSION_MODES))
    sub_set.add_argument("tag", help="subscription tag ID (e.g. bonde-james)")
    sub_set.add_argument("--plan", help="plan tier label (e.g. pro_200, pro_100, plus, ultra_5x)")
    sub_set.add_argument("--display-name", help="verbatim display name (spaces and literal hyphens preserved)")
    sub_set.add_argument("--clear-display-name", action="store_true")
    sub_set.add_argument("--monthly-fee", metavar="DEC", help="monthly subscription fee amount")
    sub_set.add_argument("--currency", choices=("USD", "CNY"), help="monthly fee currency (default USD)")
    sub_set.add_argument("--clear-monthly-fee", action="store_true")
    sub_set.add_argument("--billing-model", choices=("subscription", "pay_as_you_go"))
    sub_set.add_argument("--quota-groups", help="comma-separated quota groups")
    sub_set.add_argument("--note", help="short human note")
    sub_set.add_argument("--expected-revision")
    sub_set.add_argument("--json", action="store_true")
    sub_set.add_argument("--apply", action="store_true")
    sub_set.add_argument("--state-dir", default=argparse.SUPPRESS)
    sub_set.set_defaults(handler=_run)
    sub_rm = sub_cmds.add_parser("remove", help="remove a subscription profile")
    sub_rm.add_argument("tag", help="subscription tag ID to remove")
    sub_rm.add_argument("--provider", choices=tuple(PERMISSION_MODES))
    sub_rm.add_argument("--expected-revision")
    sub_rm.add_argument("--json", action="store_true")
    sub_rm.add_argument("--apply", action="store_true")
    sub_rm.add_argument("--state-dir", default=argparse.SUPPRESS)
    sub_rm.set_defaults(handler=_run)
    concurrency = commands.add_parser("concurrency", help="preview or publish execution pool limits")
    concurrency.add_argument("--max-open", type=int, metavar="N")
    global_options = concurrency.add_mutually_exclusive_group()
    global_options.add_argument("--global-max-active", type=int, metavar="N")
    global_options.add_argument("--clear-global", action="store_true")
    concurrency.add_argument("--provider", choices=tuple(PERMISSION_MODES))
    concurrency.add_argument("--max-active", type=int, metavar="N")
    concurrency.add_argument("--first-session-burst", type=int, metavar="N")
    concurrency.add_argument("--clear", action="store_true", help="remove the selected provider pool")
    concurrency.add_argument("--disable", action="store_true", help="restore legacy counting and keep the global limit")
    concurrency.add_argument("--apply", action="store_true", help="publish the proposed policy")
    for subcommand in (edit, budget):
        subcommand.add_argument("--expected-revision")
    for subcommand in (edit, default, posture, budget, concurrency):
        subcommand.add_argument("--json", action="store_true", help="preview as JSON unless --apply is specified")
    for subcommand in (show, impact, edit, default, posture, budget, concurrency):
        subcommand.add_argument("--state-dir", default=argparse.SUPPRESS, help="state root holding policy.toml")
        subcommand.set_defaults(handler=_run)
