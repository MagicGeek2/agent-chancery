"""Inspect and change the current policy from the local command line."""

import argparse
from contextlib import closing
from difflib import unified_diff
import json
import os
from pathlib import Path
import shlex
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory

import tomlkit

from chancery.common import ToolError
from chancery.state import state_database_exists
from chancery.state.generation import open_state
from .config import BUDGET_FIELDS, INITIAL_POLICY, InvalidPolicy, PERMISSION_MODES, POSTURE_TIERS, Posture, parse_policy
from .presentation import budget_fields, policy_report, posture_fields
from .selection import RouteBinding
from .store import inspect_policy, policy_snapshot, publish_policy, read_file


def _print_report(root, snapshot, *, route_id=None):
    binding = RouteBinding(route_id=route_id) if route_id is not None else None
    print(json.dumps({"state_root": str(root), **policy_report(snapshot, binding=binding)},
                     ensure_ascii=False, indent=2))


def _preview(before, after):
    diff = unified_diff(before.decode("utf-8", errors="replace").splitlines(keepends=True),
                        after.decode("utf-8").splitlines(keepends=True),
                        fromfile="policy.toml (current)", tofile="policy.toml (proposed)")
    sys.stdout.writelines(diff)
    sys.stdout.flush()


def _edit(state, current):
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
    return publish_policy(state, data, expected_revision=current.revision if current else None, source="policy_edit")


def _default(state, current, provider, value):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    rule = parse_policy(current.data).permissions[provider]
    if value not in rule.allowed:
        raise InvalidPolicy(f"Permission is not approved for {provider}. Approved: {', '.join(rule.allowed)}")
    if value == rule.default:
        return policy_snapshot(state)
    edit = tomlkit.parse(current.data.decode("utf-8"))
    edit.setdefault("permissions", tomlkit.table()).setdefault(provider, tomlkit.table())["default"] = value
    return publish_policy(state, tomlkit.dumps(edit).encode(), expected_revision=current.revision,
                          source="policy_default")


def _posture_excerpt(provider, entry):
    if entry is None:
        return b""
    return tomlkit.dumps({"delegation": {"posture": {provider: posture_fields(entry)}}}).encode()


def _posture(state, current, provider, tier, note, *, apply):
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
        if apply:
            return policy_snapshot(state)
        print("Policy already matches the current file.")
        return None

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
    data = tomlkit.dumps(edit).encode()
    if apply:
        return publish_policy(state, data, expected_revision=current.revision, source="policy_edit")
    parse_policy(data)
    before, after = _posture_excerpt(provider, previous), _posture_excerpt(provider, proposed)
    if before == after:
        print("Policy posture note changed. The displayed excerpt is unchanged.")
    else:
        _preview(before, after)
    return None


def _budget_excerpt(provider, entry):
    if entry is None:
        return b""
    return tomlkit.dumps({"delegation": {"budget": {provider: budget_fields(entry)}}}).encode()


def _budget(state, current, args):
    if current is None:
        raise InvalidPolicy("policy.toml is missing. Restore the approved policy.")
    provider = args.provider
    previous = parse_policy(current.data).budget.get(provider)
    changes = {key: value for key in (*BUDGET_FIELDS, "note") if (value := getattr(args, key)) is not None}
    if args.clear and changes:
        raise InvalidPolicy("--clear cannot be combined with budget limits or --note.")
    if not args.clear and not changes:
        raise InvalidPolicy("Specify a budget limit, --note, or --clear.")

    edit = tomlkit.parse(current.data.decode("utf-8"))
    if args.clear:
        if previous is not None:
            del edit["delegation"]["budget"][provider]
        proposed = None
    else:
        entry = edit.setdefault("delegation", {}).setdefault("budget", {}).setdefault(provider, {})
        for key, value in changes.items():
            if previous is None or getattr(previous, key) != value:
                entry[key] = value
        proposed = parse_policy(tomlkit.dumps(edit).encode()).budget[provider]
    if proposed == previous:
        if args.apply:
            return policy_snapshot(state)
        print("Policy already matches the current file.")
        return None
    if args.apply:
        return publish_policy(state, tomlkit.dumps(edit).encode(), expected_revision=current.revision, source="policy_edit")
    before, after = _budget_excerpt(provider, previous), _budget_excerpt(provider, proposed)
    if before == after:
        print("Policy budget note changed. The displayed excerpt is unchanged.")
    else:
        _preview(before, after)
    return None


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


def _concurrency(state, current, args):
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
    data = tomlkit.dumps(edit).encode()
    proposed = parse_policy(data)
    if args.apply:
        if data == current.data:
            return policy_snapshot(state)
        return publish_policy(state, data, expected_revision=current.revision, source="policy_edit")
    if data != current.data:
        _preview(current.data, data)
    _concurrency_limits(proposed, args.provider)
    return None


def _run(args):
    if args.state_dir is None:
        raise RuntimeError("Pass --state-dir for the policy root.")
    if not state_database_exists(args.state_dir):
        raise RuntimeError("State root does not exist. Initialize it with chancery serve first.")
    try:
        command = args.policy_command
        if command == "show":
            root, snapshot = inspect_policy(args.state_dir)
            _print_report(root, snapshot, route_id=args.route_id)
            return 0
        with closing(open_state(args.state_dir, allow_upgrade=False)) as state:
            current = read_file(state.root)
            if command == "edit":
                snapshot = _edit(state, current)
            elif command == "posture":
                snapshot = _posture(state, current, args.provider, args.tier, args.note, apply=args.apply)
            elif command == "budget":
                snapshot = _budget(state, current, args)
            elif command == "concurrency":
                snapshot = _concurrency(state, current, args)
            else:
                snapshot = _default(state, current, args.provider, args.value)
            if snapshot is not None:
                _print_report(state.root, snapshot)
    except (InvalidPolicy, ToolError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc
    return 0


def register(subparsers):
    parser = subparsers.add_parser("policy", help="show or change delegation policy")
    parser.add_argument("--state-dir", help="state root holding policy.toml")
    commands = parser.add_subparsers(dest="policy_command", required=True)
    show = commands.add_parser("show", help="show active policy and permission evidence")
    show.add_argument("--route-id", help="also show the effective permissions of this route")
    edit = commands.add_parser("edit", help="edit, validate, and preview before publishing")
    default = commands.add_parser("default", help="select an approved default permission")
    default.add_argument("provider", choices=tuple(PERMISSION_MODES))
    default.add_argument("value")
    posture = commands.add_parser("posture", help="preview or publish a provider's capacity posture")
    posture.add_argument("provider", choices=tuple(PERMISSION_MODES))
    posture.add_argument("tier", choices=(*POSTURE_TIERS, "clear"))
    posture.add_argument("--note", help="set the note, keeping the current note when omitted")
    posture.add_argument("--apply", action="store_true", help="publish the change and show the active policy")
    budget = commands.add_parser("budget", help="preview or publish a provider's rolling local budget")
    budget.add_argument("provider", choices=tuple(PERMISSION_MODES))
    for field in BUDGET_FIELDS:
        budget.add_argument("--" + field.replace("_", "-"), type=int, metavar="N")
    budget.add_argument("--note", help="set the note, keeping the current note when omitted")
    budget.add_argument("--clear", action="store_true", help="remove the provider's budget")
    budget.add_argument("--apply", action="store_true", help="publish the change and show the active policy")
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
    for subcommand in (show, edit, default, posture, budget, concurrency):
        subcommand.add_argument("--state-dir", default=argparse.SUPPRESS, help="state root holding policy.toml")
        subcommand.set_defaults(handler=_run)
