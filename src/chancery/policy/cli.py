"""Inspect and change the current policy from the local command line."""

import argparse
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
from chancery.state import State, state_database_exists
from .config import INITIAL_POLICY, InvalidPolicy, PERMISSION_MODES, POSTURE_TIERS, Posture, parse_policy
from .presentation import policy_report, posture_fields
from .selection import RouteBinding
from .store import policy_snapshot, publish_policy, read_file


def _print_report(state, snapshot, *, route_id=None):
    binding = RouteBinding(route_id=route_id) if route_id is not None else None
    print(json.dumps({"state_root": str(state.root), **policy_report(snapshot, binding=binding)},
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


def _run(args):
    if args.state_dir is None:
        raise RuntimeError("Pass --state-dir for the policy root.")
    if not state_database_exists(args.state_dir):
        raise RuntimeError("State root does not exist. Initialize it with chancery serve first.")
    try:
        state = State(args.state_dir, allow_upgrade=False)
        try:
            command = args.policy_command
            if command == "show":
                snapshot = policy_snapshot(state)
            else:
                current = read_file(state.root)
                if command == "edit":
                    snapshot = _edit(state, current)
                elif command == "posture":
                    snapshot = _posture(state, current, args.provider, args.tier, args.note, apply=args.apply)
                else:
                    snapshot = _default(state, current, args.provider, args.value)
            if snapshot is not None:
                _print_report(state, snapshot, route_id=getattr(args, "route_id", None))
        finally:
            state.close()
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
    for subcommand in (show, edit, default, posture):
        subcommand.add_argument("--state-dir", default=argparse.SUPPRESS, help="state root holding policy.toml")
        subcommand.set_defaults(handler=_run)
