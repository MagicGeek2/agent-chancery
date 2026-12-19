"""Preview and publish time-limited Mode B policy restrictions."""

import argparse
from contextlib import closing
from datetime import datetime
import json
import re
from uuid import uuid4

from chancery.common import utc_microseconds
from chancery.state.generation import open_state
from chancery.state.modeb_schema import read_meta, validate_meta
from .combinations import PROVIDERS
from .config import InvalidPolicy, POSTURE_TIERS
from .overrides import KINDS, check_tightening, clock_us, describe, restrict, rule_text, rules
from .store import _modeb_publication, inspect_policy_state, load_policy_snapshot


def _expiry(args, now):
    if args.duration is not None:
        match = re.fullmatch(r"([1-9][0-9]{0,11})([smhd])", args.duration)
        if match is None:
            raise InvalidPolicy("Use a positive duration such as 30s, 15m, 2h or 1d.")
        seconds = int(match[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[match[2]]
        return now + seconds * 1_000_000
    try:
        until = datetime.fromisoformat(args.until)
        if until.tzinfo is None:
            raise ValueError
        expiry = utc_microseconds(until)
    except (ValueError, OverflowError) as exc:
        raise InvalidPolicy("--until requires an ISO 8601 timestamp with a timezone.") from exc
    if expiry <= now:
        raise InvalidPolicy("--until must be in the future.")
    return expiry


def _change(args, snapshot, db, now):
    if args.operation == "add":
        key = "override/" + uuid4().hex
        value = {"v": 1, "kind": args.kind, "provider": args.provider or "*", "created_us": now,
                 "expires_us": _expiry(args, now)}
        value.update({name: getattr(args, name) for name in ("model", "effort", "tier", "max_active", "model_origin", "note")
                      if getattr(args, name) is not None})
        try:
            validate_meta("policy", key, value)
        except ValueError as exc:
            raise InvalidPolicy(f"Invalid temporary rule: {exc}") from exc
        check_tightening(restrict(snapshot.document, rules(db, now), catalog_path=snapshot.catalog_path), value)
    else:
        if not re.fullmatch("[0-9a-f]{32}", args.id):
            raise InvalidPolicy("Use the override ID from policy override list.")
        key = "override/" + args.id
        value = read_meta(db, "policy", key)
        if value is None:
            raise InvalidPolicy("No such temporary rule.")
        if "revoked_us" in value or value["expires_us"] <= now:
            raise InvalidPolicy("Only active rules can be revoked.")
        if now < value["created_us"]:
            raise InvalidPolicy("System clock predates this rule. Check the clock and retry.")
        value = {**value, "revoked_us": now}
    return key, value


def _preview(args, snapshot, db):
    now = clock_us()
    report = {"revision": snapshot.revision, "operation": args.operation}
    if args.operation == "list":
        return {**report, "overrides": rules(db, now, history=args.all)}
    key, value = _change(args, snapshot, db, now)
    value.pop("revoked_us", None)
    item = describe(key, value, now)
    item["status"] = "would_" + args.operation
    if args.operation == "add":
        del item["id"]
    return {**report, "applied": False, "override": item}


def _publish(args):
    with closing(open_state(args.state_dir)) as state:
        # The policy lease serializes writers and admission. Keep validation
        # and the scan over previous rules out of the SQLite write window.
        with _modeb_publication(state):
            with state.read() as db:
                snapshot = load_policy_snapshot(state.root, db)
                key, value = _change(args, snapshot, db, clock_us())
            with state.write(notify=False) as tx:
                if clock_us() >= value["expires_us"]:
                    raise InvalidPolicy("The temporary rule expired before it could be published.")
                tx.put_meta("policy", key, value)
    return {"revision": snapshot.revision, "operation": args.operation, "applied": True,
            "override": describe(key, value, clock_us())}


def run(args):
    if args.operation == "list" or not args.apply:
        report = inspect_policy_state(args.state_dir, lambda s, db: _preview(args, s, db))
    else:
        report = _publish(args)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, separators=(",", ":")))
    elif args.operation == "list":
        print("\n".join(map(rule_text, report["overrides"])) or "No matching temporary rules.")
    else:
        print("Applied." if report["applied"] else "Preview only. Repeat with --apply to save.")
        print(rule_text(report["override"]))
    return 0


def register_overrides(commands, handler):
    parser = commands.add_parser("override", help="manage temporary admission restrictions")
    operations = parser.add_subparsers(dest="operation", required=True)
    add = operations.add_parser("add", allow_abbrev=False, help="preview a time-limited restriction")
    add.add_argument("kind", choices=KINDS)
    add.add_argument("provider", nargs="?", choices=PROVIDERS)
    add.add_argument("--model-origin", help="deny this origin across providers unless scoped to one")
    add.add_argument("--note", help="reason for a temporary denial")
    add.add_argument("--model", help="deny selector")
    add.add_argument("--effort", help="deny selector")
    add.add_argument("--tier", choices=POSTURE_TIERS, help="stricter posture")
    add.add_argument("--max-active", type=int, help="temporary provider execution ceiling, including bursts")
    expiry = add.add_mutually_exclusive_group(required=True)
    expiry.add_argument("--duration", help="positive duration such as 30m or 2h")
    expiry.add_argument("--until", help="ISO 8601 timestamp with timezone")
    listing = operations.add_parser("list", allow_abbrev=False, help="list active rules")
    listing.add_argument("--all", action="store_true", help="also show expired and revoked rules")
    revoke = operations.add_parser("revoke", allow_abbrev=False, help="preview ending a restriction")
    revoke.add_argument("id")
    for command in (add, revoke):
        command.add_argument("--apply", action="store_true", help="persist this change")
    for command in (parser, add, listing, revoke):
        command.add_argument("--state-dir", default=argparse.SUPPRESS, help="Mode B state root")
    for command in (add, listing, revoke):
        command.add_argument("--json", action="store_true")
        command.set_defaults(handler=handler)
