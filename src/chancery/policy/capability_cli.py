"""TOML edits for the shared policy preview and publication path."""

import argparse
import json

import tomlkit

from .combinations import PROVIDERS
from .config import InvalidPolicy, parse_policy


def register_capabilities(commands, handler):
    parser = commands.add_parser("capability", help="inspect or change model qualification rules")
    operations = parser.add_subparsers(dest="operation", required=True)
    show = operations.add_parser("show")
    tier = operations.add_parser("set-tier")
    tier.add_argument("--tier", "--id", required=True)
    tier.add_argument("--qualified", action="append", help="repeat MODEL[:EFFORT] or supply a JSON array")
    tier.add_argument("--model")
    tier.add_argument("--effort")
    tier.add_argument("--note")
    ban = operations.add_parser("ban")
    unban = operations.add_parser("unban")
    for action in (ban, unban):
        action.add_argument("--provider", choices=PROVIDERS)
        action.add_argument("--model")
        action.add_argument("--model-origin")
        action.add_argument("--effort")
        action.add_argument("--tier", "--disallowed-tier", action="append")
        action.add_argument("--max-context-tokens", type=int)
        action.add_argument("--reason", required=action is ban)
    for action in (show, tier, ban, unban):
        action.add_argument("--expected-revision")
        action.add_argument("--state-dir", default=argparse.SUPPRESS)
        action.add_argument("--json", action="store_true")
        action.add_argument("--apply", action="store_true")
        action.set_defaults(handler=handler)


def _specs(args):
    result = []
    if args.model is not None:
        result.append({"model": args.model, **({"effort": args.effort} if args.effort is not None else {})})
    elif args.effort is not None:
        raise InvalidPolicy("--effort requires --model.")
    for item in args.qualified or ():
        if item.lstrip().startswith(("[", "{")):
            try:
                value = json.loads(item)
            except ValueError as exc:
                raise InvalidPolicy("Invalid --qualified JSON.") from exc
            result.extend(value if isinstance(value, list) else [value])
        else:
            model, sep, effort = item.partition(":")
            result.append({"model": model, **({"effort": effort} if sep else {})})
    return result


def change(current, args):
    if current is None:
        raise InvalidPolicy("policy.toml is missing.")
    before = parse_policy(current.data).capabilities
    edit = tomlkit.parse(current.data.decode())
    table = edit.setdefault("capabilities", {})
    if args.operation == "set-tier":
        items = table.setdefault("tiers", tomlkit.aot())
        entry = next((item for item in items if item["id"] == args.tier), None)
        if entry is None:
            items.append({"id": args.tier})
            entry = items[-1]
        entry["qualified"] = _specs(args)
        if args.note is not None:
            entry["note"] = args.note
    else:
        selector = {k: getattr(args, k) for k in ("provider", "model", "effort", "model_origin")
                    if getattr(args, k) is not None}
        if not selector:
            raise InvalidPolicy("Specify at least one ban selector.")
        rule = {"selector": selector}
        if args.tier:
            rule["disallowed_tiers"] = args.tier
        if args.max_context_tokens is not None:
            rule["max_context_tokens"] = args.max_context_tokens
        if args.reason is not None:
            rule["reason"] = args.reason
        items = table.setdefault("hard_bans", tomlkit.aot())
        if args.operation == "ban":
            if rule not in items:
                items.append(rule)
        else:
            matches = [i for i, item in enumerate(items) if all(item.get(k) == v for k, v in rule.items())]
            if len(matches) != 1:
                raise InvalidPolicy("Specify a unique ban selector and, if needed, its reason or conditions.")
            del items[matches[0]]
    data = tomlkit.dumps(edit).encode()
    return current.data if parse_policy(data).capabilities == before else data
