"""Read quota for the provider routes named on the command line."""

from contextlib import closing, nullcontext
from datetime import UTC, datetime
import json
import sqlite3

from chancery.cli import add_route_options
from chancery.codex_permissions import PERMISSION_PAIRS
from chancery.common import ToolError
from chancery.native.env import clean_child_env
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.selection import RouteBinding
from chancery.policy.store import policy_read
from chancery.state import State, StateError, state_database_exists
from chancery.usage.recent import recent_provider_usage

from .quota import QUOTA_PROVIDERS
from .quota_service import QuotaService
from .routes import resolve_routes


def _report(quotas, errors):
    for provider, quota in quotas.items():
        print(f"{provider}  {quota['basis']}  {quota['freshness']}")
        if quota["observed_at"]:
            print(f"  Observed {quota['observed_at']}")
        if quota.get("ordinary_usage_allowed") is False:
            print("  Ordinary usage is blocked.")
        if quota.get("spend_control_reached") is True:
            print("  Spend control has been reached.")
        for group in quota["groups"]:
            print(f"  {group['group']}  {group['state']}")
            for window in group["windows"]:
                value = window["remaining_percent"]
                remaining = f"{value:.2f}% remaining" if value is not None else "remaining unknown"
                reset = window["reset_state"]
                if (stamp := window["resets_at"]) is not None:
                    reset = f"resets {datetime.fromtimestamp(stamp, UTC).isoformat()}"
                duration = window["duration_minutes"]
                term = f" ({duration} min)" if duration is not None else ""
                print(f"    {window['slot']}{term}  {remaining}  {reset}")
        if (attempt := quota["last_attempt"]) and attempt["reason"] is not None:
            print(f"  Last attempt {attempt['reason']}")
        if hint := quota.get("hint"):
            print(f"  {hint}")
    for provider, error in errors.items():
        print(f"{provider}  {error.get('reason', error['code'])}  {error['message']}")


def _read(service, providers, state):
    errors = {}
    for provider in providers:
        try:
            service.refresh(provider)
        except ToolError as error:
            errors[provider] = error.body()
    quotas = {}
    if state is None:
        quotas = service.read(parse_policy(INITIAL_POLICY), {}, providers)
    else:
        with policy_read(state) as (snapshot, db):
            usage = recent_provider_usage(db, now=service.utc_clock())
            for provider in providers:
                try:
                    quotas.update(service.read(snapshot.document, usage, (provider,), strict=True))
                except ToolError as error:
                    errors[provider] = error.body()
    for provider in quotas:
        errors.pop(provider, None)
    return quotas, errors


def _run(args):
    if not args.provider:
        raise RuntimeError(f"Specify --provider for each route to query. Supported providers: {', '.join(QUOTA_PROVIDERS)}.")
    if args.route_id is not None and args.state_dir is None:
        raise RuntimeError("Pass --state-dir to check the approved policy for --route-id.")
    try:
        if args.state_dir is not None and not state_database_exists(args.state_dir):
            raise RuntimeError("State root does not exist. Initialize it with chancery serve first.")
        with closing(State(args.state_dir, allow_upgrade=False)) if args.state_dir is not None else nullcontext() as state:
            env = clean_child_env()
            routes = resolve_routes(vars(args), env=env, include_agy=True)
            service = QuotaService(routes, RouteBinding.from_settings(vars(args)), state=state, env=env,
                                   codex_binary=args.codex_binary or "codex")
            quotas, errors = _read(service, tuple(dict.fromkeys(args.provider)), state)
    except ToolError as error:
        raise RuntimeError(str(error)) from error
    except (StateError, sqlite3.Error) as error:
        raise RuntimeError("The quota state root could not be read safely.") from error
    if args.json:
        print(json.dumps({"quotas": quotas, **({"errors": errors} if errors else {})}, indent=2))
    else:
        _report(quotas, errors)
    return int(bool(errors))


def register(subparsers):
    parser = subparsers.add_parser("quota", help="read quota for named providers")
    parser.add_argument("--provider", action="append", choices=QUOTA_PROVIDERS,
                        help="query this provider (repeatable)")
    parser.add_argument("--state-dir", help="read the approved policy and local usage from this state root")
    parser.add_argument("--route-id", help="bind the query to an approved policy route")
    parser.add_argument("--json", action="store_true", help="print the quota snapshot as JSON")
    add_route_options(parser)
    parser.add_argument("--codex-allow-permission", action="append", choices=PERMISSION_PAIRS,
                        metavar="SANDBOX/APPROVAL", help="apply a legacy Codex route restriction (repeatable)")
    parser.set_defaults(handler=_run)
