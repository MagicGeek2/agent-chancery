"""Read quota for the provider routes named on the command line."""

from contextlib import closing, nullcontext
from datetime import UTC, datetime
import json
import math
import sqlite3
from pathlib import Path
from time import monotonic, sleep

from chancery.cli import add_route_options
from chancery.codex_permissions import PERMISSION_PAIRS
from chancery.common import ToolError, dumps, fingerprint
from chancery.native.env import clean_child_env
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.overrides import admission_view
from chancery.policy.selection import RouteBinding
from chancery.policy.store import inspect_policy_state, policy_read
from chancery.state import (
    StateBusy, StateError, is_maintenance_pending_error, is_terminal_state_error, state_database_exists, write_busy,
)
from chancery.state.generation import open_state
from chancery.state.modeb_store import ModeBError
from chancery.usage.budget import cost_lines, policy_usage

from .quota import NATIVE_SOURCES, QUOTA_PROVIDERS
from .quota_alerts import lead_group, pools
from .quota_cache import ProbeBinding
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
        if costs := quota.get("cost_budget"):
            for line in cost_lines(costs, provider):
                print(f"  {line}")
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


def _read(service, providers, state, *, root=None, projections=None, model=None, refresh=False):
    from chancery.api.modeb_info import cli_alerts, quota_projections

    root = state.root if state else root
    errors = {}
    if refresh:
        for provider in providers:
            try:
                service.refresh(provider)
            except ToolError as error:
                errors[provider] = error.body()

    def project(snapshot, db):
        if snapshot is None:
            policy, usage, catalog = parse_policy(INITIAL_POLICY), {}, None
        else:
            snapshot = admission_view(snapshot, db)
            policy, catalog = snapshot.document, snapshot.catalog_path
            usage = policy_usage(db, policy, service.utc_clock(), providers=providers, state_root=root)
        if projections is not None:
            projections.update(cli_alerts(db, service, policy, providers, model=model, catalog_path=catalog))
        quotas = {}
        for provider in providers:
            try:
                quotas.update(service.read(policy, usage, (provider,), strict=True, db=db))
                errors.pop(provider, None)
            except ToolError as error:
                errors[provider] = error.body()
        if projections is not None:
            projections.update(quota_projections(db, service, policy, quotas, usage,
                                                 catalog_path=catalog, providers=providers))
        return quotas, errors

    if state is not None:
        with policy_read(state) as (snapshot, db):
            return project(snapshot, db)
    return inspect_policy_state(root, project) if root else project(None, None)


def _watch_line(event):
    """Use an opaque scope when a route label would overflow the NDJSON frame."""
    line = dumps(event)
    if len(line.encode()) + 1 <= 1024:
        return line
    short = event.copy()
    short["scope_id"] = fingerprint([short.pop("route_id"), short.pop("account_scope")])
    return dumps(short)


def _watch(service, providers, state, *, interval, max_rounds=None, model=None):
    if not math.isfinite(interval) or interval <= 0 or max_rounds is not None and max_rounds < 1:
        raise RuntimeError("Use a positive --interval and --max-rounds.")
    if any(name not in NATIVE_SOURCES for name in providers):
        raise RuntimeError("Watch requires a provider with native quota.")
    generation = state.generation if state else None
    seen = {}
    bindings = {}

    def check(events=None):
        if state and state.generation != generation:
            return False
        with policy_read(state) if state else nullcontext((None, None)) as (snapshot, db):
            policy = admission_view(snapshot, db).document if snapshot else parse_policy(INITIAL_POLICY)
            if not policy.quota_alert.enabled or not all(service.allowed(policy, name) for name in providers):
                return False
            groups = {}
            for name in providers:
                key = service.route_key(name)
                groups[name] = lead_group(service, name, model, snapshot.catalog_path if snapshot else None)
                if name not in bindings:
                    bindings[name] = ProbeBinding.capture(db, key, policy), groups[name]
                else:
                    expected, group = bindings[name]
                    if groups[name] != group:
                        return False
                    expected.verify(db, key, policy)
            if events is not None:
                pools(service, policy, db, providers, events=events, groups=groups)
            return True

    try:
        rounds = 0
        while True:
            try:
                for provider in providers:
                    if not check():
                        return 0
                    expected, group = bindings[provider]
                    if group is not None:
                        service.watch_refresh(provider, expected=expected)
                if not any(group for _, group in bindings.values()):
                    break
                events = []
                if not check(events):
                    break
                for event in events:
                    key = event["provider"], event["quota_group"], event["window"]
                    if seen.get(key) != event["event_id"]:
                        # The preceding flush may have blocked across revocation or expiry.
                        current = []
                        if not check(current):
                            return 0
                        verified = next((row for row in current if row["event_id"] == event["event_id"]), None)
                        if verified:
                            print(_watch_line(verified), flush=True)
                            seen[key] = verified["event_id"]
                rounds += 1
                if rounds == max_rounds:
                    break
                until = monotonic() + interval
                while (remaining := until - monotonic()) > 0:
                    sleep(min(remaining, 1))
                    if remaining > 1 and not check():
                        return 0
            except (StateError, sqlite3.OperationalError) as exc:
                if not is_terminal_state_error(exc) and (
                    isinstance(exc, StateBusy)
                    or is_maintenance_pending_error(exc)
                    or (isinstance(exc, ModeBError) and exc.code == "busy")
                    or write_busy(exc)
                ):
                    sleep(min(interval, 2.0))
                    continue
                raise
    except (KeyboardInterrupt, BrokenPipeError):
        return 0
    except (StateError, FileNotFoundError, NotADirectoryError):
        # The original state handle is fenced. Never reopen on a new root.
        return 0
    except ToolError as error:
        if error.code in ("policy_unavailable", "busy"):
            raise
        return 0
    finally:
        service.stop()
    return 0


def _run(args):
    if not args.provider:
        raise RuntimeError(f"Specify --provider for each route to query. Supported providers: {', '.join(QUOTA_PROVIDERS)}.")
    if args.route_id is not None and args.state_dir is None:
        raise RuntimeError("Pass --state-dir to check the approved policy for --route-id.")
    try:
        if args.state_dir is not None and not state_database_exists(args.state_dir):
            raise RuntimeError("State root does not exist. Initialize it with chancery serve first.")
        root = Path(args.state_dir).expanduser().absolute() if args.state_dir else None
        writable = root and (args.watch or args.refresh)
        with closing(open_state(root)) if writable else nullcontext() as state:
            env = clean_child_env()
            routes = resolve_routes(vars(args), env=env, include_agy=True)
            service = QuotaService(routes, RouteBinding.from_settings(vars(args)), state=state, env=env,
                                   codex_binary=args.codex_binary or "codex")
            if args.watch:
                return _watch(service, tuple(dict.fromkeys(args.provider)), state,
                              interval=args.interval, max_rounds=args.max_rounds, model=args.caller_model)
            projections = {} if args.json else None
            quotas, errors = _read(service, tuple(dict.fromkeys(args.provider)), state, root=root,
                                   projections=projections, model=args.caller_model, refresh=args.refresh)
    except ToolError as error:
        raise RuntimeError(str(error)) from error
    except (StateError, sqlite3.Error) as error:
        raise RuntimeError("The quota state root could not be read safely.") from error
    if args.json:
        payload = {"quotas": quotas, **projections, **({"errors": errors} if errors else {})}
        if getattr(args, "compact", False):
            from chancery.api.compact import compact_quota_payload, dumps_compact

            print(dumps_compact(compact_quota_payload(payload)))
        else:
            print(json.dumps(payload, indent=2))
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
    parser.add_argument("--compact", action="store_true",
                        help="omit empty/null optional fields and whitespace when used with --json")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--refresh", action="store_true", help="probe named providers before reading (default: cached only)")
    mode.add_argument("--cached", action="store_true", help="read existing observations without probing")
    mode.add_argument("--watch", action="store_true", help="monitor native quota transitions in foreground (NDJSON)")
    parser.add_argument("--interval", type=float, default=30, help="seconds between watch rounds")
    parser.add_argument("--max-rounds", type=int, help="stop the watcher after this many rounds")
    parser.add_argument("--caller-model", help="exact model ID of the current Antigravity lead")
    add_route_options(parser)
    parser.add_argument("--codex-allow-permission", action="append", choices=PERMISSION_PAIRS,
                        metavar="SANDBOX/APPROVAL", help="apply a legacy Codex route restriction (repeatable)")
    parser.set_defaults(handler=_run)
