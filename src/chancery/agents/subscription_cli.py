"""CLI entry point for managing multi-subscription tags and quarantine buckets."""

from __future__ import annotations

from contextlib import closing
from pathlib import Path
import sqlite3

from chancery.common import ToolError, dumps
from chancery.policy.overrides import admission_view
from chancery.policy.store import inspect_policy_state, policy_read
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state import StateError, state_database_exists
from chancery.state.generation import open_state

from .subscription_tags import (
    claim_untagged_bucket,
    project_subscription_tags,
    use_subscription_tag,
)


def _require_state(state_dir: str) -> Path:
    if not state_database_exists(state_dir):
        raise RuntimeError("State root does not exist. Initialize it with chancery serve first.")
    return Path(state_dir).expanduser().absolute()


def _cmd_list(args) -> int:
    root = _require_state(args.state_dir)
    providers = (args.provider,) if args.provider else EXECUTOR_PROVIDERS

    def read(snapshot, db):
        policy = admission_view(snapshot, db).document
        return project_subscription_tags(db, policy, providers=providers)

    try:
        view = inspect_policy_state(root, read)
    except (ToolError, StateError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc

    if args.json:
        print(dumps({"subscription_tags": view}))
        return 0

    for provider, info in view.items():
        active = info["active_tag"] or "-"
        status = " [QUARANTINED]" if info["quarantined"] else ""
        print(f"{provider}  active={active}{status}  generation={info['generation']}")
        for item in info["tags"]:
            mark = "*" if item["active"] else " "
            fp = "fp=bound" if item["fingerprint_bound"] else "fp=unbound"
            plan = item["plan"] or "-"
            print(f"  {mark} {item['tag']}  plan={plan}  {fp}  samples={item['sample_count']}  pages={item['page_count']}")
        for bucket in info["untagged_buckets"]:
            mark = "*" if bucket["active"] else "!"
            plan = bucket["observed_plan"] or "-"
            print(
                f"  {mark} {bucket['bucket']}  plan={plan}  samples={bucket['sample_count']}  "
                f"(run: chancery subscription claim {provider} {bucket['bucket']} <target-tag> --state-dir {args.state_dir})"
            )
    return 0


def _cmd_use(args) -> int:
    root = _require_state(args.state_dir)
    try:
        with closing(open_state(root)) as state:
            with policy_read(state) as (snapshot, db):
                policy = admission_view(snapshot, db).document
            result = use_subscription_tag(state, policy, args.provider, args.tag, route_id=args.route_id)
    except (ToolError, StateError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc
    if args.json:
        print(dumps(result))
    else:
        print(
            f"{result['provider']}  active_tag={result['active_tag']}  "
            f"previous={result['previous_tag'] or '-'}  generation={result['generation']}"
        )
    return 0


def _cmd_claim(args) -> int:
    root = _require_state(args.state_dir)
    try:
        with closing(open_state(root)) as state:
            with policy_read(state) as (snapshot, db):
                policy = admission_view(snapshot, db).document
            result = claim_untagged_bucket(state, policy, args.provider, args.bucket, args.target_tag)
    except (ToolError, StateError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc
    if args.json:
        print(dumps(result))
    else:
        print(
            f"{result['provider']}  claimed={result['claimed_bucket']} -> {result['target_tag']}  "
            f"merged_samples={result['merged_samples']}  fingerprint_bound={result['fingerprint_bound']}"
        )
    return 0


def register(subparsers):
    parser = subparsers.add_parser("subscription", help="manage multi-subscription tags and quarantine buckets")
    sub = parser.add_subparsers(dest="subscription_command", required=True)

    list_cmd = sub.add_parser("list", help="inspect active subscription tags, bindings and untagged buckets (read-only)")
    list_cmd.add_argument("--state-dir", required=True)
    list_cmd.add_argument("--provider", choices=EXECUTOR_PROVIDERS)
    list_cmd.add_argument("--json", action="store_true")
    list_cmd.set_defaults(handler=_cmd_list)

    use_cmd = sub.add_parser("use", help="switch the active subscription tag for a provider")
    use_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    use_cmd.add_argument("tag")
    use_cmd.add_argument("--state-dir", required=True)
    use_cmd.add_argument("--route-id")
    use_cmd.add_argument("--json", action="store_true")
    use_cmd.set_defaults(handler=_cmd_use)

    claim_cmd = sub.add_parser("claim", help="losslessly claim an untagged quarantine bucket into a target tag")
    claim_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    claim_cmd.add_argument("bucket")
    claim_cmd.add_argument("target_tag")
    claim_cmd.add_argument("--state-dir", required=True)
    claim_cmd.add_argument("--json", action="store_true")
    claim_cmd.set_defaults(handler=_cmd_claim)
