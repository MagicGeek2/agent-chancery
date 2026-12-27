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
    rename_subscription_tag,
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
        from .provider_bindings import probe_live_cc_switch

        policy = admission_view(snapshot, db).document
        cc_snap = probe_live_cc_switch(db)
        return project_subscription_tags(db, policy, providers=providers, cc_snapshot=cc_snap)

    try:
        view = inspect_policy_state(root, read)
    except (ToolError, StateError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc

    if args.json:
        print(dumps({"subscription_tags": view}))
        return 0

    for provider, info in view.items():
        active = info["active_tag"] or "-"
        active_name = f" ({info['active_display_name']})" if info.get("active_display_name") else ""
        status = " [QUARANTINED]" if info["quarantined"] else ""
        print(f"{provider}  active={active}{active_name}{status}  generation={info['generation']}")
        has_declared = any(item.get("declared") for item in info["tags"])
        for item in info["tags"]:
            mark = "*" if item["active"] else ("!" if not item.get("declared") and has_declared else " ")
            fp = "fp=bound" if item["fingerprint_bound"] else "fp=unbound"
            plan = item["plan"] or "-"
            name_part = f"  name={item['display_name']!r}" if item.get("display_name") else ""
            fee_part = (
                f"  fee={item['monthly_fee']} {item['currency']}"
                if item.get("monthly_fee") and item.get("currency")
                else ""
            )
            hint = (
                f"  (run: chancery subscription rename {provider} {item['tag']} <target-tag> --state-dir {args.state_dir})"
                if not item.get("declared") and has_declared
                else ""
            )
            print(
                f"  {mark} {item['tag']}{name_part}  plan={plan}{fee_part}  {fp}  "
                f"samples={item['sample_count']}  pages={item['page_count']}{hint}"
            )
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


def _cmd_rename(args) -> int:
    root = _require_state(args.state_dir)
    try:
        with closing(open_state(root)) as state:
            with policy_read(state) as (snapshot, db):
                policy = admission_view(snapshot, db).document
            result = rename_subscription_tag(state, policy, args.provider, args.source_tag, args.target_tag)
    except (ToolError, StateError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc
    if args.json:
        print(dumps(result))
    else:
        print(
            f"{result['provider']}  renamed={result['source_tag']} -> {result['target_tag']}  "
            f"merged_samples={result['merged_samples']}  fingerprints_rebound={result['fingerprints_rebound']}  "
            f"active_tag={result['active_tag'] or '-'}"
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

    rename_cmd = sub.add_parser(
        "rename",
        help="losslessly migrate an implicit default (e.g. codex-default) or named tag into a declared target tag",
    )
    rename_cmd.add_argument("provider", choices=EXECUTOR_PROVIDERS)
    rename_cmd.add_argument("source_tag")
    rename_cmd.add_argument("target_tag")
    rename_cmd.add_argument("--state-dir", required=True)
    rename_cmd.add_argument("--json", action="store_true")
    rename_cmd.set_defaults(handler=_cmd_rename)
