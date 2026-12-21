"""Digest-gated archival of positively identified Mode B Codex threads."""

from collections import Counter
from hashlib import sha256
import json
import sqlite3

from chancery.common import ToolError
from chancery.policy.store import inspect_policy_state
from chancery.state import StateError
from chancery.state.modeb_projection import select_operation
from chancery.state.modeb_store import ModeBState
from .codex_hygiene import archive, candidate


def register(commands):
    parser = commands.add_parser("codex", help="manage Codex sessions")
    command = parser.add_subparsers(required=True).add_parser("archive-legacy")
    command.add_argument("--state-dir", required=True)
    command.add_argument("--codex-binary", default="codex")
    command.add_argument("--codex-home")
    command.add_argument("--json", action="store_true")
    gate = command.add_mutually_exclusive_group(required=True)
    gate.add_argument("--dry-run", action="store_true")
    gate.add_argument("--confirm-digest")
    command.set_defaults(handler=run)


def _plan(_, db):
    pairs, excluded = [], Counter()
    for task, provider in db.execute("SELECT task_id,provider FROM task"):
        if provider != "codex":
            excluded["other_provider"] += 1
            continue
        native, issue = candidate(db, select_operation(db, task))
        if issue:
            excluded[issue] += 1
        else:
            pairs.append((task, native.session_id))
    pairs.sort()
    digest = sha256(json.dumps(pairs, separators=(",", ":")).encode()).hexdigest()
    return pairs, {"candidates": len(pairs), "excluded": excluded.total(),
                   "excluded_reasons": dict(excluded), "confirm_digest": digest}


def run(args):
    try:
        pairs, report = inspect_policy_state(args.state_dir, _plan)
        if not args.dry_run:
            if args.confirm_digest != report["confirm_digest"]:
                raise ToolError("confirm_digest_mismatch", "Run --dry-run again and review the new digest.")
            counts = dict(archived=0, already_archived=0, skipped=0, failed=0)
            with ModeBState.open(args.state_dir) as state:
                for task, thread in pairs:
                    status = archive(state, task, "legacy", expected=thread, options=vars(args))
                    counts[status if status in counts else "failed"] += 1
            report.update(counts)
    except (StateError, sqlite3.Error, OSError, ValueError, ToolError) as exc:
        report = {"code": exc.code if isinstance(exc, ToolError) else "state_unavailable"}
    print(json.dumps(report, sort_keys=True, indent=None if args.json else 2))
    return int("code" in report or bool(report.get("failed")))
