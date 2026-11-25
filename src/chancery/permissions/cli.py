"""Fetch a retained original without opening the task service."""

import json
from pathlib import Path
import sys

from .source import atomic_output, verified_source


def register(subparsers):
    parser = subparsers.add_parser("permission", help="read a fixed original permission request")
    actions = parser.add_subparsers(dest="permission_command", required=True)
    fetch = actions.add_parser("fetch", help="verify and copy exact permission source bytes")
    for name in ("snapshot-file", "output", "task-id", "request-id", "expected-source-sha256"):
        fetch.add_argument("--" + name, required=True, type=Path if name in {"snapshot-file", "output"} else str)
    fetch.set_defaults(handler=_fetch)


def _fetch(args):
    digest = args.expected_source_sha256
    try:
        raw, _, value = verified_source(args.snapshot_file, digest, task_id=args.task_id, request_id=args.request_id)
        atomic_output(args.output, raw)
    except (OSError, ValueError, RecursionError) as exc:
        print(f"permission fetch: {exc}", file=sys.stderr)
        return 2
    print(json.dumps({"ok": True, "task_id": args.task_id, "request_id": args.request_id,
                      "source_snapshot_sha256": digest, "bytes": len(raw), "updates": value["update_count"]}))
    return 0
