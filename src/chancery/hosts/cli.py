"""Hook CLI commands."""

import json
import sqlite3
import sys
from contextlib import closing

from chancery.state import InvalidStateRoot, State, UnsafeStatePath, state_database_exists


def _run(args):
    try:
        payload = sys.stdin.buffer.read(8 * 1024 * 1024 + 1)
        if len(payload) > 8 * 1024 * 1024:
            return 0
        if args.hook_command == "codex":
            from .codex import hook

            output = sys.stdout.buffer
            return hook(args.state_dir, json.loads(payload), getattr(output, "raw", output))
        from .claude import hook

        if not state_database_exists(args.state_dir):
            return 0
        value = json.loads(payload)
        with closing(State(args.state_dir)) as state:
            return hook(state, args.hook_command, value, sys.stderr.buffer, service=args.service)
    except (InvalidStateRoot, UnsafeStatePath):
        raise
    except (OSError, ValueError, RecursionError, RuntimeError, sqlite3.Error):
        return 0


def register(subparsers):
    parser = subparsers.add_parser("hook", help="process a Codex or Claude Code hook event")
    commands = parser.add_subparsers(dest="hook_command", required=True)
    for name in ("watch", "consume", "identity", "codex"):
        command = commands.add_parser(name)
        command.add_argument("--state-dir", required=True)
        if name != "codex":
            command.add_argument("--service")
        command.set_defaults(handler=_run)
