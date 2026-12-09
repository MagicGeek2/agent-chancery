"""Hook CLI commands."""

import json
import sqlite3
import sys
from contextlib import closing

from chancery.state import InvalidStateRoot, UnsafeStatePath, state_database_exists
from chancery.state.generation import open_state, state_generation


def open_host_state(root, *, timeout, allow_upgrade=True, requested=None):
    return open_state(root, requested=requested, allow_upgrade=allow_upgrade, timeout=timeout)


def _run(args):
    requested = getattr(args, "state_generation", None)
    if requested is not None:
        state_generation(args.state_dir, requested)
    if args.hook_command == "watch" and args.ticket is not None:
        from .watch import run_ticket

        return run_ticket(args.state_dir, args.ticket, sys.stdout.buffer, requested=requested)
    try:
        payload = sys.stdin.buffer.read(8 * 1024 * 1024 + 1)
        if len(payload) > 8 * 1024 * 1024:
            return 0
        value = json.loads(payload)
        if args.hook_command == "codex":
            from .codex import hook

            output = sys.stdout.buffer
            return hook(args.state_dir, value, getattr(output, "raw", output), requested=requested)
        from . import claude

        mode = args.hook_command
        if not claude.needs_hook_state(value, mode, args.service) or not state_database_exists(args.state_dir):
            return 0
        window = {"watch": claude.WATCH_SECONDS, "identity": claude.IDENTITY_SECONDS,
                  "consume": claude.CONSUME_SECONDS, "catchup": claude.CATCHUP_SECONDS}[mode]
        if mode == "identity" and claude._identity_target(value, args.service) is None:
            window = claude.CATCHUP_SECONDS
        deadline = claude.time.monotonic() + window
        state = claude.retry_busy(deadline, lambda: open_host_state(args.state_dir, timeout=min(5, window),
                                                                  requested=requested))
        with closing(state):
            return claude.hook(state, mode, value, sys.stderr.buffer, stdout=sys.stdout.buffer,
                               service=args.service, deadline=deadline)
    except (InvalidStateRoot, UnsafeStatePath):
        raise
    except (OSError, ValueError, RecursionError, RuntimeError, sqlite3.Error):
        return 0


def register(subparsers):
    from chancery.cli import add_state_generation_option

    parser = subparsers.add_parser("hook", help="process host hooks and ticket watches")
    commands = parser.add_subparsers(dest="hook_command", required=True)
    for name in ("watch", "consume", "identity", "catchup", "codex"):
        command = commands.add_parser(name)
        command.add_argument("--state-dir", required=True)
        add_state_generation_option(command)
        if name != "codex":
            command.add_argument("--service")
        if name == "watch":
            command.add_argument("--ticket", help="claim a native background watch without reading stdin")
        command.set_defaults(handler=_run)
