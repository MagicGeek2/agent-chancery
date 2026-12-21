"""Hook CLI commands."""

from contextvars import ContextVar
import json
import sqlite3
import sys
from contextlib import closing

from chancery.state import InvalidStateRoot, StateBusy, StateError, UnsafeStatePath, state_database_exists
from chancery.state.generation import open_state


def open_host_state(root, *, timeout):
    try:
        return open_state(root, timeout=timeout)
    except (InvalidStateRoot, UnsafeStatePath, StateBusy):
        raise
    except StateError as exc:
        raise InvalidStateRoot(str(exc)) from exc


HOOK_SETTINGS = ContextVar("hook_settings", default=None)


def _run(args):
    token = HOOK_SETTINGS.set(vars(args))
    try:
        return _handle(args)
    finally:
        HOOK_SETTINGS.reset(token)


def _handle(args):
    if args.hook_command == "watch" and args.ticket is not None:
        from .modeb_watch import run_ticket

        return run_ticket(args.state_dir, args.ticket, sys.stdout.buffer)
    try:
        payload = sys.stdin.buffer.read(8 * 1024 * 1024 + 1)
        if len(payload) > 8 * 1024 * 1024:
            return 0
        value = json.loads(payload)
        if args.hook_command == "codex":
            from .codex import hook

            output = sys.stdout.buffer
            return hook(args.state_dir, value, getattr(output, "raw", output))
        from . import claude

        mode = args.hook_command
        if not claude.needs_hook_state(value, mode, args.service) or not state_database_exists(args.state_dir):
            return 0
        window = {"watch": claude.WATCH_SECONDS, "identity": claude.IDENTITY_SECONDS,
                  "consume": claude.CONSUME_SECONDS, "catchup": claude.CATCHUP_SECONDS}[mode]
        if mode == "identity" and claude._identity_target(value, args.service) is None:
            window = claude.CATCHUP_SECONDS
        deadline = claude.time.monotonic() + window
        state = claude.retry_busy(deadline, lambda: open_host_state(args.state_dir, timeout=min(5, window)))
        with closing(state):
            return claude.hook(state, mode, value, sys.stderr.buffer, stdout=sys.stdout.buffer,
                               service=args.service, deadline=deadline)
    except (InvalidStateRoot, UnsafeStatePath):
        raise
    except (OSError, ValueError, RecursionError, RuntimeError, sqlite3.Error):
        return 0


def register(subparsers):
    parser = subparsers.add_parser("hook", help="process host hooks and ticket watches")
    commands = parser.add_subparsers(dest="hook_command", required=True)
    for name in ("watch", "consume", "identity", "catchup", "codex"):
        command = commands.add_parser(name)
        command.add_argument("--state-dir", required=True)
        if name in ("watch", "codex"):
            from chancery.cli import add_route_options

            add_route_options(command, template=True)
            command.add_argument("--caller-model", help="exact model ID of the current Antigravity lead")
        if name != "codex":
            command.add_argument("--service")
        if name == "watch":
            from chancery.codex_permissions import PERMISSION_PAIRS

            command.add_argument("--ticket", help="claim a native background watch without reading stdin")
            command.add_argument("--quota-route-digest", help="expected quota registration for this watch")
            command.add_argument("--codex-allow-permission", action="append", choices=PERMISSION_PAIRS)
        command.set_defaults(handler=_run)
