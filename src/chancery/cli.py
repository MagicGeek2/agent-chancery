"""Installed command-line entry point for Agent Chancery."""

import argparse
from contextlib import ExitStack
from importlib import import_module
import json
import math
import os
import sys

from chancery import __version__


START_OPTIONS = (
    ("agy_binary", None, None),
    ("grok_binary", None, None),
    ("grok_home", None, None),
    ("kimi_binary", "kimi", None),
    ("kimi_permission_mode", None, ("default", "yolo", "auto")),
    ("dsh_binary", "dsh", None),
    ("dsh_home", None, None),
    ("dsh_permission_policy", None, ("auto-approve", "reject")),
    ("codex_binary", "codex", None),
    ("codex_home", None, None),
    ("codex_queue_binary", "codex", None),
)
HOST_FLAGS = {"codex_desktop_notify": "codex", "claude_hook_wake": "claude"}
COMMAND_MODULES = {
    "codex": ("chancery.tasks.codex_legacy", "manage Codex sessions"),
    "observations": ("chancery.feedback.observations", "manage personal model observations"),
    "control": ("chancery.control", "inspect Mode B policy, tasks, budgets and local program health"),
    "agents": ("chancery.agents.cli", "probe and inspect the local agent inventory"),
    "guide": ("chancery.guide", "read the installed version's delegation guide"),
    "release": ("chancery.release", "switch between staged Chancery versions"),
    "setup": ("chancery.setup", "configure Chancery for the user or a project"),
    "permission": ("chancery.permissions.cli", "fetch native permission evidence"),
    "policy": ("chancery.policy.cli", "show or change delegation policy"),
    "quota": ("chancery.agents.quota_cli", "read quota for named providers"),
    "channel": ("chancery.agents.channel_cli", "inspect and bind PAYG API channels, claims and cash exposure"),
    "subscription": ("chancery.agents.subscription_cli", "manage multi-subscription tags and quarantine buckets"),
    "hook": ("chancery.hosts.cli", "handle Codex and Claude Code hooks"),
    "state": ("chancery.state.maintenance", "verify and maintain a state root"),
    "ps": ("chancery.tasks.ps", "inspect tasks and delegation slots in a state root"),
    "usage": ("chancery.usage.cli", "import and report usage"),
    "issue": ("chancery.feedback.cli", "manage the user-level issue inbox"),
    "review": ("chancery.feedback.review", "review local evidence without starting providers"),
}


def _positive_seconds(value):
    try:
        seconds = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected positive finite seconds") from exc
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("expected positive finite seconds")
    return seconds


def _flag(name):
    return "--" + name.replace("_", "-")


def add_route_options(parser, *, template=False):
    for name, default, choices in START_OPTIONS:
        if name == "dsh_home" and not template:
            default = os.environ.get("DSH_HOME") or "~/.dsh"
        parser.add_argument(_flag(name), default=argparse.SUPPRESS if template else default, choices=choices,
                            help="Antigravity CLI executable (default: agy on PATH)" if name == "agy_binary" else None)


def _start_options(parser, *, template):
    parser.add_argument("--state-dir", required=not template, default="<STATE_ROOT>")
    add_route_options(parser, template=template)
    for flag in HOST_FLAGS:
        parser.add_argument(_flag(flag), action="store_true")
    parser.add_argument("--receipt-format", choices=("legacy", "compact-v1"))
    parser.add_argument("--inline-answer-chars", type=int, choices=range(513), default=0, metavar="0..512")


def _template_args(settings):
    args = ["serve", "--state-dir", settings["state_dir"], "--caller-family", settings["client"]]
    for name, _, _ in START_OPTIONS:
        if name in settings:
            args.extend((_flag(name), settings[name]))
    args.extend(_flag(name) for name, host in HOST_FLAGS.items() if settings[name] and host == settings["client"])
    for name in ("receipt_format", "inline_answer_chars"):
        if settings[name]:
            args.extend((_flag(name), str(settings[name])))
    return args


def _toml_string(text):
    return json.dumps(text, ensure_ascii=False).replace("\x7f", "\\u007f")


def _config(args):
    import shlex

    settings = vars(args)
    codex_hooks = args.client == "codex" and args.codex_desktop_notify
    if codex_hooks:
        from pathlib import Path

        base = Path(args.cwd or ".").expanduser().absolute()
        if args.state_dir != "<STATE_ROOT>":
            args.state_dir = str(base / Path(args.state_dir).expanduser())
        if "/" in args.command:
            args.command = str(base / Path(args.command).expanduser())
    cli_args = _template_args(settings)
    if args.client == "codex":
        if codex_hooks:
            print("# Project .codex/config.toml. Install all three hook entries together.")
        print("[mcp_servers.agent_chancery]")
        print(f"command = {_toml_string(args.command)}")
        print(f"args = [{', '.join(_toml_string(text) for text in cli_args)}]")
        if args.cwd is not None:
            print(f"cwd = {_toml_string(args.cwd)}")
        print(f"startup_timeout_sec = {args.startup_timeout_sec}")
        print(f"tool_timeout_sec = {args.tool_timeout_sec}")
        print(f"supports_parallel_tool_calls = {str(args.supports_parallel_tool_calls).lower()}")
        if codex_hooks:
            command = _toml_string(shlex.join([args.command, "hook", "codex", "--state-dir", args.state_dir]))
            for event, timeout in (("UserPromptSubmit", 5), ("Stop", 5), ("Interrupt", 2)):
                print(f"\n[[hooks.{event}]]")
                print(f'hooks = [{{ type = "command", command = {command}, timeout = {timeout} }}]')
        return 0

    print(shlex.join(["claude", "mcp", "add", "--scope", "user", "--transport", "stdio",
                     "agent_chancery", "--", args.command, *cli_args]))
    print("\n# .mcp.json")
    print(json.dumps({"mcpServers": {"agent_chancery": {
        "type": "stdio", "command": args.command, "args": cli_args,
    }}}, ensure_ascii=False, indent=2))
    if args.claude_hook_wake:
        hook = [args.command, "hook"]
        state = ["--state-dir", args.state_dir]
        document = json.dumps({"hooks": {"PostToolUse": [{
            "matcher": "^mcp__agent_chancery__(dispatch|followup|respond)$",
            "hooks": [{"type": "command", "command": shlex.join([*hook, "watch", *state]),
                       "asyncRewake": True, "timeout": 3600}],
        }, {
            "matcher": "^mcp__agent_chancery__(status|wait|result)$",
            "hooks": [{"type": "command", "command": shlex.join([*hook, "consume", *state]),
                       "timeout": 5}],
        }]}}, ensure_ascii=False, indent=2)
        for path in (".claude/settings.local.json", "~/.claude/settings.json"):
            print(f"\n# {path} (install in one location)")
            print(document)
    return 0


def _seal_source(_args):
    from chancery.api.release_cache import seal

    try:
        count = seal()
    except (SyntaxError, ValueError) as exc:
        raise RuntimeError(str(exc)) from exc
    print(f"Sealed source bytecode for {count} Chancery modules.")


def _serve(args):
    import sqlite3

    from chancery.api.release_cache import ReleaseCache
    from chancery.api.source import SourceIdentity

    source = SourceIdentity(ReleaseCache.open())
    with ExitStack() as stack:
        source.start()
        stack.callback(source.close)
        from chancery.native.env import DelegationContext, clean_child_env, is_callee_subprocess, service_child_environment

        stack.enter_context(service_child_environment())
        from chancery.api import stdio
        from chancery.agents.catalog import AgentObservations
        from chancery.agents.probe import gather, service_probe_storage, service_program
        from chancery.agents.routes import resolve_routes
        from chancery.common import ToolError
        from chancery.policy.selection import RouteBinding, check_provider_route
        from chancery.policy.store import policy_snapshot
        from chancery.state import StateError
        from chancery.state.generation import open_state
        from chancery.tasks.modeb import ModeBTaskService
        from chancery.usage.collector import Collector

        try:
            from chancery.state.maintenance import recover_interrupted_switch

            recover_interrupted_switch(args.state_dir)
            state = open_state(args.state_dir)
        except (OSError, StateError, sqlite3.Error) as exc:
            raise RuntimeError(f"Could not open the state database during startup: {exc}. "
                               "Check --state-dir and reconnect after resolving the state issue.") from exc
        try:
            settings = vars(args)
            settings["delegation_context"] = DelegationContext.from_environment()
            settings["callee_subprocess"] = is_callee_subprocess()
            settings["policy_binding"] = RouteBinding.from_settings(settings)
            settings["agent_observations"] = AgentObservations()
            routes = resolve_routes(settings, include_agy=True)
            # Claude is a caller only, so its discovery is outside executor policy.
            probe_routes = {name: route for name, route in routes.items() if name == "claude"}
            try:
                policy = policy_snapshot(state).document
            except ToolError:
                # Keep MCP available for local diagnostics and history.
                pass
            else:
                for name, route in routes.items():
                    if name == "claude":
                        continue
                    try:
                        check_provider_route(policy, name, settings["policy_binding"])
                    except ToolError:
                        continue
                    probe_routes[name] = route
            observed_at, probes, _ = gather(probe_routes, env=clean_child_env(), mode="service_start")
            settings["agent_routes"] = routes
            settings["agent_programs"] = {
                family: service_program(routes[family], probe, observed_at)
                for family, probe in probes.items()
            }
            with service_probe_storage(state, routes, probes, observed_at):
                tasks = ModeBTaskService(state, settings)
                with Collector(state, tasks.usage_wake, tasks.stopped):
                    return stdio.Server(state, tasks, settings, source).run()
        finally:
            state.close()


class _JsonParser(argparse.ArgumentParser):
    def error(self, message):
        raise argparse.ArgumentError(None, message)


def _register_serve(subparsers):
    from chancery.api.identity import CALLER_FAMILIES
    from chancery.codex_permissions import PERMISSION_PAIRS

    serve = subparsers.add_parser("serve", help="serve MCP over stdio")
    _start_options(serve, template=False)
    serve.add_argument("--route-id", help="bind the server to an approved policy route")
    serve.add_argument("--claude-binary", default="claude")
    serve.add_argument("--caller-family", choices=CALLER_FAMILIES)
    serve.add_argument("--dsh-web-scheduled-check", action="store_true",
                       help="use one-shot checks on a DSH Web registration with unavailable event wake")
    serve.add_argument("--codex-allow-permission", action="append", choices=PERMISSION_PAIRS,
                       metavar="SANDBOX/APPROVAL", help="allow one explicit Codex permission combination (repeatable)")
    serve.set_defaults(handler=_serve)


def _register_close(subparsers):
    close = subparsers.add_parser("close", help="close a finished local delegation")
    close.add_argument("--state-dir", required=True)
    close.add_argument("task_id")
    close.add_argument("--local-only", action="store_true", help="detach locally without native archive")
    close.add_argument("--codex-binary", default="codex")
    close.add_argument("--codex-home")
    close.add_argument("--json", action="store_true")
    close.set_defaults(handler=_close)


def _register_seal_source(subparsers):
    subparsers.add_parser("seal-source", help="seal bytecode in a staged managed release").set_defaults(
        handler=_seal_source,
    )


def _register_config(subparsers):
    config = subparsers.add_parser("config", help="print a host configuration template")
    _start_options(config, template=True)
    config.add_argument("--client", choices=("codex", "claude"), default="codex")
    config.add_argument("--command", default="<CHANCERY_BIN>")
    config.add_argument("--cwd")
    config.add_argument("--startup-timeout-sec", type=_positive_seconds, default=15)
    config.add_argument("--tool-timeout-sec", type=_positive_seconds, default=45)
    config.add_argument("--supports-parallel-tool-calls", action=argparse.BooleanOptionalAction, default=True)
    config.set_defaults(handler=_config)


_BUILTIN_REGISTRARS = {
    "serve": _register_serve,
    "close": _register_close,
    "seal-source": _register_seal_source,
    "config": _register_config,
}


def _parser(command, *, json_errors=False):
    parser = (_JsonParser if json_errors else argparse.ArgumentParser)(prog="chancery")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    # Fast path for a single known subcommand: avoid building 21 unused subparsers and
    # importing unused modules on every CLI invocation.
    if command in _BUILTIN_REGISTRARS:
        _BUILTIN_REGISTRARS[command](subparsers)
        return parser
    if command in COMMAND_MODULES:
        import_module(COMMAND_MODULES[command][0]).register(subparsers)
        return parser

    for registrar in _BUILTIN_REGISTRARS.values():
        registrar(subparsers)
    for name, (module, description) in COMMAND_MODULES.items():
        subparsers.add_parser(name, help=description)
    return parser


def _close(args):
    import sqlite3

    from chancery.common import ToolError
    from chancery.control import close_task
    from chancery.state import StateError
    from chancery.state.modeb_store import ModeBError

    try:
        receipt = close_task(args.state_dir, args.task_id, local_only=args.local_only, options=vars(args))
    except (ToolError, StateError, OSError, sqlite3.Error, ValueError, TypeError) as exc:
        code = exc.code if isinstance(exc, ModeBError) else "state_unavailable"
        error = exc if isinstance(exc, ToolError) else ToolError(code, str(exc), task_id=args.task_id)
        print(json.dumps(error.body()) if args.json else str(error), file=sys.stdout if args.json else sys.stderr)
        return 1
    print(json.dumps(receipt) if args.json else f"Closed local delegation {args.task_id}")


def _check_inspector_root(args):
    if args.subcommand not in {"agents", "quota"} or not getattr(args, "state_dir", None):
        return
    from chancery.state import StateError
    from chancery.state.classify import classify_root

    classification = classify_root(args.state_dir)
    if classification.reason:
        raise StateError(classification.reason)


def main(argv=None):
    arguments = sys.argv[1:] if argv is None else argv
    command = arguments[0] if arguments else None
    try:
        args = _parser(command, json_errors=command in ("close", "codex") and "--json" in arguments).parse_args(arguments)
    except argparse.ArgumentError as exc:
        print(json.dumps({"code": "invalid_params", "message": str(exc)}))
        return 2
    try:
        _check_inspector_root(args)
        return args.handler(args) or 0
    except (OSError, RuntimeError) as exc:
        print(f"chancery: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
