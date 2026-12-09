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
    "agents": ("chancery.agents.cli", "probe and inspect the local agent inventory"),
    "guide": ("chancery.guide", "read the installed version's delegation guide"),
    "release": ("chancery.release", "switch between staged Chancery versions"),
    "setup": ("chancery.setup", "configure Chancery for the user or a project"),
    "permission": ("chancery.permissions.cli", "fetch native permission evidence"),
    "policy": ("chancery.policy.cli", "show or change delegation policy"),
    "quota": ("chancery.agents.quota_cli", "read quota for named providers"),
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


def add_state_generation_option(parser):
    parser.add_argument("--state-generation", choices=("root-v0.2.6", "mode-b/1"),
                        help="choose the generation when creating an empty state root")


def _start_options(parser, *, template):
    parser.add_argument("--state-dir", required=not template, default="<STATE_ROOT>")
    add_state_generation_option(parser)
    add_route_options(parser, template=template)
    for flag in HOST_FLAGS:
        parser.add_argument(_flag(flag), action="store_true")
    parser.add_argument("--receipt-format", choices=("legacy", "compact-v1"))
    parser.add_argument("--inline-answer-chars", type=int, choices=range(513), default=0, metavar="0..512")


def _template_args(settings):
    args = ["serve", "--state-dir", settings["state_dir"], "--caller-family", settings["client"]]
    if settings.get("state_generation"):
        args.extend(("--state-generation", settings["state_generation"]))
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
        from chancery.native.env import clean_child_env, is_callee_subprocess, service_child_environment

        stack.enter_context(service_child_environment())
        from chancery.api import stdio
        from chancery.agents.catalog import AgentObservations
        from chancery.agents.probe import gather, service_probe_storage
        from chancery.agents.routes import resolve_routes
        from chancery.common import ToolError
        from chancery.policy.selection import RouteBinding, check_provider_route
        from chancery.policy.store import load_policy_snapshot
        from chancery.state import StateError
        from chancery.state.generation import open_state
        from chancery.state.modeb_store import ModeBState
        from chancery.state.v026_schema import SCHEMA_VERSION as POLICY_SCHEMA_VERSION
        from chancery.tasks import TaskService
        from chancery.usage.collector import Collector

        try:
            state = open_state(args.state_dir, requested=args.state_generation)
        except (OSError, StateError, sqlite3.Error) as exc:
            raise RuntimeError(f"Could not open the state database during startup: {exc}. "
                               "Check --state-dir and reconnect after resolving the state issue.") from exc
        try:
            settings = vars(args)
            settings["callee_subprocess"] = is_callee_subprocess()
            modeb = isinstance(state, ModeBState)
            with state.read() as db:
                if modeb:
                    from chancery.state.modeb_schema import read_meta

                    cut = read_meta(db, "generation", "cut") or {}
                    if cut.get("lineage", {}).get("activation") == "offline_prepared":
                        raise StateError("Migrated Mode B root is prepared for offline reads and awaits activation")
                active_policy = modeb or db.execute("PRAGMA user_version").fetchone()[0] >= POLICY_SCHEMA_VERSION
            if active_policy:
                settings["policy_binding"] = RouteBinding.from_settings(settings)
                settings["agent_observations"] = AgentObservations()
            routes = resolve_routes(settings, include_agy=active_policy)
            probe_routes = routes
            if active_policy:
                # Claude is a caller only, so its discovery is outside executor policy.
                probe_routes = {name: route for name, route in routes.items() if name == "claude"}
                try:
                    policy = load_policy_snapshot(state.root).document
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
                family: {"path": routes[family].path, "version": probe.version, "probe": probe.probe,
                         "source": "service_start", "observed_at": observed_at, "stale": probe.timed_out,
                         "started_on_timeout": probe.started_on_timeout}
                for family, probe in probes.items()
            }
            with service_probe_storage(state, routes, probes, observed_at):
                tasks = TaskService(state, settings)
                with Collector(state, tasks.usage_wake, tasks.stopped):
                    return stdio.Server(state, tasks, settings, source).run()
        finally:
            state.close()


def _parser(command):
    from chancery.api.identity import CALLER_FAMILIES
    from chancery.codex_permissions import PERMISSION_PAIRS

    parser = argparse.ArgumentParser(prog="chancery")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="subcommand", required=True)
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
    subparsers.add_parser("seal-source", help="seal bytecode in a staged managed release").set_defaults(
        handler=_seal_source,
    )

    config = subparsers.add_parser("config", help="print a host configuration template")
    _start_options(config, template=True)
    config.add_argument("--client", choices=("codex", "claude"), default="codex")
    config.add_argument("--command", default="<CHANCERY_BIN>")
    config.add_argument("--cwd")
    config.add_argument("--startup-timeout-sec", type=_positive_seconds, default=15)
    config.add_argument("--tool-timeout-sec", type=_positive_seconds, default=45)
    config.add_argument("--supports-parallel-tool-calls", action=argparse.BooleanOptionalAction, default=True)
    config.set_defaults(handler=_config)

    for name, (module, description) in COMMAND_MODULES.items():
        if name == command:
            import_module(module).register(subparsers)
        else:
            subparsers.add_parser(name, help=description)
    return parser


def _check_legacy_cli(args):
    if args.subcommand not in {"agents", "quota"} or not getattr(args, "state_dir", None):
        return
    from chancery.state import StateError
    from chancery.state.classify import MODEB_FORMAT, classify_root

    classification = classify_root(args.state_dir)
    if classification.kind == "abnormal":
        raise StateError(classification.reason)
    if classification.kind == MODEB_FORMAT:
        raise StateError(f"The {args.subcommand} entry requires its Mode B adapter")


def main(argv=None):
    arguments = sys.argv[1:] if argv is None else argv
    args = _parser(arguments[0] if arguments else None).parse_args(arguments)
    try:
        _check_legacy_cli(args)
        return args.handler(args) or 0
    except (OSError, RuntimeError) as exc:
        print(f"chancery: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
