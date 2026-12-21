"""Usage command registration for the installed CLI."""

import argparse
from contextlib import closing, nullcontext
import json
from pathlib import Path
import sqlite3

from chancery.policy.config import PricingPreferences, parse_policy, preview_pricing, pricing_options
from chancery.policy.store import read_file
from chancery.state.generation import open_state

from .callers import named_batches
from .ledger import Importer
from .manifest import Manifest
from .pricing import Pricing
from .report import SCHEMA, claude_report, ledger_report_at
from .source import PROVIDERS, relative_path, utc, write_new


IMPORT_SCHEMA = "agent-chancery-usage-import-v1"


def _timestamp(value):
    normalized = utc(value)
    if normalized is None:
        raise argparse.ArgumentTypeError("expected a timestamp with a timezone")
    return normalized


def _mode(args):
    manifest = args.manifest is not None
    claude = bool(args.claude_session)
    codex = bool(getattr(args, "codex_rollout", ()))
    ledger = args.command == "report" and args.state_dir is not None
    if sum((manifest, claude, codex, ledger)) != 1:
        raise ValueError("select exactly one usage source mode")
    if manifest and not args.evidence_root:
        raise ValueError("--manifest requires --evidence-root")
    if args.evidence_root and not (manifest or claude and args.command == "report"):
        raise ValueError("--evidence-root is only for a manifest or Claude offline report")
    if args.include_subagents and not claude:
        raise ValueError("--include-subagents requires named Claude sessions")
    if (args.since or args.until) and not (claude or ledger):
        raise ValueError("time selection requires a ledger or named Claude sessions")
    if args.since and args.until and args.since > args.until:
        raise ValueError("session interval starts after its end")
    if not ledger and any(getattr(args, flag, None) is not None for flag in ("task_id", "project", "provider")):
        raise ValueError("--task-id, --project and --provider require ledger mode")
    return "manifest" if manifest else "claude" if claude else "codex" if codex else "ledger"


def _save_report(root, name, report, count):
    target = relative_path(root, name)
    target.parent.mkdir(parents=True, exist_ok=True)
    with write_new(target, mode="w", encoding="utf-8") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
    return {"schema": SCHEMA, "output": target.relative_to(root).as_posix(), "record_count": count}


def _run(args):
    mode = _mode(args)
    root = Path(args.evidence_root or ".").expanduser().resolve()
    filters = ("project", "provider", "task_id") if mode == "ledger" else ("include_subagents",)
    scope = {key: getattr(args, key) for key in ("since", "until", *filters)}
    price_table = getattr(args, "price_table", None)
    calendar = getattr(args, "calendar", None)
    state_dir = getattr(args, "state_dir", None)
    if state_dir is not None:
        state_dir = Path(state_dir).expanduser().absolute()
    preferences = PricingPreferences()
    if mode == "ledger" and (state_dir / "policy.toml").is_file():
        if current := read_file(state_dir):
            preferences = parse_policy(current.data).pricing
    preferences = preview_pricing(preferences, args)
    if price_table is None and state_dir is not None:
        pricing = Pricing.for_state_root(state_dir, calendar_file=calendar, preferences=preferences)
    else:
        pricing = Pricing(price_table, calendar, preferences=preferences)
    manifest = Manifest(root, args.manifest, pricing) if mode == "manifest" else None
    importing = args.command == "import"
    state_context = (closing(open_state(args.state_dir))
                     if importing else nullcontext())
    with state_context as state:
        ingest = Importer(state) if importing else None
        if manifest:
            report = manifest.build(ingest)
            sources = report["sources"]
            count = sum(len(run["caller_usage"]) + len(run["delegated_usage"]) for run in report["runs"])
        elif mode == "ledger":
            report = ledger_report_at(state_dir, pricing, scope)
            count = len(report["records"])
        else:
            paths, kind = (args.claude_session, "claude-jsonl") if mode == "claude" else (args.codex_rollout, "codex-rollout")
            batches, sources, problems = named_batches(paths, kind, scope, root, ingest)
            if not importing:
                report = claude_report(batches, sources, problems, pricing, scope)
                count = report["totals"]["model_replies_observed"]
    if importing:
        counts, problems = ingest.receipt()
        return {"schema": IMPORT_SCHEMA, "mode": mode, "scope": {"manifest": args.manifest, **scope},
                "sources": sources, "counts": counts, "problems": problems}
    return _save_report(root, args.output, report, count) if args.output is not None else report


def _handle(args):
    try:
        result = _run(args)
    except (ValueError, sqlite3.Error) as exc:
        raise RuntimeError(str(exc)) from exc
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    return 0


def register(subparsers):
    usage = subparsers.add_parser("usage", help="import and report usage")
    commands = usage.add_subparsers(dest="command", required=True)
    load = commands.add_parser("import", help="import selected native evidence into the ledger")
    load.add_argument("--codex-rollout", action="append")
    report = commands.add_parser("report", help="report ledger usage or recompute selected evidence")
    for option in ("project", "task-id", "price-table", "calendar", "output"):
        report.add_argument(f"--{option}")
    pricing_options(report)
    report.add_argument("--provider", choices=tuple(PROVIDERS.values()))
    for parser in (load, report):
        parser.add_argument("--state-dir", required=parser is load)
        for option in ("evidence-root", "manifest"):
            parser.add_argument(f"--{option}")
        parser.add_argument("--claude-session", action="append")
        parser.add_argument("--include-subagents", action="store_true")
        for option in ("since", "until"):
            parser.add_argument(f"--{option}", type=_timestamp)
        parser.set_defaults(handler=_handle)
