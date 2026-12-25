"""Inspect the committed task ledger without starting a Chancery service."""

import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

from chancery.providers import EXECUTOR_PROVIDERS
from chancery.common import ToolError
from chancery.policy.presentation import quote_excerpt
from chancery.policy.store import _modeb_publication_lock, load_policy_snapshot
from chancery.state import StateError, _validated_root
from chancery.state.classify import classify_snapshot
from chancery.state.configuration_view import model_settings
from chancery.state.modeb_locks import LeaseRegistry
from chancery.state.modeb_projection import _timestamp, delegation_fields, policy_capacity
from chancery.state.modeb_schema import load_json, read_identity
from chancery.state.modeb_store import read_turn_config
from chancery.state.readonly import read_snapshot
PROVIDERS = EXECUTOR_PROVIDERS


def _task(row, now, *, outcome, effective):
    state = outcome.get("state", "unknown")
    attention = None
    if row["capacity_state"] in {"held", "held_unknown"}:
        if row["capacity_state"] == "held_unknown" or outcome.get("native_prompt_send_unknown"):
            attention = "send_unconfirmed"
        elif state == "unknown" or outcome.get("observation_end_basis"):
            attention = "observation_unknown"
        elif row["pending"] == 2:
            attention = "waiting_for_user"
        elif row["pending"] == 1:
            attention = "waiting_for_approval"
        else:
            attention = "in_flight"

    values = model_settings({"effective": effective}, {},
                            json.loads(row["turn_outcome"] or "{}"), first=False)["effective"]
    ended = row["ended_at"]
    elapsed = None
    if ended or attention is not None:
        end = datetime.fromisoformat(ended) if ended else now
        elapsed = max(0, int((end - datetime.fromisoformat(row["started_at"])).total_seconds()))
    return {key: row[key] for key in ("task_id", "operation_id", "turn_id", "provider", "label",
                                     "workspace", "caller_family")} | {
        "state": state, "attention": attention,
        "model": None if values["model"] == "unknown" else values["model"],
        "reasoning_effort": None if values["reasoning_effort"] == "unknown" else values["reasoning_effort"],
        "elapsed_seconds": elapsed,
    }


def _modeb_task_rows(db, args, workspace):
    order = "t.created_us" if args.all else "coalesce(c.started_us,o.accepted_us)"
    op_join = ("LEFT JOIN operation o ON o.task=t.id AND o.is_current=1"
               if args.all else "JOIN operation o ON o.task=t.id AND o.is_current=1 AND o.active=1")
    prefix = workspace.rstrip("/") + "/" if workspace is not None else None
    limit = args.limit if args.limit is not None else (20 if args.all else -1)
    return db.execute(f"""
        SELECT t.task_id,o.operation_id,b.turn_id,t.provider,t.workspace, o.active,o.business,o.facts,o.selection,
               coalesce(json_extract(o.selection,'$.label'),json_extract(o.receipt,'$.label'),
                        json_extract(t.startup,'$.label')) AS label,
               json_extract(o.selection,'$.caller_family') AS caller_family,
               c.state AS capacity_state,c.granularity AS caller_granularity,c.basis AS release_basis,
               coalesce(c.started_us,o.accepted_us,t.created_us) AS started_us,
               coalesce(c.released_us,b.terminal_us) AS ended_us,b.config,b.connection_id,b.terminal_kind,b.progress,
               json_extract(o.facts,'$.legacy_outcome') AS turn_outcome,p.phase AS prompt_phase,
               CASE WHEN o.active=1 AND b.terminal_kind IS NULL THEN (
                   SELECT max(CASE WHEN coalesce(json_extract(i.binding,'$.kind'),
                                                 json_extract(i.binding,'$.legacy_review.kind'))='question'
                                         OR i.method='elicitation/create' THEN 2 ELSE 1 END)
                   FROM interaction i
                   WHERE i.op=b.op AND i.part='request' AND i.state IN ('pending','open','needs_interaction')
                     AND coalesce(json_extract(i.binding,'$.blocking'),
                                  json_extract(i.binding,'$.legacy_review.blocking'),1)
                     AND NOT EXISTS (SELECT 1 FROM action r WHERE r.interaction=i.id AND r.kind='reply'
                                     AND r.phase NOT IN ('intent','not_sent'))
               ) END AS pending
        FROM task t {op_join}
        LEFT JOIN turn b ON b.op=o.id LEFT JOIN capacity c ON c.op=o.id
        LEFT JOIN action p ON p.scope_key='prompt:'||o.id
        WHERE (?1 IS NULL OR t.provider=?1)
          AND (?2 IS NULL OR t.workspace=?2 OR substr(t.workspace,1,length(?3))=?3)
        ORDER BY {order} DESC,t.task_id DESC,o.operation_id DESC LIMIT ?4
    """, (args.provider, workspace, prefix, limit))


def _modeb_task(row, now):
    outcome = load_json(row["turn_outcome"] or "{}")
    if "state" not in outcome:
        terminal = row["terminal_kind"]
        progress = load_json(row["progress"] or "{}")
        observation_ended = row["business"] == "unknown" or progress.get("phase") in ("interrupted", "degraded")
        if terminal:
            state = ("running" if terminal == "completed" and row["active"] else
                     "cancelled" if terminal in ("canceled", "interrupted") else terminal)
        elif row["release_basis"] == "not_sent":
            state = "failed"
        elif row["capacity_state"] == "held_unknown" or observation_ended or row["operation_id"] is None:
            state = "unknown"
        elif row["pending"]:
            state = "waiting_for_user" if row["pending"] == 2 else "waiting_for_approval"
        else:
            state = "running" if row["prompt_phase"] in ("sent", "confirmed") else "starting"
        outcome = {"state": state, "native_prompt_send_unknown": row["prompt_phase"] in ("attempting", "unknown")}
    config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
    fields = config.get("effective") or {}
    return _task(dict(row) | {"started_at": _timestamp(row["started_us"]),
                              "ended_at": _timestamp(row["ended_us"]) if row["ended_us"] is not None else None},
                 now, outcome=outcome, effective={"fields": fields.get("fields", fields)}) | delegation_fields(row)


def _report(db, root, args, workspace):
    classify_snapshot(db)
    policy = load_policy_snapshot(root, db).document
    return modeb_activity(db, root, args, workspace, policy, datetime.now(UTC))


def modeb_activity(db, root, args, workspace, policy, now, *, include_pools=False):
    """Project tasks and held slots on the caller's policy and clock cut."""
    limit = policy.max_active
    rows = _modeb_task_rows(db, args, workspace)
    if policy.concurrency is None and not include_pools:
        active, uncertain = db.execute("""
            SELECT count(*),coalesce(sum(c.state='held_unknown'),0)
            FROM operation o LEFT JOIN capacity c ON c.op=o.id WHERE o.active=1
        """).fetchone()
        slots = {"limit": limit, "active": active, "uncertain": uncertain,
                 "available": None if limit is None else max(0, limit - active)}
        return {"slots": slots, "tasks": [_modeb_task(row, now) for row in rows]}

    try:
        leases = LeaseRegistry(root, read_identity(db), timeout=0)
    except FileNotFoundError:
        # A database-only copy cannot establish that a paused owner is live.
        leases = SimpleNamespace(active_lease_matches=lambda *args, **kwargs: False)
    capacity = policy_capacity(leases, db, policy, None)
    tasks = []
    for row in rows:
        key = row["provider"], row["task_id"], row["operation_id"]
        if row["active"]:
            slot = "interaction_wait" if key in capacity.waiting else "executing"
        else:
            slot = "released" if row["capacity_state"] == "released" else "unknown"
        tasks.append(_modeb_task(row, now) | {"slot_state": slot,
                                            "caller_granularity": row["caller_granularity"] or "legacy_unknown"})
    return {"slots": capacity.view(policy.permissions), "tasks": tasks}


def _duration(seconds):
    if seconds is None:
        return "-"
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return (f"{hours}h" if hours else "") + (f"{minutes}m" if hours or minutes else "") + f"{seconds}s"


def _cell(value, limit):
    value = "".join(char if char.isprintable() else " " for char in (value or "-"))
    return value[:limit - 1] + "…" if len(value) > limit else value


def _print_table(report):
    slots = report["slots"]
    limit = slots["limit"] if slots["limit"] is not None else "unlimited"
    available = slots["available"] if slots["available"] is not None else "unlimited"
    print(f"slots: {slots['active']}/{limit} active ({slots['uncertain']} uncertain, {available} available)")
    execution_slots = "max_open" in slots
    if execution_slots:
        excess = " (over limit)" if slots["over_limit"] else ""
        print(f"open: {slots['open']}/{slots['max_open']} ({slots['waiting']} waiting){excess}")
        for provider, pool in slots["providers"].items():
            limit = pool["limit"] if pool["limit"] is not None else "unlimited"
            excess = " (over limit)" if pool["over_limit"] else ""
            print(f"{provider}: {pool['active']}/{limit} active (+{pool['burst']} first-session burst), "
                  f"{pool['waiting']} waiting, {pool['open']} open{excess}")
    if not report["tasks"]:
        print("No matching tasks.")
        return
    columns = ("TASK ID", "PROVIDER", "STATE/ATTENTION", "MODEL/EFFORT", "ELAPSED", "WORKSPACE")
    if execution_slots:
        columns += ("SLOT", "CALLER GRANULARITY")
    rows = []
    for task in report["tasks"]:
        state, attention = task["state"], task["attention"]
        if attention and attention != state:
            state = f"{state}/{attention}"
        model = "/".join(_cell(task[key], 28) for key in ("model", "reasoning_effort"))
        cells = (_cell(task["task_id"][:8], 8), task["provider"], _cell(state, 48), model,
                 _duration(task["elapsed_seconds"]), _cell(Path(task["workspace"]).name or "/", 25))
        if execution_slots:
            cells += (task["slot_state"], task["caller_granularity"])
        rows.append((*cells, quote_excerpt(task["label"], 48) or "-"))
    widths = [max(len(name), *(len(row[i]) for row in rows)) for i, name in enumerate(columns)]
    for *cells, label in [(*columns, "LABEL"), *rows]:
        print("  ".join([*(cell.ljust(width) for cell, width in zip(cells, widths)), label]))


def _run(args):
    root = _validated_root(args.state_dir)
    workspace = str(Path(args.workspace).expanduser().resolve()) if args.workspace is not None else None
    try:
        with _modeb_publication_lock(root):
            report = read_snapshot(root, lambda db: _report(db, root, args, workspace), private=True, require_wal=True)
    except FileNotFoundError as exc:
        raise RuntimeError("State database is not initialized at --state-dir") from exc
    except (sqlite3.Error, ValueError, ToolError, StateError) as exc:
        raise RuntimeError(f"Could not inspect state: {exc}") from exc
    if args.json:
        if getattr(args, "compact", False):
            from chancery.api.compact import compact_ps_payload, dumps_compact

            print(dumps_compact(compact_ps_payload(report)))
        else:
            print(json.dumps(report, ensure_ascii=False))
    else:
        _print_table(report)


def _limit(value):
    try:
        count = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("limit must be an integer from 1 to 100") from exc
    if not 1 <= count <= 100:
        raise argparse.ArgumentTypeError("limit must be an integer from 1 to 100")
    return count


def register(subparsers):
    parser = subparsers.add_parser("ps", help="inspect tasks and delegation slots in a state root")
    parser.add_argument("--state-dir", required=True, help="initialized Chancery state root")
    parser.add_argument("--all", action="store_true", help="include recently created tasks (default limit: 20)")
    parser.add_argument("--workspace", metavar="PATH", help="match a directory and its descendants")
    parser.add_argument("--provider", choices=PROVIDERS)
    parser.add_argument("--limit", type=_limit, metavar="N", help="maximum tasks to display (1–100)")
    parser.add_argument("--json", action="store_true", help="print structured JSON")
    parser.add_argument("--compact", action="store_true",
                        help="omit empty/null optional fields and whitespace when used with --json")
    parser.set_defaults(handler=_run)
