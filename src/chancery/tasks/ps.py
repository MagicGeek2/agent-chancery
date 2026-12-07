"""Inspect the committed task ledger without starting a Chancery service."""

import argparse
from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3

from chancery.common import ToolError
from chancery.policy.presentation import quote_excerpt
from chancery.policy.store import load_policy_snapshot
from chancery.state import APPLICATION_ID, SCHEMA_VERSION, _validated_root
from chancery.state.configuration_view import model_settings
from chancery.state.policy_file import policy_lock
from chancery.state.readonly import read_snapshot
from chancery.state.v026_schema import has_operation_scheduling
from chancery.state.v026_scheduling import ExecutionCapacity


PROVIDERS = ("codex", "kimi", "dsh", "agy")


def _select(codex, all_tasks, scheduling):
    prefix = "codex_" if codex else ""
    task, op = prefix + "task", prefix + "operation"
    turn = "codex_task_turn" if codex else "turn"
    interaction = prefix + "interaction"
    if all_tasks:
        source = f"""
            {task} t
            LEFT JOIN {op} o ON o.operation_id=t.current_operation_id
            LEFT JOIN v026_capacity c ON (c.provider,c.task_id,c.operation_id)=(t.provider,t.task_id,o.operation_id)
        """
        order = "t.created_at"
    else:
        source = f"""
            v026_capacity c INDEXED BY v026_capacity_held
            CROSS JOIN {task} t ON (t.provider,t.task_id)=(c.provider,c.task_id)
            JOIN {op} o ON o.operation_id=c.operation_id
        """
        order = "c.started_at"
    scheduling_join = """
        LEFT JOIN v026_operation_scheduling q ON (q.provider,q.task_id,q.operation_id)=(t.provider,t.task_id,o.operation_id)
    """ if scheduling else ""
    return f"""
        SELECT t.task_id AS task_id,o.operation_id AS operation_id,n.turn_id,t.provider,t.workspace,
               coalesce(s.label,json_extract(t.startup_json,'$.label')) AS label,
               s.caller_family,c.state AS capacity_state,
               {"q.caller_granularity" if scheduling else "NULL AS caller_granularity"},
               coalesce(c.started_at,o.accepted_at,t.created_at) AS started_at,
               coalesce(c.released_at,n.terminal_at) AS ended_at,
               o.outcome_json,n.outcome_json AS turn_outcome,b.effective_json,
               n.terminal_kind,{order} AS sort_at,
               CASE WHEN n.terminal_kind IS NULL AND c.state IN ('held','held_unknown')
                    THEN (SELECT max(CASE WHEN json_extract(i.review_json,'$.kind')='question' THEN 2 ELSE 1 END)
                          FROM {interaction} i WHERE i.turn_id=n.turn_id AND i.state='pending'
                          AND coalesce(json_extract(i.review_json,'$.blocking'),1))
               END AS pending
        FROM {source}
        LEFT JOIN v026_operation s ON (s.provider,s.task_id,s.operation_id)=(t.provider,t.task_id,o.operation_id)
        {scheduling_join}
        LEFT JOIN {turn} n ON n.operation_id=o.operation_id
        LEFT JOIN v026_turn_configuration b ON
            (b.provider,b.task_id,b.operation_id,b.turn_id)=(t.provider,t.task_id,o.operation_id,n.turn_id)
        WHERE (? IS NULL OR t.provider=?)
          AND (? IS NULL OR t.workspace=? OR substr(t.workspace,1,length(?))=?)
        {"" if all_tasks else "AND c.state IN ('held','held_unknown')"}
    """


def _task_rows(db, args, workspace, scheduling=False):
    selects = [_select(codex, args.all, scheduling) for codex in (False, True)
               if args.provider is None or (args.provider == "codex") == codex]
    prefix = workspace.rstrip("/") + "/" if workspace is not None else None
    params = (args.provider, args.provider, workspace, workspace, prefix, prefix)
    limit = args.limit if args.limit is not None else (20 if args.all else -1)
    query = " UNION ALL ".join(selects) + " ORDER BY sort_at DESC, task_id DESC, operation_id DESC LIMIT ?"
    return db.execute(query, params * len(selects) + (limit,))


def _task(row, now):
    outcome = json.loads(row["outcome_json"] or "{}")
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

    values = model_settings({"effective": json.loads(row["effective_json"] or "{}")}, {},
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


def _report(db, root, args, workspace):
    if (db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID
            or db.execute("PRAGMA user_version").fetchone()[0] != SCHEMA_VERSION):
        raise RuntimeError("State database is not initialized with a supported Chancery schema")
    policy = load_policy_snapshot(root).document
    now = datetime.now(UTC)
    if policy.concurrency is not None:
        capacity = ExecutionCapacity(db, root, policy)
        tasks = []
        for row in _task_rows(db, args, workspace, scheduling=has_operation_scheduling(db)):
            state = row["capacity_state"]
            if state in ("held", "held_unknown"):
                key = row["provider"], row["task_id"], row["operation_id"]
                slot = "interaction_wait" if key in capacity.waiting else "executing"
            else:
                slot = "released" if state == "released" else "unknown"
            tasks.append(_task(row, now) | {"slot_state": slot,
                                           "caller_granularity": row["caller_granularity"] or "legacy_unknown"})
        return {"slots": capacity.view(policy.permissions), "tasks": tasks}
    limit = policy.max_active
    active, uncertain = db.execute("""
        SELECT count(*), coalesce(sum(state='held_unknown'),0)
        FROM v026_capacity WHERE state IN ('held','held_unknown')
    """).fetchone()
    slots = dict(limit=limit, active=active, uncertain=uncertain,
                 available=None if limit is None else max(0, limit - active))
    return {"slots": slots, "tasks": [_task(row, now) for row in _task_rows(db, args, workspace)]}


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
        with policy_lock(root, read_only=True):
            report = read_snapshot(root, lambda db: _report(db, root, args, workspace), private=True)
    except FileNotFoundError as exc:
        raise RuntimeError("State database is not initialized at --state-dir") from exc
    except (sqlite3.Error, ValueError, ToolError) as exc:
        raise RuntimeError(f"Could not inspect state: {exc}") from exc
    if args.json:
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
    parser.set_defaults(handler=_run)
