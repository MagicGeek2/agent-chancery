"""Aggregate local audit, routing, lifecycle and notification evidence."""

from argparse import ArgumentTypeError
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
import json
import math
import os
from pathlib import Path
from statistics import median

from chancery.common import dumps
from ._snapshot import ReviewError, operation_key, snapshot, task_key
from .cli import positive_integer
from .identifiers import configuration_identifier
from .issues import REF_FAMILIES, parse_timestamp, safe_identifier


TOOLS = frozenset({"info", "list_delegates", "dispatch", "tasks", "status", "wait", "respond", "followup", "steer",
                   "cancel", "close", "result", "artifact", "report_issue"})
INTERRUPTIONS = ("cancelled", "canceled", "interrupted")
_CANCELLATION_TERMINALS = ("cancelled", "interrupted", "observation_ended")
_OUTCOMES = {state: state for state in (
    "completed", "failed", *_CANCELLATION_TERMINALS, "prompt_ended", "needs_review",
    "start_failed", "start_unconfirmed", "closed", "stopped",
)} | {"succeeded": "completed", "canceled": "cancelled", "native_rpc_error": "failed", "refusal": "failed",
      "max_tokens": "stopped", "max_turn_requests": "stopped"}
TIMEOUT_CODES = ("native_catalog_timeout", "agy_menu_timed_out", "directory_timeout", "catalog_timeout")
CAPACITY = ("released", "held", "held_unknown", "unknown")
BLIND_SPOTS = (
    "结合本阶段对话补查取消原因、结果未采纳或返工、提示误导，以及派发之前的犹豫。",
    "工作区筛选根据任务和已审计的请求路径归属调用。未绑定工作区和任务的调用计数见 unscoped。",
    "旧库未记录的目录探测、交互类型、模型生效配置、通知计数或两端时间属于缺证。",
    "状态来自读取时的数据库快照。审批和提醒缺少日期时，按关联操作纳入观察范围，事件日期仍然缺证。",
)
_MIN_TIME = datetime.min.replace(tzinfo=UTC)
SECTIONS = ("scope", "unscoped", "refusals", "performance", "lifecycle", "routes", "approvals_and_notifications",
            "approvals", "subscriptions", "deliveries", "blind_spots")
_NOTIFICATION_SECTIONS = ("approvals", "subscriptions", "deliveries")


def _group(rows, key):
    groups = defaultdict(list)
    for row in rows:
        groups[key(row)].append(row)
    return groups


def _json(value, default=None):
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (ValueError, RecursionError):
            pass
    return default


def _name(value):
    return value if safe_identifier(value) else "unknown"


def _family(value, field="provider"):
    return value if value in REF_FAMILIES[field] else "unknown"


def _number(value):
    return type(value) in (int, float) and value >= 0 and math.isfinite(value)


def _finding(rows, denominator, *, missing=0, count=None):
    refs = []
    for row in rows:
        ref = row.get("ref")
        if ref and ref not in refs:
            refs.append(ref)
        if len(refs) == 3:
            break
    return {"count": len(rows) if count is None else count, "denominator": denominator,
            "affected_tasks": len({task_key(row) for row in rows if row.get("task_id")}),
            "affected_connections": len({row["connection_id"] for row in rows if row.get("connection_id")}),
            "missing_evidence": missing, "evidence_refs": refs}


def _refusals(calls, picked):
    denominators = Counter((row["tool"], row["caller_family"]) for row in picked)
    def missing_refusal(row):
        return row["is_error"] is None or (row["is_error"] and (
            not row["connection_id"] or row["stamp"] is None or _name(row["error_code"]) == "unknown"
        ))

    missing = sum(missing_refusal(row) for row in picked)
    selected = {id(row) for row in picked}
    streaks, refused, incidents = {}, defaultdict(list), Counter()
    audit = defaultdict(list)
    for row in calls:
        connection = row["connection_id"]
        key = row["tool"], row["caller_family"], _name(row["error_code"])
        if id(row) not in selected or not row["is_error"]:
            streaks.pop(connection, None)
        else:
            refused[key].append(row)
            prior_key, start = streaks.get(connection, (None, None))
            stamp = row["stamp"]
            if (not connection or stamp is None or start is None or key != prior_key or key[2] == "unknown"
                    or (stamp - start).total_seconds() > 120):
                incidents[key] += 1
                streaks[connection] = key, stamp
        if id(row) in selected:
            errors = _json(row["audit_errors"], [])
            if isinstance(errors, list):
                for error in errors:
                    if isinstance(error, dict):
                        audit[key[:2] + (_name(error.get("code")),)].append(row)
    rows = [row for group in refused.values() for row in group]
    audit_rows = list({id(row): row for group in audit.values() for row in group}.values())
    return {
        **_finding(rows, len(picked), count=sum(incidents.values()), missing=missing),
        "raw_calls": len(rows),
        "groups": [
            {"tool": key[0], "caller_family": key[1], "error_code": key[2], "raw_calls": len(group),
             **_finding(group, denominators[key[:2]], count=incidents[key],
                        missing=sum(missing_refusal(row) for row in group))}
            for key, group in sorted(refused.items(), key=lambda item: (-incidents[item[0]], item[0]))
        ],
        "audit_errors": {
            **_finding(audit_rows, len(picked), count=sum(map(len, audit.values()))), "raw_calls": len(audit_rows),
            "groups": [{"tool": key[0], "caller_family": key[1], "error_code": key[2],
                        "raw_calls": len({id(row) for row in group}), **_finding(group, denominators[key[:2]])}
                       for key, group in sorted(audit.items())],
        },
    }


def _samples(rows, field, *, include_p50=False):
    observed = sorted((row for row in rows if _number(row.get(field))), key=lambda row: row[field], reverse=True)
    values = [row[field] for row in observed]
    return {**_finding(observed, len(rows), missing=len(rows) - len(observed)),
            **({"p50": round(median(values), 3) if values else None} if include_p50 else {}),
            "p95": values[len(values) - math.ceil(0.95 * len(values))] if values else None,
            "top": [{"value": row[field], "ref": row.get("ref") or None} for row in observed[:3]]}


def _catalog_timeout(row):
    if any(row[key] in TIMEOUT_CODES for key in ("error_code", "diagnostic_code", "catalog_reason")):
        return True
    if row["directory_timeout"] in (0, 1):
        return bool(row["directory_timeout"])
    if row["catalog_status"] in ("timeout", "timed_out"):
        return True
    if row["catalog_status"] in ("observed", "unsupported"):
        return False
    return None


def _has_slow_stack(row):
    return row["slow_stacks"] not in (None, "{}", "[]")


def _wait_performance(rows):
    immediate = [row for row in rows if _number(row["poll_ms"]) and row["poll_ms"] == 0]
    potential_polls = [row for row in rows if not _number(row["poll_ms"]) or row["poll_ms"] > 0]
    return {"long_poll": _samples(potential_polls, "poll_ms"),
            "non_blocking_waits": _finding(immediate, len(rows))}


def _performance(calls):
    groups = _group(calls, lambda row: (row["tool"], row["provider"]))
    catalog_queries = [row for row in calls if row["tool"] == "info" and row["section"] in (None, "agents")
                       and row["refresh"] != 0]
    probed = [row for row in catalog_queries if row["catalog_probed"] is True]
    missing_probes = sum(row["catalog_probed"] is None for row in catalog_queries)
    timeouts = [(row, _catalog_timeout(row)) for row in probed]
    measured = [row for row in calls if _number(row["total_ms"])]
    return {
        **_finding(measured, len(calls), missing=len(calls) - len(measured)),
        "groups": [
            {"tool": tool, "provider": provider,
             **(_wait_performance(rows) if tool == "wait" else {}),
             "total_ms": _samples(rows, "total_ms"), "frame_bytes": _samples(rows, "frame_bytes"),
             "slow_stacks": _finding([row for row in rows if _has_slow_stack(row)], len(rows))}
            for (tool, provider), rows in sorted(groups.items())
        ],
        "directory_timeouts": _finding([row for row, timed_out in timeouts if timed_out is True], len(probed),
                                       missing=missing_probes + sum(timed_out is None for _, timed_out in timeouts)),
    }


def _terminal(operation):
    reason = operation.get("stop_reason")
    kind = operation.get("terminal_kind")
    if reason in INTERRUPTIONS or kind in INTERRUPTIONS:
        return "interrupted" if "interrupted" in (reason, kind) else "cancelled"
    if kind:
        # A generic native stop does not identify the reason in older rows.
        return "other" if reason or kind != "native_stop" else "unknown"
    if (operation.get("outcome_state") == "observation_ended" or operation.get("observation_ended_at")
            or operation.get("ended_event_at")):
        return "observation_ended"
    return "unknown"


def _capacity(operation):
    state = operation["capacity"].get("state")
    return state if state in CAPACITY else "unknown"


def _release_basis(row):
    capacity = row["capacity"]
    if capacity.get("release_reason") == "original_native_process_exited":
        return "verified_process_exit"
    return capacity.get("release_basis")


def _is_cancellation(row):
    return bool(row.get("cancel_phase") or row.get("cancel_call") or row.get("outcome_state") in INTERRUPTIONS or
                _terminal(row) in _CANCELLATION_TERMINALS)


def _lifecycle(operations, tasks):
    cancellations = [row | {"ref": row.get("cancel_call", {}).get("ref") or row["ref"]} for row in operations
                     if _is_cancellation(row)]
    groups = _group(cancellations, lambda row: (_capacity(row), _terminal(row)))
    capacity = _group(operations, _capacity)
    closures = defaultdict(list)
    for row in tasks:
        saved = row["close"].get("native_state")
        if saved in ("closed", "pending", "unconfirmed"):
            state = saved
        elif row.get("native_closed") == 1:
            state = "closed"
        else:
            state = "no_close_record"
        closures[state].append(row)
    missing = sum(_capacity(row) == "unknown" or _terminal(row) == "unknown" for row in cancellations)
    release_bases = ("native_terminal", "verified_process_exit", "not_sent")
    released = _group(capacity["released"], _release_basis)
    unproved_release_basis = len(capacity["released"]) - sum(len(released[basis]) for basis in release_bases)
    return {
        **_finding(cancellations, len(operations), missing=missing),
        "cancel_intents": _finding([row for row in cancellations if row.get("cancel_phase")], len(operations)),
        "cancel_or_interrupt": [{"capacity": cap, "terminal": terminal, **_finding(rows, len(cancellations),
                                 missing=len(rows) if "unknown" in (cap, terminal) else 0)}
                                for (cap, terminal), rows in sorted(groups.items())],
        "capacity": [{"state": state, **_finding(capacity[state], len(operations), missing=len(capacity["unknown"]))}
                     for state in CAPACITY],
        "released_by": {basis: _finding(released[basis], len(capacity["released"]), missing=unproved_release_basis)
                        for basis in release_bases},
        "task_close": [{"state": state, **_finding(closures[state], len(tasks), missing=len(closures["no_close_record"]))}
                       for state in ("closed", "pending", "unconfirmed", "no_close_record")],
    }


def _configuration(row, field):
    for source in ("effective", "confirmed"):
        fact = _json(row.get(f"{source}_{field}"))
        if not isinstance(fact, dict):
            continue
        if fact.get("reason") == "no_single_proven_value_for_turn":
            break
        if fact.get("level") in ("native_turn_config", "server_reported", "native_session_setting"):
            if (value := configuration_identifier(fact.get("value"), field)) is not None:
                return value, source
    return "unknown", "unknown"


def _operation_outcome(row):
    terminal = _terminal(row)
    if terminal in _CANCELLATION_TERMINALS:
        return terminal
    kind = row.get("terminal_kind")
    if kind in ("stopped", "closed"):
        return kind
    for field in ("outcome_state", "terminal_kind", "stop_reason"):
        value = row.get(field)
        if isinstance(value, str) and value in _OUTCOMES:
            return _OUTCOMES[value]
    return "unknown"


def _model_metrics(rows):
    timed = []
    for row in rows:
        end = (parse_timestamp(row.get("terminal_at")) or parse_timestamp(row.get("observation_ended_at"))
               or parse_timestamp(row.get("ended_event_at")))
        timed.append(row | {"duration_ms": _elapsed(parse_timestamp(row["accepted_at"]), end)})
    return {"duration_ms": _samples(timed, "duration_ms", include_p50=True),
            "followups": sum(row["kind"] == "followup" for row in rows),
            "cancellations": sum(_is_cancellation(row) for row in rows),
            "outcomes": dict(sorted(Counter(_operation_outcome(row) for row in rows).items()))}


def _routes(operations):
    groups = []
    missing = 0
    for (caller, provider, route), rows in sorted(_group(operations, lambda row: (
        _family(row.get("caller_family"), "caller_family"), _family(row["provider"]), _name(row.get("route_id")),
    )).items()):
        configs = _group(rows, lambda row: tuple(_configuration(row, field) for field in ("model", "effort", "tier")))
        no_model = sum(len(items) for (model, _, _), items in configs.items() if model[0] == "unknown")
        no_evidence = len(rows) if "unknown" in (caller, provider, route) else no_model
        missing += no_evidence
        groups.append({
            "caller_family": caller, "provider": provider, "route_id": route,
            **_finding(rows, len(operations), missing=no_evidence),
            "task_count": len({task_key(row) for row in rows}),
            "followups": sum(row["kind"] == "followup" for row in rows),
            "configuration_missing": no_model, "configuration_missing_rate": no_model / len(rows),
            "models": [{"model": model[0], "reasoning_effort": effort[0], "service_tier": tier[0],
                        "sources": {"model": model[1], "reasoning_effort": effort[1], "service_tier": tier[1]},
                        **_finding(items, len(rows), missing=len(items) if model[0] == "unknown" else 0),
                        **_model_metrics(items)}
                       for (model, effort, tier), items in sorted(configs.items())],
        })
    return {**_finding(operations, len(operations), missing=missing), "groups": groups}


def _elapsed(start, end):
    if start is not None and end is not None and end >= start:
        return round((end - start).total_seconds() * 1000, 3)
    return None


def _notifications(interactions, subscriptions, deliveries, now):
    approvals = [row for row in interactions if row["kind"] == "permission"]
    waits = [row for row in approvals if row["blocking"] != 0]
    pending, answered = [], []
    for row in waits:
        start = parse_timestamp(row["created_at"])
        answer = parse_timestamp(row["answered_at"])
        if answer is not None or row.get("reply_written") or row["state"] in ("reply_written", "confirmed", "answered"):
            row["duration_ms"] = _elapsed(start, answer)
            answered.append(row)
        elif row["state"] in ("pending", "auto_pending"):
            row["duration_ms"] = _elapsed(start, now)
            pending.append(row)
    timed = [row for row in (*pending, *answered) if row["duration_ms"] is not None]
    missing_approvals = len(waits) - len(timed) + sum(row["kind"] not in ("permission", "question") for row in interactions)
    binding = [row for row in subscriptions if row["state"] == "pending_binding"]
    failed = [row for row in deliveries if row["state"] in ("not_sent", "delivery_unknown")]
    watches = [row for row in subscriptions if row["channel"] != "scheduled_check"]
    known_watches = [row for row in watches if type(row["watch_loss_count"]) is int and row["watch_loss_count"] >= 0]
    losses = [row for row in known_watches if row["watch_loss_count"] > 0]
    return {
        **_finding([*pending, *binding, *failed], len(approvals) + len(subscriptions) + len(deliveries),
                   missing=missing_approvals + len(watches) - len(known_watches)),
        "approvals": {
            **_finding(approvals, len(approvals), missing=missing_approvals),
            "pending": {**_finding(pending, len(waits), missing=sum(row["duration_ms"] is None for row in pending)),
                        "age_ms": _samples(pending, "duration_ms")},
            "answered": {**_finding(answered, len(waits), missing=sum(row["duration_ms"] is None for row in answered)),
                         "response_ms": _samples(answered, "duration_ms")},
        },
        "subscriptions": {"pending_binding": _finding(binding, len(subscriptions),
                                                      missing=sum(row["state"] is None for row in subscriptions)),
                          "watch_loss_count": _finding(losses, len(watches), count=sum(row["watch_loss_count"] for row in losses),
                                                       missing=len(watches) - len(known_watches))},
        "deliveries": {state: _finding([row for row in deliveries if row["state"] == state], len(deliveries),
                                       missing=sum(row["state"] is None for row in deliveries))
                       for state in ("not_sent", "delivery_unknown")},
    }


def _date(value):
    try:
        result = date.fromisoformat(value)
        if result.isoformat() == value:
            return result
    except ValueError:
        pass
    raise ArgumentTypeError("expected YYYY-MM-DD")


def _workspace_roots(workspace):
    if workspace is None:
        return frozenset()
    if isinstance(workspace, (str, os.PathLike)):
        workspace = (workspace,)
    try:
        return frozenset(str(Path(path).expanduser().resolve()) for path in workspace)
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        raise ReviewError("Could not resolve --workspace.") from exc


def _in_workspace(path, roots):
    return isinstance(path, str) and any(path == root or path.startswith(root.rstrip("/") + "/") for root in roots)


def review(state_dir, *, since=None, until=None, last_calls=None, last_tasks=None,
           workspace=None, project=None, view="full", sections=None):
    if since and until and since > until:
        raise ReviewError("--since must be on or before --until.")
    roots = _workspace_roots(workspace)
    scoped = bool(roots) or project is not None
    bounded = since is not None or until is not None
    now = datetime.now(UTC)

    def window(*timestamps):
        return not bounded or any((stamp := parse_timestamp(raw)) is not None and
                                  (since is None or since <= stamp.date()) and (until is None or stamp.date() <= until)
                                  for raw in timestamps)

    def collect(reader):
        task_rows = [row for row in reader.tasks() if not scoped or _in_workspace(row["workspace"], roots)
                     or project is not None and row["project_key"] == project]
        task_rows.sort(key=lambda row: (parse_timestamp(row["created_at"]) or _MIN_TIME, row["seq"] or 0), reverse=True)
        project_workspaces = {row["workspace"] for row in task_rows
                              if project is not None and row["project_key"] == project and row["workspace"]}
        tasks = {task_key(row): row for row in task_rows[:last_tasks]}
        providers = {row["task_id"]: row["provider"] for row in task_rows}
        operations = reader.operations(tasks)
        indexed = {key[1:]: row for key, row in operations.items()}
        by_operation = {key[2]: row for key, row in operations.items()}
        calls, origins, picked = [], {}, []
        undated = Counter()
        unscoped = {"calls": 0, "refusals": 0, "slow_stacks": 0}
        for row in reader.calls():
            if not row["task_id"] and row["operation_id"] in by_operation:
                source = by_operation[row["operation_id"]]
                row["task_id"] = source["task_id"]
                row["provider"] = row["provider"] or source["provider"]
            provider = _family(row["provider"])
            row["provider"] = provider if provider != "unknown" else _family(providers.get(row["task_id"]))
            row["caller_family"] = _family(row["caller_family"], "caller_family")
            row["tool"] = row["tool"] if row["tool"] in TOOLS else "unknown"
            row["ref"] = reader.ref(row, row["received_at"])
            calls.append(row)
            if row["invocation_id"]:
                origins[row["invocation_id"]] = row
            unbound = not row["task_id"] and not row["operation_id"]
            path = row["workspace"] if isinstance(row["workspace"], str) else None
            if unbound and not path and window(row["received_at"]):
                unscoped["calls"] += 1
                unscoped["refusals"] += bool(row["is_error"])
                unscoped["slow_stacks"] += _has_slow_stack(row)
            if (not scoped and last_tasks is None or task_key(row) in tasks or unbound and
                    (_in_workspace(path, roots) or path in project_workspaces)):
                if row["stamp"] is None:
                    undated["calls"] += 1
                if window(row["received_at"]):
                    picked.append(row)
        order = lambda row: (row["stamp"] or _MIN_TIME, row["published_seq"] or 0)
        calls.sort(key=order)
        picked.sort(key=order, reverse=True)
        picked = picked[:last_calls]

        replies = {}
        for row in reader.actions():
            operation = indexed.get((row["task_id"], row["operation_id"]))
            if operation is None or (row["provider"] == "codex") != (operation["provider"] == "codex"):
                continue
            if row["kind"] == "reply":
                replies[operation_key(operation) + (row["turn_id"], row["request_id"])] = row
            else:
                operation.update(cancel_phase=row["phase"], cancel_at=row["created_at"])
        for row in reader.observation_ends():
            if (operation := operations.get(operation_key(row))) is not None and window(row["recorded_at"]):
                operation["ended_event_at"] = row["recorded_at"]
        for row in calls:
            if (operation := operations.get(operation_key(row))) is None:
                continue
            if row["tool"] in ("dispatch", "followup") and not row["is_error"] and not row["replayed"]:
                if operation.get("caller_family") is None and row["caller_family"] != "unknown":
                    operation["caller_family"] = row["caller_family"]
                operation.setdefault("caller_connection", row["connection_id"])
                operation.setdefault("invocation_id", row["invocation_id"])
            elif row["tool"] == "cancel" and window(row["received_at"]):
                operation.update(cancel_call=row, cancel_at=row["received_at"])
        selected_ops, closure_tasks = [], {}
        for row in operations.values():
            row["connection_id"] = row.get("caller_connection") or row.get("connection_id")
            close = row["close"]
            closed_at = close.get("requested_at") if close.get("operation_id") == row["operation_id"] else None
            activity = (row["accepted_at"], row.get("terminal_at"), row.get("observation_ended_at"),
                        row.get("ended_event_at"), row.get("cancel_at"), row["capacity"].get("started_at"),
                        row["capacity"].get("released_at"), closed_at)
            row["ref"] = reader.ref(row, row.get("terminal_at") or row["accepted_at"])
            if window(*activity):
                selected_ops.append(row)
                key = task_key(row)
                previous = closure_tasks.get(key)
                if (previous is None or row["operation_id"] == tasks[key]["current_operation_id"] or
                        previous["operation_id"] != tasks[key]["current_operation_id"] and
                        (row["accepted_at"] or "") > (previous["accepted_at"] or "")):
                    closure_tasks[key] = row

        selected_keys = {operation_key(row) for row in selected_ops}

        def notification_window(rows, *fields, unit):
            for row in rows:
                timestamps = [row.get(field) for field in fields]
                if not any(parse_timestamp(value) for value in timestamps):
                    if not bounded or operation_key(row) in selected_keys:
                        undated[unit] += 1
                        yield row
                elif window(*timestamps):
                    yield row

        approval_rows = (row for row in reader.interactions(indexed, replies) if row["kind"] != "question")
        interactions = list(notification_window(approval_rows, "created_at", "answered_at", unit="approvals"))
        subs, deliveries = reader.notification_rows(operations, origins)
        subs = list(notification_window(subs, "created_at", "bound_at", "loss_at", unit="subscriptions"))
        deliveries = list(notification_window(deliveries, "observed_at", unit="deliveries"))
        for row in (*interactions, *subs, *deliveries):
            row["ref"] = reader.ref(row, row.get("observed_at") or row.get("answered_at") or row.get("created_at")
                                   or row.get("bound_at"))

        root_id = reader.root_id

        return {
            "state_root_id": root_id,
            "observed_at": now.isoformat().replace("+00:00", "Z"),
            "scope": {"since": since.isoformat() if since else None, "until": until.isoformat() if until else None,
                      "timezone": "UTC", "workspace_filtered": bool(roots), "last_calls": last_calls,
                      "last_tasks": last_tasks, "calls": len(picked), "tasks_with_operations": len(closure_tasks),
                      "missing_tables": [], "undated": dict(undated),
                      **({"project_filtered": True} if project is not None else {})},
            **({"unscoped": unscoped} if scoped or sections and "unscoped" in sections else {}),
            "refusals": _refusals(calls, picked),
            "performance": _performance(picked),
            "lifecycle": _lifecycle(selected_ops, list(closure_tasks.values())),
            "routes": _routes(selected_ops),
            "approvals_and_notifications": _notifications(interactions, subs, deliveries, now),
            "blind_spots": list(BLIND_SPOTS),
        }

    report = snapshot(state_dir, collect)
    if sections is not None:
        report = {section: (report["approvals_and_notifications"][section] if section in _NOTIFICATION_SECTIONS
                            else report[section]) for section in sections}
    if view == "summary":
        for section in ("refusals", "routes"):
            if section in report:
                _limit_groups(report[section])
        if "refusals" in report:
            _limit_groups(report["refusals"]["audit_errors"])
        report = _compact_findings(report)
    return report


def _limit_groups(finding):
    groups = finding["groups"]
    if len(groups) > 5:
        finding["groups"] = sorted(groups, key=lambda group: -group["count"])[:5]
        finding["omitted_groups"] = len(groups) - 5


def _compact_findings(value):
    if isinstance(value, dict):
        return {key: _compact_findings(item) for key, item in value.items()
                if key not in ("evidence_refs", "top", "models")}
    if isinstance(value, list):
        return [_compact_findings(item) for item in value]
    return value


def _print_review(report):
    def percentile(stats, unit, field="p95"):
        value = stats[field]
        return "—" if value is None else f"{value} {unit}"

    def line(label, finding, extra=""):
        print(f"{label}  {finding['count']}/{finding['denominator']}  "
              f"影响 {finding['affected_tasks']} 个任务和 {finding['affected_connections']} 个连接  "
              f"缺证 {finding['missing_evidence']}{extra}")
        for ref in finding.get("evidence_refs", ()):
            print(f"  {dumps(ref)}")

    def show_refusals(refusals):
        line("拒绝与参数摩擦", refusals, f"  原始拒绝 {refusals['raw_calls']} 次")
        for group in refusals["groups"]:
            line(f"  {group['tool']} / {group['caller_family']} / {group['error_code']}", group,
                 f"  原始拒绝 {group['raw_calls']} 次")
        line("  审计错误", refusals["audit_errors"])

    def show_performance(performance):
        line("调用耗时与回包", performance)
        for group in performance["groups"]:
            tool = "wait（等待调用）" if "long_poll" in group else group["tool"]
            for field, unit in (("total_ms", "ms"), ("frame_bytes", "bytes")):
                stats = group[field]
                example = ", ".join(str(row["value"]) for row in stats.get("top", ())) or "—"
                line(f"  {tool} / {group['provider']} / {field}", stats,
                     f"  P95 {percentile(stats, unit)}" + (f"  最大样本 {example}" if "top" in stats else ""))
            if group["slow_stacks"]["count"]:
                line("  慢栈", group["slow_stacks"])
            if "long_poll" in group:
                stats = group["long_poll"]
                line("  阻塞轮询", stats, f"  P95 {percentile(stats, 'ms')}")
                line("  即时快照", group["non_blocking_waits"])
        line("  目录超时", performance["directory_timeouts"])

    def show_lifecycle(lifecycle):
        line("取消、中断与观察结束", lifecycle)
        for group in lifecycle["cancel_or_interrupt"]:
            line(f"  {group['terminal']} / {group['capacity']}", group)
        for group in lifecycle["capacity"]:
            line(f"  名额 {group['state']}", group)
        for basis, group in lifecycle["released_by"].items():
            line(f"  释放依据 {basis}", group)
        for group in lifecycle["task_close"]:
            line(f"  会话关闭 {group['state']}", group)

    def show_routes(routes):
        line("路线与模型配置", routes)
        for group in routes["groups"]:
            line(f"  {group['caller_family']} / {group['provider']} / {group['route_id']}", group,
                 f"  续轮 {group['followups']} 次  模型缺证 {group['configuration_missing_rate']:.0%}")
            for model in group.get("models", ()):
                duration = model["duration_ms"]
                outcomes = ", ".join(f"{state} {count}" for state, count in sorted(model["outcomes"].items())) or "—"
                line(f"  {model['model']} / {model['reasoning_effort']} / {model['service_tier']}", model,
                     f"  续轮 {model['followups']} 次  取消 {model['cancellations']} 次"
                     f"  P50 {percentile(duration, 'ms', 'p50')}  P95 {percentile(duration, 'ms')}"
                     f"  耗时缺证 {duration['missing_evidence']}  终态 {outcomes}")

    def show_approvals(approvals):
        line("  权限审批请求", approvals)
        for state, timing in (("pending", "age_ms"), ("answered", "response_ms")):
            group = approvals[state]
            line(f"  审批 {state}", group, f"  P95 {percentile(group[timing], 'ms')}")

    def show_findings(findings):
        for name, group in findings.items():
            line(f"  {name}", group)

    def show_notifications(notifications):
        line("审批等待与提醒通道", notifications)
        show_approvals(notifications["approvals"])
        show_findings(notifications["subscriptions"])
        show_findings(notifications["deliveries"])

    def show_scope(scope):
        print(f"复盘范围  {scope['calls']} 次调用，{scope['tasks_with_operations']} 个有操作记录的任务")

    def show_unscoped(counts):
        print(f"未绑定工作区和任务的调用 {counts['calls']} 次，"
              f"其中拒绝 {counts['refusals']} 次，慢栈 {counts['slow_stacks']} 次")

    def show_blind_spots(spots):
        print("复盘盲区")
        for text in spots:
            print(f"- {text}")

    renderers = {"scope": show_scope, "unscoped": show_unscoped, "refusals": show_refusals, "performance": show_performance,
                 "lifecycle": show_lifecycle, "routes": show_routes,
                 "approvals_and_notifications": show_notifications, "approvals": show_approvals,
                 "subscriptions": show_findings, "deliveries": show_findings, "blind_spots": show_blind_spots}
    for section, value in report.items():
        if section in renderers:
            renderers[section](value)
            print()


def _run(args):
    sections = tuple(dict.fromkeys(section for group in args.section for section in group))
    result = review(args.state_dir, since=args.since, until=args.until, last_calls=args.last_calls,
                    last_tasks=args.last_tasks, workspace=args.workspace, project=args.project,
                    view=args.view, sections=sections or None)
    if args.json:
        print(dumps(result))
    else:
        _print_review(result)


def _section_list(value):
    sections = tuple(name.strip() for name in value.split(","))
    if any(name not in SECTIONS for name in sections):
        raise ArgumentTypeError(f"choose from {', '.join(SECTIONS)}")
    return sections


def register(subparsers):
    parser = subparsers.add_parser("review", help="review local evidence without starting providers")
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--since", type=_date, help="first UTC date to include (YYYY-MM-DD)")
    parser.add_argument("--until", type=_date, help="last UTC date to include (YYYY-MM-DD)")
    parser.add_argument("--last-calls", type=positive_integer)
    parser.add_argument("--last-tasks", type=positive_integer)
    parser.add_argument("--workspace", action="append", help="include this directory and its descendants (repeatable)")
    parser.add_argument("--project", help="include tasks with this project key in addition to explicit workspaces")
    parser.add_argument("--view", choices=("full", "summary"), default="full", help="select full or compact findings")
    parser.add_argument("--section", action="append", type=_section_list, default=[],
                        help="include selected sections (repeatable or comma-separated)")
    parser.add_argument("--json", action="store_true")
    parser.set_defaults(handler=_run)
