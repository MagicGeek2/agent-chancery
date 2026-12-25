"""Read-only local workload, isolated meter intervals and conditional quota advice."""

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from fractions import Fraction
from statistics import median

from chancery.agents.quota import agy_quota_group
from chancery.agents.quota_history import History, RETENTION, US
from chancery.agents.quota_signals import QUOTA_TTL_SECONDS, Series, discontinuity
from chancery.common import ToolError, utc_microseconds
from chancery.policy import gate
from chancery.policy.capabilities import _IDENTIFIER_RE
from chancery.policy.selection import check_provider_route, execution_disabled, resolve_selection
from chancery.text import contains_credentials
from .task_summary import (
    _EFFORT, _MODEL, _USAGE_TOTAL_EXPR, _extract_effective_config, task_operations, task_total,
)


_ROW_LIMIT = 65536
_TASK_LIMIT = 16384
_TASK_SCAN_LIMIT = 32768
_PAGE = 128
_PAGE_ROWS = 4096
_TASK_KEYS = "SELECT id, created_us FROM task WHERE id>? ORDER BY id LIMIT ?"
_QUERY = f"""
WITH recent(id) AS (VALUES (?))
{task_operations(include_intent=True)}
LIMIT ?
"""


@dataclass(frozen=True, slots=True)
class Task:
    provider: str
    route: str | None
    model: str
    effort: str
    service_tier: str | None
    task_tier: str | None
    start: int
    end: int


def _ledger_pages(cursor):
    # A fetch boundary can split even a single operation.
    while page := cursor.fetchmany(_PAGE_ROWS):
        yield from page


def _valid_label(value):
    return (value is None or isinstance(value, str) and value.strip() and value.isprintable()
            and not contains_credentials(value))


def _fetch_batch_groups(db, task_ids, remaining_rows):
    """Fetch operations and usage rows for a page of tasks in two indexed queries."""
    placeholders = ",".join("?" for _ in task_ids)
    op_rows = db.execute(
        f"""
        SELECT o.task, o.id, o.accepted_us, t.terminal_us, o.active, o.business, t.terminal_kind,
               json_extract(o.selection,'$.route_id'), t.connection_id, o.operation_id, t.config,
               o.provider, json_extract(o.selection, '$.settings.capability.task_tier')
        FROM operation o
        LEFT JOIN turn t ON t.op=o.id
        WHERE o.task IN ({placeholders})
        ORDER BY o.task, o.id
        LIMIT ?
        """,
        (*task_ids, remaining_rows + 1),
    ).fetchall()
    if len(op_rows) > remaining_rows:
        return None, True
    if not op_rows:
        return {}, False
    usage_rows = db.execute(
        f"""
        SELECT o.id, u.kind, u.state, u.model, u.native_us,
               json_extract(u.basis,'$.evidence.provider'),
               {_USAGE_TOTAL_EXPR}
        FROM operation o
        JOIN usage_ledger u ON u.op=o.id AND u.kind IN ('unit','scan')
        WHERE o.task IN ({placeholders})
        LIMIT ?
        """,
        (*task_ids, remaining_rows + 1),
    ).fetchall()
    if len(usage_rows) > remaining_rows:
        return None, True
    usage_by_op = defaultdict(list)
    for urow in usage_rows:
        usage_by_op[urow[0]].append(urow[1:])
    total_rows = 0
    by_task = defaultdict(list)
    for orow in op_rows:
        (task_pk, op_pk, accepted_us, terminal_us, active, business, terminal_kind,
         route_id, conn_id, operation_id, config_raw, provider, intent) = orow
        units = usage_by_op.get(op_pk)
        total_rows += len(units) if units else 1
        if total_rows > remaining_rows:
            return None, True
        model, effort, tier = _extract_effective_config(config_raw, conn_id, operation_id)
        head = (task_pk, op_pk, accepted_us, terminal_us, active, business, terminal_kind,
                route_id, model, effort, tier)
        task_group = by_task[task_pk]
        if units:
            for unit in units:
                task_group.append((*head, *unit, provider, intent))
        else:
            task_group.append((*head, None, None, None, None, None, None, provider, intent))
    return by_task, False


def local_tasks(db, providers, now):
    """Keyset pagination. Reject the entire prefix if either work ceiling is reached."""
    if not providers:
        return [], {}
    through = utc_microseconds(now)
    since = through - RETENTION * US
    cursor = scanned = visited = count = 0
    tasks, excluded = [], Counter()
    # created_us has no index. Count physical rows before applying the time
    # predicate, including the sentinel that proves a prefix is incomplete.
    while True:
        limit = min(_PAGE, _TASK_SCAN_LIMIT - visited + 1)
        keys = db.execute(_TASK_KEYS, (cursor, limit)).fetchall()
        if not keys:
            break
        eligible_ids = []
        limit_error = None
        for cursor, created in keys:
            visited += 1
            if visited > _TASK_SCAN_LIMIT:
                limit_error = "task_scan_limit"
                break
            if not since <= created <= through:
                continue
            count += 1
            if count > _TASK_LIMIT:
                limit_error = "task_limit"
                break
            eligible_ids.append(cursor)
        if eligible_ids:
            by_task, row_limit_hit = _fetch_batch_groups(db, eligible_ids, _ROW_LIMIT - scanned)
            if row_limit_hit:
                return [], {"row_limit": 1}
            for task_id in eligible_ids:
                group = by_task.get(task_id)
                if not group:
                    continue
                scanned += len(group)
                if scanned > _ROW_LIMIT:
                    return [], {"row_limit": 1}
                group.sort(key=lambda row: row[1])
                first = group[0]
                provider, intent = first[-2:]
                if provider not in providers:
                    continue
                route, model, effort, tier = first[7:11]
                key = provider, route, model, effort, tier
                if (not isinstance(model, str) or not _MODEL.fullmatch(model)
                        or not isinstance(effort, str) or not _EFFORT.fullmatch(effort)
                        or not _valid_label(route) or not _valid_label(tier)
                        or intent is not None and (not isinstance(intent, str) or not _IDENTIFIER_RE.fullmatch(intent))
                        or any(r[-1] != intent for r in group)
                        or not task_total([tuple(r)[:-1] for r in group], key, since, through)
                        or any(r[11] == "unit" and not r[2] <= r[14] <= r[3] for r in group)):
                    excluded[provider] += 1
                    continue
                tasks.append(Task(*key, intent, first[2], group[-1][3]))
        if limit_error is not None:
            return [], {limit_error: 1}
    return tasks, dict(excluded)


@dataclass(frozen=True)
class Binding:
    provider: str
    account_scope: str | None
    pool_alias: str | None
    epoch: int | None
    generation: int | None
    route: str | None
    group: str | None

    @property
    def physical_key(self):
        return self.provider, self.account_scope, self.pool_alias


@dataclass(frozen=True)
class ExclusiveInterval:
    """Internal verifier output only. Neither TOML nor a quiet local ledger is a verifier."""
    binding: Binding
    issuer: str
    reference: str
    since_us: int
    through_us: int
    settled_through_us: int
    activity_accounted: bool


def _window_points(sample, group):
    for point in sample.points:
        if point.pool == group:
            # The sample timestamp is authoritative even for legacy points.
            if point.microsecond != sample.us % US:
                point = replace(point, microsecond=sample.us % US)
            yield point


def _segment_breaks(series, group):
    """Replay the same per-slot sliding rule as the live meter, including
    observations before a task's left boundary. Also honor hidden bucket breaks.
    """
    streams, breaks = {}, {}
    for sample in series:
        for name, when, reason in sample.breaks:
            if name == group and when not in breaks:
                breaks[when] = reason
                streams.clear()
        if group not in sample.complete:
            streams.clear()
            continue
        for point in _window_points(sample, group):
            stream = streams.get(point.slot, Series()).add(point)
            if len(stream.points) == 1 and stream.reason == "abrupt_drop":
                breaks[sample.us] = "abrupt_drop"
            streams[point.slot] = stream
    return sorted(breaks), breaks


def _interval(binding, task, series, times, proofs, issuers, activity, slots, segments):
    left = bisect_left(times, task.start) - 1
    right = bisect_right(times, task.end)
    if left < 0 or right == len(times):
        return "missing_interval"
    start, end = times[left], times[right]
    covering = [p for p in proofs if p.since_us < end and start < p.through_us
                and p.binding.physical_key == binding.physical_key]
    if len(covering) != 1:
        return "conflicting_or_missing_proof"
    proof, = covering
    if (not binding.account_scope or not binding.route or not binding.pool_alias
            or proof.binding != binding or not proof.reference
            or proof.issuer not in issuers or proof.since_us > start or proof.through_us < end
            or proof.activity_accounted is not True):
        return "unverified_binding"
    if type(proof.settled_through_us) is not int or not task.end <= proof.settled_through_us <= end:
        return "delayed_settlement"
    if any(t is not task and t.provider == binding.provider and t.start <= end and t.end >= start for t in activity):
        return "overlapping_activity"
    boundaries, reasons = segments
    index = bisect_right(boundaries, start)
    if index < len(boundaries) and boundaries[index] <= end:
        return reasons[boundaries[index]]
    previous = first = None
    for sample in series[left:right + 1]:
        if (sample.epoch, sample.generation) != (binding.epoch, binding.generation):
            return "binding_changed"
        points = {p.slot: p for p in _window_points(sample, binding.group)}
        if binding.group not in sample.complete or points.keys() != slots.keys():
            return "missing_window"
        for key, point in points.items():
            if point.at != sample.us // US or point.minutes != slots[key].minutes:
                return "window_changed"
            if reason := point.boundary(now_us=sample.us):
                return reason
            if previous and (reason := discontinuity(previous[key], point)):
                return reason
        first = first or points
        previous = points
    return {k: Fraction(str(first[k].remaining)) - Fraction(str(previous[k].remaining)) for k in slots}


def calibrate(binding, history, tasks, now, *, proofs=(), issuers=(), activity=None):
    """Compute all required windows together. A shared pool yields counts only."""
    head = history.latest
    group = binding.group
    current = {p.slot: p for p in head.points if p.pool == group} if head else {}
    excluded, values = Counter(), defaultdict(list)
    series = history.samples if proofs and issuers else ()
    times = [s.us for s in series]
    if head and proofs and issuers and (not times or times[-1] < head.us):
        series = (*series, head)
        times.append(head.us)
    if not proofs or not issuers:
        excluded["shared_pool"] = len(tasks)
    elif (not head or history.diagnostic or group not in head.complete or not current
          or (head.epoch, head.generation) != (binding.epoch, binding.generation)
          or not 0 <= utc_microseconds(now) - head.us < QUOTA_TTL_SECONDS * US
          or any(p.boundary(now_us=utc_microseconds(now)) for p in current.values())
          or not times or times[-1] != head.us or series[-1] != head
          or any(a >= b for a, b in zip(times, times[1:]))):
        excluded["untrusted_history"] = len(tasks)
    else:
        segments = _segment_breaks(series, group)
        category = tasks[0] if tasks else None
        all_activity = tasks if activity is None else (*tasks, *activity)
        for task in tasks:
            if ((task.provider, task.route) != (binding.provider, binding.route)
                    or (task.model, task.effort, task.service_tier, task.task_tier)
                    != (category.model, category.effort, category.service_tier, category.task_tier)):
                excluded["binding_changed"] += 1
                continue
            sample = _interval(binding, task, series, times, proofs, issuers, all_activity, current, segments)
            if isinstance(sample, str):
                excluded[sample] += 1
            else:
                for slot, delta in sample.items():
                    values[slot].append(delta)
    n = len(next(iter(values.values()), ()))
    basis = "verified_exclusive" if n else "shared_unattributed"
    uncertainty = ("attribution_unavailable" if not n else "insufficient_samples" if n < 3
                   else "small_sample_exploratory" if n < 10 else "empirical")
    windows, estimates = [], []
    for slot, point in current.items():
        samples = sorted(values[slot])
        typical = median(samples) if n >= 3 else None
        high = samples[(9 * n - 1) // 10] if n >= 3 else None
        remaining = Fraction(str(point.remaining))
        if typical and high:
            estimates.append((remaining // typical, remaining // high))
        windows.append({"window": slot, "remaining_percent": point.remaining, "sample_count": n,
                        "zero_delta_count": samples.count(0),
                        "median_task_pp": float(typical) if typical is not None else None,
                        "p90_task_pp": float(high) if high is not None else None,
                        "range_pp": [float(samples[0]), float(samples[-1])] if n >= 10 else None})
    estimate = None
    if estimates and len(estimates) == len(current):
        estimate = {"typical_remaining_tasks": min(v[0] for v in estimates),
                    "conservative_remaining_tasks": min(v[1] for v in estimates)}
    elif n >= 3:
        uncertainty = "resolution_limited"
    return {"basis": basis, "observation_days": 28, "local_task_count": len(tasks), "sample_count": n,
            "excluded": dict(excluded), "uncertainty": uncertainty, "windows": windows,
            "estimated_remaining_tasks": estimate}


def calibration(db, resources, histories, providers, route, now, *, catalog_path=None):
    tasks, excluded = local_tasks(db, providers, now) if db is not None else ([], {})
    pools = {(p["provider"], r, p["quota_group"]): p for p in resources["quota_pools"]
             for r in p["route_ids"] if p["binding_state"] == "matched"}
    groups = defaultdict(list)
    for task in tasks:
        if route is not None and task.route != route:
            continue
        group = agy_quota_group(task.model, override_path=catalog_path) if task.provider == "agy" else "default"
        pool = pools.get((task.provider, task.route, group))
        history = histories.get((task.provider, task.route)) if pool else None
        head = history.latest if history else None
        # Before the first retained observation of this binding we know the
        # local route, but cannot assign past tasks to the current account.
        if head and task.start < (history.samples[0] if history.samples else head).us:
            head = None
        binding = Binding(task.provider, pool["account_scope"] if head else None, group,
                          head.epoch if head else None, head.generation if head else None, task.route, group)
        groups[binding, task.model, task.effort, task.service_tier, task.task_tier].append(task)
    rows = []
    for (binding, model, effort, tier, intent), batch in groups.items():
        history = histories[binding.provider, binding.route] if binding.generation else History()
        rows.append({"provider": binding.provider, "route_id": binding.route, "quota_group": binding.group,
                     "model": model, "effort": effort, "service_tier": tier, "task_tier": intent,
                     "account_scope": binding.account_scope, "pool_alias": binding.pool_alias,
                     "binding_generation": binding.generation, "install_epoch": binding.epoch,
                     **calibrate(binding, history, batch, now)})
    return rows, excluded


def recommendations(policy, binding, reports, resources, usage, now, *, request=None, catalog_path=None,
                    isolated=False, caller_origin=None, blocked=None):
    """Evaluate a conditional execution suggestion, never a dispatch selection."""
    request = request or gate.SelectionRequest()
    rows = []
    for provider, report in reports.items():
        blocker = (blocked or {}).get(provider)
        resolved = {}
        try:
            check_provider_route(policy, provider, binding)
            plan = resolve_selection(policy, provider, binding=binding, model=request.requested_model,
                                     reasoning_effort=request.requested_effort)
            resolved = plan["settings"]["resolved"]
        except ToolError as exc:
            blocker = blocker or exc.code
        if execution_disabled(policy, provider):
            blocker = blocker or "execution_disabled"
        model, effort = resolved.get("model"), resolved.get("reasoning_effort")
        for group in report.get("groups", []):
            name = group["group"]
            matches = provider != "agy" or agy_quota_group(model, override_path=catalog_path) == name
            denial, candidate = blocker, None
            if matches:
                candidate = gate.candidate(provider, model, effort, {**report, "groups": [group]},
                                           usage.get(provider, {}), policy.budget.get(provider),
                                           blocker=blocker, now=now.timestamp(), override_path=catalog_path)
                candidate = replace(candidate, session_isolated=isolated)
                outcome = gate.evaluate_capability_gate(policy.capabilities, [candidate], request)
                denial = candidate.effective_blocker() or outcome.error_code
                if caller_origin and candidate.confirmed_origin in (None, caller_origin):
                    denial = denial or "origin_not_isolated"
            pool = next((p for p in resources["quota_pools"] if p["provider"] == provider
                         and p["quota_group"] == name and binding.route_id in p["route_ids"]), None)
            windows = [w for w in group["windows"] if gate._valid_window(w)
                       and gate._live_window(w, report["freshness"] != "fresh", now.timestamp())]
            tight = min(windows, key=lambda w: w["remaining_percent"], default={})
            evidence = {"freshness": report["freshness"], "model": model if matches else None,
                        "effort": effort if matches else None, "service_tier": resolved.get("service_tier"),
                        "task_tier": request.task_tier, "window": tight.get("slot"),
                        "remaining_percent": candidate.remaining_percent if candidate else tight.get("remaining_percent"),
                        "resets_at": candidate.resets_at if candidate else tight.get("resets_at"),
                        "pace": tight.get("pace_state"),
                        "exhausts_before_reset": any(w.get("will_exhaust_before_reset") for w in windows)}
            action, reason = "verify", "insufficient_evidence"
            if denial or group["state"] in ("exhausted", "ordinary_blocked"):
                action, reason = "avoid", denial or group["state"]
            elif tight.get("remaining_percent") == 0:
                action, reason = "avoid", "quota_exhausted"
            elif candidate is None:
                reason = "model_group_unconfirmed"
            elif not pool or pool["binding_state"] != "matched" or pool.get("diagnostic"):
                reason = "binding_unconfirmed"
            elif (not model or not candidate.confirmed_origin or report["freshness"] != "fresh"
                  or report["basis"] != "native_live" or not group["complete"] or not tight
                  or len(windows) != len(group["windows"])):
                reason = "eligibility_or_quota_unconfirmed"
            elif candidate.exhausts_before_reset or candidate.quota_state in ("critical", "caution"):
                action, reason = "conserve", "exhaustion_risk"
            elif (candidate.quota_state == "healthy" and group["advice"] == "behind"
                  and policy.subscriptions[pool["subscription_ids"][0]].billing_model == "subscription"
                  and tight.get("elapsed_percent") is not None and tight["elapsed_percent"] >= 75
                  and tight["remaining_percent"] == candidate.remaining_percent):
                action, reason = "prefer_for_eligible_work", "behind_pace_before_reset"
            rows.append({"action": action, "provider": provider, "quota_group": name, "reason": reason,
                         "requires_live_admission": True, "calibration_basis": "shared_unattributed",
                         "evidence": evidence})
    return rows


def subscription_economics(
    db,
    policy,
    pricing,
    *,
    providers=None,
    now=None,
    days: int = 28,
    catalog_path=None,
    backtest_passed_tags=None,
    precomputed_evidence=None,
    precomputed_op_intervals=None,
):
    """Additive Wave 3G multi-day/week cumulative USD/1% conversion & capacity view per subscription_tag."""
    from .quota_economics import evaluate_subscription_economics

    return evaluate_subscription_economics(
        db, policy, pricing,
        providers=providers,
        now=now,
        days=days,
        catalog_path=catalog_path,
        backtest_passed_tags=backtest_passed_tags,
        precomputed_evidence=precomputed_evidence,
        precomputed_op_intervals=precomputed_op_intervals,
    )
