"""Bounded, read-only Mode B operation and ledger projections for quota advice."""

from collections import defaultdict
from fractions import Fraction
from itertools import groupby
import json
import re

from chancery.common import utc_microseconds


# Only expose the effective fields needed for attribution. For v3 compressed records the
# writer already validated the native reference before storing the shared effective section.
def _effective(field):
    path = f"$.effective.{field}"
    return f"""CASE
        WHEN json_extract(t.config,'$.v')=3 AND json_type(t.config,'$.sections.effective')='array'
          AND json_array_length(t.config,'$.sections.effective')=3
          AND json_type(t.config,'$.sections.effective[2]')='object'
          THEN json_extract(t.config,'$.sections.effective[2].{field}')
        WHEN json_extract(t.config,'$.v') IN (1,2,3) AND json_extract(t.config,'{path}.level')='server_reported'
          AND (SELECT COUNT(*) FROM json_each(t.config,'{path}.native_ref'))=2
          AND json_extract(t.config,'{path}.native_ref.connection_id')=t.connection_id
          AND json_extract(t.config,'{path}.native_ref.operation_id')=o.operation_id
          THEN json_extract(t.config,'{path}.value')
        END"""


def task_operations(*, include_intent=False):
    intent = ", json_extract(o.selection, '$.settings.capability.task_tier')" if include_intent else ""
    return f"""
SELECT o.task, o.id, o.accepted_us, t.terminal_us, o.active, o.business, t.terminal_kind,
       json_extract(o.selection,'$.route_id'), {_effective("model")}, {_effective("reasoning_effort")},
       {_effective("service_tier")}, u.kind, u.state, u.model, u.native_us,
       json_extract(u.basis,'$.evidence.provider'),
       CASE WHEN json_type(u.parts,'$.total_tokens')='integer'
                 AND (json_type(u.parts,'$.total') IS NULL OR
                      (json_type(u.parts,'$.total')='integer' AND
                       json_extract(u.parts,'$.total_tokens')=json_extract(u.parts,'$.total')))
              THEN json_extract(u.parts,'$.total_tokens')
            WHEN json_type(u.parts,'$.total_tokens') IS NULL AND json_type(u.parts,'$.total')='integer'
              THEN json_extract(u.parts,'$.total') END, o.provider{intent}
FROM recent r CROSS JOIN operation o ON o.task=r.id
LEFT JOIN turn t ON t.op=o.id
LEFT JOIN usage_ledger u ON u.op=o.id AND u.kind IN ('unit','scan')
"""


TASK_OPERATIONS = task_operations()


_USAGE_TOTAL_EXPR = """CASE WHEN json_type(u.parts,'$.total_tokens')='integer'
                 AND (json_type(u.parts,'$.total') IS NULL OR
                      (json_type(u.parts,'$.total')='integer' AND
                       json_extract(u.parts,'$.total_tokens')=json_extract(u.parts,'$.total')))
              THEN json_extract(u.parts,'$.total_tokens')
            WHEN json_type(u.parts,'$.total_tokens') IS NULL AND json_type(u.parts,'$.total')='integer'
              THEN json_extract(u.parts,'$.total') END"""


def _extract_effective_config(config_raw, connection_id, operation_id):
    """Python equivalent of SQL `_effective(...)`, evaluated once per turn instead of per ledger row."""
    if not config_raw:
        return None, None, None
    try:
        cfg = json.loads(config_raw)
    except (TypeError, ValueError):
        return None, None, None
    if not isinstance(cfg, dict):
        return None, None, None
    version = cfg.get("v")
    if version == 3 and type(version) is int:
        sections = cfg.get("sections")
        if isinstance(sections, dict):
            eff_sec = sections.get("effective")
            if isinstance(eff_sec, list) and len(eff_sec) == 3 and isinstance(eff_sec[2], dict):
                data = eff_sec[2]
                return data.get("model"), data.get("reasoning_effort"), data.get("service_tier")
    if type(version) is int and version in (1, 2, 3):
        eff = cfg.get("effective")
        if isinstance(eff, dict):
            def _pick(field):
                node = eff.get(field)
                if not isinstance(node, dict) or node.get("level") != "server_reported":
                    return None
                ref = node.get("native_ref")
                if (isinstance(ref, dict) and len(ref) == 2
                        and ref.get("connection_id") == connection_id
                        and ref.get("operation_id") == operation_id):
                    return node.get("value")
                return None

            return _pick("model"), _pick("reasoning_effort"), _pick("service_tier")
    return None, None, None


def _reconstruct_task_rows(op_rows, usage_rows, *, include_intent=False):
    usage_by_op = defaultdict(list)
    for urow in usage_rows:
        usage_by_op[urow[0]].append(urow[1:])
    reconstructed = []
    for orow in op_rows:
        if include_intent:
            (task_pk, op_pk, accepted_us, terminal_us, active, business, terminal_kind,
             route_id, conn_id, operation_id, config_raw, provider, intent) = orow
            tail = (provider, intent)
        else:
            (task_pk, op_pk, accepted_us, terminal_us, active, business, terminal_kind,
             route_id, conn_id, operation_id, config_raw, provider) = orow
            tail = (provider,)
        model, effort, tier = _extract_effective_config(config_raw, conn_id, operation_id)
        head = (task_pk, op_pk, accepted_us, terminal_us, active, business, terminal_kind,
                route_id, model, effort, tier)
        units = usage_by_op.get(op_pk)
        if units:
            for unit in units:
                reconstructed.append((*head, *unit, *tail))
        else:
            reconstructed.append((*head, None, None, None, None, None, None, *tail))
    return reconstructed


def task_total(rows, key, since, through):
    """Accept a task only when every operation and all its usage units agree."""
    total, elapsed = 0, 0
    previous_end = since
    for _, units in groupby(rows, lambda row: row[1]):
        counted = False
        for row in units:
            (_, _, start, end, active, outcome, terminal, selected, model, effort, tier, kind, state,
             unit_model, at, source, amount, provider) = row
            if (active or outcome != "succeeded" or terminal != "completed" or end is None
                    or not previous_end <= start <= end <= through or source not in (None, provider)
                    or (provider, selected, model, effort, tier) != key):
                return None
            if kind == "scan" and state in ("settled", "not_applicable"):
                continue
            if (kind != "unit" or state != "settled" or unit_model not in (None, model)
                    or at is None or not since <= at <= through or type(amount) is not int or amount < 0):
                return None
            total += amount
            if total > 10**15:
                return None
            counted = True
        if not counted:
            return None
        elapsed += end - start
        previous_end = end
    return total, elapsed


def statistics(tokens, elapsed_us):
    count = len(tokens)
    return {
        "mean_tokens": round(float(Fraction(sum(tokens), count)), 6),
        "p90_tokens": sorted(tokens)[(9 * count - 1) // 10],
        "mean_operation_seconds_per_task": round(float(Fraction(elapsed_us, count * 1_000_000)), 6),
    }


# Keep the inner loop on the indexed task history even on a large ledger.
# The row ceiling also bounds a single pathological task. Never publish a
# partial task or a biased prefix when the query hits that ceiling.
_RECENT = f"""
WITH recent AS (SELECT id FROM task ORDER BY id DESC LIMIT 256)
{TASK_OPERATIONS}
LIMIT 4097
"""
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+-]{0,95}(?:/[A-Za-z0-9][A-Za-z0-9_.+-]{0,95})?")
_EFFORT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+-]{0,31}")


_RECENT_OPS = """
WITH recent AS (SELECT id FROM task ORDER BY id DESC LIMIT 256)
SELECT o.task, o.id, o.accepted_us, t.terminal_us, o.active, o.business, t.terminal_kind,
       json_extract(o.selection,'$.route_id'), t.connection_id, o.operation_id, t.config, o.provider
FROM recent r CROSS JOIN operation o ON o.task=r.id
LEFT JOIN turn t ON t.op=o.id
LIMIT 4097
"""
_RECENT_USAGE = f"""
WITH recent AS (SELECT id FROM task ORDER BY id DESC LIMIT 256)
SELECT o.id, u.kind, u.state, u.model, u.native_us,
       json_extract(u.basis,'$.evidence.provider'),
       {_USAGE_TOTAL_EXPR}
FROM recent r CROSS JOIN operation o ON o.task=r.id
JOIN usage_ledger u ON u.op=o.id AND u.kind IN ('unit','scan')
LIMIT 4097
"""


def task_summary(db, providers, route_id=None, *, now):
    """A subscription can be shared. Attribute only settled local units."""
    allowed = set(providers)
    if not allowed:
        return {"task_usage": []}
    through = utc_microseconds(now)
    op_rows = db.execute(_RECENT_OPS).fetchall()
    if len(op_rows) > 4096:
        return {"task_usage": [], "task_usage_reason": "row_limit"}
    usage_rows = db.execute(_RECENT_USAGE).fetchall() if op_rows else []
    if len(usage_rows) > 4096:
        return {"task_usage": [], "task_usage_reason": "row_limit"}
    rows = _reconstruct_task_rows(op_rows, usage_rows, include_intent=False)
    if len(rows) > 4096:
        return {"task_usage": [], "task_usage_reason": "row_limit"}
    rows.sort(key=lambda row: (row[0], row[1]))
    groups = defaultdict(list)
    for _, task in groupby(rows, lambda row: row[0]):
        operations = list(task)
        first = operations[0]
        provider = first[-1]
        route, model, effort, tier = first[7:11]
        if (provider not in allowed or (route_id is not None and route != route_id)
                or not isinstance(model, str) or not _MODEL.fullmatch(model)
                or not isinstance(effort, str) or not _EFFORT.fullmatch(effort)):
            continue
        if sample := task_total(operations, (provider, route, model, effort, tier), 0, through):
            groups[provider, model, effort].append(sample)
    result = []
    for (provider, model, effort), values in sorted(groups.items()):
        tokens, elapsed = zip(*values, strict=True)
        result.append({"provider": provider, "model": model, "effort": effort, "sample_tasks": len(values),
                       "shared_subscription": True, **statistics(tokens, sum(elapsed))})
    return {"task_usage": result}
