"""Bounded, read-only Mode B operation and ledger projections for quota advice."""

from collections import defaultdict
from fractions import Fraction
from itertools import groupby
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


def task_summary(db, providers, route_id=None, *, now):
    """A subscription can be shared. Attribute only settled local units."""
    allowed = set(providers)
    if not allowed:
        return {"task_usage": []}
    through = utc_microseconds(now)
    rows = db.execute(_RECENT).fetchall()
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
