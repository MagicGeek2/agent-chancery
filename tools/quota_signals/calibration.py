"""Read-only task-level accounting and an explicitly hypothetical capacity conversion."""

from dataclasses import dataclass
from fractions import Fraction
from itertools import groupby
import re

from chancery.usage.task_summary import TASK_OPERATIONS, statistics, task_total

from .pools import Binding
from .series import instant, number


_QUERY = f"""
WITH recent AS (
    SELECT id FROM task WHERE provider=? AND created_us>=? AND created_us<=?
    ORDER BY created_us DESC, id DESC LIMIT 256
)
{TASK_OPERATIONS}
ORDER BY o.task,o.id,u.id
"""


@dataclass(frozen=True, slots=True)
class Batch:
    binding: Binding
    since: int
    through: int
    tokens: tuple[int, ...]
    elapsed_us: int
    excluded: int

    def __post_init__(self):
        if (type(self.binding) is not Binding or self.binding.evidence != "native_confirmed"
                or type(self.since) is not int or type(self.through) is not int
                or not self.binding.since <= self.since < self.through < self.binding.until
                or type(self.tokens) is not tuple or type(self.excluded) is not int or self.excluded < 0
                or len(self.tokens) + self.excluded > 256
                or any(type(v) is not int or not 0 <= v <= 10**15 for v in self.tokens)
                or type(self.elapsed_us) is not int
                or not 0 <= self.elapsed_us <= len(self.tokens) * (self.through - self.since) * 1_000_000):
            raise ValueError("invalid_batch")


def ledger_batch(db, binding, since, through):
    """Aggregate never more than 256 tasks of one provider from a caller-supplied Mode B snapshot."""
    start, end = instant(since), instant(through)
    if not binding.since <= start < end < binding.until or binding.evidence != "native_confirmed":
        raise ValueError("unproven_interval")
    bounds = (start * 1_000_000, end * 1_000_000)
    route = binding.route
    key = route.provider, route.route, route.model, route.effort, route.service_tier
    rows = db.execute(_QUERY, (binding.pool.provider, *bounds))
    totals, elapsed, excluded = [], 0, 0
    for _, group in groupby(rows, lambda row: row[0]):
        task = task_total(group, key, *bounds)
        if task is None:
            excluded += 1
        else:
            totals.append(task[0])
            elapsed += task[1]
    return Batch(binding, start, end, tuple(totals), elapsed, excluded)


@dataclass(frozen=True, slots=True)
class Anchor:
    """Caller-supplied equivalent tokens per 100 points of this one window."""
    binding: Binding
    slot: str
    tokens: int
    until: int

    def __post_init__(self):
        if (type(self.binding) is not Binding or self.slot not in self.binding.slots
                or type(self.tokens) is not int or not 0 < self.tokens <= 10**15
                or type(self.until) is not int or not self.binding.since < instant(self.until) <= self.binding.until):
            raise ValueError("invalid_anchor")


@dataclass(frozen=True, slots=True)
class Exclusivity:
    """A scoped assertion, never its own authorization to adjust a route."""

    binding: Binding
    since: int
    until: int
    responsible: str
    reference: str
    level: str = "caller_declared"

    def __post_init__(self):
        if (type(self.binding) is not Binding or self.binding.evidence != "native_confirmed"
                or type(self.since) is not int or type(self.until) is not int
                or not self.binding.since <= self.since < self.until <= self.binding.until
                or not isinstance(self.responsible, str) or not re.fullmatch(r"actor-[1-9][0-9]{0,5}", self.responsible)
                or not isinstance(self.reference, str) or not re.fullmatch(r"proof-[1-9][0-9]{0,5}", self.reference)
                or self.level not in ("caller_declared", "policy_verified")):
            raise ValueError("invalid_exclusivity")

    def covers(self, binding, since, now):
        return self.binding == binding and self.since <= since <= now < self.until

    def describe(self):
        # Pool alias and generation are already carried by the surrounding projection.
        return {"level": self.level, "responsible": self.responsible, "reference": self.reference,
                "since": self.since, "until": self.until}


@dataclass(frozen=True, slots=True)
class ExclusivityPolicy:
    """Offline approvals selected by the parent, outside per-route caller input."""

    approvals: tuple[Exclusivity, ...] = ()

    def __post_init__(self):
        if (type(self.approvals) is not tuple
                or any(type(p) is not Exclusivity or p.level != "policy_verified" for p in self.approvals)
                or len({p.reference for p in self.approvals}) != len(self.approvals)):
            raise ValueError("invalid_exclusivity_policy")

    def recognizes(self, proof, since, now):
        """Require the sole approval intersecting [since, now] to cover it in full.

        Provider, scope and alias identify the physical pool across generations,
        routes and groups. The proof itself must match the full binding.
        """
        key = proof.binding.pool.physical_key
        overlapping = [p for p in self.approvals
                       if p.binding.pool.physical_key == key and p.since <= now and p.until > since]
        return overlapping == [proof] and proof.covers(proof.binding, since, now)


def validate_calibration_inputs(batch, anchor, exclusivity, policy, shared):
    if batch is not None and type(batch) is not Batch:
        raise ValueError("invalid_batch")
    if anchor is not None and type(anchor) is not Anchor:
        raise ValueError("invalid_anchor")
    if shared is not None and type(shared) is not bool:
        raise ValueError("invalid_scope")
    if exclusivity is not None and type(exclusivity) is not Exclusivity:
        raise ValueError("invalid_exclusivity")
    if policy is not None and type(policy) is not ExclusivityPolicy:
        raise ValueError("invalid_exclusivity_policy")


def calibrate(binding, as_of, batch=None, anchor=None, *, exclusivity=None, policy=None, shared=None):
    if type(binding) is not Binding:
        raise ValueError("invalid_binding")
    validate_calibration_inputs(batch, anchor, exclusivity, policy, shared)
    now = instant(as_of)
    # The legacy flag can veto attribution, but False alone never establishes exclusivity.
    since = batch.since if batch is not None else now
    valid = (shared is not True and exclusivity is not None and exclusivity.covers(binding, since, now)
             and (exclusivity.level == "caller_declared"
                  or policy is not None and policy.recognizes(exclusivity, since, now)))
    report = {
        "state": "no_samples", "since": None, "through": None, "tasks": 0, "excluded": 0,
        "sample_at_capacity": False, "mean_tokens": None, "p90_tokens": None,
        "mean_operation_seconds_per_task": None, "mean_pp_per_task": None, "p90_pp_per_task": None,
        "anchor_slot": None, "shared_subscription": not valid,
        **({"exclusivity": exclusivity.describe()} if valid else {}),
    }
    if batch is None:
        return report
    if batch.binding != binding or not binding.since <= batch.since < batch.through <= now < binding.until:
        raise ValueError("wrong_batch")
    n = len(batch.tokens)
    report.update(since=batch.since, through=batch.through, tasks=n, excluded=batch.excluded,
                  sample_at_capacity=n + batch.excluded == 256)
    if not n:
        return report
    total = sum(batch.tokens)
    mean = Fraction(total, n)
    report.update(statistics(batch.tokens, batch.elapsed_us))
    if n < 3:
        report["state"] = "insufficient_tasks"
    elif not valid:
        report["state"] = "shared_unattributed"
    elif anchor is None:
        report["state"] = "no_anchor"
    elif anchor.binding != binding or not now < anchor.until:
        report["state"] = "anchor_mismatch"
    elif not total:
        report["state"] = "zero_observed"
    else:
        report.update(state="manual_estimate", anchor_slot=anchor.slot,
                      mean_pp_per_task=number(mean * 100 / anchor.tokens),
                      p90_pp_per_task=number(Fraction(report["p90_tokens"] * 100, anchor.tokens)))
    return report
