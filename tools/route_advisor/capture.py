"""Consistency checks on supplied control and list_delegates JSON records."""

from dataclasses import dataclass
from datetime import datetime

from chancery.common import ToolError, utc_microseconds
from chancery.feedback.issues import parse_timestamp, safe_identifier
from chancery.policy.combinations import PROVIDERS
from chancery.policy.config import Policy
from chancery.policy.overrides import restrict
from chancery.policy.selection import RouteBinding
from chancery.state.modeb_schema import validate_meta

from .metrics import factor


class Verify(Exception):
    """Insufficient evidence to rank one otherwise plausible candidate."""


def _active(records, at):
    if not isinstance(records, (tuple, list)):
        raise ValueError("Expected the active temporary rules")
    active = {}
    for row in records:
        if not isinstance(row, dict) or row.get("status") != "active":
            raise ValueError("Expected active rules only")
        key = row.get("id")
        start, end = (parse_timestamp(row.get(field)) for field in ("created_at", "expires_at"))
        if (not safe_identifier(key) or key in active or not start or not end or not start <= at < end
                or row.keys() - {"id", "created_at", "expires_at", "remaining_seconds", "status",
                                 "kind", "provider", "model", "effort", "tier", "max_active"}):
            raise ValueError("Inconsistent temporary rule evidence at the capture time")
        value = {k: row[k] for k in ("kind", "provider", "model", "effort", "tier", "max_active") if k in row}
        value.update(v=1, created_us=utc_microseconds(start), expires_us=utc_microseconds(end))
        active[key] = validate_meta("policy", "override/" + key, value)
    return active


@dataclass(frozen=True)
class Capture:
    at: datetime
    root_id: str
    policy: Policy
    binding: RouteBinding
    active: dict
    rows: dict
    excluded: dict

    @classmethod
    def pair(cls, snapshot, control, delegates, binding):
        """Validate all observable joins. A connection's origin still needs the caller's attestation."""
        if not isinstance(control, dict) or not isinstance(delegates, dict):
            raise ValueError("Expected control and list_delegates JSON objects")
        at = parse_timestamp(control.get("as_of"))
        root_id = control.get("state_root_id")
        summary = control.get("policy")
        if not at or not safe_identifier(root_id) or not isinstance(summary, dict):
            raise ValueError("Expected a dated control snapshot with a state root")
        if snapshot.overrides or not snapshot.revision or snapshot.revision != summary.get("revision"):
            raise ValueError("Supply the permanent snapshot at the control revision")
        route = control.get("route_id")
        if route is not None and (not isinstance(route, str) or not route.strip()):
            raise ValueError("Invalid registration route")
        binding = binding or RouteBinding(route_id=route)
        if (binding.route_id != route or delegates.get("scope") != "current_connection"
                or delegates.get("state_root_id", root_id) != root_id
                or delegates.get("route_id", binding.route_id) != binding.route_id
                or delegates.get("policy_revision", snapshot.revision) != snapshot.revision):
            raise ValueError("Mismatched state root, registration or connection scope")
        active = _active(summary.get("active_overrides", ()), at)
        if active != _active(delegates.get("active_overrides", ()), at):
            raise ValueError("Temporary rules changed between observations")
        policy = restrict(snapshot.document, [active[key] for key in sorted(active)])
        rows, excluded = {}, {}
        for field, target in (("rows", rows), ("excluded", excluded)):
            if not isinstance(delegates.get(field), list):
                raise ValueError("Expected rows and exclusions from list_delegates")
            for row in delegates[field]:
                name = row.get("provider") if isinstance(row, dict) else None
                valid = PROVIDERS if field == "rows" else (*PROVIDERS, "claude")
                if name not in valid or name in rows or name in excluded:
                    raise ValueError("Expected one entry per configured provider")
                target[name] = row
        return cls(at, root_id, policy, binding, active, rows, excluded)


def _full():
    raise ToolError("capacity_reached", "No eligible execution slot at capture time")


def _same(left, right, fields):
    return all(field in left and field in right and type(left[field]) is type(right[field])
               and left[field] == right[field] for field in fields)


def slots(policy, control, delegates, row):
    """A registration can use burst capacity only with caller-specific MCP evidence."""
    name = row["provider"]
    total = control.get("slots")
    config = policy.concurrency
    max_open = config.max_open if config else None
    if not isinstance(total, dict) or not isinstance(total.get("providers"), dict):
        raise Verify("missing_capacity")
    pool = total["providers"].get(name)
    if not isinstance(pool, dict) or not all(type(n) is int and n >= 0 for n in (
        total.get("active"), total.get("open"), pool.get("active"),
    )):
        raise Verify("missing_capacity")
    limit, active, opened = policy.max_active, total["active"], total["open"]
    if (limit is not None and active >= limit) or (max_open is not None and opened >= max_open):
        _full()
    rule = config.providers.get(name) if config else None
    bound = rule.max_active if rule else None
    burst = rule.first_session_burst if rule else 0
    used = pool["active"]
    if bound is not None and used >= bound + burst:
        _full()
    available = None if limit is None else limit - active
    regular = None if bound is None else max(0, bound - used)
    expected = {"limit": limit, "max_open": max_open, "available": available}
    provider = {"limit": bound, "burst": burst, "regular_available": regular}
    if (not used <= active <= opened or not _same(total, expected, expected)
            or not _same(pool, provider, provider)):
        raise Verify("inconsistent_capacity")
    if config:
        current, caller = delegates.get("concurrency"), row.get("capacity")
        if (not isinstance(current, dict) or not isinstance(caller, dict)
                or not isinstance(current.get("providers"), dict) or current["providers"].get(name) != caller
                or not _same(total, current, ("active", "open", *expected))
                or not _same(pool, caller, ("active", "burst_available", *provider))):
            raise Verify("inconsistent_capacity")
        if caller.get("eligible_now") is False or caller.get("blocked_by"):
            _full()
        if caller.get("eligible_now") is not True or caller.get("blocked_by") != []:
            raise Verify("unverified_capacity")
        if regular == 0:
            if (type(caller.get("caller_active")) is not int or caller["caller_active"] != 0
                    or caller.get("caller_granularity") not in ("connection", "session", "host_process")
                    or type(caller["burst_available"]) is not int
                    or caller["burst_available"] != bound + burst - used):
                raise Verify("unverified_burst")
            return factor("caller_burst", -10, extra_slots=caller["burst_available"])
    elif "concurrency" in delegates or "capacity" in row:
        raise Verify("inconsistent_capacity")
    if pool.get("eligible_now") is not True or pool.get("blocked_by") != []:
        raise Verify("unverified_capacity")
    last = 1 in (regular, available) or max_open == opened + 1
    return factor("last_slot" if last else "available", -3 if last else 0,
                  global_slots=available, provider_slots=regular)
