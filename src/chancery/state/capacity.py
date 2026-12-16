"""Execution limits over held operations. Storage adapters alone verify pause claims."""

from collections import defaultdict
from dataclasses import dataclass


@dataclass(frozen=True)
class SchedulingCaller:
    family: str
    key: str
    granularity: str
    fallback_keys: tuple[str, ...] = ()
    burst_eligible: bool = True
    connection_key: str | None = None


def operation_key(row):
    return row["provider"], row["task_id"], row["operation_id"]


def _counts(rows, waiting, limit):
    paused = sum(operation_key(row) in waiting for row in rows)
    active = len(rows) - paused
    return {"limit": limit, "active": active, "uncertain": sum(row["state"] == "held_unknown" for row in rows),
            "available": None if limit is None else max(0, limit - active),
            "waiting": paused, "open": len(rows)}


class ExecutionPools:
    """Compute admission, projections and refusal evidence over one supplied snapshot.

    Rows use the same provider, task, operation, state and caller keys in both
    stores. Unverified pauses are charged as execution. Verified pauses still
    count towards max_open. None means unlimited and zero means disabled.
    """

    def __init__(self, rows, *, max_active, max_open, providers, caller, waiting=()):
        self.rows = tuple(rows)
        self.by_provider = defaultdict(list)
        for row in self.rows:
            self.by_provider[row["provider"]].append(row)
        self.limit = max_active
        self.max_open = max_open
        self.pools = providers
        self.caller = caller
        self.waiting = set(waiting)
        self.totals = _counts(self.rows, self.waiting, self.limit)

    def include_verified_pauses(self, keys):
        self.waiting.update(keys)
        self.totals = _counts(self.rows, self.waiting, self.limit)

    def _root_blockers(self):
        return [scope for scope, full in (
            ("open", self.max_open is not None and self.totals["open"] >= self.max_open),
            ("global_execution", self.totals["available"] == 0),
        ) if full]

    def _pool(self, provider):
        rule = self.pools.get(provider)
        limit = rule.max_active if rule else None
        burst = rule.first_session_burst if rule else 0
        rows = self.by_provider.get(provider, ())
        counts = _counts(rows, self.waiting, limit)
        active = counts["active"]
        caller = self.caller
        caller_active, reason = None, None
        if caller is not None:
            keys = (caller.key, *caller.fallback_keys)
            caller_active = sum(
                operation_key(row) not in self.waiting and (
                    row["caller_key"] in keys
                    or caller.granularity == "connection" and row["caller_connection_key"] == caller.key
                ) for row in rows
            )
        blocked = self._root_blockers()
        available = max(0, limit + burst - max(active, limit)) if limit is not None else 0
        can_burst = caller is not None and caller.burst_eligible and not caller_active
        if limit is not None and active >= limit:
            if available:
                if not caller or not caller.burst_eligible:
                    reason = "caller_identity_unverified"
                elif caller_active:
                    reason = "caller_already_active"
                elif any(
                    operation_key(row) not in self.waiting and row["caller_family"] in (None, "unknown", caller.family)
                    and (row["caller_key"] is None or (
                        caller.granularity == "connection" and row["caller_connection_key"] is None
                        and row["caller_granularity"] in ("session", "host_process")
                    )) for row in rows
                ):
                    reason = "caller_identity_unverified"
            if not available or not can_burst or reason:
                blocked.append("provider_execution")
        counts["regular_available"] = counts.pop("available")
        excess = max(0, active - limit - burst) if limit is not None else 0
        return {
            **counts, "burst": burst, "burst_available": available, "caller_active": caller_active,
            "caller_granularity": caller.granularity if caller else None, "eligible_now": not blocked,
            "blocked_by": blocked, "over_limit": excess > 0, **({"excess": excess} if excess else {}),
        }, can_burst, reason

    def pool(self, provider):
        return self._pool(provider)[0]

    def view(self, providers):
        pools = {name: self.pool(name) for name in providers}
        excess = {}
        if self.max_open is not None:
            excess["open"] = max(0, self.totals["open"] - self.max_open)
        if self.limit is not None:
            excess["global_execution"] = max(0, self.totals["active"] - self.limit)
        excess = {scope: count for scope, count in excess.items() if count}
        pool_over = any(self.pool(name)["over_limit"] for name in self.pools.keys() - pools.keys())
        return {**self.totals, "max_open": self.max_open, "providers": pools,
                "over_limit": bool(excess) or pool_over or any(pool["over_limit"] for pool in pools.values()),
                **({"excess": excess} if excess else {})}

    def refusal(self, provider, revision):
        pool, can_burst, reason = self._pool(provider)
        blocked = pool["blocked_by"]
        scope = blocked[0]
        limit, active, uncertain = self.limit, self.totals["active"], self.totals["uncertain"]
        if scope == "open":
            limit, active = self.max_open, self.totals["open"]
        elif scope == "provider_execution":
            limit = pool["limit"] + (pool["burst"] if can_burst and not reason else 0)
            active, uncertain = pool["active"], pool["uncertain"]
        metadata = {
            "limit_scope": scope, "blocked_by": blocked, "provider": provider, "global": self.view(()),
            "pool": pool, "policy_revision": revision,
        }
        metadata["global"].pop("providers")
        if scope == "provider_execution" and reason:
            metadata["reason"] = reason
        return limit, active, uncertain, metadata

    def blocks_owner(self, scope, provider, owner):
        ref = owner.operation
        return scope == "open" or ((ref.provider, ref.task_id, ref.operation_id) not in self.waiting
                                   and (scope == "global_execution" or ref.provider == provider))
