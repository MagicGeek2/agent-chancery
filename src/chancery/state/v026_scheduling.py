"""Capacity accounting for the optional execution-based policy."""

from collections import defaultdict
from dataclasses import dataclass
import json

from chancery.common import dumps, utc_now
from . import StateError, task_claims
from .v026 import OperationRef
from .v026_schema import (
    CLEAR_PAUSE, LEGACY_CLEAR_PAUSE, ensure_operation_scheduling, has_operation_scheduling, operation_scheduling_columns,
)


@dataclass(frozen=True)
class SchedulingCaller:
    family: str
    key: str
    granularity: str
    fallback_keys: tuple[str, ...] = ()
    burst_eligible: bool = True
    connection_key: str | None = None


def _held_rows(db):
    scheduling = operation_scheduling_columns(db)
    columns = ",".join(f"s.{name}" if name in scheduling else f"NULL AS {name}" for name in (
        "caller_key", "caller_granularity", "caller_connection_key", "pause_owner_id", "pause_lock_identity", "pause_claim_id",
    ))
    join = "LEFT JOIN v026_operation_scheduling s USING(provider,task_id,operation_id)" if scheduling else ""
    return db.execute(f"""
        SELECT c.provider,c.task_id,c.operation_id,c.state,o.caller_family,{columns}
        FROM v026_capacity c JOIN v026_operation o USING(provider,task_id,operation_id)
        {join} WHERE c.state IN ('held','held_unknown')
    """)


def _live_pause(root, row):
    if row["state"] != "held" or row["pause_claim_id"] is None:
        return False
    try:
        identity = json.loads(row["pause_lock_identity"])
        claim = task_claims.held(root, row["task_id"], identity)
    except (OSError, ValueError, TypeError, StateError):
        return False
    return (claim is not None and claim["owner_id"] == row["pause_owner_id"]
            and claim["claim_id"] == row["pause_claim_id"])


def _operation_key(row):
    return row["provider"], row["task_id"], row["operation_id"]


def _counts(rows, waiting, limit):
    paused = sum(_operation_key(row) in waiting for row in rows)
    active = len(rows) - paused
    return {"limit": limit, "active": active, "uncertain": sum(row["state"] == "held_unknown" for row in rows),
            "available": None if limit is None else max(0, limit - active),
            "waiting": paused, "open": len(rows)}


class ExecutionCapacity:
    def __init__(self, db, root, policy, caller=None, *, admitting=None):
        self.rows = tuple(_held_rows(db))
        self.by_provider = defaultdict(list)
        for row in self.rows:
            self.by_provider[row["provider"]].append(row)
        self.limit = policy.max_active
        self.max_open = policy.concurrency.max_open
        self.pools = policy.concurrency.providers
        self.caller = caller
        self.waiting = set()
        self._checked = set()
        self.totals = _counts(self.rows, self.waiting, self.limit)
        if admitting is not None:
            blocked = self.pool(admitting)["blocked_by"]
            # Unverified pauses are charged as execution. Only inspect the
            # claims if discounting execution could affect this admission.
            if not blocked or blocked[0] == "open":
                return
            if blocked == ["provider_execution"]:
                self.verify_pauses(root, providers=(admitting,))
                return
        self.verify_pauses(root)

    def verify_pauses(self, root, *, providers=None):
        names = self.by_provider.keys() if providers is None else set(providers)
        for name in names - self._checked:
            self.waiting.update(_operation_key(row) for row in self.by_provider.get(name, ()) if _live_pause(root, row))
            self._checked.add(name)
        self.totals = _counts(self.rows, self.waiting, self.limit)

    def _root_blockers(self):
        return [scope for scope, full in (
            ("open", self.totals["open"] >= self.max_open),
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
                _operation_key(row) not in self.waiting and (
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
                    _operation_key(row) not in self.waiting and row["caller_family"] in (None, "unknown", caller.family)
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
        excess = {"open": max(0, self.totals["open"] - self.max_open)}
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


def clear_pause(db, provider, task_id, reason, *, operation_id=None, record=False):
    columns = operation_scheduling_columns(db)
    if not columns:
        return
    clear = CLEAR_PAUSE if "pause_claim_id" in columns else LEGACY_CLEAR_PAUSE
    operation = "AND operation_id=?" if operation_id is not None else ""
    pending = "" if record else "AND pause_turn_id IS NOT NULL"
    db.execute(f"""
        UPDATE v026_operation_scheduling SET {clear}, resume_reason=?
        WHERE provider=? AND task_id=? {operation} {pending}
    """, (reason, provider, task_id, *((operation_id,) if operation_id is not None else ())))


def publish_pause(db, task, turn, request, kind, lock_identity, claim_id):
    if not has_operation_scheduling(db):
        return False
    ensure_operation_scheduling(db)
    op = OperationRef(task["provider"], task["task_id"], turn["operation_id"])
    return db.execute("""
        UPDATE v026_operation_scheduling SET pause_turn_id=?,pause_request_id=?,pause_generation=?,
          pause_owner_id=?,pause_lock_identity=?,pause_claim_id=?,pause_kind=?,paused_at=?
        WHERE (provider,task_id,operation_id)=(?,?,?) AND pause_turn_id IS NULL AND EXISTS (
            SELECT 1 FROM v026_capacity c WHERE (c.provider,c.task_id,c.operation_id)=(?,?,?) AND c.state='held'
        )
    """, (turn["turn_id"], request["request_id"], request["generation"], task["owner_id"], dumps(lock_identity),
          claim_id, kind, utc_now(), op.provider, op.task_id, op.operation_id,
          op.provider, op.task_id, op.operation_id)).rowcount > 0
