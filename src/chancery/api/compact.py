"""Token-efficient JSON compaction for Agent-facing CLI and MCP surfaces (ADR-0006).

Preserves all identity, explicit unknown/error diagnostics, and contract-required
buckets while stripping redundant null/empty optional fields and pretty-print whitespace.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import json


_DEFAULT_PRESERVE_KEYS = frozenset({
    "status",
    "state",
    "reason",
    "code",
    "contract_version",
    "health",
    "confirmed_not_sent",
    "send_unknown_frozen",
    "confirmed_in_flight",
})


def prune_empty(value, *, preserve_keys: Iterable[str] = ()):
    """Recursively drop None, empty dicts, and empty lists except preserved keys."""
    preserved = _DEFAULT_PRESERVE_KEYS | frozenset(preserve_keys)
    if isinstance(value, Mapping):
        out = {}
        for key, item in value.items():
            cleaned = prune_empty(item, preserve_keys=preserved)
            if key in preserved:
                if cleaned is not None or key in ("reason", "state", "status", *_MONEY):
                    out[key] = cleaned
                continue
            if cleaned is None or cleaned == {} or cleaned == []:
                continue
            out[key] = cleaned
        return out
    if isinstance(value, list):
        return [prune_empty(item, preserve_keys=preserved) for item in value]
    return value


def dumps_compact(value, *, prune: bool = False, preserve_keys: Iterable[str] = ()) -> str:
    """Emit deterministic single-line UTF-8 JSON without pretty-print padding."""
    payload = prune_empty(value, preserve_keys=preserve_keys) if prune else value
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def compact_ps_payload(report: Mapping) -> dict:
    """Compact `chancery ps --json --compact` while preserving slots and task identities."""
    slots = report.get("slots")
    out: dict = {}
    if isinstance(slots, Mapping):
        compact_slots = {k: v for k, v in slots.items() if v is not None and v is not False}
        if isinstance(providers := slots.get("providers"), Mapping):
            compact_slots["providers"] = {
                name: {k: v for k, v in pool.items() if v is not None and v is not False}
                for name, pool in providers.items()
                if isinstance(pool, Mapping)
            }
        out["slots"] = compact_slots
    tasks = []
    for task in report.get("tasks", ()):
        if not isinstance(task, Mapping):
            continue
        row = {
            k: v
            for k, v in task.items()
            if v is not None and v != "" and v != {} and v != []
        }
        # Omit redundant attention when identical to state.
        if row.get("attention") == row.get("state"):
            row.pop("attention", None)
        tasks.append(row)
    out["tasks"] = tasks
    return out


_MONEY = (
    "pricing", "usage_cost", "cost_budget", "cost_multiplier", "cost_usd", "base_cost_usd",
    "adjusted_cost_usd", "display_cost", "fx_as_of", "fx_source", "policy_revision",
    "budget_currency", "limit_amount", "accounted_amount", "grounded_amount",
    "estimated_ungrounded_amount", "ungrounded_op_count", "ungrounded_warning",
    "reserved_amount", "unresolved_amount", "available_amount", "usage_fraction",
    "booked_cash_cny", "booked_cash_usd", "coverage", "channel_breakdown",
)


_QUOTA_VIEWS = (
    "lead_quota_alert", "quota_alerts", "resources", "capacity_calibration",
    "allocation_recommendations", "capacity_excluded", "subscription_tags",
    "subscription_economics", "pacing", "spillover_active", "api_channels",
    "provider_bindings", "control_capabilities",
)
_QUOTA_KEYS = (
    *_QUOTA_VIEWS, "quota_pools", "subscriptions", "unbound_resources", "binding_conflicts",
    "excluded", "active_tag", "active_kind", "active_display_name", "active_pricing_mode",
    "active_multiplier", "binding_state", "binding_source", "conflict_reason", "profiles",
    "quarantined", "untagged_buckets", "tags", "display_name", "display_source", "plan",
    "monthly_fee", "currency", "cc_status", "cc_card_short_id", "cc_category", "cc_mode_hint",
    "cc_cost_multiplier_hint", "billing_model", "billing_source", "binding_generation",
    "binding_changed", "needs_identity_reconciliation", "invalidation_reason", "multiplier_confirmed",
    "cash_budget_configured", "budget_reminder",
    "api_channel", "api_channel_tag",
    "slots", "conversion", "capacity", "monthly_value", "warmup_progress",
    "recommended_order", "estimated_budget", "pacing_rationale",
)


def compact_quota_payload(payload: Mapping) -> dict:
    """Compact `chancery quota --json --compact` without hiding unknown/error states."""
    quotas = {}
    for provider, entry in (payload.get("quotas") or {}).items():
        if not isinstance(entry, Mapping):
            continue
        cleaned = prune_empty(
            entry,
            preserve_keys=(*_MONEY, "basis", "freshness", "state", "group", "slot", "remaining_percent", "reason"),
        )
        if isinstance(cleaned.get("last_attempt"), Mapping) and cleaned["last_attempt"].get("reason") is None:
            cleaned["last_attempt"].pop("reason", None)
        quotas[provider] = cleaned
    out: dict = {"quotas": quotas}
    for key in _QUOTA_VIEWS:
        if key in payload:
            out[key] = prune_empty(payload[key], preserve_keys=_QUOTA_KEYS)
    if errors := payload.get("errors"):
        out["errors"] = prune_empty(errors, preserve_keys=("code", "reason", "message"))
    return out


def compact_control_payload(report: Mapping) -> dict:
    """Compact `chancery control --json --compact` while keeping control-plane/1 keys intact."""
    preserve = (
        *_MONEY, *_QUOTA_KEYS,
        "contract_version",
        "state_root_id",
        "as_of",
        "health",
        "policy",
        "revision",
        "quota_scope",
        "diagnostic",
        "slots",
        "tasks",
        "items",
        "waiting_for_approval",
        "sessions_count",
        "delegations_total",
        "delegations_truncated",
        "delegation_counts",
        "confirmed_not_sent",
        "send_unknown_frozen",
        "confirmed_in_flight",
    )
    cleaned = prune_empty(report, preserve_keys=preserve)
    if "tasks" not in cleaned:
        cleaned["tasks"] = []
    return cleaned


def compact_mcp_summary(body: Mapping) -> dict:
    """Strip redundant null/empty optional keys from high-frequency MCP summaries."""
    preserve = (
        *_MONEY, *_QUOTA_KEYS,
        "task_id",
        "operation_id",
        "turn_id",
        "provider",
        "state",
        "status",
        "reason",
        "code",
        "tasks",
        "rows",
        "excluded",
        "pending_requests",
        "confirmed_not_sent",
        "send_unknown_frozen",
        "confirmed_in_flight",
    )
    return prune_empty(body, preserve_keys=preserve)
