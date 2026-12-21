"""Report token amounts, price coverage, and original source references."""

from bisect import bisect_left, bisect_right
from collections import defaultdict

from chancery.common import utc_microseconds
from chancery.state import StateError, _validated_root
from chancery.state.classify import classify_root, classify_snapshot
from chancery.state.readonly import read_snapshot

from .callers import claude_replies
from .pricing import aggregate
from .normalization import normalize
from .source import instant, subtotal, sum_complete


SCHEMA = "agent-chancery-usage-report-v2"


def token_totals(units, *, complete):
    valid = [u for u in units if u.state != "conflict"]
    incoming = [u.parts.get("input_tokens") for u in valid]
    settled = subtotal(u.parts.get("total_tokens") for u in valid)
    return {"reported_input_tokens": sum_complete(incoming) if incoming else None,
            "reported_output_tokens": subtotal(u.parts.get("output_tokens") for u in valid),
            "reported_settled_tokens": settled, "total_tokens": settled if complete else None}


def totals(rows, *, incomplete=False, preferences=None):
    token_rows = [r for r in rows if not r.get("monetary_gap_only")]
    unknown = sum(r.get("total_tokens") is None for r in token_rows)
    exact = bool(token_rows) and not (unknown or incomplete)
    result = {"reported_settled_tokens": subtotal(r.get("reported_settled_tokens") for r in rows),
              "total_tokens": sum(r["total_tokens"] for r in token_rows) if exact else None,
              "accounting_status": "complete" if exact else "unknown_or_unsettled", "unknown_rows": unknown}
    prices = [r["pricing"] for r in rows if "pricing" in r]
    if prices or incomplete or rows and unknown:
        result["pricing"] = aggregate(prices, incomplete=not exact or len(prices) != len(rows), preferences=preferences)
    return result


def price_unit(pricing, provider, unit):
    issues = unit.reasons if unit.state == "conflict" else ()
    if unit.state == "conflict" and not issues:
        raise ValueError("conflicting usage is missing its reason")
    kind = {"codex": "codex-rollout", "kimi": "kimi-wire", "dsh": "dsh-v4"}.get(provider, provider)
    return normalize(provider, unit.model, utc_microseconds(instant(unit.at)) if unit.at else None,
                     unit.time_basis, unit.parts, unit.dimensions, source_kind=kind,
                     state=unit.state, issues=issues).quote(pricing)


def _report(mode, scope, sources, pricing):
    return {"schema": SCHEMA, "mode": mode, "scope": scope, "sources": sources, "pricing_versions": pricing.versions,
            "pricing": pricing.preferences.public(), "normalization_version": 1}


def claude_report(batches, sources, problems, pricing, scope):
    rows, unpriced = defaultdict(list), list(problems)
    for (session, message), (u, refs) in claude_replies(batches).items():
        agent = u.dimensions.get("agent_id")
        cost = price_unit(pricing, "claude-code", u)
        if cost["cost_usd"] is None:
            unpriced.append({**refs[0], "message_id": message, "reason": "; ".join(cost["unknown_limits"])})
        row = {"caller_session_id": session, "message_id": message, "agent_id": agent,
               "sidechain": u.dimensions.get("sidechain", False), "timestamp": u.at, "model": u.model,
               "token_components": dict.fromkeys(u.parts) if u.state == "conflict" else dict(u.parts),
               "source_refs": refs, "issues": list(u.reasons), "pricing": cost,
               **token_totals([u], complete=u.state == "settled")}
        rows[session, agent].append(row)
    sessions = [{"caller_session_id": session, "agent_id": agent, "provider": "claude-code", "replies": group,
                 "model_replies_observed": len(group), **totals(group)} for (session, agent), group in rows.items()]
    entries = [row for group in rows.values() for row in group]
    summary = totals(entries, incomplete=bool(problems), preferences=pricing.preferences)
    return {**_report("claude", scope, sources, pricing), "account_reconciliation": "not_reconciled",
            "totals": {**summary, "model_replies_observed": len(entries)}, "sessions": sessions,
            "unpriced_records": unpriced}


def ledger_report(state, pricing, scope, *, policy=None):
    from .modeb import ledger_entries

    with state.read() as db:
        entries = ledger_entries(db, scope, pricing, policy=policy)
    return _format_ledger_report(pricing, scope, *entries)


def ledger_report_at(path, pricing, scope, *, policy=None):
    """Read usage from one committed, validated state snapshot."""
    from .modeb import ledger_entries

    root = _validated_root(path)

    def read_entries(db):
        classify_snapshot(db)
        return ledger_entries(db, scope, pricing, policy=policy)

    try:
        entries = read_snapshot(root, read_entries, private=True, require_wal=True)
    except FileNotFoundError:
        classification = classify_root(root)
        if classification.kind != "empty":
            raise StateError(classification.reason or "State database is unavailable")
        entries = [], [], {}, defaultdict(list)
    return _format_ledger_report(pricing, scope, *entries)


def _format_ledger_report(pricing, scope, records, pending, sources, by_project):
    groups = {key: defaultdict(list) for key in ("date", "project", "provider", "task", "api_channel")}
    groups["project"] = by_project
    rows = records + pending
    for entry in rows:
        for key, field in (("date", "native_at"), ("provider", "provider"), ("task", "task_id"), ("api_channel", "api_channel")):
            if entry.get(field) is not None:
                groups[key][entry[field][:10] if key == "date" else entry[field]].append(entry)
        if source_kind := entry.get("source_kind"):
            groups.setdefault("source_kind", defaultdict(list))[source_kind].append(entry)
    dates = sorted(groups["date"])
    for entry in pending:
        if entry["project"] is not None:
            groups["project"][entry["project"]].append(entry)
        if binding := entry.get("scope"):
            first, last = (binding.get(key) for key in ("since", "until"))
            start, end = bisect_left(dates, (first or "")[:10]), bisect_right(dates, (last or "~")[:10])
            for day in dates[start:end]:
                groups["date"][day].append(entry)
    return {**_report("ledger", scope, list(sources.values()), pricing),
            "totals": totals(rows, preferences=pricing.preferences), "records": records, "pending": pending,
            "groups": {key: {group: totals(values, preferences=pricing.preferences) for group, values in found.items()}
                       for key, found in groups.items()}}
