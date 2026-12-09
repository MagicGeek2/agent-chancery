"""Query-only views of Mode B policy, route inventory and capacity."""

from dataclasses import asdict
from datetime import UTC, datetime
from urllib.parse import quote

from chancery.agents import AUTH_UNKNOWN, _cutoff, _expired, observation
from chancery.agents.routes import program_file_identity
from chancery.common import fingerprint
from chancery.policy.store import policy_read as policy_read
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import CapacityLimits, ProviderLimit

def _stamp(microseconds):
    return datetime.fromtimestamp(microseconds / 1_000_000, UTC).isoformat()


def capacity_view(state, db, policy, providers, caller):
    concurrency = policy.concurrency
    limits = CapacityLimits(
        max_open=concurrency.max_open if concurrency else None,
        max_active=policy.max_active if policy.max_active != 0 else None,
        providers=tuple(ProviderLimit(name, rule.max_active, rule.first_session_burst)
                        for name, rule in concurrency.providers.items()) if concurrency else (),
    )
    capacity = state.admission_store.capacity(limits=limits, caller=caller, db=db)
    view = {"limit": policy.max_active, "active": capacity.active, "uncertain": capacity.uncertain,
            "available": capacity.available if policy.max_active != 0 else 0}
    if concurrency is not None:
        pools = {}
        for pool in capacity.providers:
            if pool.provider in providers:
                block = list(pool.blocked_by)
                if policy.max_active == 0 and "global_execution" not in block:
                    block.append("global_execution")
                fields = asdict(pool)
                fields.pop("provider")
                fields.update(eligible_now=not block, blocked_by=block)
                pools[pool.provider] = fields
        view.update(open=capacity.open, max_open=capacity.max_open, waiting=capacity.waiting, providers=pools)
    return view


def entry_key(route):
    return "entry/" + quote(route.entry_id, safe="-._~")


def program_key(route):
    return "program/" + fingerprint([route.entry_id, route.path, program_file_identity(route.path) if route.path else None])


def program_observation(db, route):
    return read_meta(db, "inventory", program_key(route))


def inventory(db, routes):
    cutoff = _cutoff()
    entries = []
    for route in routes.values():
        saved = read_meta(db, "inventory", entry_key(route))
        if saved is None:
            continue
        recorded = _stamp(saved["observed_us"]) if saved.get("observed_us") is not None else None
        info = saved.get("settings", {})
        program = program_observation(db, route)
        programs = []
        if program is not None:
            auth = program.get("settings", {}).get("auth") or {}
            observed = _stamp(program["observed_us"])
            stale = _expired(observed, cutoff)
            auth = AUTH_UNKNOWN | auth
            auth["expired"] = _expired(auth["observed_at"], cutoff)
            programs.append({"path": route.path, "version": program.get("settings", {}).get("version"),
                             "probe": program["status"], "observed_at": observed, "source": program["source"],
                             "auth": auth, "expired": stale, "stale": stale,
                             "last_success_at": observation("unknown", "task_records", None)})
        entries.append({"entry_id": route.entry_id, "family": route.family, "home": route.home,
                        "role": "caller_only" if route.family == "claude" else "callee",
                        "profile": route.profile, "source": saved["source"], "observed_at": recorded,
                        "model_preferences": info.get("model_preferences"), "note": info.get("note"),
                        "alias": info.get("alias"), "cc_switch": None,
                        "programs": programs})
    return {"entries": entries, "settings": {"cc_switch_consent": "unset", "consent_at": None}} if entries else None


def recent_usage(db, *, now):
    # Mode B keeps authoritative, already-attributed deltas in the usage ledger.
    bounds = int(now.timestamp() * 1_000_000)
    rows = db.execute("""
        WITH runs AS (
            SELECT o.provider,u.op,max(u.native_us) AS last_us,
                   sum(CASE WHEN u.native_us>=?1 THEN coalesce(json_extract(u.parts,'$.total_tokens'),
                                                               json_extract(u.parts,'$.total'),0) ELSE 0 END) AS short,
                   sum(coalesce(json_extract(u.parts,'$.total_tokens'),json_extract(u.parts,'$.total'),0)) AS long
            FROM usage_ledger u JOIN operation o ON o.id=u.op
            WHERE u.kind='unit' AND u.state IN ('observed','settled','partial') AND u.native_us BETWEEN ?2 AND ?3
            GROUP BY o.provider,u.op
        )
        SELECT provider,sum(last_us>=?1),count(*),sum(short),sum(long) FROM runs GROUP BY provider
    """, (bounds - 5 * 3_600_000_000, bounds - 24 * 3_600_000_000, bounds))
    return {provider: {"runs_5h": short_runs, "runs_24h": long_runs, "tokens_5h": short, "tokens_24h": long}
            for provider, short_runs, long_runs, short, long in rows}
