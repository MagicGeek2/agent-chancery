"""Summarize recent local usage without opening native records."""

from collections import defaultdict

from chancery.common import utc_microseconds
from chancery.state.modeb_schema import load_json

from .modeb import _ledger_scopes, callee_threads, is_callee_import


def modeb_recent_usage(db, *, now):
    end = utc_microseconds(now)
    short_start = end - 5 * 3_600_000_000
    long_start = end - 24 * 3_600_000_000
    threads = callee_threads(db)
    selected = {}
    for info, _, members in _ledger_scopes(db):
        provider = info.get("provider")
        if provider and not is_callee_import(info, threads):
            selected.update(dict.fromkeys(members, provider))

    runs = defaultdict(lambda: [0, 0, 0])
    for row in db.execute("""
        SELECT l.stream,l.unit_key,l.op,l.native_us,l.parts,o.provider
        FROM usage_ledger l LEFT JOIN operation o ON o.id=l.op
        WHERE l.kind='unit' AND l.native_us IS NOT NULL AND l.native_us BETWEEN ? AND ?
          AND l.state IN ('observed','settled','partial')
    """, (long_start, end)):
        provider = row["provider"] or selected.get((row["stream"], row["unit_key"]))
        if provider is None:
            continue
        identity = ("task", row["op"]) if row["op"] else ("import", row["stream"])
        stamp = row["native_us"]
        parts = load_json(row["parts"])
        tokens = parts.get("total_tokens", parts.get("total"))
        tokens = tokens if type(tokens) is int and tokens >= 0 else 0
        run = runs[provider, identity]
        run[0] = max(run[0], stamp)
        run[1] += tokens if stamp >= short_start else 0
        run[2] += tokens

    result = defaultdict(lambda: dict.fromkeys(("runs_5h", "runs_24h", "tokens_5h", "tokens_24h"), 0))
    for (provider, _), (latest, short_tokens, long_tokens) in runs.items():
        summary = result[provider]
        summary["runs_5h"] += latest >= short_start
        summary["runs_24h"] += 1
        summary["tokens_5h"] += short_tokens
        summary["tokens_24h"] += long_tokens
    return dict(result)
