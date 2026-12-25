"""Summarize recent local usage without opening native records."""

from collections import defaultdict

from chancery.common import utc_microseconds
from chancery.state.modeb_schema import load_json

from .modeb import _ELIGIBLE, _selection
from .normalization import counters


def modeb_recent_usage(db, *, now, selection_cache=None):
    end = utc_microseconds(now)
    short_start = end - 5 * 3_600_000_000
    long_start = end - 24 * 3_600_000_000
    scopes, _ = _selection(db, {}, preloaded=selection_cache)
    selected = {key: refs[0].get("provider") for key, refs in scopes.items()}

    runs = defaultdict(lambda: [0, 0, 0])
    for row in db.execute(f"""
        SELECT l.stream,l.unit_key,l.op,l.native_us,o.provider,
               CASE WHEN json_type(l.parts,'$.total_tokens')='integer'
                     AND json_extract(l.parts,'$.total_tokens') >= 0
                     AND json_type(l.parts,'$.total') IS NULL
                    THEN json_extract(l.parts,'$.total_tokens') ELSE NULL END AS fast_total,
               CASE WHEN json_type(l.parts,'$.total_tokens')='integer'
                     AND json_extract(l.parts,'$.total_tokens') >= 0
                     AND json_type(l.parts,'$.total') IS NULL
                    THEN NULL ELSE l.parts END AS fallback_parts
        FROM usage_ledger l LEFT JOIN operation o ON o.id=l.op
        WHERE l.kind='unit' AND {_ELIGIBLE} AND l.native_us IS NOT NULL AND l.native_us BETWEEN ? AND ?
          AND l.state IN ('observed','settled','partial')
    """, (long_start, end)):
        provider = row["provider"] or selected.get((row["stream"], row["unit_key"]))
        if provider is None:
            continue
        identity = ("task", row["op"]) if row["op"] else ("import", row["stream"])
        stamp = row["native_us"]
        fast_total = row["fast_total"]
        if fast_total is not None:
            tokens = fast_total
        else:
            parts, _ = counters(load_json(row["fallback_parts"]))
            tokens = parts.get("total_tokens")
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
