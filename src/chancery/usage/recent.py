"""Summarize recent local usage without collecting or opening native records."""

from datetime import UTC, datetime, timedelta
import sqlite3

from .source import at_time


def recent_provider_usage(db, *, now=None):
    """Count distinct local operations and selected imports, summing known token totals."""
    now = datetime.now(UTC) if now is None else now
    bounds = {"now": at_time(now), "since_5h": at_time(now - timedelta(hours=5)),
              "since_24h": at_time(now - timedelta(hours=24))}
    # Match the report's Codex thread exclusion. A stream identifies one
    # imported session, and its rows and app-server snapshots both store deltas.
    try:
        rows = db.execute("""
            WITH recent(provider, operation_id, imported_session, native_at, parts) AS (
                SELECT r.provider, r.operation_id,
                       CASE WHEN r.operation_id IS NULL THEN r.source_id END, r.native_at,
                       CASE WHEN r.state <> 'conflict' THEN r.token_parts_json END
                FROM usage_record AS r INDEXED BY usage_by_time
                LEFT JOIN usage_stream s ON r.operation_id IS NULL AND s.source_id = r.source_id
                WHERE r.native_at BETWEEN :since_24h AND :now
                  AND (r.task_id IS NOT NULL OR EXISTS (
                      SELECT 1 FROM usage_scope_record
                      WHERE usage_id = r.usage_id AND role = 'selected'
                  ))
                  AND (s.source_kind IS NOT 'codex-rollout' OR NOT EXISTS (
                      SELECT 1 FROM codex_callee_thread c
                      WHERE lower(c.thread_id) = lower(CASE WHEN json_valid(s.native_scope)
                                                           THEN json_extract(s.native_scope, '$[0]') END)
                  ))
                UNION ALL
                SELECT 'codex', t.operation_id, NULL, e.recorded_at, u.parts_json
                FROM codex_usage_snapshot u
                JOIN codex_task_turn t ON t.turn_id = u.turn_id
                JOIN codex_evidence e ON e.event_id = u.event_id
                WHERE e.recorded_at BETWEEN :since_24h AND :now
            ), amounts AS (
                SELECT provider, operation_id, imported_session, native_at,
                       CASE WHEN json_valid(parts) THEN
                           CASE WHEN json_type(parts, '$.total_tokens') = 'integer'
                                THEN json_extract(parts, '$.total_tokens') END
                       END AS tokens
                FROM recent
            ), runs AS (
                SELECT provider, MAX(native_at) AS last_at,
                       SUM(CASE WHEN native_at >= :since_5h AND typeof(tokens) = 'integer' AND tokens >= 0
                                THEN tokens ELSE 0 END) AS tokens_5h,
                       SUM(CASE WHEN typeof(tokens) = 'integer' AND tokens >= 0
                                THEN tokens ELSE 0 END) AS tokens_24h
                FROM amounts GROUP BY provider, operation_id, imported_session
            )
            SELECT provider, SUM(last_at >= :since_5h), COUNT(*), SUM(tokens_5h), SUM(tokens_24h)
            FROM runs GROUP BY provider
        """, bounds).fetchall()
    except sqlite3.OperationalError:
        return {}
    return {
        provider: {"runs_5h": runs_5h, "runs_24h": runs_24h, "tokens_5h": tokens_5h, "tokens_24h": tokens_24h}
        for provider, runs_5h, runs_24h, tokens_5h, tokens_24h in rows
    }
