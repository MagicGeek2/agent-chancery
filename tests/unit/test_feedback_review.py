"""Offline review of both native projections, without touching their bodies."""

from contextlib import closing
from datetime import UTC, date, datetime, timedelta
import json
import sqlite3

import pytest

from chancery.cli import main
from chancery.feedback.issues import REF_FIELDS
from chancery.feedback.review import review


BASE = datetime(2026, 1, 2, tzinfo=UTC)


def at(seconds):
    return (BASE + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def table(db, name, fields, rows):
    db.execute(f"CREATE TABLE {name} ({fields})")
    if rows:
        db.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for _ in rows[0])})", rows)


@pytest.fixture
def state(tmp_path):
    root = tmp_path / "state"
    store = root / "store"
    store.mkdir(parents=True)
    database = store / "state.sqlite3"
    alpha, beta = tmp_path / "private-workspace", tmp_path / "private-workspace-other"
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        table(db, "v025_settings", "state_root_id TEXT", [("root-local",)])
        task_fields = "provider TEXT, task_id TEXT, workspace TEXT, created_at TEXT, seq INTEGER, current_operation_id TEXT"
        table(db, "task", task_fields, [("kimi", "t1", str(alpha), at(0), 1, "op2"),
                                        ("agy", "t3", str(beta), at(2), 2, "op4")])
        table(db, "codex_task", task_fields, [("codex", "t2", str(alpha / "nested"), at(1), 1, "op3")])
        operation_fields = "provider TEXT, task_id TEXT, operation_id TEXT, kind TEXT, accepted_at TEXT, outcome_json TEXT"
        table(db, "operation", operation_fields, [
            ("kimi", "t1", "op1", "dispatch", at(0), "{}"),
            ("kimi", "t1", "op2", "followup", at(180), '{"state":"observation_ended"}'),
            ("agy", "t3", "op4", "dispatch", at(2), "{}"),
        ])
        table(db, "codex_operation", operation_fields, [("codex", "t2", "op3", "dispatch", at(1), "{}")])
        turn_fields = ("task_id TEXT, operation_id TEXT, turn_id TEXT, connection_id TEXT, terminal_kind TEXT, "
                       "terminal_at TEXT, outcome_json TEXT")
        table(db, "turn", turn_fields, [("t1", "op1", "turn1", "native-a", "native_stop", at(89),
                                        '{"stop_reason":"cancelled"}'),
                                       ("t1", "op2", "turn2", "native-a", None, None, "{}")])
        table(db, "codex_task_turn", turn_fields, [("t2", "op3", "turn3", "native-b", None, None, "{}")])
        table(db, "v026_capacity", "provider TEXT, task_id TEXT, operation_id TEXT, state TEXT, released_at TEXT, "
                                 "release_basis TEXT, release_evidence_json TEXT", [
            ("kimi", "t1", "op1", "released", at(89), "native_terminal", '{"turn_id":"turn1"}'),
            ("kimi", "t1", "op2", "held", None, None, None),
            ("codex", "t2", "op3", "held_unknown", None, None, None),
            ("agy", "t3", "op4", "released", at(10), "native_terminal", '{"reason":"original_native_process_exited"}'),
        ])
        table(db, "v026_task_close", "provider TEXT, task_id TEXT, operation_id TEXT, native_state TEXT", [
            ("codex", "t2", "op3", "unconfirmed"),
        ])
        table(db, "v026_operation", "provider TEXT, task_id TEXT, operation_id TEXT, caller_family TEXT, route_id TEXT", [
            ("kimi", "t1", "op1", "codex", "user-route"), ("kimi", "t1", "op2", "codex", "user-route"),
            ("codex", "t2", "op3", "claude", "cli-route"), ("agy", "t3", "op4", "dsh", "other-route"),
        ])
        table(db, "v026_turn_configuration", "provider TEXT, task_id TEXT, operation_id TEXT, effective_json TEXT", [
            ("kimi", "t1", "op1", '{"fields":{"model":{"value":"model-a","level":"native_turn_config"}}}'),
            ("kimi", "t1", "op2", '{"fields":{"model":{"value":"requested-only","level":"unknown"}}}'),
        ])

        def audit(n, seconds, tool, *, task="t1", op="op1", provider="kimi", connection="client-a", error=None,
                  audit_error=False, total=10, size=200, extra=None):
            output = {"received_at": at(seconds), "caller_family": "codex", "is_error": error is not None,
                      "frame_bytes": size, **(extra or {})}
            if error:
                output["error"] = {"code": error, "message": "raw private text"}
            if audit_error:
                output["audit_errors"] = [{"code": "audit_unavailable", "message": "private audit text"}]
            timing = {"total_ms": total}
            if tool == "wait":
                timing["poll_ms"] = total - 50
            if total > 1000:
                timing["slow_stacks"] = {"handler": [{"filename": str(alpha / "internal.py")}]}
            return (f"i{n}", n, connection, tool, provider, task, op, json.dumps(timing), json.dumps(output))

        table(db, "call_audit", "invocation_id TEXT, published_seq INTEGER, connection_id TEXT, tool TEXT, provider TEXT, "
                                "task_id TEXT, operation_id TEXT, timing_json TEXT, output_json TEXT", [
            audit(1, 10, "dispatch", error="invalid_params", audit_error=True),
            audit(2, 50, "dispatch", error="invalid_params"),
            audit(3, 131, "dispatch", error="invalid_params"),
            audit(4, 132, "dispatch", audit_error=True, total=25),
            audit(5, 133, "dispatch", error="invalid_params"),
            audit(6, 140, "wait", total=8500, size=20000),
            audit(7, 142, "info", error="native_catalog_timeout",
                  extra={"section": "agents", "refresh": True, "catalog_probed": True}),
            audit(8, 144, "info", task=None, op=None, error="native_catalog_timeout", extra={"section": "agents"}),
            audit(9, 146, "cancel"),
            audit(10, 148, "cancel", task="t2", op="op3", provider="codex", connection="client-b"),
            audit(11, 400, "dispatch", task="t3", op="op4", provider="agy", error="invalid_params"),
            audit(12, 420, "info", task=None, op=None, extra={"section": "agents", "refresh": False,
                                                             "catalog_probed": False, "catalog_status": "timeout"}),
            audit(13, 430, "info", task=None, op=None, extra={"section": "policy", "catalog_status": "timeout"}),
            audit(14, 440, "list_delegates", task=None, op=None, extra={"catalog_status": "timeout"}),
            audit(15, 450, "info", task=None, op=None, extra={"section": "agents", "catalog_probed": True,
                                                             "catalog_status": "observed"}),
            audit(16, 460, "info", task=None, op=None, extra={"section": "agents", "catalog_probed": False,
                                                             "catalog_reason": "native_catalog_timeout"}),
        ])

        action_fields = ("task_id TEXT, operation_id TEXT, turn_id TEXT, request_id TEXT, kind TEXT, "
                         "phase TEXT, receipt_json TEXT")
        table(db, "action", action_fields, [
            ("t1", "op1", "turn1", None, "cancel", "confirmed", "{}"),
            ("t1", "op1", "turn1", "req-a", "reply", "sent", '{"write_status":"written","write_ref":{"seq":2}}'),
        ])
        table(db, "codex_action", action_fields, [
            ("t2", "op3", "turn3", None, "cancel", "unknown", "{}"),
            ("t2", "op3", "turn3", "req-b", "reply", "confirmed",
             '{"write_status":"written","write_receipt_ref":{"event_id":2}}'),
        ])
        interaction_fields = ("task_id TEXT, operation_id TEXT, turn_id TEXT, request_id TEXT, state TEXT, review_json TEXT, "
                              "created_at TEXT, answered_at TEXT")
        table(db, "interaction", interaction_fields, [
            ("t1", "op1", "turn1", "req-a", "reply_written", '{"kind":"permission","native_record_ref":{"seq":1}}',
             None, None),
            ("t1", "op2", "turn2", "req-p", "pending", '{"kind":"permission","native_record_ref":{"seq":3}}',
             None, None),
            ("t1", "op2", "turn2", "req-q-a", "answered", '{"kind":"question","blocking":true}', at(200), at(280)),
        ])
        table(db, "codex_interaction", interaction_fields, [
            ("t2", "op3", "turn3", "req-b", "ended", '{"kind":"permission","blocking":true,"native_record_ref":{"event_id":1}}',
             None, None),
            ("t2", "op3", "turn3", "req-missing", "pending", "{}", None, None),
            ("t2", "op3", "turn3", "req-q-p", "pending", '{"kind":"question","blocking":false}', at(90), None),
            ("t2", "op3", "turn3", "req-nonblocking", "pending", '{"kind":"permission","blocking":false}', at(91), None),
        ])
        table(db, "native_event", "seq INTEGER, task_id TEXT, operation_id TEXT, turn_id TEXT, time_utc TEXT", [
            (1, "t1", "op1", "turn1", at(20)), (2, "t1", "op1", "turn1", at(22)),
            (3, "t1", "op2", "turn2", at(190)),
        ])
        table(db, "codex_evidence", "event_id INTEGER, task_id TEXT, operation_id TEXT, turn_id TEXT, recorded_at TEXT, payload BLOB", [])
        db.executemany("INSERT INTO codex_evidence VALUES(?, 't2', 'op3', 'turn3', ?, zeroblob(200000))",
                       [(1, at(30)), (2, at(36))])

        table(db, "v026_subscription", "provider TEXT, task_id TEXT, operation_id TEXT, ticket TEXT, state TEXT, "
                                       "host TEXT, connection_id TEXT, origin_invocation_id TEXT, watch_loss_count INTEGER", [
            ("kimi", "t1", "op1", "s1", "pending_binding", "codex", "client-a", "i4", 3),
            ("codex", "t2", "op3", "s2", "active", "claude", "client-b", "i10", None),
            ("agy", "t3", "op4", "s3", "pending_binding", "dsh", "client-a", "i11", 6),
        ])
        table(db, "v026_event", "provider TEXT, task_id TEXT, operation_id TEXT, event_id INTEGER, kind TEXT, recorded_at TEXT", [
            ("kimi", "t1", "op1", 1, "completed", at(136)), ("codex", "t2", "op3", 2, "needs_interaction", at(10)),
        ])
        table(db, "v026_delivery", "provider TEXT, task_id TEXT, operation_id TEXT, ticket TEXT, event_id INTEGER, state TEXT", [
            ("kimi", "t1", "op1", "s1", 1, "not_sent"), ("codex", "t2", "op3", "s2", 2, "delivery_unknown"),
        ])
    return root, database, alpha, beta


def test_review_aggregates_five_dimensions_and_keeps_state_read_only(state, capsys):
    root, database, alpha, _ = state
    before = {path.name: (path.stat().st_mtime_ns, path.read_bytes()) for path in database.parent.iterdir()}
    assert main(["review", "--state-dir", str(root), "--workspace", str(alpha),
                 "--since", "2026-01-02", "--until", "2026-01-02", "--json"]) == 0
    raw = capsys.readouterr().out
    report = json.loads(raw)
    assert report["state_root_id"] == "root-local" and report["scope"]["calls"] == 9
    assert "private-workspace" not in raw and "private text" not in raw and "internal.py" not in raw
    assert "other-route" not in raw and "requested-only" not in raw and "i11" not in raw

    refused = report["refusals"]
    group = next(row for row in refused["groups"] if row["error_code"] == "invalid_params")
    assert (group["count"], group["raw_calls"], group["denominator"]) == (3, 4, 5)
    assert group["affected_tasks"] == group["affected_connections"] == 1
    assert refused["audit_errors"]["count"] == 2
    waiting = next(row for row in report["performance"]["groups"] if row["tool"] == "wait")
    assert waiting["long_poll"]["p95"] == 8450 and waiting["total_ms"]["p95"] == 8500
    assert waiting["frame_bytes"]["p95"] == 20000
    assert waiting["slow_stacks"]["count"] == report["performance"]["directory_timeouts"]["count"] == 1

    life = report["lifecycle"]
    assert life["cancel_intents"]["count"] == 2
    assert {(row["capacity"], row["terminal"], row["count"]) for row in life["cancel_or_interrupt"]} == {
        ("released", "cancelled", 1), ("held_unknown", "unknown", 1), ("held", "observation_ended", 1),
    }
    assert next(row for row in life["task_close"] if row["state"] == "unconfirmed")["count"] == 1
    route = next(row for row in report["routes"]["groups"] if row["route_id"] == "user-route")
    assert (route["task_count"], route["followups"], route["configuration_missing_rate"]) == (1, 1, 0.5)
    assert {row["model"] for row in route["models"]} == {"model-a", "unknown"}

    approval = report["approvals_and_notifications"]
    assert approval["approvals"]["answered"]["response_ms"]["p95"] == 6000
    assert approval["approvals"]["answered"]["count"] == 2
    assert approval["approvals"]["pending"]["count"] == 1 and approval["approvals"]["pending"]["missing_evidence"] == 0
    assert approval["approvals"]["count"] == approval["approvals"]["denominator"] == 4
    assert approval["approvals"]["missing_evidence"] == 1
    assert approval["subscriptions"]["pending_binding"]["count"] == 1
    assert approval["subscriptions"]["watch_loss_count"]["count"] == 3
    assert approval["subscriptions"]["watch_loss_count"]["missing_evidence"] == 1
    assert approval["deliveries"]["not_sent"]["count"] == approval["deliveries"]["delivery_unknown"]["count"] == 1
    assert report["blind_spots"]

    def check_refs(value):
        if isinstance(value, dict):
            if "evidence_refs" in value:
                assert len(value["evidence_refs"]) <= 3 and all(ref.keys() <= set(REF_FIELDS) for ref in value["evidence_refs"])
            for item in value.values():
                check_refs(item)
        elif isinstance(value, list):
            for item in value:
                check_refs(item)

    check_refs(report)
    assert before == {path.name: (path.stat().st_mtime_ns, path.read_bytes()) for path in database.parent.iterdir()}
    assert main(["review", "--state-dir", str(root), "--workspace", str(alpha), "--last-tasks", "1"]) == 0
    assert "复盘盲区" in capsys.readouterr().out


def test_review_limits_and_legacy_unknowns(state, tmp_path):
    root, _, alpha, _ = state
    selected = review(root, workspace=alpha, last_tasks=1, last_calls=1)
    assert selected["scope"]["calls"] == selected["scope"]["tasks_with_operations"] == 1
    assert selected["routes"]["groups"][0]["provider"] == "codex"
    assert selected["performance"]["groups"][0]["tool"] == "cancel"
    all_tasks = review(root)
    directory = all_tasks["performance"]["directory_timeouts"]
    assert (directory["count"], directory["denominator"], directory["missing_evidence"]) == (1, 2, 1)
    assert [ref["invocation_id"] for ref in directory["evidence_refs"]] == ["i7"]
    released = all_tasks["lifecycle"]["released_by"]
    assert released["native_terminal"]["count"] == released["verified_process_exit"]["count"] == 1
    assert released["verified_process_exit"]["evidence_refs"][0]["operation_id"] == "op4"
    assert released["native_terminal"]["denominator"] == released["verified_process_exit"]["denominator"] == 2
    assert review(root, until=date(2026, 1, 1))["scope"]["calls"] == 0

    legacy = tmp_path / "legacy" / "store"
    legacy.mkdir(parents=True)
    with closing(sqlite3.connect(legacy / "state.sqlite3")) as db, db:
        table(db, "call_audit", "invocation_id TEXT, tool TEXT, timing_json TEXT, output_json TEXT", [
            ("old-call", "info", '{"total_ms":30}', "{}"),
        ])
    result = review(legacy.parent)
    assert "v026_capacity" in result["scope"]["missing_tables"]
    assert result["performance"]["directory_timeouts"]["missing_evidence"] == 1
    assert result["performance"]["groups"][0]["frame_bytes"]["missing_evidence"] == 1


def test_review_prints_dash_for_empty_percentiles(state, capsys):
    root, _, _, _ = state
    assert main(["review", "--state-dir", str(root), "--until", "2026-01-01"]) == 0
    out = capsys.readouterr().out
    assert out.count("P95 —") == 2 and "P95 None" not in out


def test_live_wal_is_read_consistently_and_incomplete_wal_is_reported(state, capsys):
    root, database, _, _ = state
    with closing(sqlite3.connect(database)) as writer:
        writer.execute("UPDATE v025_settings SET state_root_id='root-in-wal'")
        writer.commit()
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("UPDATE v025_settings SET state_root_id='uncommitted'")
        assert review(root)["state_root_id"] == "root-in-wal"
        writer.rollback()
    wal = database.with_name(database.name + "-wal")
    wal.write_bytes(b"truncated WAL header")
    wal.chmod(0o600)
    assert main(["review", "--state-dir", str(root), "--json"]) == 1
    result = capsys.readouterr()
    assert "consistent read-only state snapshot" in result.err and not result.out
    assert not database.with_name(database.name + "-shm").exists()
