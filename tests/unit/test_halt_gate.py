"""Unit tests for ADR-0007 reliability gate, health projection, and error decoration."""

import sqlite3

from chancery.api.halt_gate import (
    decorate_reliability_error,
    evaluate_health,
    is_chancery_unreliable,
)
from chancery.state.modeb_schema import DDL


def _seeded_modeb_db():
    db = sqlite3.connect(":memory:")
    db.executescript(DDL)
    fp = b"\x02" * 32
    db.execute(
        "INSERT INTO task(id,task_id,provider,workspace,project_key,created_us,startup,head) VALUES (?,?,?,?,?,?,?,?)",
        (1, "task-running", "codex", "/tmp/ws", "proj", 1000, "{}", "{}"),
    )
    db.execute(
        "INSERT INTO task(id,task_id,provider,workspace,project_key,created_us,startup,head) VALUES (?,?,?,?,?,?,?,?)",
        (2, "task-unknown", "agy", "/tmp/ws", "proj", 1001, "{}", "{}"),
    )
    db.execute(
        "INSERT INTO operation(id,operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,accepted_us,prompt,is_current,active,selection,receipt,business,facts) "
        "VALUES (1,'op-1',1,'codex','dispatch','rk-1',?,1,1000,'p',1,1,'{}','{}','pending','{}')",
        (fp,),
    )
    db.execute(
        "INSERT INTO action(id,action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent) "
        "VALUES (1,'act-1',1,1,'prompt','prompt:1',?,'confirmed',1,1,'{}')",
        (fp,),
    )
    db.execute("INSERT INTO capacity(op,started_us,state,granularity) VALUES (1,1000,'held','session')")
    db.execute(
        "INSERT INTO turn(op,turn_id,connection_id,owner_epoch,native_scope,native_turn,prompt_seq,binding,config,attribution,progress,transcript) "
        "VALUES (1,'turn-1','c1',1,'scope-1','nt-1',1,'{}','{}','{}','{}','{}')"
    )
    db.execute(
        "INSERT INTO operation(id,operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,accepted_us,prompt,is_current,active,selection,receipt,business,facts) "
        "VALUES (2,'op-2',2,'agy','dispatch','rk-2',?,1,1001,'p',1,1,'{}','{}','unknown','{}')",
        (fp,),
    )
    db.execute(
        "INSERT INTO action(id,action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent) "
        "VALUES (2,'act-2',2,2,'prompt','prompt:2',?,'attempting',1,1,'{}')",
        (fp,),
    )
    db.execute("INSERT INTO capacity(op,started_us,state,granularity) VALUES (2,1001,'held_unknown','session')")
    return db


def test_is_chancery_unreliable_distinguishes_local_transient_and_halt():
    assert not is_chancery_unreliable("quota_exhausted")
    assert not is_chancery_unreliable("qualified_pool_exhausted")
    assert not is_chancery_unreliable("server_busy", "audit_backpressure")
    assert not is_chancery_unreliable("nested_delegation_denied")
    assert not is_chancery_unreliable("invalid_params")
    assert not is_chancery_unreliable("task_not_found")
    assert is_chancery_unreliable("audit_rejection_reserve_exhausted")
    assert is_chancery_unreliable("server_busy", "audit_backpressure_exhausted")
    assert is_chancery_unreliable("state_corrupt")


def test_evaluate_health_projects_three_part_snapshot_without_mutating_in_flight():
    db = _seeded_modeb_db()

    health_ok, snap_ok = evaluate_health(db)
    assert health_ok == {"status": "ok", "reason": None}
    assert snap_ok is None

    health_deg, snap_deg = evaluate_health(db, backpressure_active=True)
    assert health_deg == {"status": "degraded", "reason": "audit_backpressure"}
    assert snap_deg is None

    health_halt, snap_halt = evaluate_health(
        db,
        backpressure_exhausted=True,
        unsent_planned=[{"task_id": "plan-1", "provider": "kimi", "request_key": "rk-plan"}],
    )
    assert health_halt == {"status": "unreliable", "reason": "audit_backpressure_exhausted"}
    assert [x["task_id"] for x in snap_halt["confirmed_not_sent"]] == ["plan-1"]
    assert [x["task_id"] for x in snap_halt["send_unknown_frozen"]] == ["task-unknown"]
    assert [x["task_id"] for x in snap_halt["confirmed_in_flight"]] == ["task-running"]
    # Confirm read-only projection did NOT alter active operations.
    active_count = db.execute("SELECT COUNT(*) FROM operation WHERE active = 1").fetchone()[0]
    assert active_count == 2


def test_evaluate_health_handles_unreadable_db_safely():
    health, snap = evaluate_health(None, storage_error="state_unreadable")
    assert health == {"status": "unreliable", "reason": "state_unreadable"}
    assert snap == {
        "confirmed_not_sent": [],
        "send_unknown_frozen": [],
        "confirmed_in_flight": [],
        "snapshot_unavailable": True,
    }


def test_decorate_reliability_error_for_transient_backend_and_halt():
    db = _seeded_modeb_db()

    transient = decorate_reliability_error(
        {"code": "server_busy", "reason": "audit_backpressure", "message": "busy"},
        db=db,
    )
    assert transient["reliability"]["scope"] == "transient_backpressure"
    assert transient["reliability"]["backoff_recommended"] is True
    assert transient["reliability"]["halt_required"] is False
    assert "halt_snapshot" not in transient

    local = decorate_reliability_error({"code": "qualified_pool_exhausted", "message": "none"}, db=db)
    assert local["reliability"]["scope"] == "backend_local"
    assert local["reliability"]["halt_required"] is False
    assert "halt_snapshot" not in local

    unreliable = decorate_reliability_error(
        {"code": "state_unwritable", "reason": "audit_rejection_reserve_exhausted", "message": "stopped"},
        db=db,
    )
    assert unreliable["reliability"]["scope"] == "chancery_unreliable"
    assert unreliable["reliability"]["halt_required"] is True
    assert unreliable["reliability"]["allow_bypass"] is False
    assert unreliable["reliability"]["auto_cancel_in_flight"] is False
    assert [x["task_id"] for x in unreliable["halt_snapshot"]["confirmed_in_flight"]] == ["task-running"]
    assert [x["task_id"] for x in unreliable["halt_snapshot"]["send_unknown_frozen"]] == ["task-unknown"]
