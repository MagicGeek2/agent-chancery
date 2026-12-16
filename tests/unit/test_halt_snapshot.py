"""Unit tests for ADR-0007 failure classification and three-part halt snapshots."""

import sqlite3

from chancery.state.modeb_schema import DDL
from chancery.tasks.halt_snapshot import (
    OperationStateView,
    build_halt_snapshot,
    classify_failure,
    project_halt_snapshot_from_db,
)


def test_classify_failure_separates_backend_local_from_chancery_unreliable():
    for code in ("quota_exhausted", "qualified_pool_exhausted", "cross_vendor_review_unavailable", "capacity_reached"):
        result = classify_failure(code)
        assert result.scope == "backend_local"
        assert not result.halt_required

    for code in ("audit_backpressure_exhausted", "sqlite_busy_exhausted", "state_corrupt", "unknown_internal_error"):
        result = classify_failure(code)
        assert result.scope == "chancery_unreliable"
        assert result.halt_required
        assert not result.allow_bypass
        assert not result.auto_cancel_in_flight


def test_build_halt_snapshot_partitions_three_buckets_without_dropping_ambiguous_state():
    ops = [
        OperationStateView(
            task_id="t-inflight", operation_id="op-1", provider="codex",
            request_key="rk-1", prompt_phase="confirmed", capacity_state="held", native_turn="turn-1",
        ),
        OperationStateView(
            task_id="t-unknown", operation_id="op-2", provider="agy",
            request_key="rk-2", prompt_phase="attempting", capacity_state="held_unknown", native_turn=None,
        ),
        OperationStateView(
            task_id="t-notsent", operation_id="op-3", provider="kimi",
            request_key="rk-3", prompt_phase="not_sent", capacity_state="released", capacity_basis="not_sent",
        ),
        OperationStateView(
            task_id="t-ambiguous", operation_id="op-4", provider="dsh",
            request_key="rk-4", prompt_phase=None, capacity_state=None, native_turn=None,
        ),
        # Completed / inactive operations must not appear in the halt snapshot.
        OperationStateView(
            task_id="t-done", operation_id="op-5", provider="codex",
            request_key="rk-5", active=False, prompt_phase="confirmed", terminal_kind="completed",
        ),
    ]
    snap = build_halt_snapshot(
        ops,
        unsent_planned=[{"task_id": "planned-1", "provider": "codex", "request_key": "rk-plan"}],
    ).to_compact_dict()

    assert [x["task_id"] for x in snap["confirmed_not_sent"]] == ["planned-1", "t-notsent"]
    assert [x["task_id"] for x in snap["send_unknown_frozen"]] == ["t-unknown", "t-ambiguous"]
    assert [x["task_id"] for x in snap["confirmed_in_flight"]] == ["t-inflight"]


def test_project_halt_snapshot_from_real_modeb_schema():
    db = sqlite3.connect(":memory:")
    db.executescript(DDL)
    fp = b"\x01" * 32

    db.execute(
        "INSERT INTO task(id,task_id,provider,workspace,project_key,created_us,startup,head) VALUES (?,?,?,?,?,?,?,?)",
        (1, "task-codex", "codex", "/tmp/ws", "proj", 1000, "{}", "{}"),
    )
    db.execute(
        "INSERT INTO task(id,task_id,provider,workspace,project_key,created_us,startup,head) VALUES (?,?,?,?,?,?,?,?)",
        (2, "task-agy", "agy", "/tmp/ws", "proj", 1001, "{}", "{}"),
    )
    db.execute(
        "INSERT INTO task(id,task_id,provider,workspace,project_key,created_us,startup,head) VALUES (?,?,?,?,?,?,?,?)",
        (3, "task-kimi", "kimi", "/tmp/ws", "proj", 1002, "{}", "{}"),
    )

    # Op 1: confirmed in-flight Codex turn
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
    db.execute(
        "INSERT INTO capacity(op,started_us,state,granularity) VALUES (1,1000,'held','session')"
    )
    db.execute(
        "INSERT INTO turn(op,turn_id,connection_id,owner_epoch,native_scope,native_turn,prompt_seq,binding,config,attribution,progress,transcript) "
        "VALUES (1,'turn-1','c1',1,'scope-1','nt-1',1,'{}','{}','{}','{}','{}')"
    )

    # Op 2: send-unknown frozen AGY dispatch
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
    db.execute(
        "INSERT INTO capacity(op,started_us,state,granularity) VALUES (2,1001,'held_unknown','session')"
    )

    # Op 3: intent not yet attempted Kimi dispatch
    db.execute(
        "INSERT INTO operation(id,operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,accepted_us,prompt,is_current,active,selection,receipt,business,facts) "
        "VALUES (3,'op-3',3,'kimi','dispatch','rk-3',?,1,1002,'p',1,1,'{}','{}','pending','{}')",
        (fp,),
    )
    db.execute(
        "INSERT INTO action(id,action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent) "
        "VALUES (3,'act-3',3,3,'prompt','prompt:3',?,'intent',0,1,'{}')",
        (fp,),
    )

    snap = project_halt_snapshot_from_db(db).to_compact_dict()
    assert [x["task_id"] for x in snap["confirmed_in_flight"]] == ["task-codex"]
    assert [x["task_id"] for x in snap["send_unknown_frozen"]] == ["task-agy"]
    assert [x["task_id"] for x in snap["confirmed_not_sent"]] == ["task-kimi"]
