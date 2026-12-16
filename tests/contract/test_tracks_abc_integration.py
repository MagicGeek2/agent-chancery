"""End-to-end integration tests across Tracks A, B, and C."""

import json
import os
import subprocess
import sys

from chancery.api.halt_gate import decorate_reliability_error, evaluate_health
from chancery.state.generation import open_state
from chancery.state.modeb_schema import dump_json
from chancery.tasks.delegation_contract import DelegationGrant


def _run_cli(args, *, env=None):
    merged_env = dict(os.environ)
    if env:
        merged_env.update(env)
    return subprocess.run(
        [sys.executable, "-m", "chancery.cli", *args],
        capture_output=True,
        text=True,
        env=merged_env,
        check=True,
    )


def test_control_plane_v1_v2_and_compact_integrate_all_three_tracks(tmp_path):
    root = tmp_path / "state"
    cfg = tmp_path / "config"
    state = open_state(root)
    try:
        # Seed a Mode B task with decoupled session origin and delegation grant (Track B).
        grant = DelegationGrant(
            delegation_id="del-root-1",
            parent_delegation_id=None,
            depth=1,
            max_depth=2,
            deliver_to="lead",
            workspace=str(tmp_path),
            permission_tier="workspace-write",
            re_delegate="deny",
            lead_decisions=("keep-diff-minimal",),
        )
        delegation_payload = {
            "origin": "chancery_created",
            "state": "user_intervened",
            "deliver_to": "lead",
            "nested_delegation": "deny",
            "delegation_depth": 1,
            "grant": grant.to_dict(),
        }
        with state.write(notify=False) as tx:
            fp = b"\x11" * 32
            tx._db.execute(
                "INSERT INTO task(id,task_id,provider,workspace,project_key,created_us,session_scope,startup,head) "
                "VALUES (1,'task-int-1','codex',?, ?, 1000, ?, ?, '{}')",
                (
                    str(tmp_path),
                    str(tmp_path),
                    dump_json(["codex", "default", "thr-int-1"]),
                    dump_json({"settings": {"delegation": delegation_payload}}),
                ),
            )
            tx._db.execute(
                "INSERT INTO operation(id,operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,"
                "accepted_us,prompt,is_current,active,selection,receipt,business,facts) "
                "VALUES (1,'op-int-1',1,'codex','dispatch','rk-int-1',?,1,1000,'p',1,1,?, '{}','pending',?)",
                (
                    fp,
                    dump_json({"settings": {"resolved": {"model": "gpt-6.3-astra", "reasoning_effort": "high"}}}),
                    dump_json({"delegation": delegation_payload}),
                ),
            )
            tx._db.execute(
                "INSERT INTO action(id,action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent) "
                "VALUES (1,'act-int-1',1,1,'prompt','prompt:1',?,'confirmed',1,1,'{}')",
                (fp,),
            )
            tx._db.execute("INSERT INTO capacity(op,started_us,state,granularity) VALUES (1,1000,'held','session')")
            tx._db.execute(
                "INSERT INTO turn(op,turn_id,connection_id,owner_epoch,native_scope,native_turn,prompt_seq,"
                "binding,config,attribution,progress,transcript) "
                "VALUES (1,'turn-int-1','c1',1,'thr-int-1','nt-int-1',1,'{}','{}','{}','{}','{}')"
            )
    finally:
        state.close()

    # Configure non-DSH USD budget (Track A) and add a pending observation (Track A).
    _run_cli([
        "policy", "budget", "kimi",
        "--state-dir", str(root),
        "--max-cost-usd-24h", "12.50",
        "--json", "--apply",
    ])
    _run_cli([
        "observations", "add",
        "--state-dir", str(root),
        "--config-dir", str(cfg),
        "--scenario", "engineering_review",
        "--model-spec", "gpt-6.3-astra [high]",
        "--summary", "Strong root-cause analysis on concurrent state bugs",
        "--json", "--apply",
    ])

    # Read full control-plane/1 snapshot (Tracks A + B + C unified).
    full_res = _run_cli(["control", "--state-dir", str(root), "--config-dir", str(cfg), "--json"])
    snap = json.loads(full_res.stdout)
    assert snap["contract_version"] == "control-plane/1"
    assert snap["health"] == {"status": "ok", "reason": None}
    assert snap["halt_snapshot"] is None
    assert snap["policy"]["budgets"]["kimi"]["max_cost_usd_24h"] == "12.50"
    assert "capabilities" in snap["policy"]
    assert snap["observations_pending"]["count"] == 1
    assert snap["sessions"] == [{"session_id": "thr-int-1", "provider": "codex", "origin": "chancery_created"}]
    assert len(snap["delegations"]) == 1
    node = snap["delegations"][0]
    assert node["delegation_id"] == "del-root-1"
    assert node["state"] == "user_intervened"
    assert node["origin"] == "chancery_created"
    assert node["model"] == "gpt-6.3-astra"
    assert node["effort"] == "high"

    # Compact control output is single-line and strictly smaller without losing contract keys.
    compact_res = _run_cli(["control", "--state-dir", str(root), "--config-dir", str(cfg), "--json", "--compact"])
    assert len(compact_res.stdout.strip().splitlines()) == 1
    compact_snap = json.loads(compact_res.stdout)
    assert compact_snap["contract_version"] == "control-plane/1"
    assert compact_snap["health"] == {"status": "ok", "reason": None}
    assert len(compact_snap["delegations"]) == 1
    assert len(compact_res.stdout) <= len(full_res.stdout)

    # Confirm ADR-0007 health/halt snapshot sees the in-flight task without mutating it.
    state = open_state(root)
    try:
        with state.read() as db:
            health, halt = evaluate_health(db, backpressure_exhausted=True)
            assert health == {"status": "unreliable", "reason": "audit_backpressure_exhausted"}
            assert [item["task_id"] for item in halt["confirmed_in_flight"]] == ["task-int-1"]
            decorated = decorate_reliability_error(
                {"code": "state_unwritable", "reason": "audit_rejection_reserve_exhausted"},
                db=db,
            )
            assert decorated["reliability"]["halt_required"] is True
            assert decorated["reliability"]["allow_bypass"] is False
            assert decorated["reliability"]["auto_cancel_in_flight"] is False
            assert [item["task_id"] for item in decorated["halt_snapshot"]["confirmed_in_flight"]] == ["task-int-1"]
    finally:
        state.close()
