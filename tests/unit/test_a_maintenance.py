"""Sealed native segments, cold restore, and permission evidence through the CLI."""

import json
from pathlib import Path

from chancery.state.generation import open_state as State
from contract.mcp_cases import accepted, chunk, native_result, native_session, pages, prompt, settled
from fixtures.hosts.interaction_wire import permission, prefix, selected, terminal_steps, waiting
from peers.control import startup_steps


def _command(lab, *args, env=None):
    result = lab.cli(*args, env=env)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def _seed(lab):
    session = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "first"), chunk("kimi", session, "sealed answer"),
        native_result("first", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch(), "kimi")
    turn = settled(mcp, receipt["task_id"])["turn_id"]
    assert mcp.close() == 0
    return session, receipt["task_id"], turn


def _followup(lab, session, task, root, *, env=None):
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session, resume=True) + [
        prompt(session, "new", "continue from backup"), chunk("kimi", session, "continued answer"),
        native_result("new", stopReason="end_turn"),
    ], connection=2)
    mcp = lab.serve(root=root, env=env)
    receipt = accepted(mcp.call("followup", task_id=task, request_key="new",
                               instruction="continue from backup"), "kimi")
    head = settled(mcp, task)
    assert head["operation_id"] == receipt["operation_id"]
    assert pages(mcp, "result", task_id=task)[1] == "continued answer"
    assert len(lab.peers.received("kimi", connection=2, method="session/load")) == 1
    return mcp


def test_macos_device_drift_allows_maintenance_and_original_session_followup(lab):
    session, task, turn = _seed(lab)
    with State(lab.root) as state, state.write() as tx:
        tx._db.execute("""UPDATE task SET head=json_set(head,'$.lease.device',
                       json_extract(head,'$.lease.device')+1) WHERE task_id=?""", (task,))
    backup = _command(lab, "state", "backup", "--state-dir", lab.root)
    _command(lab, "state", "compact", "--state-dir", lab.root)
    _command(lab, "state", "restore", "--state-dir", lab.root, "--backup", backup["backup"])
    mcp = _followup(lab, session, task, lab.root)
    assert pages(mcp, "result", task_id=task, turn_id=turn)[1] == "sealed answer"
    assert mcp.close() == 0


def test_cold_restore_rebinds_task_lock_and_can_resume_original_session(lab):
    session, task, turn = _seed(lab)
    original = _command(lab, "state", "backup", "--state-dir", lab.root)
    source = Path(original["backup"])
    before = source.read_bytes()
    cold = lab.directory / "cold-state"
    report = _command(lab, "state", "restore", "--state-dir", cold, "--backup", source)
    assert report["previous_state_backup"] is None
    with State(cold) as restored, State(lab.root) as live:
        assert restored.generation.install_epoch != live.generation.install_epoch
        with restored.leases.try_acquire("task", task) as lease:
            lease.verify()
    assert source.read_bytes() == before

    mcp = _followup(lab, session, task, cold)
    assert pages(mcp, "result", task_id=task, turn_id=turn)[1] == "sealed answer"
    assert mcp.close() == 0
    _command(lab, "state", "backup", "--state-dir", cold)


def test_compact_keeps_sealed_references_and_next_turn_uses_new_segment(lab):
    session, task, turn = _seed(lab)
    with State(lab.root) as state, state.read() as db:
        digest = db.execute("SELECT sha FROM answer_blob").fetchone()[0].hex()
    _command(lab, "state", "compact", "--state-dir", lab.root)
    mcp = _followup(lab, session, task, lab.root)
    original, text = pages(mcp, "result", task_id=task, turn_id=turn)
    assert original["snapshot_sha256"] == digest and text == "sealed answer"
    assert mcp.close() == 0
    with State(lab.root) as state, state.read() as db:
        assert db.execute("SELECT count(DISTINCT op) FROM answer_blob").fetchone()[0] == 2


def test_restore_keeps_permission_original_readable_after_compaction(lab):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, *permission(session, {"command": "printf '雪'", "cwd": str(lab.workspace)}),
        selected(0, "approve_once"), *terminal_steps(session, "retained permission"),
    ])
    mcp = lab.serve_legacy("--kimi-permission-mode", "default")
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    _, pending = waiting(mcp, task, "permission")
    request_id = pending["request_id"]
    scope = {key: pending[key] for key in ("request_id", "review_sha256", "source_snapshot_sha256")}
    scope["task_id"] = task
    response = mcp.call("respond", **scope, option_id="approve_once")
    assert response["delivery"]["state"] in {"sent", "confirmed"}
    head = settled(mcp, task)
    assert head["prompt_terminal"]
    original = mcp.call("result", task_id=task, request_id=request_id, offset=0)
    assert original["eof"] and "雪" in original["text"]
    assert mcp.close() == 0

    compact = _command(lab, "state", "compact", "--state-dir", lab.root)
    _command(lab, "state", "restore", "--state-dir", lab.root, "--backup", compact["previous_state_backup"])
    restored = lab.serve()
    current = restored.call("result", task_id=task, request_id=request_id, offset=0,
                            snapshot_sha256=original["snapshot_sha256"])
    assert current == original
    assert restored.close() == 0


def test_recover_uses_verified_rollback_if_both_local_generations_are_damaged(lab):
    _, task, turn = _seed(lab)
    witness = lab.directory / "new-moved.json"
    faults = Path(__file__).resolve().parents[1] / "fixtures" / "maintenance_faults"
    interrupted = lab.cli("state", "compact", "--state-dir", lab.root, env={
        "PYTHONPATH": str(faults),
        "CHANCERY_TEST_MAINTENANCE_FAULT": "new-moved",
        "CHANCERY_TEST_MAINTENANCE_ROOT": str(lab.root),
        "CHANCERY_TEST_MAINTENANCE_WITNESS": str(witness),
    })
    assert interrupted.returncode == 93 and witness.is_file(), interrupted.stderr
    retired, = lab.root.glob(".maintenance-*.old")
    write_current = b"unverified active store"
    write_retired = b"unverified retired store"
    (lab.root / "store" / "state.sqlite3").write_bytes(write_current)
    (retired / "state.sqlite3").write_bytes(write_retired)

    report = _command(lab, "state", "recover", "--state-dir", lab.root)
    assert report["status"] == "original_state_restored"
    assert {(lab.root / path / "state.sqlite3").read_bytes() for path in report["preserved"]} == {
        write_current, write_retired,
    }
    assert not (lab.root / "maintenance.json").exists()
    reader = lab.serve()
    assert pages(reader, "result", task_id=task, turn_id=turn)[1] == "sealed answer"
    assert reader.close() == 0
