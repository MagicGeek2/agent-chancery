"""Sealed native segments, cold restore, and permission evidence through the CLI."""

from contextlib import closing
from dataclasses import fields
import json
from pathlib import Path

from chancery.state import State
from chancery.state.generation import _connect, checkpoint
from chancery.state.journal import Member
from contract.mcp_cases import accepted, chunk, native_result, native_session, pages, prompt, settled
from fixtures.hosts.interaction_wire import permission, prefix, selected, terminal_steps, waiting
from peers.control import startup_steps
from tests.unit.codex_service_cases import child_probe
from tests.unit.test_codex_extension import add_codex_task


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


def _lock(root, task):
    return root / "locks" / f"task-{task}.lock"


def test_macos_device_drift_allows_maintenance_and_original_session_followup(lab):
    session, task, turn = _seed(lab)
    codex_task = "saved-codex-task"
    with closing(State(lab.root)) as state:
        codex_identity = add_codex_task(state, codex_task)
        with state.write() as db:
            (head,) = db.execute("SELECT head_json FROM task WHERE task_id=?", (task,)).fetchone()
            old_device = json.loads(head)["lock_identity"]["device"] + 1
            db.execute("UPDATE task SET head_json=json_set(head_json,'$.lock_identity.device',?)", (old_device,))
            db.execute("UPDATE codex_task SET owner_id=NULL,head_json=json_set(head_json,'$.lock_identity.device',?)",
                       (old_device,))
            db.execute("UPDATE codex_extension SET lock_device=?", (old_device,))

    faults = Path(__file__).resolve().parents[1] / "fixtures/maintenance_faults/sitecustomize.py"
    env = child_probe(lab, f"""
        import os
        from runpy import run_path
        from types import SimpleNamespace
        from chancery import state
        from chancery.state import codex_extension

        state.sys = codex_extension.sys = SimpleNamespace(platform="darwin")
        if os.environ.get("CHANCERY_TEST_MAINTENANCE_FAULT"):
            run_path({str(faults)!r})
    """, name="macos-lock-drift")
    backup = _command(lab, "state", "backup", "--state-dir", lab.root, env=env)
    assert backup["status"] == "backed_up"
    assert _command(lab, "state", "compact", "--state-dir", lab.root, env=env)["status"] == "compacted"
    witness = lab.directory / "maintenance-switch-interrupted"
    interrupted = lab.cli("state", "restore", "--state-dir", lab.root, "--backup", backup["backup"], env=env | {
        "CHANCERY_TEST_MAINTENANCE_FAULT": "new-moved",
        "CHANCERY_TEST_MAINTENANCE_ROOT": str(lab.root),
        "CHANCERY_TEST_MAINTENANCE_WITNESS": str(witness),
    })
    assert interrupted.returncode == 93 and witness.is_file(), interrupted.stderr
    recovered = _command(lab, "state", "recover", "--state-dir", lab.root, env=env)
    assert recovered["status"] == "original_state_restored"
    restored = _command(lab, "state", "restore", "--state-dir", lab.root, "--backup", backup["backup"], env=env)
    assert restored["status"] == "restored"

    # Opening the compacted/restored store catches up the extension epoch
    # without reissuing Codex task locks or handing off the owner.
    reopened = lab.cli("serve", "--state-dir", lab.root, input="", env=env)
    assert reopened.returncode == 0, reopened.stderr
    checkpoint(lab.root / "store")
    with _connect(lab.root / "store", immutable=True) as db:
        version, = db.execute("PRAGMA user_version").fetchone()
        assert version == 4
        acp = db.execute("SELECT head_json FROM task WHERE task_id=?", (task,)).fetchone()
        assert json.loads(acp["head_json"])["lock_identity"] == json.loads(head)["lock_identity"] | {"device": old_device}
        codex = db.execute("SELECT owner_epoch,head_json FROM codex_task WHERE task_id=?", (codex_task,)).fetchone()
        assert codex["owner_epoch"] == 3
        assert json.loads(codex["head_json"])["lock_identity"] == codex_identity | {"device": old_device}
        assert db.execute("SELECT c.install_epoch=s.install_epoch FROM codex_extension c,state_meta s").fetchone()[0]
    assert _lock(lab.root, codex_task).stat().st_ino == codex_identity["inode"]

    mcp = _followup(lab, session, task, lab.root, env=env)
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
    assert _lock(cold, task).read_bytes() != _lock(lab.root, task).read_bytes()
    assert source.read_bytes() == before

    mcp = _followup(lab, session, task, cold)
    assert pages(mcp, "result", task_id=task, turn_id=turn)[1] == "sealed answer"
    assert mcp.close() == 0
    _command(lab, "state", "backup", "--state-dir", cold)


def test_compact_keeps_sealed_references_and_next_turn_uses_new_segment(lab):
    session, task, turn = _seed(lab)
    native_dir = lab.root / "store" / "native" / task
    original = native_dir / "00000000.jsonl.gz"
    evidence = original.read_bytes()
    original_lock = _lock(lab.root, task).stat().st_ino
    compact = _command(lab, "state", "compact", "--state-dir", lab.root)
    assert compact["verified"]["sealed_native_tasks"] == 1
    assert _lock(lab.root, task).stat().st_ino == original_lock

    mcp = _followup(lab, session, task, lab.root)
    assert pages(mcp, "result", task_id=task, turn_id=turn)[1] == "sealed answer"
    assert mcp.close() == 0
    assert original.read_bytes() == evidence
    assert (native_dir / "00000001.jsonl.gz").is_file()

    local = State(lab.root)
    try:
        with local.read() as db:
            refs = db.execute("""
                SELECT e.*, m.first_seq, m.file_rel, m.byte_offset, m.byte_length, m.sha256, m.record_count
                FROM native_event e JOIN native_member m
                  ON (e.task_id,e.member_first_seq)=(m.task_id,m.first_seq)
                JOIN turn t ON (e.task_id,e.turn_id)=(t.task_id,t.turn_id)
                  AND e.seq=json_extract(t.native_binding_json,'$.outbound_seq')
                WHERE e.task_id=? AND e.direction='out'
                ORDER BY e.seq
            """, (task,)).fetchall()
        assert [Path(ref["file_rel"]).name for ref in refs] == [
            "00000000.jsonl.gz", "00000001.jsonl.gz",
        ]
        for row, instruction in zip(refs, ("offline prompt", "continue from backup"), strict=True):
            member = Member(**{field.name: row[field.name] for field in fields(Member)})
            ordinal = member.ref(row)["member_ordinal"]
            assert row["member_ordinal"] == ordinal
            with (local.store / member.file_rel).open("rb") as evidence_file:
                original_record = member.read_records(evidence_file.fileno())[ordinal]
            for key in ("seq", "connection_id", "operation_id", "turn_id", "direction"):
                assert original_record[key] == row[key]
            frame = json.loads(original_record["raw"])
            assert frame["method"] == "session/prompt"
            assert frame["params"]["prompt"] == [{"type": "text", "text": instruction}]
    finally:
        local.close()
    _command(lab, "state", "backup", "--state-dir", lab.root)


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
    scope = pending["permission_review"]["respond_args"]
    response = mcp.call("respond", **scope, option_id="approve_once")
    assert response["delivery"]["phase"] in {"sent", "confirmed"}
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


def test_backup_refuses_unrecovered_native_tail_without_changing_it(lab):
    _, task, _ = _seed(lab)
    native = lab.root / "store" / "native" / task / "00000000.jsonl.gz"
    torn = native.read_bytes() + b"\x1f\x8b"
    native.write_bytes(torn)
    backup = lab.directory / "backups"
    refused = lab.cli("state", "backup", "--state-dir", lab.root, "--backup-dir", backup)
    assert refused.returncode != 0 and "Unrecovered native journal tail" in refused.stderr
    assert native.read_bytes() == torn
    assert not backup.exists()
