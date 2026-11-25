"""Read the admission tuple at the first committed SQLite snapshot that contains it."""

import json
import sqlite3
from contextlib import closing
from uuid import NAMESPACE_URL, uuid5

import pytest

from mcp_cases import accepted, chunk, db_read, native_result, native_session, prompt, ref, refused, settled
from peers.control import startup_steps
from v024_cases import admission_snapshots, business_frames, connect, dispatch_args, plan_acp
from v024_codex_cases import codex_answer, successful_plan


def first_committed_admission(snapshots, receipt):
    provider, task, op, request_key = (receipt[key] for key in ("provider", "task_id", "operation_id", "request_key"))
    prefix = "codex_" if provider == "codex" else ""
    with closing(snapshots()) as history:
        for db in history:
            tasks = db.execute(f"SELECT provider FROM {prefix}task WHERE task_id=?", (task,)).fetchall()
            operations = db.execute(f"""
                SELECT operation_id, kind, request_key, fingerprint FROM {prefix}operation WHERE task_id=?
            """, (task,)).fetchall()
            actions = db.execute(f"""
                SELECT action_id, operation_id, kind, phase FROM {prefix}action WHERE task_id=?
            """, (task,)).fetchall()
            audits = [(operation, json.loads(output)) for operation, output in db.execute("""
                SELECT operation_id, output_json FROM call_audit WHERE task_id=? AND tool='dispatch'
            """, (task,))]
            admitted = [(operation, summary) for operation, summary in audits if summary.get("admitted") is True]
            if not any((tasks, operations, actions, admitted)):
                continue
            assert tasks == [(provider,)] and len(operations) == len(actions) == len(admitted) == 1, (
                "first commit only contains part of the admission", tasks, operations, actions, admitted,
            )
            [(action, action_op, action_kind, phase)] = actions
            [(admitted_op, audit)] = admitted
            assert (action_op, action_kind, phase) == (op, "prompt", "intent")
            assert admitted_op == op and audit["action_id"] == action
            [(saved_op, kind, saved_key, fingerprint)] = operations
            assert (saved_op, kind, saved_key) == (op, "dispatch", request_key)
            assert isinstance(fingerprint, str) and fingerprint
            return fingerprint
    pytest.fail(f"no committed admission snapshot for {op}")


def test_admission_snapshot_reports_busy_wal_as_a_fixture_precondition(lab):
    database = lab.root / "store/state.sqlite3"
    database.parent.mkdir(parents=True)
    with closing(sqlite3.connect(database)) as writer, closing(sqlite3.connect(database)) as reader:
        assert writer.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        with writer:
            writer.execute("CREATE TABLE checkpoint_probe (value INTEGER)")
            writer.execute("INSERT INTO checkpoint_probe VALUES (1)")
        reader.execute("BEGIN")
        assert reader.execute("SELECT value FROM checkpoint_probe").fetchall() == [(1,)]
        with writer:
            writer.execute("INSERT INTO checkpoint_probe VALUES (2)")
        with pytest.raises(pytest.skip.Exception, match="SQLite 提交快照前置条件未满足"):
            with admission_snapshots(lab):
                pytest.fail("the snapshot crossed a busy WAL boundary")
    with admission_snapshots(lab) as snapshots, closing(snapshots()) as history:
        assert list(history) == []


@pytest.mark.parametrize("provider", [
    pytest.param("kimi", marks=pytest.mark.v024("b")),
    pytest.param("dsh", marks=pytest.mark.v024("b")),
    pytest.param("codex", marks=pytest.mark.v024("a")),
])
def test_dispatch_commits_key_fingerprint_action_and_audit_together(lab, provider):
    instruction = "Keep the original admission reference"
    if provider == "codex":
        plan = successful_plan(lab)
    else:
        session = native_session(provider)
        plan = [*startup_steps(provider, lab.workspace, session_id=session), prompt(session, "first", instruction),
                chunk(provider, session, "original answer"), native_result("first", stopReason="end_turn")]
    lab.peers.plan(provider, [{"gate": "hold-native-initialize"}, *plan])
    mcp = connect(lab, codex=provider == "codex")
    args = dispatch_args(lab, provider, "atomic-admission", instruction)
    with admission_snapshots(lab) as snapshots:
        receipt = accepted(mcp.call("dispatch", **args), provider)
        lab.peers.wait_gate(provider, "hold-native-initialize")
        fingerprint = first_committed_admission(snapshots, receipt)
    assert receipt["turn_id"] is None and receipt["acceptance"] == "recorded_before_native_start"
    replay = mcp.call("dispatch", **args)
    assert replay["replayed"] and ref(replay) == ref(receipt)

    alternate_workspace = lab.workspace / "alternate"
    alternate_workspace.mkdir()
    variants = {"workspace": str(alternate_workspace), "instruction": "Changed input", "context": "Changed context",
                "model": "offline-alternate-model"}
    if provider in {"dsh", "codex"}:
        variants["reasoning_effort"] = "low"
    for name, value in variants.items():
        refused(mcp.call("dispatch", **(args | {name: value})), "request_key_conflict")
    table = "codex_operation" if provider == "codex" else "operation"
    assert db_read(lab, f"SELECT operation_id, fingerprint FROM {table}") == [(receipt["operation_id"], fingerprint)]
    assert not business_frames(lab)

    lab.peers.release(provider, "hold-native-initialize")
    head = codex_answer(mcp, receipt) if provider == "codex" else settled(mcp, receipt["task_id"])
    assert head["operation_id"] == receipt["operation_id"]
    fingerprints = []
    for connection, text in enumerate((instruction, "Changed input"), start=2):
        if provider == "codex":
            thread_id = str(uuid5(NAMESPACE_URL, f"chancery-contract/v024/admission/{connection}"))
            lab.peers.plan(provider, successful_plan(lab, thread_id=thread_id), connection=connection)
        else:
            plan_acp(lab, provider, text, connection=connection)
        another = accepted(mcp.call("dispatch", **(args | {"instruction": text, "request_key": f"other-{connection}"})),
                           provider)
        if provider == "codex":
            codex_answer(mcp, another, thread_id=thread_id)
        else:
            settled(mcp, another["task_id"])
        [(value,)] = db_read(lab, f"SELECT fingerprint FROM {table} WHERE operation_id=?", (another["operation_id"],))
        fingerprints.append(value)
    same_input, changed_input = fingerprints
    assert same_input == fingerprint and changed_input and changed_input != fingerprint
    assert mcp.close() == 0
    assert [name for name, _, _ in business_frames(lab)] == [provider] * 3
