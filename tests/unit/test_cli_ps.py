"""Run the terminal inspector against initialized and live WAL roots."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
import select
import sqlite3
import sys
from urllib.parse import unquote, urlsplit

import pytest

from chancery.policy.store import publish_policy, read_file
from chancery.cli import main
from chancery.state import LEGACY_SCHEMA_VERSION, State, readonly


@pytest.fixture(autouse=True)
def candidate_source(lab):
    lab.env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")


def run_ps(lab, *args):
    return lab.cli("ps", "--state-dir", lab.root, *args)


def report(lab, *args):
    run = run_ps(lab, "--json", *args)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


def snapshot(root):
    return {path.relative_to(root): (path.read_bytes(), path.stat().st_mtime_ns) if path.is_file() else None
            for path in root.rglob("*")}


def test_ps_empty_and_missing_state_create_no_files(lab):
    missing = run_ps(lab)
    assert missing.returncode == 1 and "not initialized" in missing.stderr
    assert not lab.root.exists()
    with closing(State(lab.root)) as state:
        database = state.db_path
    # Close a writable connection after forcing it to open the WAL.
    with closing(sqlite3.connect(database)) as writer:
        writer.execute("SELECT root_id FROM state_meta").fetchone()
    before = snapshot(lab.root)
    assert not any(path.name.endswith(("-wal", "-shm")) for path in before)
    empty = run_ps(lab)
    assert empty.returncode == 0
    assert empty.stdout.splitlines() == [
        "slots: 0/unlimited active (0 uncertain, unlimited available)", "No matching tasks.",
    ]
    assert report(lab, "--all") == {
        "slots": {"limit": None, "active": 0, "uncertain": 0, "available": None}, "tasks": [],
    }
    assert snapshot(lab.root) == before


def test_ps_with_concurrency_pools_leaves_clean_wal_database_untouched(lab):
    with closing(State(lab.root)) as state:
        database = state.db_path
        policy = read_file(state.root)
        publish_policy(state, policy.data + b"\n[delegation.concurrency]\nmax_open = 8\n"
                       b"[delegation.concurrency.providers.kimi]\nmax_active = 2\n",
                       expected_revision=policy.revision, source="policy_edit")
    before = snapshot(lab.root)
    store_mtime = database.parent.stat().st_mtime_ns
    assert before[database.relative_to(lab.root)][0][18:20] == b"\x02\x02"
    assert not any(path.name.endswith(("-wal", "-shm")) for path in before)

    data = report(lab)
    assert data["slots"]["max_open"] == 8 and data["slots"]["providers"]["kimi"]["limit"] == 2
    assert data["tasks"] == []
    assert snapshot(lab.root) == before
    assert database.parent.stat().st_mtime_ns == store_mtime

    table = run_ps(lab)
    assert table.returncode == 0, table.stderr
    assert "open: 0/8 (0 waiting)" in table.stdout.splitlines()
    assert snapshot(lab.root) == before
    assert database.parent.stat().st_mtime_ns == store_mtime


def test_ps_rejects_legacy_schema_without_writing_state(lab):
    with closing(State(lab.root)) as state:
        database = state.db_path
    with closing(sqlite3.connect(database)) as writer, writer:
        writer.execute(f"PRAGMA user_version={LEGACY_SCHEMA_VERSION}")
        assert writer.execute("PRAGMA user_version").fetchone() == (LEGACY_SCHEMA_VERSION,)
    before = snapshot(lab.root)
    assert not any(path.name.endswith(("-wal", "-shm")) for path in before)

    result = run_ps(lab)
    assert result.returncode == 1
    assert "State database is not initialized with a supported Chancery schema" in result.stderr
    assert result.stdout == ""
    assert snapshot(lab.root) == before


@pytest.mark.parametrize("command", ["ps", "review"])
def test_inspection_pins_wal_while_last_writer_closes(lab, monkeypatch, capsys, command):
    with closing(State(lab.root)) as state:
        database = state.db_path
    writer = lab.start(sys.executable, "-c", """
from contextlib import closing
import sqlite3
import sys

with closing(sqlite3.connect(sys.argv[1])) as db:
    db.execute('PRAGMA wal_autocheckpoint=0')
    db.execute('''INSERT INTO call_audit(invocation_id,connection_id,tool,timing_json,output_json)
                  VALUES('closing-call','fixture-connection','info','{}','{}')''')
    db.commit()
    print('ready', flush=True)
    sys.stdin.read()
""", str(database), text=True)
    assert select.select([writer.stdout], [], [], 5)[0]
    assert writer.stdout.readline().strip() == "ready"

    sidecars = [database.with_name(database.name + suffix) for suffix in ("-wal", "-shm")]
    inodes = [path.stat().st_ino for path in sidecars]
    connect = sqlite3.connect
    before = None

    def close_writer_then_connect(database_uri, *args, **kwargs):
        nonlocal before
        uri = urlsplit(database_uri)
        copied = Path(unquote(uri.path))
        assert uri.query == "mode=rw" and copied.name == database.name
        assert not copied.is_relative_to(lab.root)
        assert copied.with_name(copied.name + "-wal").stat().st_size == sidecars[0].stat().st_size
        assert writer.poll() is None and sidecars[0].stat().st_size > 32
        _, stderr = writer.communicate(timeout=5)
        assert writer.returncode == 0, stderr
        assert [path.stat().st_ino for path in sidecars] == inodes
        before = snapshot(lab.root)
        return connect(database_uri, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(readonly.sqlite3, "connect", close_writer_then_connect)
        assert main([command, "--state-dir", str(lab.root), "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    if command == "review":
        assert result["scope"]["calls"] == 1
    else:
        assert result["tasks"] == []
    assert before is not None and snapshot(lab.root) == before
    assert [path.stat().st_ino for path in sidecars] == inodes


START = datetime(2026, 1, 1, tzinfo=UTC)
LABEL = "Approve fixture " + "x" * 80 + "\nsecond line"


def seed_task(db, provider, name, workspace, started, state, capacity, *, label=None, ended=None):
    task, op = f"{name}-task-id", f"{name}-operation-id"
    prefix = "codex_" if provider == "codex" else ""
    codex_fields = ",legacy_seq" if prefix else ""
    codex_value = ",0" if prefix else ""
    db.execute(f"""
        INSERT INTO {prefix}task(task_id,provider,workspace,project_key,startup_json,created_at,owner_epoch,head_json{codex_fields})
        VALUES (?,?,?,'project','{{}}',?,1,'{{}}'{codex_value})
    """, (task, provider, str(workspace.resolve()), started.isoformat()))
    db.execute(f"""
        INSERT INTO {prefix}operation(operation_id,task_id,provider,kind,request_key,fingerprint,
                                     prompt_text,prompt_sha256,accepted_at,outcome_json)
        VALUES (?,?,?,'dispatch',?,'fingerprint','fixture','sha',?,?)
    """, (op, task, provider, name, started.isoformat(), json.dumps({"state": state})))
    db.execute(f"UPDATE {prefix}task SET current_operation_id=? WHERE task_id=?", (op, task))
    db.execute("""
        INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version,caller_family,label)
        VALUES (?,?,?,1,'claude',?)
    """, (provider, task, op, label))
    db.execute("INSERT INTO v026_capacity VALUES (?,?,?,?,?,?,?,?)",
               (provider, task, op, started.isoformat(), capacity,
                ended.isoformat() if ended else None, "native_terminal" if ended else None, "{}" if ended else None))
    return task, op


def seed_pending_approval(db, task, op):
    db.execute("INSERT INTO native_session VALUES ('session',?,'kimi','home','native','logs','{}')", (task,))
    db.execute("INSERT INTO attachment VALUES ('connection',?,1,'home','session',?,'{}')", (task, START.isoformat()))
    db.execute("""
        INSERT INTO turn VALUES ('original-turn',?,?,'session','connection',1,'1','{}',NULL,NULL,NULL,'{}',0,'sha')
    """, (task, op))
    db.execute("""
        INSERT INTO interaction VALUES ('request',?,?,'original-turn','2','session/request_permission',1,
                                       '{"kind":"permission","blocking":true}','pending')
    """, (task, op))
    effective = {"fields": {"model": {"level": "server_reported", "value": "fixture-model"},
                            "reasoning_effort": {"level": "server_reported", "value": "high"}}}
    db.execute("UPDATE v026_turn_configuration SET effective_json=? WHERE operation_id=?", (json.dumps(effective), op))
    db.execute("""
        INSERT INTO call_audit(invocation_id,connection_id,tool,timing_json,output_json)
        VALUES ('invocation','caller','dispatch','{}','{}')
    """)
    db.execute("""
        INSERT INTO v026_subscription(ticket,provider,task_id,operation_id,host,recipient_key,host_session,
                                      connection_id,origin_invocation_id,channel,state)
        VALUES ('ticket','kimi',?,?,'claude','recipient','session','caller','invocation','event_wake','active')
    """, (task, op))
    db.execute("""
        INSERT INTO v026_event(event_id,provider,task_id,operation_id,kind,revision,recorded_at,binding_json,facts_json)
        VALUES (1,'kimi',?,?,'needs_interaction','revision',?,'{}','{}')
    """, (task, op, START.isoformat()))
    db.execute("""
        INSERT INTO v026_delivery(notification_id,ticket,event_id,provider,task_id,operation_id,state)
        VALUES ('notification','ticket',1,'kimi',?,?,'pending')
    """, (task, op))


def test_ps_reads_committed_wal_and_never_consumes_notifications(lab):
    child = lab.workspace / "subproject"
    child.mkdir()
    sibling = lab.workspace.with_name(lab.workspace.name + "-other")
    sibling.mkdir()
    alias = lab.directory / "project-alias"
    alias.symlink_to(lab.workspace, target_is_directory=True)
    with closing(State(lab.root)) as state:
        policy = read_file(state.root)
        publish_policy(state, policy.data + b"\n[delegation]\nmax_active = 6\n",
                       expected_revision=policy.revision, source="policy_edit")

    with closing(sqlite3.connect(state.db_path)) as writer:
        writer.execute("PRAGMA foreign_keys=ON")
        writer.execute("PRAGMA wal_autocheckpoint=0")
        with writer:
            finished, _ = seed_task(writer, "dsh", "finished", child, START, "completed", "released",
                                    ended=START + timedelta(seconds=192))
            pending, op = seed_task(writer, "kimi", "approval", child, START + timedelta(minutes=4),
                                    "waiting_for_approval", "held", label=LABEL)
            seed_pending_approval(writer, pending, op)
            uncertain, _ = seed_task(writer, "codex", "unconfirmed", sibling, START + timedelta(minutes=5),
                                     "unknown", "held_unknown")
            running, _ = seed_task(writer, "dsh", "running", child, START + timedelta(minutes=6), "running", "held")
            lost, _ = seed_task(writer, "agy", "lost", sibling, START + timedelta(minutes=7), "unknown", "held")

        assert state.db_path.with_name(state.db_path.name + "-wal").stat().st_size > 32
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("UPDATE v026_delivery SET state='consumed'")
        before = snapshot(lab.root)
        live = report(lab)
        assert live["slots"] == {"limit": 6, "active": 4, "uncertain": 1, "available": 2}
        assert [(task["task_id"], task["attention"]) for task in live["tasks"]] == [
            (lost, "observation_unknown"), (running, "in_flight"),
            (uncertain, "send_unconfirmed"), (pending, "waiting_for_approval"),
        ]
        active = live["tasks"][-1]
        assert active == {
            "task_id": pending, "operation_id": op, "turn_id": "original-turn", "provider": "kimi",
            "state": "waiting_for_approval", "attention": "waiting_for_approval", "label": LABEL,
            "workspace": str(child.resolve()), "caller_family": "claude", "model": "fixture-model",
            "reasoning_effort": "high", "elapsed_seconds": active["elapsed_seconds"],
        }
        assert active["elapsed_seconds"] >= 0

        table = run_ps(lab, "--provider", "kimi")
        assert table.returncode == 0, table.stderr
        slots, headings, row = table.stdout.splitlines()
        assert slots == "slots: 4/6 active (1 uncertain, 2 available)"
        assert "STATE/ATTENTION" in headings and "ELAPSED" in headings
        assert all(term in row for term in (pending[:8], "kimi", "waiting_for_approval", child.name, "fixture-model/high", "…"))
        assert LABEL not in table.stdout and "second line" not in table.stdout

        history = report(lab, "--all")["tasks"]
        assert [task["task_id"] for task in history] == [lost, running, uncertain, pending, finished]
        assert history[-1]["state"] == "completed" and history[-1]["attention"] is None
        assert history[-1]["elapsed_seconds"] == 192
        assert "3m12s" in run_ps(lab, "--all").stdout
        assert report(lab, "--all", "--limit", "1")["tasks"][0]["task_id"] == lost
        assert report(lab, "--all", "--provider", "dsh", "--limit", "1")["tasks"][0]["task_id"] == running
        for path in (alias, lab.workspace, child):
            assert [task["task_id"] for task in report(lab, "--workspace", path)["tasks"]] == [running, pending]
        assert report(lab, "--workspace", lab.workspace.with_name("pro")) == live | {"tasks": []}

        assert snapshot(lab.root) == before
        writer.rollback()
        assert writer.execute("SELECT state,consumption_json FROM v026_delivery").fetchall() == [("pending", None)]
        with writer:
            writer.execute("UPDATE interaction SET review_json='{\"kind\":\"question\"}' WHERE request_id='request'")
        assert report(lab, "--provider", "kimi")["tasks"][0]["attention"] == "waiting_for_user"


def test_ps_default_history_limit_does_not_truncate_active_slots(lab):
    with closing(State(lab.root)) as state, state.write() as db:
        for i in range(22):
            seed_task(db, "codex", f"task-{i:02}", lab.workspace, START + timedelta(seconds=i), "running", "held")
    assert len(report(lab)["tasks"]) == 22
    recent = report(lab, "--all")["tasks"]
    assert len(recent) == 20
    assert [recent[0]["task_id"], recent[-1]["task_id"]] == ["task-21-task-id", "task-02-task-id"]
    assert len(report(lab, "--all", "--limit", "100")["tasks"]) == 22


@pytest.mark.parametrize("limit", ["0", "101", "many"])
def test_ps_rejects_invalid_limits(lab, limit):
    run = run_ps(lab, "--all", "--limit", limit)
    assert run.returncode == 2 and "1 to 100" in run.stderr
    assert not lab.root.exists()
