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
from chancery.state import readonly
from chancery.state.generation import open_state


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
    with open_state(lab.root) as state:
        database = state.db_path
    # Close a writable connection after forcing it to open the WAL.
    with closing(sqlite3.connect(database)) as writer:
        writer.execute("SELECT value FROM state_meta").fetchone()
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
    with open_state(lab.root) as state:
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


def test_ps_rejects_unknown_schema_without_writing_state(lab):
    with open_state(lab.root) as state:
        database = state.db_path
    with closing(sqlite3.connect(database)) as writer, writer:
        writer.execute("PRAGMA user_version=999")
        assert writer.execute("PRAGMA user_version").fetchone() == (999,)
    before = snapshot(lab.root)
    assert not any(path.name.endswith(("-wal", "-shm")) for path in before)

    result = run_ps(lab)
    assert result.returncode == 1
    assert "Unrecognized Mode B SQLite schema" in result.stderr
    assert result.stdout == ""
    assert snapshot(lab.root) == before


@pytest.mark.parametrize("command", ["ps", "review"])
def test_inspection_pins_wal_while_last_writer_closes(lab, monkeypatch, capsys, command):
    with open_state(lab.root) as state:
        database = state.db_path
    writer = lab.start(sys.executable, "-c", """
from contextlib import closing
import sqlite3
import sys

with closing(sqlite3.connect(sys.argv[1])) as db:
    db.execute('PRAGMA wal_autocheckpoint=0')
    db.execute('''INSERT INTO call_audit(invocation_id,published_seq,connection_id,tool,class,
                                             identity_json,timing_json,output_json,read_candidate)
                  VALUES('closing-call',1,'fixture-connection','info','host_proof','{}','{}','{}',1)''')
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
    started_us = int(started.timestamp() * 1_000_000)
    ended_us = int(ended.timestamp() * 1_000_000) if ended else None
    saved = db.execute("""
        INSERT INTO task(task_id,provider,workspace,project_key,created_us,startup,head)
        VALUES(?,?,?,'project',?,'{}','{}') RETURNING id
    """, (task, provider, str(workspace.resolve()), started_us)).fetchone()[0]
    selection = {"caller_family": "claude", "label": label}
    op_pk = db.execute("""
        INSERT INTO operation(operation_id,task,provider,kind,request_key,fingerprint,fingerprint_version,
                              accepted_us,prompt,is_current,active,selection,receipt,business,facts)
        VALUES(?,?,?,'dispatch',?,zeroblob(32),1,?,'test',1,?,?,'{}',?,'{}') RETURNING id
    """, (op, saved, provider, name, started_us, capacity != "released", json.dumps(selection),
          "unknown" if state == "unknown" else "succeeded" if ended else "pending")).fetchone()[0]
    config = {"v": 1, "effective": {field: {
        "value": value, "level": "server_reported", "source": "acp_config_readback",
        "observed_us": started_us, "native_ref": {"operation_id": op, "connection_id": f"conn-{name}"},
    } for field, value in (("model", "fixture-model"), ("reasoning_effort", "high"))}}
    db.execute("""
        INSERT INTO turn(op,turn_id,connection_id,owner_epoch,prompt_seq,binding,config,
                         terminal_kind,terminal_us,terminal_basis,attribution,progress,transcript)
        VALUES(?,?,?,1,1,'{}',?,?,?,?, '{}','{}','{}')
    """, (op_pk, "original-turn" if label else f"turn-{name}", f"conn-{name}", json.dumps(config),
          "completed" if ended else None, ended_us, "{}" if ended else None))
    db.execute("""
        INSERT INTO capacity(op,started_us,state,released_us,basis,proof,granularity)
        VALUES(?,?,?,?,?,?,'session')
    """, (op_pk, started_us, capacity, ended_us, "native_terminal" if ended else None, "{}" if ended else None))
    db.execute("""
        INSERT INTO action(action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent)
        VALUES(?,?,?,'prompt',?,zeroblob(32),?,1,1,'{}')
    """, ("send-" + name, saved, op_pk, f"prompt:{op_pk}", "unknown" if capacity == "held_unknown" else "sent"))
    return task, op


def seed_pending_approval(db, op):
    (op_pk,) = db.execute("SELECT id FROM operation WHERE operation_id=?", (op,)).fetchone()
    db.execute("""
        INSERT INTO interaction(op,request_id,part,part_key,seq,generation,state,method,rpc,conn,body,sha,binding)
        VALUES(?,'request','request','0',0,1,'pending','session/request_permission','1','conn-approval',
               x'00',zeroblob(32),'{"kind":"permission","blocking":true}')
    """, (op_pk,))
    db.execute("""
        INSERT INTO call_audit(invocation_id,connection_id,tool,class,identity_json,timing_json,output_json,read_candidate)
        VALUES('origin','caller','dispatch','mutation','{}','{}','{}',0)
    """)
    (subscription,) = db.execute("""
        INSERT INTO subscription(ticket,op,origin,conn,host,recipient_key,channel,state,level,binding,schedule)
        VALUES('ticket',?,'origin','caller','kimi','recipient','event_wake','active','ticket_only','{}','{}') RETURNING id
    """, (op_pk,)).fetchone()
    (event,) = db.execute("""
        INSERT INTO delivery(op,event_key,revision,state,recorded_us,facts)
        VALUES(?,'needs_interaction','1','event',0,'{}') RETURNING id
    """, (op_pk,)).fetchone()
    db.execute("""
        INSERT INTO delivery(op,sub,event,event_key,revision,notification_id,state,recorded_us,facts)
        VALUES(?,?,?,'needs_interaction','1','notification','pending',0,'{}')
    """, (op_pk, subscription, event))


def test_ps_reads_committed_wal_and_never_consumes_notifications(lab):
    child = lab.workspace / "subproject"
    child.mkdir()
    sibling = lab.workspace.with_name(lab.workspace.name + "-other")
    sibling.mkdir()
    alias = lab.directory / "project-alias"
    alias.symlink_to(lab.workspace, target_is_directory=True)
    with open_state(lab.root) as state:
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
            seed_pending_approval(writer, op)
            uncertain, _ = seed_task(writer, "codex", "unconfirmed", sibling, START + timedelta(minutes=5),
                                     "unknown", "held_unknown")
            running, _ = seed_task(writer, "dsh", "running", child, START + timedelta(minutes=6), "running", "held")
            lost, _ = seed_task(writer, "agy", "lost", sibling, START + timedelta(minutes=7), "unknown", "held")

        assert state.db_path.with_name(state.db_path.name + "-wal").stat().st_size > 32
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("UPDATE delivery SET state='consumed',consumption='{}' WHERE notification_id='notification'")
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
        assert writer.execute("SELECT state,consumption FROM delivery WHERE notification_id='notification'").fetchall() == [("pending", None)]
        with writer:
            writer.execute("UPDATE interaction SET binding='{\"kind\":\"question\"}' WHERE request_id='request'")
        assert report(lab, "--provider", "kimi")["tasks"][0]["attention"] == "waiting_for_user"


def test_ps_default_history_limit_does_not_truncate_active_slots(lab):
    with open_state(lab.root) as state, state.write() as tx:
        for i in range(22):
            seed_task(tx._db, "codex", f"task-{i:02}", lab.workspace, START + timedelta(seconds=i), "running", "held")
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
