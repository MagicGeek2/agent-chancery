"""Upgrade the released schema 4 table with nonempty notification history."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import file_digest
from io import BytesIO
import json
import os
import shlex
import sqlite3
import subprocess
import sys
from threading import Event
from zipfile import ZipFile

import pytest

from chancery.hosts import events, wake_plan, watch
from chancery.state import DATABASE, STATE_IN_USE, State, StateError
from chancery.state.policy_file import POLICY, write_policy
from chancery.state.v026 import OperationRef
from chancery.state.v026_notifications import notifications, upgrade_agy_subscriptions
from chancery.state.v026_schema import SUBSCRIPTION_INDEX_DDL, subscription_ddl, subscription_layout
from fixtures.hosts.interaction_wire import prefix, terminal_steps, until
from tests.fixtures.state_programs import use_command
from tests.unit.test_a_v026_schema import CASE, add_operation
from tests.unit.codex_service_cases import child_probe


OP = OperationRef("kimi", "task", "operation")
AT = "2026-12-03T00:00:00Z"
AGY_CONTEXT = json.dumps({"owner": "verified-origin", "session": "agy-conversation"})
TABLES = ("v026_subscription", "v026_event", "v026_delivery")


def make_legacy(state):
    with state.write() as db:
        db.execute("DROP TABLE v026_subscription")
        db.execute(subscription_ddl(legacy=True))
        db.execute(SUBSCRIPTION_INDEX_DDL)


def subscribe(db, host, **options):
    return notifications.subscribe(db, OP, {
        "host": host, "recipient_key": host, "channel": "event_wake", "connection_id": "origin",
        "origin_invocation_id": "call", "progress_interval_seconds": 600, **options,
    })


def operation(db):
    db.execute("""
        INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
        VALUES ('task','kimi','project','project','{}',?,'{}')
    """, (AT,))
    db.execute("""
        INSERT INTO operation VALUES ('operation','task','kimi','dispatch','key','fingerprint','prompt','digest',?,'{}')
    """, (AT,))
    db.execute("""
        INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version)
        VALUES ('kimi','task','operation',1)
    """)
    db.execute("""
        INSERT INTO call_audit(invocation_id,connection_id,tool,provider,task_id,operation_id,timing_json,output_json)
        VALUES ('call','origin','dispatch','kimi','task','operation','{}','{}')
    """)


@pytest.fixture
def old_root(tmp_path):
    root = tmp_path / "legacy"
    with closing(State(root)) as state:
        make_legacy(state)
        with state.write() as db:
            operation(db)
            ticket = subscribe(db, "dsh")
            event_id = notifications.publish(db, {
                "binding": {"provider": OP.provider, "task_id": OP.task_id, "operation_id": OP.operation_id},
                "kind": "progress", "revision": "first", "recorded_at": AT, "facts": {"synthetic": True},
            })
            session = {"host": "dsh", "host_session": "old-session"}
            notifications.claim_subscription(db, ticket, session)
            [delivery] = notifications.pending_deliveries(db, ticket, limit=1)
            proof = {**session, "ticket": ticket, "operation_id": OP.operation_id, "via": "watch_ticket",
                     "event_id": event_id, "revision": "first", "token": "first-token"}
            notice = delivery["notification_id"]
            assert notifications.claim_delivery(db, notice, proof)
            assert notifications.record_delivery(db, notice, "host_received", claim_token="first-token",
                                                 facts={"fully_written": True})
            assert notifications.consume(db, notice, proof)
            subscribe(db, "kimi")
            subscribe(db, "dsh", channel="scheduled_check", recipient_key="scheduled")
    return root, ticket


def _rows(db):
    return {table: [tuple(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY 1")] for table in TABLES}


def _root_files(root):
    return {path.relative_to(root): path.read_bytes() for path in root.rglob("*") if path.is_file()}


def test_agy_upgrade_preview_preserves_live_wal_and_cannot_bypass_old_writer(old_root):
    root, _ = old_root
    with closing(State(root, allow_upgrade=False)) as running:
        with running.write() as db:
            db.execute("UPDATE v026_subscription SET progress_interval_seconds=900 WHERE host='kimi'")
        before = _root_files(root)
        plan = upgrade_agy_subscriptions(root, dry_run=True)
        assert (plan["status"], plan["layout"], plan["old_writer_barrier"]) == ("planned", "legacy", "in_use")
        assert plan["v026_compatibility"] == {
            "existing_ticket_reads": True, "existing_host_writes": True,
            "agy_ticket_watch_and_read": False, "requires_stopping_state_users_for_upgrade": True,
        }
        assert before == _root_files(root)
        with pytest.raises(StateError, match=STATE_IN_USE):
            upgrade_agy_subscriptions(root)
        with running.read() as db:
            assert subscription_layout(db) == "legacy"
    assert upgrade_agy_subscriptions(root, dry_run=True)["old_writer_barrier"] == "exclusive"


def test_agy_upgrade_preview_retries_if_an_old_writer_changes_the_wal(old_root, monkeypatch):
    from chancery.state import cutover

    root, _ = old_root
    copy = cutover.digest_stream
    with closing(State(root, allow_upgrade=False)) as running:
        with running.write() as db:
            db.execute("UPDATE v026_subscription SET progress_interval_seconds=900 WHERE host='kimi'")
        after_write = None

        def write_during_copy(source, size, target):
            nonlocal after_write
            if after_write is None:
                with running.write() as db:
                    db.execute("UPDATE v026_subscription SET progress_interval_seconds=1200 WHERE host='kimi'")
                after_write = _root_files(root)
            return copy(source, size, target)

        monkeypatch.setattr(cutover, "digest_stream", write_during_copy)
        plan = upgrade_agy_subscriptions(root, dry_run=True)
        assert (plan["status"], plan["layout"], plan["old_writer_barrier"]) == ("planned", "legacy", "in_use")
        assert after_write is not None and after_write == _root_files(root)


def test_agy_upgrade_preserves_keys_delivery_and_legacy_writes(old_root):
    root, ticket = old_root
    with closing(State(root)) as state, state.read() as db:
        before = _rows(db)
        index = db.execute("SELECT sql FROM sqlite_schema WHERE name='v026_subscription_active'").fetchone()[0]
        foreign_keys = [tuple(row) for row in db.execute("PRAGMA foreign_key_list(v026_delivery)")]
    report = upgrade_agy_subscriptions(root)
    assert (report["status"], report["previous_layout"], report["layout"]) == ("upgraded", "legacy", "agy")
    assert report["foreign_key_check"] == "ok"
    assert report["before"] == report["after"]
    assert {key: count["rows"] for key, count in report["after"].items()} == {
        "v026_event": 1, "v026_subscription": 3, "v026_delivery": 3,
    }
    assert upgrade_agy_subscriptions(root)["status"] == "unchanged"
    with closing(State(root, allow_upgrade=False)) as state, state.write() as db:
        assert _rows(db) == before
        assert db.execute("SELECT sql FROM sqlite_schema WHERE name='v026_subscription_active'").fetchone()[0] == index
        assert [tuple(row) for row in db.execute("PRAGMA foreign_key_list(v026_delivery)")] == foreign_keys
        role = {"host": "dsh", "host_session": "old-session"}
        assert notifications.claim_subscription(db, ticket, role)["state"] == "active"
        assert notifications.claim_subscription(db, ticket, role)["level"] == "session"
        assert notifications.claim_subscription(db, ticket, {**role, "host_session": "other"}) is None
        assert subscribe(db, "dsh") == ticket
        agy_ticket = subscribe(db, "agy", host_context=AGY_CONTEXT)
        assert notifications.claim_subscription(db, agy_ticket, {"host": "agy", "host_session": "agy-conversation",
                                                                    "host_context": AGY_CONTEXT})["level"] == "session"
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            db.execute("UPDATE v026_delivery SET ticket='nonexistent' WHERE ticket=?", (ticket,))
        with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
            db.execute("UPDATE v026_subscription SET recipient_key='dsh' WHERE ticket=?", (agy_ticket,))


def test_fresh_root_agy_does_not_allow_weak_or_scheduled_bindings(tmp_path):
    with closing(State(tmp_path / "fresh")) as state, state.write() as db:
        assert subscription_layout(db) == "agy"
        operation(db)
        with pytest.raises(ValueError, match="verified origin"):
            subscribe(db, "agy")
        ticket = subscribe(db, "agy", host_context=AGY_CONTEXT)
        row = db.execute("SELECT host,state,binding_level FROM v026_subscription").fetchone()
        assert tuple(row) == ("agy", "pending_binding", "pending")
        assert notifications.claim_subscription(db, ticket, {"host": "agy", "host_context": AGY_CONTEXT}) is None
        with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
            db.execute("UPDATE v026_subscription SET state='active',binding_level='ticket_only' WHERE ticket=?", (ticket,))
        with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
            db.execute("UPDATE v026_subscription SET channel='scheduled_check' WHERE ticket=?", (ticket,))


def test_closed_conversation_cannot_block_a_new_verified_claim(tmp_path):
    with closing(State(tmp_path / "state")) as state, state.write() as db:
        operation(db)
        old = subscribe(db, "agy", host_context=AGY_CONTEXT)
        proof = {"host": "agy", "host_session": "agy-conversation", "host_context": AGY_CONTEXT}
        assert notifications.claim_subscription(db, old, proof)["level"] == "session"
        new_context = json.dumps({"owner": "verified-origin", "session": "new-conversation"})
        new = subscribe(db, "agy", host_context=new_context, recipient_key="new")
        new_proof = {**proof, "host_session": "new-conversation", "host_context": new_context}
        assert notifications.claim_subscription(db, new, new_proof) is None
        notifications.set_subscription_state(db, old, "closed")
        assert notifications.claim_subscription(db, new, new_proof)["level"] == "session"


def test_agy_upgrade_rolls_back_on_process_exit(old_root):
    root, _ = old_root
    with closing(State(root)) as state, state.read() as db:
        before = _rows(db)
    interrupted = subprocess.run([sys.executable, "-c", """
import os
import sys
from chancery.state import v026_notifications as migration

rebuild = migration._rebuild_subscriptions

def interrupted(db):
    rebuild(db)
    os._exit(27)

migration._rebuild_subscriptions = interrupted
migration.upgrade_agy_subscriptions(sys.argv[1])
""", str(root)], capture_output=True, check=False, timeout=10)
    assert interrupted.returncode == 27, interrupted.stderr
    with closing(State(root, allow_upgrade=False)) as state, state.read() as db:
        assert subscription_layout(db) == "legacy"
        assert _rows(db) == before
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
    assert upgrade_agy_subscriptions(root)["status"] == "upgraded"


def test_agy_upgrade_rejects_foreign_key_damage_and_rolls_back(old_root):
    root, _ = old_root
    with closing(sqlite3.connect(root / "store" / DATABASE)) as db, db:
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("UPDATE v026_delivery SET ticket='orphan-' || ticket")
    with pytest.raises(StateError, match="foreign key check"):
        upgrade_agy_subscriptions(root)
    with closing(State(root)) as state, state.read() as db:
        assert subscription_layout(db) == "legacy"
        assert db.execute("SELECT count(*) FROM v026_delivery WHERE ticket LIKE 'orphan-%'").fetchone()[0] == 3


def test_agy_upgrade_concurrent_call_cannot_rebuild(old_root, monkeypatch):
    from chancery.state import v026_notifications as migration

    root, _ = old_root
    started, release = Event(), Event()
    rebuild = migration._rebuild_subscriptions

    def hold(db):
        started.set()
        assert release.wait(5)
        rebuild(db)

    monkeypatch.setattr(migration, "_rebuild_subscriptions", hold)
    with ThreadPoolExecutor(max_workers=1) as worker:
        first = worker.submit(upgrade_agy_subscriptions, root)
        try:
            assert started.wait(5)
            with pytest.raises(StateError, match=STATE_IN_USE):
                upgrade_agy_subscriptions(root)
            with pytest.raises(StateError, match=STATE_IN_USE):
                upgrade_agy_subscriptions(root, dry_run=True)
        finally:
            release.set()
        assert first.result(timeout=5)["status"] == "upgraded"
    assert upgrade_agy_subscriptions(root)["status"] == "unchanged"


def test_agy_upgrade_cli_is_explicit_and_dry_run_is_read_only(lab):
    with closing(State(lab.root)) as state:
        make_legacy(state)
    before = _root_files(lab.root)
    args = ("state", "upgrade-agy-subscriptions", "--state-dir", str(lab.root))
    result = lab.cli(*args, "--dry-run")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["status"] == "planned"
    assert _root_files(lab.root) == before
    degraded = lab.cli("hook", "watch", "--state-dir", lab.root, "--ticket", "absent")
    assert json.loads(degraded.stdout)["state"] == "watch_binding_unverified"
    with closing(State(lab.root)) as state, state.read() as db:
        assert subscription_layout(db) == "legacy"
    result = lab.cli(*args)
    assert result.returncode == 0, result.stdout
    assert json.loads(result.stdout)["status"] == "upgraded"



def test_deferred_codex_answer_keeps_the_watch_and_subscription_open(tmp_path, monkeypatch):
    case = {**CASE["agy"], "provider": "codex", "task_id": "codex-task", "operation_id": "codex-op"}
    with closing(State(tmp_path / "state")) as state, state.write() as db:
        original = OperationRef(*add_operation(db, case))
        db.execute("UPDATE codex_operation SET outcome_json=? WHERE operation_id=?",
                   (json.dumps({"state": "completed"}), original.operation_id))
        db.execute("""
            INSERT INTO call_audit(invocation_id,connection_id,tool,provider,task_id,operation_id,timing_json,output_json)
            VALUES ('call','origin','dispatch',?,?,?,'{}','{}')
        """, (original.provider, original.task_id, original.operation_id))
        db.execute("INSERT INTO v026_capacity VALUES (?,?,?,?,'released',?,'native_terminal','{}')",
                   (original.provider, original.task_id, original.operation_id, AT, AT))
        ticket = notifications.subscribe(db, original, {
            "host": "agy", "recipient_key": "recipient", "channel": "event_wake", "connection_id": "origin",
            "origin_invocation_id": "call", "host_context": AGY_CONTEXT, "progress_interval_seconds": None,
        })
        notifications.claim_subscription(db, ticket, {"host": "agy", "host_context": AGY_CONTEXT,
                                                       "host_session": "agy-conversation"})
        monkeypatch.setattr(events, "codex_completion_pending", lambda snapshot, ref: ref == original, raising=False)
        _, projected, running, _, _ = watch._inspect(db, state, ticket, original, wake_plan.now())
        assert not projected and running == "awaiting_terminal"

        monkeypatch.setattr(events, "codex_completion_owed", lambda snapshot, key, ref: (key, ref) == (ticket, original),
                            raising=False)
        assert not notifications.close_settled(db, ticket, original)
        assert db.execute("SELECT state FROM v026_subscription").fetchone()[0] == "active"
        monkeypatch.setattr(events, "codex_completion_owed", lambda *_: False)
        assert notifications.close_settled(db, ticket, original)
        assert db.execute("SELECT state FROM v026_subscription").fetchone()[0] == "closed"



@pytest.fixture
def released_v026(lab):
    source = lab.directory / "v026-release"
    command = source / "bin" / "chancery"
    commit = "01fe0561077dde853b03694b125900edc13efa59"
    env = {**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0"}
    available = subprocess.run(["git", "cat-file", "-e", commit + "^{commit}"], env=env,
                               capture_output=True, timeout=10)
    if available.returncode != 0:
        pytest.skip("The released v0.2.6 commit is absent from this checkout")
    exported = subprocess.check_output(["git", "archive", "--format=zip", commit, "src/chancery"], env=env, timeout=15)
    with ZipFile(BytesIO(exported)) as archive:
        archive.extractall(source)
    command.parent.mkdir()
    command.write_text("#!/bin/sh\n"
                       f"export CHANCERY_INSTALL_DIR={shlex.quote(str(source))}\n"
                       f"export PYTHONPATH={shlex.quote(str(source / 'src'))}\n"
                       f"exec {shlex.quote(sys.executable)} -B -m chancery.cli \"$@\"\n", encoding="utf-8")
    command.chmod(0o700)
    return command


@pytest.mark.parametrize("device_drift", [False, True], ids=["unchanged-device", "macos-reboot"])
def test_released_v026_writer_barrier_and_legacy_notification_roundtrip(lab, released_v026, device_drift):
    def terminal(mcp, receipt):
        return until(lambda: mcp.call("status", task_id=receipt["task_id"]),
                     lambda item: item["prompt_terminal"], description="original did not reach its terminal")

    def dispatch(mcp, key, connection):
        startup, session = prefix(lab, "kimi", connection=connection)
        lab.peers.plan("kimi", [*startup, *terminal_steps(session, "original offline answer")], connection=connection)
        reply = mcp.dispatch("kimi", key=key)
        terminal(mcp, reply)
        return reply

    def read_hook(ticket, *, env):
        result = lab.cli("hook", "watch", "--state-dir", lab.root, "--ticket", ticket, env=env)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    upgrade = ("state", "upgrade-agy-subscriptions", "--state-dir", lab.root)
    legacy_env = {"DSH_SESSION_ID": "offline-dsh"}
    with use_command(lab, released_v026):
        old = lab.serve(client_name="dsh-mcp-client")
        original = dispatch(old, "before", 1)
    ticket = original["notification"]["ticket"]
    dry_run = lab.cli(*upgrade, "--dry-run")
    preview = json.loads(dry_run.stdout)
    assert dry_run.returncode == 0 and (preview["layout"], preview["old_writer_barrier"]) == ("legacy", "in_use")
    blocked = lab.cli(*upgrade)
    assert blocked.returncode == 1 and STATE_IN_USE in json.loads(blocked.stdout)["error"]
    assert old.close() == 0

    backup_args = ("state", "backup", "--state-dir", lab.root, "--backup-dir", lab.directory / "backup")
    if device_drift:
        with closing(State(lab.root)) as state, state.write() as db:
            db.execute("""UPDATE task SET head_json=json_set(head_json,'$.lock_identity.device',
                          json_extract(head_json,'$.lock_identity.device')+1) WHERE task_id=?""",
                       (original["task_id"],))
        with use_command(lab, released_v026):
            blocked_backup = lab.cli(*backup_args)
        assert blocked_backup.returncode == 1 and "Task lock identity mismatch" in blocked_backup.stderr
        env = child_probe(lab, """
            from types import SimpleNamespace
            from chancery import state

            state.sys = SimpleNamespace(platform="darwin")
        """, name="agy-upgrade-after-reboot")
        backed_up = lab.cli(*backup_args, env=env)
    else:
        with use_command(lab, released_v026):
            backed_up = lab.cli(*backup_args)
    assert backed_up.returncode == 0, (backed_up.stdout, backed_up.stderr)
    archive = json.loads(backed_up.stdout)["backup"]
    with use_command(lab, released_v026):
        checked = lab.cli("state", "verify", "--backup", archive)
        assert checked.returncode == 0 and json.loads(checked.stdout)["status"] == "verified"
    with closing(State(lab.root)) as state, state.read() as db:
        before = _rows(db)

    policy = (lab.root / POLICY).read_bytes()
    write_policy(lab.root, policy + b"\n# changed after backup\n")
    stale = lab.cli(*upgrade, "--pre-upgrade-backup", archive)
    assert stale.returncode == 1 and "does not match this offline state root" in json.loads(stale.stdout)["error"]
    write_policy(lab.root, policy)
    applied = lab.cli(*upgrade, "--pre-upgrade-backup", archive)
    report = json.loads(applied.stdout)
    assert applied.returncode == 0 and report["status"] == "upgraded"
    assert report["foreign_key_check"] == "ok" and report["before"] == report["after"]
    assert report["pre_upgrade_backup"]["path"] == archive
    with open(archive, "rb") as stream:
        assert report["pre_upgrade_backup"]["sha256"] == file_digest(stream, "sha256").hexdigest()
    restored = lab.directory / "restored-before-upgrade"
    with use_command(lab, released_v026):
        receipt = lab.cli("state", "restore", "--state-dir", restored, "--backup", archive)
        assert receipt.returncode == 0 and json.loads(receipt.stdout)["status"] == "restored", receipt
        if device_drift:
            restored_backup = lab.cli("state", "backup", "--state-dir", restored, "--backup-dir", lab.directory / "restored-backup")
            assert restored_backup.returncode == 0, restored_backup.stderr
        with closing(State(restored, allow_upgrade=False)) as old_state, old_state.read() as db:
            assert subscription_layout(db) == "legacy"
            assert _rows(db) == before and not db.execute("PRAGMA foreign_key_check").fetchall()
        old_again = lab.serve(root=restored, client_name="dsh-mcp-client")
        assert terminal(old_again, original)["operation_id"] == original["operation_id"]
        wake = lab.cli("hook", "watch", "--state-dir", restored, "--ticket", ticket, env=legacy_env)
        assert wake.returncode == 0 and json.loads(wake.stdout)["ref"]["operation_id"] == original["operation_id"]
        # The restored root can read the original operation and original ticket with the released program.
        assert old_again.close() == 0
    assert read_hook(ticket, env=legacy_env)["ref"]["operation_id"] == original["operation_id"]
    with closing(State(lab.root)) as state, state.write() as db:
        row = db.execute("SELECT * FROM v026_subscription WHERE ticket=?", (ticket,)).fetchone()
        agy_ticket = notifications.subscribe(db, OperationRef(row["provider"], row["task_id"], row["operation_id"]), {
            "host": "agy", "recipient_key": "agy", "channel": "event_wake", "host_context": AGY_CONTEXT,
            "connection_id": row["connection_id"], "origin_invocation_id": row["origin_invocation_id"],
            "progress_interval_seconds": None,
        })
    with use_command(lab, released_v026):
        unavailable = read_hook(agy_ticket, env={"ANTIGRAVITY_CONVERSATION_ID": "offline-agy"})
        assert unavailable["state"] == "watch_binding_unverified"
        reopened = lab.serve(client_name="dsh-mcp-client")
        assert terminal(reopened, original)["operation_id"] == original["operation_id"]
        later = dispatch(reopened, "after", 2)
        delivery = read_hook(later["notification"]["ticket"], env=legacy_env)
        assert delivery["event"] == "completed" and delivery["ref"]["operation_id"] == later["operation_id"]
        assert reopened.call("wait", **delivery["read"]["arguments"])["ref"] == delivery["ref"]
        assert reopened.close() == 0
    with closing(State(lab.root)) as state, state.read() as db:
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        notice = delivery["read"]["arguments"]["notification_id"]
        assert db.execute("SELECT state FROM v026_delivery WHERE notification_id=?", (notice,)).fetchone()[0] == "consumed"
        assert db.execute("SELECT state FROM v026_subscription WHERE ticket=?", (agy_ticket,)).fetchone()[0] == "pending_binding"


def test_agy_upgrade_pre_backup_allows_unreferenced_content_addressed_evidence(lab):
    from hashlib import sha256

    with closing(State(lab.root)) as state:
        make_legacy(state)
    payload = b"superseded-usage-evidence-snapshot"
    digest = sha256(payload).hexdigest()
    evidence = lab.root / "store" / "usage" / "evidence" / f"{digest}.bin"
    evidence.write_bytes(payload)
    evidence.chmod(0o600)

    backed_up = lab.cli("state", "backup", "--state-dir", lab.root, "--backup-dir", lab.directory / "backup")
    assert backed_up.returncode == 0, backed_up.stderr
    archive = json.loads(backed_up.stdout)["backup"]

    stray = lab.root / "store" / "usage" / "evidence" / f"{'0' * 64}.bin"
    stray.write_bytes(b"wrong-content")
    stray.chmod(0o600)
    rejected = lab.cli("state", "upgrade-agy-subscriptions", "--state-dir", lab.root,
                       "--pre-upgrade-backup", archive)
    assert rejected.returncode == 1 and "content-addressed" in json.loads(rejected.stdout)["error"]
    stray.unlink()

    applied = lab.cli("state", "upgrade-agy-subscriptions", "--state-dir", lab.root,
                      "--pre-upgrade-backup", archive)
    assert applied.returncode == 0, (applied.stdout, applied.stderr)
    report = json.loads(applied.stdout)
    assert report["status"] == "upgraded" and report["foreign_key_check"] == "ok"
    assert report["pre_upgrade_backup"]["path"] == archive
