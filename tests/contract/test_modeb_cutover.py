"""Exercise both generations through their normal local state entry points."""

from contextlib import closing
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tarfile
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.cli import main
from chancery.permissions.source import retain
from chancery.state import DATABASE, State, StateError, _ensure_dir
from chancery.state.archive import read_archive
from chancery.state.classify import classify_root
from chancery.state.generation import open_state, stage_task_locks
from chancery.state.journal import Journal
from chancery.state import maintenance
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import (
    AdmissionKey, AuditCall, ModeBError, NativeBinding, Ref, ReserveRequest, Subscription, TerminalEvidence, UsageUnit,
)
from chancery.state.readonly import read_snapshot


STAMP = "2026-01-01T00:00:00Z"
ANSWER = "这是一段答案 🙂\n" * 2048
PROMPT = "original prompt"
KEY = "original-dispatch"


def digest(value):
    return sha256(value.encode() if isinstance(value, str) else value).hexdigest()


def tree(root):
    return {p.relative_to(root).as_posix(): "directory" if p.is_dir() else digest(p.read_bytes())
            for p in root.rglob("*")}


def cli(capsys, *args, code=0):
    assert main([str(arg) for arg in args]) == code
    out = capsys.readouterr()
    return json.loads(out.out) if out.out else out.err


@pytest.mark.parametrize("modeb", [False, True])
def test_classifies_cold_and_hot_without_source_writes(tmp_path, modeb):
    root = tmp_path / "root"
    generation = "mode-b/1" if modeb else "root-v0.2.6"
    with closing(open_state(root, requested=generation)):
        pass
    for hot in (False, True):
        with closing(sqlite3.connect(root / "store" / DATABASE)) as db:
            if hot:
                # Commits only to WAL, so the classifier must read past the main DB.
                db.execute("PRAGMA wal_autocheckpoint=0")
                if modeb:
                    db.execute("""INSERT INTO state_meta VALUES('generation','counters','{"v":1,"task_max":42}')""")
                else:
                    db.execute("UPDATE state_meta SET install_epoch=42")
                db.commit()
                assert (root / "store" / f"{DATABASE}-wal").stat().st_size
            before = tree(root)
            classified = classify_root(root)
            assert classified.generation_format == generation, classified.reason
            if hot:
                if modeb:
                    assert read_snapshot(root, lambda d: read_meta(d, "generation", "counters"),
                                         private=True)["task_max"] == 42
                else:
                    assert classified.install_epoch == 42
            assert tree(root) == before


def test_readonly_refuses_hot_rollback_journal_and_reacquires_the_shared_lock(tmp_path, monkeypatch):
    from chancery.state import readonly

    root = tmp_path / "rollback-db"
    (root / "store").mkdir(parents=True)
    path = root / "store" / DATABASE
    with closing(sqlite3.connect(path)) as db, db:
        assert db.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
        db.execute("CREATE TABLE value(n)")
        db.execute("INSERT INTO value VALUES(42)")
    journal = path.with_name(path.name + "-journal")
    journal.write_bytes(bytes.fromhex("d9d505f920a163d7") + bytes(1016))
    before = tree(root)
    read = lambda db: db.execute("SELECT n FROM value").fetchone()[0]
    with pytest.raises(StateError, match="hot rollback journal"):
        read_snapshot(root, read, require_wal=False)
    assert tree(root) == before

    journal.write_bytes(bytes(1024))  # A cold PERSIST-style sidecar is safe to inspect.
    locks = []
    lockf = readonly.fcntl.lockf

    def lock(*args):
        locks.append(args[1:])
        return lockf(*args)

    queries = []

    def retry_once(db):
        queries.append(read(db))
        if len(queries) == 1:
            stamp = path.stat()
            os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns + 1_000_000))
        return queries[-1]

    monkeypatch.setattr(readonly.fcntl, "lockf", lock)
    assert read_snapshot(root, retry_once, require_wal=False) == 42
    assert queries == [42, 42] and len(locks) == 2
    assert all(args[-2:] == (1, readonly._SQLITE_SHARED_FIRST) for args in locks)


def test_refuses_cross_generation_unknown_and_marker(tmp_path, capsys):
    root = tmp_path / "root"
    assert cli(capsys, "state", "init", "--state-dir", root, "--state-generation", "mode-b/1")["generation_format"] == "mode-b/1"
    before = tree(root)
    with pytest.raises(StateError, match="Cross-generation"):
        open_state(root, requested="root-v0.2.6")
    assert tree(root) == before
    assert cli(capsys, "setup", "--state-dir", root, "--state-generation", "root-v0.2.6", code=1)["failures"]
    unknown = tmp_path / "unknown"
    _ensure_dir(unknown)
    (unknown / "unrelated").write_bytes(b"x")
    assert classify_root(unknown).kind == "abnormal"
    assert "Unrecognized" in cli(capsys, "serve", "--state-dir", unknown, code=1)
    assert tree(unknown) == {"unrelated": digest(b"x")}
    with closing(sqlite3.connect(root / "store" / DATABASE)) as db, db:
        db.execute("PRAGMA application_id=0x43484E43")
        db.execute("PRAGMA user_version=4")
    assert classify_root(root).kind == "abnormal"
    marker = root / "maintenance.json"
    marker.touch(mode=0o600)
    with pytest.raises(StateError, match="maintenance"):
        open_state(root)


def permission_document(ref, conn="native-connection", session="native-session"):
    identity = {"task_id": ref.task_id, "operation_id": ref.operation_id, "turn_id": ref.turn_id,
                "connection_id": conn, "session_id": session}
    path = f"native/{ref.task_id}/00000000.jsonl.gz"
    binding = {**identity, "request_id": "permission-one", "tool_call_id": "tool",
               "native_request_id": 5, "request_native_record_ref": f"{path}:1"}
    params = {"sessionId": session, "toolCall": {"toolCallId": "tool"}, "options": []}
    request = {**identity, "observed_sequence": 1, "native_record_ref": binding["request_native_record_ref"],
               "origin": "native_callback", "kind": "permission", "method": "session/request_permission",
               "native_request_id": 5, "request_id": binding["request_id"], "params": params}
    return {"representation": "raw_updates", "binding": binding, "request": request, "updates": [],
            "update_count": 0, "first_ref": None, "last_ref": None}


def fixture_modeb(root, external):
    raw = b"native log range"
    (external / "turn.log").write_bytes(raw)
    with open_state(root, requested="mode-b/1") as state:
        op = state.admission_store.reserve(ReserveRequest(AdmissionKey("kimi", "dispatch", KEY, digest(PROMPT), 1),
                                                          "workspace", "project", PROMPT)).ref
        with state.leases.try_acquire("task", op.task_id, owner_id="owner") as lease:
            native = NativeBinding("home", "native-session", "native-connection", 1, 1, 7)
            with state.write() as tx:
                tx.claim_owner(op.task_id, 0, lease=lease)
                ref = tx.bind_turn(op, native, {}, lease=lease)
                doc = permission_document(ref)
                frame = {"jsonrpc": "2.0", "method": doc["request"]["method"], "id": 5,
                         "params": doc["request"]["params"]}
                tx.record_interaction(ref, part="request", body=json.dumps(frame).encode(), seq=1, generation=1,
                                      conn=native.connection_id, request_id="permission-one", method=frame["method"], rpc=5)
                snapshot = tx.freeze_review(ref, "permission-one", doc, generation=1, latest_frontier=1)
                tx.record_turn_summary(ref, native, through_seq=1, transcript={
                    "format": "summary-v1", "turn_id": ref.turn_id, "through_seq": 1, "entries": [],
                    "source_refs": [{"provider": "kimi", "root_alias": "native", "relative_path": "turn.log",
                                     "byte_offset": 0, "byte_length": len(raw), "range_sha256": digest(raw)}],
                }, progress={})
                tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "native"}), answer=ANSWER)
                tx.apply_usage(UsageUnit("stream", "unit", "unit", "native", "settled", 1,
                                         {"input": 80, "output": 25, "total": 105}, ref=ref))
        return ref, snapshot, state.generation


def assert_answer(root, ref):
    answer = []
    with open_state(root) as state:
        offset = 0
        while True:
            page = state.read_answer_page(ref, offset, 8000, digest(ANSWER))
            answer.append(page.text)
            offset = page.next_offset
            if page.eof:
                break
        assert "".join(answer) == ANSWER
        assert page.snapshot_sha256 == digest(ANSWER)
        return state.generation


def test_backup_verify_restore_degrades_only_external_and_compact(tmp_path, capsys):
    root, external = tmp_path / "root", tmp_path / "external"
    external.mkdir()
    ref, review, identity = fixture_modeb(root, external)
    native = ("--native-root", f"native={external}")
    before = tree(root)
    result = cli(capsys, "state", "backup", "--state-dir", root, *native)
    assert tree(root) == before
    assert result["external_native"]["status"] == "verified"
    archive = result["backup"]
    manifest = read_archive(Path(archive))
    assert manifest["generation_format"] == "mode-b/1"
    assert manifest["schema_digest"] == identity.schema_digest
    assert manifest["cut"]["task_max"] == 1
    assert len(manifest["orchestration_required"]) == 3
    assert all(row["included"] is False for row in manifest["external_native"])
    assert cli(capsys, "state", "verify", "--backup", archive, *native)["orchestration"]["status"] == "verified"
    (external / "turn.log").unlink()
    verified = cli(capsys, "state", "verify", "--backup", archive, *native)
    assert verified["external_native"]["references"][0]["availability"] == "missing"

    target = tmp_path / "restored"
    restored = cli(capsys, "state", "restore", "--state-dir", target, "--backup", archive, *native)
    assert restored["external_native"]["status"] == "degraded"
    snapshot = target / "store" / review.file_rel
    assert snapshot.read_bytes() == (root / "store" / review.file_rel).read_bytes()
    fetched = tmp_path / "fetched.json"
    assert cli(capsys, "permission", "fetch", "--snapshot-file", snapshot, "--output", fetched,
               "--task-id", ref.task_id, "--request-id", review.request_id,
               "--expected-source-sha256", review.source_sha)["ok"]
    assert fetched.read_bytes() == snapshot.read_bytes()
    epoch = assert_answer(target, ref).install_epoch
    assert epoch == identity.install_epoch + 1
    with open_state(target) as state, state.read() as db:
        assert tuple(db.execute("SELECT owner_id,owner_epoch FROM task").fetchone()) == (None, 2)
    compacted = cli(capsys, "state", "compact", "--state-dir", target, *native)
    assert compacted["status"] == "compacted"
    assert Path(compacted["previous_state_backup"]).is_file()
    assert assert_answer(target, ref).install_epoch == epoch
    assert digest(snapshot.read_bytes()) == review.source_sha


def test_restore_preserves_history_and_invalidates_both_active_and_pending_bindings(tmp_path, capsys):
    from chancery.hosts.modeb_watch import _bind

    root, target = tmp_path / "root", tmp_path / "restored"
    external = tmp_path / "native"
    external.mkdir()
    ref, _, identity = fixture_modeb(root, external)
    active = Subscription(ref, "active-audit", "conn", "kimi", "active", "session", "kimi-session")
    pending = Subscription(ref, "pending-audit", "conn", "kimi", "pending", "pending")
    with open_state(root) as state, state.write() as tx:
        for subscription in (active, pending):
            tx.insert_call_audit(AuditCall(subscription.origin, "conn", "dispatch", ref=ref))
            ticket = state.notification_store.subscribe(tx, subscription)
            tx.publish_call_audit(subscription.origin, {"v": 1, "flushed": True, "bytes_written": 20, "frame_bytes": 20})
            if subscription == pending:
                pending_ticket = ticket
        original = [tuple(row) for row in tx._db.execute("SELECT * FROM delivery ORDER BY id")]
    backup = cli(capsys, "state", "backup", "--state-dir", root)["backup"]
    cli(capsys, "state", "restore", "--state-dir", target, "--backup", backup)
    with open_state(target) as state:
        assert state.generation.install_epoch == identity.install_epoch + 1
        with state.read() as db:
            assert [tuple(row) for row in db.execute("SELECT * FROM delivery ORDER BY id")] == original
            states = {row[0]: (row[1], json.loads(row[2])["install_epoch"]) for row in db.execute(
                "SELECT level,state,binding FROM subscription")}
            assert states == {key: ("paused", identity.install_epoch) for key in ("session", "pending")}
        assert _bind(state, pending_ticket, "", {"KIMI_CODE_SESSION_ID": "kimi-session"}) is None
        with pytest.raises(ModeBError, match="installation epoch"), state.write() as tx:
            state.notification_store.subscribe(tx, Subscription(
                ref, pending.origin, pending.conn, pending.host, pending.recipient_key, "session", "kimi-session",
                ticket=pending_ticket,
            ))


@pytest.mark.parametrize("command,role", [("backup", "Mode B snapshot and checkpoint"), ("compact", "Mode B VACUUM output and WAL")])
def test_modeb_maintenance_preflights_storage_before_creating_its_copy(tmp_path, capsys, monkeypatch, command, role):
    root = tmp_path / "root"
    with open_state(root, requested="mode-b/1"):
        pass
    before = tree(root)
    db_bytes = (root / "store" / DATABASE).stat().st_size
    original = maintenance._space
    estimates = {}

    def space(allocations, total):
        estimates.update({name: amount for name, _, amount in allocations})
        if role in {name for name, _, _ in allocations}:
            with monkeypatch.context() as patch:
                patch.setattr(maintenance.shutil, "disk_usage", lambda _: SimpleNamespace(free=0))
                return original(allocations, total)
        return original(allocations, total)

    monkeypatch.setattr(maintenance, "_space", space)
    assert "Insufficient disk space" in cli(capsys, "state", command, "--state-dir", root, code=1)
    assert estimates["Mode B snapshot and checkpoint"] >= db_bytes
    assert estimates["Mode B backup archive"] >= db_bytes
    if command == "compact":
        assert estimates["Mode B compact staging"] >= db_bytes
        assert estimates["Mode B VACUUM output and WAL"] >= db_bytes
        assert estimates["Mode B SQLite temporary files"] >= db_bytes
    assert tree(root) == before


@pytest.mark.parametrize("when", ["old_move", "new_move", "installed"])
def test_recover_after_interrupted_install(tmp_path, monkeypatch, capsys, when):
    root, external = tmp_path / "root", tmp_path / "external"
    external.mkdir()
    ref, _, _ = fixture_modeb(root, external)
    original_rename = maintenance._rename
    original_mark = maintenance._mark

    def interrupt_after_rename(root_path, previous, following):
        original_rename(root_path, previous, following)
        if (when == "old_move" and previous == root_path / "store"
                or when == "new_move" and following == root_path / "store"):
            raise OSError("interrupted at rename")

    def interrupt_after_mark(root_path, marker):
        original_mark(root_path, marker)
        if when == "installed" and marker["phase"] == "installed":
            raise OSError("interrupted after installed marker")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_rename", interrupt_after_rename)
        patch.setattr(maintenance, "_mark", interrupt_after_mark)
        assert "interrupted" in cli(capsys, "state", "compact", "--state-dir", root, code=1)
    assert classify_root(root).kind == "abnormal"
    interrupted = tree(root)
    with pytest.raises(StateError, match="maintenance"):
        open_state(root)
    assert tree(root) == interrupted
    recovered = cli(capsys, "state", "recover", "--state-dir", root)
    assert recovered["status"] == "prepared_state_installed"
    assert not (root / "maintenance.json").exists()
    assert_answer(root, ref)


_STOP_DURING_STAGING = """
import os
import sys
from chancery.cli import main
from chancery.state import maintenance

ensure = maintenance._ensure_dir
def interrupted(path):
    ensure(path)
    if path.name.startswith('.maintenance-') and path.suffix == '.new':
        os._exit(73)

maintenance._ensure_dir = interrupted
sys.exit(main(sys.argv[1:]))
"""


@pytest.mark.parametrize("command", ["compact", "restore", "cold-restore", "migrate"])
def test_stage_creation_has_a_recoverable_marker_even_after_process_exit(tmp_path, capsys, command):
    source, target, external = tmp_path / "root", tmp_path / "target", tmp_path / "native"
    external.mkdir()
    if command == "migrate":
        ref, _, _ = old_root(source)
        args = ("state", "migrate", "--state-dir", source, "--target-state-dir", target,
                "--target-generation", "mode-b/1")
    else:
        ref, _, identity = fixture_modeb(source, external)
        if command != "cold-restore":
            target = source
        if command == "compact":
            args = ("state", "compact", "--state-dir", target)
        else:
            archive = cli(capsys, "state", "backup", "--state-dir", source)["backup"]
            args = ("state", "restore", "--state-dir", target, "--backup", archive)
    child = subprocess.run([sys.executable, "-c", _STOP_DURING_STAGING, *map(str, args)],
                           capture_output=True, text=True, timeout=15)
    assert child.returncode == 73, child.stderr
    marker = json.loads((target / "maintenance.json").read_text())
    assert marker["phase"] == "staging"
    assert (target / f".maintenance-{marker['token']}.new").is_dir()
    report = cli(capsys, "state", "recover", "--state-dir", target)
    assert report["status"] == "original_state_restored" and not list(target.glob(".maintenance-*"))
    assert not (target / "maintenance.json").exists()
    if target == source:
        assert assert_answer(target, ref) == identity
    else:
        assert report["generation"] is None and not (target / "store").exists()
        assert cli(capsys, *args)["status"] in ("restored", "migrated")
        assert_answer(target, ref)


def test_recover_cleans_old_unmarked_staging_and_preserves_the_original_store(tmp_path, capsys):
    root, external = tmp_path / "root", tmp_path / "native"
    external.mkdir()
    ref, _, identity = fixture_modeb(root, external)
    token = uuid4().hex
    orphan = root / f".maintenance-{token}.new"
    _ensure_dir(orphan)
    uncommitted = root / f".maintenance-{token}.marker"
    uncommitted.touch(mode=0o600)
    uncommitted.write_text('{"partial":')
    assert cli(capsys, "state", "recover", "--state-dir", root)["status"] == "original_state_restored"
    assert not orphan.exists() and not uncommitted.exists()
    assert assert_answer(root, ref) == identity


@pytest.mark.parametrize("moved", [False, True])
def test_cold_restore_can_resume_rolling_back_and_retry(tmp_path, capsys, monkeypatch, moved):
    source, target, external = tmp_path / "source", tmp_path / "restored", tmp_path / "native"
    external.mkdir()
    ref, _, _ = fixture_modeb(source, external)
    archive = cli(capsys, "state", "backup", "--state-dir", source)["backup"]
    args = ("state", "restore", "--state-dir", target, "--backup", archive)
    mark, rename = maintenance._mark, maintenance._rename

    def interrupt_before_install(root, marker):
        mark(root, marker)
        if marker["phase"] == "prepared":
            raise OSError("interrupted before installing the store")

    def interrupt_after_move(root, old, new):
        rename(root, old, new)
        if new == root / "store":
            raise OSError("interrupted after installing the store")

    with monkeypatch.context() as patch:
        if moved:
            patch.setattr(maintenance, "_rename", interrupt_after_move)
        else:
            patch.setattr(maintenance, "_mark", interrupt_before_install)
        assert "interrupted" in cli(capsys, *args, code=1)
    stage, = target.glob(".maintenance-*.new")
    (stage / "policy.toml").write_text("damaged policy")

    def interrupt_rollback(root, marker):
        mark(root, marker)
        if marker["phase"] == "rolling_back":
            raise OSError("interrupted at rollback marker")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_mark", interrupt_rollback)
        assert "rollback marker" in cli(capsys, "state", "recover", "--state-dir", target, code=1)
    assert json.loads((target / "maintenance.json").read_text())["phase"] == "rolling_back"
    assert cli(capsys, "state", "recover", "--state-dir", target) == {
        "status": "original_state_restored", "generation": None,
    }
    assert set(tree(target)) == {"locks", "locks/maintenance.lock"}
    assert cli(capsys, *args)["status"] == "restored"
    assert_answer(target, ref)


@pytest.mark.parametrize("name,type_", [("../escape", tarfile.REGTYPE), ("/escape", tarfile.REGTYPE),
                                       ("manifest.json", tarfile.REGTYPE), ("extra", tarfile.REGTYPE),
                                       ("store/state.sqlite3", tarfile.SYMTYPE)])
def test_rejects_non_manifest_archive_members(tmp_path, capsys, name, type_):
    root = tmp_path / "root"
    with open_state(root, requested="mode-b/1"):
        pass
    backup = cli(capsys, "state", "backup", "--state-dir", root)["backup"]
    invalid = tmp_path / "invalid.tar.gz"
    with tarfile.open(backup) as source, tarfile.open(invalid, "w:gz") as target:
        first = source.next()
        target.addfile(first, source.extractfile(first))
        extra = tarfile.TarInfo(name)
        extra.type = type_
        if type_ == tarfile.SYMTYPE:
            extra.linkname = "outside"
        target.addfile(extra, io.BytesIO(b""))
    invalid.chmod(0o600)
    assert "archive" in cli(capsys, "state", "verify", "--backup", invalid, code=1)


def old_root(root, *, blocked=False):
    ref = Ref("legacy-task", "legacy-operation", "legacy-turn", "kimi")
    conn, session = "native-connection", "native-session"
    with closing(State(root)) as state:
        lock = stage_task_locks(root / "locks", [ref.task_id])[ref.task_id]
        with state.write() as db:
            db.execute("""INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,owner_epoch,head_json)
                          VALUES (?,'kimi','workspace','project','{}',?,1,?)""",
                       (ref.task_id, STAMP, json.dumps({"lock_identity": lock})))
            db.execute("INSERT INTO operation VALUES(?,?,'kimi','dispatch',?,?,?,?,?,'{}')",
                       (ref.operation_id, ref.task_id, KEY, digest(PROMPT), PROMPT, digest(PROMPT), STAMP))
            db.execute("""INSERT INTO action(action_id,task_id,operation_id,kind,scope_key,attempt_no,fingerprint,
                          target_json,phase) VALUES('prompt-action',?,?,'prompt',?,1,?,'{}','confirmed')""",
                       (ref.task_id, ref.operation_id, "prompt:" + ref.operation_id, digest(PROMPT)))
            db.execute("UPDATE task SET current_operation_id=?", (ref.operation_id,))
            db.execute("""INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version,prompt_action_id)
                          VALUES('kimi',?,?,1,'prompt-action')""", (ref.task_id, ref.operation_id))
            db.execute("""INSERT INTO v026_capacity(provider,task_id,operation_id,started_at,state)
                          VALUES('kimi',?,?,?,'held')""", (ref.task_id, ref.operation_id, STAMP))
            db.execute("INSERT INTO native_session VALUES('session-key',?,'kimi','home',?,'log','{}')",
                       (ref.task_id, session))
            db.execute("INSERT INTO attachment VALUES(?,?,1,'home','session-key',?,'{}')", (conn, ref.task_id, STAMP))
            db.execute("""INSERT INTO turn VALUES(?,?,?,'session-key',?,1,'1','{}',NULL,NULL,NULL,'{}',?,?)""",
                       (ref.turn_id, ref.task_id, ref.operation_id, conn, len(ANSWER), digest(ANSWER)))
            db.execute("INSERT INTO answer_chunk VALUES(?,0,?,?)", (ref.turn_id, len(ANSWER), ANSWER))
            db.execute("""UPDATE turn SET terminal_kind='native_stop',terminal_at=?,terminal_seq=2,
                          outcome_json='{"final":true,"readable_reply":true}'""", (STAMP,))
            db.execute("""INSERT INTO call_audit VALUES('audit',1,'host-conn','1','dispatch','kimi',?,?,?,?,
                          NULL,'{}','{"status":"accepted"}')""", (ref.task_id, ref.operation_id, ref.turn_id, digest(PROMPT)))
            db.execute("INSERT INTO codex_read_frontier VALUES(1,1) ON CONFLICT DO UPDATE SET published_seq=1")
            db.execute("""INSERT INTO v026_subscription(ticket,provider,task_id,operation_id,host,recipient_key,
                host_session,host_context,bound_at,connection_id,origin_invocation_id,channel,state,binding_level,schedule_json)
                VALUES('ticket','kimi',?,?,'codex','recipient','host-session','host-context',?,'host-conn','audit',
                'event_wake','active','session','{}')""", (ref.task_id, ref.operation_id, STAMP))
            db.execute("""INSERT INTO v026_event VALUES(1,'kimi',?,?,'completed','1',?,'{}','{"final":true}')""",
                       (ref.task_id, ref.operation_id, STAMP))
            db.execute("""INSERT INTO v026_delivery VALUES('notice','ticket',1,'kimi',?,?,'pending',NULL,NULL,NULL)""",
                       (ref.task_id, ref.operation_id))
            db.execute("INSERT INTO usage_stream VALUES(1,'kimi-wire','kimi','scope','session-key',NULL,NULL,NULL)")
            db.execute("""INSERT INTO usage_turn_binding VALUES(1,'kimi','session-key','7','1',?,?,?,'{"native":[]}')""",
                       (ref.task_id, ref.operation_id, ref.turn_id))
            db.execute("""INSERT INTO usage_record VALUES(1,1,'native-unit','kimi',?,?,?,'7','1','model',?,'native','{}',
                          '{}','{"input":80,"output":25,"total":105}','settled','{}')""",
                       (ref.task_id, ref.operation_id, ref.turn_id, STAMP))
        doc = permission_document(ref, conn, session)
        frame = {"jsonrpc": "2.0", "method": doc["request"]["method"], "id": 5, "params": doc["request"]["params"]}
        wire = json.dumps(frame, ensure_ascii=False, indent=1)
        member = Journal(state, ref.task_id).append([{
            "seq": 1, "origin": "acp", "direction": "in", "connection_id": conn, "time_utc": STAMP,
            "operation_id": ref.operation_id, "turn_id": ref.turn_id, "raw": wire.encode(), "well_formed": True,
        }])
        with state.write() as db:
            member.install(db)
            db.execute("""INSERT INTO native_event VALUES (?,1,1,0,?,?,?,'acp','in','5',?,'interaction_request')""",
                       (ref.task_id, conn, ref.operation_id, ref.turn_id, STAMP))
            review = {"native_record_ref": {"seq": 1}, "tool_call_id": "tool"}
            db.execute("INSERT INTO interaction VALUES('permission-one',?,?,?,'5',?,1,?,?)",
                       (ref.task_id, ref.operation_id, ref.turn_id, frame["method"], json.dumps(review),
                        "pending" if blocked else "replied"))
            snapshot = retain(state.store, doc)
            db.execute("INSERT INTO permission_snapshot VALUES('permission-one',?,?,?,?,?,?,?)", snapshot)
            if blocked:
                db.execute("UPDATE action SET phase='unknown'")
                db.execute("CREATE TABLE unknown_migration_table(secret TEXT)")
        return ref, snapshot[1], wire.encode()


def test_migration_dry_run_apply_and_readback(tmp_path, capsys, monkeypatch):
    from chancery.state import modeb_migration
    from chancery.state.modeb_audit import ModeBAuditLog

    source, target = tmp_path / "legacy", tmp_path / "candidate"
    ref, permission, wire = old_root(source)
    with closing(State(source)) as state, state.write() as db:
        db.execute("""INSERT INTO call_audit VALUES('read-failure',2,'host-conn','2','result','kimi',?,?,?,NULL,NULL,
             '{}',?)""", (ref.task_id, ref.operation_id, ref.turn_id, json.dumps({
                 "is_error": True, "received_at": STAMP, "error": {"code": "source_unavailable"},
             })))
        db.execute("""INSERT INTO call_audit VALUES('older-failure',3,'host-conn','3','status','dsh',NULL,NULL,NULL,
             NULL,NULL,'{}','{"audit_failure_at_ns":42,"audit_errors":[{"stage":"stdout","code":"failed"}]}')""")
        db.execute("""INSERT INTO host_subscription VALUES('legacy-shadow','codex','host-session','audit',?, ?,
                      '{"notification_ticket":"ticket"}')""", (ref.task_id, ref.operation_id))
        db.execute("""INSERT INTO host_event VALUES('legacy-shadow','completed','1','{}','{"event":"completed"}',NULL,NULL)""")
    baseline = tree(source)
    sealed = []
    checkpoint = modeb_migration.modeb_checkpoint

    def seal(path):
        sealed.append(path)
        checkpoint(path)

    monkeypatch.setattr(modeb_migration, "modeb_checkpoint", seal)
    args = ("state", "migrate", "--state-dir", source, "--target-state-dir", target, "--target-generation", "mode-b/1")
    preview = cli(capsys, *args, "--dry-run")
    assert preview["status"] == "planned", preview
    assert not target.exists()
    assert tree(source) == baseline
    assert {"task", "permission_snapshot", "usage_record", "call_audit"} <= {
        row["name"] for row in preview["objects"] if row["disposition"] == "mapped"}
    report = cli(capsys, *args, "--approve", preview["approval_sha256"])
    assert report["status"] == "migrated"
    assert len(sealed) == 2 and all(path.parent.parent.name == "candidate" for path in sealed)
    status = cli(capsys, "state", "cutover-status", "--state-dir", target)
    assert status["cut_id"] == report["cut_id"] and status["pending_deliveries"] == 1
    blocked = cli(capsys, "state", "activate", "--state-dir", target, "--cut-id", report["cut_id"], code=1)
    assert blocked["status"] == "paused" and "legacy deliveries" in blocked["error"]
    assert report["verified"] == {"lock_files": 2, "usage_bin_files": 0,
                                   "unconsumed_deliveries": [{"notification_id": "notice", "state": "pending", "ticket": "ticket"}]}
    assert tree(source) == baseline
    assert classify_root(target).root_id != classify_root(source).root_id
    assert (target / "store" / "permissions").is_dir()
    assert (target / "store" / "pending-host").is_dir()
    assert (target / "store" / permission).read_bytes() == (source / "store" / permission).read_bytes()
    assert_answer(target, ref)
    with open_state(target) as state, state.read() as db:
        replay = state.admission_store.replay(AdmissionKey("kimi", "dispatch", KEY, digest(PROMPT), 1), db=db)
        assert replay.ref == ref
        assert db.execute("SELECT body FROM interaction WHERE part='request'").fetchone()[0] == wire
        assert json.loads(db.execute("SELECT parts FROM usage_ledger WHERE kind='unit'").fetchone()[0]) == {
            "input": 80, "output": 25, "total": 105,
        }
        assert read_meta(db, "host", "read-frontier")["published_seq"] == 1
        assert [tuple(row) for row in db.execute("SELECT ticket FROM subscription")] == [("ticket",)]
        assert [tuple(row) for row in db.execute("SELECT notification_id FROM delivery WHERE sub IS NOT NULL")] == [("notice",)]
        assert read_meta(db, "host", "last-failure/kimi")["invocation_id"] == "read-failure"
        assert read_meta(db, "host", "last-failure/dsh")["invocation_id"] == "older-failure"
        log = ModeBAuditLog(state)
        failure = log.page(None, None, 3)["latest_audit_failure"]
        assert failure["invocation_id"] == "read-failure"
        assert failure["audit_errors"] == [{"stage": "tool", "code": "source_unavailable"}]
        assert log.page("kimi", None, 1)["records"][0]["class"] == "failure"
        assert read_meta(db, "generation", "cut")["lineage"]["root_id"] == classify_root(source).root_id
    for root in (source, target):
        before = tree(root)
        page = cli(capsys, "state", "read", "--state-dir", root, "--task-id", ref.task_id, "--turn-id", ref.turn_id)
        assert page["text"] == ANSWER[:12000]
        assert tree(root) == before


def test_migration_lists_blockers_and_leaves_source_untouched(tmp_path, capsys):
    source, target = tmp_path / "legacy", tmp_path / "candidate"
    old_root(source, blocked=True)
    before = tree(source)
    args = ("state", "migrate", "--state-dir", source, "--target-state-dir", target, "--target-generation", "mode-b/1")
    for flags in (("--dry-run",), ()):
        report = cli(capsys, *args, *flags, code=1)
        assert report["status"] == "blocked"
        assert {"unknown_schema_object", "send_unknown", "unresolved_interaction"} <= {
            row["reason"] for row in report["blocked"]}
        assert tree(source) == before
        assert not target.exists()


def test_recover_rolls_back_if_staged_candidate_is_corrupted(tmp_path, capsys, monkeypatch):
    root, external = tmp_path / "root", tmp_path / "external"
    external.mkdir()
    ref, _, identity = fixture_modeb(root, external)
    original = maintenance._rename

    def interrupt(root_path, previous, following):
        original(root_path, previous, following)
        if previous == root_path / "store":
            raise OSError("interrupted after retiring store")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_rename", interrupt)
        assert "interrupted" in cli(capsys, "state", "compact", "--state-dir", root, code=1)
    stage, = root.glob(".maintenance-*.new")
    (stage / "store" / DATABASE).write_bytes(b"corrupted stage")
    report = cli(capsys, "state", "recover", "--state-dir", root)
    assert report["status"] == "original_state_restored"
    assert assert_answer(root, ref) == identity
    assert not (root / "maintenance.json").exists()


def test_migration_reads_committed_wal_without_source_checkpoint(tmp_path, capsys):
    source, target = tmp_path / "legacy", tmp_path / "candidate"
    old_root(source)
    with closing(sqlite3.connect(source / "store" / DATABASE)) as writer:
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("UPDATE task SET revision=42")
        writer.commit()
        baseline = tree(source)
        assert baseline[f"store/{DATABASE}-wal"] != digest(b"")
        args = ("state", "migrate", "--state-dir", source, "--target-state-dir", target, "--target-generation", "mode-b/1")
        assert cli(capsys, *args, "--dry-run")["target_cut"]["task_revision"] == 42
        assert tree(source) == baseline
        assert cli(capsys, *args)["target_cut"]["task_revision"] == 42
        assert tree(source) == baseline


def test_codex_migration_and_cross_provider_identity_collision(tmp_path, capsys):
    from chancery.state.codex_records import insert_record

    source, target = tmp_path / "legacy", tmp_path / "candidate"
    acp, _, _ = old_root(source)
    codex = Ref("codex-task", "codex-operation", "codex-turn", "codex")
    thread = "10000000-0000-4000-8000-000000000000"
    with closing(State(source)) as state:
        lock = stage_task_locks(source / "locks", [codex.task_id])[codex.task_id]
        with state.write() as db:
            db.execute("""INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,
                legacy_seq,owner_epoch,head_json) VALUES(?,'codex','workspace','project','{}',?,1,1,?)""",
                       (codex.task_id, STAMP, json.dumps({"lock_identity": lock})))
            db.execute("""INSERT INTO codex_operation(operation_id,task_id,provider,kind,request_key,fingerprint,
                prompt_text,prompt_sha256,accepted_at,outcome_json,prompt_context) VALUES(?,?,'codex','dispatch',
                ?,?,?,?,?,'{}','context')""",
                       (codex.operation_id, codex.task_id, KEY, digest(PROMPT), PROMPT, digest(PROMPT), STAMP))
            db.execute("""INSERT INTO codex_action(action_id,task_id,operation_id,kind,scope_key,attempt_no,
                fingerprint,target_json,phase) VALUES('codex-prompt',?,?,'prompt',?,1,?,'{}','confirmed')""",
                       (codex.task_id, codex.operation_id, "prompt:" + codex.operation_id, digest(PROMPT)))
            db.execute("UPDATE codex_task SET current_operation_id=?", (codex.operation_id,))
            db.execute("INSERT INTO codex_connection VALUES('conn',?,1,?)", (codex.task_id, STAMP))
            payload = json.dumps({"thread_id": thread}).encode()
            evidence = insert_record(db, (codex.task_id, codex.operation_id, None, "conn", 1, None, None),
                                     "observer", "thread_bound", STAMP, payload, len(payload), digest(payload), digest(payload))
            db.execute("INSERT INTO codex_callee_thread VALUES(?,?,?)", (thread, codex.task_id, evidence))
            db.execute("""INSERT INTO codex_task_turn VALUES(?,?,?,?,'native-turn','client','conn',1,'1','{}',
                         'native_stop',?,1,'{"final":false,"stop_reason":"completed"}',?,?)""",
                       (codex.turn_id, codex.task_id, codex.operation_id, thread, STAMP, len(ANSWER), digest(ANSWER)))
            db.execute("INSERT INTO codex_answer_chunk VALUES(?,0,?,?)", (codex.turn_id, len(ANSWER), ANSWER))
    baseline = tree(source)
    args = ("state", "migrate", "--state-dir", source, "--target-state-dir", target, "--target-generation", "mode-b/1")
    report = cli(capsys, *args)
    assert report["target_cut"]["task_max"] == 2
    assert assert_answer(target, codex).install_epoch == 1
    assert tree(source) == baseline
    with closing(State(source)) as state, state.write() as db:
        db.execute("""INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,
            legacy_seq,owner_epoch,head_json) VALUES(?,'codex','workspace','project','{}',?,2,0,'{}')""", (acp.task_id, STAMP))
    next_target = tmp_path / "collision"
    blocked = cli(capsys, "state", "migrate", "--state-dir", source, "--target-state-dir", next_target,
                  "--target-generation", "mode-b/1", "--dry-run", code=1)
    assert any(row["reason"] == "cross_provider_id_conflict" and row["id"] == acp.task_id for row in blocked["blocked"])
    assert not next_target.exists()
