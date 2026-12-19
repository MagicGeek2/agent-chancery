"""Exercise mode-b/2 maintenance, interrupted replacement and read-only refusal."""

from contextlib import closing
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
import tarfile
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.cli import main
from chancery.state import DATABASE, StateError, _ensure_dir
from chancery.state.archive import read_archive
from chancery.state.classify import classify_root
from chancery.state.generation import open_state
from chancery.state import maintenance
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import (
    AdmissionKey, AuditCall, ModeBError, NativeBinding, ReserveRequest, Subscription, TerminalEvidence, UsageUnit,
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


def test_classifies_cold_and_hot_without_source_writes(tmp_path):
    root = tmp_path / "root"
    generation = "mode-b/2"
    with closing(open_state(root)):
        pass
    for hot in (False, True):
        with closing(sqlite3.connect(root / "store" / DATABASE)) as db:
            if hot:
                # Commits only to WAL, so the classifier must read past the main DB.
                db.execute("PRAGMA wal_autocheckpoint=0")
                db.execute("""INSERT INTO state_meta VALUES('generation','counters','{"v":1,"task_max":42}')""")
                db.commit()
                assert (root / "store" / f"{DATABASE}-wal").stat().st_size
            before = tree(root)
            classified = classify_root(root)
            assert classified.generation_format == generation, classified.reason
            if hot:
                assert read_snapshot(root, lambda d: read_meta(d, "generation", "counters"),
                                     private=True)["task_max"] == 42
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
    assert cli(capsys, "state", "init", "--state-dir", root)["generation_format"] == "mode-b/2"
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
    with open_state(root) as state:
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
    assert manifest["generation_format"] == "mode-b/2"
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
    with open_state(root):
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


@pytest.mark.parametrize("command", ["compact", "restore", "cold-restore"])
def test_stage_creation_has_a_recoverable_marker_even_after_process_exit(tmp_path, capsys, command):
    source, target, external = tmp_path / "root", tmp_path / "target", tmp_path / "native"
    external.mkdir()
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
        assert cli(capsys, *args)["status"] == "restored"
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
    with open_state(root):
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


def v1_fixture(root):
    """Populate via the public stores, then export all rows into the frozen v1 DDL."""
    from chancery.state.modeb_schema import V1_DDL, ensure_additive_indexes, v1_schema_digest

    native = root.parent / "native"
    native.mkdir()
    ref, snapshot, identity = fixture_modeb(root, native)
    with open_state(root) as state, state.write() as tx:
        tx.insert_call_audit(AuditCall("audit", "conn", "dispatch", ref=ref))
        state.notification_store.subscribe(tx, Subscription(ref, "audit", "conn", "kimi", "user", "session", "s"))
        tx.publish_call_audit("audit", {"v": 1, "flushed": True, "bytes_written": 20, "frame_bytes": 20})
        tx.put_meta("policy", "override/" + "a" * 32, {
            "v": 1, "kind": "deny", "provider": "kimi", "created_us": 1, "expires_us": 2**55,
        })
        tx.put_meta("host", "read-frontier", {"v": 1, "install_epoch": 1, "published_seq": 1})
    policy = b'schema = 1\n[permissions.agy]\ndefault = "native"\n'
    (root / "policy.toml").write_bytes(policy)
    catalog = b'schema = "agent-chancery-model-catalog/v1"\nversion = "fixture"\n'
    prices = json.dumps({"schema": "agent-chancery-price-table/v1", "version": "fixture",
                         "retrieved_on": "2026-01-01", "sources": {"fixture": "https://example.com"}, "rates": []})
    for name, data in (("model-catalog.toml", catalog), ("pricing-override.json", prices.encode())):
        (root / name).touch(mode=0o600)
        (root / name).write_bytes(data)
    database = root / "store" / DATABASE
    original = root.parent / "original.sqlite3"
    database.rename(original)
    database.touch(mode=0o600)
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA application_id=0x43484D42")
        db.execute("PRAGMA user_version=1")
        db.executescript(V1_DDL)
        ensure_additive_indexes(db)
        db.execute("ATTACH DATABASE ? AS src", (str(original),))
        for name, in db.execute("SELECT name FROM main.sqlite_schema WHERE type='table'").fetchall():
            db.execute(f"INSERT INTO main.{name} SELECT * FROM src.{name}")
        assert v1_schema_digest() == "d99bc50016f91acef081233c26ecde1e0c5a85f49af00ba0f8479ab81e417d98"
        db.execute("""UPDATE state_meta SET value=json_set(value,'$.format','mode-b/1','$.schema_digest',?)
                      WHERE ns='generation' AND k='identity'""", (v1_schema_digest(),))
        db.execute("""UPDATE state_meta SET value=json_set(value,'$.revision',?,'$.sha256',?)
                      WHERE ns='policy' AND k='current'""", (digest(policy), digest(policy)))
        db.execute("""INSERT INTO action(action_id,task,op,kind,scope_key,fingerprint,phase,attempt,epoch,intent)
                      SELECT 'a',task,id,'prompt','prompt:'||id,zeroblob(32),'confirmed',1,1,'{}' FROM operation""")
    return ref, snapshot, identity


def logical_rows(root):
    with closing(sqlite3.connect((root / "store" / DATABASE).as_uri() + "?immutable=1", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
        tables = [name for name, in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")]
        rows = {name: db.execute(f"SELECT * FROM {name} ORDER BY 1,2").fetchall() for name in tables}
        assert len(rows) == 12 and all(rows.values()), {name: len(items) for name, items in rows.items()}
        return rows


def test_upgrade_v1_preserves_full_history_and_external_backup(tmp_path, capsys):
    import fcntl
    from chancery.state import STATE_IN_USE
    from chancery.state.modeb_schema import schema_digest, validate_modeb_schema

    root, directory = tmp_path / "root", tmp_path / "backups"
    ref, snapshot, identity = v1_fixture(root)
    before = tree(root)
    rows = logical_rows(root)
    classified = classify_root(root)
    assert classified.kind == "mode-b/1" and "state upgrade" in classified.reason
    with pytest.raises(StateError, match="state upgrade"):
        open_state(root)
    for args in (("policy", "show"), ("control",), ("close", ref.task_id), ("ps",), ("state", "compact"), ("serve",),
                 ("state", "read", "--task-id", ref.task_id, "--turn-id", ref.turn_id)):
        assert "state upgrade" in cli(capsys, *args, "--state-dir", root, code=1)
    upgrade = ("state", "upgrade", "--state-dir", root, "--backup-dir", directory)
    with (root / "locks/maintenance.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        assert STATE_IN_USE in cli(capsys, *upgrade, code=1)
    assert tree(root) == before and not directory.exists()
    result = cli(capsys, *upgrade)
    assert result["status"] == "upgraded" and result["generation_format"] == "mode-b/2"
    archive = Path(result["previous_state_backup"])
    assert archive.parent == directory
    extracted = tmp_path / "copy"
    _ensure_dir(extracted)
    manifest = read_archive(archive, extracted)
    assert manifest["generation_format"] == "mode-b/1" and logical_rows(extracted) == rows
    assert cli(capsys, "state", "verify", "--backup", archive)["status"] == "verified"
    assert "mode-b/1" in cli(capsys, "state", "restore", "--backup", archive, "--state-dir", root, code=1)
    config = Path(result["previous_config_backup"])
    assert config.parent == directory
    for name in ("model-catalog.toml", "pricing-override.json"):
        assert digest((root / name).read_bytes()) == digest((config / name).read_bytes()) == before[name]
    for name in ("policy.toml", "store/" + snapshot.file_rel):
        assert digest((root / name).read_bytes()) == digest((extracted / name).read_bytes()) == before[name]
    after = logical_rows(root)
    for items in (rows, after):
        items["state_meta"] = [row for row in items["state_meta"]
                               if row[:2] not in (("generation", "identity"), ("host", "read-frontier"))]
    assert after == rows
    from chancery.policy.store import inspect_policy

    _, policy = inspect_policy(root)
    assert policy.revision == before["policy.toml"]
    assert policy.document.permissions["grok"].allowed == ("workspace-write",)
    current = assert_answer(root, ref)
    assert current.root_id == identity.root_id and current.state_root_id == identity.state_root_id
    assert current.install_epoch == identity.install_epoch + 1 and current.schema_digest == schema_digest()
    stable = tree(root), tree(directory)
    assert cli(capsys, *upgrade) == {"status": "already_current", "generation_format": "mode-b/2"}
    assert (tree(root), tree(directory)) == stable
    with open_state(root) as state:
        assert STATE_IN_USE in cli(capsys, *upgrade, code=1)
        op = state.admission_store.reserve(ReserveRequest(
            AdmissionKey("grok", "dispatch", "new", digest(PROMPT), 1), "workspace", "project", PROMPT)).ref
        with state.write() as tx:
            tx.insert_call_audit(AuditCall("new", "conn", "dispatch", ref=op))
            tx.put_meta("host", "last-failure/grok", {"invocation_id": "new"})
            assert validate_modeb_schema(tx._db) == current
            assert {row[0] for row in tx._db.execute("SELECT name FROM sqlite_schema WHERE type='index'")} >= {
                "usage_recent_time", "delegate_call_origin",
            }
            assert read_meta(tx._db, "host", "read-frontier") == {"v": 1, "install_epoch": 2, "published_seq": 1}
            assert tx._db.execute("SELECT count(*) FROM call_audit WHERE provider='grok' AND invocation_id='new'").fetchone()[0] == 1
            with pytest.raises(sqlite3.IntegrityError, match="CHECK"):
                tx._db.execute("UPDATE subscription SET host='grok'")


@pytest.mark.parametrize("corrupt", [False, True])
def test_upgrade_interrupted_after_retiring_v1(tmp_path, capsys, monkeypatch, corrupt):
    root = tmp_path / "root"
    ref, _, _ = v1_fixture(root)
    rows = logical_rows(root)
    rename = maintenance._rename

    def interrupt(parent, source, target):
        rename(parent, source, target)
        if source == root / "store":
            raise OSError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_rename", interrupt)
        assert "interrupted" in cli(capsys, "state", "upgrade", "--state-dir", root, code=1)
    if corrupt:
        stage, = root.glob(".maintenance-*.new")
        (stage / "store" / DATABASE).write_bytes(b"damaged")
    result = cli(capsys, "state", "recover", "--state-dir", root)
    assert not (root / "maintenance.json").exists()
    if corrupt:
        assert result["status"] == "original_state_restored"
        assert classify_root(root).kind == "mode-b/1" and logical_rows(root) == rows
        cli(capsys, "state", "upgrade", "--state-dir", root)
    else:
        assert result["status"] == "prepared_state_installed"
    assert_answer(root, ref)


@pytest.mark.parametrize("window", ["interrupted", "retired", "residual", "installed"])
def test_upgrade_recovers_interrupted_rollback_copy(tmp_path, capsys, monkeypatch, window):
    root = tmp_path / "root"
    _, snapshot, _ = v1_fixture(root)
    original, rows = tree(root), logical_rows(root)
    rename = maintenance._rename
    store = root / "store"

    def stop_after_switch(parent, source, target):
        rename(parent, source, target)
        if target == store:
            raise OSError("switch interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_rename", stop_after_switch)
        assert "switch interrupted" in cli(capsys, "state", "upgrade", "--state-dir", root, code=1)
    stage, = root.glob(".maintenance-*.new")
    retired, = root.glob(".maintenance-*.old")
    (store / DATABASE).write_bytes(b"damaged candidate")
    (retired / DATABASE).write_bytes(b"damaged original")
    (root / "policy.toml").write_bytes(b"damaged policy")
    stop_after = {"interrupted": store, "retired": retired, "residual": retired, "installed": stage / "rollback"}

    def stop_during_rollback(parent, source, target):
        rename(parent, source, target)
        if source == stop_after[window]:
            raise OSError("rollback interrupted")

    recover = ("state", "recover", "--state-dir", root)
    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_rename", stop_during_rollback)
        assert "rollback interrupted" in cli(capsys, *recover, code=1)
    assert json.loads((root / "maintenance.json").read_text())["phase"] == "rolling_back"
    if window in ("retired", "residual"):
        assert not store.exists() and not retired.exists() and (stage / "rollback").is_dir()
    if window == "residual":
        _ensure_dir(store)
        (store / DATABASE).touch(mode=0o600)
        (store / DATABASE).write_bytes(b"partial store")
    report = cli(capsys, *recover)
    assert report["status"] == "original_state_restored"
    assert classify_root(root).kind == "mode-b/1" and logical_rows(root) == rows
    for name in ("policy.toml", "store/" + snapshot.file_rel, "model-catalog.toml", "pricing-override.json"):
        assert digest((root / name).read_bytes()) == original[name]
    expected = {b"damaged candidate", b"damaged original"}
    if window == "residual":
        expected.add(b"partial store")
    assert {(path / DATABASE).read_bytes() for path in tmp_path.glob(".root.*")} == expected
    assert not (root / "maintenance.json").exists() and not list(root.glob(".maintenance-*"))


def test_upgrade_config_backup_enforces_private_modes_despite_umask(tmp_path):
    root = tmp_path / "root"
    v1_fixture(root)
    previous = os.umask(0o777)
    try:
        directory = Path(maintenance._upgrade_config_backup(root, tmp_path / "fixture.tar.gz"))
    finally:
        os.umask(previous)
    info = directory.lstat()
    assert stat.S_ISDIR(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o700 and info.st_uid == os.getuid()
    for name in ("model-catalog.toml", "pricing-override.json"):
        info = (directory / name).lstat()
        assert stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600
        assert info.st_uid == os.getuid() and info.st_nlink == 1
        assert (directory / name).read_bytes() == (root / name).read_bytes()


def test_upgrade_without_optional_config(tmp_path, capsys):
    root = tmp_path / "root"
    v1_fixture(root)
    for name in ("model-catalog.toml", "pricing-override.json"):
        (root / name).unlink()
    result = cli(capsys, "state", "upgrade", "--state-dir", root)
    assert result["status"] == "upgraded" and result["previous_config_backup"] is None


def test_upgrade_aborted_in_transaction_recovers_original(tmp_path, capsys):
    root = tmp_path / "root"
    v1_fixture(root)
    rows = logical_rows(root)
    child = subprocess.run([sys.executable, "-c", """
import os
import sys
from chancery.cli import main
from chancery.state import upgrade

rebuild = upgrade._rebuild
def interrupt(db, table):
    rebuild(db, table)
    assert db.in_transaction
    os._exit(73)

upgrade._rebuild = interrupt
sys.exit(main(sys.argv[1:]))
""", "state", "upgrade", "--state-dir", str(root)], capture_output=True, text=True, timeout=15)
    assert child.returncode == 73, child.stderr
    assert json.loads((root / "maintenance.json").read_text())["phase"] == "staging"
    assert cli(capsys, "state", "recover", "--state-dir", root)["status"] == "original_state_restored"
    assert classify_root(root).kind == "mode-b/1" and logical_rows(root) == rows
    assert not list(root.glob(".maintenance-*"))


@pytest.mark.parametrize("damage", [
    "DROP INDEX read_proof_seq",
    "UPDATE state_meta SET value=json_set(value,'$.schema_digest',printf('%064d',0)) WHERE k='identity'",
    "INSERT INTO state_meta VALUES('host','last-failure/grok','{\"invocation_id\":\"bogus\"}')",
])
def test_upgrade_rejects_invalid_v1_before_backup(tmp_path, capsys, damage):
    root = tmp_path / "root"
    v1_fixture(root)
    with closing(sqlite3.connect(root / "store" / DATABASE)) as db, db:
        db.execute(damage)
    before = tree(root)
    assert classify_root(root).kind == "abnormal"
    cli(capsys, "state", "upgrade", "--state-dir", root, code=1)
    assert tree(root) == before and not (tmp_path / "root-backups").exists()


def test_upgrade_keeps_commits_visible_only_in_v1_wal(tmp_path, capsys):
    root = tmp_path / "root"
    v1_fixture(root)
    database = root / "store" / DATABASE
    child = subprocess.run([sys.executable, "-c", """
import os
import sqlite3
import sys

db = sqlite3.connect(sys.argv[1])
db.execute("PRAGMA wal_autocheckpoint=0")
db.execute("INSERT INTO state_meta VALUES('generation','counters',json_object('v',1,'task_max',42))")
db.commit()
os._exit(0)
""", str(database)], capture_output=True, text=True, timeout=15)
    assert child.returncode == 0, child.stderr
    assert (database.parent / (DATABASE + "-wal")).stat().st_size > 0
    with closing(sqlite3.connect(database.as_uri() + "?immutable=1", uri=True)) as db:
        assert read_meta(db, "generation", "counters") is None
    result = cli(capsys, "state", "upgrade", "--state-dir", root)
    extracted = tmp_path / "copy"
    _ensure_dir(extracted)
    read_archive(Path(result["previous_state_backup"]), extracted)
    with closing(sqlite3.connect((extracted / "store" / DATABASE).as_uri() + "?immutable=1", uri=True)) as db:
        assert read_meta(db, "generation", "counters")["task_max"] == 42
    with open_state(root) as state, state.read() as db:
        assert read_meta(db, "generation", "counters")["task_max"] == 42
