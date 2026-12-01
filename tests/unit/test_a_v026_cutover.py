"""Verify cutover and rollback on private copies of a v0.2.5 state generation."""

from contextlib import closing, contextmanager, nullcontext
from dataclasses import replace
from datetime import UTC, datetime
import fcntl
import json
import os
import select
import shlex
import signal
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from chancery.cli import main as chancery_main
from chancery.common import digest, dumps
from chancery.native import process as native_process
from chancery.state import APPLICATION_ID, DATABASE, STATE_IN_USE, State, StateError, _ensure_dir, _open_private
from chancery.state import cutover, maintenance
from chancery.state.archive import read_archive
from chancery.state.codex_extension import LEGACY_DDL as INLINE_CODEX_DDL
from chancery.state.codex_extension import initialize as initialize_codex
from chancery.state.codex_payload import decode_payload
from chancery.state.cutover import _fence, migrate, rollback
from chancery.state.generation import _connect, create_layout, stage_task_locks
from chancery.state.maintenance import _exclusive
from chancery.state.policy_file import INITIAL_POLICY, INITIAL_POLICY_WITH_AGY, write_policy
from chancery.state.schema import DDL as LEGACY_DDL
from chancery.state.v025_extension import VERSION as INVENTORY_VERSION, initialize as initialize_inventory
from chancery.state.v026 import OperationRef
from chancery.state.v026_schema import ACTIVE_DDL, CODEX_DDL
from chancery.state.v026_store import admissions, observations
from chancery.tasks import process_recovery
from chancery.usage.schema import DDL as LEGACY_USAGE
from contract.mcp_cases import accepted, details, eventually, native_result, pages, prompt, ref, refused
from contract.v024_cases import dispatch_args
from contract.v024_codex_cases import opening
from peers.codex_frames import TURN_ID, history_steps, initialize_steps, terminal_turn, turn_steps
from peers.control import BINARIES, startup_steps
from tests.fixtures.state_programs import use_command, v025_command


AT = "2026-11-28T00:00:00Z"
IDS = ("progressed", "explicit-close", "send-unknown", "historical-unknown")
PARTIAL = "original partial answer"


def _operation(db, task, operation, phase, *, kind="dispatch"):
    db.execute("""
        INSERT INTO operation(operation_id,task_id,provider,kind,request_key,fingerprint,prompt_text,
          prompt_sha256,accepted_at,outcome_json) VALUES (?,?,'dsh',?,?,?,?,?,?,'{}')
    """, (operation, task, kind, operation, digest(operation), operation, digest(operation), AT))
    db.execute("""
        INSERT INTO action(action_id,task_id,operation_id,kind,scope_key,attempt_no,fingerprint,target_json,phase)
        VALUES (?,?,?,'prompt',?,1,?,'{}',?)
    """, ("action-" + operation, task, operation, "prompt:" + operation, digest(operation), phase))
    db.execute("UPDATE task SET current_operation_id=? WHERE task_id=?", (operation, task))


@pytest.fixture
def legacy(tmp_path):
    root = tmp_path / "legacy"
    with _exclusive(root, create=True) as lock:
        store = root / "store"
        _ensure_dir(store)
        create_layout(store)
        identities = stage_task_locks(root / "locks", IDS)
        os.close(_open_private(store / DATABASE, os.O_CREAT | os.O_RDWR))
        with closing(sqlite3.connect(store / DATABASE)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(f"BEGIN IMMEDIATE;\nPRAGMA application_id={APPLICATION_ID};\n"
                             f"PRAGMA user_version=3;\n{LEGACY_DDL}\n{LEGACY_USAGE}")
            db.execute("INSERT INTO state_meta VALUES (1,'lineage',1)")
            initialize_codex(db, "lineage", 1, os.fstat(lock))
            initialize_inventory(db)
            for identity in IDS:
                db.execute("""
                    INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
                    VALUES (?,'dsh','project','project','{}',?,?)
                """, (identity, AT, dumps({"lock_identity": identities[identity]})))
                _operation(db, identity, identity, "unknown" if identity == "historical-unknown" else "confirmed")
                if identity == "historical-unknown":
                    continue
                session, turn, connection = (prefix + identity for prefix in ("session-", "turn-", "connection-"))
                db.execute("INSERT INTO native_session VALUES (?,?,'dsh','home',?,'log','{}')", (session, identity, session))
                db.execute("INSERT INTO attachment VALUES (?,?,1,'home',?,?,'{}')", (connection, identity, session, AT))
                db.execute("""
                    INSERT INTO turn(turn_id,task_id,operation_id,session_key,connection_id,session_prompt_seq,
                      prompt_rpc_json,native_binding_json,terminal_kind,terminal_at,outcome_json,answer_characters,answer_sha256)
                    VALUES (?,?,?,?,?,1,'1','{}','native_stop',?,'{"final":true}',?,?)
                """, (turn, identity, identity, session, connection, AT, len(identity), digest(identity)))
                db.execute("INSERT INTO answer_chunk VALUES (?,0,?,?)", (turn, len(identity), identity))
            assert db.execute("PRAGMA foreign_key_check").fetchone() is None
    return root


class ReleaseProbe:
    def __init__(self, source, *, fail=False):
        self.source, self.fail, self.applied = source, fail, 0

    def plan_use(self, install, version, *, projects=()):
        return {"from": "previous", "to": version, "affected_registrations": [{"state_dir": "legacy"}]}

    def apply_use(self, plan):
        self.applied += 1
        with pytest.raises(StateError, match=STATE_IN_USE):
            State(self.source, timeout=0.025)
        if self.fail:
            raise ValueError("synthetic pointer failure")
        return {**plan, "current": plan["to"]}


def _args(tmp_path, source):
    policy = tmp_path / "approved.toml"
    policy.write_bytes(INITIAL_POLICY)
    return SimpleNamespace(state_dir=source, target_state_dir=tmp_path / "candidate", install_dir=tmp_path,
                           backup_dir=tmp_path / "backups", policy_file=policy, release="v0.2.6", dry_run=False)


def _inline_codex_root(root, version):
    with _exclusive(root, create=True) as lock:
        store = root / "store"
        _ensure_dir(store)
        create_layout(store)
        guards = stage_task_locks(root / "locks", ["task"])
        os.close(_open_private(store / DATABASE, os.O_CREAT | os.O_RDWR))
        with closing(sqlite3.connect(store / DATABASE)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode=WAL")
            schema = LEGACY_DDL + LEGACY_USAGE if version == 3 else ACTIVE_DDL.replace(CODEX_DDL, INLINE_CODEX_DDL)
            db.executescript(f"BEGIN IMMEDIATE;\nPRAGMA application_id={APPLICATION_ID};\n"
                             f"PRAGMA user_version={version};\n{schema}")
            db.execute("INSERT INTO state_meta VALUES (1,'lineage',1)")
            if version == 3:
                initialize_codex(db, "lineage", 1, os.fstat(lock))
                initialize_inventory(db)
            else:
                stat = os.fstat(lock)
                db.execute("INSERT INTO codex_extension VALUES(1,1,'lineage',1,?,?)", (stat.st_dev, stat.st_ino))
                db.execute("INSERT INTO v025_settings(singleton,version,state_root_id) VALUES(1,?,?)",
                           (INVENTORY_VERSION, "a" * 32))
            db.execute("""
                INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,legacy_seq,owner_epoch,head_json)
                VALUES('task','codex','.','.','{}',?,0,1,?)
            """, (AT, dumps({"lock_identity": guards["task"]})))
            db.execute("""
                INSERT INTO codex_operation(operation_id,task_id,provider,kind,request_key,fingerprint,prompt_text,
                    prompt_sha256,accepted_at,outcome_json)
                VALUES('op','task','codex','dispatch','key','fp','','',?,'{}')
            """, (AT,))
            db.execute("""
                INSERT INTO codex_action(action_id,task_id,operation_id,kind,scope_key,attempt_no,fingerprint,target_json,phase)
                VALUES('action','task','op','prompt','prompt:op',1,'fp','{}','confirmed')
            """)
            db.execute("UPDATE codex_task SET current_operation_id='op'")
            db.execute("INSERT INTO codex_connection VALUES('conn','task',1,?)", (AT,))
            _inline_record(db, 1, "thread_bound", {})
            db.execute("INSERT INTO codex_callee_thread VALUES('thread','task',1)")
            db.execute("""
                INSERT INTO codex_task_turn(turn_id,task_id,operation_id,thread_id,native_turn_id,client_user_message_id,
                    connection_id,session_prompt_seq,native_binding_json,terminal_kind,terminal_at,
                    outcome_json,answer_characters,answer_sha256)
                VALUES('turn','task','op','thread','native','client','conn',1,'{}','native_stop',?,
                    '{"final":false,"stop_reason":"completed"}',?,?)
            """, (AT, len(PARTIAL), digest(PARTIAL)))
            db.execute("INSERT INTO codex_answer_chunk VALUES('turn',0,?,?)", (len(PARTIAL), PARTIAL))
            assert db.execute("PRAGMA foreign_key_check").fetchone() is None
        if version == 4:
            write_policy(root, INITIAL_POLICY)
    return root


def _inline_record(db, event_id, kind, event, turn_id=None):
    payload = dumps(event, sort_keys=True)
    sha = digest(payload)
    db.execute("""
        INSERT INTO codex_evidence(event_id,task_id,operation_id,turn_id,connection_id,owner_epoch,category,
            kind,recorded_at,payload,bytes,sha256,event_sha256)
        VALUES(?,'task','op',?,'conn',1,'native_event',?,?,?,?,?,?)
    """, (event_id, turn_id, kind, AT, payload.encode(), len(payload.encode()), sha, sha))


def _read_args(root, section):
    return SimpleNamespace(state_dir=root, task_id="task", turn_id="turn", section=section,
                           offset=0, limit=16000, snapshot_sha256=None)


@pytest.mark.parametrize("version", [3, 4])
def test_cut_restores_its_source_layout_and_reads_partial_codex_answer(tmp_path, version):
    root = _inline_codex_root(tmp_path / "inline", version)
    args = _args(tmp_path, root)
    if version == 4:
        write_policy(root, INITIAL_POLICY_WITH_AGY)
        args.policy_file.write_bytes(INITIAL_POLICY_WITH_AGY)
        with _connect(root / "store") as db, db:
            db.execute("INSERT INTO v026_cutover VALUES(1,'earlier-cut',?)", ("a" * 64,))
    cut = {}
    migrate(args, cut, ReleaseProbe(root))
    candidate = args.target_state_dir
    with _connect(candidate / "store") as db, db:
        assert tuple(db.execute("SELECT cut_id,pre_cut_sha256 FROM v026_cutover").fetchone()) == (
            cut["cut_id"], cut["backup"]["sha256"],
        )
        db.execute("UPDATE codex_action SET receipt_json='{\"source\":\"post-cut\"}'")
    args.state_dir, args.target_state_dir = candidate, tmp_path / "restored"
    args.pre_cut_backup = cut["backup"]["path"]
    args.release = "v0.2.5" if version == 3 else "v0.2.6"
    for dry_run in (True, False):
        args.dry_run = dry_run
        report = {}
        rollback(args, report, ReleaseProbe(candidate))
        assert report["cut_id"] == cut["cut_id"] and report["target"]["schema_version"] == version
        assert [(row["operation_id"], row["reason"]) for row in report["changes"]] == [("op", "native_advanced")]
        if dry_run:
            assert not args.target_state_dir.exists()
    assert report["mode"] == "read_only"
    if version == 4:
        assert (args.target_state_dir / "policy.toml").read_bytes() == INITIAL_POLICY_WITH_AGY
        with _connect(args.target_state_dir / "store", immutable=True) as db:
            assert db.execute("SELECT cut_id FROM v026_cutover").fetchone()[0] == "earlier-cut"
    answer = cutover.read(_read_args(args.target_state_dir, "answer"))
    assert (answer["final"], answer["text"]) == (False, PARTIAL)
    usage = cutover.read(_read_args(args.target_state_dir, "usage"))
    assert json.loads(usage["text"])["turns"][0]["turn_id"] == "turn"


def test_inline_cut_interrupted_before_backup_recovers_current_cut(tmp_path, monkeypatch):
    root = _inline_codex_root(tmp_path / "inline", 4)
    args = _args(tmp_path, root)
    partial = {}
    with monkeypatch.context() as patch:
        def fail(*_):
            raise OSError("synthetic backup interruption")

        patch.setattr(cutover, "_save_backup", fail)
        with pytest.raises(OSError, match="synthetic backup interruption"):
            migrate(args, partial, ReleaseProbe(root))
    assert partial["stage"] == "pre_cut_backup"
    args.target_state_dir, args.pre_cut_backup = tmp_path / "restored", None
    args.dry_run = True
    preview = {}
    rollback(args, preview, ReleaseProbe(root))
    assert preview["archive_status"] == "will_create_from_paused_source"
    assert preview["cut_id"] == partial["cut_id"] and preview["target"]["schema_version"] == 4
    args.dry_run = False
    restored = {}
    rollback(args, restored, ReleaseProbe(root))
    assert restored["status"] == "restored" and restored["cut_id"] == partial["cut_id"]
    assert read_archive(restored["pre_cut_backup"]["path"])["schema_version"] == 4
    assert (args.target_state_dir / "policy.toml").read_bytes() == INITIAL_POLICY
    assert (root / "maintenance.json").exists()


@pytest.mark.parametrize("entry", ["migrate-preview", "migrate", "rollback-preview", "rollback", "read"])
def test_wal_space_rejection_precedes_snapshot_copy(tmp_path, monkeypatch, entry):
    root = _inline_codex_root(tmp_path / "inline", 4)
    args = _args(tmp_path, root)
    if entry.startswith("rollback"):
        report = {}
        migrate(args, report, ReleaseProbe(root))
        root = args.state_dir = args.target_state_dir
        args.target_state_dir, args.backup_dir = tmp_path / "restored", tmp_path / "rollback-backups"
        args.pre_cut_backup = report["backup"]["path"]
    if entry == "read":
        _fence(root, "cut", "read_only", cut_id="cut")
    marker = root / "maintenance.json"
    prior_marker = marker.read_bytes() if marker.is_file() else None
    probe = ReleaseProbe(root)
    args.dry_run = entry.endswith("preview")

    def unexpected_scratch(*_args, **_kwargs):
        pytest.fail("cutover allocated scratch before admitting its peak")

    with _connect(root / "store") as writer:
        with writer:
            writer.execute("UPDATE codex_task SET revision=revision+1")
        wal = root / "store" / (DATABASE + "-wal")
        before = wal.read_bytes()
        assert before
        # For rollback preview admit either scratch allocation alone, but
        # reject the two simultaneous allocations on the same volume.
        if entry == "rollback-preview":
            _, _, database, wal_size = maintenance._tree_size(root / "store")
            extract = cutover._preview_extraction(args, root)[0][2]
            free = max(database + wal_size + cutover._wal_index_bytes(wal_size), extract) + 1024 * 1024
        else:
            free = 0
        monkeypatch.setattr(cutover, "TemporaryDirectory", unexpected_scratch)
        monkeypatch.setattr(maintenance.shutil, "disk_usage", lambda _: SimpleNamespace(free=free))
        with pytest.raises(StateError, match="Insufficient disk space for temporary SQLite snapshot"):
            if entry == "read":
                cutover.read(_read_args(root, "answer"))
            elif entry.startswith("migrate"):
                migrate(args, {}, probe)
            else:
                rollback(args, {}, probe)
        assert wal.read_bytes() == before
    assert probe.applied == 0 and not args.target_state_dir.exists()
    if not entry.startswith("rollback") or args.backup_dir.name == "rollback-backups":
        assert not args.backup_dir.exists()
    assert (marker.read_bytes() if marker.is_file() else None) == prior_marker


def test_space_combines_apfs_volumes_within_one_container(monkeypatch, tmp_path):
    first, second = tmp_path / "first-volume", tmp_path / "second-volume"
    mounts = {first: SimpleNamespace(stat=lambda: SimpleNamespace(st_dev=1)),
              second: SimpleNamespace(stat=lambda: SimpleNamespace(st_dev=2))}
    mib = 1024 * 1024
    monkeypatch.setattr(maintenance, "_existing", mounts.__getitem__)
    monkeypatch.setattr(maintenance, "sys", SimpleNamespace(platform="darwin"))
    monkeypatch.setattr(maintenance.shutil, "disk_usage", lambda _: SimpleNamespace(free=5 * mib))
    monkeypatch.setattr(maintenance, "_apfs_space", lambda _: ("shared", 5 * mib))
    allocations = [("backup", first, 3 * mib), ("restoration", second, 3 * mib)]
    with pytest.raises(StateError, match="backup, restoration: .* in APFS container"):
        maintenance._space(allocations, 0)
    monkeypatch.setattr(maintenance, "_apfs_space", lambda path: (path.stat().st_dev, 5 * mib))
    maintenance._space(allocations, 0)


def test_restore_rejects_a_replaced_manifest_before_writing_members(tmp_path):
    root = _inline_codex_root(tmp_path / "inline", 4)
    args = _args(tmp_path, root)
    report = {}
    migrate(args, report, ReleaseProbe(root))
    archive = report["backup"]["path"]
    swapped = read_archive(archive)
    swapped["files"][0]["bytes"] -= 1
    extract = tmp_path / "scratch"
    _ensure_dir(extract)
    with pytest.raises(StateError, match="State backup changed between verification and extraction"):
        read_archive(archive, extract, expected_manifest=swapped)
    assert not list(extract.iterdir())


def test_corrupt_inline_records_cannot_prove_success_or_activity(tmp_path):
    from chancery.agents import _successful_turns
    from chancery.hosts.wake_plan import _codex_activity

    root = _inline_codex_root(tmp_path / "inline", 4)
    with _connect(root / "store") as db, db:
        _inline_record(db, 2, "native_record", {"direction": "in", "method": "thread/start"})
        db.execute("UPDATE codex_callee_thread SET binding_event_id=2")
        _inline_record(db, 3, "thread_bound", {"native_record_ref": {"event_id": 2},
                                              "codex_app_server": {"path": "./server-a"}})
        _inline_record(db, 4, "native_record", {"direction": "in", "native_turn_id": "native",
                                               "method": "item/agentMessage/delta",
                                               "frame": {"method": "item/agentMessage/delta"}}, turn_id="turn")
        db.execute("INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version,prompt_action_id) "
                   "VALUES('codex','task','op',1,'action')")
        db.execute("INSERT INTO v026_business_outcome VALUES('codex','task','op','succeeded',NULL,?,'{}')", (AT,))
        db.execute("UPDATE codex_task_turn SET native_binding_json=?,outcome_json=?",
                   (dumps({"agent_route": {"entry_id": "demo", "path": "./cli"}}),
                    dumps({"final": True, "stop_reason": "completed", "answer_attribution": {"state": "verified_final"}})))
    args = _args(tmp_path, root)
    migrate(args, {}, ReleaseProbe(root))
    with _connect(args.target_state_dir / "store") as db, db:
        turn = db.execute("SELECT * FROM codex_task_turn").fetchone()
        assert _successful_turns(db) == {("demo", "./server-a"): AT}
        assert _codex_activity(db, turn, {}, None).phase == "model"
        for event_id, before, replacement in ((3, b"./server-a", b"./server-b"),
                                               (4, b"item/agentMessage/delta", b"item/otherActivity/none")):
            row = db.execute("SELECT * FROM codex_evidence WHERE event_id=?", (event_id,)).fetchone()
            damaged = row["payload"].replace(before, replacement)
            assert len(damaged) == row["bytes"] and damaged != row["payload"]
            db.execute("UPDATE codex_evidence_record SET payload=? WHERE event_id=?", (damaged, event_id))
        assert _successful_turns(db) == {}
        assert _codex_activity(db, turn, {}, None) is None


@pytest.mark.parametrize("version", [3, 4])
def test_migrate_rebuilds_both_inline_evidence_generations(tmp_path, version):
    source = tmp_path / "inline"
    frames = [
        {"direction": "in", "method": "thread/items/list", "receive_seq": seq,
         "frame": {"id": ident, "result": {"data": [{"item": {"text": "旧页" * 1024}}], "nextCursor": None}}}
        for seq, ident in enumerate((3, "3", 4), 1)
    ]
    payloads = [dumps(frame, sort_keys=True).encode() for frame in frames[:2]]
    payloads.append(json.dumps(frames[-1], ensure_ascii=True).encode() + b"\n")
    events = [257, 440, 789]
    with _exclusive(source, create=True) as lock:
        store = source / "store"
        _ensure_dir(store)
        create_layout(store)
        guards = stage_task_locks(source / "locks", ["codex-task"])
        os.close(_open_private(store / DATABASE, os.O_CREAT | os.O_RDWR))
        with closing(sqlite3.connect(store / DATABASE)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode=WAL")
            schema = LEGACY_DDL + LEGACY_USAGE if version == 3 else ACTIVE_DDL.replace(CODEX_DDL, INLINE_CODEX_DDL)
            db.executescript(f"BEGIN IMMEDIATE;\nPRAGMA application_id={APPLICATION_ID};\n"
                             f"PRAGMA user_version={version};\n{schema}")
            db.execute("INSERT INTO state_meta VALUES (1,'lineage',1)")
            if version == 3:
                initialize_codex(db, "lineage", 1, os.fstat(lock))
                initialize_inventory(db)
            else:
                stats = os.fstat(lock)
                db.execute("INSERT INTO codex_extension VALUES(1,1,'lineage',1,?,?)", (stats.st_dev, stats.st_ino))
                db.execute("INSERT INTO v025_settings(singleton,version,state_root_id) VALUES(1,?,?)",
                           (INVENTORY_VERSION, "a" * 32))
            db.execute("""
                INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,legacy_seq,owner_epoch,head_json)
                VALUES ('codex-task','codex','.','.','{}',?,0,1,?)
            """, (AT, dumps({"lock_identity": guards["codex-task"]})))
            db.execute("INSERT INTO codex_connection VALUES ('old-connection','codex-task',1,?)", (AT,))
            for event_id, payload in zip(events, payloads, strict=True):
                sha = digest(payload.decode())
                db.execute("""
                    INSERT INTO codex_evidence(event_id,task_id,connection_id,owner_epoch,category,kind,recorded_at,
                        payload,bytes,sha256,event_sha256)
                    VALUES (?,'codex-task','old-connection',1,'native_event','native_record',?,?,?,?,?)
                """, (event_id, AT, payload, len(payload), sha, sha))
        if version == 4:
            write_policy(source, INITIAL_POLICY)
    if version == 4:
        with pytest.raises(StateError, match="inline Codex evidence layout requires"):
            State(source)

    args = _args(tmp_path, source)
    report = {}
    migrate(args, report, ReleaseProbe(source))
    assert report["status"] == "activated" and report["verified_codex_events"] == len(events)
    assert read_archive(report["backup"]["path"])["schema_version"] == version
    with closing(State(args.target_state_dir)) as state, state.read() as db:
        rows = db.execute("SELECT * FROM codex_evidence ORDER BY event_id").fetchall()
        assert [row["event_id"] for row in rows] == events
        assert [row["recorded_at"] for row in rows] == [AT] * len(events)
        assert rows[0]["body_id"] == rows[1]["body_id"] is not None
        assert [decode_payload(db, row) for row in rows] == payloads
        assert db.execute("PRAGMA foreign_key_check").fetchone() is None


def test_failed_pointer_keeps_both_roots_paused_and_requires_review_of_candidate(tmp_path, legacy):
    args = _args(tmp_path, legacy)
    report = {}
    with pytest.raises(ValueError, match="synthetic pointer failure"):
        migrate(args, report, ReleaseProbe(legacy, fail=True))
    assert report["status"] == "paused" and report["stage"] == "pointer"
    assert (legacy / "maintenance.json").is_file()
    assert (args.target_state_dir / "maintenance.json").is_file()
    assert not (legacy / "policy.toml").exists()
    assert read_archive(Path(report["backup"]["path"]))["schema_version"] == 3
    for root in (legacy, args.target_state_dir):
        with pytest.raises(StateError, match="Unfinished state maintenance"):
            State(root)
    candidate, args.target_state_dir = args.target_state_dir, tmp_path / "unsafe"
    args.pre_cut_backup = report["backup"]["path"]
    args.release = "v0.2.5"
    with pytest.raises(StateError, match="must inspect the candidate generation"):
        rollback(args, {}, ReleaseProbe(legacy))
    args.state_dir, args.target_state_dir = candidate, tmp_path / "recovered"
    reverted = {}
    rollback(args, reverted, ReleaseProbe(candidate))
    assert reverted["status"] == "restored" and reverted["mode"] == "closed"
    with _connect(args.target_state_dir / "store", immutable=True) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 3
        assert db.execute("SELECT count(*) FROM task").fetchone()[0] == len(IDS)


def test_failure_before_cut_backup_can_recover_while_source_stays_paused(tmp_path, legacy, monkeypatch):
    args = _args(tmp_path, legacy)
    report = {}
    with monkeypatch.context() as patch:
        def fail_backup(*_):
            raise OSError("synthetic backup interruption")

        patch.setattr("chancery.state.cutover._save_backup", fail_backup)
        with pytest.raises(OSError, match="synthetic backup interruption"):
            migrate(args, report, ReleaseProbe(legacy))
    assert report["status"] == "paused" and report["stage"] == "pre_cut_backup"
    assert "backup" not in report

    args.target_state_dir = tmp_path / "recovered"
    args.pre_cut_backup, args.release = tmp_path / "archive-unavailable", "v0.2.5"
    args.dry_run = True
    preview = {}
    rollback(args, preview, ReleaseProbe(legacy))
    assert preview["archive_status"] == "will_create_from_paused_source"
    assert preview["approval_required"]
    assert preview["cut_id"] == report["cut_id"] and not args.target_state_dir.exists()
    args.dry_run, args.approve = False, preview["approval_sha256"]
    recovered = {}
    rollback(args, recovered, ReleaseProbe(legacy))
    assert recovered["status"] == "restored" and recovered["cut_id"] == report["cut_id"]
    assert read_archive(Path(recovered["backup"]["path"]))["schema_version"] == 3
    with _connect(args.target_state_dir / "store", immutable=True) as db:
        assert db.execute("SELECT count(*) FROM task").fetchone()[0] == len(IDS)


def test_read_only_restored_root_cannot_be_restored_again_as_writable(tmp_path, legacy):
    args = _args(tmp_path, legacy)
    args.pre_cut_backup, args.release = tmp_path / "archive-unavailable", "v0.2.5"
    _fence(legacy, "a" * 32, "read_only")
    probe = ReleaseProbe(legacy)
    with pytest.raises(StateError, match="read-only rollback root cannot become writable"):
        rollback(args, {}, probe)
    assert probe.applied == 0 and not (args.target_state_dir / "store").exists()


def test_cut_preserves_unknown_key_and_rollback_marks_three_originals(tmp_path, legacy, lab, v025_command):
    with _connect(legacy / "store") as db, db:
        db.execute("UPDATE operation SET outcome_json=? WHERE operation_id IN (SELECT operation_id FROM turn)",
                   (dumps({"state": "completed"}),))
    args = _args(tmp_path, legacy)
    planned = {}
    args.dry_run = True
    migrate(args, planned, ReleaseProbe(legacy))
    assert [record["request_key"] for record in planned["records"]["send_unknown"]] == ["historical-unknown"]
    assert not args.target_state_dir.exists() and not (legacy / "maintenance.json").exists()
    args.dry_run = False
    report = {}
    migrate(args, report, ReleaseProbe(legacy))
    assert report["status"] == "activated" and report["policy_revision"]
    with closing(State(args.target_state_dir)) as state, state.write() as db:
        assert admissions.capacity(db, limit=3).uncertain == 1
        for task, phase in (("progressed", "confirmed"), ("send-unknown", "unknown")):
            _operation(db, task, task + "-after-cut", phase, kind="followup")
        db.execute("""
            INSERT INTO turn(turn_id,task_id,operation_id,session_key,connection_id,session_prompt_seq,
                prompt_rpc_json,native_binding_json,outcome_json,answer_characters,answer_sha256)
            VALUES ('turn-after-cut','progressed','progressed-after-cut','session-progressed','connection-progressed',
                    2,'2','{}','{}',0,?)
        """, (digest(""),))
        db.execute("UPDATE turn SET terminal_kind='native_stop',terminal_at=? WHERE turn_id='turn-after-cut'", (AT,))
        op = OperationRef("dsh", "explicit-close", "explicit-close")
        observations.record_close(db, op, "unconfirmed", {
            "binding": {"state_root_id": state.state_root_id, "provider": op.provider,
                        "task_id": op.task_id, "operation_id": op.operation_id},
            "observed_at": AT, "source_ref": None,
        })
        assert (state.root / "policy.toml").read_bytes() == INITIAL_POLICY
    args.state_dir, args.target_state_dir = args.target_state_dir, tmp_path / "recovered"
    args.pre_cut_backup, args.release = report["backup"]["path"], "v0.2.5"
    reverted = {}
    rollback(args, reverted, ReleaseProbe(args.state_dir))
    reasons = {row["task_id"]: row["reason"] for row in reverted["changes"]}
    assert reasons["progressed"] == "native_advanced"
    assert reasons["explicit-close"] == "explicit_close"
    assert reasons["send-unknown"] == "send_unknown"
    assert reverted["mode"] == "closed"
    with _connect(args.target_state_dir / "store", immutable=True) as db:
        rows = db.execute("SELECT task_id,head_json FROM task ORDER BY task_id").fetchall()
        assert all(json.loads(row["head_json"])["native_session_closed"] for row in rows)
        assert db.execute("SELECT body FROM answer_chunk WHERE turn_id='turn-progressed'").fetchone()[0] == "progressed"
    manifest = read_archive(Path(reverted["backup"]["path"]))
    assert manifest["schema_version"] == 4 and manifest["policy"]["sha256"] == report["policy_revision"]
    with use_command(lab, v025_command):
        old = lab.serve(root=args.target_state_dir)
        for task_id in ("progressed", "explicit-close", "send-unknown"):
            _, text = pages(old, "result", task_id=task_id, turn_id="turn-" + task_id)
            assert text == task_id
            refused(old.call("followup", task_id=task_id, request_key="rollback-followup", instruction="do not send"),
                    "recovery_unavailable")
        assert old.close() == 0
    assert lab.peers.events("dsh") == []


@pytest.fixture
def private_install(tmp_path, monkeypatch):
    home = tmp_path / "registration-home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    for key in ("CODEX_HOME", "CLAUDE_CONFIG_DIR", "KIMI_CODE_HOME", "DSH_HOME"):
        monkeypatch.delenv(key, raising=False)
    install = tmp_path / "install"
    for version in ("v0.2.5", "v0.2.6"):
        directory = install / "releases" / version / "bin"
        directory.mkdir(parents=True)
        skill = directory.parent / "share/skills/agent-chancery"
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(f"fixture skill for {version}")
        for name in ("python", "chancery"):
            program = directory / name
            program.write_text("#!/bin/sh\nexit 0\n")
            program.chmod(0o700)
    (install / "current").symlink_to("releases/v0.2.5")
    stable = install / "bin/chancery"
    stable.parent.mkdir()
    stable.write_text("#!/bin/sh\nexit 0\n")
    stable.chmod(0o700)
    return home, install


def _command(*arguments, env=None):
    result = subprocess.run([Path(sys.executable).with_name("chancery"), *arguments],
                            capture_output=True, text=True, timeout=20, env=env)
    assert result.stdout, result.stderr
    return result.returncode, json.loads(result.stdout)


def _cli(*arguments):
    return _command("state", *arguments)


def _cli_window(args, command, *extra):
    return _cli(command, "--state-dir", args.state_dir, "--target-state-dir", args.target_state_dir,
                "--install-dir", args.install_dir, "--release", args.release, "--backup-dir", args.backup_dir,
                *extra)


def _lock_identity(root, table, task_id):
    with _connect(root / "store", immutable=True) as db:
        row = db.execute(f"SELECT head_json FROM {table} WHERE task_id=?", (task_id,)).fetchone()
    return json.loads(row[0])["lock_identity"]


def _set_recorded_device(root, table, task_id, device):
    with _connect(root / "store") as db, db:
        db.execute(f"UPDATE {table} SET head_json=json_set(head_json,'$.lock_identity.device',?) WHERE task_id=?",
                   (device, task_id))


def _lock_replacement(path):
    replacement = path.with_suffix(".new")
    replacement.write_bytes(path.read_bytes())
    replacement.chmod(0o600)
    return replacement


@contextmanager
def _lock_holder(path):
    program = """
import fcntl
import sys
with open(sys.argv[1], 'rb') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    print('held', flush=True)
    sys.stdin.read()
"""
    with subprocess.Popen([sys.executable, "-c", program, path], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True) as holder:
        try:
            assert select.select([holder.stdout], [], [], 5)[0]
            assert holder.stdout.readline() == "held\n"
            yield holder
        finally:
            if holder.poll() is None:
                holder.kill()
            holder.wait(timeout=5)


def _task_record(report, task_id):
    assert "records" in report, report.get("error")
    return next((kind, row) for kind, rows in report["records"].items()
                for row in rows if row["task_id"] == task_id and row.get("task_lock") is not None)


@pytest.mark.parametrize("state", ["held", "stopped", "crash"])
def test_migration_task_lock_writer_lifecycle(tmp_path, private_install, state):
    source = _inline_codex_root(tmp_path / "legacy", 3)
    args = _args(tmp_path, source)
    _, args.install_dir = private_install
    path = source / "locks/task-task.lock"
    original = _lock_identity(source, "codex_task", "task")
    if state == "crash":
        with _connect(source / "store") as db, db:
            db.execute("UPDATE codex_task_turn SET terminal_kind=NULL,terminal_at=NULL")
    with _lock_holder(path) as holder:
        if state == "stopped":
            holder.stdin.close()
            assert holder.wait(timeout=5) == 0
        elif state == "crash":
            holder.kill()
            assert holder.wait(timeout=5) == -signal.SIGKILL
        code, report = _cli_window(args, "migrate", "--policy-file", args.policy_file, "--dry-run")
    assert code == 0, report
    bucket = "other" if state == "stopped" else "needs_finalize"
    [row] = report["records"][bucket]
    assert row["provider"] == "codex" and row["task_id"] == "task"
    assert row.get("writer") == ("task_lock_held" if state == "held" else None)
    assert "task_lock" not in row
    assert _lock_identity(source, "codex_task", "task") == original
    assert not (source / "maintenance.json").exists() and not args.target_state_dir.exists()


@pytest.mark.parametrize(("case", "matches", "writer"), [
    ("device", {"device": False, "inode": True, "token": True}, None),
    ("inode", {"device": True, "inode": False, "token": True}, None),
    ("held-device", {"device": False, "inode": True, "token": True}, "task_lock_held"),
    ("token", {"device": True, "inode": True, "token": False}, None),
    ("symlink", dict.fromkeys(("device", "inode", "token")), None),
    ("missing", dict.fromkeys(("device", "inode", "token")), None),
])
def test_migration_task_lock_identity_preflight(tmp_path, private_install, legacy, case, matches, writer):
    if case == "device":
        source, table, task_id, provider = _inline_codex_root(tmp_path / "codex-legacy", 3), "codex_task", "task", "codex"
    else:
        source, table, task_id, provider = legacy, "task", "progressed", "dsh"
    args = _args(tmp_path, source)
    _, args.install_dir = private_install
    flags = ("--policy-file", args.policy_file, "--dry-run")
    code, normal = _cli_window(args, "migrate", *flags)
    assert code == 0 and normal["approval_required"] is False, normal
    relative = f"locks/task-{task_id}.lock"
    path = source / relative
    original = _lock_identity(source, table, task_id)
    if case in {"device", "held-device"}:
        _set_recorded_device(source, table, task_id, original["device"] + 1)
    elif case == "inode":
        _lock_replacement(path).replace(path)
    elif case == "token":
        path.write_bytes(path.read_bytes() + b"0")
    elif case == "symlink":
        renamed = path.rename(path.with_suffix(".original"))
        path.symlink_to(renamed.name)
    else:
        path.unlink()
    with _lock_holder(path) if writer else nullcontext():
        code, report = _cli_window(args, "migrate", *flags)
    assert code == (0 if case == "device" else 1), report.get("error", report)
    bucket, row = _task_record(report, task_id)
    assert bucket == ("needs_finalize" if writer else "other")
    assert row["provider"] == provider and row.get("writer") == writer
    detail = row["task_lock"]
    assert detail["path"] == relative and detail["matches"] == matches
    assert original["token"] not in dumps(report)
    assert not args.target_state_dir.exists() and not args.backup_dir.exists()
    assert not (source / "maintenance.json").exists()
    if case == "device":
        assert detail["status"] == "device_drift"
        assert detail["path_matches"] is True and detail["same_device_as_root"] is True
        assert detail["exclusive_lock"] is True
        assert detail["recorded_device"] == original["device"] + 1
        assert detail["observed_device"] == original["device"]
        assert report["approval_required"] is True
        assert report["approval"]["task_lock_device_drifts"] == 1
        assert report["approval_sha256"] != normal["approval_sha256"]
    else:
        assert detail["status"] in {"mismatch", "unverified"}
        assert report["approval_required"] is False


@pytest.mark.parametrize("case", ["other-device", "replaced-path", "flock-error"])
def test_migration_task_lock_drift_requires_complete_proof(tmp_path, legacy, monkeypatch, case):
    args = _args(tmp_path, legacy)
    args.dry_run = True
    path = legacy / "locks/task-progressed.lock"
    original = path.stat()
    _set_recorded_device(legacy, "task", "progressed", original.st_dev + 1)
    if case == "other-device":
        lstat = Path.lstat

        def stat_root_on_another_device(candidate):
            info = lstat(candidate)
            if candidate == legacy:
                return SimpleNamespace(st_dev=info.st_dev + 2, st_mode=info.st_mode, st_uid=info.st_uid)
            return info

        monkeypatch.setattr(Path, "lstat", stat_root_on_another_device)
    else:
        replacement = _lock_replacement(path)
        try_lock = cutover._flock_try

        def probe(fd, mode=fcntl.LOCK_EX):
            if os.path.samestat(os.fstat(fd), original):
                if case == "flock-error":
                    raise OSError("synthetic flock failure")
                assert try_lock(fd, mode)
                replacement.replace(path)
                return True
            return try_lock(fd, mode)

        monkeypatch.setattr(cutover, "_flock_try", probe)

    report = {}
    with pytest.raises(StateError, match="Task lock identity mismatch"):
        migrate(args, report, ReleaseProbe(legacy))
    bucket, row = _task_record(report, "progressed")
    assert bucket == "other" and "writer" not in row
    detail = row["task_lock"]
    assert detail["matches"] == {"device": False, "inode": True, "token": True}
    assert detail["path_matches"] is (case != "replaced-path")
    assert detail["same_device_as_root"] is (case != "other-device")
    assert detail["exclusive_lock"] is (None if case == "flock-error" else True)
    assert detail["status"] == ("unverified" if case == "flock-error" else "mismatch")
    assert report["approval_required"] is False and not args.target_state_dir.exists()


@pytest.mark.parametrize(("table", "task_id"), [("codex_task", "task"), ("task", "progressed")])
def test_migration_task_lock_drift_binds_approval_and_rebinds_target(
    tmp_path, private_install, legacy, table, task_id
):
    source = _inline_codex_root(tmp_path / "codex-legacy", 3) if table == "codex_task" else legacy
    args = _args(tmp_path, source)
    _, args.install_dir = private_install
    flags = ("--policy-file", args.policy_file)
    path = source / f"locks/task-{task_id}.lock"
    original_file = path.stat()
    original = _lock_identity(source, table, task_id)
    _set_recorded_device(source, table, task_id, original["device"] + 1)
    code, first = _cli_window(args, "migrate", *flags, "--dry-run")
    assert code == 0, first.get("error", first)
    code, denied = _cli_window(args, "migrate", *flags)
    assert code == 1 and "approval_sha256" in denied["error"], denied
    _set_recorded_device(source, table, task_id, original["device"] + 2)
    code, stale = _cli_window(args, "migrate", *flags, "--approve", first["approval_sha256"])
    assert code == 1 and "approval_sha256" in stale["error"], stale
    assert not args.target_state_dir.exists() and not args.backup_dir.exists()
    assert not (source / "maintenance.json").exists()
    code, fresh = _cli_window(args, "migrate", *flags, "--dry-run")
    assert code == 0 and fresh["approval_sha256"] != first["approval_sha256"], fresh
    code, cut = _cli_window(args, "migrate", *flags, "--approve", fresh["approval_sha256"])
    assert code == 0 and cut["status"] == "activated" and cut["approval"]["status"] == "confirmed", cut
    rebound = _lock_identity(args.target_state_dir, table, task_id)
    with closing(State(args.target_state_dir)) as target:
        lock = target.try_task_lock(task_id, rebound)
        assert lock is not None
        lock.close()
    assert path.stat().st_ino == original_file.st_ino
    assert path.read_bytes() == original["token"].encode()
    assert _lock_identity(source, table, task_id) == original | {"device": original["device"] + 2}


def test_migration_rechecks_approved_task_lock_before_archiving(tmp_path, legacy, monkeypatch):
    args = _args(tmp_path, legacy)
    args.dry_run = True
    path = legacy / "locks/task-progressed.lock"
    _set_recorded_device(legacy, "task", "progressed", path.stat().st_dev + 1)
    preview = {}
    release = ReleaseProbe(legacy)
    migrate(args, preview, release)
    args.dry_run, args.approve = False, preview["approval_sha256"]
    replacement = _lock_replacement(path)
    checkpoint = cutover.checkpoint

    def checkpoint_then_replace(store):
        checkpoint(store)
        if store == legacy / "store":
            replacement.replace(path)

    monkeypatch.setattr(cutover, "checkpoint", checkpoint_then_replace)
    report = {}
    with pytest.raises(StateError, match="Task lock identity mismatch"):
        migrate(args, report, release)
    assert report["status"] == "paused" and report["stage"] == "pre_cut_backup"
    _, row = _task_record(report, "progressed")
    assert row["task_lock"]["matches"] == {"device": False, "inode": False, "token": True}
    assert (legacy / "maintenance.json").is_file()
    assert (args.target_state_dir / "maintenance.json").is_file()
    assert not args.backup_dir.exists() and release.applied == 0


@pytest.mark.parametrize("case", ["device", "inode", "held-device"])
def test_rollback_task_lock_identity_preflight(tmp_path, private_install, legacy, case):
    args = _args(tmp_path, legacy)
    _, args.install_dir = private_install
    code, cut = _cli_window(args, "migrate", "--policy-file", args.policy_file)
    assert code == 0 and cut["status"] == "activated", cut
    args.state_dir, args.target_state_dir = args.target_state_dir, tmp_path / "restored"
    args.release, args.backup_dir = "v0.2.5", tmp_path / "rollback-backups"
    archive = ("--pre-cut-backup", cut["backup"]["path"])
    path = args.state_dir / "locks/task-progressed.lock"
    original = _lock_identity(args.state_dir, "task", "progressed")
    if case == "inode":
        _lock_replacement(path).replace(path)
    else:
        _set_recorded_device(args.state_dir, "task", "progressed", original["device"] + 1)
        with closing(State(args.state_dir)) as state:
            drifted = _lock_identity(args.state_dir, "task", "progressed")
            with pytest.raises(StateError, match="Task lock identity mismatch"):
                state.try_task_lock("progressed", drifted)
    with _lock_holder(path) if case == "held-device" else nullcontext():
        code, preview = _cli_window(args, "rollback", *archive, "--dry-run")
    assert code == (0 if case == "device" else 1), preview.get("error", preview)
    bucket, row = _task_record(preview, "progressed")
    assert row["task_lock"]["path"] == "locks/task-progressed.lock"
    assert row["task_lock"]["matches"] == {"device": case == "inode", "inode": case != "inode", "token": True}
    assert not args.target_state_dir.exists() and not args.backup_dir.exists()
    assert not (args.state_dir / "maintenance.json").exists()
    if case == "device":
        assert row["task_lock"]["status"] == "device_drift"
        assert preview["approval_required"] and preview["approval"]["task_lock_device_drifts"] == 1
        code, restored = _cli_window(args, "rollback", *archive, "--approve", preview["approval_sha256"])
        assert code == 0 and restored["status"] == "restored", restored
        rebound = _lock_identity(args.target_state_dir, "task", "progressed")
        target = args.target_state_dir / "locks/task-progressed.lock"
        assert rebound == {"device": target.stat().st_dev, "inode": target.stat().st_ino,
                           "token": target.read_text()}
    else:
        assert row["task_lock"]["status"] == "mismatch"
        assert bucket == ("needs_finalize" if case == "held-device" else "other")
        assert row.get("writer") == ("task_lock_held" if case == "held-device" else None)


def _historical_permission(root, task, request_id):
    with _connect(root / "store") as db, db:
        turn_id = "turn-" + task
        db.execute("""
            INSERT INTO interaction VALUES (?, ?, ?, ?, '2', 'session/request_permission', 1, '{}', 'reply_written')
        """, (request_id, task, task, turn_id))
        db.execute("""
            INSERT INTO action(action_id,task_id,operation_id,turn_id,request_id,kind,scope_key,attempt_no,
                               fingerprint,target_json,phase,receipt_json)
            VALUES (?, ?, ?, ?, ?, 'reply', ?, 1, ?, '{}', 'sent', '{"write_status":"written"}')
        """, ("action-" + request_id, task, task, turn_id, request_id, "reply:" + request_id, digest(request_id)))


def test_historical_permission_reply_survives_cut_and_rollback(tmp_path, private_install, legacy):
    _, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    _historical_permission(legacy, "progressed", "before-cut")
    preflight = ("--policy-file", args.policy_file)
    code, plan = _cli_window(args, "migrate", *preflight, "--dry-run")
    other = {row["operation_id"] for row in plan["records"]["other"]}
    assert code == 0 and "progressed" in other and not plan["records"]["needs_finalize"], plan
    code, cut = _cli_window(args, "migrate", *preflight)
    assert code == 0 and cut["status"] == "activated", cut
    assert not (args.target_state_dir / "maintenance.json").exists()
    _historical_permission(args.target_state_dir, "explicit-close", "after-cut")
    args.state_dir, args.target_state_dir = args.target_state_dir, tmp_path / "restored"
    args.release = "v0.2.5"
    archive = ("--pre-cut-backup", cut["backup"]["path"])
    code, plan = _cli_window(args, "rollback", *archive, "--dry-run")
    assert code == 0 and not plan["records"]["needs_finalize"], plan
    assert any(row["task_id"] == "explicit-close" and row["reason"] == "native_advanced" for row in plan["changes"])
    code, restored = _cli_window(args, "rollback", *archive)
    assert code == 0 and restored["status"] == "restored", restored
    with _connect(args.target_state_dir / "store", immutable=True) as db:
        [evidence] = db.execute("SELECT request_id,state FROM interaction")
        assert tuple(evidence) == ("before-cut", "reply_written")
    with _connect(args.state_dir / "store", immutable=True) as db:
        assert db.execute("SELECT state FROM interaction WHERE request_id='after-cut'").fetchone()[0] == "reply_written"


def test_cutover_preflight_distinguishes_live_writer_from_historical_reply(tmp_path, private_install, legacy):
    from fcntl import LOCK_EX, flock

    _, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    _historical_permission(legacy, "progressed", "historical")
    with (legacy / "locks/task-explicit-close.lock").open("rb") as writer:
        flock(writer, LOCK_EX)
        code, plan = _cli_window(args, "migrate", "--policy-file", args.policy_file, "--dry-run")
    assert code == 0, plan
    assert [row["operation_id"] for row in plan["records"]["needs_finalize"]] == ["explicit-close"]
    assert not (legacy / "maintenance.json").exists()


def _legacy_caller(path, root, *, command="./old/bin/chancery", flags=()):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".toml":
        path.write_text(f"[mcp_servers.agent_chancery]\ncommand = {json.dumps(command)}\n"
                        f"args = {json.dumps(['serve', '--state-dir', str(root), *flags])}\n")
    else:
        path.write_text(json.dumps({"mcpServers": {"agent_chancery": {
            "command": command, "args": ["serve", "--state-dir", str(root), *flags],
        }}}))


def test_migrate_rejects_policy_missing_independently_observed_old_route(tmp_path, private_install, legacy):
    home, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    entry = home / ".claude.json"
    _legacy_caller(entry, legacy, flags=("--codex-allow-permission", "read-only/never"))
    before = entry.read_bytes()
    for flags in (("--dry-run",), ()):
        code, plan = _cli_window(args, "migrate", "--policy-file", args.policy_file, *flags)
        assert code == 1 and plan["status"] == "failed", plan
        assert any(row["provider"] == "codex" and row["before"] == ["native/native", "read-only/never"]
                   and row["removed"] for row in plan["routes"])
        assert not args.target_state_dir.exists() and not (legacy / "maintenance.json").exists()
        assert (install / "current").readlink() == Path("releases/v0.2.5")
        assert entry.read_bytes() == before


def test_migration_with_an_approved_user_registration_keeps_the_target_fenced(tmp_path, private_install, legacy):
    from chancery.agents.migration import policy_import, route_id

    home, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    location = home / ".claude.json"
    _legacy_caller(location, legacy)
    entry = json.loads(location.read_bytes())["mcpServers"]["agent_chancery"]
    identifier = route_id("claude", "user", location, "agent_chancery")
    args.policy_file.write_bytes(policy_import(None, {identifier: entry})[0])

    options = ("--policy-file", args.policy_file)
    code, plan = _cli_window(args, "migrate", *options, "--dry-run")
    assert code == 0, plan
    approval = ("--approve", plan["approval_sha256"]) if plan.get("approval_required") else ()
    code, cut = _cli_window(args, "migrate", *options, *approval)
    assert code == 0 and cut["status"] == "paused" and cut["stage"] == "registrations", cut
    assert (args.target_state_dir / "maintenance.json").is_file()
    assert json.loads(location.read_bytes())["mcpServers"]["agent_chancery"] == entry


def test_cutover_requires_readback_of_each_approved_registration_before_opening(
    tmp_path, private_install, legacy, monkeypatch
):
    from chancery.agents.migration import policy_import, route_id

    home, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    project = tmp_path / "project"
    user, local = home / ".claude.json", project / ".codex/config.toml"
    user_flags = ("--codex-allow-permission", "read-only/never", "--kimi-permission-mode", "auto")
    local_flags = ("--codex-allow-permission", "workspace-write/never", "--dsh-permission-policy", "reject")
    _legacy_caller(user, legacy, flags=user_flags)
    _legacy_caller(local, legacy, flags=local_flags)
    ids = {path: route_id(client, scope, path, "agent_chancery") for path, client, scope in (
        (user, "claude", "user"), (local, "codex", "project"))}
    legacy_entries = {ids[path]: {"command": "./old/bin/chancery", "args": ["serve", "--state-dir", str(legacy), *flags]}
                      for path, flags in ((user, user_flags), (local, local_flags))}
    args.policy_file.write_bytes(policy_import(None, legacy_entries)[0])
    options = ("--policy-file", args.policy_file, "--project", project)
    code, plan = _cli_window(args, "migrate", *options, "--dry-run")
    assert code == 0 and len(plan["routes"]) == 6 and all(row["equal"] for row in plan["routes"]), plan
    assert {row["location"] for row in plan["registrations"] if row["disposition"] == "rebind"} == {
        str(user), str(local)}
    approval = ("--approve", plan["approval_sha256"])
    _legacy_caller(local, legacy, flags=user_flags)
    failed, changed = _cli_window(args, "migrate", *options, *approval)
    assert failed == 1 and changed["status"] == "failed" and not args.target_state_dir.exists()
    _legacy_caller(local, legacy, flags=local_flags)
    code, cut = _cli_window(args, "migrate", *options, *approval)
    assert code == 0 and cut["status"] == "paused" and cut["stage"] == "registrations", cut
    candidate = args.target_state_dir
    assert cut["pointer"]["current"] == "releases/v0.2.6"
    assert _cli("cutover-status", "--state-dir", legacy)[1]["cut_id"] == cut["cut_id"]
    with pytest.raises(StateError, match="Unfinished state maintenance"):
        State(candidate, timeout=0.025)
    activate = ("activate", "--state-dir", candidate, "--cut-id", cut["cut_id"])
    stable = str(install / "bin/chancery")
    fixture_bin = tmp_path / "fixture-bin"
    fixture_bin.mkdir()
    fixture_claude = fixture_bin / "claude"
    fixture_claude.write_text("#!/bin/sh\nexit 0\n")
    fixture_claude.chmod(0o700)
    monkeypatch.setenv("PATH", f"{fixture_bin}:/usr/bin:/bin")
    setup = ("setup", "--scope", "user", "--client", "claude", "--install-dir", install, "--project", project)
    code, configured = _command(*setup, "--state-dir", candidate, "--from-state-dir", legacy)
    assert code == 0 and configured["clients"]["claude"]["readback"]["status"] == "configuration_passed", configured
    setup_backup = configured["backup"]
    code, partial = _cli(*activate)
    assert code == 1 and partial["status"] == "paused" and (candidate / "maintenance.json").is_file(), partial
    assert {row["location"]: row["status"] for row in partial["registration_readback"]} == {
        str(user): "verified", str(local): "pending",
    }
    _legacy_caller(local, candidate, command=stable, flags=("--caller-family", "codex", "--route-id", ids[local]))
    hook = project / ".codex/hooks.json"

    def set_hook(root):
        command = shlex.join([stable, "hook", "codex", "--state-dir", str(root)])
        hook.write_text(json.dumps({"hooks": {"Stop": [{"hooks": [{"command": command}]}]}}))

    set_hook(legacy)
    code, static = _cli(*activate)
    assert code == 1 and static["status"] == "paused" and (candidate / "maintenance.json").is_file()
    [local_proof] = [row for row in static["registration_readback"] if row["location"] == str(local)]
    assert local_proof["mcp"] == "verified" and local_proof["hooks"] == "pending"
    set_hook(candidate)
    code, activated = _cli(*activate)
    assert code == 0 and activated["status"] == "activated", activated
    assert not (candidate / "maintenance.json").exists()
    assert _cli("cutover-status", "--state-dir", candidate)[1]["status"] == "activated"
    assert (legacy / "maintenance.json").is_file()
    # If the process stops after committing the receipt but before removing
    # the target fence, the saved receipt still lets the operator finish.
    _fence(candidate, cut["cut_id"], "prepared")
    assert _cli("cutover-status", "--state-dir", candidate)[1]["status"] == "paused"
    code, finished = _cli(*activate)
    assert code == 0 and finished["status"] == "activated"

    args.state_dir, args.target_state_dir = candidate, tmp_path / "restored"
    args.release = "v0.2.5"
    archive = ("--pre-cut-backup", cut["backup"]["path"])
    code, plan = _cli_window(args, "rollback", *archive, "--dry-run")
    assert code == 0 and {row["location"] for row in plan["registrations"] if row["disposition"] == "rebind"} == {
        str(user), str(local),
    }
    code, paused = _cli_window(args, "rollback", *archive, "--approve", plan["approval_sha256"])
    restored = args.target_state_dir
    assert code == 0 and paused["status"] == "paused" and paused["stage"] == "registrations", paused
    assert paused["pointer"]["current"] == "releases/v0.2.5"
    assert (candidate / "maintenance.json").is_file() and (restored / "maintenance.json").is_file()
    code, configured = _command(*setup, "--state-dir", restored, "--from-state-dir", candidate,
                                "--legacy-backup", setup_backup)
    assert code == 0 and configured["clients"]["claude"]["readback"]["status"] == "configuration_passed", configured
    activate = ("activate", "--state-dir", restored, "--cut-id", paused["cut_id"])
    _legacy_caller(local, restored, command=stable, flags=user_flags)
    code, mismatch = _cli(*activate)
    assert code == 1 and mismatch["status"] == "paused" and (restored / "maintenance.json").is_file(), mismatch
    _legacy_caller(local, restored, command=stable, flags=local_flags)
    set_hook(restored)
    code, recovered = _cli(*activate)
    assert code == 0 and recovered["status"] == "restored" and recovered["mode"] == "closed", recovered
    assert not (restored / "maintenance.json").exists() and (candidate / "maintenance.json").is_file()


def test_rollback_missing_archive_is_rejected_without_fencing(tmp_path, private_install, legacy):
    _, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    code, cut = _cli_window(args, "migrate", "--policy-file", args.policy_file)
    assert code == 0 and cut["status"] == "activated", cut
    args.state_dir, args.target_state_dir = args.target_state_dir, tmp_path / "restored"
    args.release = "v0.2.5"
    for flags in (("--dry-run",), ()):
        code, plan = _cli_window(args, "rollback", "--pre-cut-backup", tmp_path / "missing", *flags)
        assert code == 1 and plan["status"] == "failed" and "existing cut archive" in plan["error"], plan
        assert not (args.state_dir / "maintenance.json").exists() and not args.target_state_dir.exists()
        assert (install / "current").readlink() == Path("releases/v0.2.6")


def test_terminal_turn_does_not_clear_an_independent_close_action(tmp_path, private_install, legacy):
    _, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    with _connect(legacy / "store") as db, db:
        db.execute("""
            INSERT INTO action(action_id,task_id,operation_id,turn_id,kind,scope_key,attempt_no,fingerprint,target_json,phase)
            VALUES ('unfinished-close','progressed','progressed','turn-progressed','close','close:progressed',
                    1,?,'{}','attempting')
        """, (digest("unfinished-close"),))
        db.execute("UPDATE turn SET terminal_kind=NULL, terminal_at=NULL WHERE turn_id='turn-explicit-close'")
        db.execute("""
            INSERT INTO interaction VALUES ('awaiting', 'explicit-close', 'explicit-close', 'turn-explicit-close',
                                            '2', 'session/request_permission', 1, '{}', 'pending')
        """)
    code, plan = _cli_window(args, "migrate", "--policy-file", args.policy_file, "--dry-run")
    assert code == 0 and {row["operation_id"] for row in plan["records"]["needs_finalize"]} == {
        "progressed", "explicit-close",
    }, plan
    code, stopped = _cli_window(args, "migrate", "--policy-file", args.policy_file)
    assert code == 1 and "still require finalization" in stopped["error"]
    assert not args.target_state_dir.exists() and not (legacy / "maintenance.json").exists()


@pytest.mark.parametrize("defect", ("unrelated_archive", "no_space"))
def test_rollback_rejects_bad_inputs_before_fences(tmp_path, private_install, legacy, monkeypatch, defect):
    _, install = private_install
    args = _args(tmp_path, legacy)
    args.install_dir = install
    code, before = _cli("backup", "--state-dir", legacy, "--backup-dir", tmp_path / "ordinary")
    assert code == 0, before
    code, cut = _cli_window(args, "migrate", "--policy-file", args.policy_file)
    assert code == 0 and cut["status"] == "activated", cut
    args.state_dir, args.target_state_dir = args.target_state_dir, tmp_path / "restored"
    args.release = "v0.2.5"
    if defect == "unrelated_archive":
        archive, reason = before["backup"], "does not match the candidate generation"
    else:
        archive, reason = cut["backup"]["path"], "Insufficient disk space for"
        faults = tmp_path / "faults"
        faults.mkdir()
        (faults / "sitecustomize.py").write_text(
            "import shutil\nshutil.disk_usage = lambda path: shutil._ntuple_diskusage(1, 1, 0)\n"
        )
        pythonpath = os.pathsep.join(filter(None, (str(faults), os.environ.get("PYTHONPATH"))))
        monkeypatch.setenv("PYTHONPATH", pythonpath)
    for flags in (("--dry-run",), ()):
        code, rejected = _cli_window(args, "rollback", "--pre-cut-backup", archive, *flags)
        assert code == 1 and reason in rejected["error"], rejected
        assert not (args.state_dir / "maintenance.json").exists() and not args.target_state_dir.exists()
        assert (install / "current").readlink() == Path("releases/v0.2.6")


@pytest.mark.parametrize(("client", "scope", "rollback_window"), [
    ("codex", "project", False),
    ("codex", "project", True),
    ("codex", "user", False),
    ("claude", "project", False),
    ("claude", "user", True),
])
def test_activate_requires_every_installed_reminder_hook(tmp_path, private_install, legacy, client, scope,
                                                          rollback_window):
    from chancery.agents.installation import hook_definition
    from chancery.agents.migration import policy_import, route_id

    home, install = private_install
    project = tmp_path / "project"
    project.mkdir()
    if client == "codex":
        base = (project if scope == "project" else home) / ".codex"
        registration, hooks = base / "config.toml", base / "hooks.json"
        flag = "--codex-desktop-notify"
    else:
        base = (project if scope == "project" else home) / ".claude"
        registration = project / ".mcp.json" if scope == "project" else home / ".claude.json"
        hooks = base / "settings.json"
        flag = "--claude-hook-wake"
    hooks.parent.mkdir(parents=True)
    stable = str(install / "bin/chancery")
    identifier = route_id(client, scope, registration, "agent_chancery")
    args = _args(tmp_path, legacy)
    args.install_dir = install
    _legacy_caller(registration, legacy, flags=(flag,))
    entry = {"command": "./old/bin/chancery", "args": ["serve", "--state-dir", str(legacy), flag]}
    args.policy_file.write_bytes(policy_import(None, {identifier: entry})[0])

    options = ("--policy-file", args.policy_file, "--project", project)
    code, preview = _cli_window(args, "migrate", *options, "--dry-run")
    assert code == 0, preview
    code, cut = _cli_window(args, "migrate", *options, "--approve", preview["approval_sha256"])
    assert code == 0 and cut["stage"] == "registrations", cut

    target = args.target_state_dir
    _legacy_caller(registration, target, command=stable, flags=(flag, "--route-id", identifier))
    if rollback_window:
        hooks.write_text(json.dumps(hook_definition(client, stable, target)))
        code, activated = _cli("activate", "--state-dir", target, "--cut-id", cut["cut_id"])
        assert code == 0 and activated["status"] == "activated", activated
        args.state_dir, args.target_state_dir = target, tmp_path / "restored"
        args.release = "v0.2.5"
        options = ("--pre-cut-backup", cut["backup"]["path"])
        code, preview = _cli_window(args, "rollback", *options, "--dry-run")
        assert code == 0, preview
        code, restored = _cli_window(args, "rollback", *options, "--approve", preview["approval_sha256"])
        assert code == 0 and restored["stage"] == "registrations", restored
        target = args.target_state_dir
        _legacy_caller(registration, target, command=stable, flags=(flag,))

    full = hook_definition(client, stable, target)
    if client == "codex":
        partial = {"hooks": {"Stop": full["hooks"]["Stop"]}}
    else:
        # The event itself exists, but one of the installer's two handlers
        # for PostToolUse is absent.
        partial = {"hooks": {**full["hooks"], "PostToolUse": full["hooks"]["PostToolUse"][1:]}}
    activate = ("activate", "--state-dir", target, "--cut-id", cut["cut_id"])
    hooks.write_text(json.dumps(partial))
    code, paused = _cli(*activate)
    [proof] = paused["registration_readback"]
    assert (code, paused["status"], proof["mcp"], proof["hooks"]) == (1, "paused", "verified", "pending"), paused
    assert (target / "maintenance.json").is_file()
    assert _cli("cutover-status", "--state-dir", target)[1]["local_fence"] == "prepared"

    hooks.write_text(json.dumps(full))
    code, opened = _cli(*activate)
    assert code == 0 and opened["status"] == ("restored" if rollback_window else "activated"), opened
    assert opened["registration_readback"][0]["hooks"] == "verified"
    assert not (target / "maintenance.json").exists()


def test_activate_checks_installer_matcher_and_options(tmp_path):
    from chancery.agents.cutover_setup import _hook_readback
    from chancery.agents.installation import hook_definition

    project = tmp_path / "project"
    home = project / ".claude"
    home.mkdir(parents=True)
    state = tmp_path / "state"
    stable = tmp_path / "install/bin/chancery"
    definition = hook_definition("claude", str(stable), state)
    definition["hooks"]["PreToolUse"][0]["matcher"] = "^mcp__agent_chancery__result$"
    definition["hooks"]["Stop"][0]["hooks"][0]["asyncRewake"] = False
    (home / "settings.json").write_text(json.dumps(definition))
    row = {"client": "claude", "project": str(project)}
    assert _hook_readback(row, frozenset({state}), state, stable, enabled=True) == "pending"


def _local_end(head):
    return (head.get("observation_end_basis") or {}).get("local_end")


def _legacy_reads(mcp, provider, original, *, state, reason, written="written", cancel=True):
    task = original["task_id"]
    expected = {**ref(original), "provider": provider, "state": state, "write_status": written,
                "native_prompt_send_unknown": written == "unknown", "prompt_terminal": False, "terminal_kind": None}
    for method, arguments in (("status", {}), ("wait", {"seconds": 0})):
        reply = mcp.call(method, task_id=task, **arguments)
        assert {key: reply[key] for key in expected} == expected, reply
        assert _local_end(reply)["reason"] == reason
        if method == "wait":
            assert not reply["wait_timed_out"]
    if cancel:
        stopped = mcp.call("cancel", task_id=task)
        assert ref(stopped) == ref(original) and not stopped["native_stop_confirmed"], stopped
        assert stopped.get("action_id") is None and stopped.get("delivery") is None, stopped
    return _local_end(reply)


def _v025_nonterminal(lab, command, provider):
    options = dispatch_args(lab, provider, f"legacy-{provider}", f"Original {provider} prompt")
    with use_command(lab, command):
        if provider == "kimi":
            session = "legacy-host-reboot"
            lab.peers.plan(provider, [*startup_steps(provider, lab.workspace, session_id=session),
                                      prompt(session, "original", options["instruction"]), {"gate": "prompt-open"}])
        else:
            lab.peers.plan(provider, [*opening(lab), *turn_steps(), {"gate": "prompt-open"}])
        owner = lab.serve("--codex-binary", BINARIES["codex"])
        accepted_reply = accepted(owner.call("dispatch", **options), provider)
        lab.peers.wait_gate(provider, "prompt-open")
        task = accepted_reply["task_id"]
        live = eventually(lambda: owner.call("status", task_id=task),
                          lambda row: row["write_status"] == "written" and row.get("turn_id")
                          and (provider != "codex" or row["native_start_evidence"]))
        assert live["operation_id"] == accepted_reply["operation_id"] and not live["prompt_terminal"]
        if provider == "kimi":
            assert owner.close() == 0
            state, reason = "interrupted", "controller_stopped"
        else:
            assert owner.kill() == -signal.SIGKILL
            unfinished = terminal_turn(status="inProgress", completed_at=False)
            lab.peers.plan("codex", [*initialize_steps(), *history_steps(
                lab.workspace, turns=[[unfinished]], items={TURN_ID: [[]]}, other_process=True,
            )], connection=2)
            state, reason = "unknown", "original_owner_exited"
        reader = lab.serve("--codex-binary", BINARIES["codex"])
        eventually(lambda: reader.call("status", task_id=task), _local_end)
        local_end = _legacy_reads(reader, provider, live, state=state, reason=reason)
        replay = reader.call("dispatch", **options)
        assert replay["replayed"] and ref(replay) == ref(live), replay
        assert reader.close() == 0
    return SimpleNamespace(provider=provider, original=live, options=options, state=state, reason=reason,
                           local_end=local_end)


def _assert_native_prompts(lab, provider, count=1):
    method = "session/prompt" if provider == "kimi" else "turn/start"
    ledgers = (lab.peers.root / provider).glob("*/ledger.jsonl")
    messages = [message for ledger in ledgers
                for message in lab.peers.received(provider, connection=int(ledger.parent.name))]
    frames = [message for message in messages if message.get("method") == method]
    assert len(frames) == count, frames
    controls = {"session/cancel", "session/close", "turn/interrupt"}
    assert not [message for message in messages if message.get("method") in controls]


def _legacy_prompt_record(root, item):
    prefix, turns = ("codex_", "codex_task_turn") if item.provider == "codex" else ("", "turn")
    with _connect(root / "store", immutable=True) as db:
        row = db.execute(f"""
            SELECT a.action_id,a.attempt_no,a.phase,a.receipt_json,t.native_binding_json,
                   t.connection_id,t.terminal_kind,o.outcome_json,o.request_key
            FROM {prefix}action a JOIN {turns} t USING (task_id,operation_id)
            JOIN {prefix}operation o USING (task_id,operation_id)
            WHERE a.kind='prompt' AND a.task_id=? AND a.operation_id=? AND t.turn_id=?
        """, tuple(item.original[key] for key in ("task_id", "operation_id", "turn_id"))).fetchone()
        assert row["terminal_kind"] is None and row["request_key"] == item.options["request_key"]
        assert "writer_process_identity" not in json.loads(row["native_binding_json"])
        assert json.loads(row["outcome_json"])["observation_end_basis"]["local_end"] == item.local_end
        receipt = json.loads(row["receipt_json"])
        assert receipt["write_status"] == "written"
        scope = (item.original["task_id"], item.original["operation_id"], item.original["turn_id"],
                 row["connection_id"])
        if item.provider == "codex":
            [recorded_at] = db.execute("""
                SELECT recorded_at FROM codex_evidence
                WHERE (task_id,operation_id,turn_id,connection_id,action_id,attempt_no,event_id)=(?,?,?,?,?,?,?)
                  AND kind='native_record'
            """, (*scope, row["action_id"], row["attempt_no"], receipt["write_receipt_ref"]["event_id"])).fetchone()
        else:
            [recorded_at] = db.execute("""
                SELECT time_utc FROM native_event
                WHERE (task_id,operation_id,turn_id,connection_id,seq)=(?,?,?,?,?)
                  AND origin='write_receipt' AND direction='local'
            """, (*scope, receipt["write_ref"]["seq"])).fetchone()
    return dict(row), _utc_micros(recorded_at)


def _utc_micros(iso_time):
    delta = datetime.fromisoformat(iso_time) - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def _boot_at(kind, micros):
    return getattr(native_process, "BootRecord", SimpleNamespace)(kind=kind, sec=micros // 1_000_000,
                                                                usec=micros % 1_000_000)


def _boot_history(first_write, last_write, case="previous_boot"):
    second = 1_000_000
    old_boot, old_stop, current = first_write - 30 * second, last_write + 30 * second, last_write + 60 * second
    if case == "this_boot":
        old_boot, old_stop, current = first_write - 60 * second, first_write - 40 * second, first_write - 20 * second
    elif case == "gap":
        old_stop = first_write - second
    elif case == "at_old_boot":
        old_boot = first_write
    elif case == "at_shutdown":
        old_stop = last_write
    elif case == "at_current_boot":
        old_stop, current = last_write - second, last_write
    login_boot = current + (3 * second if case == "kernel_mismatch" else 0)
    records = [_boot_at("boot", old_boot)]
    if case == "two_previous_boots":
        split = (first_write + last_write) // 2
        assert first_write < split < last_write - 1
        records.extend((_boot_at("shutdown", split), _boot_at("boot", split + 1)))
    records.extend((_boot_at("shutdown", old_stop), _boot_at("boot", login_boot)))
    return getattr(native_process, "BootHistory", SimpleNamespace)(
        boot_uuid_sha256=digest("fixture boot"), sec=current // second, usec=current % second, records=tuple(records),
    )


def _set_boot_evidence(monkeypatch, history, *, local=True):
    monkeypatch.setattr(cutover, "read_boot_history", lambda: history, raising=False)
    monkeypatch.setattr(cutover, "local_volume_identity", lambda root: {
        "filesystem": "apfs", "volume_uuid_sha256": digest("fixture local volume"), "device": root.stat().st_dev,
        "local": True, "internal": True, "removable": False,
    } if local else None, raising=False)


def _drift_kernel_boot(history, microseconds):
    sec, usec = divmod(history.timestamp_us + microseconds, 1_000_000)
    return replace(history, sec=sec, usec=usec)


@pytest.fixture
def historical_window(lab, private_install, monkeypatch, v025_command, capsys):
    from chancery.agents.migration import policy_import, route_id

    inspect_program = getattr(process_recovery, "_legacy_program_evidence", None)

    def controlled_program(path, provider, mode):
        expected = "cli" if provider == "codex" else "acp"
        assert mode == expected and Path(path) == BINARIES[provider], (path, provider, mode)
        assert Path(path).is_file()
        return {"kind": "controlled_stdio_peer", "sha256": digest("controlled stdio peer")}

    # The pinned MCP writer and its journal are real. The stdio peers control only
    # native message timing, so recognize their test executables explicitly.
    monkeypatch.setattr(process_recovery, "_legacy_program_evidence", controlled_program, raising=False)
    home, install = private_install
    for key, value in lab.env.items():
        if key.startswith("XDG_"):
            monkeypatch.setenv(key, value)
    for version, executable in (("v0.2.5", v025_command), ("v0.2.6", lab.command)):
        executable_path = install / "releases" / version / "bin/chancery"
        executable_path.unlink()
        executable_path.symlink_to(executable)
    stable = install / "bin/chancery"
    stable.write_text('#!/bin/sh\nexec "$(dirname "$0")/../current/bin/chancery" "$@"\n')
    location = home / ".claude.json"
    identifier = route_id("claude", "user", location, "agent_chancery")
    _legacy_caller(location, lab.root, command=str(stable))
    entry = json.loads(location.read_text())["mcpServers"]["agent_chancery"]
    args = _args(lab.directory, lab.root)
    args.install_dir = install
    limited = b"schema = 1\n[delegation]\nmax_active = 2\n"
    args.policy_file.write_bytes(policy_import(limited, {identifier: entry})[0])

    def cli(*arguments):
        code = chancery_main(["state", *map(str, arguments)])
        captured = capsys.readouterr()
        assert captured.out, captured.err
        return code, json.loads(captured.out)

    def run(command, *extra, source=lab.root, target=args.target_state_dir):
        flags = ("--policy-file", args.policy_file) if command == "migrate" else ()
        return cli(command, "--state-dir", source, "--target-state-dir", target,
                   "--install-dir", install, "--release", "v0.2.6" if command == "migrate" else "v0.2.5",
                   "--backup-dir", args.backup_dir, *flags, *extra)

    def activate(root, report, *, old=False):
        flags = ("--caller-family", "claude") if old else ("--caller-family", "claude", "--route-id", identifier)
        _legacy_caller(location, root, command=str(stable), flags=flags)
        code, result = cli("activate", "--state-dir", root, "--cut-id", report["cut_id"])
        assert code == 0 and result["status"] == ("restored" if old else "activated"), result

    return SimpleNamespace(run=run, activate=activate, cli=cli, target=args.target_state_dir,
                           backups=args.backup_dir, pointer=install / "current", registration=location,
                           inspect_program=inspect_program)


@pytest.fixture
def kimi_legacy_ended(lab, v025_command):
    item = _v025_nonterminal(lab, v025_command, "kimi")
    item.record, item.written_at = _legacy_prompt_record(lab.root, item)
    return item


def _historical_plan(window, items):
    code, plan = window.run("migrate", "--dry-run")
    assert code == 0, plan
    blocked = plan["records"]["needs_finalize"]
    assert not blocked, [(row["provider"], row.get("finalization_error")) for row in blocked]
    accepted_rows = {row["provider"]: row for row in plan["records"]["other"]}
    for item in items:
        row = accepted_rows[item.provider]
        assert ref(row) == ref(item.original)
        assert row["phase"] == item.record["phase"] and row["request_key"] == item.options["request_key"]
        assert row["finalization"]["reason"] == "original_host_reboot"
    assert plan["approval_required"] and plan["approval_sha256"]
    return plan


def _assert_v026_historical(mcp, item):
    task = item.original["task_id"]
    [turn] = details(mcp, task, "turns", turn_id=item.original["turn_id"])["turns"]
    head = mcp.call("status", task_id=task)
    waited = mcp.call("wait", task_id=task, seconds=0)
    replay = mcp.call("dispatch", **item.options)
    assert replay["replayed"] and not waited["wait_timed_out"]
    for row in (head, waited, turn, replay):
        assert ref(row) == ref(item.original), row
    for row in (head, waited, turn):
        assert row["terminal_kind"] == "native_stop" and row["prompt_terminal"], row
        assert row["stop_reason"] == "interrupted" and row["business_outcome"]["state"] == "unknown", row
        assert row["terminal_basis"]["reason"] == "original_host_reboot", row
    assert _local_end(head) == item.local_end


def test_migrate_legacy_host_reboot_via_both_v025_mcp_writers(
    lab, v025_command, historical_window, kimi_legacy_ended, monkeypatch,
):
    codex = _v025_nonterminal(lab, v025_command, "codex")
    codex.record, codex.written_at = _legacy_prompt_record(lab.root, codex)
    items = (kimi_legacy_ended, codex)
    assert (items[0].record["phase"], items[1].record["phase"]) == ("sent", "confirmed")
    for item in items:
        _assert_native_prompts(lab, item.provider)
    _set_boot_evidence(monkeypatch, _boot_history(items[0].written_at, codex.written_at, "two_previous_boots"))
    window = historical_window
    plan = _historical_plan(window, items)
    finalizations = {row["provider"]: row["finalization"] for row in plan["records"]["other"]}
    boot_intervals = [finalization["write_receipts"][0]["boot_interval"] for finalization in finalizations.values()]
    assert len(boot_intervals) == 2 and boot_intervals[0] != boot_intervals[1]
    with _connect(lab.root / "store", immutable=True) as db:
        [kimi_facts] = db.execute("SELECT facts_json FROM attachment WHERE connection_id=?",
                                  (items[0].record["connection_id"],)).fetchone()
    original_routes = {
        "kimi": json.loads(kimi_facts)["agent_route"],
        "codex": json.loads(codex.record["native_binding_json"])["agent_route"],
    }
    for provider, kind in (("kimi", "kimi_acp_stdio"), ("codex", "codex_private_stdio")):
        assert finalizations[provider]["original_program"] == {
            "path": original_routes[provider]["path"], "route_id": original_routes[provider]["entry_id"],
            "route": kind, "recognition": "controlled_stdio_peer",
        }
    assert _historical_plan(window, items)["approval_sha256"] == plan["approval_sha256"]
    code, failed = window.run("migrate")
    assert code == 1 and failed["status"] == "failed" and not window.target.exists(), failed
    code, cut = window.run("migrate", "--approve", plan["approval_sha256"])
    assert code == 0 and cut["status"] == "paused" and cut["stage"] == "registrations", cut
    assert window.pointer.readlink() == Path("releases/v0.2.6")
    window.activate(window.target, cut)
    mcp = lab.serve("--codex-binary", BINARIES["codex"], root=window.target)
    for item in items:
        _assert_v026_historical(mcp, item)
    capacity = mcp.call("info")["concurrency"]
    assert (capacity["available"], capacity["limit"]) == (2, 2), capacity
    assert mcp.close() == 0
    with _connect(window.target / "store", immutable=True) as db:
        settled = db.execute("""
            SELECT n.provider,n.kind,n.evidence_json,c.state,c.release_basis,c.release_evidence_json,
                   b.state AS business,b.evidence_json AS business_evidence
            FROM v026_native_terminal n
            JOIN v026_capacity c USING (provider,task_id,operation_id)
            JOIN v026_business_outcome b USING (provider,task_id,operation_id)
            ORDER BY n.provider
        """).fetchall()
    assert [row["provider"] for row in settled] == ["codex", "kimi"]
    for row in settled:
        assert (row["kind"], row["state"], row["release_basis"], row["business"]) == (
            "native_stop", "released", "native_terminal", "unknown",
        )
        assert row["evidence_json"] == row["release_evidence_json"] == row["business_evidence"]

    original_archive = Path(cut["backup"]["path"])
    assert read_archive(original_archive)["schema_version"] == 3
    restored = lab.directory / "restored"
    archive_args = ("--pre-cut-backup", original_archive)
    rollback_args = {"source": window.target, "target": restored}
    code, undo = window.run("rollback", "--dry-run", *archive_args, **rollback_args)
    assert code == 0 and undo["changes"] == [] and undo["approval_required"], undo
    assert undo["approval_sha256"] != plan["approval_sha256"]
    code, wrong = window.run("rollback", "--approve", plan["approval_sha256"], *archive_args, **rollback_args)
    assert code == 1 and wrong["status"] == "failed" and not restored.exists(), wrong
    code, undone = window.run("rollback", "--approve", undo["approval_sha256"], *archive_args, **rollback_args)
    assert code == 0 and undone["status"] == "paused" and undone["changes"] == [], undone
    assert read_archive(undone["backup"]["path"])["schema_version"] == 4
    assert window.pointer.readlink() == Path("releases/v0.2.5")
    window.activate(restored, undone, old=True)
    with use_command(lab, v025_command):
        mcp = lab.serve("--codex-binary", BINARIES["codex"], root=restored)
        for item in items:
            local_end = _legacy_reads(mcp, item.provider, item.original, state=item.state, reason=item.reason)
            assert local_end == item.local_end
            replay = mcp.call("dispatch", **item.options)
            assert replay["replayed"] and ref(replay) == ref(item.original), replay
            assert _legacy_prompt_record(restored, item) == (item.record, item.written_at)
            _assert_native_prompts(lab, item.provider)
        assert mcp.close() == 0


@pytest.mark.parametrize("case", [
    "this_boot", "kernel_mismatch", "gap", "at_old_boot", "at_shutdown", "at_current_boot",
    "non_local", "replaced_inode", "replaced_token", "unverified_launcher",
])
def test_legacy_host_reboot_requires_bounded_local_original_write(
    lab, historical_window, kimi_legacy_ended, monkeypatch, case,
):
    item = kimi_legacy_ended
    task = item.original["task_id"]
    original_lock = lab.root / "locks" / f"task-{task}.lock"
    if case == "replaced_inode":
        _lock_replacement(original_lock).replace(original_lock)
    elif case == "replaced_token":
        original_lock.write_bytes(b"b" * 32 + b"\n")
    elif case == "unverified_launcher":
        monkeypatch.setattr(process_recovery, "_legacy_program_evidence", historical_window.inspect_program)
    _set_boot_evidence(monkeypatch, _boot_history(item.written_at, item.written_at, case),
                       local=case != "non_local")
    window = historical_window
    code, report = window.run("migrate", "--dry-run")
    if case in {"replaced_inode", "replaced_token"}:
        assert code == 1, report
    else:
        assert code == 0, report
    [unresolved] = report["records"]["needs_finalize"]
    assert ref(unresolved) == ref(item.original), unresolved
    assert unresolved.get("task_lock") or unresolved.get("finalization_error"), unresolved
    assert not report["records"]["other"]
    code, refused_cut = window.run("migrate")
    assert code == 1 and refused_cut["status"] == "failed", refused_cut
    assert not (lab.root / "maintenance.json").exists() and not window.target.exists()
    assert window.pointer.readlink() == Path("releases/v0.2.5")
    _assert_native_prompts(lab, "kimi")


@pytest.mark.parametrize("change", ["exclusive", "checkpoint", "reacquired_lock", "volume"])
def test_legacy_host_reboot_rechecks_approved_evidence_before_archiving(
    lab, historical_window, kimi_legacy_ended, monkeypatch, change,
):
    item = kimi_legacy_ended
    time = item.written_at
    intact = _boot_history(time, time)
    changed = type(intact)(boot_uuid_sha256=digest("changed boot"), sec=intact.sec,
                           usec=intact.usec, records=intact.records)
    _set_boot_evidence(monkeypatch, intact)
    window = historical_window
    plan = _historical_plan(window, [item])
    local_volume = cutover.local_volume_identity

    @contextmanager
    def mutate_exclusive(root, *args, **kwargs):
        with original_exclusive(root, *args, **kwargs) as lock:
            if root == lab.root:
                if change == "exclusive":
                    _set_boot_evidence(monkeypatch, changed)
                else:
                    monkeypatch.setattr(cutover, "local_volume_identity",
                                        lambda path: local_volume(path) | {"volume_uuid_sha256": digest("changed volume")})
            yield lock

    def mutate_checkpoint(store):
        original_checkpoint(store)
        if store == lab.root / "store":
            _set_boot_evidence(monkeypatch, changed)

    original_exclusive, original_checkpoint = cutover._exclusive, cutover.checkpoint
    lock = lab.root / "locks" / f"task-{item.original['task_id']}.lock"
    if change in {"exclusive", "volume"}:
        monkeypatch.setattr(cutover, "_exclusive", mutate_exclusive)
    elif change == "checkpoint":
        monkeypatch.setattr(cutover, "checkpoint", mutate_checkpoint)
    with _lock_holder(lock) if change == "reacquired_lock" else nullcontext():
        code, failed = window.run("migrate", "--approve", plan["approval_sha256"])
        assert code == 1 and failed.get("error"), failed
        if change == "reacquired_lock":
            [row] = failed["records"]["needs_finalize"]
            assert ref(row) == ref(item.original) and row["writer"] == "task_lock_held", failed
    assert window.pointer.readlink() == Path("releases/v0.2.5")
    assert not window.backups.exists()
    if change == "checkpoint":
        assert (lab.root / "maintenance.json").is_file() and (window.target / "maintenance.json").is_file()
    else:
        assert not (lab.root / "maintenance.json").exists() and not window.target.exists()
    _assert_native_prompts(lab, "kimi")


def test_legacy_host_reboot_requires_separate_approvals_without_registrations(
    lab, historical_window, kimi_legacy_ended, monkeypatch,
):
    item = kimi_legacy_ended
    window = historical_window
    window.registration.unlink()
    _set_boot_evidence(monkeypatch, _boot_history(item.written_at, item.written_at))
    plan = _historical_plan(window, [item])
    assert plan["affected_registrations"] == [] and plan["registrations"] == []
    code, refused_cut = window.run("migrate")
    assert code == 1 and "with --approve" in refused_cut["error"] and not window.target.exists(), refused_cut
    code, cut = window.run("migrate", "--approve", plan["approval_sha256"])
    assert code == 0 and cut["status"] == "activated", cut
    restored = lab.directory / "restored-without-registration"
    options = ("--pre-cut-backup", cut["backup"]["path"])
    roots = {"source": window.target, "target": restored}
    code, preview = window.run("rollback", "--dry-run", *options, **roots)
    assert code == 0 and preview["approval_required"] and preview["changes"] == [], preview
    code, refused_rollback = window.run("rollback", *options, **roots)
    assert code == 1 and "with --approve" in refused_rollback["error"] and not restored.exists(), refused_rollback
    code, undone = window.run("rollback", "--approve", preview["approval_sha256"], *options, **roots)
    assert code == 0 and undone["status"] == "restored", undone
    assert _legacy_prompt_record(restored, item) == (item.record, item.written_at)


@pytest.mark.parametrize(("when", "drift_us"), [("before_migrate", 1_900_000), ("checkpoint", 1)])
def test_legacy_host_reboot_approval_survives_boot_sample_drift(
    lab, historical_window, kimi_legacy_ended, monkeypatch, when, drift_us,
):
    item = kimi_legacy_ended
    intact = _boot_history(item.written_at, item.written_at)
    drifted = _drift_kernel_boot(intact, drift_us)
    _set_boot_evidence(monkeypatch, intact)
    window = historical_window
    plan = _historical_plan(window, [item])
    checkpoint = cutover.checkpoint

    def checkpoint_then_drift(store):
        checkpoint(store)
        if store == lab.root / "store":
            _set_boot_evidence(monkeypatch, drifted)

    if when == "checkpoint":
        monkeypatch.setattr(cutover, "checkpoint", checkpoint_then_drift)
    else:
        _set_boot_evidence(monkeypatch, drifted)
    code, cut = window.run("migrate", "--approve", plan["approval_sha256"])
    assert code == 0 and cut["stage"] == "registrations", cut
    assert cut["approval_sha256"] == plan["approval_sha256"]
    assert cut["legacy_finalizations_sha256"] == plan["legacy_finalizations_sha256"]
    assert cut["records"]["other"][0]["finalization"] == plan["records"]["other"][0]["finalization"]
    observed = cut["boot_observation"]
    assert (observed["sec"], observed["usec"]) == (drifted.sec, drifted.usec)
    window.activate(window.target, cut)
    with _connect(window.target / "store", immutable=True) as db:
        [raw] = db.execute("SELECT evidence_json FROM v026_native_terminal").fetchone()
    evidence = json.loads(raw)
    boot = evidence["legacy_finalization"]["boot"]
    assert boot["kernel_time_within_tolerance"] is True and "sec" not in boot and "usec" not in boot
    assert evidence["boot_observation"] == observed
    _assert_native_prompts(lab, "kimi")


@pytest.mark.parametrize("interruption", ["fence", "legacy_approval", "candidate", "archive_missing", "clock", "lock"])
def test_legacy_host_reboot_rollback_from_paused_source(
    lab, historical_window, kimi_legacy_ended, monkeypatch, v025_command, interruption,
):
    item = kimi_legacy_ended
    intact = _boot_history(item.written_at, item.written_at)
    _set_boot_evidence(monkeypatch, intact)
    window = historical_window
    drifted = _drift_kernel_boot(intact, 1 if interruption == "legacy_approval" else 2_000_001)
    checkpoint = cutover.checkpoint
    current_proof = cutover._legacy_reboot_proof
    task_lock = lab.root / "locks" / f"task-{item.original['task_id']}.lock"

    def stop(*_args, **_kwargs):
        raise OSError("synthetic cut interruption")

    def proof_with_raw_boot_time(db, source, row, lock, volume, history):
        proof = current_proof(db, source, row, lock, volume, history)
        sample = history()
        boot = proof["boot"]
        return proof | {"version": 1, "boot": {
            "uuid_sha256": boot["uuid_sha256"], "record": boot["record"], "sec": sample.sec, "usec": sample.usec,
        }}

    with monkeypatch.context() as patch:
        if interruption == "legacy_approval":
            # Reproduce the old approval and fence before returning to the
            # current proof format for recovery.
            patch.setattr(cutover, "_legacy_reboot_proof", proof_with_raw_boot_time)
        plan = _historical_plan(window, [item])
        if interruption in {"legacy_approval", "clock", "lock"}:
            def interrupt_after_checkpoint(store):
                checkpoint(store)
                if store == lab.root / "store":
                    if interruption == "lock":
                        _lock_replacement(task_lock).replace(task_lock)
                    else:
                        _set_boot_evidence(patch, drifted)

            patch.setattr(cutover, "checkpoint", interrupt_after_checkpoint)
        elif interruption == "fence":
            patch.setattr(cutover, "_save_receipt", stop)
        else:
            patch.setattr(cutover, "_build_target", stop)
        code, interrupted = window.run("migrate", "--approve", plan["approval_sha256"])
    has_archive = interruption in {"candidate", "archive_missing"}
    assert code == 1 and interrupted["status"] == "paused", interrupted
    if interruption == "fence":
        assert interrupted["stage"] == "fence"
        assert not (lab.root / cutover.RECEIPT).exists()
    else:
        assert interrupted["stage"] == ("candidate_generation" if has_archive else "pre_cut_backup")
    assert window.backups.exists() == has_archive
    errors = {"legacy_approval": cutover.REBOOT_APPROVAL_ERROR, "clock": cutover.REBOOT_APPROVAL_ERROR,
              "lock": cutover.LOCK_IDENTITY_ERROR}
    expected_error = errors.get(interruption, "synthetic cut interruption")
    assert interrupted["error"] == expected_error
    assert window.pointer.readlink() == Path("releases/v0.2.5")
    _set_boot_evidence(monkeypatch, drifted)

    restored = lab.directory / "restored-after-interruption"
    if interruption == "archive_missing":
        archive = Path(interrupted["backup"]["path"])
        archive.rename(archive.with_suffix(".excluded"))
        code, rejected = window.run("rollback", "--dry-run", "--pre-cut-backup", archive, target=restored)
        assert code == 1 and "existing cut archive" in rejected["error"], rejected
        has_archive = False
    code, preview = window.run("rollback", "--dry-run", target=restored)
    assert code == 0 and preview["archive_status"] == (
        "verified" if has_archive else "will_create_from_paused_source"
    ), preview
    assert preview["cut_id"] == interrupted["cut_id"]
    assert preview["approval_required"] and preview["approval_sha256"] != plan["approval_sha256"]
    [preserved] = preview["records"]["needs_finalize"]
    assert ref(preserved) == ref(item.original) and "finalization" not in preserved
    if interruption == "lock":
        assert preserved["task_lock"]["matches"]["inode"] is False
        with _lock_holder(task_lock):
            code, refused = window.run("rollback", "--approve", preview["approval_sha256"], target=restored)
        assert code == 1 and "task lock is held" in refused["error"] and not restored.exists(), refused
    code, refused = window.run("rollback", "--approve", plan["approval_sha256"], target=restored)
    assert code == 1 and "with --approve" in refused["error"] and not restored.exists(), refused
    code, undone = window.run("rollback", "--approve", preview["approval_sha256"], target=restored)
    assert code == 0 and undone["status"] == "paused" and undone["changes"] == [], undone
    window.activate(restored, undone, old=True)
    assert read_archive(undone["pre_cut_backup"]["path"])["schema_version"] == 3
    if has_archive:
        assert undone["pre_cut_backup"] == interrupted["backup"]
    with use_command(lab, v025_command):
        restored_mcp = lab.serve(root=restored)
        assert _legacy_reads(restored_mcp, "kimi", item.original, state=item.state, reason=item.reason) == item.local_end
        replay = restored_mcp.call("dispatch", **item.options)
        assert replay["replayed"] and ref(replay) == ref(item.original), replay
        assert restored_mcp.close() == 0
    assert _legacy_prompt_record(restored, item) == (item.record, item.written_at)
    retry_target = lab.directory / "retry-migration"
    code, refused = window.run("migrate", "--dry-run", target=retry_target)
    assert code == 1 and "paused cutover" in refused["error"], refused
    code, refused = window.run("migrate", "--approve", plan["approval_sha256"], target=retry_target)
    assert code == 1 and "paused cutover" in refused["error"], refused
    _set_boot_evidence(monkeypatch, intact)
    code, fresh = window.run("migrate", "--dry-run", source=restored, target=retry_target)
    assert code == 0 and fresh["approval_sha256"] != plan["approval_sha256"], fresh
    [unresolved] = fresh["records"]["needs_finalize"]
    assert ref(unresolved) == ref(item.original)
    code, refused = window.run("migrate", "--approve", plan["approval_sha256"], source=restored, target=retry_target)
    assert code == 1 and "with --approve" in refused["error"] and not retry_target.exists(), refused
    _assert_native_prompts(lab, "kimi")


@pytest.mark.skipif(sys.platform != "darwin", reason="Needs Darwin's task lock creation time")
def test_legacy_host_reboot_distinguishes_compaction_from_cold_rebind(
    lab, v025_command, historical_window, kimi_legacy_ended, monkeypatch,
):
    item = kimi_legacy_ended
    task = item.original["task_id"]
    lock = _lock_identity(lab.root, "task", task)
    rebound = lab.directory / "cold-copy"
    with use_command(lab, v025_command):
        compressed = lab.cli("state", "compact", "--state-dir", lab.root,
                             "--backup-dir", lab.directory / "compact-backup")
        assert compressed.returncode == 0, compressed.stderr
        archived = json.loads(compressed.stdout)
        assert archived["generation"]["install_epoch"] > 1
        restored = lab.cli("state", "restore", "--state-dir", rebound, "--backup", archived["previous_state_backup"])
        assert restored.returncode == 0, restored.stderr
    assert _lock_identity(lab.root, "task", task) == lock
    assert _lock_identity(rebound, "task", task) != lock
    _set_boot_evidence(monkeypatch, _boot_history(item.written_at, item.written_at))
    _historical_plan(historical_window, [item])
    code, preview = historical_window.run("migrate", "--dry-run", source=rebound)
    assert code == 0, preview
    [row] = preview["records"]["needs_finalize"]
    assert ref(row) == ref(item.original) and "created after" in row["finalization_error"], preview
    _assert_native_prompts(lab, "kimi")


def test_legacy_host_reboot_preserves_actual_send_unknown(lab, v025_command, historical_window, monkeypatch):
    arm = lab.directory / "arm-lost-write"
    witness = lab.directory / "witness-lost-write"
    fault = Path(__file__).resolve().parents[1] / "fixtures" / "journal_faults"
    env = {"PYTHONPATH": str(fault), "CHANCERY_TEST_JOURNAL_CUT": str(arm)}
    session = "legacy-unknown-after-write"
    options = dispatch_args(lab, "kimi", "uncertain-key", "Original uncertain prompt")
    lab.peers.plan("kimi", [*startup_steps("kimi", lab.workspace, session_id=session),
                            prompt(session, "original", options["instruction"]), {"gate": "seen-uncertain"}])
    with use_command(lab, v025_command):
        owner = lab.serve(env=env)
        arm.write_text(json.dumps({"point": "after_prompt_write", "witness": str(witness)}))
        owner.begin_call("dispatch", **options)
        lab.peers.wait_gate("kimi", "seen-uncertain")
        assert owner.process.wait(timeout=5) == 77
        [prompt_frame] = lab.peers.received("kimi", method="session/prompt")
        assert json.loads(witness.read_text())["native_id"] == prompt_frame["id"]
        reader = lab.serve()
        old = reader.call("dispatch", **options)
        assert old["replayed"] and old["native_prompt_send_unknown"], old
        task = old["task_id"]
        ended = eventually(lambda: reader.call("status", task_id=task), _local_end)
        assert ended["write_status"] == "unknown" and not ended["prompt_terminal"], ended
        assert reader.close() == 0

    observed_at = _utc_micros(_local_end(ended)["recorded_at"])
    _set_boot_evidence(monkeypatch, _boot_history(observed_at, observed_at))
    window = historical_window
    code, plan = window.run("migrate", "--dry-run")
    assert code == 0 and not plan["records"]["needs_finalize"], plan
    [record] = plan["records"]["send_unknown"]
    assert ref(record) == ref(ended) and record["request_key"] == options["request_key"]
    assert not plan["records"]["other"]
    code, cut = window.run("migrate", "--approve", plan["approval_sha256"])
    assert code == 0 and cut["status"] == "paused", cut
    window.activate(window.target, cut)
    mcp = lab.serve(root=window.target)
    replay = mcp.call("dispatch", **options)
    assert replay["replayed"] and replay["native_prompt_send_unknown"] and ref(replay) == ref(ended), replay
    capacity = mcp.call("info")["concurrency"]
    assert (capacity["available"], capacity["limit"]) == (1, 2), capacity
    assert mcp.close() == 0
    with _connect(window.target / "store", immutable=True) as db:
        [held] = db.execute("SELECT state FROM v026_capacity WHERE operation_id=?", (ended["operation_id"],))
        assert held["state"] == "held_unknown"
        assert not db.execute("SELECT 1 FROM v026_native_terminal WHERE operation_id=?",
                              (ended["operation_id"],)).fetchone()
    _assert_native_prompts(lab, "kimi")


def test_legacy_host_reboot_keeps_existing_native_terminal(lab, v025_command, historical_window, monkeypatch):
    session = "legacy-already-ended"
    lab.peers.plan("kimi", [*startup_steps("kimi", lab.workspace, session_id=session),
                            prompt(session, "original"), native_result("original", stopReason="end_turn")])
    with use_command(lab, v025_command):
        owner = lab.serve()
        first = accepted(owner.dispatch("kimi"), "kimi")
        terminal = eventually(lambda: owner.call("wait", task_id=first["task_id"], seconds=0),
                              lambda row: row["prompt_terminal"])
        assert terminal["stop_reason"] == "end_turn" and owner.close() == 0
    _set_boot_evidence(monkeypatch, None, local=False)
    code, preview = historical_window.run("migrate", "--dry-run")
    assert code == 0 and preview["records"]["needs_finalize"] == [], preview
    [row] = preview["records"]["other"]
    assert ref(row) == ref(terminal) and "finalization" not in row
    code, cut = historical_window.run("migrate", "--approve", preview["approval_sha256"])
    assert code == 0 and cut["status"] == "paused", cut
    historical_window.activate(historical_window.target, cut)
    mcp = lab.serve(root=historical_window.target)
    head = mcp.call("status", task_id=first["task_id"])
    assert ref(head) == ref(terminal) and head["prompt_terminal"] and head["stop_reason"] == "end_turn", head
    assert (head.get("terminal_basis") or {}).get("reason") != "original_host_reboot"
    assert mcp.close() == 0
    _assert_native_prompts(lab, "kimi")
