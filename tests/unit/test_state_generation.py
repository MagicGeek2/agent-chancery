"""Read and open an installed generation while a committed WAL cut changes."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from io import BytesIO, TextIOWrapper
import json
import os
from pathlib import Path
import sqlite3
from threading import Event
import sys
from uuid import uuid4

import pytest

from chancery.cli import main
from chancery.policy.store import policy_snapshot
from chancery.state import DATABASE, StateError, archive, maintenance, readonly
from chancery.state.classify import MODEB_FORMAT, classify_root
from chancery.state import generation
from chancery.state.generation import open_state
from chancery.state.modeb_store import ModeBState
from chancery.state.modeb_schema import read_meta


def _tree(root):
    return {path.relative_to(root): None if path.is_dir() else path.read_bytes() for path in root.rglob("*")}


def _change_while_copying_wal(monkeypatch, root, writer, change):
    wal = root / "store" / (DATABASE + "-wal")
    inode = wal.stat()
    digest = archive.digest_stream
    clone = readonly._FCLONEFILEAT
    after_commit = {}

    def commit_once():
        if not after_commit:
            with writer:
                writer.execute(*change)
            after_commit.update(_tree(root))

    def digest_and_commit(stream, size=None, output=None):
        result = digest(stream, size, output)
        if output is not None and not after_commit and os.path.samestat(os.fstat(stream.fileno()), inode):
            commit_once()
        return result

    monkeypatch.setattr(archive, "digest_stream", digest_and_commit)
    if clone is not None:
        def clone_and_commit(src_fd, dst_dfd, name, flags):
            rc = clone(src_fd, dst_dfd, name, flags)
            if rc == 0 and not after_commit and os.path.samestat(os.fstat(src_fd), inode):
                commit_once()
            return rc

        monkeypatch.setattr(readonly, "_FCLONEFILEAT", clone_and_commit)
    return after_commit


def _update_epoch(epoch):
    return ("UPDATE state_meta SET value=json_set(value,'$.install_epoch',?) "
            "WHERE ns='generation' AND k='identity'", (epoch,))
@pytest.mark.parametrize("entry", ["classify", "report"])
def test_read_only_entry_retries_committed_wal_without_source_writes(tmp_path, monkeypatch, capsys, entry):
    root = tmp_path / "state"
    open_state(root).close()
    with closing(sqlite3.connect(root / "store" / DATABASE)) as writer:
        writer.execute("PRAGMA wal_autocheckpoint=0")
        with writer:
            writer.execute(*_update_epoch(2))
        after_commit = _change_while_copying_wal(monkeypatch, root, writer, _update_epoch(3))
        if entry == "classify":
            classified = classify_root(root)
            assert classified.generation_format == MODEB_FORMAT, classified.reason
            assert classified.install_epoch == 3
        else:
            assert main(["usage", "report", "--state-dir", str(root)]) == 0
            assert json.loads(capsys.readouterr().out)["records"] == []
        assert after_commit and _tree(root) == after_commit


@pytest.mark.parametrize("entry", ["codex", "watch"])
def test_host_hook_reads_committed_wal_after_concurrent_publication(tmp_path, monkeypatch, capsys, entry):
    root = tmp_path / "state"
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    open_state(root).close()
    with closing(sqlite3.connect(root / "store" / DATABASE)) as writer:
        writer.execute("PRAGMA wal_autocheckpoint=0")
        with writer:
            writer.execute(*_update_epoch(2))
        after_commit = _change_while_copying_wal(monkeypatch, root, writer, _update_epoch(3))
        if entry == "codex":
            thread = str(uuid4())
            request = json.dumps({"hook_event_name": "UserPromptSubmit", "session_id": thread, "turn_id": "offline-turn"})
            with TextIOWrapper(BytesIO(request.encode())) as stdin:
                monkeypatch.setattr(sys, "stdin", stdin)
                assert main(["hook", "codex", "--state-dir", str(root)]) == 0
            assert writer.execute("""
                SELECT json_extract(value,'$.install_epoch'),json_extract(value,'$.state') FROM state_meta
                WHERE ns='host' AND k LIKE ?
            """, (f"turn/{thread}/%",)).fetchall() == [(3, "busy:offline-turn")]
        else:
            assert main(["hook", "watch", "--state-dir", str(root), "--ticket", "missing-ticket"]) == 0
            assert json.loads(capsys.readouterr().out)["state"] == "watch_binding_unverified"
        assert after_commit
        assert read_meta(writer, "generation", "identity")["install_epoch"] == 3


def test_recover_interrupted_switch_after_the_original_store_moved(tmp_path, monkeypatch, capsys):
    root = tmp_path / "state"
    inventory = {"v": 1, "observed_us": 1, "settings": {"cc_switch_consent": "no"}}
    with open_state(root) as state, state.write() as tx:
        tx.put_meta("inventory", "config/settings", inventory)
        original = state.generation
    rename = maintenance._rename

    def interrupt(current, source, destination):
        rename(current, source, destination)
        if source == root / "store":
            raise OSError("interrupted after moving the original store")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_rename", interrupt)
        assert main(["state", "compact", "--state-dir", str(root)]) == 1
    assert "moving the original store" in capsys.readouterr().err
    assert not (root / "store").exists()
    interrupted = _tree(root)
    assert classify_root(root).kind == "abnormal"
    with pytest.raises(StateError, match="maintenance"):
        open_state(root)
    assert _tree(root) == interrupted

    maintenance.recover_interrupted_switch(root)
    with open_state(root) as state, state.read() as db:
        assert state.generation == original
        assert read_meta(db, "inventory", "config/settings") == inventory
    assert not (root / maintenance.MARKER).exists()


def test_cold_restore_rollback_can_initialize_the_empty_target(tmp_path, monkeypatch, capsys):
    root, target = tmp_path / "source", tmp_path / "target"
    open_state(root).close()
    assert main(["state", "backup", "--state-dir", str(root)]) == 0
    backup = json.loads(capsys.readouterr().out)["backup"]
    mark = maintenance._mark

    def interrupt(current, marker):
        mark(current, marker)
        if current == target and marker["phase"] == "prepared":
            stage = current / f".maintenance-{marker['token']}.new"
            (stage / "policy.toml").write_bytes(b"corrupt staged policy")
            raise OSError("interrupted cold restore after prepare")

    with monkeypatch.context() as patch:
        patch.setattr(maintenance, "_mark", interrupt)
        assert main(["state", "restore", "--state-dir", str(target), "--backup", backup]) == 1
    assert "interrupted cold restore after prepare" in capsys.readouterr().err
    maintenance.recover_interrupted_switch(target)
    assert set(_tree(target)) == {Path("locks"), Path("locks/maintenance.lock")}
    assert classify_root(target).kind == "empty"
    with open_state(target) as initialized:
        assert policy_snapshot(initialized).document.permissions["agy"].default == "native"
    assert classify_root(target).kind == MODEB_FORMAT


def test_direct_modeb_open_refuses_non_wal_database_without_changes(tmp_path):
    root = tmp_path / "state"
    open_state(root).close()
    with closing(sqlite3.connect(root / "store" / DATABASE)) as db:
        assert db.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
    before = _tree(root)
    with pytest.raises(StateError, match="not in WAL mode"):
        ModeBState.open(root)
    assert _tree(root) == before


def test_usage_report_on_missing_root_does_not_create_state(tmp_path, capsys):
    root = tmp_path / "unused"
    assert main(["usage", "report", "--state-dir", str(root)]) == 0
    assert json.loads(capsys.readouterr().out)["records"] == []
    assert not root.exists()


def test_state_init_selects_generation_for_empty_root(tmp_path, capsys):
    root = tmp_path / "state"
    args = ["state", "init", "--state-dir", str(root)]
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out)["generation_format"] == MODEB_FORMAT
    assert classify_root(root).generation_format == MODEB_FORMAT
    with closing(open_state(root)):
        pass
    assert classify_root(root).generation_format == MODEB_FORMAT


def test_concurrent_default_opens_share_one_initialized_root(tmp_path, monkeypatch):
    root = tmp_path / "state"
    tree_created, reader_waiting, continue_install = Event(), Event(), Event()
    create_tree = ModeBState._create_tree
    flock_try = generation._flock_try

    def pause_after_creating_tree(state):
        create_tree(state)
        tree_created.set()
        assert continue_install.wait(5)

    def observe_lock(fd, mode):
        acquired = flock_try(fd, mode)
        if not acquired:
            reader_waiting.set()
        return acquired

    def open_and_read():
        with closing(open_state(root)) as state:
            return state.generation, policy_snapshot(state).revision

    monkeypatch.setattr(ModeBState, "_create_tree", pause_after_creating_tree)
    monkeypatch.setattr(generation, "_flock_try", observe_lock)
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(open_and_read)
        try:
            assert tree_created.wait(5)
            second = executor.submit(open_and_read)
            assert reader_waiting.wait(5)
        finally:
            continue_install.set()
        assert first.result(timeout=5) == second.result(timeout=5)
