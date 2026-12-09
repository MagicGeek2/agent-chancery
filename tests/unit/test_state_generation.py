"""Read and open an installed generation while a committed WAL cut changes."""

from contextlib import closing
from io import BytesIO
import json
import os
import sqlite3
from uuid import uuid4

import pytest

from chancery.cli import main
from chancery.hosts import codex, watch
from chancery.state import DATABASE, StateError, archive, maintenance
from chancery.state.classify import LEGACY_FORMAT, MODEB_FORMAT, classify_root
from chancery.state.generation import open_state


def _tree(root):
    return {path.relative_to(root): None if path.is_dir() else path.read_bytes() for path in root.rglob("*")}


def _change_while_copying_wal(monkeypatch, root, writer, change):
    wal = root / "store" / (DATABASE + "-wal")
    inode = wal.stat()
    digest = archive.digest_stream
    after_commit = {}

    def digest_and_commit(stream, size=None, output=None):
        result = digest(stream, size, output)
        if output is not None and not after_commit and os.path.samestat(os.fstat(stream.fileno()), inode):
            with writer:
                writer.execute(*change)
            after_commit.update(_tree(root))
        return result

    monkeypatch.setattr(archive, "digest_stream", digest_and_commit)
    return after_commit


def _update_epoch(generation, epoch):
    if generation == MODEB_FORMAT:
        return ("UPDATE state_meta SET value=json_set(value,'$.install_epoch',?) "
                "WHERE ns='generation' AND k='identity'", (epoch,))
    return "UPDATE state_meta SET install_epoch=?", (epoch,)


@pytest.mark.parametrize("generation", [LEGACY_FORMAT, MODEB_FORMAT])
@pytest.mark.parametrize("entry", ["classify", "report"])
def test_read_only_entry_retries_committed_wal_without_source_writes(tmp_path, monkeypatch, capsys, entry, generation):
    root = tmp_path / "state"
    open_state(root, requested=generation).close()
    with closing(sqlite3.connect(root / "store" / DATABASE)) as writer:
        writer.execute("PRAGMA wal_autocheckpoint=0")
        with writer:
            writer.execute(*_update_epoch(generation, 2))
        after_commit = _change_while_copying_wal(monkeypatch, root, writer, _update_epoch(generation, 3))
        if entry == "classify":
            classified = classify_root(root)
            assert classified.generation_format == generation, classified.reason
            assert classified.install_epoch == 3
        else:
            assert main(["usage", "report", "--state-dir", str(root), "--state-generation", generation]) == 0
            assert json.loads(capsys.readouterr().out)["records"] == []
        assert after_commit and _tree(root) == after_commit


def test_usage_report_on_missing_root_does_not_create_state(tmp_path, capsys):
    root = tmp_path / "unused"
    assert main(["usage", "report", "--state-dir", str(root)]) == 0
    assert json.loads(capsys.readouterr().out)["records"] == []
    assert not root.exists()


@pytest.mark.parametrize("entry", ["codex", "watch"])
def test_legacy_hook_opens_state_after_wal_changes(tmp_path, monkeypatch, entry):
    root = tmp_path / "state"
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    open_state(root).close()
    with closing(sqlite3.connect(root / "store" / DATABASE)) as writer:
        writer.execute("PRAGMA wal_autocheckpoint=0")
        with writer:
            writer.execute("UPDATE v025_settings SET managed_paths_json='{\"route\":\"first\"}'")
        change = "UPDATE v025_settings SET managed_paths_json=?", ('{"route":"second"}',)
        after_commit = _change_while_copying_wal(monkeypatch, root, writer, change)
        output = BytesIO()
        if entry == "codex":
            thread = str(uuid4())
            assert codex.hook(root, {"hook_event_name": "UserPromptSubmit", "session_id": thread,
                                     "turn_id": "test-turn"}, output) == 0
            assert writer.execute("SELECT phase FROM codex_turn WHERE host_session=?", (thread,)).fetchone() == ("busy",)
        else:
            assert watch.run_ticket(root, "missing-ticket", output, environ={}) == 0
            assert json.loads(output.getvalue())["state"] == "watch_binding_unverified"
        assert after_commit


def test_legacy_open_recovers_the_store_after_old_moved(tmp_path, monkeypatch, capsys):
    root = tmp_path / "state"
    open_state(root).close()
    original = classify_root(root)
    rename = maintenance._rename

    def interrupt(root, source, destination):
        rename(root, source, destination)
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
        open_state(root, allow_upgrade=False)
    assert _tree(root) == interrupted

    with closing(open_state(root)) as state:
        assert state.state_root_id == original.state_root_id
        assert state.retirement_generation["install_epoch"] == original.install_epoch
    assert not (root / "maintenance.json").exists()
