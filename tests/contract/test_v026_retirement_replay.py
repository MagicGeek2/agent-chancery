"""Exercise a released task lock whose SQLite receipt cannot commit before EOF."""

from contextlib import closing
import json
from pathlib import Path

import pytest

from chancery.state import State
from chancery.state.archive import read_archive
from tests.contract.mcp_cases import accepted, db_read, details, eventually, prompt, ref, settled
from tests.contract.test_v026_admission_contention import locked_writer, plan_prompts
from tests.contract.v024_cases import V026_PROVIDERS, connect
from tests.unit.codex_service_cases import child_probe


def _pause_seal(lab, *, fail=False, large_tree=False):
    reached, release = (lab.directory / name for name in ("retirement-prepared", "allow-retirement-seal"))
    env = child_probe(lab, f"""
        import errno
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.native.codex.resources import CodexProcessTree
        from chancery.state.retirement import Receipt

        seal = Receipt.seal
        def pause(self, directory_fd, released_at):
            Path({str(reached)!r}).touch()
            deadline = monotonic() + 10
            while not Path({str(release)!r}).exists():
                assert monotonic() < deadline, "retirement seal was never permitted"
                sleep(.01)
            if {fail!r}:
                raise OSError(errno.ENOSPC, "injected disk full at the retirement seal")
            return seal(self, directory_fd, released_at)
        Receipt.seal = pause
        if {large_tree!r}:
            wait_for_exit = CodexProcessTree.wait_for_exit
            def expanded_tree(self, *args, **kwargs):
                return wait_for_exit(self, *args, **kwargs) | {{"codex_child_processes": [
                    {{"pid": n, "parent_pid": 0, "role": "native_child", "exit_state": "exited"}}
                    for n in range(768)
                ]}}
            CodexProcessTree.wait_for_exit = expanded_tree
    """, name="retirement-seal")
    return env, reached, release


def _start(lab, provider, env):
    method = plan_prompts(lab, provider, followup=False)
    owner = connect(lab, codex=provider == "codex", env=env)
    models = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(owner.dispatch(provider, **models), provider)
    head = settled(owner, receipt["task_id"], stop="completed" if provider == "codex" else "end_turn")
    return owner, receipt, head, method


def _retirement(lab, task):
    return db_read(lab, """
        SELECT state,write_released_at,operation_id FROM v026_retirement WHERE task_id=? AND owner_epoch=1
    """, (task,))


@pytest.mark.parametrize("provider", V026_PROVIDERS)
def test_retirement_sealed_under_real_writer_and_replayed_from_a_new_service(lab, enable_agy, provider):
    env, reached, release = _pause_seal(lab)
    owner, receipt, head, method = _start(lab, provider, env)
    task = receipt["task_id"]
    directory = lab.root / "store/retirement"
    try:
        eventually(reached.exists, bool)
        assert _retirement(lab, task) == [("waiting", None, receipt["operation_id"])]
        with locked_writer(lab):
            release.touch()
            assert owner.close() == 0
            [prepared] = directory.glob("*.prepared")
            [sealed] = directory.glob("*.released")
            original = json.loads(prepared.read_bytes())
            released_at = json.loads(sealed.read_bytes())["write_released_at"]
            assert original["evidence"]["binding"]["turn_id"] == head["turn_id"]
            assert _retirement(lab, task) == [("waiting", None, receipt["operation_id"])]
            second = connect(lab, codex=provider == "codex")
            assert second.request("ping", timeout=2)["result"] == {}
            assert _retirement(lab, task) == [("waiting", None, receipt["operation_id"])]
    finally:
        release.touch()

    # Nobody requested status (or any other task read) on the second service.
    expected = [("closed", released_at, receipt["operation_id"])]
    eventually(lambda: _retirement(lab, task), lambda rows: rows == expected)
    proof = details(second, task, "resource", limit=16000)["retirement"]
    assert proof["owner_epoch"] == 1 and proof["write_released_at"] == released_at
    assert proof["evidence"]["binding"]["turn_id"] == head["turn_id"]
    table = "codex_task" if provider == "codex" else "task"
    assert db_read(lab, f"SELECT owner_id,owner_epoch FROM {table} WHERE task_id=?", (task,)) == [(None, 1)]
    assert db_read(lab, "SELECT release_basis FROM v026_capacity WHERE task_id=?", (task,)) == [("native_terminal",)]
    eventually(prepared.exists, lambda exists: not exists)
    assert second.close() == 0
    third = connect(lab, codex=provider == "codex")
    assert third.close() == 0
    assert _retirement(lab, task) == expected
    assert len(lab.peers.received(provider, method=method)) == 1


def test_sealed_disconnect_is_reconciled_when_another_service_applies_retirement(lab):
    from tests.contract.test_v026_crash_recovery import _acp_start, _written_head

    env, reached, release = _pause_seal(lab)
    session = "retired-on-replay"
    lab.peers.plan("kimi", [*_acp_start(lab, "kimi", session), prompt(session, "original"),
                            {"gate": "disconnect"}, {"exit": 0}])
    owner = connect(lab, env=env)
    old = _written_head(owner, accepted(owner.dispatch("kimi"), "kimi"))
    task, op = old["task_id"], old["operation_id"]
    lab.peers.release("kimi", "disconnect")
    directory = lab.root / "store/retirement"
    try:
        eventually(reached.exists, bool)
        with locked_writer(lab):
            release.touch()
            assert owner.close() == 0
            [sealed] = directory.glob("*.released")
            assert sealed.is_file()
            assert db_read(lab, "SELECT state FROM v026_capacity WHERE operation_id=?", (op,)) == [("held",)]
            reader = connect(lab)
    finally:
        release.touch()
    eventually(lambda: db_read(lab, "SELECT state FROM v026_capacity WHERE operation_id=?", (op,)),
               lambda rows: rows == [("released",)], timeout=10)
    head = reader.call("status", task_id=task)
    assert ref(head) == ref(old) and head["prompt_terminal"] and head["stop_reason"] == "interrupted"
    assert head["terminal_basis"]["reason"] == "original_native_process_exited"
    assert head["business_outcome"]["state"] == "unknown"
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert not lab.peers.events("kimi", connection=2)


def test_prepared_retirement_proves_no_timestamp_and_survives_backup_restore(lab, tmp_path):
    env, reached, release = _pause_seal(lab, fail=True)
    owner, receipt, _, method = _start(lab, "kimi", env)
    task = receipt["task_id"]
    directory = lab.root / "store/retirement"
    try:
        eventually(reached.exists, bool)
        with locked_writer(lab):
            release.touch()
            assert owner.close() == 0
            [prepared] = directory.glob("*.prepared")
            assert not list(directory.glob("*.released"))
            assert "injected disk full" in owner.error_output()
    finally:
        release.touch()

    reader = connect(lab)
    expected = [("unconfirmed", None, receipt["operation_id"])]
    eventually(lambda: _retirement(lab, task), lambda rows: rows == expected)
    proof = details(reader, task, "resource")["retirement"]
    assert proof["evidence"]["reason"] == "task_lock_release_unconfirmed"
    assert proof["evidence"]["source_ref"] is None
    assert reader.close() == 0
    before = prepared.read_bytes()

    backup = lab.cli("state", "backup", "--state-dir", lab.root, "--backup-dir", tmp_path / "backups")
    assert backup.returncode == 0, backup.stderr
    archive = Path(json.loads(backup.stdout)["backup"])
    assert f"retirement/{prepared.name}" in {row["path"] for row in read_archive(archive)["files"]}
    cold = lab.directory / "cold-retirement-state"
    restore = lab.cli("state", "restore", "--state-dir", cold, "--backup", archive)
    assert restore.returncode == 0, restore.stderr
    assert (cold / "store/retirement" / prepared.name).read_bytes() == before
    with closing(State(cold)) as state, state.read() as db:
        assert state.retirement_generation != json.loads(before)["generation"]
        assert [tuple(row) for row in db.execute("""
            SELECT state,write_released_at,operation_id FROM v026_retirement WHERE task_id=? AND owner_epoch=1
        """, (task,))] == expected
    assert len(lab.peers.received("kimi", method=method)) == 1


def _rebooted_device(lab, task, *, startup):
    paths = (lab.root, lab.root / "locks/maintenance.lock", lab.root / f"locks/task-{task}.lock")
    mounted = {(info.st_dev, info.st_ino) for info in (path.stat() for path in paths)}
    return child_probe(lab, f"""
        import os
        from types import SimpleNamespace
        from chancery import state
        from chancery.state import retirement as files
        from chancery.tasks import retirement

        state.sys = files.sys = retirement.sys = SimpleNamespace(platform="darwin")
        mounted = {mounted!r}

        def rebooted(stat):
            def read(*args, **kwargs):
                info = stat(*args, **kwargs)
                if (info.st_dev, info.st_ino) not in mounted:
                    return info
                values = list(info)
                values[2] += 1
                return os.stat_result(values)
            return read

        os.stat = rebooted(os.stat)
        os.lstat = rebooted(os.lstat)
        os.fstat = rebooted(os.fstat)
        if {startup!r}:
            # Isolate replay_current from the independent periodic scanner.
            retirement.RetirementRecovery._scan = lambda *_: None
    """, name="retirement-after-reboot")


@pytest.mark.parametrize("replay", ["backup", "backup-after-reboot", "startup-after-reboot"])
def test_sealed_original_replays_before_backup_or_startup_recovery(lab, tmp_path, replay):
    env, reached, release = _pause_seal(lab)
    owner, receipt, _, _ = _start(lab, "kimi", env)
    task = receipt["task_id"]
    try:
        eventually(reached.exists, bool)
        with locked_writer(lab):
            release.touch()
            assert owner.close() == 0
            [sealed] = (lab.root / "store/retirement").glob("*.released")
            released_at = json.loads(sealed.read_bytes())["write_released_at"]
            assert _retirement(lab, task) == [("waiting", None, receipt["operation_id"])]
    finally:
        release.touch()
    expected = [("closed", released_at, receipt["operation_id"])]
    startup = replay == "startup-after-reboot"
    rebooted = _rebooted_device(lab, task, startup=startup) if replay != "backup" else None
    if startup:
        # Simulate an exit that also left the previous owner in the database.
        prepared = json.loads(sealed.with_suffix(".prepared").read_bytes())
        with closing(State(lab.root)) as local, local.write() as db:
            db.execute("UPDATE task SET owner_id=? WHERE task_id=?", (prepared["owner_id"], task))
        reader = connect(lab, env=rebooted)
        eventually(lambda: _retirement(lab, task), lambda rows: rows == expected)
        assert reader.close() == 0
    backup = lab.cli("state", "backup", "--state-dir", lab.root, "--backup-dir", tmp_path / "backups", env=rebooted)
    assert backup.returncode == 0, backup.stderr
    assert _retirement(lab, task) == expected
    archive = Path(json.loads(backup.stdout)["backup"])
    assert not any(row["path"].startswith("retirement/") for row in read_archive(archive)["files"])


def test_concurrent_replayers_cannot_change_a_successor_codex_owner(lab):
    env, reached, release = _pause_seal(lab)
    owner, receipt, _, method = _start(lab, "codex", env)
    task = receipt["task_id"]
    try:
        eventually(reached.exists, bool)
        with locked_writer(lab):
            release.touch()
            assert owner.close() == 0
            [sealed] = (lab.root / "store/retirement").glob("*.released")
            released_at = json.loads(sealed.read_bytes())["write_released_at"]
    finally:
        release.touch()

    with closing(State(lab.root)) as state:
        with state.read() as db:
            identity = json.loads(db.execute("SELECT head_json FROM codex_task WHERE task_id=?", (task,)).fetchone()[0])
        guard = state.try_task_lock(task, identity["lock_identity"])
        assert guard is not None
        with closing(guard):
            with state.write() as db:
                db.execute("UPDATE codex_task SET owner_epoch=2,owner_id='successor' WHERE task_id=?", (task,))
            with locked_writer(lab):
                readers = [connect(lab, codex=True) for _ in range(2)]
            expected = [("unconfirmed", released_at, receipt["operation_id"])]
            eventually(lambda: _retirement(lab, task), lambda rows: rows == expected)
            proof = details(readers[0], task, "resource")["retirement"]
            assert proof["owner_epoch"] == 1 and proof["evidence"]["source_ref"] is None
            assert db_read(lab, "SELECT owner_epoch,owner_id FROM codex_task WHERE task_id=?", (task,)) == [(2, "successor")]
            assert db_read(lab, "SELECT owner_epoch FROM codex_evidence WHERE task_id=? AND kind='native_retirement'",
                           (task,)) == []
            assert db_read(lab, "SELECT count(*) FROM retirement_replay") == [(1,)]
            for reader in readers:
                assert reader.close() == 0
    assert len(lab.peers.received("codex", method=method)) == 1


@pytest.mark.parametrize("corrupt", (False, True), ids=("verified", "bad-digest"))
def test_large_retirement_process_tree_is_an_independent_verified_reference(lab, corrupt):
    env, reached, release = _pause_seal(lab, large_tree=True)
    owner, receipt, _, _ = _start(lab, "codex", env)
    task = receipt["task_id"]
    try:
        eventually(reached.exists, bool)
        with locked_writer(lab):
            release.touch()
            assert owner.close() == 0
            directory = lab.root / "store/retirement"
            [prepared] = directory.glob("*.prepared")
            [sealed] = directory.glob("*.released")
            [tree] = directory.glob("*.resources")
            released_at = json.loads(sealed.read_bytes())["write_released_at"]
            raw = json.loads(prepared.read_bytes())["resources"]
            assert "codex_child_processes" not in raw and raw["child_processes_ref"]["bytes"] > 32 * 1024
            if corrupt:
                tree.write_bytes(b"damaged process tree evidence")
    finally:
        release.touch()

    reader = connect(lab, codex=True)
    state = "unconfirmed" if corrupt else "closed"
    expected = [(state, released_at, receipt["operation_id"])]
    eventually(lambda: _retirement(lab, task), lambda rows: rows == expected)
    result = details(reader, task, "resource", limit=16000)
    assert result["retirement"]["state"] == state
    if corrupt:
        assert result["retirement"]["evidence"]["reason"] == "native_resource_evidence_unavailable"
        assert prepared.exists() and sealed.exists() and tree.read_bytes() == b"damaged process tree evidence"
        eventually(reader.error_output, lambda output: "Retirement resource bytes differ" in output)
    else:
        assert len(result["codex_child_processes"]) == 768
        assert "codex_child_processes_ref" not in result
        assert db_read(lab, "SELECT json_extract(head_json,'$.codex_child_processes_ref.file_rel') FROM codex_task "
                           "WHERE task_id=?", (task,)) == [(f"retirement/{tree.name}",)]
    assert reader.close() == 0
