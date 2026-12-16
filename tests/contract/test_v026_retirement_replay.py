"""Original-turn cleanup remains fenced and survives reopening the Mode B store."""

import json
from pathlib import Path

import pytest

from chancery.state.modeb_projection import ModeBProjection
from chancery.state.modeb_store import ModeBState
from tests.contract.mcp_cases import accepted, db_read, details, eventually, prompt, ref, released_owner, settled
from tests.contract.test_v026_admission_contention import locked_writer, plan_prompts
from tests.contract.test_v026_crash_recovery import _acp_start, _written_head
from tests.contract.v024_cases import V026_PROVIDERS, connect
from tests.unit.test_codex_service_recovery import observable_processes as observable_processes, process_probe


def _cleanup_probe(lab, *, fail=False, large_tree=False):
    entered, release = (lab.directory / name for name in ("entered-cleanup", "allow-cleanup"))
    env = process_probe(lab, f"""
        import errno
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.modeb_controller import ModeBController

        retire = ModeBController._record_retirement
        poll = ModeBController._poll
        def record(self, shutdown):
            Path({str(entered)!r}).touch()
            deadline = monotonic() + 10
            while not Path({str(release)!r}).exists():
                assert monotonic() < deadline, "cleanup transaction was never released"
                sleep(.01)
            if {fail!r}:
                raise OSError(errno.ENOSPC, "injected cleanup transaction failure")
            if {large_tree!r}:
                shutdown = {{**shutdown, "codex_child_processes": [
                    {{"pid": n, "parent_pid": 0, "role": "native_child", "exit_state": "exited"}}
                    for n in range(768)
                ]}}
            return retire(self, shutdown)

        def retire_terminal(self):
            if self.provider == "codex" and self.current.operation_id in self._terminal and not self._codex_pending_answer:
                self.retire_when_idle.set()
                return
            return poll(self)

        ModeBController._record_retirement = record
        ModeBController._poll = retire_terminal
    """, name="cleanup-transaction")
    return env, entered, release


def _start(lab, provider, env):
    method = plan_prompts(lab, provider, followup=False)
    owner = connect(lab, codex=provider == "codex", env=env)
    selection = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(owner.dispatch(provider, **selection), provider)
    head = settled(owner, receipt["task_id"], stop="completed" if provider == "codex" else "end_turn")
    return owner, head, method


def _retirement(lab, operation_id):
    [(evidence,)] = db_read(lab, """
        SELECT json_extract(facts,'$.retirement') FROM operation WHERE operation_id=?
    """, (operation_id,))
    return None if evidence is None else json.loads(evidence)


def _resource(client, original):
    return details(client, original["task_id"], "resource", limit=16000)


def _restore_backup(lab, tmp_path, original):
    backup = lab.cli("state", "backup", "--state-dir", lab.root, "--backup-dir", tmp_path / "backups")
    assert backup.returncode == 0, backup.stderr
    archive = Path(json.loads(backup.stdout)["backup"])
    restored = lab.directory / "restored-cleanup-state"
    run = lab.cli("state", "restore", "--state-dir", restored, "--backup", archive)
    assert run.returncode == 0, run.stderr
    with ModeBState.open(restored) as state:
        body = ModeBProjection(state).result(original["task_id"], section="resource")
        assert body["eof"] and body["turn_id"] == original["turn_id"]
        return json.loads(body["text"])


@pytest.mark.parametrize("provider", V026_PROVIDERS)
def test_original_cleanup_waits_for_writer_and_is_readable_after_reopening(lab, enable_agy, provider):
    env, entered, release = _cleanup_probe(lab)
    owner, original, method = _start(lab, provider, env)
    task, operation = original["task_id"], original["operation_id"]
    try:
        eventually(entered.exists, bool)
        observer = connect(lab, codex=provider == "codex")
        with locked_writer(lab):
            release.touch()
            assert _retirement(lab, operation) is None
            assert observer.request("ping", timeout=2)["result"] == {}
            assert "retirement" not in _resource(observer, original)
            assert not released_owner(lab, task, 1)
    finally:
        release.touch()

    evidence = eventually(lambda: _retirement(lab, operation), bool)
    assert evidence["state"] == "closed" and evidence["owner_epoch"] == 1
    assert evidence["observed_us"] >= 0
    assert evidence["cleanup"]["process_group_exited"] and evidence["cleanup"]["resources_released"]
    assert ref(evidence["evidence"]["binding"]) == ref(original)
    assert db_read(lab, """
        SELECT c.basis FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?
    """, (operation,)) == [("native_terminal",)]
    assert owner.close() == observer.close() == 0
    reopened = connect(lab, codex=provider == "codex")
    assert _resource(reopened, original)["retirement"] == evidence
    assert reopened.close() == 0 and len(lab.peers.received(provider, method=method)) == 1


def test_disconnected_original_uses_original_process_exit_evidence(lab, observable_processes):
    env, entered, release = _cleanup_probe(lab)
    session = "retired-after-disconnect"
    lab.peers.plan("kimi", [*_acp_start(lab, "kimi", session), prompt(session, "original"),
                            {"gate": "disconnect"}, {"exit": 0}])
    owner = connect(lab, env=env)
    old = _written_head(owner, accepted(owner.dispatch("kimi"), "kimi"))
    lab.peers.release("kimi", "disconnect")
    try:
        eventually(entered.exists, bool)
        observer = connect(lab)
        head = observer.call("status", task_id=old["task_id"])
        assert ref(head) == ref(old), head
        assert head["write_status"] == "written", head
        if head["prompt_terminal"]:
            assert head["stop_reason"] == "interrupted"
            assert head["terminal_basis"]["reason"] == "original_native_process_exited"
            assert head["business_outcome"] == "unknown"
        else:
            assert head["observation_ended"] and not head["final"], head
        assert "retirement" not in _resource(observer, old)
    finally:
        release.touch()
    retired = eventually(lambda: _retirement(lab, old["operation_id"]), bool)
    assert ref(retired["evidence"]["binding"]) == ref(old)
    terminal = eventually(lambda: observer.call("status", task_id=old["task_id"]),
                          lambda head: head["prompt_terminal"])
    assert ref(terminal) == ref(old) and terminal["stop_reason"] == "interrupted"
    assert terminal["terminal_kind"] == "interrupted" and terminal["business_outcome"] == "unknown"
    assert terminal["terminal_basis"]["reason"] == "original_native_process_exited"
    assert db_read(lab, """
        SELECT c.state,c.basis FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?
    """, (old["operation_id"],)) == [("released", "native_terminal")]
    assert observer.close() == owner.close() == 0
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert not lab.peers.events("kimi", connection=2)


@pytest.mark.parametrize("failure", [False, True], ids=["committed-cleanup", "failed-cleanup-write"])
def test_backup_restore_preserves_cleanup_evidence_without_inventing_receipts(lab, tmp_path, failure):
    env, entered, release = _cleanup_probe(lab, fail=failure)
    owner, original, method = _start(lab, "kimi", env)
    try:
        eventually(entered.exists, bool)
    finally:
        release.touch()
    assert owner.close() == 0
    evidence = _retirement(lab, original["operation_id"])
    if failure:
        assert evidence is None
    else:
        assert evidence["state"] == "closed" and ref(evidence["evidence"]["binding"]) == ref(original)
    observer = connect(lab)
    resource = _resource(observer, original)
    assert observer.call("status", task_id=original["task_id"])["prompt_terminal"]
    assert observer.close() == 0
    restored = _restore_backup(lab, tmp_path, original)
    if failure:
        assert "retirement" not in resource and "retirement" not in restored
    else:
        assert resource["retirement"] == restored["retirement"] == evidence
    assert len(lab.peers.received("kimi", method=method)) == 1


def test_opening_multiple_services_keeps_a_successor_codex_owner(lab):
    env, entered, release = _cleanup_probe(lab)
    owner, original, method = _start(lab, "codex", env)
    try:
        eventually(entered.exists, bool)
    finally:
        release.touch()
    assert owner.close() == 0
    operation, task = original["operation_id"], original["task_id"]
    expected = eventually(lambda: _retirement(lab, operation), bool)
    with ModeBState.open(lab.root) as state, state.leases.try_acquire("task", task, owner_id="successor") as lease:
        with state.write() as tx:
            tx.claim_owner(task, 1, lease=lease)
        readers = [connect(lab, codex=True) for _ in range(2)]
        assert all(_resource(reader, original)["retirement"] == expected for reader in readers)
        assert db_read(lab, "SELECT owner_epoch,owner_id FROM task WHERE task_id=?", (task,)) == [(2, "successor")]
        assert all(reader.close() == 0 for reader in readers)
    assert expected["owner_epoch"] == 1
    assert len(lab.peers.received("codex", method=method)) == 1


def test_cleanup_summary_is_bounded_for_a_large_native_process_tree(lab):
    env, entered, release = _cleanup_probe(lab, large_tree=True)
    owner, original, _ = _start(lab, "codex", env)
    try:
        eventually(entered.exists, bool)
    finally:
        release.touch()
    assert owner.close() == 0
    observer = connect(lab, codex=True)
    resource = _resource(observer, original)
    evidence = resource["retirement"]
    assert evidence == _retirement(lab, original["operation_id"])
    assert evidence["state"] == "closed" and evidence["cleanup"]["process_group_exited"]
    assert "codex_child_processes" not in evidence["cleanup"]
    assert len(json.dumps(evidence).encode()) < 4096
    assert observer.close() == 0
